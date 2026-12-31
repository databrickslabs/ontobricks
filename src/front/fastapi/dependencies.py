"""
FastAPI Dependencies - Shared across all routers

These dependencies handle common concerns like session, templates, and configuration.
"""

from fastapi import Request
from fastapi.templating import Jinja2Templates
from jinja2 import pass_context
import os
import random
import re
import time as _time

from typing import Optional

from back.core.helpers import (
    resolve_communities_enabled,
    resolve_evolution_enabled,
    resolve_patterns_enabled,
)
from back.core.logging import get_logger
from front.config import filter_menu, get_menu_by_id, get_menu_config
from shared.config.constants import APP_VERSION
from shared.config.settings import get_settings
from shared.fastapi.ui_branding import (
    brand_page_title as _brand_page_title,
    get_request_ui_branding,
    render_ui_branding_css_vars,
)

logger = get_logger(__name__)

_asset_version = f"{APP_VERSION}.{int(_time.time())}"

# ===========================================
# Templates Configuration
# ===========================================

# Templates -- consolidated under front/templates/
_src_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_template_dir = os.path.join(_src_dir, "front", "templates")
if not os.path.isdir(_template_dir):
    _template_dir = os.path.join(_src_dir, "app", "frontend", "home", "templates")

templates = Jinja2Templates(directory=_template_dir)

_partials_dir = os.path.join(_template_dir, "partials")
if (
    os.path.isdir(_partials_dir)
    and _partials_dir not in templates.env.loader.searchpath
):
    templates.env.loader.searchpath.append(_partials_dir)
    for _sub in ("layout", "ontology", "mapping", "dtwin", "intelligence", "domain", "registry"):
        _sub_dir = os.path.join(_partials_dir, _sub)
        if os.path.isdir(_sub_dir) and _sub_dir not in templates.env.loader.searchpath:
            templates.env.loader.searchpath.append(_sub_dir)


# ===========================================
# Custom Jinja2 Functions
# ===========================================


@pass_context
def url_for(context: dict, endpoint: str, **values) -> str:
    """
    Jinja2 url_for function for templates.

    Supports:
    - url_for('static', filename='css/main.css') -> /static/css/main.css
    - url_for('home.home_page') -> /
    """
    request: Request = context.get("request")

    if endpoint == "static":
        filename = values.get("filename", "")
        return f"/static/{filename}"

    # For other endpoints, try to use request.url_for
    try:
        return str(request.url_for(endpoint, **values))
    except Exception:
        logger.debug("url_for fallback for endpoint '%s': route not found", endpoint)
        return f"/{endpoint}"


def range_filter(start_or_end: int, end: int = None) -> range:
    """Range filter for Jinja2 - accepts range(n) or range(start, end)."""
    if end is None:
        return range(start_or_end)
    return range(start_or_end, end)


def random_filter(seq):
    """Random filter for Jinja2 - returns random element from sequence."""
    return random.choice(list(seq))


@pass_context
def get_user_email(context: dict) -> str:
    """Return current user email from request.state (set by PermissionMiddleware)."""
    request: Request = context.get("request")
    if request and hasattr(request.state, "user_email"):
        return request.state.user_email
    return ""


@pass_context
def get_user_display_name(context: dict) -> str:
    """Return a human display name derived from the current user's email.

    ``first.last@x`` / ``first_last@x`` become ``First Last``; an email
    without a usable local part falls back to the raw email.
    """
    email = get_user_email(context)
    parts = [p for p in re.split(r"[._\-]+", email.split("@")[0]) if p]
    if not parts:
        return email
    return " ".join(p.capitalize() for p in parts)


@pass_context
def get_user_role(context: dict) -> str:
    """Return current user role from request.state (set by PermissionMiddleware)."""
    request: Request = context.get("request")
    if request and hasattr(request.state, "user_role"):
        return request.state.user_role
    return ""


@pass_context
def get_user_domain_role(context: dict) -> str:
    """Return the effective domain role from request.state (set by PermissionMiddleware)."""
    request: Request = context.get("request")
    if request and hasattr(request.state, "user_domain_role"):
        return request.state.user_domain_role
    return ""


def is_app_mode() -> bool:
    """Return True when the server runs as a Databricks App.

    Mirrors :func:`back.core.databricks.is_databricks_app` so templates
    can decide whether to render permission-aware UI gates without a
    second API round-trip.  In local-dev mode every caller is treated
    as admin, so the gates can simply turn into no-ops.
    """
    from back.core.databricks import is_databricks_app as _is_app

    return _is_app()


@pass_context
def ui_branding_for(context: dict) -> dict:
    """Return request-scoped UI branding with defaults as fallback."""
    request: Request = context.get("request")
    return get_request_ui_branding(request)


@pass_context
def brand_page_title(context: dict, page_label: str = "") -> str:
    """Compose browser title using configured app title."""
    request: Request = context.get("request")
    return _brand_page_title(get_request_ui_branding(request), page_label)


# Single source of the UI languages. base.html renders these on <html>
# (data-ui-langs / data-default-lang / data-lang-cookie) and i18n.js reads
# them from there, so adding a language only touches this map and a
# dictionary file (static/global/js/i18n-<code>.js).
UI_LANG_COOKIE = "ob_lang"
UI_LANG_LABELS = {"en": "English", "ko": "한국어"}
SUPPORTED_UI_LANGS = tuple(UI_LANG_LABELS)
FALLBACK_UI_LANG = "en"


def default_ui_lang() -> str:
    """Return the deploy-wide default language (``ONTOBRICKS_UI_LANG``), read per call."""
    env_lang = os.getenv("ONTOBRICKS_UI_LANG", FALLBACK_UI_LANG)
    return env_lang if env_lang in SUPPORTED_UI_LANGS else FALLBACK_UI_LANG


def resolve_ui_lang(cookie_value) -> str:
    """Return the UI language for a cookie value, falling back to the deploy default.

    The browser's ``Accept-Language`` header is deliberately not consulted:
    English stays the default until the user picks a language.
    """
    if cookie_value in SUPPORTED_UI_LANGS:
        return cookie_value
    return default_ui_lang()


@pass_context
def get_ui_lang(context: dict) -> str:
    """Return the UI language from the ``ob_lang`` cookie (``en`` or ``ko``)."""
    request: Request = context.get("request")
    cookie_value = request.cookies.get(UI_LANG_COOKIE) if request else None
    return resolve_ui_lang(cookie_value)


def ui_lang_codes() -> tuple:
    """Return the supported UI language codes (``en`` first)."""
    return SUPPORTED_UI_LANGS


def ui_lang_choices() -> list:
    """Return ``(code, native label)`` pairs for the language menus."""
    return list(UI_LANG_LABELS.items())


def ui_lang_cookie_name() -> str:
    """Return the cookie that stores the user's UI language."""
    return UI_LANG_COOKIE


@pass_context
def ui_branding_css_vars(context: dict) -> str:
    """Render runtime brand CSS custom properties for first paint."""
    request: Request = context.get("request")
    return render_ui_branding_css_vars(get_request_ui_branding(request))


# Add custom globals to Jinja2 environment
templates.env.globals["url_for"] = url_for
templates.env.globals["range"] = range_filter
templates.env.globals["get_user_email"] = get_user_email
templates.env.globals["get_user_display_name"] = get_user_display_name
templates.env.globals["get_user_role"] = get_user_role
templates.env.globals["get_user_domain_role"] = get_user_domain_role
templates.env.globals["is_app_mode"] = is_app_mode
templates.env.globals["ui_branding_for"] = ui_branding_for
templates.env.globals["brand_page_title"] = brand_page_title
templates.env.globals["ui_branding_css_vars"] = ui_branding_css_vars
templates.env.globals["get_ui_lang"] = get_ui_lang
templates.env.globals["default_ui_lang"] = default_ui_lang
templates.env.globals["ui_lang_codes"] = ui_lang_codes
templates.env.globals["ui_lang_choices"] = ui_lang_choices
templates.env.globals["ui_lang_cookie_name"] = ui_lang_cookie_name

# Instance-wide features an admin toggles in Settings → Global. Each entry
# maps the ``feature`` key used in ``menu_config.json`` to its resolver.
_FEATURE_RESOLVERS = {
    "evolution": resolve_evolution_enabled,
    "communities": resolve_communities_enabled,
    "patterns": resolve_patterns_enabled,
}


def request_feature_enabled(request: Request | None, name: str) -> bool:
    """Whether feature *name* is on, resolved once per request and memoized."""
    resolver = _FEATURE_RESOLVERS.get(name)
    if resolver is None:
        return False
    cache = getattr(getattr(request, "state", None), "features", None)
    if cache is None:
        cache = {}
        if request is not None:
            request.state.features = cache
    if name not in cache:
        cache[name] = bool(resolver(get_settings()))
    return cache[name]


@pass_context
def feature_enabled(context: dict, name: str) -> bool:
    """Template helper: ``{% if feature_enabled('evolution') %}``."""
    return request_feature_enabled(context.get("request"), name)


@pass_context
def get_menu(context: dict, menu_id: str) -> Optional[dict]:
    """A menu entry without the items whose feature is switched off."""
    request = context.get("request")
    return filter_menu(
        get_menu_by_id(menu_id), lambda name: request_feature_enabled(request, name)
    )


# Menu configuration available in all templates as {{ menu_config }}
templates.env.globals["menu_config"] = get_menu_config()
templates.env.globals["get_menu"] = get_menu
templates.env.globals["feature_enabled"] = feature_enabled

# App version from pyproject.toml (single source of truth) as {{ app_version }}
from shared.config.constants import MAX_NOTIFICATIONS

templates.env.globals["app_version"] = APP_VERSION
templates.env.globals["asset_version"] = _asset_version
templates.env.globals["max_notifications"] = MAX_NOTIFICATIONS

# Add custom filters
templates.env.filters["random"] = random_filter


# ===========================================
# Shared template-context helpers
# ===========================================


def home_redirect_if_unloaded(domain_session):
    """Return a 303 to Home when the session has no loaded domain, else None.

    Workspace HTML routes (Domain, Ontology, Mapping, Knowledge Graph) call
    this before rendering so a bookmark or stale URL never paints an empty
    workspace. Settings / About / Home stay reachable without a domain.
    """
    from fastapi.responses import RedirectResponse

    from back.objects.domain import WorkspacePresence

    if WorkspacePresence.is_loaded(domain_session):
        return None
    return RedirectResponse("/", status_code=303)


def triplestore_page_context(domain_session, settings=None) -> dict:
    """Build the triplestore-related template context shared by dtwin and domain pages."""
    from back.core.helpers import effective_view_table, effective_graph_name, effective_databricks_table
    from back.core.graphdb.GraphDBFactory import GraphDBFactory

    triple_store_backend = (
        GraphDBFactory._resolve_triple_store_backend(domain_session, settings)
        or "lakebase"
    )
    _raw = GraphDBFactory._resolve_graph_engine(domain_session, settings) or "lakebase"
    graph_engine = _raw

    return {
        "view_table": effective_view_table(domain_session),
        "graph_name": effective_graph_name(domain_session),
        "data_table": effective_databricks_table(domain_session, settings),
        "triplestore_cache": (domain_session.triplestore or {}).get("stats", {}),
        "graph_engine": graph_engine,
        "triple_store_backend": triple_store_backend,
    }
