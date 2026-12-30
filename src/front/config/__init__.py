"""Frontend menu configuration loader.

Loads menu_config.json and exposes it for Jinja2 templates.
"""

import json
import os
from functools import lru_cache
from typing import Callable, Optional

from back.core.logging import get_logger

logger = get_logger(__name__)

_CONFIG_PATH = os.path.join(os.path.dirname(__file__), "menu_config.json")


@lru_cache(maxsize=1)
def get_menu_config() -> dict:
    """Load and cache the menu configuration from JSON."""
    try:
        with open(_CONFIG_PATH, encoding="utf-8") as fh:
            config = json.load(fh)
        logger.debug("Menu config loaded: %d menus", len(config.get("menus", [])))
        return config
    except FileNotFoundError:
        logger.error("Menu config not found at %s", _CONFIG_PATH)
        return {
            "brand": {"label": "OntoBricks", "route": "/"},
            "menus": [],
            "utility_links": [],
        }
    except json.JSONDecodeError as exc:
        logger.error("Invalid JSON in menu config: %s", exc)
        return {
            "brand": {"label": "OntoBricks", "route": "/"},
            "menus": [],
            "utility_links": [],
        }


def get_menu_by_id(menu_id: str) -> Optional[dict]:
    """Return a single menu entry by its id, or None."""
    for menu in get_menu_config().get("menus", []):
        if menu["id"] == menu_id:
            return menu
    return None


def filter_menu(
    menu: Optional[dict], is_enabled: Callable[[str], bool]
) -> Optional[dict]:
    """Return *menu* without the items whose ``feature`` is switched off.

    An item opts in to gating with ``"feature": "<name>"`` in
    ``menu_config.json``; items without the key are always shown. The cached
    config is never mutated — a gated menu is a shallow copy with new group and
    item lists. Groups left empty are dropped so no bare title is rendered.
    """
    if not menu:
        return menu
    groups = []
    for group in menu.get("groups", []):
        items = [
            item
            for item in group.get("items", [])
            if not item.get("feature") or is_enabled(item["feature"])
        ]
        if items or not group.get("items"):
            groups.append({**group, "items": items})
    return {**menu, "groups": groups}
