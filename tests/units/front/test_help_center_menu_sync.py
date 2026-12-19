"""Help Center workflow copy must stay in sync with menu_config.json.

Regression guard for drift found during the 2026-08-05 Help Center review:
the Step-by-Step Workflow accordion referenced menu items ("Graph Viewer",
"GraphQL", Registry's "Schedule"/"API") that had been renamed or moved
(Explorer/Query, Settings) without the Help Center copy being updated, and
missed newer sections entirely (Chat, Cohorts, Analytics, Build/Runs).
These tests lock in the current, correct labels.
"""

import html
import json
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

_HELP = Path("src/front/templates/partials/layout/help_modal.html")
_MENU = Path("src/front/config/menu_config.json")
_EXPLORER = Path("src/front/templates/partials/dtwin/_query_sigmagraph.html")
_QUERY_SHELL = Path("src/front/templates/partials/dtwin/_query_query.html")
_GRAPHQL = Path("src/front/templates/partials/dtwin/_query_graphql.html")
_SIGMA_JS = Path("src/front/static/query/js/query-sigmagraph.js")
_BUILD_SHELL = Path("src/front/templates/partials/dtwin/_query_build.html")
_SYNC_JS = Path("src/front/static/query/js/query-sync.js")
_ONTOLOGY_DESIGNER = Path("src/front/templates/partials/ontology/_ontology_map.html")
_BUILD_SHELL = Path("src/front/templates/partials/dtwin/_query_build.html")
_BUILD_SHELL = Path("src/front/templates/partials/dtwin/_query_build.html")
_MAPPING_TOOLBAR = Path("src/front/templates/partials/mapping/_mapping_toolbar.html")
_ONTOLOGY_ENTITIES = Path("src/front/templates/partials/ontology/_ontology_entities.html")


def _help_html() -> str:
    return _HELP.read_text(encoding="utf-8")


def _menus():
    return {m["id"]: m for m in json.loads(_MENU.read_text(encoding="utf-8"))["menus"]}


def test_registry_workflow_step_matches_menu_icon():
    html = _help_html()
    icon = _menus()["registry"]["icon"]
    assert f'<i class="bi {icon} me-2"></i><strong>1. Registry</strong>' in html
    # Schedule/API/Registry Location live under Settings, not the Registry modal.
    assert "<strong>Schedule</strong>" not in html
    assert "<strong>Registry Location</strong>" not in html


def test_knowledge_graph_workflow_uses_current_item_labels():
    """digitaltwin-data items were renamed from Graph Viewer/GraphQL to Explorer/Query."""
    html = _help_html()
    digitaltwin = _menus()["digitaltwin"]
    all_items = {
        item["id"]: item["label"]
        for group in digitaltwin["groups"]
        if group["id"].startswith("digitaltwin-")
        for item in group["items"]
        if not (item.get("route") or "").startswith("/intelligence/")
    }
    assert all_items["sigmagraph"] == "Explorer"
    assert all_items["graphql"] == "Query"

    hw4_start = html.index('id="hw4"')
    hw4_end = html.index("</div>\n                                </div>", hw4_start)
    hw4_body = html[hw4_start:hw4_end]

    assert "<strong>Explorer</strong>" in hw4_body
    assert "<strong>Query</strong>" in hw4_body
    # Every real digitaltwin item must be mentioned so the guide can't silently drift again.
    for item_id, label in all_items.items():
        if item_id == "home":
            continue
        assert label in hw4_body, f"Knowledge Graph workflow doc is missing '{label}'"


def test_explorer_uses_compass_icon_consistently():
    digitaltwin = _menus()["digitaltwin"]
    navigation = next(group for group in digitaltwin["groups"] if group["id"] == "digitaltwin-data")
    explorer = next(item for item in navigation["items"] if item["id"] == "sigmagraph")

    assert explorer["icon"] == "bi-compass"
    assert '<i class="bi bi-compass me-2"></i>Graph Explorer' in _EXPLORER.read_text(
        encoding="utf-8"
    )
    assert '<div class="help-feature-icon"><i class="bi bi-compass"></i></div>' in _help_html()


def test_kg_viewer_buttons_use_menu_icons():
    """Explorer canvas and Query-shell Ontology button reuse menu icons."""
    explorer_icon = "bi-compass"
    ontology_icon = _menus()["ontology"]["icon"]

    sigma_js = _SIGMA_JS.read_text(encoding="utf-8")
    assert f'<i class="bi {explorer_icon}' in sigma_js
    assert "Graph Viewer" in sigma_js

    explorer_html = _EXPLORER.read_text(encoding="utf-8")
    assert (
        'data-sg-action="openOntologyViewer"' in explorer_html
        and f'<i class="bi {ontology_icon}"></i> Ontology' in explorer_html
    )

    query_shell_html = _QUERY_SHELL.read_text(encoding="utf-8")
    assert (
        'data-query-action="ontology"' in query_shell_html
        and f'<i class="bi {ontology_icon}"></i> Ontology' in query_shell_html
    )

    graphql_html = _GRAPHQL.read_text(encoding="utf-8")
    assert 'id="graphqlOpenNewTab"' in graphql_html
    assert "data-query-action=\"ontology\"" not in graphql_html


def test_graph_management_order_is_build_overview_runs():
    digitaltwin = _menus()["digitaltwin"]
    management = next(
        group for group in digitaltwin["groups"] if group["id"] == "digitaltwin-management"
    )
    assert [(i["id"], i["label"]) for i in management["items"]] == [
        ("insight", "Overview"),
        ("cohorts", "Cohorts"),
    ]
    # Prepare moved into Context → Configuration (routes to the Graph page).
    configuration = next(
        group for group in _menus()["domain"]["groups"] if group["id"] == "domain-main"
    )
    assert [(i["id"], i["label"]) for i in configuration["items"]] == [
        ("validation", "General"),
        ("information", "Configuration"),
        ("sync", "Instantiate"),
        ("serve", "Context Backend"),
    ]
    assert not any(g["id"] == "digitaltwin-insight" for g in digitaltwin["groups"])
    discovery = next(
        g for g in digitaltwin["groups"] if g["id"] == "intelligence-discovery"
    )
    assert discovery["items"][0]["id"] == "analytics"


def test_build_uses_hammer_icon_consistently():
    configuration = next(
        group for group in _menus()["domain"]["groups"] if group["id"] == "domain-main"
    )
    build = next(item for item in configuration["items"] if item["id"] == "sync")

    assert build["icon"] == "bi-node-plus"
    template = _BUILD_SHELL.read_text(encoding="utf-8")
    assert '<i class="bi bi-node-plus me-2"></i>' in template
    assert '<i class="bi bi-node-plus me-1"></i>Instantiate' in template
    assert '<i class="bi bi-node-plus me-1"></i>Go to Instantiate' in _SYNC_JS.read_text(
        encoding="utf-8"
    )


def test_ontology_designer_uses_pencil_icon_and_mapping_is_merged_into_prepare():
    menus = _menus()
    ontology_designer = next(
        item
        for group in menus["ontology"]["groups"]
        for item in group["items"]
        if item["id"] == "map"
    )
    graph_ids = {
        item["id"] for group in menus["digitaltwin"]["groups"] for item in group["items"]
    }

    assert ontology_designer["label"] == "Studio"
    assert ontology_designer["icon"] == "bi-pencil"
    assert '<i class="bi bi-pencil me-2"></i>Ontology Studio' in _ONTOLOGY_DESIGNER.read_text(
        encoding="utf-8"
    )
    # Mapping is no longer a Graph page: Visual / List are Prepare tabs.
    assert "design" not in graph_ids
    build = _BUILD_SHELL.read_text(encoding="utf-8")
    assert '<i class="bi bi-share me-1"></i>Mapping' in build
    assert '<i class="bi bi-list-nested me-1"></i>Items' in build
    assert '<i class="bi bi-info-circle me-1"></i>Informations' in build


def test_studio_has_view_filter_dropdown():
    studio = next(
        item
        for group in _menus()["ontology"]["groups"]
        for item in group["items"]
        if item["id"] == "map"
    )
    assert studio["label"] == "Studio"
    assert studio["icon"] == "bi-pencil"
    map_html = _ONTOLOGY_DESIGNER.read_text(encoding="utf-8")
    assert 'id="studioViewBtn"' in map_html
    assert "Ontology Studio" in map_html
    # Business Views is no longer a separate sidebar section.
    assert not any(
        item["id"] == "design"
        for group in _menus()["ontology"]["groups"]
        for item in group["items"]
    )


def test_ontology_semantic_uses_list_nested_icon():
    semantic = next(
        item
        for group in _menus()["ontology"]["groups"]
        for item in group["items"]
        if item["id"] == "semantic"
    )
    assert semantic["label"] == "Items"
    assert semantic["icon"] == "bi-list-nested"
    assert (
        '<i class="bi bi-list-nested me-2"></i>Items'
        in Path("src/front/templates/partials/ontology/_ontology_semantic.html").read_text(encoding="utf-8")
    )


def test_intelligence_pipeline_uses_menu_label():
    assert _menus()["digitaltwin"]["label"] == "Playground"
    assert "intelligence" not in _menus()
    html = _help_html()
    assert "<strong>Intelligence</strong>" in html
    assert "<strong>5. Intelligence</strong>" in html


def test_starter_guide_covers_intelligence_capabilities():
    html = _help_html()
    starter_start = html.index('id="help-starter"')
    starter_end = html.index('id="help-workflow"')
    starter = html[starter_start:starter_end]
    for label in ("Analytics", "Communities", "Patterns", "Cohorts", "Scenarios", "Compare"):
        assert f"<strong>{label}</strong>" in starter, label
    assert "data-help-doc=\"intelligence\"" in starter
    assert "Coverage" in starter


def test_glossary_defines_intelligence_terms():
    html = _help_html()
    for term in ("Intelligence", "Analytics", "Scenario", "Compare"):
        assert f"<dt>{term}</dt>" in html, term


def test_simulation_workflow_follows_menu_order():
    page = _help_html()
    labels = [
        item["label"]
        for group in _menus()["digitaltwin"]["groups"]
        if group["id"].startswith("intelligence-")
        for item in group["items"]
        if item["id"] != "home"
    ]
    hw6_start = page.index('id="hw6"')
    hw6_end = page.index("</div>\n                                </div>", hw6_start)
    hw6_body = page[hw6_start:hw6_end]
    # Advance the cursor so duplicate labels across groups must appear in
    # menu order, not as the same hit twice.
    cursor = 0
    for label in labels:
        needle = f"<strong>{html.escape(label)}</strong>"
        pos = hw6_body.index(needle, cursor)
        cursor = pos + len(needle)


def test_ontology_rules_list_matches_menu_items():
    """ontology-rules group items must all be named under 'Rules & constraints'."""
    page = _help_html()
    ontology = _menus()["ontology"]
    rules_group = next(g for g in ontology["groups"] if g["id"] == "ontology-rules")
    rules_labels = {item["label"] for item in rules_group["items"]}

    hw3_start = page.index('id="hw3"')
    hw3_end = page.index("</div>\n                                </div>", hw3_start)
    hw3_body = page[hw3_start:hw3_end]
    rules_start = hw3_body.index("Rules &amp; constraints")
    rules_body = hw3_body[rules_start:]

    for label in rules_labels:
        escaped = html.escape(label)
        assert escaped in rules_body, f"Ontology Rules doc is missing '{label}'"


def _menu_item_ids(menu_id: str) -> set[str]:
    return {
        item["id"]
        for group in _menus()[menu_id]["groups"]
        for item in group["items"]
    }


def test_owl_and_r2rml_are_designer_exports_not_sidebar_items():
    """OWL and Mapping R2RML live on Studio toolbars, not as sidebar sections."""
    ontology_ids = _menu_item_ids("ontology")
    mapping_ids = {
        item["id"]
        for group in _menus()["digitaltwin"]["groups"]
        if group["id"] == "digitaltwin-management"
        for item in group["items"]
    }
    ontology_group_ids = {g["id"] for g in _menus()["ontology"]["groups"]}

    assert "owl" not in ontology_ids
    assert "ontology-w3c" not in ontology_group_ids
    assert "r2rml" not in mapping_ids
    assert "sparksql" not in mapping_ids
    assert "information" not in _menu_item_ids("digitaltwin")
    assert "design" not in mapping_ids

    ontology_designer = _ONTOLOGY_DESIGNER.read_text(encoding="utf-8")
    mapping_designer = _MAPPING_TOOLBAR.read_text(encoding="utf-8")
    assert 'id="mapDownloadOwl"' not in ontology_designer
    assert "aria-label=\"Export OWL\"" not in ontology_designer
    assert 'id="mappingExportR2RMLBtn"' in mapping_designer
    assert "aria-label=\"Export R2RML\"" in mapping_designer

    help_html = _help_html()
    assert "W3C Standards &rarr; OWL" not in help_html
    assert "Download OWL" not in help_html
    assert "Export</strong>" in help_html
