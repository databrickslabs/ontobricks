"""Home "Context ecosystem" canvas: every context, bridges and virtual links, resizable.

The graph model (``registry-bridges-model.js``) is pure, so it is executed under
node. Markup, CSS and the canvas wiring in ``registry.js`` are pinned by contracts.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

_FRONT = Path(__file__).resolve().parents[3] / "src" / "front"
_MODEL_JS = _FRONT / "static" / "registry" / "js" / "registry-bridges-model.js"
_REGISTRY_JS = _FRONT / "static" / "registry" / "js" / "registry.js"
_REGISTRY_CSS = _FRONT / "static" / "registry" / "css" / "registry.css"
_HOME_CSS = _FRONT / "static" / "home" / "css" / "home.css"
_HOME = _FRONT / "templates" / "home.html"
_PARTIAL = _FRONT / "templates" / "partials" / "registry" / "_registry_bridges.html"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# Graph model (node)
# ---------------------------------------------------------------------------

_HARNESS = """
const fs = require('fs');
global.window = {};
eval(fs.readFileSync(__SOURCE__, 'utf8'));
const model = window.RegistryBridgesModel.buildGraphModel(__DOMAINS__);
process.stdout.write(JSON.stringify(model));
"""

needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="node is required")


def _model(domains):
    script = _HARNESS.replace("__SOURCE__", json.dumps(str(_MODEL_JS))).replace(
        "__DOMAINS__", json.dumps(domains)
    )
    out = subprocess.run(
        ["node", "-e", script], capture_output=True, text=True, check=True, timeout=30
    )
    return json.loads(out.stdout)


def _group(model, name):
    return next(g for g in model["domainGroups"] if g["id"] == name)


def _bridge(target_domain, target_class, source_class="Client", label=""):
    return {
        "source_class": source_class, "source_emoji": "🧑",
        "target_domain": target_domain, "target_class_name": target_class,
        "target_class_uri": "", "label": label,
    }


def _virtual(cls, source_domain, emoji="🧑", source_class=None):
    return {
        "class": cls, "class_uri": "", "emoji": emoji,
        "source_domain": source_domain, "source_class_name": source_class or cls,
        "source_class_uri": "",
    }


@needs_node
class TestGraphModel:
    def test_every_context_is_a_group_even_without_any_link(self):
        model = _model([
            {"name": "alone", "bridges": [], "virtual_links": []},
            {"name": "sales", "bridges": [_bridge("crm", "Contact")], "virtual_links": []},
            {"name": "crm"},
        ])
        assert {g["id"] for g in model["domainGroups"]} == {"alone", "sales", "crm"}
        assert _group(model, "alone")["entities"] == []

    def test_no_context_gives_an_empty_model(self):
        model = _model([])
        assert model["domainGroups"] == [] and model["links"] == []

    def test_bridge_is_a_bridge_link_between_entities(self):
        model = _model([
            {"name": "sales", "bridges": [_bridge("crm", "Contact", label="same person")]},
            {"name": "crm"},
        ])
        (link,) = model["links"]
        assert link["kind"] == "bridge"
        assert (link["sourceId"], link["targetId"]) == ("sales::Client", "crm::Contact")
        assert (link["sourceDomain"], link["targetDomain"]) == ("sales", "crm")
        assert link["label"] == "same person"

    def test_virtual_link_points_from_the_referencing_entity_to_the_source(self):
        model = _model([
            {"name": "sales", "bridges": [], "virtual_links": []},
            {"name": "billing", "bridges": [], "virtual_links": [_virtual("Client", "sales")]},
        ])
        (link,) = model["links"]
        assert link["kind"] == "virtual"
        assert (link["sourceId"], link["targetId"]) == ("billing::Client", "sales::Client")
        assert (link["sourceDomain"], link["targetDomain"]) == ("billing", "sales")
        assert model["entities"]["billing::Client"]["virtual"] is True
        assert model["entities"]["sales::Client"]["virtual"] is False
        assert _group(model, "sales")["entities"] == ["Client"]
        assert _group(model, "billing")["entities"] == ["Client"]

    def test_links_to_a_context_missing_from_the_registry_are_kept_and_flagged(self):
        # Stale target (deleted/renamed context): the bridge must still be drawn.
        model = _model([
            {"name": "billing",
             "bridges": [_bridge("gone", "Contact")],
             "virtual_links": [_virtual("Client", "deleted_ctx")]},
        ])
        groups = {g["id"]: g for g in model["domainGroups"]}
        assert set(groups) == {"billing", "gone", "deleted_ctx"}
        assert groups["billing"]["missing"] is False
        assert groups["gone"]["missing"] is True
        assert groups["deleted_ctx"]["missing"] is True
        assert sorted(l["kind"] for l in model["links"]) == ["bridge", "virtual"]
        assert groups["gone"]["entities"] == ["Contact"]

    def test_registered_contexts_are_never_flagged_missing(self):
        model = _model([
            {"name": "sales", "bridges": [_bridge("crm", "Contact")]},
            {"name": "crm"},
        ])
        assert not any(g["missing"] for g in model["domainGroups"])

    def test_bridges_and_virtual_links_coexist_on_one_entity(self):
        model = _model([{
            "name": "billing",
            "bridges": [_bridge("crm", "Contact")],
            "virtual_links": [_virtual("Client", "sales")],
        }, {"name": "crm"}, {"name": "sales"}])
        assert sorted(link["kind"] for link in model["links"]) == ["bridge", "virtual"]

    def test_real_emoji_wins_over_the_placeholder_whatever_the_order(self):
        placeholder_first = _model([
            {"name": "billing", "virtual_links": [_virtual("Client", "sales")]},
            {"name": "sales", "bridges": [_bridge("crm", "Contact", source_class="Client")]},
            {"name": "crm"},
        ])
        placeholder_last = _model([
            {"name": "sales", "bridges": [_bridge("crm", "Contact", source_class="Client")]},
            {"name": "billing", "virtual_links": [_virtual("Client", "sales")]},
            {"name": "crm"},
        ])
        for model in (placeholder_first, placeholder_last):
            assert model["entities"]["sales::Client"]["emoji"] == "🧑"

    def test_virtual_link_to_itself_or_without_source_is_ignored(self):
        model = _model([{
            "name": "billing",
            "virtual_links": [_virtual("Client", "billing"), _virtual("Order", "")],
        }])
        assert model["links"] == []

    def test_contexts_keep_the_order_of_the_registry_list(self):
        model = _model([{"name": n} for n in ("b", "a", "c")])
        assert [g["id"] for g in model["domainGroups"]] == ["b", "a", "c"]


# ---------------------------------------------------------------------------
# Template, CSS and canvas wiring
# ---------------------------------------------------------------------------


@needs_node
class TestGraphBackend:
    def test_each_context_carries_its_graph_backend(self):
        model = _model([
            {"name": "sales", "graph_backend": "lakebase", "bridges": [_bridge("crm", "Contact")]},
            {"name": "crm", "graph_backend": "databricks"},
            {"name": "ops", "graph_backend": "none"},
        ])
        groups = {g["id"]: g for g in model["domainGroups"]}
        assert groups["sales"]["graphBackend"] == "lakebase"
        assert groups["crm"]["graphBackend"] == "databricks"
        assert groups["ops"]["graphBackend"] == "none"

    def test_context_only_named_by_a_link_has_no_backend(self):
        model = _model([{"name": "sales", "bridges": [_bridge("gone", "Contact")]}])
        assert _group(model, "gone")["graphBackend"] == ""


def test_canvas_badges_each_context_with_its_backend_icon():
    js = _read(_REGISTRY_JS)
    assert "const BACKEND_BADGES" in js
    for key in ("lakebase", "databricks", "neo4j", "none"):
        assert f"        {key}: {{" in js
    assert "/static/global/img/lakebase-icon.svg" in js
    assert "/static/global/img/lakehouse-icon.png" in js
    assert "/static/global/img/neo4j-icon.svg" in js
    # Top-left of the bubble, and never on a context missing from the registry.
    assert "-domain._r * Math.SQRT1_2" in js
    assert "BACKEND_BADGES[domain.graphBackend]" in js
    assert "!domain.missing" in js
    assert "'bridges-domain-backend'" in js


def test_card_is_titled_context_ecosystem_not_bridges():
    partial = _read(_PARTIAL)
    start = partial.index('id="homeBridgesTitle"')
    title = partial[partial.index(">", start):partial.index("</h4>")]
    assert "Context ecosystem" in title
    assert "Bridges" not in title
    assert 'aria-labelledby="homeBridgesTitle"' in partial


def test_canvas_has_a_legend_with_both_arrow_kinds():
    partial = _read(_PARTIAL)
    start = partial.index('id="bridgesLegend"')
    legend = partial[start:partial.index("</div>", start)]
    assert "Bridge" in legend
    assert "Virtual link" in legend
    css = _read(_REGISTRY_CSS)
    assert ".bridges-legend" in css
    assert ".bridges-graph-edge.virtual" in css


def test_canvas_has_an_accessible_height_handle_inside_the_container():
    partial = _read(_PARTIAL)
    container = partial.index('id="bridgesGraphContainer"')
    handle = partial.index('id="bridgesResizeHandle"')
    assert handle > partial.index('id="bridgesGraph"') > container
    tag = partial[partial.rindex("<", 0, handle):partial.index(">", handle)]
    assert 'role="separator"' in tag
    assert 'aria-orientation="horizontal"' in tag
    assert 'tabindex="0"' in tag
    assert "aria-label=" in tag
    css = _read(_REGISTRY_CSS)
    assert ".bridges-resize-handle" in css
    assert "ns-resize" in css
    assert "focus-visible" in css[css.index(".bridges-resize-handle"):]
    # Default height is a CSS fallback; the handle overrides it inline.
    assert "#homeBridges #bridgesGraphContainer" in _read(_HOME_CSS)


def test_registry_js_resizes_by_pointer_and_keyboard_and_remembers_the_height():
    js = _read(_REGISTRY_JS)
    assert "BRIDGES_HEIGHT_KEY" in js
    assert "'pointerdown'" in js and "setPointerCapture" in js
    assert "'ArrowUp'" in js and "'ArrowDown'" in js
    assert "'dblclick'" in js
    # The diagram is re-laid out for the new size (debounced), not just scaled.
    assert "ResizeObserver" in js


def test_registry_js_always_draws_every_context_and_both_arrow_kinds():
    js = _read(_REGISTRY_JS)
    assert "No bridges defined in any domain" not in js
    assert "RegistryBridgesModel.buildGraphModel" in js
    assert "function _buildGraphModel" not in js
    assert "bridges-arrowhead-virtual" in js
    assert "virtual_links" in js
    assert "forceSimulation" in js

    model = _read(_MODEL_JS)
    assert "entities.size > 0" not in model


def test_home_loads_the_model_script_before_registry_needs_it():
    html = _read(_HOME)
    assert "registry/js/registry-bridges-model.js" in html


def test_only_the_canvas_is_white_the_card_around_it_is_transparent():
    reg = _read(_REGISTRY_CSS)
    block = reg[reg.index("#bridgesGraph {"):reg.index("}", reg.index("#bridgesGraph {"))]
    assert "background: #ffffff" in block
    home = _read(_HOME_CSS)
    card = home[home.index("#homeBridges > .card {"):]
    card = card[:card.index("}")]
    assert "background: transparent" in card


def test_context_names_are_clickable_and_keyboard_reachable():
    js = _read(_REGISTRY_JS)
    label = js[js.index("The context name opens the version picker"):]
    label = label[:label.index("const count = domain.entities.length")]
    assert "'bridges-domain-label' + (domain.missing ? '' : ' clickable')" in label
    assert ".attr('role', 'button')" in label and ".attr('tabindex', 0)" in label
    assert "nameEl.on('click'" in label and "nameEl.on('keydown'" in label
    assert "'Enter'" in label and "' '" in label
    css = _read(_REGISTRY_CSS)
    clickable = css[css.index(".bridges-domain-label.clickable {"):]
    clickable = clickable[:clickable.index("}")]
    assert "pointer-events: all" in clickable and "cursor: pointer" in clickable
    assert ".bridges-domain-label.clickable:focus-visible" in css


def test_version_popup_lists_versions_or_loads_the_only_one_directly():
    js = _read(_REGISTRY_JS)
    fn = js[js.index("async function _toggleBridgesVersionPopup"):]
    fn = fn[:fn.index("// --- Render: contexts as bubbles")]
    # Versions come from the Browse list rows (no extra endpoint).
    assert "registryDomainRows" in fn
    assert "registryDomainRows = rows" in js
    # One version: close the popup and open it, no picker.
    single = fn[fn.index("versions.length === 1"):]
    assert single.index("_closeBridgesVersionPopup()") < single.index("_openContextVersion(")
    assert single.index("_openContextVersion(") < single.index("bridges-version-item")
    # Several versions: one button per version, the loaded one is flagged.
    assert "'bridges-version-item'" in fn or 'class="bridges-version-item"' in fn
    assert "Loaded" in fn
    # The standard (confirmed) load flow is reused; the loaded version just opens.
    helper = js[js.index("function _openContextVersion"):js.index("async function _toggleBridgesVersionPopup")]
    assert "loadRegistryDomainVersion(domainName, version)" in helper
    assert "navigateToDomainGeneral" in helper


def test_version_popup_is_dismissable_and_accessible():
    js = _read(_REGISTRY_JS)
    assert "role', 'dialog'" in js
    assert "'Escape'" in js and "_closeBridgesVersionPopup(true)" in js
    assert "'pointerdown', _onBridgesPopupOutside, true" in js
    # A re-render of the canvas must not leave an orphan popup.
    render = js[js.index("function _renderBridgesGraph"):]
    assert "_closeBridgesVersionPopup()" in render[:400]
    # Scrolling the popup list itself must not close it.
    assert "_bridgesPopup.contains(event.target)" in js
    css = _read(_REGISTRY_CSS)
    assert ".bridges-version-popup" in css and ".bridges-version-item" in css


def test_summary_bar_and_table_headers_are_not_white():
    css = _read(_REGISTRY_CSS)
    for selector in (".bridges-summary-bar {", ".bridges-domain-header {"):
        block = css[css.index(selector):]
        block = block[:block.index("}")]
        assert "#ffffff" not in block.lower()
        assert "background: transparent" in block


def test_context_name_hover_uses_a_distinct_blue():
    css = _read(_REGISTRY_CSS)
    hover = css[css.index(".bridges-domain-label.clickable:hover"):]
    hover = hover[:hover.index("}")]
    assert "fill: var(--bs-primary" in hover


def _tag(html: str, element_id: str) -> str:
    start = html.index(f'id="{element_id}"')
    return html[html.rindex("<", 0, start):html.index(">", start)]


def _tools(partial: str) -> str:
    start = partial.index('id="bridgesCanvasTools"')
    return partial[start:partial.index("</div>", start)]


def test_canvas_has_top_right_tools_with_zoom_fit_and_expand():
    partial = _read(_PARTIAL)
    # Inside the canvas container (so the tools travel with it into the window),
    # next to the drawing, not in the section header.
    container = partial.index('id="bridgesGraphContainer"')
    graph = partial.index('id="bridgesGraph"')
    tools_at = partial.index('id="bridgesCanvasTools"')
    assert container < tools_at and abs(tools_at - graph) < 400
    assert tools_at > partial.index('id="bridgesLegend"')
    assert "btnExpandBridges" not in partial[:container]
    tools = _tools(partial)
    assert 'role="group"' in _tag(partial, "bridgesCanvasTools")
    for action, title in (("in", "Zoom in"), ("out", "Zoom out"), ("fit", "Fit to view")):
        assert f'data-bridges-zoom="{action}"' in tools
        assert f'title="{title}"' in tools and f'aria-label="{title}"' in tools
    expand = _tag(partial, "btnExpandBridges")
    assert 'data-bs-toggle="modal"' in expand
    assert 'data-bs-target="#bridgesFullscreenModal"' in expand
    assert "title=" in expand and "aria-label=" in expand
    assert "bi-arrows-angle-expand" in tools
    # Refresh stays the only icon-only utility of the section header.
    header = partial[:container]
    assert 'id="btnRefreshBridges"' in header


def test_canvas_tools_sit_in_a_wrapper_around_the_drawing_only():
    partial = _read(_PARTIAL)
    wrap = partial[partial.index('class="bridges-canvas-wrap"'):]
    wrap = wrap[:wrap.index('id="bridgesResizeHandle"')]
    # The drawing is re-rendered (innerHTML cleared): tools must be a sibling.
    assert 'id="bridgesGraph"' in wrap and 'id="bridgesCanvasTools"' in wrap
    css = _read(_REGISTRY_CSS)
    block = css[css.index(".bridges-canvas-wrap {"):]
    block = block[:block.index("}")]
    assert "position: relative" in block
    tools = css[css.index("#bridgesCanvasTools {"):]
    tools = tools[:tools.index("}")]
    assert "position: absolute" in tools and "top:" in tools and "right:" in tools


def test_fullscreen_window_mirrors_the_simple_rule_editor():
    partial = _read(_PARTIAL)
    modal = partial[partial.index('id="bridgesFullscreenModal"'):]
    # Outside the Home section so the Home height rule does not apply to it.
    assert partial.index('id="bridgesFullscreenModal"') > partial.index("</section>")
    assert 'class="modal-dialog modal-fullscreen"' in modal
    assert 'aria-labelledby="bridgesFullscreenTitle"' in _tag(partial, "bridgesFullscreenModal")
    assert "Context ecosystem" in modal[:modal.index("</h5>")]
    # The zoom/fit/expand tools come with the canvas: no second set in the header.
    assert "data-bridges-zoom" not in modal
    assert 'class="btn-close" data-bs-dismiss="modal"' in modal
    assert 'id="bridgesFullscreenBody"' in modal
    css = _read(_REGISTRY_CSS)
    assert "#bridgesFullscreenBody #btnExpandBridges" in css


def test_registry_js_moves_the_live_canvas_into_the_window_and_back():
    js = _read(_REGISTRY_JS)
    block = js[js.index("// --- Wide screen"):]
    block = block[:block.index("// --- Layout:")]
    show = block[block.index("'show.bs.modal'"):block.index("'hidden.bs.modal'")]
    assert "bridgesFullscreenBody" in show and "appendChild(container)" in show
    assert "container.style.height = ''" in show
    hidden = block[block.index("'hidden.bs.modal'"):]
    assert "replaceWith(container)" in hidden
    assert "container.style.height = bridgesInlineHeight" in hidden
    # The tools drive the current D3 zoom (inline and in the window); Fit re-runs the initial fit.
    assert "bridgesCanvasTools" in block and "data-bridges-zoom" in block and "scaleBy" in block
    render = js[js.index("function _renderBridgesGraph"):js.index("function _hashStr")]
    assert "bridgesZoomCtl = { svg, zoom, fit }" in render
    assert "requestAnimationFrame(fit)" in render


def test_tools_need_no_visibility_sync_the_container_already_hides_them():
    js = _read(_REGISTRY_JS)
    assert "_syncBridgesExpand" not in js


def test_version_popup_stays_inside_the_fullscreen_window():
    js = _read(_REGISTRY_JS)
    fn = js[js.index("async function _toggleBridgesVersionPopup"):]
    assert "(anchor.closest('.modal') || document.body).appendChild(popup)" in fn[:1200]
    helper = js[js.index("function _openContextVersion"):js.index("async function _toggleBridgesVersionPopup")]
    assert "bridgesFullscreenModal" in helper and ".hide()" in helper


def test_fullscreen_canvas_fills_the_window_without_the_height_handle():
    css = _read(_REGISTRY_CSS)
    body = css[css.index("#bridgesFullscreenBody {"):]
    body = body[:body.index("}")]
    assert "display: flex" in body and "flex-direction: column" in body
    assert "#bridgesFullscreenBody .bridges-resize-handle" in css


def test_missing_context_bubbles_are_flagged_and_not_clickable():
    js = _read(_REGISTRY_JS)
    assert "domain.missing" in js and "not in registry" in js
    assert "MISSING_CONTEXT_COLOR" in js
    label = js[js.index("The context name opens the version picker"):]
    label = label[:label.index("const count = domain.entities.length")]
    assert "domain.missing ? '' : ' clickable'" in label
    assert ".bridges-domain-group.missing" in _read(_REGISTRY_CSS)


def test_unpublished_toggle_label_follows_its_state():
    """Published only by default: the button offers "View All"; showing all: "View published only"."""
    partial = _read(_PARTIAL)
    js = _read(_REGISTRY_JS)
    assert 'id="btnToggleUnpublishedLabel">View All<' in partial
    handler = js[js.index("getElementById('btnToggleUnpublishedContexts')?.addEventListener"):]
    handler = handler[:handler.index("// --- Layout")]
    assert "getElementById('btnToggleUnpublishedLabel')" in handler
    assert "bridgesShowUnpublished ? 'View published only' : 'View All'" in handler
