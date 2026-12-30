"""Contracts for responsive Registry data loading on the Home tabs."""

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[3]
REGISTRY_JS = REPO_ROOT / "src/front/static/registry/js/registry.js"
HOME_JS = REPO_ROOT / "src/front/static/home/js/home.js"
REGISTRY_MODAL_JS = REPO_ROOT / "src/front/static/global/js/registry-modal.js"


def test_home_tab_events_identify_their_source():
    """Popup section changes are announced once, by the shared opener, for Home tiles."""
    source = HOME_JS.read_text(encoding="utf-8")
    shared = REGISTRY_MODAL_JS.read_text(encoding="utf-8")
    assert "homeRegistryModal" in shared
    assert "dispatchEvent(new CustomEvent('registryModalSectionChanged'" in shared
    assert "addEventListener('registryModalSectionChanged'" in source
    assert "sidebarSectionChanged" not in source


def test_registry_domain_loads_are_deduplicated_and_cached_briefly():
    source = REGISTRY_JS.read_text(encoding="utf-8")
    assert "let domainsLoadPromise = null;" in source
    assert "const DOMAINS_CACHE_TTL_MS = 15000;" in source
    assert "if (domainsLoadPromise) return domainsLoadPromise;" in source
    assert "loadRegistryDomains(true)" in source


def test_registry_bridges_prefetch_with_request_deduplication():
    source = REGISTRY_JS.read_text(encoding="utf-8")
    assert "let bridgesLoadPromise = null;" in source
    assert "if (bridgesLoadPromise) return bridgesLoadPromise;" in source
    # Bridges live on the page (not a popup tab): no section-switch trigger.
    assert "if (section === 'bridges') {" not in source
    assert "loadRegistryBridges(true)" in source


def test_home_prefetches_domains_before_bridges_and_sets_context_tile_count():
    """Contexts win the Home network queue; tile count comes from domains."""
    source = REGISTRY_JS.read_text(encoding="utf-8")
    assert "homeCountContexts" in source
    assert "loadRegistryDomains()" in source
    # Bridges prefetch is chained after domains settle on Home.
    assert ".finally(() => loadRegistryBridges())" in source or \
        ".finally(() => { loadRegistryBridges(); })" in source
    # The canvas is on the page, so there is no separate deep-link load path.
    assert "urlSection" not in source


def test_home_js_does_not_fetch_list_projects_for_tile_count():
    source = HOME_JS.read_text(encoding="utf-8")
    assert "/domain/list-projects" not in source
    assert "loadContextCount" not in source


def test_domain_mutations_invalidate_prefetched_bridges():
    source = REGISTRY_JS.read_text(encoding="utf-8")
    assert "function invalidateRegistryBridges()" in source
    assert source.count("invalidateRegistryBridges();") >= 3
