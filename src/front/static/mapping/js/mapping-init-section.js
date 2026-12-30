/**
 * Pre-render section switcher: reads ?section= from the URL and injects
 * a temporary <style> so the correct sidebar section is visible on first
 * paint, avoiding a flash of the default section.
 *
 * The Mapping page was merged into Graph → Management → Prepare (Visual and
 * List are Prepare tabs, the former Informations content is the Prepare tab).
 * Legacy Mapping deep-links are remapped here to ``?section=sync&tab=…`` (the
 * server redirects them too; this covers client-built URLs and cached pages):
 *   section=design&tab=informations|visual|list, information, import,
 *   manual (→ list), autoassign / diagnostics (modal opens via JS).
 */
(function() {
    const urlParams = new URLSearchParams(window.location.search);
    let initialSection = urlParams.get('section');
    let tab = urlParams.get('tab');
    let remapped = false;
    const LEGACY_TABS = { informations: 'build', visual: 'visual', list: 'list', manual: 'list' };
    if (initialSection === 'design') {
        initialSection = 'sync';
        tab = LEGACY_TABS[tab] || 'build';
        remapped = true;
    }
    // Legacy Mapping → General / Import pages → Prepare tab.
    if (initialSection === 'information' || initialSection === 'import') {
        initialSection = 'sync';
        tab = 'build';
        remapped = true;
    }
    // Legacy Manual sidebar → Prepare → List tab.
    if (initialSection === 'manual') {
        initialSection = 'sync';
        tab = 'list';
        remapped = true;
    }
    // Legacy Auto-Map page → stay on default/current section; modal opens via JS.
    if (initialSection === 'autoassign') {
        initialSection = urlParams.get('fallback') || 'sync';
        window.__OB_OPEN_MAPPING_AUTOMAP = true;
    }
    // Legacy Diagnostics page → stay on default/current section; modal opens via JS.
    if (initialSection === 'diagnostics') {
        initialSection = urlParams.get('fallback') || 'sync';
        window.__OB_OPEN_MAPPING_DIAGNOSTICS = true;
    }
    if (remapped) {
        // Canonical URL first: the tab bar (domain-runs.js) reads ?tab= from it.
        urlParams.set('section', initialSection);
        urlParams.set('tab', tab);
        window.history.replaceState(window.history.state, '', window.location.pathname + '?' + urlParams.toString());
    }
    if (initialSection) {
        const style = document.createElement('style');
        style.id = 'initial-section-style';
        style.textContent =
            '.sidebar-section { display: none !important; }' +
            ' #' + initialSection + '-section { display: flex !important; }' +
            ' .nav-link.active { background: transparent !important; border-left-color: transparent !important; }' +
            ' .nav-link[data-section="' + initialSection + '"] { background: rgba(0, 0, 0, 0.15) !important; border-left-color: #333 !important; }';
        document.head.appendChild(style);
    }
})();
