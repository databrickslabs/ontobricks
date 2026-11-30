/**
 * OntoBricks - domain-information.js
 * Extracted from domain templates per code_instructions.txt
 */

let currentDomainFolder = null;

// The hidden select remains the single persistence-compatible value source.
// Native radio cards mirror it and dispatch its existing change pipeline.
function syncGraphBackendCards() {
    const backendSelect = document.getElementById('domainGraphBackend');
    if (!backendSelect) return;
    document.querySelectorAll('.domain-backend-option').forEach(option => {
        option.checked = option.value === backendSelect.value;
    });
}

function syncGraphBackendCardEditability() {
    const backendSelect = document.getElementById('domainGraphBackend');
    if (!backendSelect) return;
    const readOnly = [
        'read-only-version',
        'role-viewer',
        'read-only-locked'
    ].some(className => document.body.classList.contains(className));
    document.querySelectorAll('.domain-backend-option').forEach(option => {
        option.disabled = readOnly || backendSelect.disabled;
    });
}

function initGraphBackendCards() {
    const backendSelect = document.getElementById('domainGraphBackend');
    if (!backendSelect) return;
    document.querySelectorAll('.domain-backend-option').forEach(option => {
        option.addEventListener('change', () => {
            if (!option.checked) return;
            backendSelect.value = option.value;
            backendSelect.dispatchEvent(new Event('change', { bubbles: true }));
        });
    });
    syncGraphBackendCards();
    syncGraphBackendCardEditability();
    new MutationObserver(syncGraphBackendCardEditability).observe(document.body, {
        attributes: true,
        attributeFilter: ['class']
    });
}

// Show the Neo4j connection selector only when the backend is Neo4j.
function toggleNeo4jDatabaseSection() {
    const backend = (document.getElementById('domainGraphBackend') || {}).value;
    const section = document.getElementById('neo4jDatabaseSection');
    if (!section) return;
    section.classList.toggle('d-none', backend !== 'neo4j');
}

/** Reveal the selector and fill it from Settings when the backend is Neo4j. */
function syncNeo4jConnectionSection() {
    toggleNeo4jDatabaseSection();
    const backend = (document.getElementById('domainGraphBackend') || {}).value;
    if (backend === 'neo4j') loadNeo4jDatabases();
}

// Show the materialization picker only for Lakehouse: it is the one backend
// whose ..._data relation can be a view rather than a copy.
function toggleLakehouseMaterializationSection() {
    const backend = (document.getElementById('domainGraphBackend') || {}).value;
    const section = document.getElementById('lakehouseMaterializationSection');
    if (!section) return;
    section.classList.toggle('d-none', backend !== 'databricks');
}

function toggleSearchCacheSection() {
    const backend = (document.getElementById('domainGraphBackend') || {}).value;
    const section = document.getElementById('searchCacheSection');
    if (!section) return;
    const show = backend === 'databricks' || backend === 'lakebase';
    section.classList.toggle('d-none', !show);
}

// Lakehouse + "Virtual Graph (no copy)": the triple relation is a live view, so
// the Search cache companions are separate Delta tables that nothing refreshes
// automatically yet.
function isVirtualLakehouse() {
    const backend = (document.getElementById('domainGraphBackend') || {}).value;
    const materialization = (document.getElementById('domainLakehouseMaterialization') || {}).value;
    return backend === 'databricks' && materialization !== 'table';
}

// Called when the user picks Lakehouse or Virtual Graph (no copy): the cache
// is switched off by default. The user can still turn it back on (with a warning).
function applyVirtualLakehouseCacheDefault() {
    if (!isVirtualLakehouse()) return;
    const cacheEl = document.getElementById('domainGraphCacheEnabled');
    if (!cacheEl || !cacheEl.checked) return;
    cacheEl.checked = false;
    cacheEl.dataset.userEdited = '1';
    refreshSearchCacheStatusLine();
}

function refreshSearchCacheStatusLine(state) {
    const line = document.getElementById('searchCacheStatusLine');
    const enabledEl = document.getElementById('domainGraphCacheEnabled');
    if (!line || !enabledEl) return;
    const enabled = enabledEl.checked;
    const resolved = state || enabledEl.dataset.cacheState || 'pending_refresh';
    if (!enabled) {
        line.textContent = 'Off — live reads';
        return;
    }
    if (resolved === 'ready') {
        line.textContent = 'On — using cached indexes';
        return;
    }
    line.textContent = 'On — rebuild or Refresh cache required (live reads until then)';
}

// A "No Backend" domain is ontology-only: every graph MCP tool is unchecked
// and locked, and the explanatory notice is revealed. Switching back to a real
// backend re-enables (and re-checks) the graph tools to their default state.
function applyGraphlessConstraints() {
    const backend = (document.getElementById('domainGraphBackend') || {}).value;
    const graphless = backend === 'none';
    syncGraphBackendCards();

    const notice = document.getElementById('noBackendNotice');
    if (notice) notice.classList.toggle('d-none', !graphless);

    [
        'graphBackendMigrationNotice',
        'dualKnowledgeGraphSection',
        'tripleStoreGatewaySection',
        'graphAccessInfoSection'
    ].forEach(sectionId => {
        const section = document.getElementById(sectionId);
        if (section) section.classList.toggle('d-none', graphless);
    });

    document.querySelectorAll('.js-mcp-tool[data-requires-graph="true"]').forEach(el => {
        el.disabled = graphless;
        el.checked = !graphless;
    });
    if (typeof syncMcpSelectAll === 'function') syncMcpSelectAll();

    // Show only the access/permissions detail for the selected backend.
    document.querySelectorAll('.graph-access-detail').forEach(el => {
        el.classList.toggle('d-none', el.dataset.backend !== backend);
    });
}

// Populate the Neo4j connection dropdown from Settings named connections.
// In-flight guard: the section toggle fires on init and on every backend
// change, so without it a single reveal would issue several identical fetches.
let _neo4jConnectionsLoading = null;

async function loadNeo4jDatabases(forceRefresh) {
    if (_neo4jConnectionsLoading && !forceRefresh) return _neo4jConnectionsLoading;
    _neo4jConnectionsLoading = _loadNeo4jConnectionOptions();
    try {
        return await _neo4jConnectionsLoading;
    } finally {
        _neo4jConnectionsLoading = null;
    }
}

async function _loadNeo4jConnectionOptions() {
    const select = document.getElementById('domainNeo4jDatabase');
    const help = document.getElementById('neo4jDatabaseHelp');
    if (!select) return;
    if (help) help.innerHTML = '<span class="text-muted">Loading connections…</span>';
    try {
        const resp = await fetch('/settings/graph-engine/neo4j-connections', { credentials: 'same-origin' });
        const data = await resp.json();
        if (!data || !data.success) throw new Error((data && data.error) || 'request failed');
        const connections = data.connections || [];
        const names = connections.map(c => (c && c.name) ? String(c.name) : '').filter(Boolean);
        // Read the target selection only now: /domain/info may have supplied
        // the persisted name while this request was in flight. A pick the user
        // just made outranks the last persisted value.
        const saved = select.value || select.dataset.savedValue || '';
        select.innerHTML = '';
        select.add(new Option('— Select a Neo4j connection —', '', true, !saved));
        select.options[0].disabled = true;
        names.forEach(n => select.add(new Option(n, n)));
        if (saved && names.indexOf(saved) === -1) {
            select.add(new Option(saved + ' (missing in Settings)', saved));
        }
        if (saved) select.value = saved;
        if (help) {
            help.innerHTML = names.length
                ? '<span class="text-success"><i class="bi bi-check-circle me-1"></i>' + names.length + ' connection(s) in Settings → Neo4j</span>'
                : '<span class="text-warning"><i class="bi bi-exclamation-triangle me-1"></i>No Neo4j connections yet — add one under Settings → Neo4j.</span>';
        }
    } catch (e) {
        if (help) help.innerHTML = '<span class="text-danger"><i class="bi bi-exclamation-triangle me-1"></i>' + (e.message || 'Could not list connections') + '</span>';
    }
}

function setSelectedLlmEndpoint(endpointName, endpointKind = '') {
    const nameInput = document.getElementById('domainLlmEndpoint');
    const kindInput = document.getElementById('domainLlmEndpointKind');
    const display = document.getElementById('domainLlmEndpointDisplay');
    if (!nameInput || !kindInput || !display) return;
    nameInput.value = endpointName || '';
    kindInput.value = endpointKind || '';
    display.value = endpointName || '';
}

async function browseLlmEndpoints() {
    const nameInput = document.getElementById('domainLlmEndpoint');
    const kindInput = document.getElementById('domainLlmEndpointKind');
    if (!nameInput || !kindInput || typeof openLlmEndpointPicker !== 'function') return;
    const selected = await openLlmEndpointPicker({
        name: nameInput.value,
        kind: kindInput.value
    });
    if (!selected) return;
    setSelectedLlmEndpoint(selected.name, selected.kind);
    nameInput.dataset.userEdited = '1';
    nameInput.dispatchEvent(new Event('change', { bubbles: true }));
    kindInput.dispatchEvent(new Event('change', { bubbles: true }));
}

// Create a new version
async function createNewVersion() {
    try {
        const confirmed = await showConfirmDialog({
            title: 'Create New Version',
            message: 'This will copy the current version and increment the version number. Continue?',
            confirmText: 'Create Version',
            confirmClass: 'btn-primary',
            icon: 'plus-circle'
        });
        if (!confirmed) return;
        
        showNotification('Creating new version...', 'info', 2000);
        
        const response = await fetch('/domain/create-version', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            credentials: 'same-origin'
        });
        
        const data = await response.json();
        
        if (data.success) {
            showNotification(`Version ${data.new_version} created successfully!`, 'success');
            // Add new version to dropdown and select it
            const versionSelect = document.getElementById('domainVersionSelect');
            const newOption = document.createElement('option');
            newOption.value = data.new_version;
            newOption.textContent = `v${data.new_version}`;
            // Insert at the beginning (latest first)
            versionSelect.insertBefore(newOption, versionSelect.firstChild);
            versionSelect.value = data.new_version;
            if (typeof invalidateDomainCaches === 'function') invalidateDomainCaches();
            // Reload page to refresh status
            window.location.reload();
        } else {
            showNotification('Error: ' + data.message, 'error');
        }
    } catch (error) {
        showNotification('Error: ' + error.message, 'error');
    }
}

// Update the version display label and hidden input
function populateVersionDropdown(versions, currentVersion) {
    const versionHidden = document.getElementById('domainVersionSelect');
    const versionDisplay = document.getElementById('domainVersionDisplay');

    if (versionHidden) versionHidden.value = currentVersion;
    if (versionDisplay) versionDisplay.value = `v${currentVersion}`;
}

// No-op: version selector has been replaced by a read-only label
function enableVersionSelector() {}

// Update UI based on version status (latest = editable, older = read-only)
function updateVersionStatusUI(isActive, version, hasRegistry) {
    const domainNameInput = document.getElementById('domainName');
    const domainNameHint = document.getElementById('domainNameHint');

    const editableFields = document.querySelectorAll('.domain-editable:not(#domainName)');
    const baseUriToggle = document.getElementById('baseUriCustomToggle');

    const versionDisplay = document.getElementById('domainVersionDisplay');
    const versionHidden = document.getElementById('domainVersionSelect');
    if (versionDisplay) versionDisplay.value = `v${version}`;
    if (versionHidden) versionHidden.value = version;

    if (hasRegistry && domainNameInput) {
        domainNameInput.disabled = true;
        domainNameInput.readOnly = true;
        domainNameInput.style.backgroundColor = '#e9ecef';
        if (domainNameHint) {
            domainNameHint.innerHTML = '<i class="bi bi-lock"></i> Locked (used as folder name in the registry)';
        }
    }
    
    if (isActive) {
        editableFields.forEach(el => {
            el.disabled = false;
            if (el.tagName === 'BUTTON') {
                el.classList.remove('disabled');
            }
        });
        if (baseUriToggle) baseUriToggle.disabled = false;
    } else {
        editableFields.forEach(el => {
            el.disabled = true;
            if (el.tagName === 'BUTTON') {
                el.classList.add('disabled');
            }
        });
        if (baseUriToggle) baseUriToggle.disabled = true;
        
        if (domainNameInput) {
            domainNameInput.disabled = true;
        }
    }
    
    if (typeof applyBaseUriMode === 'function') {
        applyBaseUriMode();
    }
}

/**
 * Hydrate Context → Configuration (version status, LLM, graph backend, …).
 * Deferred until that section is shown so Context → Home opens without waiting
 * on these registry / domain-info round-trips.
 */
let _informationHydrated = false;
async function hydrateInformationSection() {
    if (_informationHydrated) return;
    _informationHydrated = true;
    try {
        const [statusData, infoData] = await Promise.all([
            fetchOnce('/domain/version-status').catch(() => null),
            fetchOnce('/domain/info').catch(() => null)
        ]);

        if (statusData && statusData.success) {
            // Editability depends only on lifecycle status (DRAFT), not on
            // whether this is the latest version. Older DRAFT versions edit.
            const editable = (statusData.status || 'DRAFT') === 'DRAFT';
            updateVersionStatusUI(editable, statusData.version, statusData.has_registry);
            syncGraphBackendCardEditability();
            populateVersionDropdown(statusData.available_versions, statusData.version);
            const sf = statusData.domain_folder || statusData.project_folder;
            if (sf) {
                currentDomainFolder = sf;
            }
        }

        if (infoData && infoData.success) {
            const inf = infoData.domain_folder || infoData.project_folder;
            if (inf && !currentDomainFolder) {
                currentDomainFolder = inf;
            }
            const llmNameInput = document.getElementById('domainLlmEndpoint');
            if (llmNameInput && !llmNameInput.dataset.userEdited
                    && infoData.info && infoData.info.llm_endpoint) {
                setSelectedLlmEndpoint(
                    infoData.info.llm_endpoint,
                    infoData.info.llm_endpoint_kind || ''
                );
            }
            const graphBackendEl = document.getElementById('domainGraphBackend');
            // Skip once the user has touched the field: this fetch reflects
            // whatever was persisted *before* the page loaded, so applying it
            // after an edit would silently revert the user's pick (see the
            // dirty-flag wiring above).
            if (graphBackendEl && !graphBackendEl.dataset.userEdited
                    && infoData.info && infoData.info.graph_backend) {
                graphBackendEl.value = infoData.info.graph_backend;
                syncGraphBackendCards();
            }
            const neo4jDbEl = document.getElementById('domainNeo4jDatabase');
            if (neo4jDbEl && !neo4jDbEl.dataset.userEdited
                    && infoData.info && infoData.info.neo4j_connection) {
                const saved = infoData.info.neo4j_connection;
                if (![...neo4jDbEl.options].some(o => o.value === saved)) {
                    neo4jDbEl.add(new Option(saved, saved, true, true));
                }
                neo4jDbEl.value = saved;
                neo4jDbEl.dataset.savedValue = saved;
            }
            const materializationEl = document.getElementById('domainLakehouseMaterialization');
            if (materializationEl && !materializationEl.dataset.userEdited
                    && infoData.info && infoData.info.lakehouse_materialization) {
                materializationEl.value = infoData.info.lakehouse_materialization;
                materializationEl.dataset.savedValue = infoData.info.lakehouse_materialization;
            }
            const cacheEl = document.getElementById('domainGraphCacheEnabled');
            if (cacheEl && !cacheEl.dataset.userEdited && infoData.info) {
                if (typeof infoData.info.graph_cache_enabled === 'boolean') {
                    cacheEl.checked = infoData.info.graph_cache_enabled;
                    cacheEl.dataset.savedValue = infoData.info.graph_cache_enabled ? 'true' : 'false';
                }
                if (infoData.info.graph_cache_state) {
                    cacheEl.dataset.cacheState = infoData.info.graph_cache_state;
                }
            }
            const scopeEl = document.getElementById('domainIdentityScope');
            if (scopeEl && !scopeEl.dataset.userEdited && infoData.info && infoData.info.identity_scope) {
                scopeEl.value = infoData.info.identity_scope;
                scopeEl.dataset.savedValue = infoData.info.identity_scope;
            }
            syncNeo4jConnectionSection();
            toggleLakehouseMaterializationSection();
            toggleSearchCacheSection();
            refreshSearchCacheStatusLine();
            applyGraphlessConstraints();
        }

        // The DT panel reads catalog/schema from the dropdown rendering of
        // version-status; rerun once after status is applied so the FQNs
        // line up with the real registry config.
        refreshDtNamesFromForm();

        // Re-enable version selector after a short delay to override any global disabling
        setTimeout(enableVersionSelector, 100);
    } catch (e) {
        _informationHydrated = false;
        console.log('Could not fetch context status:', e);
    }
}

window.hydrateInformationSection = hydrateInformationSection;

// Bind Configuration controls on page load; hydrate data only when that
// section is (or becomes) active.
document.addEventListener('DOMContentLoaded', function() {
    refreshDtNamesFromForm();

    // Re-derive the DT names whenever the Triple Store tab is shown
    // (panel is initially hidden) and whenever the user commits a
    // change to the domain name (on blur / Enter, NOT per-keystroke).
    const tsTab = document.getElementById('tab-triplestore');
    if (tsTab) {
        tsTab.addEventListener('shown.bs.tab', refreshDtNamesFromForm);
    }
    const nameEl = document.getElementById('domainName');
    if (nameEl) {
        nameEl.addEventListener('change', refreshDtNamesFromForm);
        nameEl.addEventListener('blur', refreshDtNamesFromForm);
        if (typeof checkDomainNameAvailability === 'function') {
            nameEl.addEventListener('blur', () => checkDomainNameAvailability(nameEl));
        }
    }
    const versionEl = document.getElementById('domainVersionSelect');
    if (versionEl) {
        versionEl.addEventListener('change', refreshDtNamesFromForm);
    }
    const graphBackendEl = document.getElementById('domainGraphBackend');
    const neo4jDbElInit = document.getElementById('domainNeo4jDatabase');
    if (graphBackendEl) {
        graphBackendEl.addEventListener('change', refreshDtNamesFromForm);
        graphBackendEl.addEventListener('change', syncNeo4jConnectionSection);
        graphBackendEl.addEventListener('change', toggleLakehouseMaterializationSection);
        graphBackendEl.addEventListener('change', toggleSearchCacheSection);
        graphBackendEl.addEventListener('change', applyVirtualLakehouseCacheDefault);
        graphBackendEl.addEventListener('change', applyGraphlessConstraints);
        graphBackendEl.addEventListener('change', () => {
            graphBackendEl.dataset.userEdited = '1';
        });
    }
    if (neo4jDbElInit) {
        neo4jDbElInit.addEventListener('change', () => {
            neo4jDbElInit.dataset.userEdited = '1';
        });
    }
    const materializationElInit = document.getElementById('domainLakehouseMaterialization');
    if (materializationElInit) {
        materializationElInit.addEventListener('change', () => {
            materializationElInit.dataset.userEdited = '1';
            applyVirtualLakehouseCacheDefault();
        });
    }
    const cacheElInit = document.getElementById('domainGraphCacheEnabled');
    if (cacheElInit) {
        cacheElInit.addEventListener('change', async () => {
            cacheElInit.dataset.userEdited = '1';
            if (cacheElInit.checked && isVirtualLakehouse()) {
                const confirmed = await showConfirmDialog({
                    title: 'Search cache refresh is not automatic',
                    messageHtml: 'With <strong>Virtual Graph (no copy)</strong>, the Search cache '
                        + 'is <strong>not</strong> refreshed automatically (yet). When your source '
                        + 'data changes, the cache goes stale until you refresh it yourself '
                        + '(<strong>Refresh cache</strong> in Build &rarr; Cache, or a rebuild). '
                        + 'Its refresh must be managed separately.',
                    confirmText: 'Enable cache anyway',
                    cancelText: 'Keep disabled',
                    confirmClass: 'btn-warning',
                    icon: 'exclamation-triangle'
                });
                if (!confirmed) cacheElInit.checked = false;
            }
            refreshSearchCacheStatusLine();
        });
    }
    initGraphBackendCards();
    syncNeo4jConnectionSection();
    toggleLakehouseMaterializationSection();
    toggleSearchCacheSection();
    applyGraphlessConstraints();
    const refreshDbBtn = document.getElementById('btnRefreshNeo4jDatabases');
    if (refreshDbBtn) {
        refreshDbBtn.addEventListener('click', () => loadNeo4jDatabases(true));
    }
    const llmBrowse = document.getElementById('domainLlmBrowse');
    if (llmBrowse) {
        llmBrowse.addEventListener('click', browseLlmEndpoints);
    }

    const initialSection = new URLSearchParams(window.location.search).get('section') || 'home';
    if (initialSection === 'information') {
        hydrateInformationSection();
    }
    document.addEventListener('sidebarSectionChanged', function (e) {
        if (e.detail?.section === 'information') {
            hydrateInformationSection();
        }
    });
});


/**
 * Lowercase slug with non ``[a-z0-9_]`` replaced by ``_`` — matches
 * the triple-store / snapshot *table* naming helpers in the backend.
 * The **registry folder** slug uses ``sanitize_domain_folder`` instead
 * (non-alphanumerics stripped, not replaced); with CamelCase-only
 * domain names the two coincide; they can diverge if validation ever
 * loosens.
 */
function _safeDomainSlug(name) {
    return (name || '').toLowerCase().replace(/[^a-z0-9_]/g, '_');
}

/**
 * Best-effort split of an existing FQN ("catalog.schema.table") into
 * its catalog/schema parts so we can keep the registry prefix while
 * rewriting the table portion. Returns ``null`` when the value is
 * empty or not a 3-part dotted name (i.e. registry not configured).
 */
function _splitFqnPrefix(fqn) {
    const parts = (fqn || '').split('.');
    if (parts.length === 3 && parts[0] && parts[1]) {
        return { catalog: parts[0], schema: parts[1] };
    }
    return null;
}

/**
 * Recompute the Triple-Store Gateway FQN from the current domain name +
 * version inputs. Mirrors the backend naming rules so the user sees
 * what UC objects *will be* called once they save the domain —
 * without round-tripping to the server. Bound to the domain-name
 * ``change``/``blur`` event so it runs once per committed name
 * change, not on every keystroke.
 */
function refreshDtNamesFromForm() {
    const nameEl = document.getElementById('domainName');
    const versionEl = document.getElementById('domainVersionSelect');
    const name = nameEl ? nameEl.value.trim() : '';
    const safe = _safeDomainSlug(name);
    const version = versionEl ? versionEl.value.trim() : '1';
    const v = version || '1';

    const tsEl = document.getElementById('domainTriplestoreFullName');
    if (tsEl) {
        const prefix = _splitFqnPrefix(tsEl.value);
        const tsName = 'triplestore_' + safe + '_V' + v;
        tsEl.value = prefix ? prefix.catalog + '.' + prefix.schema + '.' + tsName : (safe ? tsName : '');
    }
}

