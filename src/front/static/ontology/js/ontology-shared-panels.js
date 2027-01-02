/**
 * OntoBricks - ontology-shared-panels.js
 * Extracted from ontology templates per code_instructions.txt
 */

// =====================================================
// MAPPING LINK HELPER
// =====================================================

let _cachedMappingConfig = null;

async function _fetchMappingConfig() {
    if (_cachedMappingConfig) return _cachedMappingConfig;
    try {
        const resp = await fetch('/mapping/load', { credentials: 'same-origin' });
        const data = await resp.json();
        if (data.success && data.config) {
            _cachedMappingConfig = data.config;
            return _cachedMappingConfig;
        }
    } catch (e) { /* ignore */ }
    return null;
}

function _renderAssignmentLink(containerId, type, name) {
    const container = document.getElementById(containerId) ||
        (sharedPanelCurrentSection && sharedPanelCurrentSection.querySelector('#' + containerId));
    if (!container) return;
    container.innerHTML = '';

    _fetchMappingConfig().then(config => {
        if (!config) return;
        const endsWith = (uri, n) => uri && (uri === n || uri.endsWith('#' + n) || uri.endsWith('/' + n));
        let hasAssignment = false;
        if (type === 'entity') {
            const classUri = OntologyState.config.classes.find(c => c.name === name)?.uri || '';
            hasAssignment = (config.entities || []).some(
                m => m.ontology_class === classUri || endsWith(m.ontology_class, name)
            );
        } else {
            const propUri = OntologyState.config.properties.find(p => p.name === name)?.uri || '';
            hasAssignment = (config.relationships || []).some(
                m => m.property === propUri || endsWith(m.property, name)
            );
        }
        if (hasAssignment) {
            const params = new URLSearchParams({ section: 'sync', tab: 'visual', select: name, type: type });
            container.innerHTML = `
                <div class="mb-2 small">
                    <a href="/dtwin/?${params.toString()}" title="View mapping for ${escapeHtml(name)}">
                        <i class="bi bi-link-45deg"></i> View Mapping
                    </a>
                </div>`;
        }
    });
}

// =====================================================
// SHARED SPLIT PANEL - Entity & Relationship Editing
// =====================================================

// Emoji categories sourced from global EmojiPicker module (emoji-picker.js)

// Current editing state
let sharedPanelEditType = null;
let sharedPanelEditIndex = -1;
let sharedPanelOriginalName = null;
let sharedPanelOwnAttributes = [];
let sharedPanelInheritedAttributes = [];
// Attribute names of virtual ancestors, read from their source (see _prefetchVirtualAncestors).
let sharedPanelVirtualAncestorAttrs = new Map();
let sharedPanelViewOnly = false;
let sharedPanelOnSaveCallback = null;
let sharedPanelCurrentSection = null;
let sharedPanelElement = null;  // Reference to the current panel DOM element for scoped queries
let sharedPanelDashboardUrl = null;  // Dashboard URL for the entity
let sharedPanelDashboardParams = {};  // Dashboard parameter mappings { paramName: attributeName }
let sharedPanelBridges = [];  // Cross-domain entity bridges
let sharedPanelReference = null;  // importedFrom of a class linked to another context (derived bridge)
let sharedRelExtraPairs = [];  // Pairs after the first one of the relationship being edited (#286)
let sharedRelReuse = null;  // Existing relationship picked in the Add Relationship term picker, bound in place

async function _populateVirtualVersionSelect(body, cls) {
    const select = body?.querySelector('#virtualEntityVersionSelect');
    if (!select) return;
    const domain = select.dataset.domain;
    const currentVersion = select.dataset.currentVersion || '';
    if (!domain) return;
    try {
        const resp = await fetch(`/ontology/entity-import/domains/${encodeURIComponent(domain)}/versions`, {
            credentials: 'same-origin',
        });
        const data = await resp.json();
        if (!data.success || !Array.isArray(data.versions) || !data.versions.length) return;
        select.innerHTML = data.versions.map(v => {
            const ver = String(typeof v === 'object' ? (v.version || '') : v);
            const status = typeof v === 'object' && v.status ? ` (${v.status})` : '';
            const sel = ver === currentVersion ? ' selected' : '';
            return `<option value="${escapeHtml(ver)}"${sel}>v${escapeHtml(ver)}${escapeHtml(status)}</option>`;
        }).join('');
    } catch (err) {
        console.warn('[SharedPanel] Could not load source context versions:', err);
    }
}

async function repinVirtualEntityVersion(selectEl) {
    if (!selectEl) return;
    const entityName = selectEl.dataset.entity;
    const domain = selectEl.dataset.domain;
    const prevVersion = selectEl.dataset.currentVersion || '';
    const nextVersion = selectEl.value;
    if (!entityName || !nextVersion || nextVersion === prevVersion) return;

    selectEl.disabled = true;
    try {
        const resp = await fetch('/ontology/entity-import/repin', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ entity: entityName, version: nextVersion }),
        });
        const data = await resp.json();
        if (!resp.ok || !data.success) {
            throw new Error(data.message || data.detail || 'Could not change target version');
        }
        const idx = (OntologyState.config.classes || []).findIndex(c => c.name === entityName);
        if (idx >= 0 && data.importedFrom) {
            OntologyState.config.classes[idx].importedFrom = data.importedFrom;
        }
        if (typeof showNotification === 'function') {
            showNotification(`Retargeted "${entityName}" to ${domain} v${nextVersion}`, 'success');
        }
        if (idx >= 0) {
            await openEntityPanelForView(idx);
        }
    } catch (err) {
        selectEl.value = prevVersion;
        selectEl.disabled = false;
        if (typeof showNotification === 'function') {
            showNotification('Error: ' + err.message, 'error');
        }
    }
}
window.repinVirtualEntityVersion = repinVirtualEntityVersion;

// "<context> v<version>": the source version a virtual entity is pinned to.
function _virtualOrigin(cls) {
    const origin = cls.importedFrom || {};
    const domain = origin.domain || 'another context';
    return origin.version ? `${domain} v${origin.version}` : domain;
}

function _virtualOriginHtml(cls) {
    const origin = cls.importedFrom || {};
    const label = escapeHtml(_virtualOrigin(cls));
    if (!origin.domain) return `<strong>${label}</strong>`;
    const domainAttr = escapeHtml(origin.domain);
    const versionAttr = escapeHtml(origin.version ? String(origin.version) : '');
    return `<a href="#" class="alert-link text-decoration-underline" data-domain="${domainAttr}" data-version="${versionAttr}" onclick="openVirtualEntitySource(this.dataset.domain, this.dataset.version); return false;" title="Open ${label} in Ontology Studio"><strong>${label}</strong></a>`;
}

async function openVirtualEntitySource(domainName, version) {
    if (!domainName) return;
    const label = version ? `${domainName} v${version}` : domainName;
    const confirmed = typeof showConfirmDialog === 'function'
        ? await showConfirmDialog({
            title: 'Open Source Context',
            messageHtml: `Load <strong>${escapeHtml(label)}</strong> in Ontology Studio? Any unsaved changes to the current context will be lost.`,
            confirmText: 'Open',
            confirmClass: 'btn-primary',
            icon: 'box-arrow-up-right',
        })
        : true;
    if (!confirmed) return;

    try {
        if (typeof showDomainLoading === 'function') {
            showDomainLoading(`Loading ${domainName}…`);
        }
        if (typeof showNotification === 'function') {
            showNotification(`Loading ${label}…`, 'info', 5000);
        }
        const payload = version ? { domain: domainName, version } : { domain: domainName };
        const resp = await fetch('/domain/load-from-uc', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
        });
        const data = await resp.json();
        if (data.success) {
            if (typeof showNotification === 'function') {
                showNotification(data.message || `Loaded ${label}`, 'success');
            }
            if (typeof fetchCachedInvalidate === 'function') {
                fetchCachedInvalidate('/navbar/state');
            }
            if (typeof rememberLoadedDomainOrClear === 'function') {
                rememberLoadedDomainOrClear(data);
            }
            window.location.href = '/ontology/';
        } else {
            if (typeof hideDomainLoading === 'function') hideDomainLoading();
            if (typeof showNotification === 'function') {
                showNotification('Error: ' + (data.message || 'Failed to load context'), 'error');
            }
        }
    } catch (e) {
        if (typeof hideDomainLoading === 'function') hideDomainLoading();
        if (typeof showNotification === 'function') {
            showNotification('Error loading context: ' + e.message, 'error');
        }
    }
}
// Linked Unity Catalog datasets (tables, views, metric views). Each entry is
// { catalog, schema, asset, type, fullName, key_column, description }.
// ``type`` is TABLE | VIEW | METRIC_VIEW.
let sharedPanelDatasets = [];
// Linked Unity Catalog function actions. Each entry is
// { catalog, schema, function, fullName, description, returns_table }.
// The bound function must take exactly one parameter: the ID of the entity
// being acted on — it is passed automatically at invocation time.
let sharedPanelActions = [];
// Databricks Jobs bound as class actions: { kind: 'job', job_id, job_name, fullName, description }.
let sharedPanelJobs = [];
// IF-THEN business rules referenced by name: [{ name }]. Only rules whose class
// atoms cite this entity (or one of its parents) can be attached; they are
// triggered on a single entity from the Knowledge Graph and over MCP.
let sharedPanelBusinessRules = [];
// Virtual attribute declarations. One entry per bound Unity Catalog function:
// { catalog, schema, function, fullName, description, returns_table,
//   attributes: [{ name, column, label, dataType }] }.
// Values are never stored here — they are computed on demand by the consumers
// (Graph Explorer, MCP), never at design time.
let sharedPanelVirtualAttributes = [];
let sharedPanelDirty = false;

// Remembered active tab per panel type — persists across entity/relationship selections
const ENTITY_PANEL_TABS = ['details', 'attributes', 'model', 'behaviour', 'links'];
let _entityPanelActiveTab = 'details';
let _relPanelActiveTab = 'details';

// Panel resize state
let isResizing = false;
let panelStartWidth = 420;

/**
 * Get or create the detail panel in the current active section
 */
function getOrCreateDetailPanel() {
    // Find the active section that supports detail panel
    let activeSection = document.querySelector('#map-section.active, #semantic-section.active');
    
    // Fallback: check for visible sections by computed style
    if (!activeSection) {
        const sections = ['map-section', 'semantic-section'];
        for (const id of sections) {
            const section = document.getElementById(id);
            if (section) {
                const style = window.getComputedStyle(section);
                if (style.display !== 'none') {
                    activeSection = section;
                    break;
                }
            }
        }
    }
    
    if (!activeSection) {
        console.log('[SharedPanel] No active section found');
        return null;
    }
    
    console.log('[SharedPanel] Active section:', activeSection.id);
    sharedPanelCurrentSection = activeSection;
    
    // Use the specific container for each section
    let panelContainer = activeSection;
    // The panel is a sibling of the content pane, not a child of it, so the
    // Designer hosts it on the wrapper rather than on the canvas itself.
    const containerMap = {
        'map-section': 'ontology-map-wrapper'
    };
    let containerId = containerMap[activeSection.id] || null;
    if (activeSection.id === 'semantic-section') {
        const relPane = document.getElementById('semantic-pane-relationships');
        containerId = (relPane && relPane.classList.contains('active'))
            ? 'ontology-relationships-container'
            : 'ontology-entities-container';
    }
    
    if (containerId) {
        const container = document.getElementById(containerId);
        if (container) {
            panelContainer = container;
            console.log('[SharedPanel] Using', containerId, 'as panel container');
        }
    }
    sharedPanelCurrentSection = panelContainer;
    
    // Check if panel already exists in this container
    let panel = panelContainer.querySelector('.shared-detail-panel');
    if (panel) {
        console.log('[SharedPanel] Panel already exists');
        return panel;
    }
    
    return createDetailPanel(panelContainer);
}

/**
 * Build the handle + panel pair inside a container and wire it up.
 * Returns the existing panel if the container already has one.
 */
function createDetailPanel(panelContainer) {
    const existing = panelContainer.querySelector('.shared-detail-panel');
    if (existing) return existing;

    console.log('[SharedPanel] Creating new panel');

    // Create resize handle
    const resizeHandle = document.createElement('div');
    resizeHandle.className = 'detail-panel-resize-handle';
    resizeHandle.title = 'Drag to resize panels';
    resizeHandle.innerHTML = '<div class="resize-handle-bar"></div>';

    // Create panel
    const panelDiv = document.createElement('div');
    panelDiv.className = 'shared-detail-panel';

    panelDiv.innerHTML = `
        <div class="panel-header">
            <div class="panel-header-identity">
                <h6 id="sharedPanelTitle"><span id="sharedPanelItemName">Ontology Overview</span></h6>
                <div id="sharedPanelUri" class="panel-header-uri" hidden></div>
            </div>
        </div>
        <div class="panel-body" id="sharedPanelBody"></div>
    `;

    // Append to container (either section or ontology-map-wrapper for Map)
    panelContainer.appendChild(resizeHandle);
    panelContainer.appendChild(panelDiv);

    // Add the class to enable split layout
    panelContainer.classList.add('has-detail-panel');

    setupResizeHandle(panelContainer);

    renderPanelPlaceholder(panelDiv);

    return panelDiv;
}

/**
 * Create the panel in every section that hosts one, before the views render.
 * D3 sizes the Designer canvas from `container.clientWidth` exactly once, so a
 * panel appearing later would leave the graph centred on the wrong axis.
 */
function ensureDetailPanels() {
    ['ontology-map-wrapper',
     'ontology-entities-container',
     'ontology-relationships-container'].forEach(id => {
        const container = document.getElementById(id);
        if (container) createDetailPanel(container);
    });
}

/**
 * True when the item reuses an IRI this context did not mint: a rename keeps it.
 * Mirrors ClassModel.is_iri_locked.
 */
function isIriLocked(item, baseUri) {
    const uri = (item && item.uri) || '';
    if (!uri) return false;
    if (item.importedFrom && item.importedFrom.uri === uri) return true;
    const end = Math.max(uri.lastIndexOf('#'), uri.lastIndexOf('/'));
    if (!baseUri || end < 0) return false;
    const trim = value => value.replace(/[#/]+$/, '');
    return trim(uri.slice(0, end + 1)) !== trim(baseUri);
}

/**
 * Set the side-panel title and optional URI subtitle under it.
 * @param {Element} panel
 * @param {string} titleHtml - Trusted HTML for ``#sharedPanelTitle``
 * @param {string} [uri]
 * @param {Object} [item] - Entity or relationship, to flag a reused (locked) IRI
 */
function setSharedPanelHeader(panel, titleHtml, uri, item) {
    if (!panel) return;
    const heading = panel.querySelector('#sharedPanelTitle');
    if (heading) heading.innerHTML = titleHtml;
    const uriEl = panel.querySelector('#sharedPanelUri');
    if (!uriEl) return;
    const value = (uri || '').trim();
    if (value) {
        uriEl.textContent = value;
        uriEl.hidden = false;
        if (isIriLocked(item, OntologyState.config?.base_uri)) {
            uriEl.insertAdjacentHTML('afterbegin',
                '<i class="bi bi-lock me-1" title="Reused IRI: it stays the same when you rename this item" role="img" aria-label="Reused IRI, kept on rename"></i>');
        }
    } else {
        uriEl.textContent = '';
        uriEl.hidden = true;
    }
}

// Cache for incoming cross-context usages (other contexts referencing entities
// of the currently loaded ontology). Cleared on page reload.
let _ontologyIncomingUsagesPromise = null;

function _fetchOntologyIncomingUsages() {
    if (_ontologyIncomingUsagesPromise) return _ontologyIncomingUsagesPromise;
    _ontologyIncomingUsagesPromise = (async () => {
        try {
            const [vsRes, bridgesRes] = await Promise.all([
                fetch('/domain/version-status', { credentials: 'same-origin' }),
                fetch('/settings/registry/bridges', { credentials: 'same-origin' }),
            ]);
            const vsData = await vsRes.json();
            const bridgesData = await bridgesRes.json();
            const currentDomain = (vsData.success && (vsData.domain_folder || vsData.project_folder)) || '';
            if (!currentDomain || !bridgesData.success || !Array.isArray(bridgesData.domains)) {
                return { currentDomain, usages: [] };
            }
            const currentKey = currentDomain.toLowerCase();
            const usages = [];
            for (const dom of bridgesData.domains) {
                if (!dom?.name || dom.name.toLowerCase() === currentKey) continue;
                for (const vl of (dom.virtual_links || [])) {
                    if ((vl.source_domain || '').toLowerCase() === currentKey) {
                        usages.push({
                            entity: vl.source_class_name || vl.class || '',
                            emoji: vl.emoji || '📦',
                            consumerDomain: dom.name,
                            consumerVersion: dom.version || '',
                            kind: 'virtual',
                        });
                    }
                }
                for (const b of (dom.bridges || [])) {
                    if ((b.target_domain || '').toLowerCase() === currentKey) {
                        usages.push({
                            entity: b.target_class_name || '',
                            emoji: b.source_emoji || '📦',
                            consumerDomain: dom.name,
                            consumerVersion: dom.version || '',
                            kind: 'bridge',
                        });
                    }
                }
            }
            return { currentDomain, usages };
        } catch (err) {
            console.warn('[SharedPanel] Could not load cross-context usages:', err);
            return { currentDomain: '', usages: [] };
        }
    })();
    return _ontologyIncomingUsagesPromise;
}

function _contextLinkHtml(domainName, version) {
    const label = version ? `${domainName} v${version}` : domainName;
    if (!domainName) return `<strong>${escapeHtml(label)}</strong>`;
    const domainAttr = escapeHtml(domainName);
    const versionAttr = escapeHtml(version ? String(version) : '');
    return `<a href="#" class="text-decoration-underline fw-semibold" data-domain="${domainAttr}" data-version="${versionAttr}" onclick="openVirtualEntitySource(this.dataset.domain, this.dataset.version); return false;" title="Open ${escapeHtml(label)} in Ontology Studio">${escapeHtml(label)}</a>`;
}

function _fetchContextPlaygroundReady() {
    const loader = (typeof fetchCached === 'function')
        ? fetchCached('/navbar/state', 15000)
        : fetch('/navbar/state', { credentials: 'same-origin' }).then(r => r.json());
    return Promise.resolve(loader)
        .then(data => {
            const info = (data && data.domain && data.domain.info) || (data && data.info);
            return Boolean(info && info.is_prepared && info.graph_backend !== 'none');
        })
        .catch(() => false);
}

function _renderOntologyOverviewBody(body) {
    const cfg = (typeof OntologyState !== 'undefined' && OntologyState.config) ? OntologyState.config : {};
    const classes = Array.isArray(cfg.classes) ? cfg.classes : [];
    const properties = Array.isArray(cfg.properties) ? cfg.properties : [];
    const virtualClasses = classes.filter(c => c && c.reference);
    const localCount = classes.length - virtualClasses.length;

    const virtualListHtml = virtualClasses.length
        ? `<div class="list-group list-group-flush border rounded-2">${virtualClasses.map(cls => {
            const origin = cls.importedFrom || {};
            const originLink = origin.domain
                ? _contextLinkHtml(origin.domain, origin.version)
                : `<span class="text-muted">${escapeHtml(_virtualOrigin(cls))}</span>`;
            return `
                <div class="list-group-item py-2 px-2 d-flex align-items-center justify-content-between gap-2 small">
                    <span class="text-truncate" title="${escapeHtml(cls.name || '')}">
                        <span class="me-1">${escapeHtml(cls.emoji || '📦')}</span>
                        <span class="fw-medium">${escapeHtml(cls.label || cls.name || '')}</span>
                    </span>
                    <span class="text-nowrap">${originLink}</span>
                </div>`;
        }).join('')}</div>`
        : `<p class="text-muted small mb-0">No virtual entities referenced from other contexts.</p>`;

    body.innerHTML = `
        <div class="ontology-overview-panel">
            <div class="d-flex gap-2 mb-3">
                <div class="flex-fill border rounded-2 p-2 text-center bg-body-tertiary">
                    <div class="fw-semibold">${localCount}</div>
                    <div class="text-muted" style="font-size: 0.72rem;">Entities</div>
                </div>
                <div class="flex-fill border rounded-2 p-2 text-center bg-body-tertiary">
                    <div class="fw-semibold">${virtualClasses.length}</div>
                    <div class="text-muted" style="font-size: 0.72rem;">Virtual</div>
                </div>
                <div class="flex-fill border rounded-2 p-2 text-center bg-body-tertiary">
                    <div class="fw-semibold">${properties.length}</div>
                    <div class="text-muted" style="font-size: 0.72rem;">Relations</div>
                </div>
            </div>

            <section class="mb-3 d-none" data-role="playground-shortcuts">
                <div class="d-flex align-items-center justify-content-between mb-1">
                    <span class="small fw-semibold"><i class="bi bi-radar me-1 text-primary"></i>Playground</span>
                </div>
                <div class="d-flex gap-2">
                    <a href="/dtwin/?section=sigmagraph" class="btn btn-sm btn-outline-primary flex-fill" title="Open Graph Explorer">
                        <i class="bi bi-compass me-1"></i>Explorer
                    </a>
                    <a href="/dtwin/?section=graphql" class="btn btn-sm btn-outline-primary flex-fill" title="Open GraphQL / SPARQL Query">
                        <i class="bi bi-braces-asterisk me-1"></i>Query
                    </a>
                    <a href="/dtwin/?section=chat" class="btn btn-sm btn-outline-primary flex-fill" title="Open Knowledge Graph Chat">
                        <i class="bi bi-chat-dots me-1"></i>Chat
                    </a>
                </div>
            </section>

            <section class="mb-3">
                <div class="d-flex align-items-center justify-content-between mb-1">
                    <span class="small fw-semibold"><i class="bi bi-box-arrow-in-right me-1 text-success"></i>Dependencies (Virtual entities)</span>
                    <span class="badge text-bg-light border">${virtualClasses.length}</span>
                </div>
                ${virtualListHtml}
            </section>

            <section class="mb-3">
                <div class="d-flex align-items-center justify-content-between mb-1">
                    <span class="small fw-semibold"><i class="bi bi-box-arrow-up-right me-1 text-primary"></i>Used by other contexts</span>
                    <span class="badge text-bg-light border" data-role="incoming-count">…</span>
                </div>
                <div data-role="incoming-list">
                    <span class="small text-muted"><span class="spinner-border spinner-border-sm me-1"></span>Checking cross-context usages…</span>
                </div>
            </section>

            <p class="text-muted small mb-0 pt-2 border-top">
                <i class="bi bi-cursor me-1"></i>Click an entity or relationship on the canvas to inspect or edit it.
            </p>
        </div>
    `;

    _fetchContextPlaygroundReady().then(ready => {
        const shortcutsEl = body.querySelector('[data-role="playground-shortcuts"]');
        if (shortcutsEl) shortcutsEl.classList.toggle('d-none', !ready);
    });

    _fetchOntologyIncomingUsages().then(({ usages }) => {
        const listEl = body.querySelector('[data-role="incoming-list"]');
        const countEl = body.querySelector('[data-role="incoming-count"]');
        if (!listEl) return;
        if (countEl) countEl.textContent = String(usages.length);
        if (!usages.length) {
            listEl.innerHTML = '<p class="text-muted small mb-0">No other context references entities from this ontology.</p>';
            return;
        }
        listEl.innerHTML = `<div class="list-group list-group-flush border rounded-2">${usages.map(u => {
            const kindBadge = u.kind === 'bridge'
                ? ' <span class="badge text-bg-light border fw-normal">bridge</span>'
                : '';
            return `
                <div class="list-group-item py-2 px-2 d-flex align-items-center justify-content-between gap-2 small">
                    <span class="text-truncate" title="${escapeHtml(u.entity)}">
                        <span class="me-1">${escapeHtml(u.emoji)}</span>
                        <span class="fw-medium">${escapeHtml(u.entity)}</span>${kindBadge}
                    </span>
                    <span class="text-nowrap">${_contextLinkHtml(u.consumerDomain, u.consumerVersion)}</span>
                </div>`;
        }).join('')}</div>`;
    });
}

function refreshEmptyOntologyPanels() {
    document.querySelectorAll('.shared-detail-panel.is-empty').forEach(panel => {
        renderPanelPlaceholder(panel);
    });
}

/**
 * Block deletion when any entity in *entityNames* is referenced by another
 * context (virtual entity or bridge). Shows an English information dialog
 * listing the referencing contexts and returns ``false``; returns ``true``
 * when deletion is allowed.
 */
async function guardEntityDeletionForCrossContextUsages(entityNames) {
    const names = (Array.isArray(entityNames) ? entityNames : [entityNames]).filter(Boolean);
    if (!names.length) return true;
    const namesLower = new Set(names.map(n => String(n).toLowerCase()));
    const { usages } = await _fetchOntologyIncomingUsages();
    const blocking = (usages || []).filter(u => namesLower.has(String(u.entity || '').toLowerCase()));
    if (!blocking.length) return true;

    const rowsHtml = blocking.map(u => {
        const ctx = u.consumerVersion ? `${u.consumerDomain} v${u.consumerVersion}` : u.consumerDomain;
        const kindLabel = u.kind === 'bridge' ? 'bridge' : 'virtual entity';
        return `<li class="mb-1"><strong>${escapeHtml(u.entity)}</strong> &mdash; used as ${kindLabel} in <strong>${escapeHtml(ctx)}</strong></li>`;
    }).join('');

    const isSingle = names.length === 1;
    const msg = isSingle
        ? `The entity <strong>${escapeHtml(names[0])}</strong> cannot be deleted because it is referenced in another context. Unlink or remove the reference in the other context first.`
        : `The selected entities cannot be deleted because one or more of them are referenced in another context. Unlink or remove those references first.`;

    if (typeof showConfirmDialog === 'function') {
        await showConfirmDialog({
            title: 'Cannot Delete Entity',
            messageHtml: msg,
            detailHtml: `<ul class="mb-0 ps-3 small">${rowsHtml}</ul>`,
            confirmText: 'OK',
            confirmClass: 'btn-primary',
            icon: 'info-circle',
            hideCancel: true,
        });
    } else if (typeof showNotification === 'function') {
        showNotification('Cannot delete entity: it is referenced in another context.', 'warning');
    }
    return false;
}
window.guardEntityDeletionForCrossContextUsages = guardEntityDeletionForCrossContextUsages;

/**
 * Reset a panel to its "nothing selected" state (Ontology Overview).
 */
function renderPanelPlaceholder(panel) {
    const target = panel || sharedPanelElement;
    if (!target) return;

    target.classList.add('is-empty');

    const cfg = (typeof OntologyState !== 'undefined' && OntologyState.config) ? OntologyState.config : {};
    const title = cfg.name || 'Ontology Overview';
    setSharedPanelHeader(target, `<span id="sharedPanelItemName">${escapeHtml(title)}</span>`, cfg.base_uri || '');

    const body = target.querySelector('#sharedPanelBody');
    if (body) {
        _renderOntologyOverviewBody(body);
    }
}

function renderFormTabsNav(tabs, activeTab) {
    const items = tabs.map(({ id, icon, label }) => {
        const selected = activeTab === id;
        return `<li class="nav-item" role="presentation"><a class="nav-link form-tab-link${selected ? ' active' : ''}" data-form-tab="${id}" href="#" role="tab" aria-selected="${selected}" onclick="event.preventDefault(); switchFormTab(this)"><i class="bi ${icon} me-1"></i>${label}</a></li>`;
    }).join('');
    return `<ul class="nav nav-tabs ob-tabs ob-tabs--compact form-tabs-nav" role="tablist">${items}</ul>`;
}

// ---- Panel section helpers ----
// Every section of the entity panel: a header (icon, title, count, effect
// chip, Add), a one-line subtitle with the long help behind an info button,
// then flat item rows or an actionable empty state. Text arguments are
// escaped here; `badge` / `body` are HTML built by the caller. `onAdd`,
// `onclick` and `removeOnclick` are inline handlers written by this file only.
const EFFECT_CHIPS = {
    viewed: { icon: 'bi-eye', label: 'Computed when viewed', tone: 'neutral' },
    result: { icon: 'bi-box-arrow-right', label: 'Returns a result', tone: 'neutral' },
    background: { icon: 'bi-hourglass-split', label: 'Runs in background', tone: 'neutral' },
    graphWrite: { icon: 'bi-pencil-square', label: 'Writes to the graph', tone: 'warning' },
};

function _effectChipHtml(key) {
    const chip = EFFECT_CHIPS[key];
    if (!chip) return '';
    const tone = chip.tone === 'warning'
        ? 'bg-warning-subtle text-warning-emphasis'
        : 'bg-secondary-subtle text-secondary';
    return `<span class="badge entity-effect-chip ${tone} border fw-normal"><i class="bi ${chip.icon} me-1"></i>${chip.label}</span>`;
}

function panelSectionHeader({ targetId, icon, title, chip = '', subtitle = '', help = '', onAdd = '', menu = null, viewOnly = false, labelFor = '' }) {
    let add = '';
    if (!viewOnly && menu) {
        add = `<div class="dropdown">
                <button type="button" class="btn btn-sm btn-outline-primary py-0 px-1" data-bs-toggle="dropdown" aria-expanded="false" data-panel-passive><i class="bi bi-plus"></i> Add</button>
                <ul class="dropdown-menu dropdown-menu-end">${menu.map(item =>
                    `<li><button type="button" class="dropdown-item" onclick="${item.onclick}"><i class="bi ${item.icon} me-2"></i>${escapeHtml(item.label)}</button></li>`
                ).join('')}</ul>
            </div>`;
    } else if (!viewOnly && onAdd) {
        add = `<button type="button" class="btn btn-sm btn-outline-primary py-0 px-1" data-section-add-for="${targetId}" onclick="${onAdd}"><i class="bi bi-plus"></i> Add</button>`;
    }
    const heading = `<i class="bi ${icon} me-1"></i>${escapeHtml(title)}`;
    const titleHtml = labelFor
        ? `<label class="panel-section-title" for="${labelFor}">${heading}</label>`
        : `<span class="panel-section-title">${heading}</span>`;
    const helpBtn = help
        ? `<button type="button" class="btn btn-link btn-sm p-0 panel-section-help" title="${escapeHtml(help)}" aria-label="About ${escapeHtml(title)}: ${escapeHtml(help)}" data-panel-passive><i class="bi bi-info-circle"></i></button>`
        : '';
    const subtitleHtml = (subtitle || help)
        ? `<div class="panel-section-subtitle">${escapeHtml(subtitle)} ${helpBtn}</div>`
        : '';
    return `
        <div class="panel-section-header">
            <div class="panel-section-heading">
                ${titleHtml}
                <span class="panel-section-count" data-section-count-for="${targetId}"></span>
                ${_effectChipHtml(chip)}
            </div>
            ${add}
        </div>
        ${subtitleHtml}`;
}

function panelEmptyState(text, addLabel, onAdd, viewOnly) {
    const action = !viewOnly && onAdd
        ? `<button type="button" class="btn btn-link btn-sm p-0" onclick="${onAdd}"><i class="bi bi-plus"></i> ${escapeHtml(addLabel)}</button>`
        : '';
    return `<div class="panel-empty-state"><span>${escapeHtml(text)}</span>${action}</div>`;
}

function panelItemRow({ icon, iconTone = 'text-primary', title, badge = '', meta = '', removeOnclick = '', removeTitle = 'Remove', viewOnly = false, body = '' }) {
    const remove = !viewOnly && removeOnclick
        ? `<button type="button" class="btn btn-sm btn-outline-danger py-0 px-1" onclick="${removeOnclick}" title="${escapeHtml(removeTitle)}" aria-label="${escapeHtml(removeTitle)}"><i class="bi bi-x"></i></button>`
        : '';
    const metaHtml = meta ? `<div class="panel-item-meta">${escapeHtml(meta)}</div>` : '';
    return `
        <div class="panel-item">
            <div class="panel-item-head">
                <i class="bi ${icon} ${iconTone} panel-item-icon"></i>
                <div class="panel-item-text">
                    <div class="panel-item-title">${escapeHtml(title)} ${badge}</div>
                    ${metaHtml}
                </div>
                ${remove}
            </div>
            ${body}
        </div>`;
}

function panelInlineField({ value = '', placeholder = '', oninput = '', viewOnly = false, id = '' }) {
    if (viewOnly) {
        return value ? `<div class="panel-item-desc">${escapeHtml(value)}</div>` : '';
    }
    const idAttr = id ? ` id="${id}"` : '';
    return `<textarea class="form-control form-control-sm panel-inline-field"${idAttr} rows="1" placeholder="${escapeHtml(placeholder)}" aria-label="${escapeHtml(placeholder)}" oninput="${oninput}">${escapeHtml(value)}</textarea>`;
}
// ---- End panel section helpers ----

/** Refresh a section header after its list re-renders: count and Add/Change. */
function _updatePanelSection(targetId, { count = null, single = false } = {}) {
    const root = sharedPanelElement || document;
    const countEl = root.querySelector(`[data-section-count-for="${targetId}"]`);
    if (countEl) countEl.textContent = count ? String(count) : '';
    const add = root.querySelector(`[data-section-add-for="${targetId}"]`);
    if (add && single) {
        add.innerHTML = count
            ? '<i class="bi bi-arrow-repeat"></i> Change'
            : '<i class="bi bi-plus"></i> Add';
    }
}

/**
 * Switch between form tabs inside the panel body.
 * Persists the selection so the same tab is restored when another
 * entity or relationship is opened.
 */
function switchFormTab(tabLink) {
    const form = tabLink.closest('form') || tabLink.closest('.panel-body');
    if (!form) return;
    const tabName = tabLink.dataset.formTab;

    form.querySelectorAll('.form-tabs-nav .form-tab-link').forEach(link => {
        const selected = link.dataset.formTab === tabName;
        link.classList.toggle('active', selected);
        link.setAttribute('aria-selected', selected ? 'true' : 'false');
    });
    form.querySelectorAll('.form-tab-pane').forEach(pane => {
        pane.classList.toggle('active', pane.dataset.formTabContent === tabName);
    });

    if (form.id === 'sharedEntityForm') {
        _entityPanelActiveTab = tabName;
    } else if (form.id === 'sharedRelationshipForm') {
        _relPanelActiveTab = tabName;
    }
}

/**
 * Mark the panel as dirty. Called by mutation helpers and DOM events.
 */
function markPanelDirty() {
    sharedPanelDirty = true;
}

/**
 * Attach dirty tracking to the panel body.
 * Listens for input/change (typing, selects) and click (button-driven mutations).
 * Call this after every renderEntityForm / renderRelationshipForm.
 */
function attachDirtyTracking() {
    sharedPanelDirty = false;
    const body = sharedPanelElement?.querySelector('#sharedPanelBody');
    if (!body) return;
    body.addEventListener('input', markPanelDirty);
    body.addEventListener('change', markPanelDirty);
    body.addEventListener('click', (e) => {
        const button = e.target.closest('button');
        if (button && !button.hasAttribute('data-panel-passive')) markPanelDirty();
    });
}

/**
 * Prompt the user if there are unsaved changes, then close.
 */
async function guardedCloseSharedPanel() {
    if (sharedPanelDirty) {
        await saveSharedPanelItem();
    }
    closeSharedPanel();
}

/**
 * Setup resize handle for the panel
 */
function setupResizeHandle(section) {
    const handle = section.querySelector('.detail-panel-resize-handle');
    const panel = section.querySelector('.shared-detail-panel');
    if (!handle || !panel) return;
    
    handle.addEventListener('mousedown', (e) => {
        isResizing = true;
        panelStartWidth = panel.offsetWidth;
        handle.classList.add('active');
        document.body.style.cursor = 'col-resize';
        document.body.style.userSelect = 'none';
        e.preventDefault();
    });
    
    document.addEventListener('mousemove', (e) => {
        if (!isResizing) return;
        
        const sectionRect = section.getBoundingClientRect();
        const newWidth = sectionRect.right - e.clientX;

        const clampedWidth = Math.max(200, Math.min(900, newWidth));
        panel.style.width = clampedWidth + 'px';
    });
    
    document.addEventListener('mouseup', () => {
        if (isResizing) {
            isResizing = false;
            const handle = document.querySelector('.detail-panel-resize-handle.active');
            if (handle) handle.classList.remove('active');
            document.body.style.cursor = '';
            document.body.style.userSelect = '';
        }
    });
}

/**
 * Get an element by ID scoped to the current panel.
 * Falls back to document.getElementById if no panel reference exists.
 * This prevents issues when multiple panels exist in the DOM (e.g., Map + Entities).
 */
function panelGetById(id) {
    if (sharedPanelElement) {
        return sharedPanelElement.querySelector('#' + id);
    }
    return document.getElementById(id);
}

/**
 * If the panel is open and dirty, prompt the user.
 * Returns true if it's safe to proceed (saved or discarded), false to abort.
 */
async function checkDirtyBeforeSwitch() {
    if (!sharedPanelDirty) return true;
    await saveSharedPanelItem();
    return true;
}

/**
 * Open the shared panel
 */
function openSharedPanel() {
    console.log('[SharedPanel] openSharedPanel called');
    const panel = getOrCreateDetailPanel();
    if (!panel) {
        console.log('[SharedPanel] getOrCreateDetailPanel returned null');
        return;
    }
    
    // Store reference to the current panel element for scoped queries
    sharedPanelElement = panel;

    panel.classList.remove('is-empty');

    // Callers set the header synchronously but render the body in an async
    // step. Drop the placeholder now so it can't sit under a populated header.
    panel.querySelector('.panel-placeholder')?.remove();
}

/**
 * Close the shared panel
 */
function closeSharedPanel() {
    // The panel stays in the layout, so "close" means drop the selection and
    // fall back to the placeholder.
    document.querySelectorAll('.shared-detail-panel').forEach(panel => {
        renderPanelPlaceholder(panel);
    });

    // Reset state
    sharedPanelEditType = null;
    sharedPanelEditIndex = -1;
    sharedPanelOriginalName = null;
    sharedPanelOwnAttributes = [];
    sharedPanelInheritedAttributes = [];
    sharedPanelViewOnly = false;
    sharedPanelOnSaveCallback = null;
    sharedPanelElement = null;
    sharedPanelDashboardUrl = null;
    sharedPanelDashboardParams = {};
    sharedPanelBridges = [];
    sharedPanelReference = null;
    sharedPanelDatasets = [];
    sharedPanelActions = [];
    sharedPanelJobs = [];
    sharedPanelBusinessRules = [];
    sharedPanelDirty = false;
}

/**
 * Read the source attributes of every virtual class up the parent chain of
 * *parentName* (the source view is not stored locally), so the inherited list
 * shows them. Results live for the open panel only.
 */
async function _prefetchVirtualAncestors(parentName, visited = new Set()) {
    if (!parentName || visited.has(parentName)) return;
    visited.add(parentName);
    const entity = OntologyState.config.classes.find(c => c.name === parentName);
    if (!entity) return;
    if (entity.reference && !sharedPanelVirtualAncestorAttrs.has(parentName)) {
        const view = await _withSourceView(entity);
        sharedPanelVirtualAncestorAttrs.set(parentName, view.dataProperties || []);
    }
    await _prefetchVirtualAncestors(entity.parent, visited);
}

/**
 * Get inherited properties from parent entity (recursive)
 */
function getSharedInheritedProperties(parentName, visited = new Set()) {
    if (!parentName || visited.has(parentName)) return [];
    visited.add(parentName);
    
    const parentEntity = OntologyState.config.classes.find(c => c.name === parentName);
    if (!parentEntity) return [];
    
    // A virtual ancestor's attributes are its source's, prefetched for this panel.
    const ownAttrs = parentEntity.reference && sharedPanelVirtualAncestorAttrs.has(parentName)
        ? sharedPanelVirtualAncestorAttrs.get(parentName)
        : (parentEntity.dataProperties || []);
    const grandparentProps = getSharedInheritedProperties(parentEntity.parent, visited);
    const inheritedByParent = new Set(grandparentProps.map(p => p.name));
    // A copy the parent itself inherits is already listed by its declaring ancestor.
    const parentProps = ownAttrs
        .map(p => EnumValues.toPanel(p))
        .filter(p => !(p.inherited && inheritedByParent.has(p.name)))
        .map(p => ({ name: p.name, inheritedFrom: parentName, enumValues: p.enumValues, ...EnumValues.refs(p) }));
    const redefined = new Set(parentProps.map(p => p.name));
    
    return [...grandparentProps.filter(p => !redefined.has(p.name)), ...parentProps];
}

// =====================================================
// ENTITY PANEL FUNCTIONS
// =====================================================

// True when the caller may mutate the loaded ontology — falls through
// to ``window.OB.canEditOntology`` so the rule (active version + domain
// role >= editor) lives in one place. Older bundles without
// ``window.OB`` keep the legacy "active version" behaviour.
function _canEditOntologyPanel() {
    if (window.OB && typeof window.OB.canEditOntology === 'function') {
        return window.OB.canEditOntology();
    }
    return window.isActiveVersion !== false;
}

async function openEntityPanel(options = {}) {
    if (!_canEditOntologyPanel()) {
        console.log('[SharedPanel] openEntityPanel suppressed (read-only / viewer)');
        return;
    }
    await checkDirtyBeforeSwitch();
    console.log('[SharedPanel] openEntityPanel called');
    sharedPanelEditType = 'entity';
    sharedPanelEditIndex = -1;
    sharedPanelOriginalName = null;
    sharedPanelOwnAttributes = [];
    sharedPanelInheritedAttributes = [];
    sharedPanelViewOnly = false;
    sharedPanelOnSaveCallback = options.onSave || null;
    sharedPanelDashboardUrl = null;  // Reset dashboard for new entity
    sharedPanelDashboardParams = {};  // Reset dashboard parameter mappings
    sharedPanelBridges = [];  // Reset bridges for new entity
    sharedPanelReference = null;
    sharedPanelDatasets = [];  // Reset datasets for new entity
    sharedPanelActions = [];  // Reset UC function actions for new entity
    sharedPanelJobs = [];
    sharedPanelBusinessRules = [];  // Reset business rules for new entity
    sharedPanelVirtualAttributes = [];  // Reset virtual attributes for new entity
    
    openSharedPanel();
    
    const panel = sharedPanelCurrentSection?.querySelector('.shared-detail-panel');
    if (!panel) {
        console.log('[SharedPanel] Panel not found after openSharedPanel');
        return;
    }
    
    setSharedPanelHeader(
        panel,
        '<i class="bi bi-plus-circle"></i> <span id="sharedPanelItemName">Add Entity</span>',
        ''
    );
    await renderEntityForm(panel, null);
    // A name already checked by Add Entity is prefilled, before dirty tracking starts.
    if (options.name) {
        const nameInput = panel.querySelector('#sharedEntityName');
        if (nameInput) nameInput.value = options.name;
    }
    attachDirtyTracking();
}

async function openEntityPanelForEdit(idx, options = {}) {
    // Viewers / older-version readers fall through to the view-only
    // panel so the icon button, attribute add/remove, dashboard assign
    // and bridge add controls (rendered behind the ``!viewOnly`` guard
    // in renderEntityForm / renderSharedEntityAttributes / …) are not
    // even emitted into the DOM. Saves us a per-button CSS sweep and
    // keeps a single source of truth.
    if (!_canEditOntologyPanel()) {
        return openEntityPanelForView(idx, options);
    }
    await checkDirtyBeforeSwitch();
    console.log('[SharedPanel] openEntityPanelForEdit called, idx:', idx);
    const cls = OntologyState.config.classes[idx];
    if (!cls) {
        console.log('[SharedPanel] Class not found at index:', idx);
        return;
    }
    // A virtual entity belongs to another context: every field stays frozen.
    if (cls.reference) return openEntityPanelForView(idx, options);
    
    sharedPanelEditType = 'entity';
    sharedPanelEditIndex = idx;
    sharedPanelOriginalName = cls.name;
    sharedPanelViewOnly = false;
    sharedPanelOnSaveCallback = options.onSave || null;
    sharedPanelDashboardUrl = cls.dashboard || null;  // Load existing dashboard URL
    sharedPanelDashboardParams = cls.dashboardParams || {};  // Load existing parameter mappings
    sharedPanelBridges = cls.bridges ? JSON.parse(JSON.stringify(cls.bridges)) : [];
    sharedPanelReference = cls.reference ? (cls.importedFrom || {}) : null;
    sharedPanelDatasets = _normalizeClassDatasets(cls);
    const splitActions = _splitClassActions(cls.actions);
    sharedPanelActions = splitActions.uc;
    sharedPanelJobs = splitActions.jobs;
    sharedPanelBusinessRules = cls.business_rules ? JSON.parse(JSON.stringify(cls.business_rules)) : [];
    sharedPanelVirtualAttributes = cls.virtualAttributes ? JSON.parse(JSON.stringify(cls.virtualAttributes)) : [];

    console.log('[SharedPanel] Edit - Loaded class:', cls.name, 'dataProperties:', (cls.dataProperties || []).length);
    
    sharedPanelVirtualAncestorAttrs = new Map();
    await _prefetchVirtualAncestors(cls.parent);
    sharedPanelInheritedAttributes = getSharedInheritedProperties(cls.parent);
    const inheritedNames = new Set(sharedPanelInheritedAttributes.map(a => a.name));
    sharedPanelOwnAttributes = (cls.dataProperties || [])
        .map(p => EnumValues.toPanel(p))
        .filter(a => !inheritedNames.has(a.name));
    
    // Jump straight to a specific tab (e.g. Designer context-menu shortcuts)
    if (options.activeTab) _entityPanelActiveTab = options.activeTab;
    
    openSharedPanel();
    
    const panel = sharedPanelCurrentSection?.querySelector('.shared-detail-panel');
    if (!panel) {
        console.log('[SharedPanel] Panel not found after openSharedPanel');
        return;
    }
    
    const emoji = cls.emoji || OntologyState.defaultClassEmoji || '📦';
    setSharedPanelHeader(
        panel,
        `${emoji} <span id="sharedPanelItemName">${escapeHtml(cls.name)}</span>`,
        cls.uri || '',
        cls
    );
    await renderEntityForm(panel, cls);
    attachDirtyTracking();
}

/**
 * Virtual entity: overlay the source context's content (Model, Behaviour, Links,
 * attributes) read from the source at display time. Nothing is stored here; on
 * failure the local copy is shown with a notice.
 */
async function _withSourceView(local) {
    try {
        const resp = await fetch(`/ontology/entity-import/source-entity?name=${encodeURIComponent(local.name)}`, { credentials: 'same-origin' });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok || body.success === false) {
            throw new Error([body.message, body.detail].filter(Boolean).join(': ') || `Request failed (${resp.status})`);
        }
        const view = { ...local };
        Object.entries(body.entity || {}).forEach(([field, value]) => {
            if (value == null) delete view[field];
            else view[field] = value;
        });
        return { ...view, _sourceConstraints: body.constraints || [], _sourceVersion: body.version || '' };
    } catch (err) {
        console.warn('[SharedPanel] Source view unavailable:', err);
        return { ...local, _sourceError: err.message };
    }
}

async function openEntityPanelForView(idx, options = {}) {
    await checkDirtyBeforeSwitch();
    const local = OntologyState.config.classes[idx];
    if (!local) return;
    const cls = local.reference ? await _withSourceView(local) : local;
    
    sharedPanelEditType = 'entity';
    sharedPanelEditIndex = idx;
    sharedPanelOriginalName = cls.name;  // Unlink on a frozen virtual entity needs it
    sharedPanelViewOnly = true;
    sharedPanelOnSaveCallback = null;
    sharedPanelDashboardUrl = cls.dashboard || null;  // Load existing dashboard URL
    sharedPanelDashboardParams = cls.dashboardParams || {};  // Load existing parameter mappings
    sharedPanelBridges = cls.bridges ? JSON.parse(JSON.stringify(cls.bridges)) : [];
    sharedPanelReference = cls.reference ? (cls.importedFrom || {}) : null;
    sharedPanelDatasets = _normalizeClassDatasets(cls);
    const splitActions = _splitClassActions(cls.actions);
    sharedPanelActions = splitActions.uc;
    sharedPanelJobs = splitActions.jobs;
    sharedPanelBusinessRules = cls.business_rules ? JSON.parse(JSON.stringify(cls.business_rules)) : [];
    sharedPanelVirtualAttributes = cls.virtualAttributes ? JSON.parse(JSON.stringify(cls.virtualAttributes)) : [];

    sharedPanelVirtualAncestorAttrs = new Map();
    await _prefetchVirtualAncestors(cls.parent);
    sharedPanelInheritedAttributes = getSharedInheritedProperties(cls.parent);
    const inheritedNames = new Set(sharedPanelInheritedAttributes.map(a => a.name));
    sharedPanelOwnAttributes = (cls.dataProperties || [])
        .map(p => EnumValues.toPanel(p))
        .filter(a => !inheritedNames.has(a.name));
    
    // Jump straight to a specific tab (e.g. Designer context-menu shortcuts)
    if (options.activeTab) _entityPanelActiveTab = options.activeTab;
    
    openSharedPanel();
    
    const panel = sharedPanelCurrentSection?.querySelector('.shared-detail-panel');
    if (!panel) return;
    
    const emoji = cls.emoji || OntologyState.defaultClassEmoji || '📦';
    setSharedPanelHeader(
        panel,
        `<i class="bi bi-eye"></i> ${emoji} <span id="sharedPanelItemName">${escapeHtml(cls.name)}</span>`,
        cls.uri || '',
        cls
    );
    await renderEntityForm(panel, cls, true);
}

/** Disjoint and equivalent class names a constraint list declares for *className*. */
function _constraintValues(constraints, className) {
    const values = { disjointWith: [], equivalentTo: [] };
    constraints.filter(c => c.className === className).forEach(c => {
        if (c.type === 'disjointWith') values.disjointWith = c.disjointClasses || [];
        if (c.type === 'equivalentTo') values.equivalentTo = c.equivalentClasses || [];
    });
    return values;
}

async function renderEntityForm(panel, cls, viewOnly = false) {
    const body = panel.querySelector('#sharedPanelBody');
    
    const parentOptions = OntologyState.config.classes
        .filter(c => !cls || c.name !== cls.name)
        .map(c => `<option value="${escapeHtml(c.name)}" ${cls && cls.parent === c.name ? 'selected' : ''}>${escapeHtml(c.emoji || '📦')} ${escapeHtml(c.name)}</option>`)
        .join('');
    // A source parent this context does not hold is still shown (read-only).
    const sourceParentOption = viewOnly && cls?.parent && !OntologyState.config.classes.some(c => c.name === cls.parent)
        ? `<option value="${escapeHtml(cls.parent)}" selected>${escapeHtml(cls.parent)}</option>`
        : '';
    
    // Options for disjoint/equivalent (exclude current class)
    const otherClassOptions = OntologyState.config.classes
        .filter(c => !cls || c.name !== cls.name)
        .map(c => `<option value="${escapeHtml(c.name)}">${escapeHtml(c.emoji || '📦')} ${escapeHtml(c.name)}</option>`)
        .join('');
    
    const emoji = cls?.emoji || OntologyState.defaultClassEmoji || '📦';
    const disabled = viewOnly ? 'disabled' : '';
    
    // Load constraints from server (the ONLY source of truth for constraints).
    // A virtual entity shows the constraints its source context declares.
    let disjointWith = [];
    let equivalentTo = [];
    
    if (cls?.reference) {
        ({ disjointWith, equivalentTo } = _constraintValues(cls._sourceConstraints || [], cls.name));
    } else if (cls?.name) {
        try {
            const response = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
            const data = await response.json();
            if (data.success && data.constraints) {
                ({ disjointWith, equivalentTo } = _constraintValues(data.constraints, cls.name));
            }
        } catch (error) {
            console.error('[SharedPanel] Error loading entity constraints:', error);
        }
    }
    // Names declared by a source context that this context does not hold.
    const sourceOnly = viewOnly
        ? [...new Set([...disjointWith, ...equivalentTo])]
            .filter(n => !OntologyState.config.classes.some(c => c.name === n))
        : [];
    const sourceOnlyOptions = sourceOnly
        .map(n => `<option value="${escapeHtml(n)}" selected>${escapeHtml(n)}</option>`).join('');

    let groupOptions = '<option value="">-- None --</option>';
    let currentGroup = '';
    try {
        const gRes = await fetch('/ontology/groups/list', { credentials: 'same-origin' });
        const gData = await gRes.json();
        if (gData.success && gData.groups) {
            gData.groups.forEach(g => {
                const isMember = (g.members || []).includes(cls?.name);
                if (isMember) currentGroup = g.name;
                const sel = isMember ? 'selected' : '';
                const icon = g.icon || '';
                groupOptions += `<option value="${escapeHtml(g.name)}" ${sel}>${escapeHtml(icon)} ${escapeHtml(g.label || g.name)}</option>`;
            });
        }
    } catch (e) {
        console.warn('[SharedPanel] Could not load groups:', e);
    }
    
    const _eTab = ENTITY_PANEL_TABS.includes(_entityPanelActiveTab) ? _entityPanelActiveTab : 'details';
    const _canRetargetVirtual = Boolean(cls?.reference && (cls.importedFrom || {}).domain && _canEditOntologyPanel());
    const _virtualVersionControl = _canRetargetVirtual
        ? `<div class="d-flex align-items-center gap-2 mt-2 pt-2 border-top border-success-subtle">
                <label for="virtualEntityVersionSelect" class="small text-nowrap mb-0">Target version:</label>
                <select id="virtualEntityVersionSelect" class="form-select form-select-sm py-0" style="width: auto; min-width: 90px;"
                    data-entity="${escapeHtml(cls.name || '')}"
                    data-domain="${escapeHtml(cls.importedFrom.domain)}"
                    data-current-version="${escapeHtml(String(cls.importedFrom.version || ''))}"
                    onchange="repinVirtualEntityVersion(this)">
                    <option value="${escapeHtml(String(cls.importedFrom.version || ''))}">v${escapeHtml(String(cls.importedFrom.version || ''))}</option>
                </select>
           </div>`
        : '';
    const virtualNotice = cls?.reference
        ? `<div class="alert alert-success small py-2 mb-2"><i class="bi bi-box-arrow-up-right me-1"></i>Virtual entity: it belongs to ${_virtualOriginHtml(cls)} and cannot be edited here. Unlink it (Model tab, Bridges section) to edit it locally.${_virtualVersionControl}</div>`
          + (cls._sourceError
              ? `<div class="alert alert-warning small py-2 mb-2"><i class="bi bi-exclamation-triangle me-1"></i>Could not read the source context (${escapeHtml(cls._sourceError)}). Showing the local copy.</div>`
              : '')
        : '';
    body.innerHTML = `
        ${virtualNotice}
        <div id="sharedEntityAssignmentLink"></div>
        <form id="sharedEntityForm">
            ${renderFormTabsNav([
                { id: 'details', icon: 'bi-info-circle', label: 'General' },
                { id: 'attributes', icon: 'bi-tags', label: 'Attrs.' },
                { id: 'model', icon: 'bi-diagram-2', label: 'Model' },
                { id: 'behaviour', icon: 'bi-lightning', label: 'Behaviour' },
                { id: 'links', icon: 'bi-link-45deg', label: 'Links' },
            ], _eTab)}

            <div class="form-tab-pane ${_eTab === 'details' ? 'active' : ''}" data-form-tab-content="details">
                <div class="mb-3">
                    <label for="sharedEntityName" class="form-label">Icon and ID <span class="text-danger">*</span></label>
                    <div class="panel-identity-row">
                        <div class="input-group input-group-sm panel-identity-icon">
                            <input type="text" class="form-control" id="sharedEntityIcon" value="${escapeHtml(emoji)}" ${disabled} maxlength="2" aria-label="Icon">
                            <button type="button" class="btn btn-outline-secondary" id="sharedEntityEmojiBtn" ${disabled} aria-label="Pick an icon"><i class="bi bi-emoji-smile"></i></button>
                        </div>
                        <input type="text" class="form-control form-control-sm" id="sharedEntityName" value="${escapeHtml(cls?.name || '')}" ${disabled} required>
                    </div>
                    <div id="sharedEntityEmojiPickerMount"></div>
                </div>
                <div class="mb-3">
                    <label for="sharedEntityLabel" class="form-label">Label</label>
                    <input type="text" class="form-control form-control-sm" id="sharedEntityLabel" value="${escapeHtml(cls?.label || cls?.name || '')}" ${disabled} placeholder="Defaults to ID if empty">
                </div>
                <div class="mb-3">
                    <label for="sharedEntityDescription" class="form-label">Description</label>
                    <textarea class="form-control form-control-sm" id="sharedEntityDescription" rows="2" ${disabled}>${escapeHtml(cls?.comment || cls?.description || '')}</textarea>
                </div>
                <div class="mb-3">
                    <label for="sharedEntityGroup" class="form-label">Group</label>
                    <select class="form-select form-select-sm" id="sharedEntityGroup" ${disabled}
                        data-entity="${escapeHtml(cls?.name || '')}"
                        data-prev-group="${escapeHtml(currentGroup)}"
                        onchange="onSharedEntityGroupChange(this.dataset.entity, this.value, this.dataset.prevGroup)">
                        ${groupOptions}
                    </select>
                    <div class="form-text" id="sharedEntityGroupExclusiveHint">
                        An entity can belong to only one group.
                    </div>
                </div>
            </div>

            <div class="form-tab-pane ${_eTab === 'attributes' ? 'active' : ''}" data-form-tab-content="attributes">
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityAttributes', icon: 'bi-tags', title: 'Mapped attributes',
                        subtitle: 'Data properties filled from the mapping.', viewOnly,
                        menu: [
                            { icon: 'bi-database', label: 'From data assets', onclick: 'openMetadataAttributePicker()' },
                            { icon: 'bi-pencil', label: 'Manually', onclick: 'addSharedEntityAttribute()' },
                        ] })}
                    <div id="sharedEntityAttributes" class="panel-section-body"></div>
                </section>
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityVirtualAttributes', icon: 'bi-magic', title: 'Virtual attributes', chip: 'viewed',
                        subtitle: 'Values computed by a Unity Catalog function.',
                        help: 'The function takes exactly one parameter: the ID of the entity. Values are not mapped, not stored in the graph, and not queryable in SPARQL or GraphQL.',
                        onAdd: 'openVirtualAttributeSelectorModal()', viewOnly })}
                    <div id="sharedEntityVirtualAttributes" class="panel-section-body"><div id="sharedEntityVirtualAttributesContent"></div></div>
                </section>
            </div>

            <div class="form-tab-pane ${_eTab === 'model' ? 'active' : ''}" data-form-tab-content="model">
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityParent', icon: 'bi-diagram-2', title: 'Inherits from', labelFor: 'sharedEntityParent',
                        subtitle: 'The parent’s attributes and relationships apply here too.' })}
                    <select class="form-select form-select-sm" id="sharedEntityParent" ${disabled} onchange="onSharedEntityParentChange()">
                        <option value="">-- None --</option>
                        ${sourceParentOption}
                        ${parentOptions}
                    </select>
                    <div id="sharedEntityInheritedRelations" class="panel-inherited"></div>
                </section>
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityEquivalentTo', icon: 'bi-arrows-angle-expand', title: 'Equivalent to',
                        subtitle: 'Entities with exactly the same instances.' })}
                    <select id="sharedEntityEquivalentTo" class="d-none" multiple aria-hidden="true" tabindex="-1">${otherClassOptions}${sourceOnlyOptions}</select>
                    <div id="sharedEntityEquivalentToChips" class="panel-axiom-chips"></div>
                    ${!viewOnly ? `<select class="form-select form-select-sm panel-axiom-add" id="sharedEntityEquivalentToAdd" aria-label="Add an equivalent entity" onchange="addSharedAxiomChip('sharedEntityEquivalentTo', this)"></select>` : ''}
                </section>
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityDisjointWith', icon: 'bi-x-circle', title: 'Disjoint with',
                        subtitle: 'No instance can belong to both.' })}
                    <select id="sharedEntityDisjointWith" class="d-none" multiple aria-hidden="true" tabindex="-1">${otherClassOptions}${sourceOnlyOptions}</select>
                    <div id="sharedEntityDisjointWithChips" class="panel-axiom-chips"></div>
                    ${!viewOnly ? `<select class="form-select form-select-sm panel-axiom-add" id="sharedEntityDisjointWithAdd" aria-label="Add a disjoint entity" onchange="addSharedAxiomChip('sharedEntityDisjointWith', this)"></select>` : ''}
                </section>
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityBridges', icon: 'bi-signpost-2', title: 'Bridges',
                        subtitle: 'Links to entities in other contexts.', onAdd: 'openBridgeSelectorModal()', viewOnly })}
                    <div id="sharedEntityBridges" class="panel-section-body"><div id="sharedEntityBridgesContent"></div></div>
                </section>
            </div>

            <div class="form-tab-pane ${_eTab === 'behaviour' ? 'active' : ''}" data-form-tab-content="behaviour">
                <div class="panel-pane-intro">What the Knowledge Graph can run on one entity.</div>
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityActions', icon: 'bi-lightning-charge', title: 'Functions', chip: 'result',
                        subtitle: 'Run on demand; the result is shown to the user.',
                        help: 'A Unity Catalog function taking exactly one parameter: the ID of the entity.',
                        onAdd: 'openActionSelectorModal()', viewOnly })}
                    <div id="sharedEntityActions" class="panel-section-body"><div id="sharedEntityActionsContent"></div></div>
                </section>
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityJobs', icon: 'bi-play-circle', title: 'Jobs', chip: 'background',
                        subtitle: 'Start a Databricks Job for this entity.',
                        help: 'The job must declare an entity_id parameter. Spark runs as the job’s run-as identity; on Lakehouse contexts the trigger is on behalf of the signed-in user.',
                        onAdd: 'openJobSelectorModal()', viewOnly })}
                    <div id="sharedEntityJobs" class="panel-section-body"><div id="sharedEntityJobsContent"></div></div>
                </section>
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityBusinessRules', icon: 'bi-diagram-3', title: 'Inference rules (IF-THEN)', chip: 'graphWrite',
                        subtitle: 'Infer new facts for this entity.',
                        help: 'IF-THEN rules from Ontology → Business Rules, triggered on a single entity. The inferred triples are written to the graph.',
                        onAdd: 'openBusinessRuleSelectorModal()', viewOnly })}
                    <div id="sharedEntityBusinessRules" class="panel-section-body"><div id="sharedEntityBusinessRulesContent"></div></div>
                </section>
            </div>

            <div class="form-tab-pane ${_eTab === 'links' ? 'active' : ''}" data-form-tab-content="links">
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityDashboard', icon: 'bi-speedometer2', title: 'Dashboard',
                        subtitle: 'Opened from the entity, with parameters set from it.', onAdd: 'openDashboardSelectorModal()', viewOnly })}
                    <div id="sharedEntityDashboard" class="panel-section-body"><div id="sharedEntityDashboardContent"></div></div>
                </section>
                <section class="panel-section">
                    ${panelSectionHeader({ targetId: 'sharedEntityDataset', icon: 'bi-table', title: 'Datasets',
                        subtitle: 'Unity Catalog tables, views, or metric views matched to the entity on a key column.', onAdd: 'openDatasetSelectorModal()', viewOnly })}
                    <div id="sharedEntityDataset" class="panel-section-body"><div id="sharedEntityDatasetContent"></div></div>
                </section>
            </div>
        </form>
    `;
    
    [['sharedEntityDisjointWith', disjointWith], ['sharedEntityEquivalentTo', equivalentTo]].forEach(([selectId, values]) => {
        const select = panelGetById(selectId);
        if (select) {
            Array.from(select.options).forEach(opt => { opt.selected = values.includes(opt.value); });
        }
    });
    renderSharedAxiomChips('sharedEntityEquivalentTo', viewOnly);
    renderSharedAxiomChips('sharedEntityDisjointWith', viewOnly);
    
    renderSharedEntityAttributes(viewOnly);
    renderSharedEntityVirtualAttributes(viewOnly);
    renderSharedEntityDashboard(viewOnly);
    renderSharedEntityDataset(viewOnly);
    renderSharedEntityActions(viewOnly);
    renderSharedEntityJobs(viewOnly);
    renderSharedEntityBusinessRules(viewOnly);
    if (_canRetargetVirtual) {
        _populateVirtualVersionSelect(body, cls);
    }
    renderSharedEntityBridges(viewOnly);
    if (!viewOnly) {
        var _btnEl = panelGetById('sharedEntityEmojiBtn');
        if (_btnEl) {
            EmojiPicker.create({
                triggerEl:   _btnEl,
                inputEl:     panelGetById('sharedEntityIcon'),
                containerEl: panelGetById('sharedEntityEmojiPickerMount')
            });
        }
    }

    if (cls?.name) {
        _renderAssignmentLink('sharedEntityAssignmentLink', 'entity', cls.name);
    }
    renderSharedInheritedRelations(cls);
}

/**
 * Equivalent To / Disjoint With: the hidden multi-select stays the source
 * read on save; chips show its selected options and the add list the rest.
 */
function renderSharedAxiomChips(selectId, viewOnly) {
    const select = panelGetById(selectId);
    const chips = panelGetById(`${selectId}Chips`);
    if (!select || !chips) return;
    const options = Array.from(select.options);
    const selected = options.filter(o => o.selected);
    chips.innerHTML = selected.length
        ? selected.map(o => `
            <span class="panel-axiom-chip">${escapeHtml(o.textContent.trim())}${viewOnly ? '' :
                `<button type="button" class="btn-close" onclick="removeSharedAxiomChip('${selectId}', ${options.indexOf(o)})" aria-label="Remove ${escapeHtml(o.value)}"></button>`}</span>`).join('')
        : `<span class="panel-axiom-none">None</span>`;
    _updatePanelSection(selectId, { count: selected.length });

    const add = panelGetById(`${selectId}Add`);
    if (!add) return;
    const free = options.filter(o => !o.selected);
    add.innerHTML = `<option value="">+ Add entity…</option>` +
        free.map(o => `<option value="${options.indexOf(o)}">${escapeHtml(o.textContent.trim())}</option>`).join('');
    add.disabled = free.length === 0;
}

function addSharedAxiomChip(selectId, addSelect) {
    const option = panelGetById(selectId)?.options[Number(addSelect.value)];
    if (addSelect.value === '' || !option) return;
    option.selected = true;
    markPanelDirty();
    renderSharedAxiomChips(selectId, false);
    panelGetById(`${selectId}Add`)?.focus();
}

function removeSharedAxiomChip(selectId, optionIndex) {
    const option = panelGetById(selectId)?.options[optionIndex];
    if (!option) return;
    option.selected = false;
    renderSharedAxiomChips(selectId, false);
    panelGetById(`${selectId}Add`)?.focus();
}

function renderSharedEntityAttributes(viewOnly = false) {
    const container = panelGetById('sharedEntityAttributes');
    if (!container) return;
    const inherited = sharedPanelInheritedAttributes;
    const own = sharedPanelOwnAttributes;
    // Code-list attributes show the list's values: fetch the lists once, then redraw.
    if (typeof CodeLists !== 'undefined' && !CodeLists.loaded && [...inherited, ...own].some(a => a.codeListUri)) {
        CodeLists.ensureLoaded().then(() => renderSharedEntityAttributes(viewOnly), () => {});
    }
    _updatePanelSection('sharedEntityAttributes', { count: inherited.length + own.length });
    if (!inherited.length && !own.length) {
        container.innerHTML = panelEmptyState('No mapped attributes yet.', 'Add an attribute', 'addSharedEntityAttribute()', viewOnly);
        return;
    }
    const inheritedHtml = inherited.map((attr, idx) => `
        <div class="panel-attr-row panel-attr-row--inherited">
            <i class="bi bi-lock panel-item-icon" aria-hidden="true"></i>
            <span class="panel-attr-name">${escapeHtml(attr.name || '')}</span>
            ${EnumValues.toggleHtml(attr, 'inherited', idx, true)}
            <span class="panel-attr-origin">inherited</span>
        </div>${EnumValues.bodyHtml(attr, idx, true)}`).join('');
    const ownHtml = own.map((attr, idx) => `
        <div class="panel-attr-row">
            <i class="bi bi-tag panel-item-icon" aria-hidden="true"></i>
            <input type="text" class="form-control form-control-sm panel-inline-field" value="${escapeHtml(attr.name || '')}" ${viewOnly ? 'disabled' : ''} placeholder="Attribute ID" aria-label="Attribute ID" onchange="updateSharedEntityAttribute(${idx}, this.value)">
            ${EnumValues.toggleHtml(attr, 'own', idx, viewOnly)}
            ${!viewOnly ? `<button type="button" class="btn btn-sm btn-outline-danger py-0 px-1" onclick="removeSharedEntityAttribute(${idx})" title="Remove attribute" aria-label="Remove attribute"><i class="bi bi-x"></i></button>` : ''}
        </div>${EnumValues.bodyHtml(attr, idx, viewOnly)}`).join('');
    container.innerHTML = `<div class="panel-list">${inheritedHtml}${ownHtml}</div>`;
}

/**
 * Mirror the open entity's attribute buffer into OntologyState.config now.
 *
 * The panel is an edit buffer, but attribute add/remove/rename must not wait
 * for an explicit Save: a background autosave (autoGenerateOwl → saveConfig, a
 * section init, the registry unload beacon …) can persist OntologyState.config
 * at any moment, and if the buffer edit has not been mirrored yet that autosave
 * re-persists the pre-edit attribute list — the bug where a removed attribute
 * reappears after leaving and returning. We only touch the open class's
 * dataProperties (own attributes); name/parent/dataset etc. stay in the form
 * until Save, and the class index is stable, so this is safe. Matches the
 * shape saveSharedEntity writes (own attributes only; inherited are derived).
 *
 * @param {boolean} persist When true, also push the config to the session so
 *     the edit survives an immediate navigation without relying on the unload
 *     flush.
 */
function commitOpenEntityAttributesToConfig(persist) {
    if (sharedPanelEditType !== 'entity' || sharedPanelEditIndex < 0) return;
    const cls = OntologyState.config?.classes?.[sharedPanelEditIndex];
    if (!cls) return;
    cls.dataProperties = sharedPanelOwnAttributes
        .filter(a => a.name && a.name.trim())
        .map(a => EnumValues.toStored(a));
    if (persist && typeof window.saveConfigToSession === 'function') {
        window.saveConfigToSession();
    }
}

function addSharedEntityAttribute() {
    sharedPanelOwnAttributes.push({ name: '' });
    markPanelDirty();
    commitOpenEntityAttributesToConfig(false);
    renderSharedEntityAttributes(false);
    setTimeout(() => {
        const inputs = document.querySelectorAll('#sharedEntityAttributes input:not([disabled])');
        if (inputs.length > 0) inputs[inputs.length - 1].focus();
    }, 50);
}

function updateSharedEntityAttribute(idx, value) {
    if (sharedPanelOwnAttributes[idx]) EnumValues.rename(sharedPanelOwnAttributes[idx], value.trim());
    markPanelDirty();
    // Rename typed by the user: mirror into config immediately, and persist so
    // the session reflects it even if the user navigates right after.
    commitOpenEntityAttributesToConfig(true);
}

function removeSharedEntityAttribute(idx) {
    sharedPanelOwnAttributes.splice(idx, 1);
    markPanelDirty();
    // Persist the removal now: a background autosave must not re-add the
    // attribute from a stale OntologyState.config after we leave the page.
    commitOpenEntityAttributesToConfig(true);
    renderSharedEntityAttributes(false);
}

function toggleSharedAttributeValues(kind, idx) {
    const attr = (kind === 'own' ? sharedPanelOwnAttributes : sharedPanelInheritedAttributes)[idx];
    if (!attr) return;
    attr.enumOpen = !attr.enumOpen;
    if (attr.enumOpen && kind === 'own' && !sharedPanelViewOnly && !attr.codeListUri && !(attr.enumValues || []).length) {
        attr.enumValues = [{ value: '' }];
    }
    renderSharedEntityAttributes(sharedPanelViewOnly);
}

/**
 * Switch an own attribute between its own allowed values and a code list (#364).
 * The two are exclusive: choosing a list drops the inline values, and the reverse.
 */
async function setSharedAttributeSource(idx, source) {
    const attr = sharedPanelOwnAttributes[idx];
    if (!attr || !_canEditOntologyPanel()) return;
    if (source === 'codelist') {
        await CodeLists.ensureLoaded().catch(() => {});
        const first = CodeLists.cached()[0];
        if (!first) {
            showNotification('No code list yet: an administrator can create one in Semantic > Code lists', 'warning');
            return;
        }
        delete attr.enumValues;
        attr.codeListUri = first.uri;
        attr.codeListValueField = attr.codeListValueField === 'label' ? 'label' : 'notation';
    } else {
        delete attr.codeListUri;
        delete attr.codeListValueField;
        attr.enumValues = [{ value: '' }];
    }
    _commitSharedAttributeValues(true);
}

function setSharedAttributeCodeList(idx, uri) {
    const attr = sharedPanelOwnAttributes[idx];
    if (!attr?.codeListUri || !_canEditOntologyPanel() || !CodeLists.find(uri)) return;
    attr.codeListUri = uri;
    _commitSharedAttributeValues(true);
}

function setSharedAttributeCodeListField(idx, field) {
    const attr = sharedPanelOwnAttributes[idx];
    if (!attr?.codeListUri || !_canEditOntologyPanel()) return;
    attr.codeListValueField = field === 'label' ? 'label' : 'notation';
    _commitSharedAttributeValues(true);
}

/** Mirror a change to the allowed values, like any other attribute edit. */
function _commitSharedAttributeValues(persist) {
    markPanelDirty();
    commitOpenEntityAttributesToConfig(persist);
    renderSharedEntityAttributes(false);
}

function addSharedAttributeValue(idx) {
    const attr = sharedPanelOwnAttributes[idx];
    if (!attr || !_canEditOntologyPanel()) return;
    attr.enumValues = [...(attr.enumValues || []), { value: '' }];
    _commitSharedAttributeValues(false);
}

function updateSharedAttributeValue(idx, valueIdx, field, text) {
    const attr = sharedPanelOwnAttributes[idx];
    const row = attr?.enumValues?.[valueIdx];
    if (!row || !_canEditOntologyPanel()) return;
    row[field] = text.trim();
    markPanelDirty();
    // No re-render: it would take the focus away while tabbing between fields.
    commitOpenEntityAttributesToConfig(true);
    if (field === 'value' && EnumValues.duplicate(attr.enumValues) !== null) {
        showNotification(`"${row.value}" is already in the list`, 'warning');
    }
}

function removeSharedAttributeValue(idx, valueIdx) {
    const attr = sharedPanelOwnAttributes[idx];
    if (!attr?.enumValues || !_canEditOntologyPanel()) return;
    attr.enumValues.splice(valueIdx, 1);
    _commitSharedAttributeValues(true);
}

function toggleSharedAttributeValueDetails(idx, valueIdx) {
    const row = sharedPanelOwnAttributes[idx]?.enumValues?.[valueIdx];
    if (!row) return;
    row._detailsOpen = !row._detailsOpen;
    renderSharedEntityAttributes(false);
}

function renderSharedInheritedRelations(cls) {
    const box = panelGetById('sharedEntityInheritedRelations');
    if (!box) return;
    if (!cls || !cls.name || typeof outgoingRelationsForClass !== 'function') {
        box.innerHTML = '';
        box.style.display = 'none';
        return;
    }
    const classes = (OntologyState.config.classes || []).map(c =>
        c.name === cls.name ? { ...c, parent: cls.parent } : c
    );
    const inherited = outgoingRelationsForClass(
        classes,
        OntologyState.config.properties || [],
        cls.name
    ).filter(r => r.inherited);
    if (!inherited.length) {
        box.innerHTML = '';
        box.style.display = 'none';
        return;
    }
    box.style.display = '';
    box.innerHTML = `
        <div class="panel-inherited-title">Inherited relationships</div>
        ${inherited.map(r => `
            <button type="button" class="btn btn-link btn-sm panel-inherited-link" data-panel-passive
                onclick="editPropertyByName(${escapeHtml(JSON.stringify(r.name))})">
                <i class="bi bi-arrow-right-short" aria-hidden="true"></i>${escapeHtml(r.label || r.name)}
                <span class="text-muted">→ ${escapeHtml(r.range || '')}</span>
                <span class="panel-attr-origin">from ${escapeHtml(r.inheritedFrom || '')}</span>
            </button>`).join('')}
    `;
}

async function onSharedEntityParentChange() {
    const parentName = panelGetById('sharedEntityParent')?.value;
    await _prefetchVirtualAncestors(parentName);
    sharedPanelInheritedAttributes = getSharedInheritedProperties(parentName);
    renderSharedEntityAttributes(false);
    const cls = OntologyState.config.classes[sharedPanelEditIndex];
    const name = cls?.name || panelGetById('sharedEntityName')?.value;
    renderSharedInheritedRelations({ ...(cls || {}), name, parent: parentName });
}

function onSharedEntityGroupChange(entityName, newGroup, previousGroup) {
    if (!entityName) return;
    const requests = [];
    if (previousGroup && previousGroup !== newGroup) {
        requests.push(fetch('/ontology/groups/members', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ name: previousGroup, remove: [entityName] })
        }));
    }
    if (newGroup) {
        requests.push(fetch('/ontology/groups/members', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ name: newGroup, add: [entityName] })
        }));
    }
    Promise.all(requests)
        .then(responses => Promise.all(responses.map(r => r.json())))
        .then(results => {
            const failed = results.find(r => !r.success);
            if (failed) {
                showNotification(failed.message || 'Failed to update group membership', 'error');
            } else {
                const label = newGroup || 'none';
                showNotification(`${entityName} is now in group: ${label}`, 'success');
            }
            const sel = panelGetById('sharedEntityGroup');
            if (sel) sel.dataset.prevGroup = newGroup;
            if (typeof window.refreshStudioGroups === 'function') {
                window.refreshStudioGroups();
            }
        })
        .catch(err => {
            console.error('[SharedPanel] Group update failed:', err);
            showNotification('Could not update group membership', 'error');
        });
}

/**
 * Rebuild the General-tab Group <select> after create/edit/delete from Studio.
 * @param {Array<{name: string, label?: string, icon?: string}>} [groups]
 */
async function refreshSharedEntityGroupOptions(groups) {
    const sel = panelGetById('sharedEntityGroup');
    if (!sel) return;
    let list = groups;
    if (!list) {
        try {
            const gRes = await fetch('/ontology/groups/list', { credentials: 'same-origin' });
            const gData = await gRes.json();
            list = (gData.success && gData.groups) ? gData.groups : [];
        } catch (e) {
            console.warn('[SharedPanel] Could not refresh groups:', e);
            return;
        }
    }
    const current = sel.value || '';
    let html = '<option value="">-- None --</option>';
    list.forEach(g => {
        const icon = g.icon || '📁';
        const selAttr = g.name === current ? 'selected' : '';
        html += `<option value="${escapeHtml(g.name)}" ${selAttr}>${escapeHtml(icon)} ${escapeHtml(g.label || g.name)}</option>`;
    });
    sel.innerHTML = html;
    if (current && ![...sel.options].some(o => o.value === current)) {
        sel.value = '';
        sel.dataset.prevGroup = '';
    }
}
window.refreshSharedEntityGroupOptions = refreshSharedEntityGroupOptions;

// Emoji picker functions removed — now uses global EmojiPicker.create() (emoji-picker.js)

// =====================================================
// DASHBOARD FUNCTIONS
// =====================================================

/**
 * Render the dashboard section in the entity form
 */
function renderSharedEntityDashboard(viewOnly = false) {
    const container = panelGetById('sharedEntityDashboardContent');
    if (!container) return;
    _updatePanelSection('sharedEntityDashboard', { count: sharedPanelDashboardUrl ? 1 : 0, single: true });

    if (sharedPanelDashboardUrl) {
        const dashboardName = extractDashboardNameFromUrl(sharedPanelDashboardUrl);
        
        // Build parameter mappings display
        const mappings = Object.entries(sharedPanelDashboardParams || {});
        let mappingsHtml = '';
        if (mappings.length > 0) {
            mappingsHtml = `
                <div class="panel-item-sub">
                    <div class="panel-item-sub-label">Parameters</div>
                    ${mappings.map(([param, mapping]) => {
                        // Handle both old format (string) and new format (object)
                        const attrName = typeof mapping === 'object' ? mapping.attribute : mapping;
                        const displayName = attrName === '__ID__' ? 'Entity ID' : attrName;
                        return `
                            <div class="panel-param-row">
                                <code>${escapeHtml(param)}</code>
                                <i class="bi bi-arrow-left-short text-muted" aria-hidden="true"></i>
                                <span>${escapeHtml(displayName)}</span>
                            </div>
                        `;
                    }).join('')}
                </div>
            `;
        }
        const openLink = `<a href="${escapeHtml(sharedPanelDashboardUrl)}" target="_blank" rel="noopener" class="panel-item-link">Open <i class="bi bi-box-arrow-up-right"></i></a>`;
        container.innerHTML = panelItemRow({
            icon: 'bi-speedometer2', title: dashboardName, badge: openLink,
            removeOnclick: 'removeSharedEntityDashboard()', removeTitle: 'Remove dashboard', viewOnly,
            body: mappingsHtml,
        });
    } else {
        container.innerHTML = panelEmptyState('No dashboard linked yet.', 'Link a dashboard', 'openDashboardSelectorModal()', viewOnly);
    }
}

/**
 * Extract a readable name from the dashboard URL
 */
function extractDashboardNameFromUrl(url) {
    if (!url) return 'Unknown Dashboard';
    try {
        // Try to extract dashboard ID from the URL
        const urlObj = new URL(url);
        const pathParts = urlObj.pathname.split('/');
        const dashId = pathParts[pathParts.length - 1] || pathParts[pathParts.length - 2];
        return dashId ? `Dashboard ${dashId.substring(0, 8)}...` : 'Dashboard';
    } catch {
        return 'Dashboard';
    }
}

/**
 * Remove the assigned dashboard
 */
function removeSharedEntityDashboard() {
    sharedPanelDashboardUrl = null;
    sharedPanelDashboardParams = {};
    markPanelDirty();
    renderSharedEntityDashboard(false);
}

// =====================================================
// UNITY CATALOG DATASET
// =====================================================

function _normalizeClassDatasets(cls) {
    if (!cls) return [];
    if (Array.isArray(cls.datasets) && cls.datasets.length) {
        return JSON.parse(JSON.stringify(cls.datasets));
    }
    if (cls.dataset) {
        return [JSON.parse(JSON.stringify(cls.dataset))];
    }
    return [];
}

function _datasetAssetType(tableType) {
    const t = String(tableType || '').toUpperCase().replace(/\s+/g, '_');
    if (t === 'VIEW') return 'VIEW';
    if (t === 'METRIC_VIEW') return 'METRIC_VIEW';
    return 'TABLE';
}

function _datasetTypeMeta(type) {
    const t = String(type || '').toUpperCase();
    if (t === 'METRIC_VIEW') {
        return { label: 'Metric View', icon: 'bi-graph-up-arrow', badgeClass: 'bg-info text-dark' };
    }
    if (t === 'VIEW') {
        return { label: 'View', icon: 'bi-eye', badgeClass: 'bg-info text-dark' };
    }
    return { label: 'Table', icon: 'bi-table', badgeClass: 'bg-secondary' };
}

/**
 * Render linked Unity Catalog datasets in the entity form
 */
function renderSharedEntityDataset(viewOnly = false) {
    const container = panelGetById('sharedEntityDatasetContent');
    if (!container) return;

    _updatePanelSection('sharedEntityDataset', { count: sharedPanelDatasets.length });
    if (!sharedPanelDatasets.length) {
        container.innerHTML = panelEmptyState('No datasets linked yet.', 'Link a dataset', 'openDatasetSelectorModal()', viewOnly);
        return;
    }

    container.innerHTML = sharedPanelDatasets.map((ds, idx) => {
        const meta = _datasetTypeMeta(ds.type);
        const badge = `<span class="panel-kind-badge">${meta.label}</span>`;
        const fullName = ds.fullName || `${ds.catalog}.${ds.schema}.${ds.asset}`;
        const keyColHtml = !viewOnly
            ? `<div class="panel-key-row">
                 <label class="panel-item-sub-label mb-0" for="datasetKeyColumnSelect-${idx}" title="Column matched against the entity ID">Key column</label>
                 <select class="form-select form-select-sm"
                         id="datasetKeyColumnSelect-${idx}"
                         onchange="onDatasetKeyColumnChange(${idx}, this.value)"
                         disabled>
                   <option value="">Loading columns…</option>
                 </select>
                 <button type="button"
                         class="btn btn-sm btn-outline-secondary d-none"
                         id="datasetKeyColumnRetry-${idx}"
                         onclick="retryDatasetKeyColumns(${idx})">Retry</button>
               </div>`
            : (ds.key_column
                ? `<div class="panel-key-row"><span class="panel-item-sub-label">Key column</span><code>${escapeHtml(ds.key_column)}</code></div>`
                : '');
        const descHtml = !viewOnly
            ? `<div class="panel-desc-row">
                 ${panelInlineField({ value: ds.description || '', placeholder: 'Purpose of this dataset', oninput: `onDatasetDescriptionChange(${idx}, this.value)`, id: `datasetDescriptionInput-${idx}` })}
                 <button type="button"
                         class="btn btn-sm btn-link p-0"
                         id="datasetDescriptionFromUcBtn-${idx}"
                         title="Fill from the Data Assets table description"
                         aria-label="Fill from the Data Assets table description"
                         onclick="loadDatasetDescriptionFromDataSource(${idx})">
                   <i class="bi bi-database-down"></i>
                 </button>
               </div>`
            : panelInlineField({ value: ds.description || '', viewOnly: true });
        return panelItemRow({
            icon: meta.icon, title: ds.asset, badge, meta: fullName,
            removeOnclick: `removeSharedEntityDataset(${idx})`, removeTitle: 'Remove dataset', viewOnly,
            body: keyColHtml + descHtml,
        });
    }).join('');

    if (!viewOnly) {
        sharedPanelDatasets.forEach((ds, idx) => {
            void _loadDatasetKeyColumns(idx, ds);
        });
    }
}

function _setDatasetKeyColumnState(index, label, retry = false) {
    const select = panelGetById(`datasetKeyColumnSelect-${index}`);
    const retryButton = panelGetById(`datasetKeyColumnRetry-${index}`);
    if (select) {
        select.disabled = true;
        select.innerHTML = `<option value="">${escapeHtml(label)}</option>`;
    }
    if (retryButton) retryButton.classList.toggle('d-none', !retry);
}

function _populateDatasetKeyColumnSelect(index, columns) {
    const select = panelGetById(`datasetKeyColumnSelect-${index}`);
    const retryButton = panelGetById(`datasetKeyColumnRetry-${index}`);
    const ds = sharedPanelDatasets[index];
    if (!select || !ds) return;

    let usable = Array.isArray(columns) ? columns : [];
    if (String(ds.type || '').toUpperCase() === 'METRIC_VIEW') {
        const withRoles = usable.filter(c => c && c.role);
        if (withRoles.length) {
            usable = withRoles.filter(c => String(c.role).toLowerCase() !== 'measure');
        }
    }

    const names = usable
        .map(column => String(column?.name || '').trim())
        .filter(Boolean);
    if (!names.length) {
        _setDatasetKeyColumnState(index, 'No columns found', true);
        return;
    }

    const current = ds.key_column || '';
    const options = [new Option('Select a key column…', '')];
    if (current && !names.includes(current)) {
        options.push(new Option(`${current} (missing)`, current, true, true));
    }
    for (const name of names) {
        const selected = name === current;
        options.push(new Option(name, name, selected, selected));
    }
    select.replaceChildren(...options);
    select.disabled = false;
    if (retryButton) retryButton.classList.add('d-none');
}

async function _enrichMetricViewColumns(dataset, columns) {
    if (String(dataset?.type || '').toUpperCase() !== 'METRIC_VIEW') {
        return columns;
    }
    if ((columns || []).some(c => c && c.role)) {
        return columns;
    }
    try {
        const resp = await fetch('/domain/metadata', { credentials: 'same-origin' });
        if (!resp.ok) return columns;
        const data = await resp.json();
        const tables = data.metadata?.tables || [];
        const target = (
            dataset.fullName
            || `${dataset.catalog}.${dataset.schema}.${dataset.asset}`
        ).toLowerCase();
        const match = tables.find(table =>
            String(table.full_name || '').toLowerCase() === target
            || String(table.name || '').toLowerCase() === String(dataset.asset || '').toLowerCase()
        );
        if (!match || !Array.isArray(match.columns) || !match.columns.length) {
            return columns;
        }
        const byName = new Map(
            (columns || []).map(c => [String(c.name || '').toLowerCase(), c])
        );
        return match.columns.map(col => {
            const name = col.name || col.column_name || '';
            const base = byName.get(String(name).toLowerCase()) || { name };
            return {
                ...base,
                name,
                role: col.role || (col.is_measure ? 'measure' : 'dimension'),
            };
        });
    } catch (err) {
        console.warn('[Dataset] Could not enrich metric-view column roles:', err);
        return columns;
    }
}

async function _loadDatasetKeyColumns(index, dataset, force = false) {
    const datasetKey = _datasetKey(dataset);
    if (!datasetKey || !dataset?.catalog || !dataset?.schema || !dataset?.asset) {
        _setDatasetKeyColumnState(index, 'No columns found', true);
        return;
    }

    if (!force && _datasetColumnCache.has(datasetKey)) {
        _populateDatasetKeyColumnSelect(index, _datasetColumnCache.get(datasetKey));
        return;
    }

    _setDatasetKeyColumnState(index, 'Loading columns…');
    try {
        const response = await fetch('/mapping/table-columns', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                catalog: dataset.catalog,
                schema: dataset.schema,
                table: dataset.asset,
            }),
        });
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const data = await response.json();
        let columns = Array.isArray(data.columns) ? data.columns : [];
        columns = await _enrichMetricViewColumns(dataset, columns);
        if (columns.length) {
            _datasetColumnCache.set(datasetKey, columns);
        }
        if (_datasetKey(sharedPanelDatasets[index]) === datasetKey) {
            _populateDatasetKeyColumnSelect(index, columns);
        }
    } catch (error) {
        console.error('[Dataset] Error loading columns:', error);
        if (_datasetKey(sharedPanelDatasets[index]) === datasetKey) {
            _setDatasetKeyColumnState(index, 'Failed to load columns', true);
        }
    }
}

function retryDatasetKeyColumns(index) {
    const ds = sharedPanelDatasets[index];
    if (!ds) return;
    void _loadDatasetKeyColumns(index, ds, true);
}

function onDatasetKeyColumnChange(index, value) {
    const ds = sharedPanelDatasets[index];
    if (!ds) return;
    ds.key_column = value || null;
    markPanelDirty();
}

function onDatasetDescriptionChange(index, value) {
    const ds = sharedPanelDatasets[index];
    if (!ds) return;
    ds.description = value.trim() || null;
    markPanelDirty();
}

async function loadDatasetDescriptionFromDataSource(index) {
    const ds = sharedPanelDatasets[index];
    if (!ds?.catalog || !ds?.schema || !ds?.asset) {
        showNotification('No dataset selected', 'warning', 2500);
        return;
    }
    const btn = panelGetById(`datasetDescriptionFromUcBtn-${index}`);
    const datasetKey = _datasetKey(ds);
    const targetFullName = (
        ds.fullName
        || `${ds.catalog}.${ds.schema}.${ds.asset}`
    ).toLowerCase();
    if (btn) {
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner-border spinner-border-sm" role="status"></span>';
    }
    try {
        const resp = await fetch('/domain/metadata', { credentials: 'same-origin' });
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
        const data = await resp.json();
        if (_datasetKey(sharedPanelDatasets[index]) !== datasetKey) return;
        if (!data.success || !data.has_metadata || !data.metadata?.tables?.length) {
            showNotification('No Data Assets loaded for this context', 'info', 3000);
            return;
        }
        const match = data.metadata.tables.find(table => {
            const fullName = String(table.full_name || '').toLowerCase();
            const shortName = String(table.name || '').toLowerCase();
            return fullName === targetFullName
                || shortName === targetFullName
                || shortName === String(ds.asset || '').toLowerCase();
        });
        if (!match) {
            showNotification('Dataset not found in Data Assets', 'info', 3000);
            return;
        }
        const comment = String(match.comment || match.description || '').trim();
        if (!comment) {
            showNotification('No table description in Data Assets for this dataset', 'info', 3000);
            return;
        }
        onDatasetDescriptionChange(index, comment);
        const input = panelGetById(`datasetDescriptionInput-${index}`);
        if (input) input.value = comment;
        showNotification('Description loaded from Data Assets', 'success', 2500);
    } catch (err) {
        console.error('[Dataset] Error loading Data Assets description:', err);
        if (_datasetKey(sharedPanelDatasets[index]) === datasetKey) {
            showNotification('Failed to load Data Assets description', 'danger', 3000);
        }
    } finally {
        if (btn && _datasetKey(sharedPanelDatasets[index]) === datasetKey) {
            btn.disabled = false;
            btn.innerHTML = '<i class="bi bi-database-down"></i>';
        }
    }
}

/**
 * Remove a linked dataset by index
 */
function removeSharedEntityDataset(index) {
    sharedPanelDatasets.splice(index, 1);
    markPanelDirty();
    renderSharedEntityDataset(false);
}

// Selector state
let _datasetSelCatalog = '';
let _datasetSelSchema = '';
let _datasetAllAssets = [];
const _datasetColumnCache = new Map();

function _datasetKey(dataset) {
    if (!dataset) return '';
    return `${dataset.catalog || ''}.${dataset.schema || ''}.${dataset.asset || ''}`;
}

/**
 * Open the dataset selector modal (catalog -> schema -> table/view/metric view).
 */
async function openDatasetSelectorModal() {
    const modalId = 'datasetSelectorModal';
    const existing = document.getElementById(modalId);
    if (existing) existing.remove();

    _datasetSelCatalog = '';
    _datasetSelSchema = '';
    _datasetAllAssets = [];

    const modalHtml = `
        <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
            <div class="modal-dialog modal-lg modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title"><i class="bi bi-table me-2"></i>Select a Unity Catalog table, view, or metric view</h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <div class="row g-2 mb-3">
                            <div class="col-md-6">
                                <label class="form-label small fw-semibold">Catalog</label>
                                <select class="form-select form-select-sm" id="datasetCatalogSelect" onchange="_datasetOnCatalogChange()">
                                    <option value="">Loading...</option>
                                </select>
                            </div>
                            <div class="col-md-6">
                                <label class="form-label small fw-semibold">Schema</label>
                                <select class="form-select form-select-sm" id="datasetSchemaSelect" onchange="_datasetOnSchemaChange()" disabled>
                                    <option value="">Select a catalog first</option>
                                </select>
                            </div>
                        </div>
                        <input type="text" class="form-control form-control-sm mb-2" id="datasetAssetSearch" placeholder="Search tables, views, and metric views..." oninput="_filterDatasetAssets()" disabled>
                        <div id="datasetAssetList" class="list-group" style="max-height: 320px; overflow-y: auto;">
                            <div class="text-muted p-3 text-center">Select a catalog and schema to list assets</div>
                        </div>
                    </div>
                </div>
            </div>
        </div>
    `;

    document.body.insertAdjacentHTML('beforeend', modalHtml);
    const modal = new bootstrap.Modal(document.getElementById(modalId));
    modal.show();

    try {
        const resp = await fetch('/settings/catalogs', { credentials: 'same-origin' });
        const data = await resp.json();
        const sel = document.getElementById('datasetCatalogSelect');
        if (!sel) return;
        const catalogs = data.catalogs || [];
        sel.innerHTML = '<option value="">Select a catalog...</option>' +
            catalogs.map(c => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('');
    } catch (err) {
        console.error('[Dataset] Error loading catalogs:', err);
        const sel = document.getElementById('datasetCatalogSelect');
        if (sel) sel.innerHTML = '<option value="">Failed to load catalogs</option>';
    }
}

async function _datasetOnCatalogChange() {
    const catalog = document.getElementById('datasetCatalogSelect')?.value || '';
    _datasetSelCatalog = catalog;
    _datasetSelSchema = '';
    _datasetAllAssets = [];
    const searchInput = document.getElementById('datasetAssetSearch');
    if (searchInput) searchInput.disabled = true;
    const list = document.getElementById('datasetAssetList');
    if (list) list.innerHTML = '<div class="text-muted p-3 text-center">Select a schema to list assets</div>';
    if (catalog) {
        await _datasetLoadSchemas(catalog);
    } else {
        const schemaSel = document.getElementById('datasetSchemaSelect');
        if (schemaSel) {
            schemaSel.disabled = true;
            schemaSel.innerHTML = '<option value="">Select a catalog first</option>';
        }
    }
}

async function _datasetLoadSchemas(catalog, preSchema = '') {
    const schemaSel = document.getElementById('datasetSchemaSelect');
    if (!schemaSel) return;
    schemaSel.disabled = true;
    schemaSel.innerHTML = '<option value="">Loading...</option>';
    try {
        const resp = await fetch(`/settings/schemas/${encodeURIComponent(catalog)}`, { credentials: 'same-origin' });
        const data = await resp.json();
        const schemas = data.schemas || [];
        schemaSel.innerHTML = '<option value="">Select a schema...</option>' +
            schemas.map(s => `<option value="${escapeHtml(s)}"${s === preSchema ? ' selected' : ''}>${escapeHtml(s)}</option>`).join('');
        schemaSel.disabled = false;
        if (preSchema) {
            _datasetSelSchema = preSchema;
            await _datasetLoadAssets(catalog, preSchema);
        }
    } catch (err) {
        console.error('[Dataset] Error loading schemas:', err);
        schemaSel.innerHTML = '<option value="">Failed to load schemas</option>';
    }
}

async function _datasetOnSchemaChange() {
    const schema = document.getElementById('datasetSchemaSelect')?.value || '';
    _datasetSelSchema = schema;
    if (schema && _datasetSelCatalog) {
        await _datasetLoadAssets(_datasetSelCatalog, schema);
    } else {
        const list = document.getElementById('datasetAssetList');
        if (list) list.innerHTML = '<div class="text-muted p-3 text-center">Select a schema to list assets</div>';
    }
}

async function _datasetLoadAssets(catalog, schema) {
    const list = document.getElementById('datasetAssetList');
    if (list) list.innerHTML = '<div class="text-center py-3"><div class="spinner-border spinner-border-sm text-primary"></div> Loading assets...</div>';
    try {
        const resp = await fetch(`/settings/uc-assets?catalog=${encodeURIComponent(catalog)}&schema=${encodeURIComponent(schema)}`, { credentials: 'same-origin' });
        const data = await resp.json();
        _datasetAllAssets = (data.success && data.assets) ? data.assets : [];
        const searchInput = document.getElementById('datasetAssetSearch');
        if (searchInput) searchInput.disabled = _datasetAllAssets.length === 0;
        if (!_datasetAllAssets.length) {
            if (list) list.innerHTML = '<div class="text-muted p-3 text-center">No tables, views, or metric views found in this schema</div>';
            return;
        }
        _renderDatasetAssetList(_datasetAllAssets);
    } catch (err) {
        console.error('[Dataset] Error loading assets:', err);
        if (list) list.innerHTML = '<div class="text-danger p-2"><i class="bi bi-exclamation-triangle"></i> Failed to load assets</div>';
    }
}

function _renderDatasetAssetList(assets) {
    const list = document.getElementById('datasetAssetList');
    if (!list) return;
    const linked = new Set(sharedPanelDatasets.map(_datasetKey));
    list.innerHTML = assets.map(a => {
        const type = _datasetAssetType(a.table_type);
        const meta = _datasetTypeMeta(type);
        const already = linked.has(`${_datasetSelCatalog}.${_datasetSelSchema}.${a.name}`);
        const badge = `<span class="badge ${meta.badgeClass}">${meta.label}</span>`;
        const disabledAttr = already ? 'disabled' : '';
        const note = already ? '<small class="text-muted">Already linked</small>' : (
            a.comment ? `<small class="text-muted">${escapeHtml(String(a.comment).substring(0, 80))}</small>` : ''
        );
        return `
            <button type="button" class="list-group-item list-group-item-action d-flex align-items-center gap-2"
                    ${disabledAttr}
                    onclick='_datasetSelectAsset(${JSON.stringify(a).replace(/'/g, "&#39;")})'>
                <i class="bi ${meta.icon} text-primary"></i>
                <div class="flex-grow-1">
                    <div class="fw-semibold">${escapeHtml(a.name)} ${badge}</div>
                    ${note}
                </div>
                <i class="bi bi-chevron-right text-muted"></i>
            </button>
        `;
    }).join('');
}

function _filterDatasetAssets() {
    const q = (document.getElementById('datasetAssetSearch')?.value || '').toLowerCase();
    const filtered = _datasetAllAssets.filter(a =>
        (a.name || '').toLowerCase().includes(q) ||
        (a.comment || '').toLowerCase().includes(q)
    );
    _renderDatasetAssetList(filtered);
}

function _datasetSelectAsset(asset) {
    const fullName = asset.full_name || `${_datasetSelCatalog}.${_datasetSelSchema}.${asset.name}`;
    const key = `${_datasetSelCatalog}.${_datasetSelSchema}.${asset.name}`;
    if (sharedPanelDatasets.some(ds => _datasetKey(ds) === key)) {
        showNotification(`Dataset already linked: ${fullName}`, 'warning', 3000);
        return;
    }
    const defaultDescription = String(asset.comment || '').trim();
    sharedPanelDatasets.push({
        catalog: _datasetSelCatalog,
        schema: _datasetSelSchema,
        asset: asset.name,
        type: _datasetAssetType(asset.table_type),
        fullName,
        key_column: null,
        description: defaultDescription || null,
    });
    markPanelDirty();
    renderSharedEntityDataset(false);
    closeDatasetSelectorModal();
    showNotification(`Dataset linked: ${fullName}`, 'success', 3000);
}

function closeDatasetSelectorModal() {
    const modal = document.getElementById('datasetSelectorModal');
    if (modal) {
        const bsModal = bootstrap.Modal.getInstance(modal);
        if (bsModal) bsModal.hide();
        modal.addEventListener('hidden.bs.modal', () => modal.remove(), { once: true });
    }
    _datasetSelCatalog = '';
    _datasetSelSchema = '';
    _datasetAllAssets = [];
}

// =====================================================
// UNITY CATALOG FUNCTION PICKERS — shared cascade
// =====================================================
// Both the Actions picker and the Virtual Attributes picker walk the same
// catalog -> schema -> function cascade. Only the eligibility rules and what
// they do with the chosen function differ, so the three fetches live here.

/**
 * Fill a catalog <select> with the accessible Unity Catalog catalogs.
 */
async function _ucFillCatalogSelect(selectId) {
    try {
        const resp = await fetch('/settings/catalogs', { credentials: 'same-origin' });
        const data = await resp.json();
        const sel = document.getElementById(selectId);
        if (!sel) return;
        const catalogs = data.catalogs || [];
        sel.innerHTML = '<option value="">Select a catalog...</option>' +
            catalogs.map(c => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('');
    } catch (err) {
        console.error('[UCPicker] Error loading catalogs:', err);
        const sel = document.getElementById(selectId);
        if (sel) sel.innerHTML = '<option value="">Failed to load catalogs</option>';
    }
}

/**
 * Fill a schema <select> with the schemas of *catalog*.
 */
async function _ucFillSchemaSelect(catalog, selectId) {
    const schemaSel = document.getElementById(selectId);
    if (!schemaSel) return;
    schemaSel.disabled = true;
    schemaSel.innerHTML = '<option value="">Loading...</option>';
    try {
        const resp = await fetch(`/settings/schemas/${encodeURIComponent(catalog)}`, { credentials: 'same-origin' });
        const data = await resp.json();
        const schemas = data.schemas || [];
        schemaSel.innerHTML = '<option value="">Select a schema...</option>' +
            schemas.map(s => `<option value="${escapeHtml(s)}">${escapeHtml(s)}</option>`).join('');
        schemaSel.disabled = false;
    } catch (err) {
        console.error('[UCPicker] Error loading schemas:', err);
        schemaSel.innerHTML = '<option value="">Failed to load schemas</option>';
    }
}

/**
 * Return the user-defined functions of catalog.schema, or [] on failure.
 * Each entry carries param_count, returns_table, return_type and
 * return_columns.
 */
async function _ucFetchFunctions(catalog, schema) {
    const resp = await fetch(
        `/settings/uc-functions?catalog=${encodeURIComponent(catalog)}&schema=${encodeURIComponent(schema)}`,
        { credentials: 'same-origin' }
    );
    const data = await resp.json();
    return (data.success && data.functions) ? data.functions : [];
}

/**
 * Number of values a function returns: one RETURNS TABLE column each, or 1 for
 * a scalar. Null when the metastore did not report the columns of a table
 * function, which is not the same as returning nothing.
 *
 * @param {Object} fn Entry from /settings/uc-functions.
 * @returns {?number} Output count, or null when unknown.
 */
function _ucOutputCount(fn) {
    if (!fn.returns_table) return 1;
    const columns = fn.return_columns || [];
    return columns.length > 0 ? columns.length : null;
}

/**
 * Badge stating how many values a function returns, for the picker list.
 * Empty when the count is unknown rather than guessing at it.
 */
function _ucOutputBadge(fn) {
    const count = _ucOutputCount(fn);
    if (count === null) {
        return '<span class="badge bg-light text-muted border" ' +
            'title="Unity Catalog did not report this function\'s result columns">' +
            'outputs unknown</span>';
    }
    return `<span class="badge bg-light text-dark border" title="Returns ${count} value${count === 1 ? '' : 's'}">` +
        `${count} output${count === 1 ? '' : 's'}</span>`;
}

/**
 * Discard a dynamically inserted picker modal once Bootstrap has hidden it.
 */
function _ucClosePickerModal(modalId) {
    const modal = document.getElementById(modalId);
    if (!modal) return;
    const bsModal = bootstrap.Modal.getInstance(modal);
    if (bsModal) bsModal.hide();
    modal.addEventListener('hidden.bs.modal', () => modal.remove(), { once: true });
}

function _isJobAction(action) {
    return !!(action && (action.kind === 'job' || (action.job_id != null && action.kind !== 'uc_function')));
}

function _splitClassActions(raw) {
    const all = raw ? JSON.parse(JSON.stringify(raw)) : [];
    return {
        uc: all.filter(a => !_isJobAction(a)),
        jobs: all.filter(a => _isJobAction(a)),
    };
}

// =====================================================
// UNITY CATALOG FUNCTION ACTIONS
// =====================================================

/**
 * Render the linked Unity Catalog function actions in the entity form
 */
function renderSharedEntityActions(viewOnly = false) {
    const container = panelGetById('sharedEntityActionsContent');
    if (!container) return;

    _updatePanelSection('sharedEntityActions', { count: sharedPanelActions.length });
    if (!sharedPanelActions.length) {
        container.innerHTML = panelEmptyState('No functions yet.', 'Add a function', 'openActionSelectorModal()', viewOnly);
        return;
    }

    container.innerHTML = sharedPanelActions.map((action, idx) => {
        const fullName = action.fullName
            || `${action.catalog || ''}.${action.schema || ''}.${action.function || ''}`;
        return panelItemRow({
            icon: 'bi-lightning-charge', title: action.function || '',
            badge: `<span class="panel-kind-badge">${action.returns_table ? 'Table' : 'Scalar'}</span>`,
            meta: fullName,
            removeOnclick: `removeSharedEntityAction(${idx})`, removeTitle: 'Remove function', viewOnly,
            body: panelInlineField({
                value: action.description || '', placeholder: 'What does this function do?', viewOnly,
                oninput: `onActionDescriptionChange(${idx}, this.value)`, id: `actionDescriptionInput-${idx}`,
            }),
        });
    }).join('');
}

function onActionDescriptionChange(index, value) {
    const action = sharedPanelActions[index];
    if (!action) return;
    action.description = value.trim() || null;
    markPanelDirty();
}

/**
 * Remove an action by index
 */
function removeSharedEntityAction(index) {
    sharedPanelActions.splice(index, 1);
    markPanelDirty();
    renderSharedEntityActions(false);
}

function renderSharedEntityJobs(viewOnly = false) {
    const container = panelGetById('sharedEntityJobsContent');
    if (!container) return;
    _updatePanelSection('sharedEntityJobs', { count: sharedPanelJobs.length });
    if (!sharedPanelJobs.length) {
        container.innerHTML = panelEmptyState('No jobs yet.', 'Add a job', 'openJobSelectorModal()', viewOnly);
        return;
    }
    container.innerHTML = sharedPanelJobs.map((job, idx) => panelItemRow({
        icon: 'bi-play-circle', title: String(job.job_name || job.function || job.job_id),
        meta: `job:${job.job_id}`,
        removeOnclick: `removeSharedEntityJob(${idx})`, removeTitle: 'Remove job', viewOnly,
        body: panelInlineField({
            value: job.description || '', placeholder: 'What does this job do?', viewOnly,
            oninput: `onJobDescriptionChange(${idx}, this.value)`,
        }),
    })).join('');
}

function onJobDescriptionChange(index, value) {
    const job = sharedPanelJobs[index];
    if (!job) return;
    job.description = value.trim() || null;
    markPanelDirty();
}

function removeSharedEntityJob(index) {
    sharedPanelJobs.splice(index, 1);
    markPanelDirty();
    renderSharedEntityJobs(false);
}

async function openJobSelectorModal() {
    const modalId = 'jobSelectorModal';
    const existing = document.getElementById(modalId);
    if (existing) existing.remove();
    const modalHtml = `
        <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
            <div class="modal-dialog modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header py-2">
                        <h6 class="modal-title"><i class="bi bi-play-circle me-2"></i>Add Databricks Job</h6>
                        <button type="button" class="btn-close" data-bs-dismiss="modal" aria-label="Close"></button>
                    </div>
                    <div class="modal-body">
                        <input type="search" class="form-control form-control-sm mb-2" id="jobSelectorQuery"
                               placeholder="Filter by name…" oninput="_jobSelectorReload()">
                        <div id="jobSelectorList" class="border rounded p-2" style="max-height: 240px; overflow-y: auto;">
                            <small class="text-muted">Loading…</small>
                        </div>
                        <div class="form-text small">Only jobs that declare an <code>entity_id</code> parameter are listed. OntoBricks starts the job; Spark still uses the job run-as identity.</div>
                    </div>
                </div>
            </div>
        </div>`;
    document.body.insertAdjacentHTML('beforeend', modalHtml);
    const modal = new bootstrap.Modal(document.getElementById(modalId));
    document.getElementById(modalId).addEventListener('hidden.bs.modal', () => {
        document.getElementById(modalId)?.remove();
    }, { once: true });
    modal.show();
    await _jobSelectorReload();
}

async function _jobSelectorReload() {
    const list = document.getElementById('jobSelectorList');
    if (!list) return;
    const q = (document.getElementById('jobSelectorQuery')?.value || '').trim();
    list.innerHTML = '<small class="text-muted">Loading…</small>';
    try {
        const resp = await fetch('/settings/jobs?q=' + encodeURIComponent(q), { credentials: 'same-origin' });
        const data = await resp.json();
        const jobs = (data.success && data.jobs) ? data.jobs : [];
        if (!jobs.length) {
            list.innerHTML = '<small class="text-muted">No jobs with an entity_id parameter</small>';
            return;
        }
        list.innerHTML = jobs.map(job => {
            const id = Number(job.job_id);
            const name = job.name || ('job-' + id);
            return `<button type="button" class="btn btn-sm btn-outline-secondary w-100 text-start mb-1" onclick="_jobSelectJob(${id}, this.dataset.name)" data-name="${escapeHtml(name)}">
                <span class="fw-semibold">${escapeHtml(name)}</span>
                <small class="text-muted d-block">job:${id}</small>
            </button>`;
        }).join('');
    } catch (err) {
        console.error('[SharedPanel] Failed to list jobs', err);
        list.innerHTML = '<small class="text-danger">Failed to list jobs</small>';
    }
}

function _jobSelectJob(jobId, name) {
    if (sharedPanelJobs.some(j => Number(j.job_id) === Number(jobId))) {
        showNotification('Job already assigned: ' + name, 'warning', 3000);
        return;
    }
    sharedPanelJobs.push({
        kind: 'job',
        job_id: Number(jobId),
        job_name: name,
        function: name,
        fullName: 'job:' + jobId,
        description: null,
    });
    markPanelDirty();
    renderSharedEntityJobs(false);
    _ucClosePickerModal('jobSelectorModal');
    showNotification('Job added: ' + name, 'success', 3000);
}

// Action selector state
let _actionSelCatalog = '';
let _actionSelSchema = '';
let _actionAllFunctions = [];

/**
 * Open the action selector modal (catalog -> schema -> function).
 */
async function openActionSelectorModal() {
    const modalId = 'actionSelectorModal';
    const existing = document.getElementById(modalId);
    if (existing) existing.remove();

    _actionSelCatalog = '';
    _actionSelSchema = '';
    _actionAllFunctions = [];

    const modalHtml = `
        <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
            <div class="modal-dialog modal-lg modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title"><i class="bi bi-lightning-charge me-2"></i>Select a Unity Catalog Function</h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <div class="alert alert-info py-2 px-3 small">
                            <i class="bi bi-info-circle me-1"></i>
                            The function must accept <strong>exactly one parameter</strong>: the ID of the
                            entity to act on. Functions with a different signature cannot be selected.
                        </div>
                        <div class="row g-2 mb-3">
                            <div class="col-md-6">
                                <label class="form-label small fw-semibold">Catalog</label>
                                <select class="form-select form-select-sm" id="actionCatalogSelect" onchange="_actionOnCatalogChange()">
                                    <option value="">Loading...</option>
                                </select>
                            </div>
                            <div class="col-md-6">
                                <label class="form-label small fw-semibold">Schema</label>
                                <select class="form-select form-select-sm" id="actionSchemaSelect" onchange="_actionOnSchemaChange()" disabled>
                                    <option value="">Select a catalog first</option>
                                </select>
                            </div>
                        </div>
                        <input type="text" class="form-control form-control-sm mb-2" id="actionFunctionSearch" placeholder="Search functions..." oninput="_filterActionFunctions()" disabled>
                        <div id="actionFunctionList" class="list-group" style="max-height: 320px; overflow-y: auto;">
                            <div class="text-muted p-3 text-center">Select a catalog and schema to list functions</div>
                        </div>
                    </div>
                </div>
            </div>
        </div>
    `;

    document.body.insertAdjacentHTML('beforeend', modalHtml);
    const modal = new bootstrap.Modal(document.getElementById(modalId));
    modal.show();

    await _ucFillCatalogSelect('actionCatalogSelect');
}

async function _actionOnCatalogChange() {
    const catalog = document.getElementById('actionCatalogSelect')?.value || '';
    _actionSelCatalog = catalog;
    _actionSelSchema = '';
    _actionAllFunctions = [];
    const searchInput = document.getElementById('actionFunctionSearch');
    if (searchInput) searchInput.disabled = true;
    const list = document.getElementById('actionFunctionList');
    if (list) list.innerHTML = '<div class="text-muted p-3 text-center">Select a schema to list functions</div>';
    if (catalog) {
        await _ucFillSchemaSelect(catalog, 'actionSchemaSelect');
    } else {
        const schemaSel = document.getElementById('actionSchemaSelect');
        if (schemaSel) {
            schemaSel.disabled = true;
            schemaSel.innerHTML = '<option value="">Select a catalog first</option>';
        }
    }
}

async function _actionOnSchemaChange() {
    const schema = document.getElementById('actionSchemaSelect')?.value || '';
    _actionSelSchema = schema;
    if (schema && _actionSelCatalog) {
        await _actionLoadFunctions(_actionSelCatalog, schema);
    } else {
        const list = document.getElementById('actionFunctionList');
        if (list) list.innerHTML = '<div class="text-muted p-3 text-center">Select a schema to list functions</div>';
    }
}

async function _actionLoadFunctions(catalog, schema) {
    const list = document.getElementById('actionFunctionList');
    if (list) list.innerHTML = '<div class="text-center py-3"><div class="spinner-border spinner-border-sm text-primary"></div> Loading functions...</div>';
    try {
        _actionAllFunctions = await _ucFetchFunctions(catalog, schema);
        const searchInput = document.getElementById('actionFunctionSearch');
        if (searchInput) searchInput.disabled = _actionAllFunctions.length === 0;
        if (!_actionAllFunctions.length) {
            if (list) list.innerHTML = '<div class="text-muted p-3 text-center">No functions found in this schema</div>';
            return;
        }
        _renderActionFunctionList(_actionAllFunctions);
    } catch (err) {
        console.error('[Action] Error loading functions:', err);
        if (list) list.innerHTML = '<div class="text-danger p-2"><i class="bi bi-exclamation-triangle"></i> Failed to load functions</div>';
    }
}

function _renderActionFunctionList(functions) {
    const list = document.getElementById('actionFunctionList');
    if (!list) return;
    list.innerHTML = functions.map(fn => {
        // Only single-parameter functions are eligible: the one argument is the entity ID.
        const eligible = Number(fn.param_count) === 1;
        const badge = fn.returns_table
            ? '<span class="badge bg-info text-dark">Table</span>'
            : '<span class="badge bg-secondary">Scalar</span>';
        const params = (fn.input_params || []).join(', ');
        const hint = eligible
            ? `<small class="text-muted">${escapeHtml(fn.comment ? String(fn.comment).substring(0, 80) : `(${params})`)}</small>`
            : `<small class="text-warning"><i class="bi bi-exclamation-triangle me-1"></i>Needs exactly 1 parameter (has ${Number(fn.param_count) || 0})</small>`;
        return `
            <button type="button" class="list-group-item list-group-item-action d-flex align-items-center gap-2"
                    ${eligible ? `onclick='_actionSelectFunction(${JSON.stringify(fn).replace(/'/g, "&#39;")})'` : 'disabled'}>
                <i class="bi bi-lightning-charge text-warning"></i>
                <div class="flex-grow-1">
                    <div class="fw-semibold">${escapeHtml(fn.name)} ${badge} ${_ucOutputBadge(fn)}</div>
                    ${hint}
                </div>
                ${eligible ? '<i class="bi bi-chevron-right text-muted"></i>' : ''}
            </button>
        `;
    }).join('');
}

function _filterActionFunctions() {
    const q = (document.getElementById('actionFunctionSearch')?.value || '').toLowerCase();
    const filtered = _actionAllFunctions.filter(fn =>
        (fn.name || '').toLowerCase().includes(q) ||
        (fn.comment || '').toLowerCase().includes(q)
    );
    _renderActionFunctionList(filtered);
}

function _actionSelectFunction(fn) {
    const fullName = fn.full_name || `${_actionSelCatalog}.${_actionSelSchema}.${fn.name}`;
    if (sharedPanelActions.some(a => a.fullName === fullName)) {
        showNotification(`Function already assigned: ${fullName}`, 'warning', 3000);
        return;
    }
    sharedPanelActions.push({
        catalog: _actionSelCatalog,
        schema: _actionSelSchema,
        function: fn.name,
        fullName,
        description: String(fn.comment || '').trim() || null,
        returns_table: Boolean(fn.returns_table),
    });
    markPanelDirty();
    renderSharedEntityActions(false);
    closeActionSelectorModal();
    showNotification(`Function added: ${fullName} — add a description`, 'success', 3000);
}

function closeActionSelectorModal() {
    _ucClosePickerModal('actionSelectorModal');
}

// =====================================================
// BUSINESS RULES (IF-THEN rules referenced by the entity)
// =====================================================
// Mirrors OntologyRules.if_then_rule_classes / rules_for_class on the backend.

const _IF_THEN_CLASS_ATOM_RE = /(?:(\w+):)?([A-Za-z_]\w*)\s*\(([^)]*)\)/g;
let _businessRuleCandidates = [];

function ifThenRuleClassNames(rule) {
    const names = new Set();
    ['antecedent', 'consequent'].forEach(part => {
        for (const m of String((rule && rule[part]) || '').matchAll(_IF_THEN_CLASS_ATOM_RE)) {
            if (m[1]) continue;
            const args = m[3].split(',').map(a => a.trim()).filter(Boolean);
            if (args.length === 1) names.add(m[2].toLowerCase());
        }
    });
    return names;
}

function rulesUsingClass(rules, classes, className, parentName) {
    const lineage = [className];
    if (parentName) lineage.push(parentName, ...ancestorClassNames(classes, parentName));
    else lineage.push(...ancestorClassNames(classes, className));
    const wanted = new Set(lineage.filter(Boolean).map(n => n.toLowerCase()));
    return (rules || []).filter(r => {
        if (!r || !r.name) return false;
        for (const n of ifThenRuleClassNames(r)) if (wanted.has(n)) return true;
        return false;
    });
}

function renderSharedEntityBusinessRules(viewOnly = false) {
    const container = panelGetById('sharedEntityBusinessRulesContent');
    if (!container) return;
    _updatePanelSection('sharedEntityBusinessRules', { count: sharedPanelBusinessRules.length });
    if (!sharedPanelBusinessRules.length) {
        container.innerHTML = panelEmptyState('No inference rules yet.', 'Add an inference rule', 'openBusinessRuleSelectorModal()', viewOnly);
        return;
    }
    container.innerHTML = sharedPanelBusinessRules.map((ref, idx) => panelItemRow({
        icon: 'bi-diagram-3', title: ref.name || '',
        removeOnclick: `removeSharedEntityBusinessRule(${idx})`, removeTitle: 'Remove inference rule', viewOnly,
    })).join('');
}

function removeSharedEntityBusinessRule(index) {
    sharedPanelBusinessRules.splice(index, 1);
    markPanelDirty();
    renderSharedEntityBusinessRules(false);
}

async function openBusinessRuleSelectorModal() {
    const modalId = 'businessRuleSelectorModal';
    document.getElementById(modalId)?.remove();

    const className = panelGetById('sharedEntityName')?.value.trim() || sharedPanelOriginalName || '';
    const parentName = panelGetById('sharedEntityParent')?.value || '';
    if (!className) {
        showNotification('Enter the entity name first', 'warning');
        return;
    }

    const modalHtml = `
        <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
            <div class="modal-dialog modal-lg modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title"><i class="bi bi-diagram-3 me-2"></i>Select inference rules (IF-THEN)</h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <div class="alert alert-info py-2 px-3 small">
                            <i class="bi bi-info-circle me-1"></i>
                            Only IF-THEN rules that reference <strong>${escapeHtml(className)}</strong> or one of its parents are listed.
                        </div>
                        <div class="d-flex gap-2 mb-2">
                            <input type="text" class="form-control form-control-sm" id="businessRuleSearch" placeholder="Search rules..." oninput="_renderBusinessRuleCandidates()">
                            <button type="button" class="btn btn-sm btn-outline-secondary text-nowrap" onclick="_toggleAllBusinessRules()">Select all</button>
                        </div>
                        <div id="businessRuleList" class="list-group" style="max-height: 340px; overflow-y: auto;">
                            <div class="text-muted p-3 text-center">Loading rules...</div>
                        </div>
                    </div>
                    <div class="modal-footer">
                        <button type="button" class="btn btn-sm btn-outline-secondary" data-bs-dismiss="modal">Cancel</button>
                        <button type="button" class="btn btn-sm btn-primary" onclick="_addSelectedBusinessRules()"><i class="bi bi-plus me-1"></i>Add selected</button>
                    </div>
                </div>
            </div>
        </div>
    `;
    document.body.insertAdjacentHTML('beforeend', modalHtml);
    new bootstrap.Modal(document.getElementById(modalId)).show();

    let rules = [];
    try {
        const r = await fetch('/ontology/if-then/list', { credentials: 'same-origin' });
        const d = await r.json();
        rules = d.rules || [];
    } catch (e) {
        console.error('[SharedPanel] Could not load IF-THEN rules:', e);
    }
    const attached = new Set(sharedPanelBusinessRules.map(b => b.name));
    _businessRuleCandidates = rulesUsingClass(rules, OntologyState.config.classes || [], className, parentName)
        .filter(r => !attached.has(r.name));
    _renderBusinessRuleCandidates();
}

function _renderBusinessRuleCandidates() {
    const list = document.getElementById('businessRuleList');
    if (!list) return;
    if (!_businessRuleCandidates.length) {
        list.innerHTML = '<div class="text-muted p-3 text-center">No IF-THEN rule references this entity or its parents.</div>';
        return;
    }
    const q = (document.getElementById('businessRuleSearch')?.value || '').toLowerCase();
    const checked = new Set(Array.from(list.querySelectorAll('input[type=checkbox]:checked')).map(i => i.value));
    list.innerHTML = _businessRuleCandidates
        .filter(r => !q || `${r.name} ${r.description || ''}`.toLowerCase().includes(q))
        .map(r => {
            const disabled = r.enabled === false;
            return `
                <label class="list-group-item d-flex gap-2 align-items-start ${disabled ? 'text-muted' : ''}">
                    <input class="form-check-input mt-1" type="checkbox" value="${escapeHtml(r.name)}" ${disabled ? 'disabled' : ''} ${checked.has(r.name) ? 'checked' : ''}>
                    <span class="flex-grow-1">
                        <span class="fw-semibold">${escapeHtml(r.name)}</span>
                        ${disabled ? '<span class="badge bg-secondary ms-1">Disabled</span>' : ''}
                        ${r.description ? `<small class="d-block">${escapeHtml(r.description)}</small>` : ''}
                        <code class="small d-block text-break">${escapeHtml(r.antecedent || '')} &rarr; ${escapeHtml(r.consequent || '')}</code>
                    </span>
                </label>`;
        }).join('');
}

function _toggleAllBusinessRules() {
    const boxes = Array.from(document.querySelectorAll('#businessRuleList input[type=checkbox]:not(:disabled)'));
    const allChecked = boxes.length > 0 && boxes.every(b => b.checked);
    boxes.forEach(b => { b.checked = !allChecked; });
}

function _addSelectedBusinessRules() {
    const names = Array.from(document.querySelectorAll('#businessRuleList input[type=checkbox]:checked')).map(i => i.value);
    if (!names.length) {
        showNotification('Select at least one rule', 'warning');
        return;
    }
    names.forEach(name => {
        if (!sharedPanelBusinessRules.some(b => b.name === name)) sharedPanelBusinessRules.push({ name });
    });
    markPanelDirty();
    renderSharedEntityBusinessRules(false);
    _ucClosePickerModal('businessRuleSelectorModal');
    showNotification(`${names.length} inference rule(s) added`, 'success', 2000);
}

// =====================================================
// VIRTUAL ATTRIBUTES
// =====================================================
// A virtual attribute is not mapped and not stored in the graph: a Unity
// Catalog function computes it on demand. One function yields one attribute
// per RETURNS TABLE column, or a single one when it is scalar. Nothing is
// computed here — at design time there is no entity instance to bind the ID to.

/**
 * Alias used for the single value of a scalar function, which has no result
 * column name of its own. Must match SCALAR_RESULT_COLUMN server-side.
 */
const VA_SCALAR_COLUMN = 'result';

/**
 * Render the declared virtual attribute groups in the entity form.
 */
function renderSharedEntityVirtualAttributes(viewOnly = false) {
    const container = panelGetById('sharedEntityVirtualAttributesContent');
    if (!container) return;

    const attrCount = sharedPanelVirtualAttributes.reduce((n, g) => n + (g.attributes || []).length, 0);
    _updatePanelSection('sharedEntityVirtualAttributes', { count: attrCount });
    if (!sharedPanelVirtualAttributes.length) {
        container.innerHTML = panelEmptyState('No virtual attributes yet.', 'Add a virtual attribute', 'openVirtualAttributeSelectorModal()', viewOnly);
        return;
    }

    container.innerHTML = sharedPanelVirtualAttributes.map((group, idx) => {
        const fullName = group.fullName
            || `${group.catalog || ''}.${group.schema || ''}.${group.function || ''}`;
        const attrsHtml = (group.attributes || []).map((attr, aIdx) => {
            const type = attr.dataType ? `<span class="panel-kind-badge">${escapeHtml(attr.dataType)}</span>` : '';
            const label = viewOnly
                ? `<span>${escapeHtml(attr.label || attr.name || '')}</span>`
                : `<input type="text" class="form-control form-control-sm panel-inline-field"
                          value="${escapeHtml(attr.label || attr.name || '')}"
                          placeholder="Display label" aria-label="Display label for ${escapeHtml(attr.name || '')}"
                          oninput="onVirtualAttributeLabelChange(${idx}, ${aIdx}, this.value)">`;
            return `
                <div class="panel-attr-row">
                    <code class="panel-attr-name">${escapeHtml(attr.name || '')}</code>${type}
                    ${label}
                </div>`;
        }).join('');
        return panelItemRow({
            icon: 'bi-magic', title: group.function || '',
            badge: `<span class="panel-kind-badge">${group.returns_table ? 'Table' : 'Scalar'}</span>`,
            meta: fullName,
            removeOnclick: `removeSharedEntityVirtualAttribute(${idx})`, removeTitle: 'Remove this function and its attributes', viewOnly,
            body: panelInlineField({
                value: group.description || '', placeholder: 'What does this function compute?', viewOnly,
                oninput: `onVirtualAttributeDescriptionChange(${idx}, this.value)`, id: `vaDescriptionInput-${idx}`,
            }) + `<div class="va-group-attrs">${attrsHtml}</div>`,
        });
    }).join('');
}

function onVirtualAttributeDescriptionChange(index, value) {
    const group = sharedPanelVirtualAttributes[index];
    if (!group) return;
    group.description = value.trim() || null;
    markPanelDirty();
}

function onVirtualAttributeLabelChange(index, attrIndex, value) {
    const attr = sharedPanelVirtualAttributes[index]?.attributes?.[attrIndex];
    if (!attr) return;
    attr.label = value.trim() || attr.name;
    markPanelDirty();
}

/**
 * Remove a whole group. A single attribute cannot be removed on its own: it is
 * part of the function's signature, so dropping one would make the mapping
 * from result column to attribute ambiguous.
 */
async function removeSharedEntityVirtualAttribute(index) {
    const group = sharedPanelVirtualAttributes[index];
    if (!group) return;
    const count = (group.attributes || []).length;
    const confirmed = await showConfirmDialog({
        title: 'Remove virtual attributes',
        messageHtml: `Remove <strong>${escapeHtml(group.function || group.fullName)}</strong> and its ${count} virtual attribute${count === 1 ? '' : 's'}?`,
        confirmText: 'Remove',
        confirmClass: 'btn-danger',
        icon: 'trash'
    });
    if (!confirmed) return;
    sharedPanelVirtualAttributes.splice(index, 1);
    markPanelDirty();
    renderSharedEntityVirtualAttributes(false);
}

/**
 * Names already taken on this class: mapped attributes (own + inherited) and
 * the other virtual attributes. The Graph Explorer and the MCP render both
 * families in one namespace, so a collision has to be resolved at declaration
 * time rather than surfacing as two rows with the same name.
 */
function _vaTakenNames(exceptGroupIndex = -1) {
    const taken = new Set();
    sharedPanelOwnAttributes.forEach(a => a.name && taken.add(a.name));
    sharedPanelInheritedAttributes.forEach(a => a.name && taken.add(a.name));
    sharedPanelVirtualAttributes.forEach((group, idx) => {
        if (idx === exceptGroupIndex) return;
        (group.attributes || []).forEach(a => a.name && taken.add(a.name));
    });
    return taken;
}

/**
 * Derive the virtual attributes of *fn*, suffixing any colliding name.
 * Returns { attributes, renamed } where renamed lists "old -> new" pairs.
 */
function _vaDeriveAttributes(fn) {
    const taken = _vaTakenNames();
    const columns = fn.returns_table
        ? (fn.return_columns || [])
        : [{ name: fn.name, data_type: fn.return_type || '' }];
    const attributes = [];
    const renamed = [];
    columns.forEach(col => {
        const rawName = String(col.name || '').trim();
        if (!rawName) return;
        let name = rawName;
        let suffix = 2;
        while (taken.has(name)) {
            name = `${rawName}_${suffix}`;
            suffix += 1;
        }
        if (name !== rawName) renamed.push(`${rawName} → ${name}`);
        taken.add(name);
        attributes.push({
            name,
            column: fn.returns_table ? rawName : VA_SCALAR_COLUMN,
            label: name,
            dataType: String(col.data_type || '').trim() || null,
        });
    });
    return { attributes, renamed };
}

// Virtual attribute selector state
let _vaSelCatalog = '';
let _vaSelSchema = '';
let _vaAllFunctions = [];

/**
 * Open the virtual attribute selector modal (catalog -> schema -> function).
 */
async function openVirtualAttributeSelectorModal() {
    const modalId = 'virtualAttributeSelectorModal';
    const existing = document.getElementById(modalId);
    if (existing) existing.remove();

    _vaSelCatalog = '';
    _vaSelSchema = '';
    _vaAllFunctions = [];

    const modalHtml = `
        <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
            <div class="modal-dialog modal-lg modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title"><i class="bi bi-magic me-2"></i>Select a Unity Catalog Function</h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <div class="alert alert-info py-2 px-3 small">
                            <i class="bi bi-info-circle me-1"></i>
                            The function must accept <strong>exactly one parameter</strong>: the ID of the
                            entity. One virtual attribute is created per returned column.
                        </div>
                        <div class="row g-2 mb-3">
                            <div class="col-md-6">
                                <label class="form-label small fw-semibold">Catalog</label>
                                <select class="form-select form-select-sm" id="vaCatalogSelect" onchange="_vaOnCatalogChange()">
                                    <option value="">Loading...</option>
                                </select>
                            </div>
                            <div class="col-md-6">
                                <label class="form-label small fw-semibold">Schema</label>
                                <select class="form-select form-select-sm" id="vaSchemaSelect" onchange="_vaOnSchemaChange()" disabled>
                                    <option value="">Select a catalog first</option>
                                </select>
                            </div>
                        </div>
                        <input type="text" class="form-control form-control-sm mb-2" id="vaFunctionSearch" placeholder="Search functions..." oninput="_filterVaFunctions()" disabled>
                        <div id="vaFunctionList" class="list-group va-function-list">
                            <div class="text-muted p-3 text-center">Select a catalog and schema to list functions</div>
                        </div>
                    </div>
                </div>
            </div>
        </div>
    `;

    document.body.insertAdjacentHTML('beforeend', modalHtml);
    const modal = new bootstrap.Modal(document.getElementById(modalId));
    modal.show();

    await _ucFillCatalogSelect('vaCatalogSelect');
}

async function _vaOnCatalogChange() {
    const catalog = document.getElementById('vaCatalogSelect')?.value || '';
    _vaSelCatalog = catalog;
    _vaSelSchema = '';
    _vaAllFunctions = [];
    const searchInput = document.getElementById('vaFunctionSearch');
    if (searchInput) searchInput.disabled = true;
    const list = document.getElementById('vaFunctionList');
    if (list) list.innerHTML = '<div class="text-muted p-3 text-center">Select a schema to list functions</div>';
    if (catalog) {
        await _ucFillSchemaSelect(catalog, 'vaSchemaSelect');
    } else {
        const schemaSel = document.getElementById('vaSchemaSelect');
        if (schemaSel) {
            schemaSel.disabled = true;
            schemaSel.innerHTML = '<option value="">Select a catalog first</option>';
        }
    }
}

async function _vaOnSchemaChange() {
    const schema = document.getElementById('vaSchemaSelect')?.value || '';
    _vaSelSchema = schema;
    if (schema && _vaSelCatalog) {
        await _vaLoadFunctions(_vaSelCatalog, schema);
    } else {
        const list = document.getElementById('vaFunctionList');
        if (list) list.innerHTML = '<div class="text-muted p-3 text-center">Select a schema to list functions</div>';
    }
}

async function _vaLoadFunctions(catalog, schema) {
    const list = document.getElementById('vaFunctionList');
    if (list) list.innerHTML = '<div class="text-center py-3"><div class="spinner-border spinner-border-sm text-primary"></div> Loading functions...</div>';
    try {
        _vaAllFunctions = await _ucFetchFunctions(catalog, schema);
        const searchInput = document.getElementById('vaFunctionSearch');
        if (searchInput) searchInput.disabled = _vaAllFunctions.length === 0;
        if (!_vaAllFunctions.length) {
            if (list) list.innerHTML = '<div class="text-muted p-3 text-center">No functions found in this schema</div>';
            return;
        }
        _renderVaFunctionList(_vaAllFunctions);
    } catch (err) {
        console.error('[VirtualAttribute] Error loading functions:', err);
        if (list) list.innerHTML = '<div class="text-danger p-2"><i class="bi bi-exclamation-triangle"></i> Failed to load functions</div>';
    }
}

function _renderVaFunctionList(functions) {
    const list = document.getElementById('vaFunctionList');
    if (!list) return;
    const assigned = new Set(sharedPanelVirtualAttributes.map(g => g.fullName));
    list.innerHTML = functions.map(fn => {
        const fullName = fn.full_name || `${_vaSelCatalog}.${_vaSelSchema}.${fn.name}`;
        // Same single-parameter rule as actions: the one argument is the entity ID.
        const singleParam = Number(fn.param_count) === 1;
        const alreadyAssigned = assigned.has(fullName);
        const eligible = singleParam && !alreadyAssigned;
        const badge = fn.returns_table
            ? '<span class="badge bg-info text-dark">Table</span>'
            : '<span class="badge bg-secondary">Scalar</span>';
        const returns = fn.returns_table
            ? (fn.return_columns || []).map(c => `${c.name}${c.data_type ? ` ${c.data_type}` : ''}`).join(', ')
            : (fn.return_type || '');
        let hint;
        if (!singleParam) {
            hint = `<small class="text-warning"><i class="bi bi-exclamation-triangle me-1"></i>Needs exactly 1 parameter (has ${Number(fn.param_count) || 0})</small>`;
        } else if (alreadyAssigned) {
            hint = '<small class="text-warning"><i class="bi bi-check2-circle me-1"></i>Already assigned to this entity</small>';
        } else {
            // The output count is what the user is really choosing here: it is
            // the number of virtual attributes the function will create.
            const count = _ucOutputCount(fn);
            const creates = count === null
                ? ''
                : ` — creates ${count} attribute${count === 1 ? '' : 's'}`;
            hint = `<small class="text-muted">returns: ${escapeHtml(returns || 'unknown')}${creates}</small>`;
        }
        return `
            <button type="button" class="list-group-item list-group-item-action d-flex align-items-center gap-2"
                    ${eligible ? `onclick='_vaSelectFunction(${JSON.stringify(fn).replace(/'/g, "&#39;")})'` : 'disabled'}>
                <i class="bi bi-magic text-primary"></i>
                <div class="flex-grow-1">
                    <div class="fw-semibold">${escapeHtml(fn.name)} ${badge} ${_ucOutputBadge(fn)}</div>
                    ${hint}
                </div>
                ${eligible ? '<i class="bi bi-chevron-right text-muted"></i>' : ''}
            </button>
        `;
    }).join('');
}

function _filterVaFunctions() {
    const q = (document.getElementById('vaFunctionSearch')?.value || '').toLowerCase();
    const filtered = _vaAllFunctions.filter(fn =>
        (fn.name || '').toLowerCase().includes(q) ||
        (fn.comment || '').toLowerCase().includes(q)
    );
    _renderVaFunctionList(filtered);
}

function _vaSelectFunction(fn) {
    const fullName = fn.full_name || `${_vaSelCatalog}.${_vaSelSchema}.${fn.name}`;
    if (sharedPanelVirtualAttributes.some(g => g.fullName === fullName)) {
        showNotification(`Function already assigned: ${fullName}`, 'warning', 3000);
        return;
    }
    const { attributes, renamed } = _vaDeriveAttributes(fn);
    if (!attributes.length) {
        showNotification(
            `${fn.name} exposes no usable return column — cannot create virtual attributes`,
            'warning', 4000
        );
        return;
    }
    sharedPanelVirtualAttributes.push({
        catalog: _vaSelCatalog,
        schema: _vaSelSchema,
        function: fn.name,
        fullName,
        description: String(fn.comment || '').trim() || null,
        returns_table: Boolean(fn.returns_table),
        attributes,
    });
    markPanelDirty();
    renderSharedEntityVirtualAttributes(false);
    closeVirtualAttributeSelectorModal();
    if (renamed.length) {
        showNotification(
            `Name already used on this entity, renamed: ${renamed.join(', ')}`,
            'warning', 5000
        );
    } else {
        showNotification(
            `${attributes.length} virtual attribute${attributes.length === 1 ? '' : 's'} added from ${fn.name}`,
            'success', 3000
        );
    }
}

function closeVirtualAttributeSelectorModal() {
    _ucClosePickerModal('virtualAttributeSelectorModal');
}

// =====================================================
// CROSS-PROJECT BRIDGES
// =====================================================

/**
 * Render the bridges section in the entity form
 */
function renderSharedEntityBridges(viewOnly = false) {
    const container = panelGetById('sharedEntityBridgesContent');
    if (!container) return;

    const derivedShown = !!sharedPanelReference && !_manualBridgeCoversReference(sharedPanelReference);
    const derived = derivedShown ? _referenceBridgeRow(sharedPanelReference) : '';
    const total = sharedPanelBridges.length + (derivedShown ? 1 : 0);
    _updatePanelSection('sharedEntityBridges', { count: total });
    if (total > 0) {
        container.innerHTML = derived + sharedPanelBridges.map((bridge, idx) => {
            const domain = bridge.target_domain || bridge.target_project || '';
            return panelItemRow({
                icon: 'bi-signpost-2', title: bridge.target_class_name || '',
                meta: bridge.label ? `${domain} — ${bridge.label}` : domain,
                removeOnclick: `removeSharedEntityBridge(${idx})`, removeTitle: 'Remove bridge', viewOnly,
            });
        }).join('');
    } else {
        container.innerHTML = panelEmptyState('No bridges to other contexts yet.', 'Add a bridge', 'openBridgeSelectorModal()', viewOnly);
    }
}

/**
 * True when a manual bridge already targets the reference's (context, class).
 * Mirrors NodeContextService.reference_bridge: the manual bridge wins and the
 * derived "Mapped in" row is not shown.
 */
function _manualBridgeCoversReference(ref) {
    const name = sharedPanelOriginalName;
    const classUri = ref.uri || '';
    return sharedPanelBridges.some(b => {
        const target = b.target_domain || b.target_project || '';
        return target === (ref.domain || '') &&
            (b.target_class_uri === classUri || b.target_class_name === name);
    });
}

/**
 * Read-only bridge derived from a class linked to another context.
 * It is never stored; Unlink turns the class back into a local one.
 */
function _referenceBridgeRow(ref) {
    // The panel is frozen for a virtual entity; Unlink is the one way out.
    const unlink = !_canEditOntologyPanel() ? '' : `<button type="button" class="btn btn-sm btn-outline-secondary mt-1" onclick="unlinkSharedEntityReference()"><i class="bi bi-link-45deg me-1"></i>Unlink</button>`;
    return panelItemRow({
        icon: 'bi-link-45deg', title: sharedPanelOriginalName || '',
        badge: '<span class="badge text-bg-secondary ms-1">auto</span>',
        meta: `Mapped in ${ref.domain || 'another context'}`,
        viewOnly: true, body: unlink,
    });
}

/**
 * Turn the open class back into a local one (keeps its provenance)
 */
async function unlinkSharedEntityReference() {
    const name = sharedPanelOriginalName;
    try {
        const resp = await fetch('/ontology/entity-import/unlink', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ entity: name }),
        });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok || body.success === false) {
            throw new Error(body.message || `Request failed (${resp.status})`);
        }
    } catch (err) {
        showNotification(`Unlink failed: ${err.message}`, 'danger');
        return;
    }
    sharedPanelReference = null;
    await loadOntologyFromSession();
    initOntologyMap();
    editClassByName(name);  // now local: reopen the panel as editable
    showNotification(`${name} is now local to this context`, 'success', 3000);
}

/**
 * Remove a bridge by index
 */
function removeSharedEntityBridge(index) {
    sharedPanelBridges.splice(index, 1);
    markPanelDirty();
    renderSharedEntityBridges(false);
}

/**
 * Open the bridge selector modal (two-step: domain then class)
 */
async function openBridgeSelectorModal() {
    const modalId = 'bridgeSelectorModal';

    const existing = document.getElementById(modalId);
    if (existing) existing.remove();

    const modalHtml = `
        <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
            <div class="modal-dialog modal-lg modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title">
                            <i class="bi bi-signpost-2 me-2"></i>Add Bridge to Another Context
                        </h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <div id="bridgeSelectorLoading" class="text-center py-4">
                            <div class="spinner-border spinner-border-sm text-primary" role="status"></div>
                            <span class="ms-2">Loading registry domains...</span>
                        </div>
                        <div id="bridgeSelectorContent" style="display: none;">
                            <!-- Step 1: Project selection -->
                            <div id="bridgeStepDomain">
                                <label class="form-label fw-semibold">Select a domain</label>
                                <div id="bridgeDomainList" class="list-group" style="max-height: 300px; overflow-y: auto;"></div>
                            </div>
                            <!-- Step 2: Class selection (hidden initially) -->
                            <div id="bridgeStepClass" style="display: none;">
                                <div class="d-flex align-items-center gap-2 mb-3">
                                    <button type="button" class="btn btn-sm btn-outline-secondary" onclick="_bridgeBackToDomains()">
                                        <i class="bi bi-arrow-left"></i>
                                    </button>
                                    <span class="fw-semibold" id="bridgeSelectedDomainName"></span>
                                </div>
                                <label class="form-label fw-semibold">Select a target entity</label>
                                <input type="text" class="form-control form-control-sm mb-2" id="bridgeClassSearch" placeholder="Search classes..." oninput="_filterBridgeClasses()">
                                <div id="bridgeClassList" class="list-group" style="max-height: 280px; overflow-y: auto;"></div>
                            </div>
                            <!-- Step 3: Label (hidden initially) -->
                            <div id="bridgeStepLabel" style="display: none;">
                                <div class="d-flex align-items-center gap-2 mb-3">
                                    <button type="button" class="btn btn-sm btn-outline-secondary" onclick="_bridgeBackToClasses()">
                                        <i class="bi bi-arrow-left"></i>
                                    </button>
                                    <span id="bridgeSummary" class="fw-semibold"></span>
                                </div>
                                <div class="mb-3">
                                    <label for="bridgeLabelInput" class="form-label">Label <small class="text-muted">(optional)</small></label>
                                    <input type="text" class="form-control form-control-sm" id="bridgeLabelInput" placeholder="e.g. Same as Client in DomainB">
                                </div>
                                <button type="button" class="btn btn-primary w-100" onclick="_bridgeConfirm()">
                                    <i class="bi bi-check-lg me-1"></i>Add Bridge
                                </button>
                            </div>
                        </div>
                    </div>
                </div>
            </div>
        </div>
    `;

    document.body.insertAdjacentHTML('beforeend', modalHtml);
    const modal = new bootstrap.Modal(document.getElementById(modalId));
    modal.show();

    try {
        const resp = await fetch('/ontology/bridges/domains', { credentials: 'same-origin' });
        const data = await resp.json();
        document.getElementById('bridgeSelectorLoading').style.display = 'none';
        document.getElementById('bridgeSelectorContent').style.display = '';

        const list = document.getElementById('bridgeDomainList');
        const bridgeRows = data.domains || data.projects || [];
        if (!data.success || !bridgeRows.length) {
            list.innerHTML = '<div class="text-muted p-3 text-center">No other contexts found in the registry</div>';
            return;
        }

        list.innerHTML = bridgeRows.map(p => `
            <button type="button" class="list-group-item list-group-item-action d-flex align-items-center gap-2"
                    onclick="_bridgeSelectDomain('${escapeHtml(p.name)}')">
                <i class="bi bi-box text-primary"></i>
                <div class="flex-grow-1">
                    <div class="fw-semibold">${escapeHtml(p.name)}</div>
                    ${p.description ? `<small class="text-muted">${escapeHtml(p.description)}</small>` : ''}
                </div>
                <i class="bi bi-chevron-right text-muted"></i>
            </button>
        `).join('');
    } catch (err) {
        console.error('[Bridges] Error loading contexts:', err);
        document.getElementById('bridgeSelectorLoading').innerHTML =
            '<div class="text-danger"><i class="bi bi-exclamation-triangle"></i> Failed to load domains</div>';
    }
}

let _bridgePendingDomain = '';
let _bridgePendingClass = null;
let _bridgeAllClasses = [];

async function _bridgeSelectDomain(domainName) {
    _bridgePendingDomain = domainName;
    document.getElementById('bridgeStepDomain').style.display = 'none';
    document.getElementById('bridgeStepClass').style.display = '';
    document.getElementById('bridgeSelectedDomainName').textContent = domainName;

    const list = document.getElementById('bridgeClassList');
    list.innerHTML = '<div class="text-center py-3"><div class="spinner-border spinner-border-sm text-primary"></div> Loading classes...</div>';

    try {
        const resp = await fetch(`/ontology/bridges/domains/${encodeURIComponent(domainName)}/classes`, { credentials: 'same-origin' });
        const data = await resp.json();
        _bridgeAllClasses = (data.success && data.classes) ? data.classes : [];

        if (!_bridgeAllClasses.length) {
            list.innerHTML = '<div class="text-muted p-3 text-center">No classes found in this domain</div>';
            return;
        }
        _renderBridgeClassList(_bridgeAllClasses);
    } catch (err) {
        console.error('[Bridges] Error loading classes:', err);
        list.innerHTML = '<div class="text-danger p-2"><i class="bi bi-exclamation-triangle"></i> Failed to load classes</div>';
    }
}

function _renderBridgeClassList(classes) {
    const list = document.getElementById('bridgeClassList');
    list.innerHTML = classes.map(c => `
        <button type="button" class="list-group-item list-group-item-action d-flex align-items-center gap-2"
                onclick='_bridgeSelectClass(${JSON.stringify(c).replace(/'/g, "&#39;")})'>
            <span>${c.emoji || '📦'}</span>
            <div class="flex-grow-1">
                <div class="fw-semibold">${escapeHtml(c.name)}</div>
                ${c.description ? `<small class="text-muted">${escapeHtml(c.description.substring(0, 80))}</small>` : ''}
            </div>
            <i class="bi bi-chevron-right text-muted"></i>
        </button>
    `).join('');
}

function _filterBridgeClasses() {
    const q = (document.getElementById('bridgeClassSearch')?.value || '').toLowerCase();
    const filtered = _bridgeAllClasses.filter(c =>
        (c.name || '').toLowerCase().includes(q) ||
        (c.label || '').toLowerCase().includes(q) ||
        (c.description || '').toLowerCase().includes(q)
    );
    _renderBridgeClassList(filtered);
}

function _bridgeSelectClass(cls) {
    _bridgePendingClass = cls;
    document.getElementById('bridgeStepClass').style.display = 'none';
    document.getElementById('bridgeStepLabel').style.display = '';
    document.getElementById('bridgeSummary').innerHTML =
        `<i class="bi bi-box me-1"></i>${escapeHtml(_bridgePendingDomain)} <i class="bi bi-arrow-right mx-1"></i> ${cls.emoji || '📦'} ${escapeHtml(cls.name)}`;
}

function _bridgeBackToDomains() {
    document.getElementById('bridgeStepClass').style.display = 'none';
    document.getElementById('bridgeStepDomain').style.display = '';
    _bridgePendingDomain = '';
    _bridgePendingClass = null;
    _bridgeAllClasses = [];
}

function _bridgeBackToClasses() {
    document.getElementById('bridgeStepLabel').style.display = 'none';
    document.getElementById('bridgeStepClass').style.display = '';
    _bridgePendingClass = null;
}

function _bridgeConfirm() {
    if (!_bridgePendingDomain || !_bridgePendingClass) return;

    const duplicate = sharedPanelBridges.some(b =>
        (b.target_domain || b.target_project) === _bridgePendingDomain && b.target_class_uri === _bridgePendingClass.uri
    );
    if (duplicate) {
        showNotification('This bridge already exists', 'warning');
        return;
    }

    const label = (document.getElementById('bridgeLabelInput')?.value || '').trim();

    sharedPanelBridges.push({
        target_domain: _bridgePendingDomain,
        target_class_uri: _bridgePendingClass.uri,
        target_class_name: _bridgePendingClass.name,
        label: label
    });

    markPanelDirty();
    renderSharedEntityBridges(false);
    closeBridgeSelectorModal();
    showNotification(`Bridge added to ${_bridgePendingClass.name} in ${_bridgePendingDomain}`, 'success', 3000);
}

function closeBridgeSelectorModal() {
    const modal = document.getElementById('bridgeSelectorModal');
    if (modal) {
        const bsModal = bootstrap.Modal.getInstance(modal);
        if (bsModal) bsModal.hide();
        modal.addEventListener('hidden.bs.modal', () => modal.remove(), { once: true });
    }
    _bridgePendingDomain = '';
    _bridgePendingClass = null;
    _bridgeAllClasses = [];
}


/**
 * Open the dashboard selector modal
 */
async function openDashboardSelectorModal() {
    const modalId = 'dashboardSelectorModal';
    
    // Remove existing modal if any
    const existing = document.getElementById(modalId);
    if (existing) existing.remove();
    
    // Create modal HTML
    const modalHtml = `
        <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
            <div class="modal-dialog modal-lg modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title">
                            <i class="bi bi-speedometer2 me-2"></i>Select Dashboard
                        </h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <div id="dashboardSelectorLoading" class="text-center py-4">
                            <div class="ob-loading-spinner">
                                <svg class="ob-spinner-svg" viewBox="0 0 80 80" fill="none">
                                    <g class="ob-ring">
                                        <g stroke="#CBD5E1" stroke-width="1.2" opacity="0.5">
                                            <line x1="40" y1="10" x2="61" y2="19"/><line x1="61" y1="19" x2="70" y2="40"/>
                                            <line x1="70" y1="40" x2="61" y2="61"/><line x1="61" y1="61" x2="40" y2="70"/>
                                            <line x1="40" y1="70" x2="19" y2="61"/><line x1="19" y1="61" x2="10" y2="40"/>
                                            <line x1="10" y1="40" x2="19" y2="19"/><line x1="19" y1="19" x2="40" y2="10"/>
                                        </g>
                                        <circle cx="40" cy="10" r="5" fill="#FF3621"/><circle cx="61" cy="19" r="5" fill="#6366F1"/>
                                        <circle cx="70" cy="40" r="5" fill="#4ECDC4"/><circle cx="61" cy="61" r="5" fill="#F59E0B"/>
                                        <circle cx="40" cy="70" r="5" fill="#FF3621"/><circle cx="19" cy="61" r="5" fill="#6366F1"/>
                                        <circle cx="10" cy="40" r="5" fill="#4ECDC4"/><circle cx="19" cy="19" r="5" fill="#F59E0B"/>
                                    </g>
                                    <g transform="translate(40,40)">
                                        <g class="ob-center">
                                            <path d="M0-12 L10-6 L0 0 L-10-6Z" fill="#FF3621"/>
                                            <path d="M0-5 L10 1 L0 7 L-10 1Z" fill="#FF3621" opacity="0.85"/>
                                            <path d="M0 2 L10 8 L0 14 L-10 8Z" fill="#FF3621" opacity="0.7"/>
                                        </g>
                                    </g>
                                </svg>
                                <span class="ob-spinner-label">Loading dashboards from Databricks...</span>
                            </div>
                        </div>
                        <div id="dashboardSelectorContent" style="display: none;">
                            <div class="mb-3">
                                <input type="text" class="form-control" id="dashboardSearchInput" placeholder="Search dashboards...">
                            </div>
                            <div id="dashboardSelectorList" class="list-group" style="max-height: 400px; overflow-y: auto;">
                                <!-- Dashboard list will be populated here -->
                            </div>
                            <div id="dashboardSelectorEmpty" class="text-center py-4 text-muted" style="display: none;">
                                <i class="bi bi-inbox fs-1"></i>
                                <p class="mt-2">No dashboards found</p>
                            </div>
                            <div id="dashboardSelectorError" class="alert alert-warning mt-3" style="display: none;">
                                <i class="bi bi-exclamation-triangle me-2"></i>
                                <span id="dashboardSelectorErrorMsg"></span>
                            </div>
                        </div>
                        <div class="mt-3 pt-3 border-top">
                            <label class="form-label small text-muted">Or enter dashboard URL manually:</label>
                            <div class="input-group">
                                <input type="url" class="form-control form-control-sm" id="dashboardManualUrl" placeholder="https://...">
                                <button type="button" class="btn btn-outline-primary btn-sm" onclick="applyManualDashboardUrl()">Apply</button>
                            </div>
                        </div>
                    </div>
                    <div class="modal-footer">
                        <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancel</button>
                    </div>
                </div>
            </div>
        </div>
    `;
    
    // Add modal to page
    document.body.insertAdjacentHTML('beforeend', modalHtml);
    
    const modalEl = document.getElementById(modalId);
    const modal = new bootstrap.Modal(modalEl);
    
    // Clean up on close
    modalEl.addEventListener('hidden.bs.modal', () => {
        setTimeout(() => modalEl.remove(), 100);
    });
    
    // Show modal
    modal.show();
    
    // Load dashboards
    await loadDashboardsForSelector(modal);
}

/**
 * Load dashboards from the server and populate the selector
 */
async function loadDashboardsForSelector(modal) {
    const loadingEl = document.getElementById('dashboardSelectorLoading');
    const contentEl = document.getElementById('dashboardSelectorContent');
    const listEl = document.getElementById('dashboardSelectorList');
    const emptyEl = document.getElementById('dashboardSelectorEmpty');
    const errorEl = document.getElementById('dashboardSelectorError');
    const errorMsgEl = document.getElementById('dashboardSelectorErrorMsg');
    const searchInput = document.getElementById('dashboardSearchInput');
    
    try {
        const response = await fetch('/ontology/dashboards/list', { credentials: 'same-origin' });
        const data = await response.json();
        
        loadingEl.style.display = 'none';
        contentEl.style.display = 'block';
        
        if (!data.success) {
            errorEl.style.display = 'block';
            errorMsgEl.textContent = data.message || 'Failed to load dashboards';
            return;
        }
        
        const dashboards = data.dashboards || [];
        
        if (dashboards.length === 0) {
            emptyEl.style.display = 'block';
            return;
        }
        
        // Store dashboards for filtering
        window._dashboardSelectorData = dashboards;
        
        // Render dashboards
        renderDashboardList(dashboards, listEl, modal);
        
        // Setup search
        searchInput.addEventListener('input', (e) => {
            const query = e.target.value.toLowerCase();
            const filtered = dashboards.filter(d => 
                d.name.toLowerCase().includes(query) || 
                (d.path && d.path.toLowerCase().includes(query))
            );
            renderDashboardList(filtered, listEl, modal);
            emptyEl.style.display = filtered.length === 0 ? 'block' : 'none';
        });
        
    } catch (error) {
        console.error('[Dashboard] Error loading dashboards:', error);
        loadingEl.style.display = 'none';
        contentEl.style.display = 'block';
        errorEl.style.display = 'block';
        errorMsgEl.textContent = 'Error connecting to Databricks: ' + error.message;
    }
}

/**
 * Render the dashboard list
 */
function renderDashboardList(dashboards, container, modal) {
    container.innerHTML = dashboards.map(dash => `
        <a href="#" class="list-group-item list-group-item-action d-flex justify-content-between align-items-center" 
           onclick="selectDashboard('${dash.url}', '${dash.name.replace(/'/g, "\\'")}', '${dash.id || ''}'); return false;">
            <div>
                <div class="fw-semibold">
                    <i class="bi bi-speedometer2 me-2 text-primary"></i>${escapeHtml(dash.name)}
                </div>
                <small class="text-muted">${escapeHtml(dash.path || dash.type || '')}</small>
            </div>
            <span class="badge bg-${dash.type === 'lakeview' ? 'primary' : 'secondary'}">${dash.type === 'lakeview' ? 'AI/BI' : 'Legacy'}</span>
        </a>
    `).join('');
}

/**
 * Select a dashboard from the list
 */
async function selectDashboard(url, name, dashboardId) {
    sharedPanelDashboardUrl = url;
    sharedPanelDashboardParams = {};
    markPanelDirty();
    
    // If we have a dashboard ID, fetch parameters and show mapping UI
    if (dashboardId && dashboardId.trim() !== '') {
        await showDashboardParameterMapping(dashboardId, name);
    } else {
        // No dashboard ID (manual URL or legacy dashboard) - just close modal
        closeDashboardSelectorModal();
        renderSharedEntityDashboard(false);
        showNotification(`Dashboard "${name}" assigned`, 'success', 2000);
    }
}

/**
 * Close the dashboard selector modal
 */
function closeDashboardSelectorModal() {
    const modalEl = document.getElementById('dashboardSelectorModal');
    if (modalEl) {
        const modal = bootstrap.Modal.getInstance(modalEl);
        if (modal) modal.hide();
    }
}

/**
 * Show dashboard parameter mapping UI
 */
async function showDashboardParameterMapping(dashboardId, dashboardName) {
    const loadingEl = document.getElementById('dashboardSelectorLoading');
    const contentEl = document.getElementById('dashboardSelectorContent');
    
    // Show loading while fetching parameters
    if (loadingEl) loadingEl.style.display = 'block';
    if (contentEl) contentEl.style.display = 'none';
    
    try {
        const response = await fetch(`/ontology/dashboards/${encodeURIComponent(dashboardId)}/parameters`);
        const data = await response.json();
        
        console.log('[Dashboard] Full API response:', data);
        if (data.debug) {
            console.log('[Dashboard] Raw datasets:', JSON.stringify(data.debug.datasets, null, 2));
            console.log('[Dashboard] Raw pages:', JSON.stringify(data.debug.pages, null, 2));
        }
        
        if (!data.success) {
            // Continue without parameters
            closeDashboardSelectorModal();
            renderSharedEntityDashboard(false);
            showNotification(`Dashboard "${dashboardName}" assigned (no parameters found)`, 'success', 2000);
            return;
        }
        
        const parameters = data.parameters || [];
        console.log('[Dashboard] Extracted parameters:', parameters);
        
        if (parameters.length === 0) {
            // No parameters - just assign the dashboard
            closeDashboardSelectorModal();
            renderSharedEntityDashboard(false);
            showNotification(`Dashboard "${dashboardName}" assigned`, 'success', 2000);
            return;
        }
        
        // Update embed URL if provided
        if (data.embed_url) {
            sharedPanelDashboardUrl = data.embed_url;
        }
        
        // Show parameter mapping UI
        showParameterMappingUI(parameters, dashboardName);
        
    } catch (error) {
        console.error('[Dashboard] Error fetching parameters:', error);
        closeDashboardSelectorModal();
        renderSharedEntityDashboard(false);
        showNotification(`Dashboard "${dashboardName}" assigned`, 'success', 2000);
    }
}

/**
 * Show the parameter mapping UI in the modal
 */
function showParameterMappingUI(parameters, dashboardName) {
    const loadingEl = document.getElementById('dashboardSelectorLoading');
    const contentEl = document.getElementById('dashboardSelectorContent');
    
    if (loadingEl) loadingEl.style.display = 'none';
    if (contentEl) contentEl.style.display = 'block';
    
    // Get available attributes for mapping (ID + own attributes)
    const availableAttrs = [
        { name: 'ID', value: '__ID__', description: 'Entity ID' },
        ...sharedPanelOwnAttributes.filter(a => a.name).map(a => ({
            name: a.name,
            value: a.name,
            description: 'Attribute'
        }))
    ];
    
    // Build attribute options HTML
    const attrOptionsHtml = `
        <option value="">-- Not Mapped --</option>
        ${availableAttrs.map(attr => `
            <option value="${attr.value}">${attr.name} (${attr.description})</option>
        `).join('')}
    `;
    
    // Build parameter mapping HTML
    const paramMappingHtml = parameters.map(param => `
        <div class="d-flex align-items-center gap-2 mb-2 p-2 border rounded bg-light">
            <div class="flex-grow-1">
                <div class="fw-semibold small">${escapeHtml(param.name)}</div>
                <small class="text-muted">${param.type || 'parameter'}${param.dataset ? ` (${escapeHtml(param.dataset)})` : ''}</small>
            </div>
            <i class="bi bi-arrow-right text-muted"></i>
            <select class="form-select form-select-sm" style="width: 180px;" 
                    data-param-name="${escapeHtml(param.name)}" 
                    data-param-keyword="${escapeHtml(param.keyword || param.name)}"
                    data-dataset-id="${escapeHtml(param.datasetId || '')}"
                    data-page-id="${escapeHtml(param.pageId || '')}"
                    data-widget-id="${escapeHtml(param.widgetId || '')}"
                    onchange="updateDashboardParamMapping(this)">
                ${attrOptionsHtml}
            </select>
        </div>
    `).join('');
    
    // Update modal content
    contentEl.innerHTML = `
        <div class="alert alert-info mb-3">
            <i class="bi bi-info-circle me-2"></i>
            <strong>${escapeHtml(dashboardName)}</strong> has ${parameters.length} parameter(s).
            Map them to entity attributes to filter the dashboard data.
        </div>
        
        <h6 class="mb-3"><i class="bi bi-link-45deg me-2"></i>Parameter Mapping</h6>
        
        <div class="mb-3">
            ${paramMappingHtml}
        </div>
        
        ${parameters.length === 0 ? '<p class="text-muted small">No parameters found in this dashboard.</p>' : ''}
        
        <div class="d-flex justify-content-end gap-2 mt-4 pt-3 border-top">
            <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancel</button>
            <button type="button" class="btn btn-primary" onclick="applyDashboardWithMappings('${escapeHtml(dashboardName)}')">
                <i class="bi bi-check-lg me-1"></i>Apply
            </button>
        </div>
    `;
}

/**
 * Update dashboard parameter mapping when user changes selection
 */
function updateDashboardParamMapping(selectElement) {
    const paramName = selectElement.dataset.paramName;
    const paramKeyword = selectElement.dataset.paramKeyword || paramName;
    const datasetId = selectElement.dataset.datasetId || '';
    const pageId = selectElement.dataset.pageId || '';
    const widgetId = selectElement.dataset.widgetId || '';
    const attrValue = selectElement.value;
    
    if (attrValue) {
        // Store the attribute mapping and IDs for URL building
        // Embed URL format: f_{pageId}~{widgetId}=value
        sharedPanelDashboardParams[paramKeyword] = {
            attribute: attrValue,
            datasetId: datasetId,
            pageId: pageId,
            widgetId: widgetId
        };
    } else {
        delete sharedPanelDashboardParams[paramKeyword];
    }
    
    console.log('[Dashboard] Parameter mappings:', sharedPanelDashboardParams);
}

/**
 * Apply dashboard mapping with parameter mappings
 */
function applyDashboardWithMappings(dashboardName) {
    closeDashboardSelectorModal();
    markPanelDirty();
    renderSharedEntityDashboard(false);

    const mappingCount = Object.keys(sharedPanelDashboardParams).length;
    if (mappingCount > 0) {
        showNotification(`Dashboard "${dashboardName}" assigned with ${mappingCount} parameter mapping(s)`, 'success', 3000);
    } else {
        showNotification(`Dashboard "${dashboardName}" assigned`, 'success', 2000);
    }
}

/**
 * Apply a manually entered dashboard URL
 */
function applyManualDashboardUrl() {
    const input = document.getElementById('dashboardManualUrl');
    const url = input?.value.trim();
    
    if (!url) {
        showNotification('Please enter a dashboard URL', 'warning');
        return;
    }
    
    // Basic URL validation
    try {
        new URL(url);
    } catch {
        showNotification('Please enter a valid URL', 'warning');
        return;
    }
    
    selectDashboard(url, 'Custom Dashboard');
}

async function saveSharedEntity(options = {}) {
    const name = panelGetById('sharedEntityName')?.value.trim();
    const labelRaw = panelGetById('sharedEntityLabel')?.value.trim();
    const label = labelRaw || name;
    const icon = panelGetById('sharedEntityIcon')?.value.trim();
    const parent = panelGetById('sharedEntityParent')?.value;
    const description = panelGetById('sharedEntityDescription')?.value.trim();
    
    // Get constraint values from the form
    const disjointWithSelect = panelGetById('sharedEntityDisjointWith');
    const equivalentToSelect = panelGetById('sharedEntityEquivalentTo');
    const disjointWith = disjointWithSelect ? Array.from(disjointWithSelect.selectedOptions).map(opt => opt.value) : [];
    const equivalentTo = equivalentToSelect ? Array.from(equivalentToSelect.selectedOptions).map(opt => opt.value) : [];
    
    if (!name) { showNotification('Please enter an entity ID', 'warning'); return; }

    // Same stale-index guard as saveSharedRelationship: skip when only non-name fields changed.
    const duplicateEntity = (name !== sharedPanelOriginalName || sharedPanelEditIndex < 0)
        && (OntologyState.config.classes || []).some((c, i) => c.name === name && i !== sharedPanelEditIndex);
    if (duplicateEntity) { showNotification(`An entity with ID "${name}" already exists`, 'warning'); return; }
    
    const repeated = sharedPanelOwnAttributes.find(a => EnumValues.duplicate(a.enumValues) !== null);
    // Warn but keep saving: refusing here would lose the other edits on close.
    if (repeated) {
        showNotification(`"${EnumValues.duplicate(repeated.enumValues)}" was listed twice in the allowed values of "${repeated.name}" and is saved once`, 'warning');
    }
    const validAttributes = sharedPanelOwnAttributes.filter(a => a.name?.trim()).map(a => EnumValues.toStored(a));
    
    console.log('[SharedPanel] Saving - sharedPanelDashboardParams:', JSON.stringify(sharedPanelDashboardParams));
    
    const classData = { 
        name, 
        localName: name, 
        label, 
        emoji: icon, 
        parent: parent || undefined, 
        description, 
        comment: description, 
        dataProperties: validAttributes,
        dashboard: sharedPanelDashboardUrl || undefined,
        dashboardParams: Object.keys(sharedPanelDashboardParams).length > 0 ? sharedPanelDashboardParams : undefined,
        bridges: sharedPanelBridges.length > 0 ? sharedPanelBridges : undefined,
        datasets: sharedPanelDatasets.length > 0 ? sharedPanelDatasets : undefined,
        dataset: sharedPanelDatasets.length > 0 ? sharedPanelDatasets[0] : undefined,
        actions: (sharedPanelActions.length + sharedPanelJobs.length) > 0
            ? sharedPanelActions.concat(sharedPanelJobs) : undefined,
        business_rules: sharedPanelBusinessRules.length > 0 ? sharedPanelBusinessRules : undefined,
        virtualAttributes: sharedPanelVirtualAttributes.length > 0 ? sharedPanelVirtualAttributes : undefined
    };
    
    console.log('[SharedPanel] Saving - classData.dashboardParams:', JSON.stringify(classData.dashboardParams));

    const isNew = sharedPanelEditIndex < 0;
    const existingEntity = isNew ? null : (OntologyState.config.classes[sharedPanelEditIndex] || {});
    const oldName = existingEntity?.name || sharedPanelOriginalName;
    const isRename = !isNew && oldName !== name;
    const parentChanged = !isNew && (existingEntity?.parent || undefined) !== classData.parent;
    
    if (sharedPanelEditIndex >= 0) {
        // Keep the current URI: the backend identifies the item by it and re-derives it from the new name on rename, unless it is a reused IRI (see applyStoredUris).
        if (existingEntity.uri) classData.uri = existingEntity.uri;
        OntologyState.config.classes[sharedPanelEditIndex] = classData;
        if (oldName !== name) {
            OntologyState.config.classes.forEach(c => { if (c.parent === oldName) c.parent = name; });
            OntologyState.config.properties.forEach(p => PropertyPairs.renameClass(p, oldName, name));
        }
        showNotification('Entity updated', 'success', 2000);
    } else {
        OntologyState.config.classes.push(classData);
        showNotification('Entity added', 'success', 2000);
    }
    
    await window.saveConfigToSession({ keepalive: options.keepalive });
    
    // Save entity constraints to the ONLY storage location: session_data/ontology/constraints
    await saveEntityConstraintsToServer(name, disjointWith, equivalentTo);
    
    await autoGenerateOwl();
    if (sharedPanelOnSaveCallback) {
        sharedPanelOnSaveCallback({
            entityName: name,
            previousName: oldName,
            requiresMapRebuild: isNew || isRename || parentChanged
        });
    }
    if (typeof updateClassesList === 'function') updateClassesList();
    
    // Refresh ConstraintsModule if loaded
    if (typeof ConstraintsModule !== 'undefined' && ConstraintsModule.loadConstraints) {
        ConstraintsModule.loadConstraints();
    }
    
    closeSharedPanel();
}

/**
 * Save entity constraints to server-side storage (session_data/ontology/constraints)
 * This is the ONLY place constraints are stored
 */
async function saveEntityConstraintsToServer(className, disjointWith, equivalentTo) {
    try {
        // First, get existing constraints to find indices
        const listResponse = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
        const listData = await listResponse.json();
        let existingConstraints = listData.success ? (listData.constraints || []) : [];
        
        // Handle disjointWith constraints
        const existingDisjointIdx = existingConstraints.findIndex(c => c.className === className && c.type === 'disjointWith');
        if (disjointWith.length > 0) {
            // Add or update disjointWith constraint
            const constraint = {
                type: 'disjointWith',
                className: className,
                disjointClasses: disjointWith
            };
            await fetch('/ontology/constraints/save', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ constraint, index: existingDisjointIdx >= 0 ? existingDisjointIdx : -1 }),
                credentials: 'same-origin'
            });
            // Refresh list
            const refreshResponse = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
            const refreshData = await refreshResponse.json();
            existingConstraints = refreshData.constraints || [];
        } else if (existingDisjointIdx >= 0) {
            // Remove constraint if it exists but no classes are selected
            await fetch('/ontology/constraints/delete', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ index: existingDisjointIdx }),
                credentials: 'same-origin'
            });
            // Refresh list
            const refreshResponse = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
            const refreshData = await refreshResponse.json();
            existingConstraints = refreshData.constraints || [];
        }
        
        // Handle equivalentTo constraints
        const existingEquivalentIdx = existingConstraints.findIndex(c => c.className === className && c.type === 'equivalentTo');
        if (equivalentTo.length > 0) {
            // Add or update equivalentTo constraint
            const constraint = {
                type: 'equivalentTo',
                className: className,
                equivalentClasses: equivalentTo
            };
            await fetch('/ontology/constraints/save', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ constraint, index: existingEquivalentIdx >= 0 ? existingEquivalentIdx : -1 }),
                credentials: 'same-origin'
            });
        } else if (existingEquivalentIdx >= 0) {
            // Remove constraint if it exists but no classes are selected
            await fetch('/ontology/constraints/delete', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ index: existingEquivalentIdx }),
                credentials: 'same-origin'
            });
        }
    } catch (error) {
        console.error('[SharedPanel] Error saving entity constraints to server:', error);
    }
}

// =====================================================
// RELATIONSHIP PANEL FUNCTIONS
// =====================================================

async function openRelationshipPanel(options = {}) {
    if (!_canEditOntologyPanel()) {
        console.log('[SharedPanel] openRelationshipPanel suppressed (read-only / viewer)');
        return;
    }
    await checkDirtyBeforeSwitch();
    console.log('[SharedPanel] openRelationshipPanel called');
    sharedPanelEditType = 'relationship';
    sharedPanelEditIndex = -1;
    sharedPanelOriginalName = null;
    sharedPanelViewOnly = false;
    sharedPanelOnSaveCallback = options.onSave || null;
    
    openSharedPanel();
    
    const panel = sharedPanelCurrentSection?.querySelector('.shared-detail-panel');
    if (!panel) {
        console.log('[SharedPanel] Panel not found after openSharedPanel');
        return;
    }
    
    setSharedPanelHeader(
        panel,
        '<i class="bi bi-plus-circle"></i> <span id="sharedPanelItemName">Add Relationship</span>',
        ''
    );
    await renderRelationshipForm(panel, null);
    attachDirtyTracking();
}

async function openRelationshipPanelForEdit(idx, options = {}) {
    // Mirror ``openEntityPanelForEdit`` — viewers/inactive-version
    // readers fall through to the read-only panel so add/remove
    // controls are never rendered.
    if (!_canEditOntologyPanel()) {
        return openRelationshipPanelForView(idx, options);
    }
    await checkDirtyBeforeSwitch();
    console.log('[SharedPanel] openRelationshipPanelForEdit called, idx:', idx);
    const prop = OntologyState.config.properties[idx];
    if (!prop) {
        console.log('[SharedPanel] Property not found at index:', idx);
        return;
    }
    
    sharedPanelEditType = 'relationship';
    sharedPanelEditIndex = idx;
    sharedPanelOriginalName = prop.name;
    sharedPanelViewOnly = false;
    sharedPanelOnSaveCallback = options.onSave || null;
    
    // Jump straight to a specific tab (e.g. Designer context-menu shortcuts)
    if (options.activeTab) _relPanelActiveTab = options.activeTab;
    
    openSharedPanel();
    
    const panel = sharedPanelCurrentSection?.querySelector('.shared-detail-panel');
    if (!panel) {
        console.log('[SharedPanel] Panel not found after openSharedPanel');
        return;
    }
    
    setSharedPanelHeader(
        panel,
        `<span id="sharedPanelItemName">${escapeHtml(prop.name)}</span>`,
        prop.uri || '',
        prop
    );
    await renderRelationshipForm(panel, prop);
    attachDirtyTracking();
}

async function openRelationshipPanelForView(idx, options = {}) {
    await checkDirtyBeforeSwitch();
    const prop = OntologyState.config.properties[idx];
    if (!prop) return;
    
    sharedPanelEditType = 'relationship';
    sharedPanelEditIndex = idx;
    sharedPanelViewOnly = true;
    sharedPanelOnSaveCallback = null;
    
    // Jump straight to a specific tab (e.g. Designer context-menu shortcuts)
    if (options.activeTab) _relPanelActiveTab = options.activeTab;
    
    openSharedPanel();
    
    const panel = sharedPanelCurrentSection?.querySelector('.shared-detail-panel');
    if (!panel) return;
    
    setSharedPanelHeader(
        panel,
        `<i class="bi bi-eye"></i> <span id="sharedPanelItemName">${escapeHtml(prop.name)}</span>`,
        prop.uri || '',
        prop
    );
    await renderRelationshipForm(panel, prop, true);
}

/**
 * One clickable card of the graphical direction picker: the two endpoint chips
 * with the arrow between them, drawn the way the canvas will draw the link.
 * @param {string} value - 'forward' | 'reverse'
 * @param {string} icon - Bootstrap Icons class for the arrow
 * @param {boolean} viewOnly - render as a non-interactive preview
 * @returns {string} HTML
 */
function _relDirectionOption(value, icon, viewOnly) {
    return `
        <button type="button" class="rel-direction-option" data-direction="${value}"
                role="radio" aria-checked="false" ${viewOnly ? 'disabled' : ''}>
            <span class="rel-direction-node" data-rel-node="domain">Source</span>
            <span class="rel-direction-arrow">
                <span class="rel-direction-name" data-rel-node="name"></span>
                <i class="bi ${icon}"></i>
            </span>
            <span class="rel-direction-node" data-rel-node="range">Target</span>
        </button>
    `;
}

/**
 * Select *direction* in the picker and mirror it into the hidden input that
 * saveSharedRelationship() reads.
 * @param {string} direction - 'forward' | 'reverse'
 */
function setSharedRelDirection(direction) {
    const value = direction === 'reverse' ? 'reverse' : 'forward';
    const input = panelGetById('sharedRelDirection');
    if (input) input.value = value;
    panelGetById('sharedRelDirectionPicker')?.querySelectorAll('.rel-direction-option')
        .forEach(option => {
            const selected = option.dataset.direction === value;
            option.classList.toggle('selected', selected);
            option.setAttribute('aria-checked', String(selected));
        });
}

/**
 * Keep the picker's endpoint chips in sync with the Source / Target / Name
 * fields, so both cards always read as the relationship being edited.
 */
function refreshSharedRelDirectionLabels() {
    const picker = panelGetById('sharedRelDirectionPicker');
    if (!picker) return;
    const text = {
        domain: panelGetById('sharedRelDomain')?.value || 'Source',
        range: panelGetById('sharedRelRange')?.value || 'Target',
        name: panelGetById('sharedRelName')?.value.trim() || ''
    };
    Object.entries(text).forEach(([role, label]) => {
        picker.querySelectorAll(`[data-rel-node="${role}"]`).forEach(el => {
            el.textContent = label;
        });
    });
}

async function renderRelationshipForm(panel, prop, viewOnly = false) {
    sharedRelReuse = null;
    const body = panel.querySelector('#sharedPanelBody');
    const classOptions = OntologyState.config.classes.map(c => `<option value="${escapeHtml(c.name)}">${escapeHtml(c.emoji || '📦')} ${escapeHtml(c.name)}</option>`).join('');
    const disabled = viewOnly ? 'disabled' : '';
    
    // Load constraints from server (the ONLY source of truth for constraints)
    let minCard = '';
    let maxCard = '';
    let isFunctional = false;
    let isInverseFunctional = false;
    let isSymmetric = false;
    let isTransitive = false;
    
    if (prop?.name) {
        try {
            const response = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
            const data = await response.json();
            if (data.success && data.constraints) {
                const propConstraints = data.constraints.filter(c => c.property === prop.name);
                propConstraints.forEach(c => {
                    if (c.type === 'minCardinality') minCard = c.cardinalityValue ?? '';
                    if (c.type === 'maxCardinality') maxCard = c.cardinalityValue ?? '';
                    if (c.type === 'functional') isFunctional = true;
                    if (c.type === 'inverseFunctional') isInverseFunctional = true;
                    if (c.type === 'symmetric') isSymmetric = true;
                    if (c.type === 'transitive') isTransitive = true;
                });
            }
        } catch (error) {
            console.error('[SharedPanel] Error loading constraints:', error);
        }
    }
    
    const _relTabValid = ['details', 'constraints'];
    const _rTab = _relTabValid.includes(_relPanelActiveTab) ? _relPanelActiveTab : 'details';
    body.innerHTML = `
        <div id="sharedRelAssignmentLink"></div>
        <form id="sharedRelationshipForm">
            ${renderFormTabsNav([
                { id: 'details', icon: 'bi-info-circle', label: 'General' },
                { id: 'constraints', icon: 'bi-sliders', label: 'Constraints' },
            ], _rTab)}

            <div class="form-tab-pane ${_rTab === 'details' ? 'active' : ''}" data-form-tab-content="details">
                ${!prop && !viewOnly ? `<div class="mb-3">
                    <label for="sharedRelTerm" class="form-label">Reuse an existing relationship <span class="text-muted small">(optional)</span></label>
                    <div>
                        <input type="search" class="form-control form-control-sm" id="sharedRelTerm" autocomplete="off"
                               placeholder="Search by label, local name, IRI or prefix">
                    </div>
                    <div class="alert d-none mt-2 mb-0 small" id="sharedRelTermInfo" role="status"></div>
                </div>` : ''}
                <div class="mb-3">
                    <label for="sharedRelName" class="form-label">ID <span class="text-danger">*</span></label>
                    <input type="text" class="form-control form-control-sm" id="sharedRelName" value="${escapeHtml(prop?.name || '')}" ${disabled} required>
                </div>
                <div class="mb-3">
                    <label for="sharedRelLabel" class="form-label">Label</label>
                    <input type="text" class="form-control form-control-sm" id="sharedRelLabel" value="${escapeHtml(prop?.label || prop?.name || '')}" ${disabled} placeholder="Defaults to ID if empty">
                </div>
                <div class="mb-3">
                    <label for="sharedRelDomain" class="form-label">Source <span class="text-danger">*</span></label>
                    <select class="form-select form-select-sm" id="sharedRelDomain" ${disabled} required>
                        <option value="">-- Select --</option>${classOptions}
                    </select>
                </div>
                <div class="mb-3">
                    <label for="sharedRelRange" class="form-label">Target (Range) <span class="text-danger">*</span></label>
                    <select class="form-select form-select-sm" id="sharedRelRange" ${disabled} required>
                        <option value="">-- Select --</option>${classOptions}
                    </select>
                </div>
                ${prop ? '<div class="mb-3" id="sharedRelPairs"></div>' : ''}
                <div class="mb-3">
                    <label class="form-label">Direction</label>
                    <input type="hidden" id="sharedRelDirection" value="${escapeHtml(prop?.direction || 'forward')}">
                    <div class="rel-direction-picker" id="sharedRelDirectionPicker" role="radiogroup" aria-label="Relationship direction">
                        ${_relDirectionOption('forward', 'bi-arrow-right', viewOnly)}
                        ${_relDirectionOption('reverse', 'bi-arrow-left', viewOnly)}
                    </div>
                    <div class="form-text small mt-1">Which way the triple is written — the canvas draws the arrowhead on the side it points to</div>
                </div>
                <div class="mb-3">
                    <label for="sharedRelDescription" class="form-label">Description</label>
                    <textarea class="form-control form-control-sm" id="sharedRelDescription" rows="2" ${disabled}>${escapeHtml(prop?.comment || prop?.description || '')}</textarea>
                </div>
            </div>

            <div class="form-tab-pane ${_rTab === 'constraints' ? 'active' : ''}" data-form-tab-content="constraints">
                <div class="mb-3">
                    <label class="form-label small text-muted mb-1">Cardinality</label>
                    <div class="row g-2">
                        <div class="col-6">
                            <div class="input-group input-group-sm">
                                <span class="input-group-text">Min</span>
                                <input type="number" class="form-control" id="sharedRelMinCard" 
                                       value="${minCard}" min="0" placeholder="0" ${disabled}>
                            </div>
                            <div class="form-text small">Minimum number of values required per subject (0 = optional)</div>
                        </div>
                        <div class="col-6">
                            <div class="input-group input-group-sm">
                                <span class="input-group-text">Max</span>
                                <input type="number" class="form-control" id="sharedRelMaxCard" 
                                       value="${maxCard}" min="0" placeholder="*" ${disabled}>
                            </div>
                            <div class="form-text small">Maximum number of values allowed; leave empty for unlimited (*)</div>
                        </div>
                    </div>
                </div>
                <div class="mb-2">
                    <label class="form-label small text-muted mb-1">Property Characteristics</label>
                    <div class="form-check mb-2">
                        <input class="form-check-input" type="checkbox" id="sharedRelFunctional" 
                               ${isFunctional ? 'checked' : ''} ${disabled}>
                        <label class="form-check-label small fw-semibold" for="sharedRelFunctional">Functional</label>
                        <div class="form-text small mt-0">Each subject can have at most one value for this relationship (forces Max cardinality to 1)</div>
                    </div>
                    <div class="form-check mb-2">
                        <input class="form-check-input" type="checkbox" id="sharedRelInverseFunctional" 
                               ${isInverseFunctional ? 'checked' : ''} ${disabled}>
                        <label class="form-check-label small fw-semibold" for="sharedRelInverseFunctional">Inverse Functional</label>
                        <div class="form-text small mt-0">Each target value can be linked back to at most one subject (this relationship is one-to-one on the target side)</div>
                    </div>
                    <div class="form-check mb-2">
                        <input class="form-check-input" type="checkbox" id="sharedRelSymmetric" 
                               ${isSymmetric ? 'checked' : ''} ${disabled}>
                        <label class="form-check-label small fw-semibold" for="sharedRelSymmetric">Symmetric</label>
                        <div class="form-text small mt-0">If A is related to B, then B is automatically related to A too (the relationship reads the same in both directions)</div>
                    </div>
                    <div class="form-check">
                        <input class="form-check-input" type="checkbox" id="sharedRelTransitive" 
                               ${isTransitive ? 'checked' : ''} ${disabled}>
                        <label class="form-check-label small fw-semibold" for="sharedRelTransitive">Transitive</label>
                        <div class="form-text small mt-0">If A is related to B, and B is related to C, then A is automatically related to C (chains propagate through the relationship)</div>
                    </div>
                </div>
            </div>
        </form>
    `;
    
    if (prop) {
        panelGetById('sharedRelDomain').value = prop.domain || '';
        panelGetById('sharedRelRange').value = prop.range || '';
        sharedRelExtraPairs = PropertyPairs.of(prop).slice(1);
        _renderSharedRelPairs(classOptions, viewOnly);
    }

    setSharedRelDirection(prop?.direction || 'forward');
    refreshSharedRelDirectionLabels();
    if (!viewOnly) {
        panelGetById('sharedRelDirectionPicker')?.addEventListener('click', (event) => {
            const option = event.target.closest('.rel-direction-option');
            if (option) setSharedRelDirection(option.dataset.direction);
        });
        ['sharedRelDomain', 'sharedRelRange', 'sharedRelName'].forEach(id => {
            panelGetById(id)?.addEventListener('input', refreshSharedRelDirectionLabels);
        });
        _attachSharedRelTermPicker();
    }
    
    // Add event listener to sync Functional checkbox with Max cardinality
    const functionalCheckbox = panelGetById('sharedRelFunctional');
    const maxCardInput = panelGetById('sharedRelMaxCard');
    if (functionalCheckbox && maxCardInput && !viewOnly) {
        functionalCheckbox.addEventListener('change', function() {
            if (this.checked) {
                maxCardInput.value = '1';
            }
        });
        maxCardInput.addEventListener('input', function() {
            if (this.value === '1') {
                functionalCheckbox.checked = true;
            } else if (this.value !== '1' && this.value !== '') {
                functionalCheckbox.checked = false;
            }
        });
    }

    if (prop?.name) {
        _renderAssignmentLink('sharedRelAssignmentLink', 'relationship', prop.name);
    }
}

// ----- Other source/target pairs of a reused relationship (#286) -----

function _renderSharedRelPairs(classOptions, viewOnly) {
    const box = panelGetById('sharedRelPairs');
    if (!box) return;
    if (viewOnly && !sharedRelExtraPairs.length) { box.innerHTML = ''; return; }
    const rows = sharedRelExtraPairs.map((pair, i) => {
        const text = `${escapeHtml(pair.domain)} → ${escapeHtml(pair.range)}`;
        return `<li class="list-group-item d-flex align-items-center justify-content-between py-1 px-2 small">
            <span class="text-break">${text}</span>
            ${viewOnly ? '' : `<button type="button" class="btn btn-sm btn-link text-danger p-0 ms-2" data-pair-remove="${i}"
                    aria-label="Remove ${text}" title="Remove this pair"><i class="bi bi-trash" aria-hidden="true"></i></button>`}
        </li>`;
    }).join('');
    const select = (id, label) => `<select class="form-select form-select-sm" id="${id}" aria-label="${label}">
        <option value="">${label}</option>${classOptions}</select>`;
    box.innerHTML = `
        <div class="form-label">Also links</div>
        ${rows ? `<ul class="list-group mb-2">${rows}</ul>` : ''}
        ${viewOnly ? '' : `<div class="d-flex gap-2">
            ${select('sharedRelPairDomain', 'Source')}
            ${select('sharedRelPairRange', 'Target')}
            <button type="button" class="btn btn-sm btn-outline-primary flex-shrink-0" id="sharedRelPairAdd"
                    aria-label="Add this pair" title="Add this pair"><i class="bi bi-plus-lg" aria-hidden="true"></i></button>
        </div>
        <div class="form-text small mt-1">Use the same relationship, with the same IRI, between other entities. Each pair is mapped separately.</div>`}
    `;
    if (viewOnly) return;
    box.querySelectorAll('[data-pair-remove]').forEach(btn => btn.addEventListener('click', () => {
        sharedRelExtraPairs.splice(Number(btn.dataset.pairRemove), 1);
        _renderSharedRelPairs(classOptions, false);
    }));
    panelGetById('sharedRelPairAdd').addEventListener('click', () => {
        if (_takePendingSharedRelPair()) _renderSharedRelPairs(classOptions, false);
    });
}

/** Move the pair chosen in the "Also links" row to the list; false when refused. */
function _takePendingSharedRelPair() {
    const domain = panelGetById('sharedRelPairDomain')?.value || '';
    const range = panelGetById('sharedRelPairRange')?.value || '';
    if (!domain || !range) {
        showNotification('Select both a source and a target for the new pair', 'warning');
        return false;
    }
    const first = { domain: panelGetById('sharedRelDomain')?.value, range: panelGetById('sharedRelRange')?.value };
    if ([first, ...sharedRelExtraPairs].some(p => p.domain === domain && p.range === range)) {
        showNotification(`This relationship already links ${domain} to ${range}`, 'warning');
        return false;
    }
    sharedRelExtraPairs.push({ domain, range });
    return true;
}

// ----- Add Relationship: reuse an existing relationship (OntologyTermPicker) -----

function _attachSharedRelTermPicker() {
    const input = panelGetById('sharedRelTerm');
    if (!input || !window.OntologyTermPicker) return;
    const picker = OntologyTermPicker.attach(input, { kinds: ['relationship'], onSelect: _onSharedRelTermSelected });
    panelGetById('sharedRelTermInfo')?.addEventListener('click', (e) => {
        if (!e.target.closest('[data-term-clear]')) return;
        _clearSharedRelReuse();
        picker.clear();
    });
}

function _showSharedRelTermInfo(tone, html) {
    const info = panelGetById('sharedRelTermInfo');
    if (!info) return;
    info.classList.remove('d-none', 'alert-info', 'alert-warning');
    info.classList.add(tone);
    info.innerHTML = `${html}<button type="button" class="btn btn-sm btn-link p-0 ms-2 align-baseline" data-term-clear>Clear</button>`;
}

function _clearSharedRelReuse() {
    const wasReusing = Boolean(sharedRelReuse);
    sharedRelReuse = null;
    sharedPanelEditIndex = -1;
    sharedPanelOriginalName = null;
    const nameInput = panelGetById('sharedRelName');
    if (nameInput) nameInput.readOnly = false;
    // Empty the fields the reuse filled, so the reused ID is not saved as a new one.
    if (wasReusing) {
        ['sharedRelName', 'sharedRelLabel', 'sharedRelDescription'].forEach(id => {
            const field = panelGetById(id);
            if (field) field.value = '';
        });
    }
    const info = panelGetById('sharedRelTermInfo');
    if (info) { info.classList.add('d-none'); info.innerHTML = ''; }
}

// The panel edits the reused relationship in place (same name, same IRI): saving
// sets its missing sides, or adds a pair when it already links two entities.
function _onSharedRelTermSelected(entry) {
    _clearSharedRelReuse();
    const prop = entry.item;
    const label = `<strong>${escapeHtml(entry.label)}</strong>`;
    const iri = `<code class="d-block text-break mt-1">${escapeHtml(entry.iri)}</code>`;
    const isBound = Boolean(prop.domain && prop.range);
    sharedRelReuse = prop;
    sharedPanelEditIndex = OntologyState.config.properties.indexOf(prop);
    sharedPanelOriginalName = prop.name;
    const nameInput = panelGetById('sharedRelName');
    nameInput.value = prop.name;
    nameInput.readOnly = true;
    panelGetById('sharedRelLabel').value = prop.label || prop.name;
    panelGetById('sharedRelDescription').value = prop.comment || prop.description || '';
    if (!isBound) {
        if (prop.domain) panelGetById('sharedRelDomain').value = prop.domain;
        if (prop.range) panelGetById('sharedRelRange').value = prop.range;
    }
    setSharedRelDirection(prop.direction || 'forward');
    refreshSharedRelDirectionLabels();
    _showSharedRelTermInfo('alert-info', isBound
        ? `Reuses ${label} with its IRI. It already links ${escapeHtml(PropertyPairs.describe(prop))}. Choose the new source and target below.${iri}`
        : `Reuses ${label} with its IRI. Choose its source and target below.${iri}`);
}

async function saveSharedRelationship(options = {}) {
    const name = panelGetById('sharedRelName')?.value.trim();
    const labelRaw = panelGetById('sharedRelLabel')?.value.trim();
    const label = labelRaw || name;
    const domain = panelGetById('sharedRelDomain')?.value;
    const range = panelGetById('sharedRelRange')?.value;
    const direction = panelGetById('sharedRelDirection')?.value;
    const comment = panelGetById('sharedRelDescription')?.value.trim();
    
    // Get constraint values from the form
    const minCardValue = panelGetById('sharedRelMinCard')?.value.trim();
    const maxCardValue = panelGetById('sharedRelMaxCard')?.value.trim();
    const isFunctional = panelGetById('sharedRelFunctional')?.checked || false;
    const isInverseFunctional = panelGetById('sharedRelInverseFunctional')?.checked || false;
    const isSymmetric = panelGetById('sharedRelSymmetric')?.checked || false;
    const isTransitive = panelGetById('sharedRelTransitive')?.checked || false;
    
    if (!name) { showNotification('Please enter a relationship ID', 'warning'); return; }

    // When the name is unchanged (direction/domain/range edit) the entry cannot be a
    // duplicate of itself — skip the index-based check, which can be stale when
    // syncDesignToOntology has reordered the properties array since the panel opened.
    const duplicateRel = (name !== sharedPanelOriginalName || sharedPanelEditIndex < 0)
        && (OntologyState.config.properties || []).some((p, i) => p.name === name && i !== sharedPanelEditIndex);
    if (duplicateRel) { showNotification(`A relationship with ID "${name}" already exists`, 'warning'); return; }

    if (!domain) { showNotification('Please select a source entity', 'warning'); return; }
    if (!range) { showNotification('Please select a target entity', 'warning'); return; }

    const reuse = sharedRelReuse && OntologyTermPicker.relationshipReuse(sharedRelReuse, domain, range);
    if (sharedRelReuse) {
        if (reuse === 'exists') {
            showNotification(`"${name}" already links ${domain} to ${range}`, 'warning');
            return;
        }
        sharedPanelEditIndex = OntologyState.config.properties.indexOf(sharedRelReuse);
        if (sharedPanelEditIndex < 0) { showNotification('This relationship is no longer in the ontology', 'warning'); return; }
    }
    
    // A pair chosen but not added with the "+" button is still meant to be saved.
    if (panelGetById('sharedRelPairDomain')?.value || panelGetById('sharedRelPairRange')?.value) {
        if (!_takePendingSharedRelPair()) return;
    }

    // Build constraints object for server-side storage ONLY
    const constraints = {};
    if (minCardValue !== '' && minCardValue !== '0') {
        constraints.minCardinality = parseInt(minCardValue, 10);
    }
    if (maxCardValue !== '') {
        constraints.maxCardinality = parseInt(maxCardValue, 10);
    }
    if (isFunctional) constraints.functional = true;
    if (isInverseFunctional) constraints.inverseFunctional = true;
    if (isSymmetric) constraints.symmetric = true;
    if (isTransitive) constraints.transitive = true;
    
    const propertyData = { 
        name, 
        localName: name, 
        label, 
        comment, 
        description: comment, 
        type: 'ObjectProperty', 
        domain, 
        range, 
        direction
        // NOTE: constraints are stored ONLY in session_data/ontology/constraints, not here
    };
    const isNew = sharedPanelEditIndex < 0;
    const existingProperty = isNew ? null : (OntologyState.config.properties[sharedPanelEditIndex] || {});
    const isRename = !isNew && sharedPanelOriginalName && sharedPanelOriginalName !== name;
    const pairsBefore = isNew ? [] : PropertyPairs.of(existingProperty);
    const pairs = reuse === 'add'
        ? [...pairsBefore, { domain, range }]
        : [{ domain, range }, ...(isNew || sharedRelReuse ? [] : sharedRelExtraPairs)];
    PropertyPairs.set(propertyData, pairs);
    const endpointsChanged = !isNew && JSON.stringify(pairsBefore) !== JSON.stringify(PropertyPairs.of(propertyData));
    
    if (sharedPanelEditIndex >= 0) {
        // Keep the current URI: the backend identifies the item by it and re-derives it from the new name on rename, unless it is a reused IRI (see applyStoredUris).
        if (existingProperty.uri) propertyData.uri = existingProperty.uri;
        // Keep every field the form does not show (provenance included).
        const { usages: _previousPairs, ...kept } = existingProperty;
        OntologyState.config.properties[sharedPanelEditIndex] = { ...kept, ...propertyData };
        showNotification(sharedRelReuse ? 'Relationship reused' : 'Relationship updated', 'success', 2000);
    } else {
        OntologyState.config.properties.push(propertyData);
        showNotification('Relationship added', 'success', 2000);
    }
    
    await window.saveConfigToSession({ keepalive: options.keepalive });
    if (isRename) {
        try { await fetch('/ontology/update-relationship-references', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ old_name: sharedPanelOriginalName, new_name: name }) }); } catch (e) {}
    }
    
    // Save constraints to the ONLY storage location: session_data/ontology/constraints
    // Adding a pair with an empty Constraints tab must not wipe the ones already set.
    if (reuse !== 'add' || Object.keys(constraints).length) {
        await saveRelationshipConstraintsToServer(name, domain, constraints);
    }
    
    await autoGenerateOwl();
    if (sharedPanelOnSaveCallback) {
        sharedPanelOnSaveCallback({
            relationshipName: name,
            previousName: sharedPanelOriginalName,
            requiresMapRebuild: isNew || isRename || endpointsChanged
        });
    }
    if (typeof updatePropertiesList === 'function') updatePropertiesList();
    
    // Refresh ConstraintsModule if loaded
    if (typeof ConstraintsModule !== 'undefined' && ConstraintsModule.loadConstraints) {
        ConstraintsModule.loadConstraints();
    }

    // Targeted in-place canvas updates — immediately flip the arrow in whichever
    // view is currently active. Both calls are no-ops when the view was never opened.
    const lookupName = sharedPanelOriginalName || name;
    if (typeof refreshRelationshipInDesigner === 'function') {
        refreshRelationshipInDesigner(lookupName, direction);
    }

    closeSharedPanel();
}

/**
 * Save relationship constraints to server-side storage (session_data/ontology/constraints)
 * This is the ONLY place constraints are stored
 */
async function saveRelationshipConstraintsToServer(propertyName, domainClass, constraints) {
    try {
        // First, get existing constraints to find indices
        const listResponse = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
        const listData = await listResponse.json();
        const existingConstraints = listData.success ? (listData.constraints || []) : [];
        
        // Define constraint types
        const cardinalityTypes = ['minCardinality', 'maxCardinality'];
        const characteristicTypes = ['functional', 'inverseFunctional', 'symmetric', 'transitive'];
        
        // Process cardinality constraints
        for (const cardType of cardinalityTypes) {
            const existingIdx = existingConstraints.findIndex(c => c.property === propertyName && c.type === cardType);
            const hasValue = constraints[cardType] !== undefined && constraints[cardType] !== null;
            
            if (hasValue) {
                // Add or update constraint
                const constraint = {
                    type: cardType,
                    property: propertyName,
                    className: domainClass,
                    cardinalityValue: constraints[cardType]
                };
                await fetch('/ontology/constraints/save', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ constraint, index: existingIdx >= 0 ? existingIdx : -1 }),
                    credentials: 'same-origin'
                });
                // Re-fetch to get updated indices after save
                if (existingIdx < 0) {
                    const refreshResponse = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
                    const refreshData = await refreshResponse.json();
                    existingConstraints.length = 0;
                    existingConstraints.push(...(refreshData.constraints || []));
                }
            } else if (existingIdx >= 0) {
                // Remove constraint if it exists but value is now empty
                await fetch('/ontology/constraints/delete', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ index: existingIdx }),
                    credentials: 'same-origin'
                });
                // Re-fetch to get updated indices after delete
                const refreshResponse = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
                const refreshData = await refreshResponse.json();
                existingConstraints.length = 0;
                existingConstraints.push(...(refreshData.constraints || []));
            }
        }
        
        // Process characteristic constraints (functional, symmetric, etc.)
        for (const charType of characteristicTypes) {
            const existingIdx = existingConstraints.findIndex(c => c.property === propertyName && c.type === charType);
            const isEnabled = constraints[charType] === true;
            
            if (isEnabled && existingIdx < 0) {
                // Add new characteristic constraint
                await fetch('/ontology/constraints/save', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ constraint: { type: charType, property: propertyName }, index: -1 }),
                    credentials: 'same-origin'
                });
            } else if (!isEnabled && existingIdx >= 0) {
                // Remove characteristic constraint
                await fetch('/ontology/constraints/delete', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ index: existingIdx }),
                    credentials: 'same-origin'
                });
                // Re-fetch to get updated indices
                const refreshResponse = await fetch('/ontology/constraints/list', { credentials: 'same-origin' });
                const refreshData = await refreshResponse.json();
                existingConstraints.length = 0;
                existingConstraints.push(...(refreshData.constraints || []));
            }
        }
    } catch (error) {
        console.error('[SharedPanel] Error saving constraints to server:', error);
    }
}

// =====================================================
// SAVE HANDLER
// =====================================================

async function saveSharedPanelItem(options = {}) {
    if (sharedPanelViewOnly) return;
    if (sharedPanelEditType === 'entity') await saveSharedEntity(options);
    else if (sharedPanelEditType === 'relationship') await saveSharedRelationship(options);
    sharedPanelDirty = false;
}

/**
 * Commit the panel's pending edit while the page is being torn down.
 *
 * The panel is an edit buffer: closing it, switching section or opening
 * another item all flush it first. Leaving the page did not, so a pending
 * edit — a removed virtual attribute, a renamed entity — was dropped, and the
 * registry auto-save on unload then persisted the state that never heard about
 * it. This closes that gap.
 *
 * Deliberately not awaited: only the synchronous prefix of the save can run
 * before teardown. That prefix commits the change to `OntologyState.config`
 * and dispatches the session save with `keepalive`, which is the part that
 * must not be lost. The tail (constraints, OWL regeneration, notifications)
 * is skipped — the OWL is regenerated from the config on the next load.
 */
function flushSharedPanelOnUnload() {
    if (!sharedPanelDirty || sharedPanelViewOnly) return;
    try {
        saveSharedPanelItem({ keepalive: true });
        console.log('[UNLOAD] Pending panel edit flushed to session');
    } catch (err) {
        console.warn('[UNLOAD] Could not flush the pending panel edit:', err);
    }
    sharedPanelDirty = false;
}

window.addEventListener('beforeunload', flushSharedPanelOnUnload);
window.addEventListener('pagehide', flushSharedPanelOnUnload);
window.flushSharedPanelOnUnload = flushSharedPanelOnUnload;

document.addEventListener('DOMContentLoaded', () => {
    ensureDetailPanels();
    if (typeof window.waitForOntologyLoaded === 'function') {
        window.waitForOntologyLoaded().then(() => refreshEmptyOntologyPanels());
    }
});

// =====================================================
// COMPATIBILITY FUNCTIONS
// =====================================================

function _isOntologyMapActive() {
    return document.getElementById('map-section')?.classList.contains('active');
}

function refreshMapAfterEntitySave(changeInfo) {
    if (!_isOntologyMapActive() || typeof initOntologyMap !== 'function') return;
    if (!changeInfo) {
        initOntologyMap();
        return;
    }
    if (changeInfo.requiresMapRebuild) {
        initOntologyMap();
        return;
    }
    const refreshed = typeof refreshMapNodeFromConfig === 'function'
        && refreshMapNodeFromConfig(changeInfo.entityName);
    if (!refreshed) initOntologyMap();
}

function refreshMapAfterRelationshipSave(changeInfo) {
    if (!_isOntologyMapActive() || typeof initOntologyMap !== 'function') return;
    if (!changeInfo) {
        initOntologyMap();
        return;
    }
    if (changeInfo.requiresMapRebuild) {
        initOntologyMap();
        return;
    }
    const refreshed = typeof refreshMapRelationshipFromConfig === 'function'
        && refreshMapRelationshipFromConfig(changeInfo.relationshipName);
    if (!refreshed) initOntologyMap();
}

function editClassByName(className, activeTab) {
    const idx = OntologyState.config.classes.findIndex(cls => cls.name === className);
    if (idx >= 0) {
        const opts = { onSave: refreshMapAfterEntitySave };
        if (activeTab) opts.activeTab = activeTab;
        if (_canEditOntologyPanel()) openEntityPanelForEdit(idx, opts);
        else openEntityPanelForView(idx, opts);
    }
}

function editClass(idx, activeTab) {
    const opts = { onSave: refreshMapAfterEntitySave };
    if (activeTab) opts.activeTab = activeTab;
    openEntityPanelForEdit(idx, opts);
}
function viewClass(idx) { openEntityPanelForView(idx); }

function editPropertyByName(propertyName, activeTab) {
    const idx = OntologyState.config.properties.findIndex(prop => prop.name === propertyName);
    if (idx >= 0) {
        const opts = { onSave: refreshMapAfterRelationshipSave };
        if (activeTab) opts.activeTab = activeTab;
        if (_canEditOntologyPanel()) openRelationshipPanelForEdit(idx, opts);
        else openRelationshipPanelForView(idx, opts);
    }
}

function editProperty(idx, activeTab) {
    const opts = { onSave: refreshMapAfterRelationshipSave };
    if (activeTab) opts.activeTab = activeTab;
    openRelationshipPanelForEdit(idx, opts);
}
function viewProperty(idx) { openRelationshipPanelForView(idx); }


// ===========================================
// Metadata Attribute Picker
// ===========================================

let metaAttrPickerModal = null;
let metaAttrMetadata = null;
let metaAttrSelectedColumns = {};

/**
 * Convert a column name to camelCase attribute name.
 * e.g. "street_address" -> "streetAddress", "Contract ID" -> "contractId", "POSTAL_CODE" -> "postalCode"
 */
function columnToCamelCase(name) {
    if (!name) return '';
    // Replace underscores and hyphens with spaces, then split
    const words = name.replace(/[_\-]+/g, ' ').trim().split(/\s+/);
    if (words.length === 0) return '';
    // First word lowercase, rest title-case
    return words.map((word, i) => {
        if (i === 0) return word.toLowerCase();
        return word.charAt(0).toUpperCase() + word.slice(1).toLowerCase();
    }).join('');
}

/**
 * Open the metadata attribute picker modal.
 * Fetches domain metadata and shows table list.
 */
async function openMetadataAttributePicker() {
    if (!metaAttrPickerModal) {
        metaAttrPickerModal = new bootstrap.Modal(document.getElementById('metadataAttributePickerModal'));
    }
    
    // Reset state
    metaAttrSelectedColumns = {};
    document.getElementById('metaAttrStep1').style.display = 'block';
    document.getElementById('metaAttrStep2').style.display = 'none';
    document.getElementById('metaAttrFooter').style.display = 'none';
    
    const tableList = document.getElementById('metaAttrTableList');
    tableList.innerHTML = '<div class="text-muted small p-2"><i class="bi bi-hourglass-split me-1"></i>Loading data assets...</div>';
    
    metaAttrPickerModal.show();
    
    try {
        const response = await fetch('/domain/metadata', { credentials: 'same-origin' });
        const data = await response.json();
        
        if (!data.success || !data.has_metadata || !data.metadata?.tables?.length) {
            tableList.innerHTML = '<div class="text-muted small p-2"><i class="bi bi-exclamation-circle me-1"></i>No data assets loaded. Load data assets in Context settings first.</div>';
            return;
        }
        
        metaAttrMetadata = data.metadata;
        renderMetaAttrTableList();
        
    } catch (error) {
        tableList.innerHTML = `<div class="text-danger small p-2"><i class="bi bi-exclamation-triangle me-1"></i>${escapeHtml(error.message)}</div>`;
    }
}

/**
 * Render the table selection list (Step 1).
 */
function renderMetaAttrTableList() {
    const tableList = document.getElementById('metaAttrTableList');
    const tables = metaAttrMetadata?.tables || [];
    
    if (tables.length === 0) {
        tableList.innerHTML = '<div class="text-muted small p-2">No tables available</div>';
        return;
    }
    
    // Get existing attribute names to show which columns are already added
    const existingAttrs = new Set(sharedPanelOwnAttributes.map(a => a.name.toLowerCase()));
    const inheritedAttrs = new Set(sharedPanelInheritedAttributes.map(a => a.name.toLowerCase()));
    const allAttrs = new Set([...existingAttrs, ...inheritedAttrs]);
    
    let html = '';
    for (const table of tables) {
        const colCount = table.columns?.length || 0;
        const tableFqn = table.full_name || table.name;
        const fqnParts = tableFqn.split('.');
        const displayName = fqnParts.length === 3 ? fqnParts[2] : tableFqn;
        const dataSource = fqnParts.length >= 2 ? `${fqnParts[0]}.${fqnParts[1]}` : '';
        const alreadyCount = table.columns ? table.columns.filter(c => allAttrs.has(columnToCamelCase(c.name).toLowerCase())).length : 0;
        
        html += `
            <a href="#" class="list-group-item list-group-item-action py-2 px-2" onclick="metaAttrSelectTable('${escapeHtml(tableFqn.replace(/\\/g, '\\\\').replace(/'/g, "\\'"))}'); return false;">
                <div class="d-flex justify-content-between align-items-center">
                    <span class="small fw-semibold"><i class="bi bi-table me-1 text-primary"></i>${escapeHtml(displayName)}</span>
                    <span class="badge bg-secondary">${colCount} col</span>
                </div>
                ${dataSource ? `<small class="text-muted d-block" style="font-size: 0.7rem;">${escapeHtml(dataSource)}</small>` : ''}
                ${table.comment ? `<small class="text-muted d-block" style="font-size: 0.7rem;">${escapeHtml(table.comment)}</small>` : ''}
                ${alreadyCount > 0 ? `<small class="text-info" style="font-size: 0.65rem;">${alreadyCount} column(s) already as attributes</small>` : ''}
            </a>
        `;
    }
    
    tableList.innerHTML = html;
}

/**
 * Select a table and show its columns (Step 2).
 */
function metaAttrSelectTable(tableName) {
    const tables = metaAttrMetadata?.tables || [];
    const table = tables.find(t => (t.full_name || t.name) === tableName);
    
    if (!table || !table.columns?.length) {
        showNotification('No columns found for this table', 'warning');
        return;
    }
    
    // Get existing attribute names
    const existingAttrs = new Set(sharedPanelOwnAttributes.map(a => a.name.toLowerCase()));
    const inheritedAttrs = new Set(sharedPanelInheritedAttributes.map(a => a.name.toLowerCase()));
    const allAttrs = new Set([...existingAttrs, ...inheritedAttrs]);
    
    // Reset selections
    metaAttrSelectedColumns = {};
    
    // Switch to step 2
    document.getElementById('metaAttrStep1').style.display = 'none';
    document.getElementById('metaAttrStep2').style.display = 'block';
    document.getElementById('metaAttrFooter').style.display = 'flex';
    document.getElementById('metaAttrSelectedTable').textContent = tableName;
    
    const colList = document.getElementById('metaAttrColumnList');
    let html = '';
    
    for (const col of table.columns) {
        const camelName = columnToCamelCase(col.name);
        const alreadyExists = allAttrs.has(camelName.toLowerCase());
        const disabled = alreadyExists ? 'disabled' : '';
        const labelClass = alreadyExists ? 'text-muted' : '';
        const badge = alreadyExists ? '<span class="badge bg-info ms-1" style="font-size: 0.6rem;">exists</span>' : '';
        
        html += `
            <label class="list-group-item list-group-item-action py-1 px-2 d-flex align-items-start gap-2 ${labelClass}" style="cursor: ${alreadyExists ? 'default' : 'pointer'};">
                <input class="form-check-input mt-1 metaAttrColCheck" type="checkbox" value="${escapeHtml(col.name)}" 
                       data-camel="${escapeHtml(camelName)}" ${disabled}
                       onchange="metaAttrToggleColumn('${escapeHtml(col.name.replace(/\\/g, '\\\\').replace(/'/g, "\\'"))}', this.checked)">
                <div class="flex-grow-1">
                    <div class="small">
                        <span class="fw-semibold">${escapeHtml(col.name)}</span>
                        <i class="bi bi-arrow-right mx-1 text-muted" style="font-size: 0.65rem;"></i>
                        <code class="text-primary" style="font-size: 0.75rem;">${escapeHtml(camelName)}</code>
                        ${badge}
                    </div>
                    <div style="font-size: 0.65rem;" class="text-muted">
                        ${escapeHtml(col.type || '')}${col.comment ? ' — ' + escapeHtml(col.comment) : ''}
                    </div>
                </div>
            </label>
        `;
    }
    
    colList.innerHTML = html;
    metaAttrUpdateSelectionCount();
}

/**
 * Go back to table list (Step 1).
 */
function metaAttrBackToTables() {
    document.getElementById('metaAttrStep1').style.display = 'block';
    document.getElementById('metaAttrStep2').style.display = 'none';
    document.getElementById('metaAttrFooter').style.display = 'none';
    metaAttrSelectedColumns = {};
}

/**
 * Toggle a column selection.
 */
function metaAttrToggleColumn(colName, checked) {
    if (checked) {
        metaAttrSelectedColumns[colName] = true;
    } else {
        delete metaAttrSelectedColumns[colName];
    }
    metaAttrUpdateSelectionCount();
}

/**
 * Toggle all columns.
 */
function metaAttrToggleAll(checked) {
    const checkboxes = document.querySelectorAll('.metaAttrColCheck:not(:disabled)');
    checkboxes.forEach(cb => {
        cb.checked = checked;
        metaAttrToggleColumn(cb.value, checked);
    });
}

/**
 * Update the selection count display.
 */
function metaAttrUpdateSelectionCount() {
    const count = Object.keys(metaAttrSelectedColumns).length;
    const countEl = document.getElementById('metaAttrSelectionCount');
    if (countEl) countEl.textContent = `${count} selected`;
    
    // Update select-all checkbox state
    const allCheckboxes = document.querySelectorAll('.metaAttrColCheck:not(:disabled)');
    const allChecked = allCheckboxes.length > 0 && Array.from(allCheckboxes).every(cb => cb.checked);
    const someChecked = Array.from(allCheckboxes).some(cb => cb.checked);
    const selectAllCb = document.getElementById('metaAttrSelectAll');
    if (selectAllCb) {
        selectAllCb.checked = allChecked;
        selectAllCb.indeterminate = someChecked && !allChecked;
    }
}

/**
 * Apply selected columns as attributes (camelCase).
 */
function metaAttrApplySelection() {
    const selectedNames = Object.keys(metaAttrSelectedColumns);
    
    if (selectedNames.length === 0) {
        showNotification('No columns selected', 'warning');
        return;
    }
    
    // Get existing attribute names to avoid duplicates
    const existingAttrs = new Set(sharedPanelOwnAttributes.map(a => a.name.toLowerCase()));
    
    let addedCount = 0;
    for (const colName of selectedNames) {
        const camelName = columnToCamelCase(colName);
        if (camelName && !existingAttrs.has(camelName.toLowerCase())) {
            sharedPanelOwnAttributes.push({ name: camelName });
            existingAttrs.add(camelName.toLowerCase());
            addedCount++;
        }
    }
    
    // Re-render attributes
    renderSharedEntityAttributes(false);
    
    // Close modal
    if (metaAttrPickerModal) {
        metaAttrPickerModal.hide();
    }
    
    if (addedCount > 0) {
        showNotification(`Added ${addedCount} attribute(s) from data assets`, 'success', 2000);
    } else {
        showNotification('All selected columns already exist as attributes', 'info', 2000);
    }
}
