/**
 * OntoBricks - registry.js
 * Registry page JavaScript – domain browsing and registry configuration
 */

var registryGithubEnabled = false;

function githubDomainDeleteExtras(enabled) {
    return enabled
        ? { checkboxLabel: 'Also delete this context from GitHub', checkboxChecked: false }
        : {};
}

function deleteGithubQuery(options) {
    const params = [];
    if (options && options.checkboxChecked) params.push('delete_github=1');
    if (options && Array.isArray(options.checkboxes)) {
        const graphCb = options.checkboxes.find(cb => cb.id === 'delete_graph_objects');
        if (graphCb && graphCb.checked) params.push('delete_graph_objects=1');
    }
    return params.length ? '?' + params.join('&') : '';
}

async function fetchGraphObjectsForDelete(domainName, version = '') {
    try {
        const q = version ? '?version=' + encodeURIComponent(version) : '';
        const resp = await fetch(
            '/settings/registry/domains/' + encodeURIComponent(domainName) + '/graph-objects' + q,
            { credentials: 'same-origin' }
        );
        if (!resp.ok) return [];
        const data = await resp.json();
        return Array.isArray(data.objects) ? data.objects : [];
    } catch (_e) {
        return [];
    }
}

function buildGraphObjectDeleteExtras(graphObjects) {
    if (!Array.isArray(graphObjects) || graphObjects.length === 0) {
        return {};
    }
    const itemsHtml = graphObjects
        .map(o => '<div class="small font-monospace">' + escapeHtml(o.full_name || o.name) + '</div>')
        .join('');
    return {
        checkboxes: [{
            id: 'delete_graph_objects',
            label: 'Also permanently delete ' + graphObjects.length
                + ' Unity Catalog graph object(s) (cannot be undone)',
            checked: false
        }],
        detailHtml: '<div class="small fw-semibold mb-1">Unity Catalog graph objects (kept unless checked above):</div>' + itemsHtml
    };
}

function createRegistryVersionDeleteControl(v, domainName) {
    if (!v.delete_control_visible) return null;

    const version = String(v.version ?? '');
    const reason = v.delete_block_reason || ('Delete version v' + version);
    const wrapper = document.createElement('span');
    wrapper.className = 'registry-version-delete-control';
    wrapper.title = reason;

    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'btn btn-sm btn-outline-danger border-0 registry-delete-version-btn';
    button.dataset.domain = String(domainName ?? '');
    button.dataset.version = version;
    button.setAttribute('data-requires-app', 'admin');
    button.setAttribute('aria-label', 'Delete version v' + version);

    if (v.deletes_domain) {
        button.dataset.deletesDomain = '1';
    }

    if (v.can_delete) {
        button.tabIndex = 0;
    } else {
        wrapper.tabIndex = 0;
        button.disabled = true;
        button.tabIndex = -1;
    }

    const icon = document.createElement('i');
    icon.className = 'bi bi-trash';
    icon.setAttribute('aria-hidden', 'true');
    button.appendChild(icon);
    wrapper.appendChild(button);
    return wrapper;
}

async function deleteRegistryDomain(domainName) {
    const graphObjects = await fetchGraphObjectsForDelete(domainName);
    const options = {
        title: 'Delete Context',
        message: 'Permanently delete context "' + domainName
            + '" and all its versions from the registry? This permanently '
            + 'removes all Documents content and cannot be undone. '
            + 'Unity Catalog graph tables and views are kept unless you select them for deletion.',
        confirmText: 'Delete',
        confirmClass: 'btn-danger',
        icon: 'trash',
        ...githubDomainDeleteExtras(registryGithubEnabled),
        ...buildGraphObjectDeleteExtras(graphObjects)
    };
    let ran = false;
    const runDelete = async () => {
        ran = true;
        try {
            const resp = await fetch(
                '/settings/registry/domains/' + encodeURIComponent(domainName) +
                    deleteGithubQuery(options),
                { method: 'DELETE', credentials: 'same-origin' }
            );
            const data = await resp.json();
            if (data.success) {
                showNotification(data.message, 'success');
                if (typeof invalidateRegistryBridges === 'function') {
                    invalidateRegistryBridges();
                }
                if (typeof loadRegistryDomains === 'function') {
                    loadRegistryDomains(true);
                }
            } else {
                showNotification('Error: ' + data.message, 'error');
            }
        } catch (e) {
            showNotification('Error deleting context: ' + e.message, 'error');
        }
    };
    options.confirmLoadingText = 'Deleting…';
    options.onConfirm = runDelete;

    const confirmed = await showConfirmDialog(options);
    if (!confirmed) return;
    if (!ran) await runDelete();
}

async function deleteRegistryVersion(
    domainName,
    version,
    refreshDomains = () => {},
    invalidateBridges = () => {},
    deletesDomain = false
) {
    const graphObjects = await fetchGraphObjectsForDelete(domainName, deletesDomain ? '' : version);
    const options = {
        title: deletesDomain ? 'Delete last version and context' : 'Delete Version',
        message: deletesDomain
            ? 'Version v' + version
                + ' is the only version of "' + domainName
                + '". Deleting it will also delete the context and all Knowledge '
                + 'Store content. This cannot be undone. '
                + 'Unity Catalog graph tables and views are kept unless you select them for deletion.'
            : 'Permanently delete version v' + version +
                ' from context "' + domainName +
                '"? This permanently removes its Documents content '
                + 'and cannot be undone. '
                + 'Unity Catalog graph tables and views are kept unless you select them for deletion.',
        confirmText: 'Delete',
        confirmClass: 'btn-danger',
        icon: 'trash',
        ...githubDomainDeleteExtras(deletesDomain && registryGithubEnabled),
        ...buildGraphObjectDeleteExtras(graphObjects)
    };
    let ran = false;
    const runDelete = async () => {
        ran = true;
        try {
            const resp = await fetch(
                '/settings/registry/domains/' + encodeURIComponent(domainName) +
                    '/versions/' + encodeURIComponent(version) +
                    deleteGithubQuery(options),
                { method: 'DELETE', credentials: 'same-origin' }
            );
            const data = await resp.json();
            if (resp.status === 409) {
                showNotification(data.message || 'Version deletion is no longer allowed', 'error');
                refreshDomains(true);
            } else if (data.success) {
                showNotification(data.message, 'success');
                invalidateBridges();
                refreshDomains(true);
            } else {
                showNotification('Error: ' + data.message, 'error');
            }
        } catch (e) {
            showNotification('Error deleting version: ' + e.message, 'error');
        }
    };
    options.confirmLoadingText = 'Deleting…';
    options.onConfirm = runDelete;

    const confirmed = await showConfirmDialog(options);
    if (!confirmed) return;
    if (!ran) await runDelete();
}

document.addEventListener('DOMContentLoaded', function () {

    let registryConfigured = false;
    let registryCfg = {
        catalog: '',
        schema: '',
        volume: 'OntoBricksRegistry',
        lakebase_schema: 'ontobricks_registry',
        configured: false,
        lakebase: { bound: false, branch: '', database: '', user: '', schema: 'ontobricks_registry' }
    };
    let registryLocked = false;

    loadRegistryConfig();

    // =====================================================================
    //  REGISTRY CONFIG
    // =====================================================================

    async function loadRegistryConfig() {
        const label = document.getElementById('registrySchemaLabel');

        try {
            const resp = await fetch('/settings/registry', { credentials: 'same-origin' });
            registryCfg = await resp.json();
            registryLocked = !!registryCfg.registry_locked;

            // The cosmetic helpers below touch DOM elements that only
            // exist on the Settings → Registry tab. They've been hardened
            // individually, but defend in depth: if any of them throws,
            // we still want ``updateRegistryStatus`` to run so the
            // Registry/Browse page auto-loads the domain list on first
            // page open instead of waiting for a manual Refresh click.
            const _safe = (fn, name) => {
                try { fn(); } catch (err) {
                    console.warn('registry.js:', name, 'failed:', err);
                }
            };
            _safe(updateLakebasePanel, 'updateLakebasePanel');
            _safe(updateRegistryLabel, 'updateRegistryLabel');
            updateRegistryStatus(registryCfg);

            const regHelp = document.getElementById('registryHelp');
            if (regHelp && !(registryCfg.catalog && registryCfg.schema)) {
                regHelp.innerHTML = '';  // the setup form explains how to set it
            } else if (regHelp) {
                regHelp.innerHTML = registryLocked
                    ? '<i class="bi bi-lock-fill text-muted me-1"></i> Configured via Databricks App resource binding (read-only)'
                    : '<i class="bi bi-gear text-muted me-1"></i> Configured via environment variables (<code>.env</code>) — restart the app to change';
            }
            updateRegistryLabel();
        } catch (e) {
            console.error('Error loading registry config:', e);
            if (label) {
                label.innerHTML = '<i class="bi bi-x-circle text-danger"></i> <span class="text-danger">Error loading config</span>';
            }
        }
    }

    function updateLakebasePanel() {
        const panel = document.getElementById('lakebasePanel');
        if (!panel) return;
        panel.style.display = '';

        const lb = registryCfg.lakebase || {};
        const set = (id, val) => {
            const el = document.getElementById(id);
            if (el) el.textContent = val || '—';
        };
        set('lbRegistryProject', lb.project);
        const projectHint = document.getElementById('lbRegistryProjectHint');
        if (projectHint) {
            if (lb.project) {
                projectHint.style.display = '';
                projectHint.innerHTML = lb.host
                    ? '<i class="bi bi-link-45deg me-1"></i>from app resource binding'
                    : '<i class="bi bi-link-45deg me-1"></i>from LAKEBASE_PROJECT';
            } else {
                projectHint.style.display = 'none';
            }
        }
        set('lbRegistryBranch', lb.branch);
        const branchHint = document.getElementById('lbRegistryBranchHint');
        if (branchHint) {
            if (lb.branch) {
                branchHint.style.display = '';
                branchHint.innerHTML = lb.host
                    ? '<i class="bi bi-link-45deg me-1"></i>from app resource binding'
                    : '<i class="bi bi-link-45deg me-1"></i>from LAKEBASE_BRANCH';
            } else {
                branchHint.style.display = 'none';
            }
        }
        const effectiveDb = lb.effective_database || lb.database;
        set('lbRegistryDatabase', effectiveDb);
        const dbHint = document.getElementById('lbRegistryDatabaseHint');
        if (dbHint) {
            if (lb.database_override && lb.database_override !== lb.database) {
                dbHint.style.display = '';
                dbHint.innerHTML = '<i class="bi bi-pencil-square me-1"></i>'
                    + 'override (bound: <code>' + escapeHtml(lb.database || '—') + '</code>)';
            } else if (lb.database) {
                dbHint.style.display = '';
                dbHint.innerHTML = lb.host
                    ? '<i class="bi bi-link-45deg me-1"></i>from app resource binding'
                    : '<i class="bi bi-link-45deg me-1"></i>from LAKEBASE_DATABASE';
            } else {
                dbHint.style.display = 'none';
                dbHint.textContent = '';
            }
        }
        set('lbRegistryUser', lb.user);
        set('lbRegistrySchema', lb.schema || registryCfg.lakebase_schema);
        const schemaHint = document.getElementById('lbRegistrySchemaHint');
        if (schemaHint) {
            if (lb.schema) {
                schemaHint.style.display = '';
                schemaHint.innerHTML = lb.host
                    ? '<i class="bi bi-link-45deg me-1"></i>from app resource binding'
                    : '<i class="bi bi-link-45deg me-1"></i>from LAKEBASE_SCHEMA';
            } else {
                schemaHint.style.display = 'none';
            }
        }

        const badge = document.getElementById('lakebaseStatusBadge');
        if (badge) {
            if (lb.bound) {
                badge.textContent = 'bound';
                badge.className = 'badge bg-success';
            } else {
                badge.textContent = 'not bound';
                badge.className = 'badge bg-warning text-dark';
            }
        }

    }

    function updateRegistryLabel() {
        const schemaLabel = document.getElementById('registrySchemaLabel');
        const volumeLabel = document.getElementById('registryVolumeLabel');
        const initBtn     = document.getElementById('btnInitRegistry');
        // These elements only exist on the Settings → Registry tab.
        if (!schemaLabel) return;
        // First-run setup form: only while no location is set at all.
        document.getElementById('registrySetupForm')?.classList.toggle(
            'd-none', !!(registryCfg.catalog && registryCfg.schema)
        );

        if (registryCfg.catalog && registryCfg.schema) {
            const lb = registryCfg.lakebase || {};
            // Schema line: catalog.schema
            const schemaPath = escapeHtml(registryCfg.catalog + '.' + registryCfg.schema);
            if (schemaLabel) schemaLabel.innerHTML = '<span class="font-monospace">' + schemaPath + '</span>';
            // Volume line: volume name only (if element present)
            const volName = registryCfg.volume || 'OntoBricksRegistry';
            if (volumeLabel) volumeLabel.innerHTML = '<span class="font-monospace">' + escapeHtml(volName) + '</span>';
            if (initBtn) {
                initBtn.style.display = '';
                if (registryCfg.configured) {
                    initBtn.className = 'btn btn-sm btn-outline-secondary';
                    initBtn.innerHTML = '<i class="bi bi-arrow-up-circle me-1"></i> Apply upgrades';
                } else {
                    initBtn.className = 'btn btn-sm btn-primary';
                    initBtn.innerHTML = '<i class="bi bi-plus-circle me-1"></i> Initialize';
                }
            }
        } else {
            const empty = '<span class="text-muted">—</span>';
            if (schemaLabel) schemaLabel.innerHTML = '<i class="bi bi-exclamation-triangle text-warning me-1"></i><span class="text-muted">Not configured</span>';
            if (volumeLabel) volumeLabel.innerHTML = empty;
            if (initBtn) initBtn.style.display = 'none';
        }
    }

    function updateRegistryStatus(cfg) {
        const div = document.getElementById('registryStatus');
        const configDiv = document.getElementById('registryConfigStatus');
        registryConfigured = !!cfg.configured;

        const setStatus = (html) => {
            if (div) { div.style.display = 'block'; div.innerHTML = html; }
            if (configDiv) { configDiv.style.display = 'block'; configDiv.innerHTML = html; }
        };

        if (cfg.configured) {
            setStatus(
                '<p class="small text-success mb-0">' +
                '<i class="bi bi-check-circle-fill me-1"></i>Registry is operational</p>'
            );
            loadRegistryDomains();
        } else if (cfg.catalog && cfg.schema) {
            const msg = registryLocked
                ? 'Registry volume is set via Databricks App resource but not yet initialized. Click <strong>Initialize</strong> to set up the registry.'
                : 'Registry location set but not initialized yet. Click <strong>Initialize</strong> to create the volume.';
            setStatus(
                '<p class="small text-warning mb-0">' +
                '<i class="bi bi-exclamation-triangle-fill me-1"></i>Registry is not operational — ' + msg + '</p>'
            );
            const section = document.getElementById('registryDomainsSection');
            if (section) section.style.display = 'none';
        } else {
            setStatus(
                '<p class="small text-danger mb-0">' +
                '<i class="bi bi-x-circle-fill me-1"></i>Registry is not operational — no location set. ' +
                'Use <strong>Set up the registry</strong> above, or set <code>REGISTRY_CATALOG</code> / ' +
                '<code>REGISTRY_SCHEMA</code> (<code>.env</code> locally, <code>app.yaml</code> on deploy) and restart the app.</p>'
            );
            const section = document.getElementById('registryDomainsSection');
            if (section) section.style.display = 'none';
        }
    }

    // --- Helpers ---

    function _formatVersionDates(lastUpdate, lastBuild) {
        if (!lastUpdate && !lastBuild) return '';
        let html = '<div class="registry-version-dates text-muted">';
        if (lastUpdate) {
            html += '<div><i class="bi bi-pencil-square me-1"></i><span class="registry-date-label">Updated:</span> ' + escapeHtml(formatDateTime(lastUpdate)) + '</div>';
        }
        if (lastBuild) {
            html += '<div><i class="bi bi-hammer me-1"></i><span class="registry-date-label">Built:</span> ' + escapeHtml(formatDateTime(lastBuild)) + '</div>';
        }
        html += '</div>';
        return html;
    }

    // --- Lifecycle status helpers ---

    // Color map: DRAFT = amber/secondary, IN-REVIEW = blue/info,
    // PUBLISHED = green/success (Bootstrap ``badge bg-*-subtle``).
    const STATUS_BADGE = {
        'DRAFT': { cls: 'bg-warning-subtle text-dark border-warning', icon: 'pencil', label: 'Draft' },
        'IN-REVIEW': { cls: 'bg-info-subtle text-dark border-info', icon: 'eye', label: 'In Review' },
        'PUBLISHED': { cls: 'bg-success-subtle text-dark border-success', icon: 'broadcast', label: 'Published' }
    };

    function statusBadge(status) {
        const s = (status || 'DRAFT').toUpperCase();
        const cfg = STATUS_BADGE[s] || STATUS_BADGE['DRAFT'];
        return '<span class="badge ' + cfg.cls + ' border" style="font-size:.65rem;" ' +
            'title="Lifecycle status: ' + escapeHtml(cfg.label) + '">' +
            '<i class="bi bi-' + cfg.icon + ' me-1"></i>' + escapeHtml(cfg.label) + '</span>';
    }

    // Lifecycle/workflow actions are NOT surfaced here. The Browse view is
    // read-only with respect to the review workflow: each version exposes a
    // "Validate" button that loads the version (if needed) and jumps to the
    // Context → Validation workspace, the single place to drive the workflow.

    // --- Registry domain list ---

    const DOMAINS_CACHE_TTL_MS = 15000;
    let domainsLoadPromise = null;
    let domainsLoadedAt = 0;
    // Rows of the last Browse list: the ecosystem canvas reads the versions of a
    // context from here (no extra request).
    let registryDomainRows = [];

    function _setHomeContextsTileCount(count) {
        const el = document.getElementById('homeCountContexts');
        if (!el) return;
        el.textContent = (count === null || count === undefined) ? '\u2014' : String(count);
    }

    function loadRegistryDomains(force = false) {
        const cacheIsFresh = Date.now() - domainsLoadedAt < DOMAINS_CACHE_TTL_MS;
        if (!force && cacheIsFresh) return Promise.resolve();
        if (domainsLoadPromise) return domainsLoadPromise;

        domainsLoadPromise = _loadRegistryDomains()
            .finally(() => { domainsLoadPromise = null; });
        return domainsLoadPromise;
    }
    window.loadRegistryDomains = loadRegistryDomains;
    // Re-read /settings/registry after the first-run setup (settings-registry-configuration.js).
    window.reloadRegistryConfig = loadRegistryConfig;

    async function _loadRegistryDomains() {
        const section = document.getElementById('registryDomainsSection');
        const listDiv = document.getElementById('registryDomainsList');
        if (!section || !listDiv) return;

        section.style.display = 'flex';
        listDiv.innerHTML = '<div class="text-center text-muted small py-3">' +
            '<span class="spinner-border spinner-border-sm me-1"></span> Loading contexts...</div>';

        try {
            const [data, vsData] = await Promise.all([
                fetch('/settings/registry/domains', { credentials: 'same-origin' }).then(r => r.json()),
                fetchOnce('/domain/version-status')
            ]);
            const currentFolder = (vsData.success && (vsData.domain_folder || vsData.project_folder))
                ? (vsData.domain_folder || vsData.project_folder) : null;
            const currentVersion = (vsData.success && vsData.version) ? vsData.version : null;

            if (!data.success) {
                listDiv.innerHTML = '<div class="text-muted small py-3"><i class="bi bi-exclamation-triangle text-warning me-1"></i> ' +
                    (data.message || 'Could not load contexts') + '</div>';
                _setHomeContextsTileCount(null);
                return;
            }

            domainsLoadedAt = Date.now();
            registryGithubEnabled = !!data.github_enabled;
            const rows = data.domains || data.projects || [];
            registryDomainRows = rows;
            _setHomeContextsTileCount(rows.length);
            if (!rows.length) {
                listDiv.innerHTML = '<div class="text-muted small py-3 text-center">' +
                    '<i class="bi bi-folder"></i> No contexts in registry yet</div>';
                return;
            }

            const backendLabels = {
                lakebase: 'Lakebase',
                databricks: 'Lakehouse',
                neo4j: 'Neo4j',
            };
            const backendIconClasses = {
                lakebase: 'ob-icon-postgresql',
                databricks: 'ob-icon-lakehouse',
                neo4j: 'ob-icon-neo4j',
            };
            const versionDeleteControls = [];
            let html = '<div class="table-responsive registry-domain-table-wrapper">' +
                '<table class="table table-hover align-middle ob-runs-table ob-runs-table--sticky registry-domain-table">' +
                '<thead><tr>' +
                    // Widths stay: .registry-domain-table is table-layout: fixed (config.css).
                    '<th style="width:18%;">Name</th>' +
                    '<th style="width:26%;">URI</th>' +
                    '<th style="width:8rem;">Backend</th>' +
                    '<th>Description</th>' +
                    '<th class="text-center" style="width:5rem;">Versions</th>' +
                    '<th class="text-end" style="width:5.5rem;"></th>' +
                '</tr></thead><tbody>';

            rows.forEach((d, idx) => {
                const desc = d.description
                    ? escapeHtml(d.description)
                    : '<span class="fst-italic text-muted">—</span>';
                const uri = d.base_uri
                    ? '<span class="font-monospace small">' + escapeHtml(d.base_uri) + '</span>'
                    : '<span class="fst-italic text-muted">—</span>';
                const backendKey = (d.graph_backend || 'lakebase').toLowerCase();
                const backendIcon = backendIconClasses[backendKey] || 'ob-icon-postgresql';
                const backend = '<span class="badge bg-light text-dark border d-inline-flex align-items-center">' +
                    '<i class="ob-brand-icon ' + backendIcon + ' me-1" aria-hidden="true"></i>' +
                    escapeHtml(backendLabels[backendKey] || backendKey) + '</span>';
                const versions = d.versions || [];
                const vCount = versions.length;
                const hasVersions = vCount > 0;
                const publishedVer = versions.find(
                    v => typeof v === 'object' && (v.status || '').toUpperCase() === 'PUBLISHED'
                );
                const rowId = 'reg-versions-' + idx;
                const isCurrent = currentFolder && d.name === currentFolder;
                const nameLabel = escapeHtml(d.name) +
                    (isCurrent ? ' <span class="badge bg-primary-subtle text-primary border ms-1" style="font-size:0.65rem;">current</span>' : '');
                const cloneBtn = '<button type="button" class="btn btn-sm btn-outline-secondary border-0 registry-clone-btn" data-requires-app="admin" ' +
                          'data-domain="' + escapeHtml(d.name) + '" title="Clone this context into a new one">' +
                          '<i class="bi bi-files"></i></button>';
                const deleteBtn = isCurrent
                    ? '<button type="button" class="btn btn-sm border-0 text-muted" data-requires-app="admin" disabled title="Cannot delete the currently loaded domain">' +
                          '<i class="bi bi-trash"></i></button>'
                    : '<button type="button" class="btn btn-sm btn-outline-danger border-0 registry-delete-btn" data-requires-app="admin" ' +
                          'data-domain="' + escapeHtml(d.name) + '" title="Delete context and all versions">' +
                          '<i class="bi bi-trash"></i></button>';
                const versionsBadge = publishedVer
                    ? '<span class="badge bg-secondary">' + vCount + '</span> ' +
                      '<span class="badge bg-success-subtle text-dark border-success" style="font-size:0.65rem;" title="Published: v' + escapeHtml(publishedVer.version) + '">' +
                          '<i class="bi bi-broadcast"></i> v' + escapeHtml(publishedVer.version) +
                      '</span>'
                    : '<span class="badge bg-secondary">' + vCount + '</span>';
                html += '<tr class="registry-domain-row" data-target="' + rowId + '" style="cursor:pointer;">' +
                    '<td class="fw-semibold text-nowrap">' +
                        '<i class="bi bi-chevron-right me-1 text-muted registry-chevron" style="font-size:0.7rem;transition:transform 0.15s;"></i>' +
                        '<i class="bi bi-box me-1 text-primary"></i>' +
                        nameLabel +
                    '</td>' +
                    '<td class="text-muted text-truncate" title="' + escapeHtml(d.base_uri || '') + '">' + uri + '</td>' +
                    '<td class="text-nowrap">' + backend + '</td>' +
                    '<td class="text-muted text-truncate" title="' + escapeHtml(d.description || '') + '">' + desc + '</td>' +
                    '<td class="text-center">' + versionsBadge + '</td>' +
                    '<td class="text-end text-nowrap">' + cloneBtn + deleteBtn + '</td>' +
                '</tr>';
                if (hasVersions) {
                    html += '<tr id="' + rowId + '" class="registry-version-panel" style="display:none;">' +
                        '<td colspan="6" class="px-0 py-0">' +
                        '<div class="registry-version-list">';
                    d.versions.forEach(v => {
                        const ver = typeof v === 'object' ? v.version : v;
                        const status = (typeof v === 'object' && v.status ? v.status : 'DRAFT').toUpperCase();
                        const lastUpdate = (typeof v === 'object' && v.last_update) ? v.last_update : '';
                        const lastBuild = (typeof v === 'object' && v.last_build) ? v.last_build : '';
                        const isLoaded = currentFolder === d.name && currentVersion === ver;
                        const statusLabel = statusBadge(status);
                        const loadedLabel = isLoaded
                            ? '<span class="badge bg-primary-subtle text-primary border" style="font-size:.65rem;"><i class="bi bi-check-circle me-1"></i>Loaded</span>'
                            : '';
                        const datesHtml = _formatVersionDates(lastUpdate, lastBuild);
                        const reviewBtn = '<button type="button" class="btn btn-sm btn-outline-info registry-review-btn" ' +
                            'data-domain="' + escapeHtml(d.name) + '" data-version="' + escapeHtml(ver) + '" ' +
                            'data-loaded="' + (isLoaded ? '1' : '') + '" ' +
                            'title="Open this version in the Validation workspace to manage its review workflow">' +
                            '<i class="bi bi-ui-checks me-1"></i>Validate</button>';
                        const loadBtn = isLoaded
                            ? ''
                            : '<button type="button" class="btn btn-sm btn-outline-primary registry-load-version-btn" ' +
                                  'data-domain="' + escapeHtml(d.name) + '" data-version="' + escapeHtml(ver) + '" title="Load this version">' +
                                  '<i class="bi bi-box-arrow-in-down me-1"></i>Load</button>';
                        let deleteBtn = '';
                        if (typeof v === 'object' && v.delete_control_visible) {
                            const slotId = 'registry-version-delete-' + versionDeleteControls.length;
                            versionDeleteControls.push({ slotId, version: v, domainName: d.name });
                            deleteBtn = '<span id="' + slotId + '"></span>';
                        }
                        html += '<div class="registry-version-row d-flex align-items-center gap-2 px-4 py-2' + (isLoaded ? ' registry-version-loaded' : '') + '">' +
                            '<span class="badge ' + (isLoaded ? 'bg-primary' : 'bg-secondary') + ' registry-version-num">v' + escapeHtml(ver) + '</span>' +
                            '<div class="d-flex align-items-center gap-2">' + statusLabel + loadedLabel + '</div>' +
                            datesHtml +
                            '<span class="flex-grow-1"></span>' +
                            '<div class="d-flex align-items-center gap-1">' + reviewBtn + loadBtn + deleteBtn + '</div>' +
                        '</div>';
                    });
                    html += '</div></td></tr>';
                }
            });

            html += '</tbody></table></div>';
            listDiv.innerHTML = html;

            versionDeleteControls.forEach(({ slotId, version, domainName }) => {
                const slot = document.getElementById(slotId);
                const control = createRegistryVersionDeleteControl(version, domainName);
                if (slot && control) slot.replaceWith(control);
            });

            listDiv.querySelectorAll('.registry-domain-row').forEach(row => {
                row.addEventListener('click', (e) => {
                    if (e.target.closest('.registry-delete-btn, .registry-clone-btn')) return;
                    const target = document.getElementById(row.dataset.target);
                    if (!target) return;
                    const chevron = row.querySelector('.registry-chevron');
                    const isOpen = target.style.display !== 'none';
                    target.style.display = isOpen ? 'none' : '';
                    if (chevron) chevron.style.transform = isOpen ? '' : 'rotate(90deg)';
                });
            });

            listDiv.querySelectorAll('.registry-clone-btn').forEach(btn => {
                btn.addEventListener('click', (e) => {
                    e.stopPropagation();
                    const row = (registryDomainRows || []).find(r => r.name === btn.dataset.domain);
                    if (row && typeof cloneRegistryDomain === 'function') cloneRegistryDomain(row);
                });
            });

            listDiv.querySelectorAll('.registry-delete-btn').forEach(btn => {
                btn.addEventListener('click', (e) => {
                    e.stopPropagation();
                    deleteRegistryDomain(btn.dataset.domain);
                });
            });

            listDiv.querySelectorAll('.registry-delete-version-btn').forEach(btn => {
                btn.addEventListener('click', (e) => {
                    e.stopPropagation();
                    deleteRegistryVersion(
                        btn.dataset.domain,
                        btn.dataset.version,
                        loadRegistryDomains,
                        () => { invalidateRegistryBridges(); },
                        btn.dataset.deletesDomain === '1'
                    );
                });
            });

            // Admin-only visibility is now handled by the [data-requires-app="admin"]
            // gate in permissions.css (no JS toggle required).

            listDiv.querySelectorAll('.registry-load-version-btn').forEach(btn => {
                btn.addEventListener('click', (e) => {
                    e.stopPropagation();
                    loadRegistryDomainVersion(btn.dataset.domain, btn.dataset.version);
                });
            });

            listDiv.querySelectorAll('.registry-review-btn').forEach(btn => {
                btn.addEventListener('click', (e) => {
                    e.stopPropagation();
                    openVersionInValidation(
                        btn.dataset.domain, btn.dataset.version, btn.dataset.loaded === '1'
                    );
                });
            });

        } catch (e) {
            console.error('Error loading registry contexts:', e);
            listDiv.innerHTML = '<div class="text-danger small py-3">' +
                '<i class="bi bi-x-circle me-1"></i> Error loading domains</div>';
            _setHomeContextsTileCount(null);
        }
    }

    async function loadRegistryDomainVersion(domainName, version) {
        const confirmed = await showConfirmDialog({
            title: 'Load Context',
            messageHtml: 'Load <strong>' + escapeHtml(domainName) + '</strong> version <strong>v' + escapeHtml(version) + '</strong>? Any unsaved changes to the current context will be lost.',
            confirmText: 'Load',
            confirmClass: 'btn-primary',
            icon: 'box-arrow-in-down'
        });
        if (!confirmed) return;

        try {
            if (typeof showDomainLoading === 'function') {
                showDomainLoading('Loading ' + domainName + '…');
            }
            showNotification('Loading ' + domainName + ' v' + version + '…', 'info', 5000);
            const resp = await fetch('/domain/load-from-uc', {
                method: 'POST',
                credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ domain: domainName, version: version })
            });
            const data = await resp.json();
            if (data.success) {
                showNotification(data.message || 'Context loaded!', 'success');
                if (typeof fetchCachedInvalidate === 'function') fetchCachedInvalidate('/navbar/state');
                if (typeof rememberLoadedDomainOrClear === 'function') {
                    rememberLoadedDomainOrClear(data);
                } else if (typeof clearRememberedDomainInfo === 'function') {
                    clearRememberedDomainInfo();
                }
                // Overlay persists via sessionStorage until chrome paints.
                if (typeof navigateToDomainGeneral === 'function') {
                    navigateToDomainGeneral();
                } else {
                    window.location.href = '/domain/?section=home';
                }
            } else {
                if (typeof hideDomainLoading === 'function') hideDomainLoading();
                showNotification('Error: ' + (data.message || 'Failed to load context'), 'error');
            }
        } catch (e) {
            if (typeof hideDomainLoading === 'function') hideDomainLoading();
            showNotification('Error loading context: ' + e.message, 'error');
        }
    }

    // Jump to the Context → Validation workspace for a registry version,
    // loading it from Unity Catalog first when it is not already current.
    async function openVersionInValidation(domainName, version, alreadyLoaded) {
        if (alreadyLoaded) {
            if (typeof showDomainLoading === 'function') {
                showDomainLoading('Opening validation…');
            }
            window.location.href = '/domain/?section=review';
            return;
        }
        const confirmed = await showConfirmDialog({
            title: 'Open in Validation',
            messageHtml: 'Load <strong>' + escapeHtml(domainName) + '</strong> version <strong>v' +
                escapeHtml(version) + '</strong> and open its Validation workspace? ' +
                'Any unsaved changes to the current context will be lost.',
            confirmText: 'Open',
            confirmClass: 'btn-info',
            icon: 'ui-checks'
        });
        if (!confirmed) return;

        try {
            if (typeof showDomainLoading === 'function') {
                showDomainLoading('Opening ' + domainName + '…');
            }
            showNotification('Opening ' + domainName + ' v' + version + '…', 'info', 5000);
            const resp = await fetch('/domain/load-from-uc', {
                method: 'POST',
                credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ domain: domainName, version: version })
            });
            const data = await resp.json();
            if (resp.ok && data.success) {
                if (typeof fetchCachedInvalidate === 'function') fetchCachedInvalidate('/navbar/state');
                if (typeof rememberLoadedDomainOrClear === 'function') {
                    rememberLoadedDomainOrClear(data);
                } else if (typeof clearRememberedDomainInfo === 'function') {
                    clearRememberedDomainInfo();
                }
                window.location.href = '/domain/?section=review';
            } else {
                if (typeof hideDomainLoading === 'function') hideDomainLoading();
                showNotification('Error: ' + (data.message || 'Failed to load context'), 'error');
            }
        } catch (e) {
            if (typeof hideDomainLoading === 'function') hideDomainLoading();
            showNotification('Error loading context: ' + e.message, 'error');
        }
    }

    /** Bind the Contexts popup: list actions, Export / Import (shared partial). */
    function initRegistryModal() {
        document.getElementById('btnRefreshDomains')?.addEventListener('click', () => loadRegistryDomains(true));

        // =====================================================================
        //  OBX EXPORT / IMPORT
        // =====================================================================

        document.getElementById('btnExportDomains')?.addEventListener('click', openExportObxModal);
        document.getElementById('btnImportDomains')?.addEventListener('click', openImportObxModal);

        async function openExportObxModal() {
            const tbody = document.getElementById('exportObxTableBody');
            const modalEl = document.getElementById('exportObxModal');
            if (!tbody || !modalEl) return;

            tbody.innerHTML = '<tr><td colspan="5" class="text-center text-muted small py-3">' +
                '<span class="spinner-border spinner-border-sm me-1"></span> Loading…</td></tr>';
            showStackedModal(modalEl);

            try {
                const resp = await fetch('/settings/registry/domains', { credentials: 'same-origin' });
                const data = await resp.json();
                if (!data.success) {
                    tbody.innerHTML = '<tr><td colspan="5" class="text-danger small py-3">' +
                        escapeHtml(data.message || 'Could not load contexts') + '</td></tr>';
                    return;
                }
                const rows = data.domains || [];
                if (!rows.length) {
                    tbody.innerHTML = '<tr><td colspan="5" class="text-muted small py-3 text-center">' +
                        'No contexts in registry yet</td></tr>';
                    return;
                }
                tbody.innerHTML = rows.map((d, idx) => {
                    const versions = (d.versions || []).map(v => typeof v === 'object' ? v.version : v);
                    const verBadges = versions.length
                        ? versions.slice(0, 4).map(v => '<span class="badge bg-secondary me-1">v' + escapeHtml(v) + '</span>').join('')
                            + (versions.length > 4 ? '<span class="text-muted small">+' + (versions.length - 4) + '</span>' : '')
                        : '<span class="text-muted small fst-italic">none</span>';
                    const versionCheckboxes = versions.map(v =>
                        '<label class="form-check form-check-inline">' +
                            '<input type="checkbox" class="form-check-input export-obx-version" data-version="' + escapeHtml(v) + '">' +
                            '<span class="form-check-label small">v' + escapeHtml(v) + '</span>' +
                        '</label>'
                    ).join('');
                    return '<tr class="export-obx-row" data-domain="' + escapeHtml(d.name) + '">' +
                        '<td class="text-center"><input type="checkbox" class="form-check-input export-obx-pick" checked></td>' +
                        '<td class="fw-semibold"><i class="bi bi-box me-1 text-primary"></i>' + escapeHtml(d.name) + '</td>' +
                        '<td class="text-center" data-sort="' + versions.length + '">' + verBadges + '</td>' +
                        '<td>' +
                            '<select class="form-select form-select-sm export-obx-mode">' +
                                '<option value="latest" selected>Latest only</option>' +
                                '<option value="active">Active (MCP)</option>' +
                                '<option value="all">All versions</option>' +
                                '<option value="selected">Choose…</option>' +
                            '</select>' +
                        '</td>' +
                        '<td class="export-obx-versions-cell" style="display:none;">' + versionCheckboxes + '</td>' +
                    '</tr>';
                }).join('');

                tbody.querySelectorAll('.export-obx-mode').forEach(sel => {
                    sel.addEventListener('change', () => {
                        const cell = sel.closest('tr')?.querySelector('.export-obx-versions-cell');
                        if (cell) cell.style.display = sel.value === 'selected' ? '' : 'none';
                    });
                });

                const selectAll = document.getElementById('exportObxSelectAll');
                if (selectAll) {
                    selectAll.checked = true;
                    selectAll.onchange = () => {
                        tbody.querySelectorAll('.export-obx-pick').forEach(cb => { cb.checked = selectAll.checked; });
                    };
                }
            } catch (e) {
                tbody.innerHTML = '<tr><td colspan="5" class="text-danger small py-3">' +
                    escapeHtml(e.message || 'Network error') + '</td></tr>';
            }
        }

        document.getElementById('btnExportObxConfirm')?.addEventListener('click', async () => {
            const tbody = document.getElementById('exportObxTableBody');
            if (!tbody) return;
            const rows = Array.from(tbody.querySelectorAll('.export-obx-row'));
            const selected = [];
            rows.forEach(row => {
                const pick = row.querySelector('.export-obx-pick');
                if (!pick || !pick.checked) return;
                const name = row.dataset.domain;
                const mode = row.querySelector('.export-obx-mode')?.value || 'latest';
                const entry = { name, mode };
                if (mode === 'selected') {
                    entry.versions = Array.from(row.querySelectorAll('.export-obx-version'))
                        .filter(cb => cb.checked)
                        .map(cb => cb.dataset.version);
                    if (!entry.versions.length) return;
                }
                selected.push(entry);
            });

            if (!selected.length) {
                showNotification('Pick at least one context to export', 'warning');
                return;
            }

            const btn = document.getElementById('btnExportObxConfirm');
            const originalHtml = btn.innerHTML;
            btn.disabled = true;
            btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Exporting…';

            try {
                const resp = await fetch('/settings/registry/export', {
                    method: 'POST',
                    credentials: 'same-origin',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ domains: selected })
                });
                if (!resp.ok) {
                    let msg = 'Export failed (' + resp.status + ')';
                    try { const j = await resp.json(); msg = j.message || msg; } catch (_) {}
                    showNotification(msg, 'error');
                    return;
                }
                const blob = await resp.blob();
                const dispo = resp.headers.get('Content-Disposition') || '';
                const m = dispo.match(/filename="([^"]+)"/);
                const filename = m ? m[1] : ('ontobricks-' + new Date().toISOString().slice(0, 10) + '.obx');
                const url = URL.createObjectURL(blob);
                const a = document.createElement('a');
                a.href = url;
                a.download = filename;
                document.body.appendChild(a);
                a.click();
                a.remove();
                URL.revokeObjectURL(url);
                showNotification('Exported ' + selected.length + ' context(s) to ' + filename, 'success');
                bootstrap.Modal.getInstance(document.getElementById('exportObxModal'))?.hide();
            } catch (e) {
                showNotification('Export error: ' + e.message, 'error');
            } finally {
                btn.disabled = false;
                btn.innerHTML = originalHtml;
            }
        });

        const IMPORT_NAME_PATTERN = /^[A-Z][A-Za-z0-9]{0,63}$/;

        function sanitizeImportFolder(name) {
            return name.trim().toLowerCase().replace(/[ -]/g, '_').replace(/[^a-z0-9_]/g, '') ||
                'untitled_domain';
        }

        function syncImportActionControls(row) {
            const input = row.querySelector('.import-obx-name');
            const conflictActions = row.querySelector('.import-obx-conflict-actions');
            const createAction = row.querySelector('.import-obx-create-action');
            const targetsExisting = row.dataset.exists === '1' &&
                sanitizeImportFolder(input?.value || '') === row.dataset.name;
            conflictActions?.classList.toggle('d-none', !targetsExisting);
            createAction?.classList.toggle('d-none', targetsExisting);
        }

        function syncImportPickState() {
            const rows = document.querySelectorAll('#importObxTableBody .import-obx-row');
            const selectAll = document.getElementById('importObxSelectAll');
            const btn = document.getElementById('btnImportObxConfirm');
            let checkedCount = 0;
            rows.forEach(row => {
                const picked = !!row.querySelector('.import-obx-pick')?.checked;
                if (picked) checkedCount += 1;
                row.classList.toggle('table-secondary', !picked);
                row.querySelectorAll('.import-obx-name, input[type="radio"]').forEach(el => {
                    el.disabled = !picked;
                });
            });
            if (selectAll) {
                selectAll.checked = rows.length > 0 && checkedCount === rows.length;
                selectAll.indeterminate = checkedCount > 0 && checkedCount < rows.length;
            }
            if (btn) btn.disabled = checkedCount === 0;
        }

        // The file being imported: either the picked .obx or one rebuilt from GitHub.
        let pendingImportFile = null;
        let pendingImportFromGithub = false;

        function openImportObxModal() {
            const modalEl = document.getElementById('importObxModal');
            if (!modalEl) return;
            pendingImportFile = null;
            pendingImportFromGithub = false;
            document.getElementById('importObxStep1').classList.remove('d-none');
            document.getElementById('importObxStep2').classList.add('d-none');
            document.getElementById('importObxFile').value = '';
            document.getElementById('importObxPreviewError').classList.add('d-none');
            document.getElementById('importObxPreviewBusy')?.classList.add('d-none');
            document.getElementById('btnImportObxConfirm').classList.add('d-none');
            document.getElementById('btnImportObxConfirm').disabled = false;
            const selectAll = document.getElementById('importObxSelectAll');
            if (selectAll) {
                selectAll.checked = true;
                selectAll.indeterminate = false;
            }
            showStackedModal(modalEl);
        }

        document.getElementById('importObxFile')?.addEventListener('change', (e) => {
            const file = e.target.files?.[0];
            if (file) previewImportFile(file);
        });

        document.getElementById('btnImportFromGithub')?.addEventListener('click', async (e) => {
            const btn = e.currentTarget;
            const errEl = document.getElementById('importObxPreviewError');
            const busyEl = document.getElementById('importObxPreviewBusy');
            errEl.classList.add('d-none');
            btn.disabled = true;
            busyEl?.classList.remove('d-none');
            const ac = new AbortController();
            const timer = setTimeout(() => ac.abort(), 60000);
            try {
                const resp = await fetch('/settings/github/obx', {
                    credentials: 'same-origin',
                    signal: ac.signal
                });
                const data = await resp.json();
                if (!resp.ok || data.success === false) {
                    errEl.textContent = data.message || 'Could not read the GitHub repository';
                    errEl.classList.remove('d-none');
                    if (typeof showNotification === 'function') {
                        showNotification(errEl.textContent, 'error');
                    }
                    return;
                }
                pendingImportFile = null;
                pendingImportFromGithub = true;
                renderImportObxPreview(data);
            } catch (err) {
                const timedOut = err && err.name === 'AbortError';
                errEl.textContent = timedOut
                    ? 'GitHub import timed out. Try again, or use Sync all in Settings → GitHub first.'
                    : ('Network error: ' + err.message);
                errEl.classList.remove('d-none');
                if (typeof showNotification === 'function') {
                    showNotification(errEl.textContent, 'error');
                }
            } finally {
                clearTimeout(timer);
                busyEl?.classList.add('d-none');
                btn.disabled = false;
            }
        });

        async function previewImportFile(file) {
            const errEl = document.getElementById('importObxPreviewError');
            const busyEl = document.getElementById('importObxPreviewBusy');
            const input = document.getElementById('importObxFile');
            errEl.classList.add('d-none');
            busyEl?.classList.remove('d-none');
            input.disabled = true;
            try {
                const form = new FormData();
                form.append('file', file);
                const resp = await fetch('/settings/registry/import/preview', {
                    method: 'POST',
                    credentials: 'same-origin',
                    body: form
                });
                const data = await resp.json();
                if (!resp.ok || !data.success) {
                    errEl.textContent = data.message || 'Could not read the .obx file';
                    errEl.classList.remove('d-none');
                    return;
                }
                pendingImportFile = file;
                renderImportObxPreview(data);
            } catch (err) {
                errEl.textContent = 'Network error: ' + err.message;
                errEl.classList.remove('d-none');
            } finally {
                busyEl?.classList.add('d-none');
                input.disabled = false;
            }
        }

        function renderImportObxPreview(data) {
            document.getElementById('importObxStep1').classList.add('d-none');
            document.getElementById('importObxStep2').classList.remove('d-none');
            const obxConfirmBtn = document.getElementById('btnImportObxConfirm');
            obxConfirmBtn.classList.remove('d-none');

            const meta = document.getElementById('importObxMeta');
            meta.innerHTML =
                '<i class="bi bi-info-circle me-1"></i> ' +
                'Format version: <strong>' + escapeHtml(String(data.format_version || '?')) + '</strong> · ' +
                'Produced by OntoBricks <strong>' + escapeHtml(data.ontobricks_version || '?') + '</strong>' +
                (data.exported_at ? ' · Exported ' + escapeHtml(data.exported_at) : '') +
                (data.exported_by ? ' by <code>' + escapeHtml(data.exported_by) + '</code>' : '');

            const tbody = document.getElementById('importObxTableBody');
            tbody.innerHTML = (data.domains || []).map((d, idx) => {
                const versionBadges = (d.incoming_versions || []).map(v => {
                    const conflict = (d.conflicting_versions || []).includes(v);
                    const title = conflict
                        ? ' title="Exists locally — will be skipped"'
                        : ' title="Will be written"';
                    return '<span class="badge ' + (conflict ? 'bg-warning text-dark' : 'bg-secondary') +
                        ' me-1"' + title + '>v' + escapeHtml(v) + '</span>';
                }).join('');
                const statusCell = d.exists
                    ? '<span class="ob-run-status"><i class="bi bi-exclamation-triangle-fill text-warning" aria-hidden="true"></i>Exists</span>'
                    : '<span class="ob-run-status is-success"><i class="bi bi-plus-circle-fill" aria-hidden="true"></i>New</span>';
                const importName = d.exists
                    ? (d.suggested_new_name || d.display_name || d.name)
                    : (d.display_name || d.name);
                const actionControls = d.exists
                    ? '<div class="btn-group btn-group-sm import-obx-conflict-actions" role="group">' +
                          actionRadio(idx, 'skip', 'Skip', true, false) +
                          actionRadio(idx, 'add_missing', 'Add missing versions', false, false) +
                      '</div>' +
                      '<span class="small text-muted import-obx-create-action d-none">' +
                          '<i class="bi bi-plus-circle me-1"></i>Create new</span>'
                    : '<span class="small text-muted import-obx-create-action">' +
                          '<i class="bi bi-plus-circle me-1"></i>Create new</span>';
                return '<tr class="import-obx-row" data-name="' + escapeHtml(d.name) + '" data-exists="' + (d.exists ? '1' : '0') + '">' +
                    '<td class="text-center"><input type="checkbox" class="form-check-input import-obx-pick" checked aria-label="Import this domain"></td>' +
                    '<td><i class="bi bi-box me-1 text-primary"></i>' + escapeHtml(d.name) +
                        (d.original_name && d.original_name !== d.name
                            ? '<div class="small text-muted">from <code>' + escapeHtml(d.original_name) + '</code></div>'
                            : '') +
                    '</td>' +
                    '<td>' +
                        '<input type="text" class="form-control form-control-sm import-obx-name" ' +
                            'value="' + escapeHtml(importName) + '" required maxlength="64" ' +
                            'pattern="[A-Z][A-Za-z0-9]*" autocomplete="off" spellcheck="false" ' +
                            'aria-label="Imported context name">' +
                        '<div class="invalid-feedback">Use a unique CamelCase alphanumeric name.</div>' +
                    '</td>' +
                    '<td data-sort="' + (d.incoming_versions || []).length + '">' + versionBadges + '</td>' +
                    '<td>' + statusCell + '</td>' +
                    '<td>' + actionControls + '</td>' +
                '</tr>';
            }).join('');

            tbody.querySelectorAll('.import-obx-row').forEach(row => {
                const input = row.querySelector('.import-obx-name');
                input?.addEventListener('input', () => {
                    input.classList.remove('is-invalid');
                    syncImportActionControls(row);
                });
                row.querySelector('.import-obx-pick')?.addEventListener('change', syncImportPickState);
                syncImportActionControls(row);
            });

            const selectAll = document.getElementById('importObxSelectAll');
            if (selectAll) {
                selectAll.checked = true;
                selectAll.indeterminate = false;
                selectAll.onchange = () => {
                    tbody.querySelectorAll('.import-obx-pick').forEach(cb => {
                        cb.checked = selectAll.checked;
                    });
                    syncImportPickState();
                };
            }
            syncImportPickState();
        }

        function actionRadio(rowIdx, value, label, checked, disabled) {
            const id = 'obx-action-' + rowIdx + '-' + value;
            const outline = value === 'add_missing' ? 'primary' : 'secondary';
            return '<input type="radio" class="btn-check" name="obx-action-' + rowIdx + '" ' +
                        'id="' + id + '" value="' + value + '" ' +
                        (checked ? 'checked' : '') + ' ' + (disabled ? 'disabled' : '') + '>' +
                    '<label class="btn btn-outline-' + outline +
                        '" for="' + id + '">' + escapeHtml(label) + '</label>';
        }

        document.getElementById('btnImportObxConfirm')?.addEventListener('click', async () => {
            const file = pendingImportFile;
            if (!file && !pendingImportFromGithub) {
                showNotification('Pick a .obx file first', 'warning');
                return;
            }

            const decisions = [];
            const targetFolders = new Set();
            let namesValid = true;
            document.querySelectorAll('#importObxTableBody .import-obx-row').forEach(row => {
                const sourceFolder = row.dataset.name;
                if (!row.querySelector('.import-obx-pick')?.checked) {
                    decisions.push({ name: sourceFolder, action: 'skip' });
                    return;
                }
                const nameInput = row.querySelector('.import-obx-name');
                const importName = nameInput?.value.trim() || '';
                const targetFolder = sanitizeImportFolder(importName);
                const duplicate = targetFolders.has(targetFolder);
                const valid = IMPORT_NAME_PATTERN.test(importName) && !duplicate;

                nameInput?.classList.toggle('is-invalid', !valid);
                if (!valid) {
                    namesValid = false;
                    return;
                }
                targetFolders.add(targetFolder);

                if (sourceFolder !== targetFolder) {
                    decisions.push({
                        name: sourceFolder,
                        action: 'rename',
                        new_name: importName
                    });
                } else if (row.dataset.exists === '1') {
                    const chosen = row.querySelector('input[type="radio"]:checked')?.value || 'skip';
                    decisions.push({
                        name: sourceFolder,
                        action: chosen === 'skip' ? 'skip' : 'add_missing'
                    });
                } else {
                    decisions.push({ name: sourceFolder, action: 'add_missing' });
                }
            });

            const selectedCount = document.querySelectorAll(
                '#importObxTableBody .import-obx-pick:checked'
            ).length;
            if (!selectedCount) {
                showNotification('Pick at least one context to import', 'warning');
                return;
            }

            if (!namesValid) {
                showNotification(
                    'Use a unique CamelCase alphanumeric name for every imported context',
                    'warning'
                );
                document.querySelector('#importObxTableBody .import-obx-name.is-invalid')?.focus();
                return;
            }

            const addMissing = decisions.filter(d =>
                d.action === 'overwrite' || d.action === 'add_missing'
            ).length;
            if (addMissing > 0) {
                const ok = await showConfirmDialog({
                    title: 'Confirm import',
                    message:
                        'Existing versions will be left unchanged. Only missing ' +
                        'versions will be added (' + addMissing + ' context(s)).',
                    confirmText: 'Import',
                    confirmClass: 'btn-primary',
                    icon: 'info-circle'
                });
                if (!ok) return;
            }

            const btn = document.getElementById('btnImportObxConfirm');
            const originalHtml = btn.innerHTML;
            btn.disabled = true;
            btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Importing…';

            try {
                const form = new FormData();
                if (pendingImportFromGithub) {
                    form.append('from_github', '1');
                } else {
                    form.append('file', file);
                }
                form.append('decisions', JSON.stringify(decisions));
                const resp = await fetch('/settings/registry/import', {
                    method: 'POST',
                    credentials: 'same-origin',
                    body: form
                });
                const data = await resp.json();
                if (!resp.ok || !data.success) {
                    showNotification(data.message || 'Import failed', 'error');
                    return;
                }
                let successMsg = data.message || 'Import complete';
                const skippedBits = (data.domains || [])
                    .filter(d => (d.skipped_versions || []).length)
                    .map(d => d.name + ' v' + d.skipped_versions.join(', v'));
                if (skippedBits.length) {
                    successMsg += ' — skipped existing: ' + skippedBits.join('; ');
                }
                showNotification(successMsg, 'success');
                if (data.errors && data.errors.length) {
                    console.warn('OBX import warnings:', data.errors);
                }
                bootstrap.Modal.getInstance(document.getElementById('importObxModal'))?.hide();
                invalidateRegistryBridges();
                loadRegistryDomains(true);
            } catch (e) {
                showNotification('Import error: ' + e.message, 'error');
            } finally {
                btn.disabled = false;
                btn.innerHTML = originalHtml;
            }
        });

    }
    window.initRegistryModal = initRegistryModal;
    if (document.getElementById('homeRegistryModal')) initRegistryModal();
    // =====================================================================
    //  BRIDGES
    // =====================================================================

    const D3_CDN = 'https://d3js.org/d3.v7.min.js';
    const BRIDGES_VIEW_KEY = 'ontobricks-bridges-view';
    const BRIDGES_HEIGHT_KEY = 'ontobricks-bridges-height';
    const BRIDGES_MIN_HEIGHT = 320;
    const BRIDGES_KEY_STEP = 32;
    const VIRTUAL_COLOR = 'var(--bs-success, #198754)';
    // Context named by a link but absent from the registry.
    const MISSING_CONTEXT_COLOR = 'var(--bs-danger, #dc3545)';
    // Graph backend badge on each context (same brand icons as the Browse table).
    const BACKEND_BADGES = {
        lakebase: { icon: '/static/global/img/lakebase-icon.svg', label: 'Lakebase' },
        databricks: { icon: '/static/global/img/lakehouse-icon.png', label: 'Lakehouse' },
        neo4j: { icon: '/static/global/img/neo4j-icon.svg', label: 'Neo4j' },
        none: { icon: null, label: 'No backend (ontology only)' },
    };
    const NODE_PALETTE = [
        '#4e79a7', '#f28e2b', '#e15759', '#76b7b2', '#59a14f',
        '#edc948', '#b07aa1', '#ff9da7', '#9c755f', '#bab0ac'
    ];

    let bridgesLoaded = false;
    let bridgesData = null;
    let bridgesGraphModel = null;
    let bridgesLastSize = '';
    let bridgesLoadPromise = null;
    // D3 zoom of the drawn canvas, for the wide-screen zoom buttons.
    let bridgesZoomCtl = null;

    function invalidateRegistryBridges() {
        bridgesLoaded = false;
        bridgesData = null;
        bridgesGraphModel = null;
        // The canvas is always on Home (no tab to reopen), so refresh it now;
        // an in-flight load predates the change, so reload once it settles.
        if (!document.getElementById('bridgesGraph')) return;
        if (bridgesLoadPromise) {
            bridgesLoadPromise.finally(() => loadRegistryBridges(true));
        } else {
            loadRegistryBridges(true);
        }
    }
    window.invalidateRegistryBridges = invalidateRegistryBridges;

    /** Spinner shown from the request until the canvas (or a message) is ready. */
    function _setBridgesLoading(on) {
        const el = document.getElementById('bridgesLoading');
        if (el) el.style.display = on ? '' : 'none';
    }

    function _ensureD3() {
        if (typeof d3 !== 'undefined') return Promise.resolve();
        return new Promise((resolve, reject) => {
            const s = document.createElement('script');
            s.src = D3_CDN;
            s.onload = resolve;
            s.onerror = () => reject(new Error('Failed to load D3.js'));
            document.head.appendChild(s);
        });
    }

    // --- View toggle ---

    function _getBridgesView() {
        try { return sessionStorage.getItem(BRIDGES_VIEW_KEY) || 'graph'; } catch (_) { return 'graph'; }
    }

    function _setBridgesView(v) {
        try { sessionStorage.setItem(BRIDGES_VIEW_KEY, v); } catch (_) { /* ignore */ }
    }

    function _applyBridgesView(view) {
        const graphC = document.getElementById('bridgesGraphContainer');
        const tableC = document.getElementById('bridgesContent');
        const toggle = document.getElementById('bridgesViewToggle');
        if (!graphC || !tableC) return;

        if (view === 'graph') {
            graphC.style.display = '';
            tableC.style.display = 'none';
        } else {
            graphC.style.display = 'none';
            tableC.style.display = '';
        }
        if (toggle) {
            toggle.querySelectorAll('[data-view]').forEach(btn => {
                btn.classList.toggle('active', btn.dataset.view === view);
            });
        }
        _setBridgesView(view);
    }

    document.getElementById('bridgesViewToggle')?.addEventListener('click', (e) => {
        const btn = e.target.closest('[data-view]');
        if (!btn) return;
        const view = btn.dataset.view;
        _applyBridgesView(view);
        // Re-render after layout so the canvas gets real dimensions (the
        // graph pane is hidden while the Table view is active).
        if (view === 'graph' && bridgesGraphModel) {
            requestAnimationFrame(() => {
                requestAnimationFrame(() => {
                    _renderBridgesGraph(bridgesGraphModel);
                });
            });
        }
    });

    // --- Bridges load trigger ---

    document.addEventListener('sidebarSectionChanged', (e) => {
        const section = e.detail?.section;
        // Reuse a recent domain list when navigating back to Browse. The
        // short TTL avoids duplicate tab-switch requests while still
        // refreshing data that may have changed in another tab or after a
        // build. Skip requests while the registry is still being configured;
        // the initial loadRegistryConfig call primes the list when ready.
        if (section === 'domains' && registryConfigured) {
            loadRegistryDomains();
        }
    });

    // Home: prefetch Contexts first (ungated by /settings/registry) so the
    // popup is warm before click; defer Bridges until domains settle so the
    // heavy bridges call does not starve the Contexts table. The Bridges
    // canvas sits under the tiles, so its spinner shows in the meantime.
    if (document.getElementById('homeCountContexts')) {
        Promise.resolve(loadRegistryDomains()).finally(() => loadRegistryBridges());
    }

    document.getElementById('btnRefreshBridges')?.addEventListener('click', () => {
        loadRegistryBridges(true);
    });

    // --- Canvas height: drag / keyboard handle, remembered for the session ---

    function _bridgesContainer() {
        return document.getElementById('bridgesGraphContainer');
    }

    function _syncBridgesHandle(height) {
        const handle = document.getElementById('bridgesResizeHandle');
        if (!handle) return;
        handle.setAttribute('aria-valuemin', String(BRIDGES_MIN_HEIGHT));
        handle.setAttribute('aria-valuemax', String(_bridgesMaxHeight()));
        handle.setAttribute('aria-valuenow', String(Math.round(height)));
    }

    function _bridgesMaxHeight() {
        return Math.max(BRIDGES_MIN_HEIGHT, Math.round(window.innerHeight * 0.9));
    }

    function _setBridgesHeight(px, persist) {
        const container = _bridgesContainer();
        if (!container) return 0;
        const h = Math.min(_bridgesMaxHeight(), Math.max(BRIDGES_MIN_HEIGHT, Math.round(px)));
        container.style.height = h + 'px';
        _syncBridgesHandle(h);
        if (persist) {
            try { sessionStorage.setItem(BRIDGES_HEIGHT_KEY, String(h)); } catch (_) { /* ignore */ }
        }
        return h;
    }

    (function restoreBridgesHeight() {
        let saved = NaN;
        try { saved = parseInt(sessionStorage.getItem(BRIDGES_HEIGHT_KEY), 10); } catch (_) { /* ignore */ }
        if (Number.isFinite(saved)) _setBridgesHeight(saved, false);
    })();

    const bridgesResizeHandle = document.getElementById('bridgesResizeHandle');

    bridgesResizeHandle?.addEventListener('pointerdown', (e) => {
        const container = _bridgesContainer();
        if (!container || (e.button !== undefined && e.button !== 0)) return;
        e.preventDefault();
        const startY = e.clientY;
        const startHeight = container.getBoundingClientRect().height;
        bridgesResizeHandle.setPointerCapture(e.pointerId);
        bridgesResizeHandle.classList.add('dragging');
        const onMove = (ev) => { _setBridgesHeight(startHeight + (ev.clientY - startY), false); };
        const onEnd = (ev) => {
            bridgesResizeHandle.removeEventListener('pointermove', onMove);
            bridgesResizeHandle.removeEventListener('pointerup', onEnd);
            bridgesResizeHandle.removeEventListener('pointercancel', onEnd);
            bridgesResizeHandle.classList.remove('dragging');
            if (bridgesResizeHandle.hasPointerCapture?.(ev.pointerId)) {
                bridgesResizeHandle.releasePointerCapture(ev.pointerId);
            }
            _setBridgesHeight(container.getBoundingClientRect().height, true);
        };
        bridgesResizeHandle.addEventListener('pointermove', onMove);
        bridgesResizeHandle.addEventListener('pointerup', onEnd);
        bridgesResizeHandle.addEventListener('pointercancel', onEnd);
    });

    bridgesResizeHandle?.addEventListener('keydown', (e) => {
        if (e.key !== 'ArrowUp' && e.key !== 'ArrowDown') return;
        const container = _bridgesContainer();
        if (!container) return;
        e.preventDefault();
        const delta = (e.key === 'ArrowDown' ? 1 : -1) * BRIDGES_KEY_STEP;
        _setBridgesHeight(container.getBoundingClientRect().height + delta, true);
    });

    bridgesResizeHandle?.addEventListener('dblclick', () => {
        const container = _bridgesContainer();
        if (!container) return;
        container.style.height = '';
        try { sessionStorage.removeItem(BRIDGES_HEIGHT_KEY); } catch (_) { /* ignore */ }
        _syncBridgesHandle(container.getBoundingClientRect().height);
    });

    // The diagram is laid out for the canvas size, so a new size (handle drag,
    // window resize) re-lays it out once things settle instead of just scaling it.
    (function observeBridgesCanvas() {
        const canvas = document.getElementById('bridgesGraph');
        if (!canvas || typeof ResizeObserver === 'undefined') return;
        let timer = null;
        new ResizeObserver(() => {
            clearTimeout(timer);
            timer = setTimeout(() => {
                if (!bridgesGraphModel || typeof d3 === 'undefined') return;
                const w = canvas.clientWidth, h = canvas.clientHeight;
                if (!w || !h || (w + 'x' + h) === bridgesLastSize) return;
                _renderBridgesGraph(bridgesGraphModel);
            }, 150);
        }).observe(canvas);
    })();

    // --- Wide screen: the live canvas moves into a fullscreen window and back ---
    // (the ResizeObserver above re-lays it out for each size).

    const bridgesModalEl = document.getElementById('bridgesFullscreenModal');
    let bridgesHomeSlot = null;
    let bridgesInlineHeight = '';

    bridgesModalEl?.addEventListener('show.bs.modal', () => {
        const container = _bridgesContainer();
        const body = document.getElementById('bridgesFullscreenBody');
        if (!container || !body || bridgesHomeSlot) return;
        _closeBridgesVersionPopup();
        bridgesHomeSlot = document.createComment('bridges canvas');
        container.before(bridgesHomeSlot);
        // The height set by the handle would cap the canvas: fill the window instead.
        bridgesInlineHeight = container.style.height;
        container.style.height = '';
        body.appendChild(container);
    });

    bridgesModalEl?.addEventListener('hidden.bs.modal', () => {
        const container = _bridgesContainer();
        if (!container || !bridgesHomeSlot) return;
        _closeBridgesVersionPopup();
        bridgesHomeSlot.replaceWith(container);
        bridgesHomeSlot = null;
        container.style.height = bridgesInlineHeight;
    });

    // Zoom / fit tools at the top right of the canvas (inline and in the window).
    document.getElementById('bridgesCanvasTools')?.addEventListener('click', (e) => {
        const btn = e.target.closest('[data-bridges-zoom]');
        if (!btn || !bridgesZoomCtl) return;
        const { svg, zoom, fit } = bridgesZoomCtl;
        const action = btn.dataset.bridgesZoom;
        if (action === 'fit') fit();
        else svg.transition().duration(200).call(zoom.scaleBy, action === 'in' ? 1.3 : 1 / 1.3);
    });

    // Show/hide unpublished contexts toggle at the top left of the canvas (hidden by default).
    let bridgesShowUnpublished = false;

    function _filteredBridgesDomains(domains) {
        const list = domains || [];
        if (bridgesShowUnpublished) return list;
        return list.filter(d => !d.status || d.status === 'PUBLISHED');
    }

    function _updateBridgesSummary(visibleDomains) {
        const summaryEl = document.getElementById('bridgesSummary');
        if (!summaryEl) return;
        const totalBridges = visibleDomains.reduce((sum, d) => sum + (d.bridges || []).length, 0);
        const totalVirtual = visibleDomains.reduce((sum, d) => sum + (d.virtual_links || []).length, 0);
        summaryEl.innerHTML = '<div class="bridges-summary-bar">' +
            '<div class="summary-item"><i class="bi bi-globe text-secondary"></i> ' +
                '<span class="summary-value">' + visibleDomains.length + '</span> context' + (visibleDomains.length !== 1 ? 's' : '') + '</div>' +
            '<div class="summary-item"><i class="bi bi-signpost-split text-primary"></i> ' +
                '<span class="summary-value">' + totalBridges + '</span> bridge' + (totalBridges !== 1 ? 's' : '') + '</div>' +
            '<div class="summary-item"><i class="bi bi-box-arrow-up-right text-success"></i> ' +
                '<span class="summary-value">' + totalVirtual + '</span> virtual link' + (totalVirtual !== 1 ? 's' : '') + '</div>' +
        '</div>';
        summaryEl.style.display = '';
    }

    document.getElementById('btnToggleUnpublishedContexts')?.addEventListener('click', () => {
        bridgesShowUnpublished = !bridgesShowUnpublished;
        const btn = document.getElementById('btnToggleUnpublishedContexts');
        if (btn) {
            btn.classList.toggle('active', bridgesShowUnpublished);
            btn.setAttribute('aria-pressed', bridgesShowUnpublished ? 'true' : 'false');
            const icon = btn.querySelector('i');
            if (icon) {
                icon.className = (bridgesShowUnpublished ? 'bi bi-eye' : 'bi bi-eye-slash') + ' me-1';
            }
            const label = document.getElementById('btnToggleUnpublishedLabel');
            if (label) {
                label.textContent = bridgesShowUnpublished ? 'View published only' : 'View All';
            }
        }
        const visible = _filteredBridgesDomains(bridgesData);
        bridgesGraphModel = window.RegistryBridgesModel.buildGraphModel(visible);
        _updateBridgesSummary(visible);
        if (bridgesGraphModel) _renderBridgesGraph(bridgesGraphModel);
    });

    // --- Layout: linked contexts cluster, isolated ones stay clear of each other ---

    function _layoutContexts(groups, links, width, height) {
        groups.forEach(d => {
            const n = d.entities.length;
            d._r = n === 0 ? 34 : Math.max(56, 26 + n * 15);
        });

        const seen = new Set();
        const pairs = [];
        links.forEach(l => {
            if (l.sourceDomain === l.targetDomain) return;
            const key = [l.sourceDomain, l.targetDomain].sort().join('|||');
            if (seen.has(key)) return;
            seen.add(key);
            pairs.push({ source: l.sourceDomain, target: l.targetDomain });
        });

        // A wide canvas gets a flattened layout so the diagram fills it.
        const aspect = Math.max(1, Math.min(4, width / Math.max(height, 1)));
        const nodes = groups.map(d => ({ id: d.id, r: d._r }));
        const sim = d3.forceSimulation(nodes)
            .force('link', d3.forceLink(pairs).id(n => n.id)
                .distance(l => l.source.r + l.target.r + 90).strength(0.7))
            .force('charge', d3.forceManyBody().strength(-60))
            .force('collide', d3.forceCollide(n => n.r + 30).iterations(3))
            .force('x', d3.forceX(0).strength(0.04))
            .force('y', d3.forceY(0).strength(Math.min(0.2, 0.04 * aspect)))
            .stop();
        for (let i = 0; i < 400; i++) sim.tick();

        // Stretch horizontally to the canvas aspect (spacing only grows, so
        // nothing collides) -- otherwise a wide canvas keeps a compact blob.
        const xs = nodes.map(n => n.x), ys = nodes.map(n => n.y);
        const maxR = Math.max(...nodes.map(n => n.r));
        const bw = Math.max(...xs) - Math.min(...xs) + 2 * maxR;
        const bh = Math.max(...ys) - Math.min(...ys) + 2 * maxR;
        const targetAspect = Math.max(1, (width - 100) / Math.max(height - 100, 1));
        const stretch = Math.min(3, Math.max(1, (targetAspect * bh) / Math.max(bw, 1)));

        groups.forEach((d, i) => {
            d._x = width / 2 + nodes[i].x * stretch;
            d._y = height / 2 + nodes[i].y;
        });
    }

    // --- Version picker opened from a context name on the canvas ---

    let _bridgesPopup = null;
    let _bridgesPopupDomain = null;
    let _bridgesPopupAnchor = null;

    function _closeBridgesVersionPopup(restoreFocus) {
        if (!_bridgesPopup) return;
        _bridgesPopup.remove();
        _bridgesPopup = null;
        _bridgesPopupDomain = null;
        document.removeEventListener('pointerdown', _onBridgesPopupOutside, true);
        document.removeEventListener('keydown', _onBridgesPopupKey, true);
        window.removeEventListener('resize', _closeBridgesVersionPopup);
        window.removeEventListener('scroll', _onBridgesPopupScroll, true);
        if (restoreFocus === true && _bridgesPopupAnchor && _bridgesPopupAnchor.isConnected) {
            _bridgesPopupAnchor.focus();
        }
    }

    function _onBridgesPopupOutside(event) {
        if (!_bridgesPopup) return;
        if (_bridgesPopup.contains(event.target)) return;
        // A click on a context name is handled (toggled) by its own handler.
        if (event.target.closest && event.target.closest('.bridges-domain-label')) return;
        _closeBridgesVersionPopup();
    }

    // Page scroll moves the anchor away: close, unless the popup list itself scrolls.
    function _onBridgesPopupScroll(event) {
        if (_bridgesPopup && event.target instanceof Node && _bridgesPopup.contains(event.target)) return;
        _closeBridgesVersionPopup();
    }

    function _onBridgesPopupKey(event) {
        if (event.key === 'Escape') {
            event.stopPropagation();
            _closeBridgesVersionPopup(true);
        }
    }

    function _placeBridgesPopup(popup, anchor) {
        const a = anchor.getBoundingClientRect();
        const margin = 8;
        const pw = popup.offsetWidth, ph = popup.offsetHeight;
        let left = a.left + a.width / 2 - pw / 2;
        left = Math.max(margin, Math.min(left, window.innerWidth - pw - margin));
        let top = a.bottom + 6;
        if (top + ph > window.innerHeight - margin && a.top - ph - 6 > margin) {
            top = a.top - ph - 6;
        }
        popup.style.left = left + 'px';
        popup.style.top = Math.max(margin, top) + 'px';
    }

    // Open a version: reuse the loaded one as is, otherwise run the standard load flow.
    function _openContextVersion(domainName, version, isLoaded) {
        const wide = document.getElementById('bridgesFullscreenModal');
        if (wide && typeof bootstrap !== 'undefined') bootstrap.Modal.getInstance(wide)?.hide();
        if (isLoaded) {
            if (typeof navigateToDomainGeneral === 'function') navigateToDomainGeneral();
            else window.location.href = '/domain/?section=home';
            return;
        }
        loadRegistryDomainVersion(domainName, version);
    }

    async function _toggleBridgesVersionPopup(domainName, anchor) {
        if (_bridgesPopup && _bridgesPopupDomain === domainName) {
            _closeBridgesVersionPopup();
            return;
        }
        _closeBridgesVersionPopup();

        const popup = document.createElement('div');
        popup.className = 'bridges-version-popup';
        popup.setAttribute('role', 'dialog');
        popup.setAttribute('aria-label', 'Versions of ' + domainName);
        popup.innerHTML =
            '<div class="bridges-version-popup-title"><i class="bi bi-box text-primary"></i> ' +
                escapeHtml(domainName) + '</div>' +
            '<div class="bridges-version-popup-body text-muted small">' +
                '<span class="spinner-border spinner-border-sm me-1"></span> Loading versions...</div>';
        // Inside the wide-screen window, so its focus trap leaves the picker usable.
        (anchor.closest('.modal') || document.body).appendChild(popup);
        _bridgesPopup = popup;
        _bridgesPopupDomain = domainName;
        _bridgesPopupAnchor = anchor;
        _placeBridgesPopup(popup, anchor);
        document.addEventListener('pointerdown', _onBridgesPopupOutside, true);
        document.addEventListener('keydown', _onBridgesPopupKey, true);
        window.addEventListener('resize', _closeBridgesVersionPopup);
        window.addEventListener('scroll', _onBridgesPopupScroll, true);

        let vsData = {};
        try {
            const results = await Promise.all([
                loadRegistryDomains(),
                fetchOnce('/domain/version-status'),
            ]);
            vsData = results[1] || {};
        } catch (e) {
            console.error('Could not read the versions of ' + domainName, e);
        }
        if (_bridgesPopup !== popup) return;  // closed or replaced while loading

        const currentFolder = (vsData.success && (vsData.domain_folder || vsData.project_folder)) || null;
        const currentVersion = (vsData.success && vsData.version) || null;
        const row = registryDomainRows.find(d => d.name === domainName);
        const versions = ((row && row.versions) || []).map(v => ({
            version: String(typeof v === 'object' ? v.version : v),
            status: ((typeof v === 'object' && v.status) || 'DRAFT').toUpperCase(),
        }));
        const body = popup.querySelector('.bridges-version-popup-body');

        if (versions.length === 0) {
            body.innerHTML = '<span class="fst-italic">No version available</span>';
            _placeBridgesPopup(popup, anchor);
            return;
        }

        const isLoaded = v => currentFolder === domainName && String(currentVersion) === v.version;
        if (versions.length === 1) {
            _closeBridgesVersionPopup();
            _openContextVersion(domainName, versions[0].version, isLoaded(versions[0]));
            return;
        }

        body.className = 'bridges-version-popup-body';
        body.innerHTML = '<div class="bridges-version-popup-hint">Choose a version to load</div>' +
            versions.map(v =>
                '<button type="button" class="bridges-version-item" data-version="' + escapeHtml(v.version) + '">' +
                    '<span class="badge bg-secondary">v' + escapeHtml(v.version) + '</span>' +
                    statusBadge(v.status) +
                    (isLoaded(v)
                        ? '<span class="badge bg-primary-subtle text-primary border"><i class="bi bi-check-circle me-1"></i>Loaded</span>'
                        : '') +
                    '<i class="bi bi-box-arrow-in-down ms-auto text-muted" aria-hidden="true"></i>' +
                '</button>'
            ).join('');
        body.querySelectorAll('.bridges-version-item').forEach(btn => {
            btn.addEventListener('click', () => {
                const v = versions.find(x => x.version === btn.dataset.version);
                _closeBridgesVersionPopup();
                if (v) _openContextVersion(domainName, v.version, isLoaded(v));
            });
        });
        _placeBridgesPopup(popup, anchor);
        const first = body.querySelector('.bridges-version-item');
        if (first) first.focus();
    }

    // --- Render: contexts as bubbles, entities inside, bridges and virtual links between ---

    function _renderBridgesGraph(graphData) {
        const container = document.getElementById('bridgesGraph');
        if (!container) return;
        _closeBridgesVersionPopup();
        container.innerHTML = '';
        bridgesZoomCtl = null;

        const width = container.clientWidth || container.getBoundingClientRect().width || 900;
        const height = container.clientHeight || container.getBoundingClientRect().height || 600;
        bridgesLastSize = container.clientWidth + 'x' + container.clientHeight;
        const outer = _bridgesContainer();
        if (outer) _syncBridgesHandle(outer.getBoundingClientRect().height);

        const svg = d3.select(container)
            .append('svg')
            .attr('width', '100%')
            .attr('height', '100%')
            .attr('viewBox', '0 0 ' + width + ' ' + height)
            .attr('preserveAspectRatio', 'xMidYMid meet');

        const defs = svg.append('defs');

        // Bridge: solid blue line, filled arrowhead.
        defs.append('marker')
            .attr('id', 'bridges-arrowhead')
            .attr('viewBox', '0 -5 10 10')
            .attr('refX', 10).attr('refY', 0)
            .attr('markerWidth', 7).attr('markerHeight', 7)
            .attr('orient', 'auto')
            .append('path')
            .attr('d', 'M0,-5L10,0L0,5')
            .attr('fill', 'var(--bs-primary, #0d6efd)')
            .attr('fill-opacity', 0.55);

        // Virtual link: dashed green line, open chevron arrowhead.
        defs.append('marker')
            .attr('id', 'bridges-arrowhead-virtual')
            .attr('viewBox', '0 -5 10 10')
            .attr('refX', 9).attr('refY', 0)
            .attr('markerWidth', 7).attr('markerHeight', 7)
            .attr('orient', 'auto')
            .append('path')
            .attr('d', 'M1,-4.5L9,0L1,4.5')
            .attr('fill', 'none')
            .attr('stroke', VIRTUAL_COLOR)
            .attr('stroke-width', 1.6)
            .attr('stroke-linecap', 'round')
            .attr('stroke-linejoin', 'round');

        NODE_PALETTE.forEach((color, i) => {
            const grad = defs.append('radialGradient')
                .attr('id', 'domain-grad-' + i)
                .attr('cx', '35%').attr('cy', '35%').attr('r', '65%');
            grad.append('stop').attr('offset', '0%').attr('stop-color', color).attr('stop-opacity', 0.12);
            grad.append('stop').attr('offset', '100%').attr('stop-color', color).attr('stop-opacity', 0.04);
        });

        const g = svg.append('g');

        const zoom = d3.zoom()
            .scaleExtent([0.15, 4])
            .on('zoom', (event) => g.attr('transform', event.transform));
        svg.call(zoom);

        const groups = graphData.domainGroups;
        if (groups.length === 0) return;

        _layoutContexts(groups, graphData.links, width, height);

        const entityRadius = 18;
        const entityPositions = {};
        const groupById = {};

        groups.forEach(domain => {
            groupById[domain.id] = domain;
            const colorIdx = Math.abs(_hashStr(domain.id)) % NODE_PALETTE.length;
            domain._color = domain.missing ? MISSING_CONTEXT_COLOR : NODE_PALETTE[colorIdx];
            domain._colorIdx = colorIdx;

            const entCount = domain.entities.length;
            const innerRadius = entCount === 1 ? 0 : domain._r * 0.55;
            domain.entities.forEach((entName, j) => {
                const eAngle = (2 * Math.PI * j / Math.max(entCount, 1)) - Math.PI / 2;
                entityPositions[domain.id + '::' + entName] = {
                    x: domain._x + Math.cos(eAngle) * innerRadius,
                    y: domain._y + Math.sin(eAngle) * innerRadius,
                    domain: domain.id
                };
            });
        });

        // Context group circles (every context, linked or not)
        const domainG = g.append('g').attr('class', 'bridges-domains-layer');
        groups.forEach(domain => {
            const dg = domainG.append('g')
                .attr('class', 'bridges-domain-group' + (domain.missing ? ' missing' : ''))
                .attr('transform', 'translate(' + domain._x + ',' + domain._y + ')');

            dg.append('circle')
                .attr('r', domain._r)
                .attr('fill', domain.missing ? 'none' : 'url(#domain-grad-' + domain._colorIdx + ')')
                .attr('stroke', domain._color)
                .attr('stroke-width', 2)
                .attr('stroke-opacity', domain.missing ? 0.7 : 0.35)
                .attr('stroke-dasharray', domain.missing ? '2 4' : '6 3');

            // The context name opens the version picker (or loads the only version).
            const nameEl = dg.append('text')
                .attr('class', 'bridges-domain-label' + (domain.missing ? '' : ' clickable'))
                .attr('y', -domain._r - 10)
                .text(domain.id);
            if (domain.missing) {
                // Named by a link but absent from the registry: nothing to open.
                nameEl.append('title').text(
                    domain.id + ' is referenced by a bridge or virtual link but is not in the registry');
            } else {
                nameEl.attr('role', 'button')
                    .attr('tabindex', 0)
                    .attr('aria-label', 'Open context ' + domain.id);
                nameEl.append('title').text('Open ' + domain.id);
                nameEl.on('click', (event) => {
                    event.stopPropagation();
                    _toggleBridgesVersionPopup(domain.id, nameEl.node());
                });
                nameEl.on('keydown', (event) => {
                    if (event.key !== 'Enter' && event.key !== ' ') return;
                    event.preventDefault();
                    event.stopPropagation();
                    _toggleBridgesVersionPopup(domain.id, nameEl.node());
                });
            }

            const count = domain.entities.length;
            dg.append('text')
                .attr('class', 'bridges-domain-badge')
                .attr('y', -domain._r - 10)
                .attr('dy', '1.1em')
                .text(domain.missing
                    ? 'not in registry'
                    : (count === 0 ? 'no links' : count + ' entit' + (count !== 1 ? 'ies' : 'y')));

            // Backend badge, on the top-left edge of the context bubble.
            const badge = BACKEND_BADGES[domain.graphBackend];
            if (badge && !domain.missing) {
                const bx = -domain._r * Math.SQRT1_2;
                const by = -domain._r * Math.SQRT1_2;
                const bg = dg.append('g')
                    .attr('class', 'bridges-domain-backend')
                    .attr('transform', 'translate(' + bx + ',' + by + ')');
                bg.append('title').text('Backend: ' + badge.label);
                bg.append('circle')
                    .attr('r', 11)
                    .attr('fill', '#fff')
                    .attr('stroke', domain._color)
                    .attr('stroke-width', 1.5);
                if (badge.icon) {
                    bg.append('image')
                        .attr('href', badge.icon)
                        .attr('x', -8).attr('y', -8)
                        .attr('width', 16).attr('height', 16);
                } else {
                    // No backend: a slash marks the context as ontology-only.
                    bg.append('line')
                        .attr('x1', -5).attr('y1', 5).attr('x2', 5).attr('y2', -5)
                        .attr('stroke', domain._color)
                        .attr('stroke-width', 1.5);
                }
            }
        });

        // Edge layer (behind entity nodes)
        const edgeG = g.append('g').attr('class', 'bridges-edges-layer');

        const pairCount = {};
        graphData.links.forEach(link => {
            const pairKey = [link.sourceId, link.targetId].sort().join('|||');
            link._pairIdx = pairCount[pairKey] || 0;
            pairCount[pairKey] = link._pairIdx + 1;
        });

        graphData.links.forEach(link => {
            const src = entityPositions[link.sourceId];
            const tgt = entityPositions[link.targetId];
            if (!src || !tgt) return;

            const dx = tgt.x - src.x;
            const dy = tgt.y - src.y;
            const dist = Math.sqrt(dx * dx + dy * dy) || 1;
            const ux = dx / dist, uy = dy / dist;

            const startX = src.x + ux * (entityRadius + 2);
            const startY = src.y + uy * (entityRadius + 2);
            const endX = tgt.x - ux * (entityRadius + 10);
            const endY = tgt.y - uy * (entityRadius + 10);

            const curvature = 30 + (link._pairIdx || 0) * 20;
            const midX = (startX + endX) / 2 - uy * curvature;
            const midY = (startY + endY) / 2 + ux * curvature;
            const pathD = 'M' + startX + ',' + startY + ' Q' + midX + ',' + midY + ' ' + endX + ',' + endY;

            const isVirtual = link.kind === 'virtual';
            const edge = edgeG.append('path')
                .datum(link)
                .attr('class', 'bridges-graph-edge' + (isVirtual ? ' virtual' : ''))
                .attr('d', pathD)
                .attr('stroke-width', 1.8)
                .attr('marker-end', isVirtual
                    ? 'url(#bridges-arrowhead-virtual)'
                    : 'url(#bridges-arrowhead)');
            edge.append('title').text(
                (isVirtual ? 'Virtual link: ' : 'Bridge: ') +
                link.sourceId.replace('::', ' / ') + ' \u2192 ' + link.targetId.replace('::', ' / ') +
                (link.label ? ' (' + link.label + ')' : ''));

            const labelX = (startX + 2 * midX + endX) / 4;
            const labelY = (startY + 2 * midY + endY) / 4;
            const labelText = link.label || '';

            if (labelText) {
                const bg = edgeG.append('rect')
                    .attr('class', 'bridges-edge-label-bg')
                    .attr('rx', 3).attr('ry', 3);

                const lbl = edgeG.append('text')
                    .attr('class', 'bridges-edge-label')
                    .attr('x', labelX).attr('y', labelY)
                    .text(labelText);

                const bbox = lbl.node().getBBox();
                bg.attr('x', bbox.x - 4).attr('y', bbox.y - 1)
                  .attr('width', bbox.width + 8).attr('height', bbox.height + 2);
            }
        });

        // Entity nodes layer
        const entityG = g.append('g').attr('class', 'bridges-entities-layer');
        Object.keys(entityPositions).forEach(key => {
            const pos = entityPositions[key];
            const ent = graphData.entities[key];
            if (!ent) return;

            const domain = groupById[ent.domain];
            const fillColor = domain ? domain._color : '#999';

            const eg = entityG.append('g')
                .datum(key)
                .attr('class', 'bridges-entity-node' + (ent.virtual ? ' virtual' : ''))
                .attr('transform', 'translate(' + pos.x + ',' + pos.y + ')');

            eg.append('title').text(
                ent.name + ' (' + ent.domain + ')' +
                (ent.virtual ? ' - virtual: mapped in another context' : ''));

            eg.append('circle')
                .attr('r', entityRadius)
                .attr('fill', '#fff')
                .attr('stroke', fillColor)
                .attr('stroke-width', 2.5)
                .attr('stroke-dasharray', ent.virtual ? '4 3' : null);

            eg.append('text')
                .attr('class', 'bridges-entity-emoji')
                .attr('dy', '0.35em')
                .text(ent.emoji);

            eg.append('text')
                .attr('class', 'bridges-entity-label')
                .attr('y', entityRadius + 13)
                .text(ent.name);
        });

        // Fit the diagram into the viewport
        const fit = () => {
            const bounds = g.node().getBBox();
            if (bounds.width > 0 && bounds.height > 0) {
                const pad = 50;
                const scale = Math.min(
                    (width - pad * 2) / bounds.width,
                    (height - pad * 2) / bounds.height,
                    1.3
                );
                const tx = width / 2 - (bounds.x + bounds.width / 2) * scale;
                const ty = height / 2 - (bounds.y + bounds.height / 2) * scale;
                svg.call(zoom.transform, d3.zoomIdentity.translate(tx, ty).scale(scale));
            }
        };
        bridgesZoomCtl = { svg, zoom, fit };
        requestAnimationFrame(fit);

        // Hover: highlight connected entities and edges
        entityG.selectAll('.bridges-entity-node')
            .on('mouseenter', function (event, key) {
                const connected = new Set([key]);
                graphData.links.forEach(l => {
                    if (l.sourceId === key) connected.add(l.targetId);
                    if (l.targetId === key) connected.add(l.sourceId);
                });
                entityG.selectAll('.bridges-entity-node')
                    .classed('dimmed', d => !connected.has(d));
                edgeG.selectAll('.bridges-graph-edge')
                    .classed('highlighted', l => l.sourceId === key || l.targetId === key);
            })
            .on('mouseleave', function () {
                entityG.selectAll('.bridges-entity-node').classed('dimmed', false);
                edgeG.selectAll('.bridges-graph-edge').classed('highlighted', false);
            });
    }

    function _hashStr(s) {
        let h = 0;
        for (let i = 0; i < s.length; i++) h = ((h << 5) - h + s.charCodeAt(i)) | 0;
        return h;
    }

    // --- Main load function ---

    function loadRegistryBridges(force = false) {
        if (!force && bridgesLoaded) return Promise.resolve();
        if (bridgesLoadPromise) return bridgesLoadPromise;
        if (force) {
            bridgesLoaded = false;
            bridgesData = null;
        }

        bridgesLoadPromise = _loadRegistryBridges()
            .finally(() => { bridgesLoadPromise = null; });
        return bridgesLoadPromise;
    }

    async function _loadRegistryBridges() {
        const content = document.getElementById('bridgesContent');
        const status = document.getElementById('bridgesStatus');
        const graphContainer = document.getElementById('bridgesGraphContainer');
        const toggle = document.getElementById('bridgesViewToggle');
        if (!content) return;

        _setBridgesLoading(true);
        // Hidden until a view is applied (or a message is shown): no table flash.
        content.innerHTML = '';
        content.style.display = 'none';
        if (status) status.style.display = 'none';
        if (graphContainer) graphContainer.style.display = 'none';
        if (toggle) toggle.style.display = 'none';
        const summaryEl = document.getElementById('bridgesSummary');
        if (summaryEl) summaryEl.style.display = 'none';

        try {
            const resp = await fetch('/settings/registry/bridges?published_only=true', { credentials: 'same-origin' });
            const data = await resp.json();

            if (!data.success) {
                _setBridgesLoading(false);
                content.style.display = '';
                content.innerHTML = '<div class="text-muted small py-3"><i class="bi bi-exclamation-triangle text-warning me-1"></i> ' +
                    escapeHtml(data.message || 'Could not load the context ecosystem') + '</div>';
                return;
            }

            const domains = data.domains || [];
            bridgesData = domains;
            const visibleDomains = _filteredBridgesDomains(domains);
            bridgesGraphModel = window.RegistryBridgesModel.buildGraphModel(visibleDomains);

            if (domains.length === 0) {
                _setBridgesLoading(false);
                content.style.display = '';
                content.innerHTML = '<div class="text-muted small py-3 text-center">' +
                    '<i class="bi bi-diagram-3 me-1"></i> No contexts in the registry yet</div>';
                bridgesLoaded = true;
                return;
            }

            // Show view toggle
            if (toggle) toggle.style.display = '';

            // Populate shared summary bar (visible in both views)
            _updateBridgesSummary(visibleDomains);

            // Build table HTML
            let html = '';

            domains.forEach((d, idx) => {
                const bridges = d.bridges || [];
                const virtualLinks = d.virtual_links || [];
                const hasLinks = bridges.length + virtualLinks.length > 0;
                const cardId = 'bridges-card-' + idx;

                html += '<div class="bridges-domain-card">' +
                    '<div class="bridges-domain-header" data-bs-toggle="collapse" data-bs-target="#' + cardId + '">' +
                        '<div class="d-flex align-items-center gap-2">' +
                            '<i class="bi bi-chevron-right text-muted bridges-chevron" style="font-size:0.7rem;transition:transform 0.15s;"></i>' +
                            '<i class="bi bi-box text-primary"></i>' +
                            '<span class="domain-name">' + escapeHtml(d.name) + '</span>';

                if (d.base_uri) {
                    html += '<span class="font-monospace text-muted small ms-2">' + escapeHtml(d.base_uri) + '</span>';
                }

                html += '</div>' +
                    '<span class="badge ' + (hasLinks ? 'bg-primary' : 'bg-secondary') + ' bridge-count">' +
                        bridges.length + ' bridge' + (bridges.length !== 1 ? 's' : '') +
                        (virtualLinks.length ? ' · ' + virtualLinks.length + ' virtual' : '') +
                    '</span>' +
                '</div>';

                html += '<div id="' + cardId + '" class="collapse bridges-domain-body">';

                if (!hasLinks) {
                    html += '<div class="bridge-no-bridges">No bridges or virtual links</div>';
                }
                if (bridges.length > 0) {
                    html += '<table class="table table-hover align-middle ob-runs-table bridges-table" data-ob-sortable>' +
                        '<thead><tr>' +
                            '<th>Source entity</th>' +
                            '<th data-no-sort></th>' +
                            '<th>Target context</th>' +
                            '<th>Target entity</th>' +
                            '<th>Label</th>' +
                        '</tr></thead><tbody>';

                    bridges.forEach(b => {
                        const srcEmoji = b.source_emoji || '📦';
                        const label = b.label
                            ? escapeHtml(b.label)
                            : '<span class="text-muted fst-italic">—</span>';
                        html += '<tr>' +
                            '<td><span class="me-1">' + srcEmoji + '</span> ' + escapeHtml(b.source_class) + '</td>' +
                            '<td class="text-center bridge-arrow"><i class="bi bi-arrow-right"></i></td>' +
                            '<td><i class="bi bi-box text-secondary me-1"></i>' + escapeHtml(b.target_domain) + '</td>' +
                            '<td>' + escapeHtml(b.target_class_name) + '</td>' +
                            '<td>' + label + '</td>' +
                        '</tr>';
                    });

                    html += '</tbody></table>';
                }

                if (virtualLinks.length > 0) {
                    html += '<table class="table table-hover align-middle ob-runs-table bridges-table" data-ob-sortable>' +
                        '<thead><tr>' +
                            '<th>Virtual entity</th>' +
                            '<th data-no-sort></th>' +
                            '<th>Source context</th>' +
                            '<th>Source entity</th>' +
                        '</tr></thead><tbody>';

                    virtualLinks.forEach(v => {
                        html += '<tr>' +
                            '<td><span class="me-1">' + (v.emoji || '📦') + '</span> ' + escapeHtml(v.class) + '</td>' +
                            '<td class="text-center virtual-link-arrow"><i class="bi bi-chevron-right"></i></td>' +
                            '<td><i class="bi bi-box text-secondary me-1"></i>' + escapeHtml(v.source_domain) + '</td>' +
                            '<td>' + escapeHtml(v.source_class_name) + '</td>' +
                        '</tr>';
                    });

                    html += '</tbody></table>';
                }

                html += '</div></div>';
            });

            content.innerHTML = html;
            bridgesLoaded = true;

            content.querySelectorAll('.bridges-domain-header').forEach(header => {
                const target = document.querySelector(header.dataset.bsTarget);
                if (!target) return;
                const chevron = header.querySelector('.bridges-chevron');
                target.addEventListener('show.bs.collapse', () => {
                    if (chevron) chevron.style.transform = 'rotate(90deg)';
                });
                target.addEventListener('hide.bs.collapse', () => {
                    if (chevron) chevron.style.transform = '';
                });
            });

            // Render graph -- show container first so it gets laid out, then render
            try {
                await _ensureD3();
                if (graphContainer) graphContainer.style.display = '';
                _applyBridgesView(_getBridgesView());
                // Defer render to next frame so the flex layout has computed dimensions
                requestAnimationFrame(() => {
                    requestAnimationFrame(() => {
                        try {
                            _renderBridgesGraph(bridgesGraphModel);
                        } finally {
                            _setBridgesLoading(false);
                        }
                    });
                });
            } catch (e) {
                console.warn('D3 graph not available, falling back to table view:', e);
                _setBridgesLoading(false);
                _applyBridgesView('table');
                if (toggle) toggle.style.display = 'none';
            }

        } catch (e) {
            console.error('Error loading bridges:', e);
            _setBridgesLoading(false);
            content.style.display = '';
            content.innerHTML = '<div class="text-danger small py-3">' +
                '<i class="bi bi-x-circle me-1"></i> Error loading the context ecosystem</div>';
        }
    }

    document.getElementById('btnInitRegistry')?.addEventListener('click', async () => {
        const btn = document.getElementById('btnInitRegistry');
        const wasConfigured = registryCfg.configured;
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> '
            + (wasConfigured ? 'Applying upgrades…' : 'Initializing…');
        try {
            const resp = await fetch('/settings/registry/initialize', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin'
            });
            const data = await resp.json();
            if (data.success) {
                showNotification(data.message, 'success');
                registryConfigured = true;
                registryCfg.configured = true;
                updateRegistryLabel();
                updateRegistryStatus(registryCfg);
                // Surface the Lakebase grants applied during Initialize
                // (in-app port of bootstrap-lakebase-perms.sh). Rendered by
                // config/js/settings-registry-configuration.js.
                if (data.permissions && typeof window._obRenderRegistryGrants === 'function') {
                    window._obRenderRegistryGrants(data.permissions);
                    const warns = (data.permissions.warnings || []).length;
                    if (warns) {
                        showNotification(
                            (wasConfigured ? 'Upgrade applied, but ' : 'Registry initialized, but ')
                            + warns + ' permission grant warning'
                            + (warns === 1 ? '' : 's') + ' — see Permission Grants below.',
                            'warning'
                        );
                    }
                }
            } else {
                showNotification('Error: ' + data.message, 'error');
            }
        } catch (e) {
            showNotification('Error: ' + e.message, 'error');
        } finally {
            btn.disabled = false;
            updateRegistryLabel();  // restore correct label/style for current state
        }
    });
});
