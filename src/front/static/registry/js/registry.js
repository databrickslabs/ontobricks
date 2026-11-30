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
    return options && options.checkboxChecked ? '?delete_github=1' : '';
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
    const options = {
        title: 'Delete Context',
        message: 'Permanently delete context "' + domainName
            + '" and all its versions from the registry? This permanently '
            + 'removes all Documents content and cannot be undone.',
        confirmText: 'Delete',
        confirmClass: 'btn-danger',
        icon: 'trash',
        ...githubDomainDeleteExtras(registryGithubEnabled)
    };
    const confirmed = await showConfirmDialog(options);
    if (!confirmed) return;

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
}

async function deleteRegistryVersion(
    domainName,
    version,
    refreshDomains = () => {},
    invalidateBridges = () => {},
    deletesDomain = false
) {
    const options = {
        title: deletesDomain ? 'Delete last version and context' : 'Delete Version',
        message: deletesDomain
            ? 'Version v' + version
                + ' is the only version of "' + domainName
                + '". Deleting it will also delete the context and all Knowledge '
                + 'Store content. This cannot be undone.'
            : 'Permanently delete version v' + version +
                ' from context "' + domainName +
                '"? This permanently removes its Documents content '
                + 'and cannot be undone.',
        confirmText: 'Delete',
        confirmClass: 'btn-danger',
        icon: 'trash',
        ...githubDomainDeleteExtras(deletesDomain && registryGithubEnabled)
    };
    const confirmed = await showConfirmDialog(options);
    if (!confirmed) return;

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
                    '<th class="text-end" style="width:3rem;"></th>' +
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
                    '<td class="text-end">' + deleteBtn + '</td>' +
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
                    if (e.target.closest('.registry-delete-btn')) return;
                    const target = document.getElementById(row.dataset.target);
                    if (!target) return;
                    const chevron = row.querySelector('.registry-chevron');
                    const isOpen = target.style.display !== 'none';
                    target.style.display = isOpen ? 'none' : '';
                    if (chevron) chevron.style.transform = isOpen ? '' : 'rotate(90deg)';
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

    // =====================================================================
    //  BRIDGES
    // =====================================================================

    const D3_CDN = 'https://d3js.org/d3.v7.min.js';
    const BRIDGES_VIEW_KEY = 'ontobricks-bridges-view';
    const NODE_PALETTE = [
        '#4e79a7', '#f28e2b', '#e15759', '#76b7b2', '#59a14f',
        '#edc948', '#b07aa1', '#ff9da7', '#9c755f', '#bab0ac'
    ];

    let bridgesLoaded = false;
    let bridgesData = null;
    let bridgesLoadPromise = null;

    function invalidateRegistryBridges() {
        bridgesLoaded = false;
        bridgesData = null;
    }
    window.invalidateRegistryBridges = invalidateRegistryBridges;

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
        if (view === 'graph' && bridgesData) {
            const graphModel = _buildGraphModel(bridgesData);
            requestAnimationFrame(() => {
                requestAnimationFrame(() => {
                    _renderBridgesGraph(graphModel);
                });
            });
        }
    });

    // --- Bridges load triggers ---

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
        if (section === 'bridges') {
            if (!bridgesLoaded) {
                loadRegistryBridges();
            } else if (bridgesData && _getBridgesView() === 'graph') {
                // Bridges tab may have been hidden when first rendered; re-measure.
                const graphModel = _buildGraphModel(bridgesData);
                requestAnimationFrame(() => {
                    requestAnimationFrame(() => {
                        _renderBridgesGraph(graphModel);
                    });
                });
            }
        }
    });

    const urlSection = new URLSearchParams(window.location.search).get('section');
    // Home: prefetch Contexts first (ungated by /settings/registry) so the
    // popup is warm before click; defer Bridges until domains settle so the
    // heavy bridges call does not starve the Contexts table.
    // Deep-link ?section=bridges still loads bridges immediately.
    if (urlSection === 'bridges') {
        loadRegistryBridges();
    } else if (document.getElementById('homeCountContexts')) {
        Promise.resolve(loadRegistryDomains()).finally(() => loadRegistryBridges());
    }

    document.getElementById('btnRefreshBridges')?.addEventListener('click', () => {
        loadRegistryBridges(true);
    });

    // --- Build entity-level graph model grouped by domain ---

    function _buildGraphModel(domains) {
        const domainMap = {};
        const entityMap = {};
        const links = [];

        domains.forEach(d => {
            if (!domainMap[d.name]) {
                domainMap[d.name] = { id: d.name, baseUri: d.base_uri || '', entities: new Set() };
            }
            (d.bridges || []).forEach(b => {
                const tgt = b.target_domain;
                if (!tgt) return;
                if (!domainMap[tgt]) {
                    domainMap[tgt] = { id: tgt, baseUri: '', entities: new Set() };
                }

                const srcKey = d.name + '::' + b.source_class;
                const tgtKey = tgt + '::' + b.target_class_name;

                domainMap[d.name].entities.add(b.source_class);
                domainMap[tgt].entities.add(b.target_class_name);

                if (!entityMap[srcKey]) {
                    entityMap[srcKey] = {
                        id: srcKey, name: b.source_class, domain: d.name,
                        emoji: b.source_emoji || '📦'
                    };
                }
                if (!entityMap[tgtKey]) {
                    entityMap[tgtKey] = {
                        id: tgtKey, name: b.target_class_name, domain: tgt,
                        emoji: '📦'
                    };
                }

                links.push({
                    sourceId: srcKey, targetId: tgtKey,
                    sourceDomain: d.name, targetDomain: tgt,
                    label: b.label || ''
                });
            });
        });

        const domainGroups = Object.values(domainMap)
            .filter(d => d.entities.size > 0)
            .map(d => ({ ...d, entities: Array.from(d.entities) }));

        return { domainGroups, entities: entityMap, links };
    }

    // --- Render static diagram with entities inside domain bubbles ---

    function _renderBridgesGraph(graphData) {
        const container = document.getElementById('bridgesGraph');
        if (!container) return;
        container.innerHTML = '';

        const rect = container.getBoundingClientRect();
        const width = rect.width || container.clientWidth || 900;
        const height = rect.height || container.clientHeight || 600;
        const cx = width / 2;
        const cy = height / 2;

        const svg = d3.select(container)
            .append('svg')
            .attr('width', '100%')
            .attr('height', '100%')
            .attr('viewBox', '0 0 ' + width + ' ' + height)
            .attr('preserveAspectRatio', 'xMidYMid meet');

        const defs = svg.append('defs');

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

        NODE_PALETTE.forEach((color, i) => {
            const grad = defs.append('radialGradient')
                .attr('id', 'domain-grad-' + i)
                .attr('cx', '35%').attr('cy', '35%').attr('r', '65%');
            grad.append('stop').attr('offset', '0%').attr('stop-color', color).attr('stop-opacity', 0.12);
            grad.append('stop').attr('offset', '100%').attr('stop-color', color).attr('stop-opacity', 0.04);
        });

        const g = svg.append('g');

        const zoom = d3.zoom()
            .scaleExtent([0.3, 4])
            .on('zoom', (event) => g.attr('transform', event.transform));
        svg.call(zoom);

        const groups = graphData.domainGroups;
        const numGroups = groups.length;
        if (numGroups === 0) return;

        const maxEntities = Math.max(...groups.map(g => g.entities.length));
        const domainRadius = Math.max(60, 28 + maxEntities * 16);
        const orbitRadius = numGroups === 1 ? 0
            : Math.max(domainRadius * 2.2, Math.min(width, height) * 0.32);

        const entityRadius = 18;
        const entityPositions = {};

        groups.forEach((domain, i) => {
            const angle = numGroups === 1 ? 0 : (2 * Math.PI * i / numGroups) - Math.PI / 2;
            const dx = cx + Math.cos(angle) * orbitRadius;
            const dy = cy + Math.sin(angle) * orbitRadius;
            domain._x = dx;
            domain._y = dy;
            domain._r = domainRadius;

            const colorIdx = Math.abs(_hashStr(domain.id)) % NODE_PALETTE.length;
            domain._color = NODE_PALETTE[colorIdx];
            domain._colorIdx = colorIdx;

            const entCount = domain.entities.length;
            const innerRadius = domainRadius * 0.55;
            domain.entities.forEach((entName, j) => {
                const eAngle = entCount === 1 ? 0 : (2 * Math.PI * j / entCount) - Math.PI / 2;
                const ex = dx + Math.cos(eAngle) * innerRadius;
                const ey = dy + Math.sin(eAngle) * innerRadius;
                const key = domain.id + '::' + entName;
                entityPositions[key] = { x: ex, y: ey, domain: domain.id };
            });
        });

        // Context group circles
        const domainG = g.append('g').attr('class', 'bridges-domains-layer');
        groups.forEach(domain => {
            const dg = domainG.append('g')
                .attr('class', 'bridges-domain-group')
                .attr('transform', 'translate(' + domain._x + ',' + domain._y + ')');

            dg.append('circle')
                .attr('r', domain._r)
                .attr('fill', 'url(#domain-grad-' + domain._colorIdx + ')')
                .attr('stroke', domain._color)
                .attr('stroke-width', 2)
                .attr('stroke-opacity', 0.35)
                .attr('stroke-dasharray', '6 3');

            dg.append('text')
                .attr('class', 'bridges-domain-label')
                .attr('y', -domain._r - 10)
                .text(domain.id);

            dg.append('text')
                .attr('class', 'bridges-domain-badge')
                .attr('y', -domain._r - 10)
                .attr('dy', '1.1em')
                .text(domain.entities.length + ' entit' + (domain.entities.length !== 1 ? 'ies' : 'y'));
        });

        // Edge layer (behind entity nodes)
        const edgeG = g.append('g').attr('class', 'bridges-edges-layer');

        const edgeLabelIndexMap = {};
        graphData.links.forEach(link => {
            const pairKey = [link.sourceId, link.targetId].sort().join('|||');
            if (!edgeLabelIndexMap[pairKey]) edgeLabelIndexMap[pairKey] = 0;
            link._pairIdx = edgeLabelIndexMap[pairKey]++;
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

            edgeG.append('path')
                .attr('class', 'bridges-graph-edge')
                .attr('d', pathD)
                .attr('stroke-width', 1.8)
                .attr('marker-end', 'url(#bridges-arrowhead)');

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

            const domain = groups.find(g => g.id === ent.domain);
            const fillColor = domain ? domain._color : '#999';

            const eg = entityG.append('g')
                .attr('class', 'bridges-entity-node')
                .attr('transform', 'translate(' + pos.x + ',' + pos.y + ')');

            eg.append('circle')
                .attr('r', entityRadius)
                .attr('fill', '#fff')
                .attr('stroke', fillColor)
                .attr('stroke-width', 2.5);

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
        requestAnimationFrame(() => {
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
        });

        // Hover: highlight connected entities and edges
        entityG.selectAll('.bridges-entity-node')
            .on('mouseenter', function (event) {
                const thisKey = _entityKeyFromPos(this, entityPositions);
                if (!thisKey) return;
                const connected = new Set([thisKey]);
                graphData.links.forEach(l => {
                    if (l.sourceId === thisKey) connected.add(l.targetId);
                    if (l.targetId === thisKey) connected.add(l.sourceId);
                });
                entityG.selectAll('.bridges-entity-node')
                    .classed('dimmed', function () {
                        return !connected.has(_entityKeyFromPos(this, entityPositions));
                    });
                edgeG.selectAll('.bridges-graph-edge')
                    .classed('highlighted', function (d, i) {
                        const link = graphData.links[i];
                        return link && (link.sourceId === thisKey || link.targetId === thisKey);
                    });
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

    function _entityKeyFromPos(el, positions) {
        const t = d3.select(el).attr('transform');
        const m = t && t.match(/translate\(([\d.e+-]+),([\d.e+-]+)\)/);
        if (!m) return null;
        const px = parseFloat(m[1]), py = parseFloat(m[2]);
        for (const [key, pos] of Object.entries(positions)) {
            if (Math.abs(pos.x - px) < 0.5 && Math.abs(pos.y - py) < 0.5) return key;
        }
        return null;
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

        content.innerHTML = '<div class="text-center text-muted small py-3">' +
            '<span class="spinner-border spinner-border-sm me-1"></span> Loading bridges...</div>';
        if (status) status.style.display = 'none';
        if (graphContainer) graphContainer.style.display = 'none';
        if (toggle) toggle.style.display = 'none';

        try {
            const resp = await fetch('/settings/registry/bridges', { credentials: 'same-origin' });
            const data = await resp.json();

            if (!data.success) {
                content.innerHTML = '<div class="text-muted small py-3"><i class="bi bi-exclamation-triangle text-warning me-1"></i> ' +
                    escapeHtml(data.message || 'Could not load bridges') + '</div>';
                return;
            }

            const domains = data.domains || [];
            bridgesData = domains;
            const domainsWithBridges = domains.filter(d => (d.bridges || []).length > 0);
            const totalBridges = domains.reduce((sum, d) => sum + (d.bridges || []).length, 0);
            const bridgesTileCount = document.getElementById('homeCountBridges');
            if (bridgesTileCount) bridgesTileCount.textContent = String(totalBridges);

            if (totalBridges === 0) {
                content.innerHTML = '<div class="text-muted small py-3 text-center">' +
                    '<i class="bi bi-signpost-split me-1"></i> No bridges defined in any domain</div>';
                bridgesLoaded = true;
                return;
            }

            // Show view toggle
            if (toggle) toggle.style.display = '';

            // Populate shared summary bar (visible in both views)
            const summaryEl = document.getElementById('bridgesSummary');
            if (summaryEl) {
                summaryEl.innerHTML = '<div class="bridges-summary-bar">' +
                    '<div class="summary-item"><i class="bi bi-signpost-split text-primary"></i> ' +
                        '<span class="summary-value">' + totalBridges + '</span> bridge' + (totalBridges !== 1 ? 's' : '') + '</div>' +
                    '<div class="summary-item"><i class="bi bi-box text-secondary"></i> ' +
                        '<span class="summary-value">' + domainsWithBridges.length + '</span> context' + (domainsWithBridges.length !== 1 ? 's' : '') +
                        ' with bridges</div>' +
                    '<div class="summary-item"><i class="bi bi-globe text-secondary"></i> ' +
                        '<span class="summary-value">' + domains.length + '</span> total context' + (domains.length !== 1 ? 's' : '') + '</div>' +
                '</div>';
                summaryEl.style.display = '';
            }

            // Build table HTML
            let html = '';

            domains.forEach((d, idx) => {
                const bridges = d.bridges || [];
                const hasBridges = bridges.length > 0;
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
                    '<span class="badge ' + (hasBridges ? 'bg-primary' : 'bg-secondary') + ' bridge-count">' +
                        bridges.length + ' bridge' + (bridges.length !== 1 ? 's' : '') +
                    '</span>' +
                '</div>';

                html += '<div id="' + cardId + '" class="collapse bridges-domain-body">';

                if (!hasBridges) {
                    html += '<div class="bridge-no-bridges">No bridges defined</div>';
                } else {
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
            const graphModel = _buildGraphModel(domains);
            try {
                await _ensureD3();
                if (graphContainer) graphContainer.style.display = '';
                _applyBridgesView(_getBridgesView());
                // Defer render to next frame so the flex layout has computed dimensions
                requestAnimationFrame(() => {
                    requestAnimationFrame(() => {
                        _renderBridgesGraph(graphModel);
                    });
                });
            } catch (e) {
                console.warn('D3 graph not available, falling back to table view:', e);
                _applyBridgesView('table');
                if (toggle) toggle.style.display = 'none';
            }

        } catch (e) {
            console.error('Error loading bridges:', e);
            content.innerHTML = '<div class="text-danger small py-3">' +
                '<i class="bi bi-x-circle me-1"></i> Error loading bridges</div>';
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
