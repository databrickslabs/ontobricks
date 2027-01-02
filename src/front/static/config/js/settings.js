/**
 * OntoBricks - settings.js
 * Settings page JavaScript – sidebar layout; global Save persists all sections including triple store
 */

window.SIDEBAR_NAV_MANUAL_INIT = true;

document.addEventListener('DOMContentLoaded', function () {

    let currentWarehouseId = null;
    let currentDeltaWarehouseId = null;
    let effectiveDeltaWarehouseId = '';
    let deltaWarehouseOptions = [];
    let warehouseLocked = false;
    let buildWarehouseHydrated = false;
    let cloudFetchHydrated = false;
    let deltaWarehouseHydrated = false;
    // graphDbLoaded → the triple-store backend value is loaded (all the Back End
    // sub-page needs). graphEngineConfigLoaded → the graph engine + JSON config
    // textarea are loaded (needed by a Lakebase Save and by the heavy cascade).
    // graphDbHeavyLoaded → the remote Lakebase/Delta cascade + health have been
    // fetched (deferred until the Lakebase/Delta sections are opened).
    let graphDbLoaded = false;
    let graphEngineConfigLoaded = false;
    let graphDbHeavyLoaded = false;
    // Whether the analytics-job checkbox reflects the stored value yet. The
    // Save handler posts that checkbox from *every* section's Save button, and
    // its markup default is unchecked, so without this flag a hydration that
    // failed or had not resolved yet would make the next Save silently write
    // "off" over an admin's "on" — with no error and nobody touching the box.
    let analyticsJobHydrated = false;

    // Same guard for the Ontology Evaluate checkbox: it ships disabled and is only
    // enabled once the stored value is known, so an unread box is never saved.
    let evolutionHydrated = false;
    // Same guard for the Intelligence Communities checkbox. It ships *unchecked*
    // although the feature is on by default, so an unread box must never be
    // saved: that would silently turn the feature off for everyone.
    let communitiesHydrated = false;
    let patternsHydrated = false;
    // Same contract for the graph-read bounds: their inputs live in the Global
    // section but the Save handler posts them from every section, and a blank
    // input means "clear the admin override". Without the flag a failed
    // hydration would let an unrelated Save reset a configured bound.
    let graphLimitsHydrated = false;
    // Registry rebuilt on every loadLakebaseObjects call; keyed by domain base name.
    // Avoids embedding JSON in onclick HTML attributes (double quotes break the attribute).
    let _lkDomainRegistry = {};
    // Simulation object groups keyed by "domainBase::simId"; rebuilt with the domain registry.
    let _lkSimRegistry = {};
    // UC/Lakeflow objects keyed by domain base name; populated by loadLakebaseSyncObjects.
    let _lkUCRegistry = {};
    // UC analytics tables keyed by domain base name; populated by loadLakebaseAnalyticsObjects.
    let _lkAnalyticsRegistry = {};
    // Analytics groups matching no domain, keyed by slug; shown as the orphan card.
    let _lkOrphanRegistry = {};
    // Delta UC objects keyed by domain base name (triplestore_<safe>_V<n>).
    let _dtDomainRegistry = {};
    // Delta simulation groups keyed by "domainBase::simId".
    let _dtSimRegistry = {};
    // Analytics groups whose slug matches no domain, keyed by that slug.
    let _dtOrphanRegistry = {};
    function simulationSuffix(name) {
        const match = String(name || '').match(/__(sim|smu|sms|smp|smb|smo)_([a-z0-9]+)$/i);
        if (!match) return null;
        return { marker: match[1].toLowerCase(), id: match[2].toLowerCase() };
    }

    function simulationSectionHtml(domainKey, schema, simItems, registry, dropClass, dataAttr, rowHtml) {
        if (!simItems.length) return '';
        const bySim = {};
        simItems.forEach(function (o) {
            const sim = simulationSuffix(o.name);
            const sid = sim ? sim.id : 'simulation';
            if (!bySim[sid]) bySim[sid] = [];
            bySim[sid].push(o);
        });
        let html = '<div class="lk-sim-section">';
        html += '<div class="lk-sim-header">'
            + '<i class="bi bi-diagram-3 text-muted"></i>'
            + '<span>Simulations</span>'
            + '<span class="badge bg-secondary-subtle text-secondary-emphasis border">'
            + simItems.length + '</span></div>';
        html += '<table class="table table-hover align-middle ob-runs-table"><thead><tr>'
            + '<th class="lk-col-type">Type</th><th>Name</th>'
            + '<th class="text-end lk-col-action">Action</th>'
            + '</tr></thead><tbody>';
        Object.keys(bySim).sort().forEach(function (sid) {
            const bundle = [...bySim[sid]].sort(function (a, b) {
                if (a.kind === b.kind) return 0;
                return a.kind === 'view' ? -1 : 1;
            });
            registry[domainKey + '::' + sid] = {
                domain: domainKey,
                id: sid,
                schema: schema,
                items: bundle,
            };
            html += '<tr class="lk-sim-group-row">'
                + '<td colspan="2">'
                + '<span class="font-monospace">' + escapeHtmlSettings(sid) + '</span>'
                + '<span class="badge bg-secondary-subtle text-secondary-emphasis border ms-2">'
                + bundle.length + '</span></td>'
                + '<td class="text-end">'
                + '<button type="button" class="btn btn-sm btn-outline-danger lk-sim-delete-btn '
                + dropClass + '" ' + dataAttr + '="' + escapeHtmlSettings(domainKey + '::' + sid) + '"'
                + ' title="Drop this simulation sandbox and overlay">'
                + '<i class="bi bi-trash3 me-1"></i>Delete</button>'
                + '</td></tr>';
            bundle.forEach(function (o) { html += rowHtml(o); });
        });
        html += '</tbody></table></div>';
        return html;
    }

    const UI_BRANDING_DEFAULTS = {
        version: 1,
        app_title: 'OntoBricks',
        primary_color: '#737373',
        aurora_color: '#6B6B6B',
        button_primary_color: '#2272B4',
        button_secondary_color: '#11171C',
        logo_url: '/static/global/img/favicon.svg',
        logo_data_url: '',
        is_custom_logo: false,
        palette: {
            primary_rgb: '115, 115, 115',
            primary_dark: '#626262',
            primary_darker: '#515151',
            primary_light: 'rgba(115, 115, 115, 0.10)',
            hover: 'rgba(115, 115, 115, 0.06)',
            focus: 'rgba(115, 115, 115, 0.18)',
            on_primary: '#FFFFFF',
            selected_text: '#686868',
            aurora: '#6B6B6B',
            aurora_rgb: '107, 107, 107',
            aurora_dark: '#5B5B5B',
            gradient_end: '#6F6F6F',
            canvas_tint: '#F8F8F8',
            // Databricks button styles: Create (filled) and Share (outlined).
            button_primary: '#2272B4',
            button_primary_hover: '#1D619C',
            button_on_primary: '#FFFFFF',
            button_secondary: '#11171C',
            button_secondary_border: '#C6C9D1',
            button_secondary_hover: '#F0F1F3',
        },
    };
    // Settings → UI → Theme pickers for the two Databricks button styles.
    const BUTTON_COLOR_FIELDS = [
        {
            field: 'button_primary_color',
            key: 'primary',
            colorId: 'uiBrandingButtonPrimaryColor',
            hexId: 'uiBrandingButtonPrimaryHex',
            errorId: 'uiBrandingButtonPrimaryError',
            label: 'Create button',
        },
        {
            field: 'button_secondary_color',
            key: 'secondary',
            colorId: 'uiBrandingButtonSecondaryColor',
            hexId: 'uiBrandingButtonSecondaryHex',
            errorId: 'uiBrandingButtonSecondaryError',
            label: 'Share button',
        },
    ];
    let savedUIBranding = null;
    let draftUIBranding = null;
    let uiBrandingLoaded = false;
    let uiBrandingLoading = false;
    let uiBrandingDirty = false;
    let uiBrandingValid = false;
    let uiBrandingPendingLogoFile = null;
    let uiBrandingResetLogo = false;
    let uiBrandingObjectUrl = null;

    function escapeHtmlSettings(str) { return escapeHtml(str); }

    // The graph backend *selection* moved to a mandatory per-domain choice
    // (Context -> General -> Knowledge Graph tab). The Settings Graph DB pages
    // now only configure the engine *connections* (Lakebase / Neo4j / Delta).

    loadCurrentConfig();
    loadBaseUri();
    loadCurrentDefaultEmoji();

    loadRegistryCacheTtl();
    loadEditLockTtl();
    loadGraphLimits();
    loadDataAssetsImportLimit();
    loadExplorerPerTypeCap();
    loadAnalyticsJobEnabled();
    loadEvolutionEnabled();
    window.AllowedLlms?.load();
    loadCommunitiesEnabled();
    loadPatternsEnabled();
    // Preload the Delta warehouse selection + registry location so the Delta
    // panel reflects the saved SQL warehouse. Also preload graph_engine_config
    // so Neo4j / Lakebase connection forms hydrate from the registry before
    // the first Save (avoids wiping typed Neo4j URI/user on save-time load).
    loadDeltaWarehouseState()
        .then(() => { graphDbLoaded = true; })
        .catch((e) => console.log('Graph DB preload failed', e));
    loadGraphEngineConfig()
        .catch((e) => console.log('Graph engine config preload failed', e));
    initializeUIBrandingSection();

    // Ensure the Lakebase / Delta configuration panels are visible on load.
    applyGraphDbEnginePanels();
    setupSettingsTabRailAutoScroll();
    function scrollTabIntoRailViewport(target) {
        if (!target || typeof target.scrollIntoView !== 'function') return;
        target.scrollIntoView({
            block: 'nearest',
            inline: 'nearest',
        });
    }

    function setupSettingsTabRailAutoScroll() {
        ['deltaTabs', 'lakebaseTabs', 'neo4jTabs', 'settingsRunsTabs', 'healthTabs'].forEach((tabsId) => {
            const rail = document.getElementById(tabsId);
            if (!rail) return;

            const scrollSelected = (sourceTarget) => {
                const candidate = sourceTarget && sourceTarget.closest
                    ? sourceTarget.closest('[role="tab"]')
                    : null;
                const selected = candidate && rail.contains(candidate)
                    ? candidate
                    : rail.querySelector('[role="tab"][aria-selected="true"], .nav-link.active');
                if (selected) scrollTabIntoRailViewport(selected);
            };

            rail.addEventListener('shown.bs.tab', (event) => {
                scrollSelected(event.target);
            });
            rail.addEventListener('focusin', (event) => {
                scrollSelected(event.target);
            });
        });
    }


    // =====================================================================
    //  DATABRICKS TAB
    // =====================================================================

    async function loadCurrentConfig() {
        try {
            const response = await fetch('/settings/current', { credentials: 'same-origin' });
            const data = await response.json();

            const tokenBadge = document.getElementById('tokenBadge');
            const authModeDisplay = document.getElementById('authModeDisplay');

            if (data.auth_mode === 'oauth') {
                tokenBadge.className = 'badge bg-success';
                tokenBadge.innerHTML = '<i class="bi bi-shield-check"></i> OAuth configured';
                authModeDisplay.textContent = data.token || '';
                document.getElementById('tokenHelp').textContent = 'Using OAuth Service Principal (Databricks Apps mode)';
            } else if ((data.auth_mode === 'token' || data.auth_mode === 'pat') && data.token) {
                tokenBadge.className = 'badge bg-success';
                tokenBadge.innerHTML = '<i class="bi bi-check-circle"></i> Token configured';
                authModeDisplay.textContent = '';
                document.getElementById('tokenHelp').textContent = data.from_env ? 'From environment variable' : 'From session';
            } else if (data.auth_mode === 'app') {
                tokenBadge.className = 'badge bg-success';
                tokenBadge.innerHTML = '<i class="bi bi-cloud-check"></i> Databricks App';
                authModeDisplay.textContent = '';
                document.getElementById('tokenHelp').textContent = 'Using Databricks Apps authentication';
            } else {
                tokenBadge.className = 'badge bg-danger';
                tokenBadge.innerHTML = '<i class="bi bi-x-circle"></i> Not configured';
                authModeDisplay.textContent = '';
                document.getElementById('tokenHelp').innerHTML = '<i class="bi bi-exclamation-triangle text-warning"></i> Set DATABRICKS_TOKEN or use Databricks Apps';
            }

            currentWarehouseId = data.warehouse_id;
            warehouseLocked = !!data.warehouse_locked;
            const useCloudFetch = document.getElementById('useCloudFetch');
            if (useCloudFetch) {
                useCloudFetch.checked = data.use_cloud_fetch !== false;
                cloudFetchHydrated = true;
            }

            if (warehouseLocked) {
                const whSelect = document.getElementById('settingsWarehouseSelect');
                if (whSelect) {
                    whSelect.innerHTML = '<option value="' + escapeHtmlSettings(data.warehouse_id || '') + '" selected>'
                        + escapeHtmlSettings(data.warehouse_id || '(not set)') + '</option>';
                    whSelect.disabled = true;
                }
                const btnRefresh = document.getElementById('btnRefreshWarehouses');
                if (btnRefresh) btnRefresh.disabled = true;
                const whHelp = document.getElementById('warehouseHelp');
                if (whHelp) whHelp.innerHTML = '<i class="bi bi-lock-fill text-muted me-1"></i> Configured via Databricks App resource';
            } else {
                await loadWarehouseSelect(data.warehouse_id);
            }
            buildWarehouseHydrated = true;

            const hostDisplay = document.getElementById('currentHostDisplay');
            if (data.host) {
                hostDisplay.innerHTML = '<i class="bi bi-cloud text-success"></i> ' + escapeHtmlSettings(data.host);
            } else {
                hostDisplay.innerHTML = '<i class="bi bi-exclamation-circle text-warning"></i> Not configured';
            }

            if (data.from_env) {
                document.getElementById('envNotice').style.display = 'block';
            }
        } catch (error) {
            console.error('Error loading config:', error);
        }
    }

    async function loadWarehouseSelect(preselectId) {
        const select = document.getElementById('settingsWarehouseSelect');
        if (!select) return;

        try {
            const response = await fetch('/settings/warehouses', { credentials: 'same-origin' });
            const data = await response.json();

            select.innerHTML = '<option value="">-- Select a SQL Warehouse --</option>';

            if (data.warehouses && data.warehouses.length > 0) {
                data.warehouses.forEach(wh => {
                    const stateLabel = wh.state === 'RUNNING' ? ' (running)' : '';
                    const opt = document.createElement('option');
                    opt.value = wh.id;
                    opt.dataset.warehouseType = wh.warehouse_type || '';
                    if ((wh.warehouse_type || '').toUpperCase() === 'REYDEN') {
                        opt.disabled = true;
                        opt.textContent = wh.name + ' (Lakehouse//RT — query only)';
                    } else {
                        opt.textContent = wh.name + stateLabel;
                    }
                    select.appendChild(opt);
                });
            } else if (data.error) {
                select.innerHTML = '<option value="">Error: ' + escapeHtmlSettings(data.error) + '</option>';
            } else {
                select.innerHTML = '<option value="">No warehouses available</option>';
            }

            if (preselectId) {
                select.value = preselectId;
            }
        } catch (error) {
            console.error('Error loading warehouses:', error);
            select.innerHTML = '<option value="">Error loading warehouses</option>';
        }
    }

    document.getElementById('btnRefreshWarehouses')?.addEventListener('click', () => loadWarehouseSelect(currentWarehouseId));

    function warehouseNameFromSelect(select, warehouseId) {
        if (!select || !warehouseId) return '';
        const opt = Array.from(select.options).find((o) => o.value === warehouseId);
        if (!opt) return '';
        return opt.textContent
            .replace(/\s*\(running\)\s*$/i, '')
            .replace(/\s*\(saved\)\s*$/i, '')
            .trim();
    }

    function resolveDeltaWarehouseDisplayName(warehouseId) {
        if (!warehouseId) return '';
        return (
            warehouseNameFromSelect(document.getElementById('deltaWarehouseSelect'), warehouseId)
            || warehouseNameFromSelect(document.getElementById('deltaBuildWarehouseSelect'), warehouseId)
            || warehouseNameFromSelect(document.getElementById('settingsWarehouseSelect'), warehouseId)
            || warehouseId
        );
    }

    function appendWarehouseOption(select, warehouse, suffix = '') {
        const opt = document.createElement('option');
        opt.value = warehouse.id || '';
        opt.dataset.warehouseType = warehouse.warehouse_type || '';
        opt.textContent = (warehouse.name || warehouse.id || '(not configured)') + suffix;
        select.appendChild(opt);
    }

    function syncLakehouseWarehouseControls() {
        const buildSelect = document.getElementById('deltaBuildWarehouseSelect');
        const querySelect = document.getElementById('deltaWarehouseSelect');
        const useRt = !!document.getElementById('deltaUseSea')?.checked;
        const buildId = (currentWarehouseId || '').trim();
        if (!buildSelect || !querySelect) return;

        buildSelect.innerHTML = '';
        const buildPlaceholder = document.createElement('option');
        buildPlaceholder.value = '';
        buildPlaceholder.textContent = '— Select a Build SQL Warehouse —';
        buildSelect.appendChild(buildPlaceholder);
        deltaWarehouseOptions
            .filter((wh) => (wh.warehouse_type || '').toUpperCase() !== 'REYDEN')
            .forEach((wh) => {
                const stateLabel = wh.state === 'RUNNING' ? ' (running)' : '';
                appendWarehouseOption(buildSelect, wh, stateLabel);
            });
        const buildWarehouse = deltaWarehouseOptions.find((wh) => wh.id === buildId) || {
            id: buildId,
            name: buildId || '(not configured)',
        };
        if (
            buildId
            && !Array.from(buildSelect.options).some((option) => option.value === buildId)
        ) {
            appendWarehouseOption(buildSelect, buildWarehouse, ' (saved)');
        }
        buildSelect.value = buildId;

        querySelect.innerHTML = '';
        if (!useRt) {
            appendWarehouseOption(querySelect, buildWarehouse);
            querySelect.value = buildId;
        } else {
            const placeholder = document.createElement('option');
            placeholder.value = '';
            placeholder.textContent = '— Select a Lakehouse//RT warehouse —';
            querySelect.appendChild(placeholder);
            deltaWarehouseOptions
                .filter((wh) => wh.id !== buildId)
                .forEach((wh) => {
                    const stateLabel = wh.state === 'RUNNING' ? ' (running)' : '';
                    appendWarehouseOption(querySelect, wh, stateLabel);
                });
            querySelect.value = currentDeltaWarehouseId || '';
        }
        querySelect.disabled = !useRt;
        setDeltaWarehouseStatus();
    }

    function setDeltaWarehouseStatus() {
        const effectiveEl = document.getElementById('deltaEffectiveWarehouse');
        if (!effectiveEl) return;

        const useRt = !!document.getElementById('deltaUseSea')?.checked;
        const selectedId = (
            document.getElementById('deltaWarehouseSelect')?.value
            || currentDeltaWarehouseId
            || ''
        ).trim();
        if (useRt && selectedId) {
            const name = resolveDeltaWarehouseDisplayName(selectedId);
            effectiveEl.textContent =
                'Lakehouse//RT queries use: ' + name;
            return;
        }
        if (useRt) {
            effectiveEl.textContent = 'Select a Lakehouse//RT Query SQL Warehouse.';
            return;
        }

        const fallbackId = (currentWarehouseId || '').trim();
        if (fallbackId) {
            const name = resolveDeltaWarehouseDisplayName(fallbackId);
            effectiveEl.textContent =
                'Queries use the Build SQL Warehouse: ' + name;
            return;
        }

        effectiveEl.textContent = 'No SQL warehouse configured.';
    }

    function setDeltaWarehouseLoading(loading) {
        const loadingEl = document.getElementById('deltaWarehouseLoading');
        const controls = document.getElementById('deltaWarehouseControls');
        const buildSelect = document.getElementById('deltaBuildWarehouseSelect');
        const select = document.getElementById('deltaWarehouseSelect');
        const refreshBtn = document.getElementById('btnRefreshDeltaWarehouses');
        const applyBtn = document.getElementById('btnApplyDeltaWarehouse');
        const useRt = !!document.getElementById('deltaUseSea')?.checked;
        if (loadingEl) loadingEl.classList.toggle('d-none', !loading);
        if (controls) controls.classList.toggle('d-none', loading);
        if (buildSelect) buildSelect.disabled = loading;
        if (select) select.setAttribute('aria-busy', loading ? 'true' : 'false');
        if (select) select.disabled = loading || !useRt;
        if (refreshBtn) refreshBtn.disabled = loading || !useRt;
        if (applyBtn) applyBtn.disabled = loading;
    }

    async function loadDeltaWarehouseSelect(preselectId, effectiveId) {
        const select = document.getElementById('deltaWarehouseSelect');
        if (!select) return;
        setDeltaWarehouseLoading(true);

        try {
            const response = await fetch('/settings/warehouses', { credentials: 'same-origin' });
            const data = await response.json();
            deltaWarehouseOptions = data.warehouses || [];
            currentDeltaWarehouseId = preselectId || '';
            effectiveDeltaWarehouseId = effectiveId || currentWarehouseId || '';
            syncLakehouseWarehouseControls();
            deltaWarehouseHydrated = true;
        } catch (error) {
            console.error('Error loading Delta warehouses:', error);
            select.innerHTML = '<option value="">Error loading warehouses</option>';
        } finally {
            setDeltaWarehouseLoading(false);
        }
    }

    document.getElementById('btnRefreshDeltaWarehouses')?.addEventListener(
        'click',
        () => loadDeltaWarehouseSelect(currentDeltaWarehouseId, effectiveDeltaWarehouseId)
    );
    document.getElementById('dttab-warehouse')?.addEventListener('shown.bs.tab', async function () {
        setGraphDbHeavyLoading(true);
        try {
            await loadDeltaWarehouseSelect(
                currentDeltaWarehouseId,
                effectiveDeltaWarehouseId
            );
        } finally {
            setGraphDbHeavyLoading(false);
        }
    });
    document.getElementById('deltaUseSea')?.addEventListener('change', function () {
        if (!this.checked) currentDeltaWarehouseId = '';
        syncLakehouseWarehouseControls();
        setDeltaWarehouseLoading(false);
    });
    document.getElementById('deltaWarehouseSelect')?.addEventListener('change', function () {
        currentDeltaWarehouseId = this.value || '';
        setDeltaWarehouseStatus();
    });
    document.getElementById('deltaBuildWarehouseSelect')?.addEventListener('change', function () {
        currentWarehouseId = this.value || '';
        if (!document.getElementById('deltaUseSea')?.checked) {
            currentDeltaWarehouseId = '';
        }
        syncLakehouseWarehouseControls();
        setDeltaWarehouseLoading(false);
    });

    async function saveBuildWarehouseSelection(errors) {
        const lakehouseBuild = document.getElementById('deltaBuildWarehouseSelect');
        const globalBuild = document.getElementById('settingsWarehouseSelect');
        const buildSelect = lakehouseBuild?.value ? lakehouseBuild : globalBuild;
        if (!buildSelect) return false;
        const warehouseId = buildSelect.value || '';
        if (!warehouseId) {
            if (errors) errors.push('Select a Build SQL Warehouse');
            return false;
        }
        const selected = Array.from(buildSelect.options)
            .find((option) => option.value === warehouseId);
        const warehouseType = selected?.dataset?.warehouseType || '';
        try {
            const resp = await fetch('/settings/select-build-warehouse', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({
                    warehouse_id: warehouseId,
                    warehouse_type: warehouseType,
                }),
            });
            const result = await resp.json();
            if (!resp.ok || !result.success) {
                const msg = result.message || result.detail || 'Failed to save Build warehouse';
                if (errors) errors.push('Build warehouse: ' + msg);
                return false;
            }
            currentWarehouseId = result.warehouse_id || warehouseId;
            return true;
        } catch (e) {
            if (errors) errors.push('Build warehouse: ' + e.message);
            return false;
        }
    }

    async function saveDeltaWarehouseSelection(errors) {
        const querySelect = document.getElementById('deltaWarehouseSelect');
        const seaEl = document.getElementById('deltaUseSea');
        if (!querySelect || !seaEl) return false;
        const useRt = !!seaEl.checked;
        const warehouseId = useRt ? querySelect.value : '';
        if (useRt && !warehouseId) {
            if (errors) errors.push('Select a Query SQL Warehouse for Lakehouse//RT');
            return false;
        }
        if (useRt && warehouseId === currentWarehouseId) {
            if (errors) {
                errors.push(
                    'Query SQL Warehouse must be different from the Build SQL Warehouse'
                );
            }
            return false;
        }
        try {
            const resp = await fetch('/settings/select-delta-warehouse', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ warehouse_id: warehouseId, use_sea: useRt }),
            });
            const result = await resp.json();
            if (!resp.ok || !result.success) {
                const msg = result.message || result.detail || 'Failed to save Lakehouse warehouse';
                if (errors) errors.push('Lakehouse warehouse: ' + msg);
                return false;
            }
            currentDeltaWarehouseId = result.delta_warehouse_id || '';
            if (seaEl) seaEl.checked = !!result.use_sea;
            syncLakehouseWarehouseControls();
            setDeltaWarehouseLoading(false);
            return true;
        } catch (e) {
            if (errors) errors.push('Lakehouse warehouse: ' + e.message);
            return false;
        }
    }

    document.getElementById('btnApplyDeltaWarehouse')?.addEventListener('click', async function () {
        const btn = this;
        const select = document.getElementById('deltaWarehouseSelect');
        if (!select) return;
        btn.disabled = true;
        const errors = [];
        const buildOk = await saveBuildWarehouseSelection(errors);
        const ok = buildOk && await saveDeltaWarehouseSelection(errors);
        btn.disabled = false;
        if (ok) {
            showNotification(
                currentDeltaWarehouseId
                    ? 'Lakehouse SQL Warehouse saved to registry'
                    : 'Lakehouse warehouse cleared — using Build SQL Warehouse',
                'success',
                2500
            );
        } else if (errors.length) {
            showNotification(errors[0], 'error');
        }
    });

    document.getElementById('btnTestConnection')?.addEventListener('click', async function () {
        const whId = document.getElementById('settingsWarehouseSelect').value || currentWarehouseId;
        const resultDiv = document.getElementById('connectionResult');

        if (!whId) {
            showNotification('Please select a SQL Warehouse first', 'warning');
            return;
        }

        resultDiv.style.display = 'block';
        resultDiv.innerHTML = '<div class="alert alert-info"><i class="bi bi-hourglass-split"></i> Testing connection...</div>';

        try {
            const response = await fetch('/settings/test-connection', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ warehouse_id: whId })
            });
            const result = await response.json();

            if (result.success) {
                resultDiv.innerHTML = `<div class="alert alert-success"><i class="bi bi-check-circle"></i> ${result.message}</div>`;
            } else {
                resultDiv.innerHTML = `<div class="alert alert-danger"><i class="bi bi-x-circle"></i> ${result.message}</div>`;
            }
        } catch (error) {
            resultDiv.innerHTML = `<div class="alert alert-danger"><i class="bi bi-x-circle"></i> Error: ${error.message}</div>`;
        }
    });

    // =====================================================================
    //  GLOBAL TAB – Base URI
    // =====================================================================

    async function loadBaseUri() {
        try {
            const response = await fetch('/settings/get-base-uri', { credentials: 'same-origin' });
            const result = await response.json();
            if (result.success && result.base_uri) {
                document.getElementById('baseUriDefault').value = result.base_uri;
            }
        } catch (error) {
            console.log('Using default base URI');
        }
    }

    // =====================================================================
    //  GLOBAL TAB – Registry Cache TTL
    // =====================================================================

    async function loadRegistryCacheTtl() {
        try {
            const resp = await fetch('/settings/get-registry-cache-ttl', { credentials: 'same-origin' });
            const result = await resp.json();
            if (result.success && result.registry_cache_ttl != null) {
                document.getElementById('registryCacheTtl').value = result.registry_cache_ttl;
            }
        } catch (error) {
            console.log('Using default registry cache TTL');
        }
    }

    // =====================================================================
    //  GLOBAL TAB – Edit Lock Lease TTL (stored in seconds, shown in minutes)
    // =====================================================================

    async function loadEditLockTtl() {
        const input = document.getElementById('editLockTtlMin');
        if (!input) return;
        try {
            const resp = await fetch('/settings/edit-lock-ttl', { credentials: 'same-origin' });
            const result = await resp.json();
            if (result.success && result.edit_lock_ttl_s != null) {
                input.value = Math.round(result.edit_lock_ttl_s / 60);
            }
        } catch (error) {
            console.log('Using default edit-lock lease TTL');
        }
    }

    async function loadAnalyticsJobEnabled() {
        const input = document.getElementById('analyticsJobEnabled');
        if (!input) return;
        const note = document.getElementById('analyticsJobEnabledSource');
        // Inert until the stored value arrives, so the unchecked markup default
        // is never mistaken for a setting the user can act on.
        analyticsJobHydrated = false;
        input.disabled = true;
        try {
            const resp = await fetch('/settings/analytics-job-enabled', { credentials: 'same-origin' });
            const result = await resp.json();
            if (!result.success) return;
            input.checked = !!result.analytics_job_enabled;
            analyticsJobHydrated = true;
            input.disabled = false;
            // Say where the value came from: an unconfigured toggle tracks the
            // deployment default, and a bare checkbox would imply someone chose it.
            if (note) {
                note.innerHTML = result.source === 'admin'
                    ? '<i class="bi bi-person-check me-1"></i>Set by an admin.'
                    : '<i class="bi bi-gear me-1"></i>Not configured — following the deployment '
                      + 'default (<code>ONTOBRICKS_ANALYTICS_JOB_ENABLED</code> = '
                      + (result.env_default ? 'true' : 'false') + '). Saving here overrides it.';
            }
        } catch (error) {
            console.log('Could not read the analytics job setting', error);
        } finally {
            // A failed read leaves the box disabled and says so, rather than
            // showing a plausible-looking "off" the next Save would persist.
            if (!analyticsJobHydrated && note) {
                note.innerHTML = '<i class="bi bi-exclamation-triangle me-1"></i>'
                    + 'Could not read the current setting, so it cannot be changed '
                    + 'from this page. Reload to try again.';
            }
        }
    }

    async function loadEvolutionEnabled() {
        const input = document.getElementById('evolutionEnabled');
        if (!input) return;
        const note = document.getElementById('evolutionEnabledNote');
        evolutionHydrated = false;
        input.disabled = true;
        try {
            const resp = await fetch('/settings/evolution-enabled', { credentials: 'same-origin' });
            const result = await resp.json();
            if (!result.success) return;
            input.checked = !!result.evolution_enabled;
            evolutionHydrated = true;
            input.disabled = false;
            if (note) note.textContent = '';
        } catch (error) {
            console.log('Could not read the Evaluate setting', error);
        } finally {
            if (!evolutionHydrated && note) {
                note.innerHTML = '<i class="bi bi-exclamation-triangle me-1"></i>'
                    + 'Could not read the current setting, so it cannot be changed '
                    + 'from this page. Reload to try again.';
            }
        }
    }

    async function loadCommunitiesEnabled() {
        const input = document.getElementById('communitiesEnabled');
        if (!input) return;
        const note = document.getElementById('communitiesEnabledNote');
        communitiesHydrated = false;
        input.disabled = true;
        try {
            const resp = await fetch('/settings/communities-enabled', { credentials: 'same-origin' });
            const result = await resp.json();
            if (!result.success) return;
            input.checked = !!result.communities_enabled;
            communitiesHydrated = true;
            input.disabled = false;
            if (note) note.textContent = '';
        } catch (error) {
            console.log('Could not read the Communities setting', error);
        } finally {
            if (!communitiesHydrated && note) {
                note.innerHTML = '<i class="bi bi-exclamation-triangle me-1"></i>'
                    + 'Could not read the current setting, so it cannot be changed '
                    + 'from this page. Reload to try again.';
            }
        }
    }

    async function loadPatternsEnabled() {
        const input = document.getElementById('patternsEnabled');
        if (!input) return;
        const note = document.getElementById('patternsEnabledNote');
        patternsHydrated = false;
        input.disabled = true;
        try {
            const resp = await fetch('/settings/patterns-enabled', { credentials: 'same-origin' });
            const result = await resp.json();
            if (!result.success) return;
            input.checked = !!result.patterns_enabled;
            patternsHydrated = true;
            input.disabled = false;
            if (note) note.textContent = '';
        } catch (error) {
            console.log('Could not read the Patterns setting', error);
        } finally {
            if (!patternsHydrated && note) {
                note.innerHTML = '<i class="bi bi-exclamation-triangle me-1"></i>'
                    + 'Could not read the current setting, so it cannot be changed '
                    + 'from this page. Reload to try again.';
            }
        }
    }


    // =====================================================================
    //  GLOBAL TAB – Default Emoji Picker (uses shared EmojiPicker module)
    // =====================================================================

    async function loadCurrentDefaultEmoji() {
        try {
            const response = await fetch('/settings/get-default-emoji', { credentials: 'same-origin' });
            const result = await response.json();
            if (result.success && result.emoji) {
                document.getElementById('currentDefaultEmoji').textContent = result.emoji;
            }
        } catch (error) {
            console.log('Using default emoji');
        }
    }

    async function selectDefaultEmoji(emoji, options) {
        const notify = !options || options.notify !== false;
        try {
            const response = await fetch('/settings/set-default-emoji', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ emoji })
            });
            const result = await response.json();
            if (result.success) {
                document.getElementById('currentDefaultEmoji').textContent = emoji;
                if (notify) {
                    showNotification('Default entity icon updated to ' + emoji, 'success', 2000);
                }
            } else {
                showNotification('Error: ' + result.message, 'error');
            }
        } catch (error) {
            showNotification('Error saving default emoji: ' + error.message, 'error');
        }
    }

    const changeBtn = document.getElementById('changeDefaultEmoji');
    if (changeBtn) {
        EmojiPicker.create({
            triggerEl:   changeBtn,
            previewEl:   document.getElementById('currentDefaultEmoji'),
            containerEl: document.getElementById('defaultEmojiPickerMount'),
            showSearch:  false,
            onSelect:    function (emoji) { selectDefaultEmoji(emoji); }
        });
    }

    // =====================================================================
    //  UI TAB – Branding and Theme
    // =====================================================================

    function parseHexColor(value) {
        const normalized = String(value || '').trim().toUpperCase();
        return /^#[0-9A-F]{6}$/.test(normalized) ? normalized : null;
    }

    function hexToRgb(hexColor) {
        const normalized = parseHexColor(hexColor);
        if (!normalized) return null;
        return [
            parseInt(normalized.slice(1, 3), 16),
            parseInt(normalized.slice(3, 5), 16),
            parseInt(normalized.slice(5, 7), 16),
        ];
    }

    function rgbToHex(rgb) {
        const chan = (value) => Math.max(0, Math.min(255, Math.round(value))).toString(16).padStart(2, '0').toUpperCase();
        return `#${chan(rgb[0])}${chan(rgb[1])}${chan(rgb[2])}`;
    }

    function mixWithBlack(rgb, ratio) {
        const scale = 1 - ratio;
        return rgb.map((channel) => Math.round(channel * scale));
    }

    function srgbToLinear(channel) {
        const value = channel / 255;
        if (value <= 0.03928) return value / 12.92;
        return ((value + 0.055) / 1.055) ** 2.4;
    }

    function relativeLuminance(rgb) {
        return (
            0.2126 * srgbToLinear(rgb[0])
            + 0.7152 * srgbToLinear(rgb[1])
            + 0.0722 * srgbToLinear(rgb[2])
        );
    }

    function contrastRatio(left, right) {
        const l1 = relativeLuminance(left);
        const l2 = relativeLuminance(right);
        const light = Math.max(l1, l2);
        const dark = Math.min(l1, l2);
        return (light + 0.05) / (dark + 0.05);
    }

    function chooseOnPrimary(primaryRgb) {
        const dark = [17, 24, 39];
        const white = [255, 255, 255];
        const darkRatio = contrastRatio(primaryRgb, dark);
        const whiteRatio = contrastRatio(primaryRgb, white);
        const bestColor = darkRatio >= whiteRatio ? '#111827' : '#FFFFFF';
        const bestRatio = bestColor === '#111827' ? darkRatio : whiteRatio;
        if (bestRatio < 4.5) {
            const blackRatio = contrastRatio(primaryRgb, [0, 0, 0]);
            if (blackRatio > bestRatio) return '#000000';
        }
        return bestColor;
    }

    function normalizeTitle(value) {
        return String(value || '').trim();
    }

    function titleCodePointLength(value) {
        return Array.from(normalizeTitle(value)).length;
    }

    function compositeOnWarmSurface(primaryRgb, alpha) {
        const warm = [255, 248, 239];
        return [
            Math.round(primaryRgb[0] * alpha + warm[0] * (1 - alpha)),
            Math.round(primaryRgb[1] * alpha + warm[1] * (1 - alpha)),
            Math.round(primaryRgb[2] * alpha + warm[2] * (1 - alpha)),
        ];
    }

    function deriveSelectedText(primaryRgb) {
        const selectedBg = compositeOnWarmSurface(primaryRgb, 0.10);
        if (contrastRatio(primaryRgb, selectedBg) >= 4.5) {
            return rgbToHex(primaryRgb);
        }
        for (let step = 1; step <= 20; step++) {
            const candidate = mixWithBlack(primaryRgb, Math.min(1, step * 0.05));
            if (contrastRatio(candidate, selectedBg) >= 4.5) {
                return rgbToHex(candidate);
            }
        }
        return '#111827';
    }

    // Aurora accent + gradient/canvas-tint derivation. Mirrors
    // back.core.helpers.UIBranding exactly so the browser preview and the
    // server-rendered first paint never disagree.

    function rgbToHsl(rgb) {
        const r = rgb[0] / 255, g = rgb[1] / 255, b = rgb[2] / 255;
        const mx = Math.max(r, g, b), mn = Math.min(r, g, b);
        const l = (mx + mn) / 2;
        if (mx === mn) return [0, 0, l];
        const d = mx - mn;
        const s = l > 0.5 ? d / (2 - mx - mn) : d / (mx + mn);
        let h;
        if (mx === r) h = (g - b) / d + (g < b ? 6 : 0);
        else if (mx === g) h = (b - r) / d + 2;
        else h = (r - g) / d + 4;
        return [h * 60, s, l];
    }

    function hueToChannel(p, q, t) {
        let tt = t;
        if (tt < 0) tt += 1;
        if (tt > 1) tt -= 1;
        if (tt < 1 / 6) return p + (q - p) * 6 * tt;
        if (tt < 1 / 2) return q;
        if (tt < 2 / 3) return p + (q - p) * (2 / 3 - tt) * 6;
        return p;
    }

    function hslToRgb(h, s, l) {
        if (s === 0) {
            const channel = Math.round(l * 255);
            return [channel, channel, channel];
        }
        const q = l < 0.5 ? l * (1 + s) : l + s - l * s;
        const p = 2 * l - q;
        const hh = h / 360;
        const r = hueToChannel(p, q, hh + 1 / 3);
        const g = hueToChannel(p, q, hh);
        const b = hueToChannel(p, q, hh - 1 / 3);
        return [r, g, b].map((c) => Math.max(0, Math.min(255, Math.round(c * 255))));
    }

    const AURORA_HUE_SHIFT_DEG = -51.0;
    const AURORA_SATURATION_RANGE = [0.45, 0.75];
    const AURORA_LIGHTNESS_RANGE = [0.40, 0.50];
    const GRADIENT_MIX_RATIO = 0.45;

    function deriveAuroraHex(primaryRgb) {
        let [h, s, l] = rgbToHsl(primaryRgb);
        h = (h + AURORA_HUE_SHIFT_DEG + 360) % 360;
        s = Math.min(AURORA_SATURATION_RANGE[1], Math.max(AURORA_SATURATION_RANGE[0], s));
        l = Math.min(AURORA_LIGHTNESS_RANGE[1], Math.max(AURORA_LIGHTNESS_RANGE[0], l));
        return rgbToHex(hslToRgb(h, s, l));
    }

    function mixColors(rgbA, rgbB, ratio) {
        return rgbA.map((channel, i) => Math.max(0, Math.min(255, Math.round(channel * (1 - ratio) + rgbB[i] * ratio))));
    }

    function deriveGradientEnd(primaryRgb, auroraRgb, onPrimaryHex) {
        const mixed = mixColors(primaryRgb, auroraRgb, GRADIENT_MIX_RATIO);
        const onPrimaryRgb = hexToRgb(onPrimaryHex);
        if (contrastRatio(mixed, onPrimaryRgb) >= 4.5) return rgbToHex(mixed);
        const target = onPrimaryHex.toUpperCase() === '#FFFFFF' ? [0, 0, 0] : [255, 255, 255];
        for (let step = 1; step <= 20; step++) {
            const candidate = mixColors(mixed, target, Math.min(1, step * 0.05));
            if (contrastRatio(candidate, onPrimaryRgb) >= 4.5) return rgbToHex(candidate);
        }
        return rgbToHex(primaryRgb);
    }

    function deriveCanvasTint(primaryRgb) {
        const white = [255, 255, 255];
        const composited = primaryRgb.map((channel, i) => Math.round(channel * 0.05 + white[i] * 0.95));
        return rgbToHex(composited);
    }

    // Mirrors back.core.helpers.UIBranding.derive_button_palette. Defaults use the
    // published Databricks hex values; custom colors get derived companions.
    function deriveButtonPalette(buttonPrimaryColor, buttonSecondaryColor) {
        const defaults = UI_BRANDING_DEFAULTS.palette;
        const primaryHex = parseHexColor(buttonPrimaryColor) || UI_BRANDING_DEFAULTS.button_primary_color;
        const secondaryHex = parseHexColor(buttonSecondaryColor) || UI_BRANDING_DEFAULTS.button_secondary_color;
        const primaryRgb = hexToRgb(primaryHex);
        const secondaryRgb = hexToRgb(secondaryHex);
        const white = [255, 255, 255];
        const isDefaultPrimary = primaryHex === UI_BRANDING_DEFAULTS.button_primary_color;
        const isDefaultSecondary = secondaryHex === UI_BRANDING_DEFAULTS.button_secondary_color;
        const secondaryHover = secondaryRgb.map((channel, i) => Math.round(channel * 0.06 + white[i] * 0.94));
        return {
            button_primary: primaryHex,
            button_primary_hover: isDefaultPrimary
                ? defaults.button_primary_hover
                : rgbToHex(mixWithBlack(primaryRgb, 0.14)),
            button_on_primary: chooseOnPrimary(primaryRgb),
            button_secondary: secondaryHex,
            button_secondary_border: isDefaultSecondary
                ? defaults.button_secondary_border
                : rgbToHex(mixColors(secondaryRgb, white, 0.76)),
            button_secondary_hover: isDefaultSecondary
                ? defaults.button_secondary_hover
                : rgbToHex(secondaryHover),
        };
    }

    function deriveBrandPalette(primaryColor, auroraColor, buttonPrimaryColor, buttonSecondaryColor) {
        const rgb = hexToRgb(primaryColor);
        if (!rgb) return { ...UI_BRANDING_DEFAULTS.palette };
        const csv = `${rgb[0]}, ${rgb[1]}, ${rgb[2]}`;
        const onPrimary = chooseOnPrimary(rgb);
        const auroraHex = parseHexColor(auroraColor) || deriveAuroraHex(rgb);
        const auroraRgb = hexToRgb(auroraHex);
        const auroraCsv = `${auroraRgb[0]}, ${auroraRgb[1]}, ${auroraRgb[2]}`;
        return {
            primary_rgb: csv,
            primary_dark: rgbToHex(mixWithBlack(rgb, 0.15)),
            primary_darker: rgbToHex(mixWithBlack(rgb, 0.30)),
            primary_light: `rgba(${csv}, 0.10)`,
            hover: `rgba(${csv}, 0.06)`,
            focus: `rgba(${csv}, 0.18)`,
            on_primary: onPrimary,
            selected_text: deriveSelectedText(rgb),
            aurora: auroraHex,
            aurora_rgb: auroraCsv,
            aurora_dark: rgbToHex(mixWithBlack(auroraRgb, 0.15)),
            gradient_end: deriveGradientEnd(rgb, auroraRgb, onPrimary),
            canvas_tint: deriveCanvasTint(rgb),
            ...deriveButtonPalette(buttonPrimaryColor, buttonSecondaryColor),
        };
    }

    // Full palette for a draft, so button colors survive primary/Aurora edits.
    function draftPalette(draft) {
        return deriveBrandPalette(
            draft.primary_color,
            draft.aurora_color,
            draft.button_primary_color,
            draft.button_secondary_color,
        );
    }

    function effectiveButtonColors(branding) {
        return {
            primary: parseHexColor(branding?.button_primary_color) || UI_BRANDING_DEFAULTS.button_primary_color,
            secondary: parseHexColor(branding?.button_secondary_color) || UI_BRANDING_DEFAULTS.button_secondary_color,
        };
    }

    function cloneUIBranding(branding) {
        return JSON.parse(JSON.stringify(branding));
    }

    function normalizeUIBrandingDraft(raw) {
        const source = raw || {};
        const title = normalizeTitle(source.app_title || '');
        const normalizedTitle = title || UI_BRANDING_DEFAULTS.app_title;
        const normalizedColor = parseHexColor(source.primary_color) || UI_BRANDING_DEFAULTS.primary_color;
        const normalizedAurora = parseHexColor(source.aurora_color) || UI_BRANDING_DEFAULTS.aurora_color;
        const buttons = effectiveButtonColors(source);
        const fallback = deriveBrandPalette(normalizedColor, normalizedAurora, buttons.primary, buttons.secondary);
        const palette = source.palette && source.palette.primary_rgb ? source.palette : fallback;
        const normalizedPalette = {};
        Object.keys(fallback).forEach((key) => {
            normalizedPalette[key] = String(palette[key] || fallback[key]);
        });
        return {
            version: Number(source.version || 1),
            app_title: normalizedTitle,
            primary_color: normalizedColor,
            aurora_color: normalizedAurora,
            button_primary_color: buttons.primary,
            button_secondary_color: buttons.secondary,
            logo_data_url: String(source.logo_data_url || ''),
            logo_url: String(source.logo_url || source.logo_data_url || UI_BRANDING_DEFAULTS.logo_url),
            is_custom_logo: Boolean(source.is_custom_logo || source.logo_data_url),
            palette: normalizedPalette,
        };
    }

    function showUIBrandingStatus(message, level) {
        const statusEl = document.getElementById('uiBrandingStatus');
        if (!statusEl) return;
        statusEl.className = 'alert py-2 px-3 mb-3 small';
        if (!message) {
            statusEl.classList.add('d-none');
            statusEl.textContent = '';
            return;
        }
        if (level === 'error') {
            statusEl.classList.add('alert-danger');
        } else if (level === 'success') {
            statusEl.classList.add('alert-success');
        } else {
            statusEl.classList.add('alert-info');
        }
        statusEl.classList.remove('d-none');
        statusEl.textContent = message;
    }

    function clearUIBrandingPreviewObjectUrl() {
        if (uiBrandingObjectUrl) {
            URL.revokeObjectURL(uiBrandingObjectUrl);
            uiBrandingObjectUrl = null;
        }
    }

    function setAllBrandIconSources(nextUrl, nextTitle) {
        document.querySelectorAll('[data-brand-icon]').forEach((img) => {
            if (nextUrl) img.src = nextUrl;
            if (img.alt !== '') img.alt = nextTitle;
        });
        const navImg = document.getElementById('brandLogoImg');
        if (navImg) {
            if (nextUrl) navImg.src = nextUrl;
            navImg.alt = nextTitle;
        }
        document.querySelectorAll('link[rel~="icon"], link[rel="shortcut icon"]').forEach((link) => {
            if (nextUrl) link.setAttribute('href', nextUrl);
        });
    }

    function updateBrandingSwatchAccessibility(primaryColor, palette) {
        const labels = [
            { id: 'uiSwatchPrimary', name: 'Primary', value: primaryColor },
            { id: 'uiSwatchHover', name: 'Hover', value: palette.hover },
            { id: 'uiSwatchLight', name: 'Selected', value: palette.primary_light },
            { id: 'uiSwatchFocus', name: 'Focus Ring', value: palette.focus },
            { id: 'uiSwatchOnPrimary', name: 'On Primary', value: palette.on_primary },
            { id: 'uiSwatchAurora', name: 'Aurora', value: palette.aurora },
        ];
        labels.forEach((item) => {
            const el = document.getElementById(item.id);
            if (!el) return;
            const semanticValue = `${item.name} color ${item.value}`;
            el.setAttribute('aria-label', semanticValue);
            el.setAttribute('title', semanticValue);
        });
    }

    function previewUIBranding(draft) {
        const titleText = String(draft.app_title || UI_BRANDING_DEFAULTS.app_title);
        const section = document.getElementById('ui-section');
        const palette = draft.palette || deriveBrandPalette(draft.primary_color);
        const logoUrl = draft.preview_logo_url || draft.logo_url || UI_BRANDING_DEFAULTS.logo_url;

        const brandTitleEl = document.getElementById('brandTitleText');
        if (brandTitleEl) brandTitleEl.textContent = titleText;
        document.querySelectorAll('[data-brand-title]').forEach((el) => {
            el.textContent = titleText;
        });
        const titleEl = document.querySelector('title');
        if (titleEl && typeof titleEl.textContent === 'string') {
            const idx = titleEl.textContent.lastIndexOf(' - ');
            titleEl.textContent = idx >= 0
                ? `${titleEl.textContent.slice(0, idx)} - ${titleText}`
                : titleText;
        }

        document.documentElement.style.setProperty('--db-primary', draft.primary_color);
        document.documentElement.style.setProperty('--db-primary-rgb', palette.primary_rgb);
        document.documentElement.style.setProperty('--db-primary-dark', palette.primary_dark);
        document.documentElement.style.setProperty('--db-primary-darker', palette.primary_darker);
        document.documentElement.style.setProperty('--db-primary-light', palette.primary_light);
        document.documentElement.style.setProperty('--db-hover-indigo', palette.hover);
        document.documentElement.style.setProperty('--db-focus-ring', `0 0 0 0.2rem ${palette.focus}`);
        document.documentElement.style.setProperty('--db-on-primary', palette.on_primary);
        document.documentElement.style.setProperty('--db-primary-selected-text', palette.selected_text);
        document.documentElement.style.setProperty('--db-aurora', palette.aurora);
        document.documentElement.style.setProperty('--db-aurora-rgb', palette.aurora_rgb);
        document.documentElement.style.setProperty('--db-aurora-dark', palette.aurora_dark);
        document.documentElement.style.setProperty('--db-gradient-end', palette.gradient_end);
        document.documentElement.style.setProperty('--db-canvas-warm', palette.canvas_tint);
        document.documentElement.style.setProperty('--db-shadow-primary', `0 8px 20px rgba(${palette.primary_rgb}, 0.35)`);
        document.documentElement.style.setProperty('--db-btn-primary', palette.button_primary);
        document.documentElement.style.setProperty('--db-btn-primary-hover', palette.button_primary_hover);
        document.documentElement.style.setProperty('--db-btn-primary-on', palette.button_on_primary);
        document.documentElement.style.setProperty('--db-btn-secondary', palette.button_secondary);
        document.documentElement.style.setProperty('--db-btn-secondary-border', palette.button_secondary_border);
        document.documentElement.style.setProperty('--db-btn-secondary-hover', palette.button_secondary_hover);

        if (section) {
            section.style.setProperty('--ui-preview-primary', draft.primary_color);
            section.style.setProperty('--ui-preview-primary-rgb', palette.primary_rgb);
            section.style.setProperty('--ui-preview-primary-dark', palette.primary_dark);
            section.style.setProperty('--ui-preview-hover', palette.hover);
            section.style.setProperty('--ui-preview-light', palette.primary_light);
            section.style.setProperty('--ui-preview-focus', `0 0 0 0.2rem ${palette.focus}`);
            section.style.setProperty('--ui-preview-on-primary', palette.on_primary);
            section.style.setProperty('--ui-preview-selected-text', palette.selected_text);
            section.style.setProperty('--ui-preview-aurora', palette.aurora);
        }

        updateBrandingSwatchAccessibility(draft.primary_color, palette);
        setAllBrandIconSources(logoUrl, titleText);
        const previewImg = document.getElementById('navbarLogoPreview');
        if (previewImg && logoUrl) previewImg.src = logoUrl;
    }

    function updateUIBrandingButtons() {
        const saveBtn = document.getElementById('uiBrandingSaveBtn');
        const discardBtn = document.getElementById('uiBrandingDiscardBtn');
        const resetIconBtn = document.getElementById('uiBrandingResetIconBtn');
        if (saveBtn) saveBtn.disabled = !uiBrandingDirty || !uiBrandingValid || uiBrandingLoading;
        if (discardBtn) discardBtn.disabled = !uiBrandingDirty || uiBrandingLoading;
        if (resetIconBtn) resetIconBtn.disabled = uiBrandingLoading;
    }

    function setBrandingInputErrorState(inputEl, errorEl, message) {
        if (!inputEl || !errorEl) return;
        if (message) {
            inputEl.setAttribute('aria-invalid', 'true');
            errorEl.textContent = message;
            errorEl.classList.remove('d-none');
            return;
        }
        inputEl.removeAttribute('aria-invalid');
        errorEl.textContent = '';
        errorEl.classList.add('d-none');
    }

    function updateUIBrandingValidity() {
        const titleInput = document.getElementById('uiBrandingTitle');
        const colorInput = document.getElementById('uiBrandingPrimaryColor');
        const hexInput = document.getElementById('uiBrandingPrimaryHex');
        const titleError = document.getElementById('uiBrandingTitleError');
        const colorError = document.getElementById('uiBrandingColorError');
        const auroraColorInput = document.getElementById('uiBrandingAuroraColor');
        const auroraHexInput = document.getElementById('uiBrandingAuroraHex');
        const auroraError = document.getElementById('uiBrandingAuroraError');
        const title = normalizeTitle(titleInput?.value || '');
        const color = parseHexColor(hexInput?.value || '');
        const titleLength = titleCodePointLength(title);
        const colorPickerValue = parseHexColor(colorInput?.value || '');
        const auroraHexValue = String(auroraHexInput?.value || '').trim();
        const auroraValid = auroraHexValue === '' || Boolean(parseHexColor(auroraHexValue));

        let titleErrorMessage = '';
        if (titleLength < 1) titleErrorMessage = 'Application title is required.';
        else if (titleLength > 60) titleErrorMessage = 'Application title must be 60 characters or fewer.';

        let colorErrorMessage = '';
        if (!color || !colorPickerValue) colorErrorMessage = 'Primary color must use #RRGGBB.';

        const auroraErrorMessage = auroraValid ? '' : 'Aurora color must use #RRGGBB or be left blank.';

        const buttonsValid = BUTTON_COLOR_FIELDS.map(updateButtonColorValidity).every(Boolean);
        uiBrandingValid = !titleErrorMessage && !colorErrorMessage && !auroraErrorMessage && buttonsValid;
        setBrandingInputErrorState(titleInput, titleError, titleErrorMessage);
        setBrandingInputErrorState(hexInput, colorError, colorErrorMessage);
        setBrandingInputErrorState(colorInput, colorError, colorErrorMessage);
        setBrandingInputErrorState(auroraHexInput, auroraError, auroraErrorMessage);
        setBrandingInputErrorState(auroraColorInput, auroraError, auroraErrorMessage);
        updateUIBrandingButtons();
        if (!uiBrandingValid && uiBrandingDirty) {
            showUIBrandingStatus('Please provide a title and a valid #RRGGBB color.', 'error');
        } else if (uiBrandingValid) {
            showUIBrandingStatus('', 'info');
        }
    }

    function updateButtonColorValidity(cfg) {
        const colorInput = document.getElementById(cfg.colorId);
        const hexInput = document.getElementById(cfg.hexId);
        const errorEl = document.getElementById(cfg.errorId);
        const hexValue = String(hexInput?.value || '').trim();
        const valid = hexValue === '' || Boolean(parseHexColor(hexValue));
        const message = valid ? '' : `${cfg.label} color must use #RRGGBB or be left blank.`;
        setBrandingInputErrorState(hexInput, errorEl, message);
        setBrandingInputErrorState(colorInput, errorEl, message);
        return valid;
    }

    function isCustomLogoBranding(branding) {
        if (!branding) return false;
        const logoData = String(branding.logo_data_url || '').trim();
        const logoUrl = String(branding.logo_url || '').trim();
        return Boolean(logoData) || (logoUrl && logoUrl !== UI_BRANDING_DEFAULTS.logo_url);
    }

    function isSavedUIBrandingDefaultState() {
        if (!savedUIBranding) return false;
        return (
            normalizeTitle(savedUIBranding.app_title) === UI_BRANDING_DEFAULTS.app_title
            && parseHexColor(savedUIBranding.primary_color) === UI_BRANDING_DEFAULTS.primary_color
            && (parseHexColor(savedUIBranding.aurora_color) || savedUIBranding.palette.aurora) === UI_BRANDING_DEFAULTS.aurora_color
            && effectiveButtonColors(savedUIBranding).primary === UI_BRANDING_DEFAULTS.button_primary_color
            && effectiveButtonColors(savedUIBranding).secondary === UI_BRANDING_DEFAULTS.button_secondary_color
            && !isCustomLogoBranding(savedUIBranding)
        );
    }

    function updateUIBrandingDirtyState() {
        if (!savedUIBranding || !draftUIBranding) {
            uiBrandingDirty = false;
            updateUIBrandingButtons();
            return;
        }
        const savedTitle = normalizeTitle(savedUIBranding.app_title);
        const draftTitle = normalizeTitle(draftUIBranding.app_title);
        const savedColor = parseHexColor(savedUIBranding.primary_color) || UI_BRANDING_DEFAULTS.primary_color;
        const draftColor = parseHexColor(draftUIBranding.primary_color) || UI_BRANDING_DEFAULTS.primary_color;
        const savedAurora = savedUIBranding.aurora_color || savedUIBranding.palette.aurora;
        const draftAurora = draftUIBranding.aurora_color || draftUIBranding.palette.aurora;
        const savedButtons = effectiveButtonColors(savedUIBranding);
        const draftButtons = effectiveButtonColors(draftUIBranding);
        const resetChangesLogo = uiBrandingResetLogo && isCustomLogoBranding(savedUIBranding);
        uiBrandingDirty = (
            savedTitle !== draftTitle
            || savedColor !== draftColor
            || savedAurora !== draftAurora
            || savedButtons.primary !== draftButtons.primary
            || savedButtons.secondary !== draftButtons.secondary
            || resetChangesLogo
            || Boolean(uiBrandingPendingLogoFile)
        );
        updateUIBrandingButtons();
    }

    function applyUIBrandingDraftToInputs() {
        if (!draftUIBranding) return;
        const titleInput = document.getElementById('uiBrandingTitle');
        const colorInput = document.getElementById('uiBrandingPrimaryColor');
        const hexInput = document.getElementById('uiBrandingPrimaryHex');
        const auroraColorInput = document.getElementById('uiBrandingAuroraColor');
        const auroraHexInput = document.getElementById('uiBrandingAuroraHex');
        if (titleInput) titleInput.value = draftUIBranding.app_title;
        if (colorInput) colorInput.value = draftUIBranding.primary_color;
        if (hexInput) hexInput.value = draftUIBranding.primary_color;
        const auroraEffective = draftUIBranding.aurora_color || draftUIBranding.palette.aurora;
        if (auroraColorInput) auroraColorInput.value = auroraEffective;
        if (auroraHexInput) auroraHexInput.value = auroraEffective;
        const buttons = effectiveButtonColors(draftUIBranding);
        BUTTON_COLOR_FIELDS.forEach((cfg) => {
            const value = buttons[cfg.key];
            const colorEl = document.getElementById(cfg.colorId);
            const hexEl = document.getElementById(cfg.hexId);
            if (colorEl) colorEl.value = value;
            if (hexEl) hexEl.value = value;
        });
    }

    function updateDraftColor(colorValue) {
        const normalized = parseHexColor(colorValue);
        if (!normalized || !draftUIBranding) return;
        draftUIBranding.primary_color = normalized;
        draftUIBranding.palette = draftPalette({ ...draftUIBranding, primary_color: normalized });
        previewUIBranding(draftUIBranding);
        updateUIBrandingDirtyState();
        updateUIBrandingValidity();
    }

    function updateDraftButtonColor(field, colorValue) {
        if (!draftUIBranding) return;
        draftUIBranding[field] = parseHexColor(colorValue) || '';
        draftUIBranding.palette = draftPalette(draftUIBranding);
        previewUIBranding(draftUIBranding);
        updateUIBrandingDirtyState();
        updateUIBrandingValidity();
    }

    function updateDraftAurora(colorValue) {
        const normalized = parseHexColor(colorValue);
        if (!draftUIBranding) return;
        draftUIBranding.aurora_color = normalized || '';
        draftUIBranding.palette = draftPalette(draftUIBranding);
        previewUIBranding(draftUIBranding);
        updateUIBrandingDirtyState();
        updateUIBrandingValidity();
    }

    function bindButtonColorInputs(cfg) {
        const colorInput = document.getElementById(cfg.colorId);
        const hexInput = document.getElementById(cfg.hexId);
        if (colorInput) {
            colorInput.addEventListener('input', () => {
                if (hexInput) hexInput.value = String(colorInput.value || '').toUpperCase();
                updateDraftButtonColor(cfg.field, colorInput.value);
            });
        }
        if (hexInput) {
            hexInput.addEventListener('input', () => {
                const upper = String(hexInput.value || '').toUpperCase();
                hexInput.value = upper;
                const normalized = parseHexColor(upper);
                if (normalized && colorInput) colorInput.value = normalized;
                if (normalized || upper === '') updateDraftButtonColor(cfg.field, normalized || '');
                else updateUIBrandingValidity();
            });
            hexInput.addEventListener('blur', () => {
                if (!draftUIBranding) return;
                const value = effectiveButtonColors(draftUIBranding)[cfg.key];
                hexInput.value = value;
                if (colorInput) colorInput.value = value;
                updateUIBrandingValidity();
            });
        }
    }

    function bindUIBrandingInputEvents() {
        const titleInput = document.getElementById('uiBrandingTitle');
        const colorInput = document.getElementById('uiBrandingPrimaryColor');
        const hexInput = document.getElementById('uiBrandingPrimaryHex');
        const auroraColorInput = document.getElementById('uiBrandingAuroraColor');
        const auroraHexInput = document.getElementById('uiBrandingAuroraHex');
        const logoInput = document.getElementById('uiBrandingLogoFile');
        const saveBtn = document.getElementById('uiBrandingSaveBtn');
        const discardBtn = document.getElementById('uiBrandingDiscardBtn');
        const resetIconBtn = document.getElementById('uiBrandingResetIconBtn');
        const resetBtn = document.getElementById('uiBrandingResetDefaultsBtn');

        if (titleInput) {
            titleInput.addEventListener('input', () => {
                if (!draftUIBranding) return;
                draftUIBranding.app_title = normalizeTitle(titleInput.value);
                previewUIBranding(draftUIBranding);
                updateUIBrandingDirtyState();
                updateUIBrandingValidity();
            });
        }

        if (colorInput) {
            colorInput.addEventListener('input', () => {
                if (hexInput) hexInput.value = String(colorInput.value || '').toUpperCase();
                updateDraftColor(colorInput.value);
            });
        }

        if (hexInput) {
            hexInput.addEventListener('input', () => {
                const upper = String(hexInput.value || '').toUpperCase();
                hexInput.value = upper;
                const normalized = parseHexColor(upper);
                if (normalized && colorInput) colorInput.value = normalized;
                if (normalized) updateDraftColor(normalized);
                else updateUIBrandingValidity();
            });
            hexInput.addEventListener('blur', () => {
                if (!draftUIBranding || !hexInput) return;
                hexInput.value = draftUIBranding.primary_color;
                if (colorInput) colorInput.value = draftUIBranding.primary_color;
            });
        }

        if (auroraColorInput) {
            auroraColorInput.addEventListener('input', () => {
                if (auroraHexInput) auroraHexInput.value = String(auroraColorInput.value || '').toUpperCase();
                updateDraftAurora(auroraColorInput.value);
            });
        }

        if (auroraHexInput) {
            auroraHexInput.addEventListener('input', () => {
                const upper = String(auroraHexInput.value || '').toUpperCase();
                auroraHexInput.value = upper;
                const normalized = parseHexColor(upper);
                if (normalized && auroraColorInput) auroraColorInput.value = normalized;
                if (normalized || upper === '') updateDraftAurora(normalized || '');
                else updateUIBrandingValidity();
            });
            auroraHexInput.addEventListener('blur', () => {
                if (!draftUIBranding || !auroraHexInput) return;
                auroraHexInput.value = draftUIBranding.aurora_color || draftUIBranding.palette.aurora;
                if (auroraColorInput) auroraColorInput.value = auroraHexInput.value;
                updateUIBrandingValidity();
            });
        }

        BUTTON_COLOR_FIELDS.forEach(bindButtonColorInputs);

        if (logoInput) {
            logoInput.addEventListener('change', () => {
                const file = logoInput.files && logoInput.files[0];
                if (!draftUIBranding) return;
                if (!file) {
                    uiBrandingPendingLogoFile = null;
                    draftUIBranding.preview_logo_url = '';
                    clearUIBrandingPreviewObjectUrl();
                    previewUIBranding(draftUIBranding);
                    updateUIBrandingDirtyState();
                    return;
                }
                clearUIBrandingPreviewObjectUrl();
                uiBrandingObjectUrl = URL.createObjectURL(file);
                uiBrandingPendingLogoFile = file;
                uiBrandingResetLogo = false;
                draftUIBranding.preview_logo_url = uiBrandingObjectUrl;
                previewUIBranding(draftUIBranding);
                updateUIBrandingDirtyState();
                updateUIBrandingValidity();
            });
        }

        saveBtn?.addEventListener('click', saveUIBranding);
        discardBtn?.addEventListener('click', discardUIBrandingChanges);
        resetIconBtn?.addEventListener('click', resetUIBrandingIconDraft);
        resetBtn?.addEventListener('click', resetUIBrandingDefaults);
    }

    function resetUIBrandingIconDraft() {
        if (!draftUIBranding) return;
        clearUIBrandingPreviewObjectUrl();
        uiBrandingPendingLogoFile = null;
        uiBrandingResetLogo = isCustomLogoBranding(savedUIBranding);
        draftUIBranding.preview_logo_url = '';
        draftUIBranding.logo_url = UI_BRANDING_DEFAULTS.logo_url;
        draftUIBranding.logo_data_url = '';
        draftUIBranding.is_custom_logo = false;
        const logoInput = document.getElementById('uiBrandingLogoFile');
        if (logoInput) logoInput.value = '';
        previewUIBranding(draftUIBranding);
        updateUIBrandingDirtyState();
        updateUIBrandingValidity();
        showUIBrandingStatus('Logo reset previewed locally. Save to persist.', 'info');
    }

    function discardUIBrandingChanges() {
        if (!savedUIBranding) return;
        clearUIBrandingPreviewObjectUrl();
        uiBrandingPendingLogoFile = null;
        uiBrandingResetLogo = false;
        const logoInput = document.getElementById('uiBrandingLogoFile');
        if (logoInput) logoInput.value = '';
        draftUIBranding = cloneUIBranding(savedUIBranding);
        applyUIBrandingDraftToInputs();
        previewUIBranding(draftUIBranding);
        updateUIBrandingDirtyState();
        updateUIBrandingValidity();
        showUIBrandingStatus('Changes discarded. Saved branding restored.', 'info');
    }

    async function resetUIBrandingDefaults() {
        const factoryEntityIcon = '📦';
        const emojiEl = document.getElementById('currentDefaultEmoji');
        const currentEmoji = emojiEl ? String(emojiEl.textContent || '').trim() : '';
        if (currentEmoji && currentEmoji !== factoryEntityIcon) {
            await selectDefaultEmoji(factoryEntityIcon, { notify: false });
        }

        if (!draftUIBranding) return;
        if (isSavedUIBrandingDefaultState() && !uiBrandingPendingLogoFile) {
            uiBrandingResetLogo = false;
            draftUIBranding = cloneUIBranding(savedUIBranding);
            applyUIBrandingDraftToInputs();
            previewUIBranding(draftUIBranding);
            updateUIBrandingDirtyState();
            updateUIBrandingValidity();
            showUIBrandingStatus('Saved branding already matches defaults.', 'info');
            return;
        }
        clearUIBrandingPreviewObjectUrl();
        uiBrandingPendingLogoFile = null;
        uiBrandingResetLogo = isCustomLogoBranding(savedUIBranding);
        const logoInput = document.getElementById('uiBrandingLogoFile');
        if (logoInput) logoInput.value = '';
        draftUIBranding = normalizeUIBrandingDraft({
            ...UI_BRANDING_DEFAULTS,
            palette: deriveBrandPalette(UI_BRANDING_DEFAULTS.primary_color, UI_BRANDING_DEFAULTS.aurora_color),
        });
        applyUIBrandingDraftToInputs();
        previewUIBranding(draftUIBranding);
        updateUIBrandingDirtyState();
        updateUIBrandingValidity();
        showUIBrandingStatus('Default branding is previewed locally. Save to persist.', 'info');
    }

    async function saveUIBranding() {
        if (!draftUIBranding || !uiBrandingValid || !uiBrandingDirty) return;
        uiBrandingLoading = true;
        updateUIBrandingButtons();
        showUIBrandingStatus('Saving branding…', 'info');
        const saveBtn = document.getElementById('uiBrandingSaveBtn');
        const original = saveBtn ? saveBtn.innerHTML : '';
        if (saveBtn) {
            saveBtn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Saving...';
        }
        try {
            const formData = new FormData();
            formData.append('app_title', normalizeTitle(draftUIBranding.app_title));
            formData.append('primary_color', draftUIBranding.primary_color);
            formData.append('aurora_color', draftUIBranding.aurora_color || '');
            formData.append('button_primary_color', draftUIBranding.button_primary_color || '');
            formData.append('button_secondary_color', draftUIBranding.button_secondary_color || '');
            formData.append('reset_logo', uiBrandingResetLogo ? 'true' : 'false');
            if (uiBrandingPendingLogoFile) {
                formData.append('logo_file', uiBrandingPendingLogoFile);
            }
            const response = await fetch('/settings/ui-branding', {
                method: 'POST',
                credentials: 'same-origin',
                body: formData,
            });
            const result = await response.json();
            if (!response.ok || !result.success) {
                throw new Error(result.detail || result.message || `HTTP ${response.status}`);
            }
            clearUIBrandingPreviewObjectUrl();
            uiBrandingPendingLogoFile = null;
            uiBrandingResetLogo = false;
            const logoInput = document.getElementById('uiBrandingLogoFile');
            if (logoInput) logoInput.value = '';
            savedUIBranding = normalizeUIBrandingDraft(result.branding || {});
            draftUIBranding = cloneUIBranding(savedUIBranding);
            previewUIBranding(draftUIBranding);
            applyUIBrandingDraftToInputs();
            updateUIBrandingDirtyState();
            updateUIBrandingValidity();
            showUIBrandingStatus('UI branding saved.', 'success');
            if (typeof fetchCachedInvalidate === 'function') {
                fetchCachedInvalidate('/navbar/state');
            }
        } catch (error) {
            showUIBrandingStatus(error.message || 'Failed to save branding.', 'error');
        } finally {
            uiBrandingLoading = false;
            if (saveBtn) saveBtn.innerHTML = original;
            updateUIBrandingButtons();
        }
    }

    async function loadUIBranding(force = false) {
        if (uiBrandingLoading) return;
        if (uiBrandingLoaded && !force) return;
        uiBrandingLoading = true;
        updateUIBrandingButtons();
        showUIBrandingStatus('Loading branding…', 'info');
        try {
            const response = await fetch('/settings/ui-branding', { credentials: 'same-origin' });
            const result = await response.json();
            if (!response.ok || !result.success) {
                throw new Error(result.detail || result.message || `HTTP ${response.status}`);
            }
            savedUIBranding = normalizeUIBrandingDraft(result.branding || {});
            draftUIBranding = cloneUIBranding(savedUIBranding);
            uiBrandingPendingLogoFile = null;
            uiBrandingResetLogo = false;
            clearUIBrandingPreviewObjectUrl();
            applyUIBrandingDraftToInputs();
            previewUIBranding(draftUIBranding);
            uiBrandingLoaded = true;
            updateUIBrandingDirtyState();
            updateUIBrandingValidity();
            showUIBrandingStatus('', 'info');
        } catch (error) {
            savedUIBranding = normalizeUIBrandingDraft(UI_BRANDING_DEFAULTS);
            draftUIBranding = cloneUIBranding(savedUIBranding);
            applyUIBrandingDraftToInputs();
            previewUIBranding(draftUIBranding);
            updateUIBrandingDirtyState();
            updateUIBrandingValidity();
            showUIBrandingStatus(error.message || 'Could not load UI branding.', 'error');
        } finally {
            uiBrandingLoading = false;
            updateUIBrandingButtons();
        }
    }

    function initializeUIBrandingSection() {
        bindUIBrandingInputEvents();
        const active = typeof SidebarNav !== 'undefined' && SidebarNav.getActiveSection
            ? SidebarNav.getActiveSection()
            : null;
        if (active === 'ui') {
            loadUIBranding();
        }
    }

    async function handleUIBrandingBeforeSectionChange(targetSection) {
        const activeSection = typeof SidebarNav !== 'undefined' && SidebarNav.getActiveSection
            ? SidebarNav.getActiveSection()
            : null;
        if (activeSection !== 'ui' || targetSection === 'ui') return true;
        if (!uiBrandingDirty) return true;
        const confirmed = await (typeof showConfirmDialog === 'function'
            ? showConfirmDialog({
                title: 'Discard UI branding changes?',
                message: 'You have unsaved UI branding changes. Discard and leave this section?',
                confirmText: 'Discard',
                confirmClass: 'btn-warning',
                icon: 'exclamation-triangle',
            })
            : Promise.resolve(false));
        if (!confirmed) return false;
        discardUIBrandingChanges();
        return true;
    }

    if (typeof SidebarNav !== 'undefined' && typeof SidebarNav.init === 'function') {
        SidebarNav.init({
            onBeforeSectionChange: async (targetSection) => {
                return await handleUIBrandingBeforeSectionChange(targetSection);
            },
            onSectionChange: (section) => {
                if (section === 'ui') {
                    loadUIBranding();
                }
            },
        });

        window.addEventListener('popstate', SidebarNav._onPopState);

        const params = new URLSearchParams(window.location.search);
        const target = params.get('section') || window.location.hash.substring(1);
        if (target) {
            const link = document.querySelector(`.sidebar-nav .nav-link[data-section="${target}"]`);
            if (link) {
                setTimeout(() => {
                    SidebarNav._activateSection(target);
                    window.history.replaceState({ section: target }, '', window.location.href);
                }, 100);
            }
        }
    }

    // =====================================================================
    //  GRAPH DB TAB – Graph Engine selector
    // =====================================================================

    /** Ensure Lakebase / Delta configuration panels are visible after load. */
    function applyGraphDbEnginePanels() {
        const lkPanel = document.getElementById('lakebaseGraphPanel');
        const dtPanel = document.getElementById('deltaGraphPanel');
        if (lkPanel) lkPanel.style.display = 'block';
        if (dtPanel) dtPanel.style.display = 'block';
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    function _setSelectLoading(sel, msg) {
        if (!sel) return;
        sel.innerHTML = '<option value="">' + escapeHtmlSettings(msg) + '</option>';
        sel.disabled = true;
    }

    function _setSelectError(sel, msg) {
        if (!sel) return;
        sel.innerHTML = '<option value="">' + escapeHtmlSettings(msg) + '</option>';
        sel.disabled = false;
    }

    function _getCurrentSchemaValue() {
        const schSel = document.getElementById('lakebaseGraphSchema');
        const schIn  = document.getElementById('lakebaseGraphSchemaInput');
        const btn    = document.getElementById('btnToggleLakebaseSchemaInput');
        if (btn && btn.dataset.mode === 'input') {
            return (schIn ? schIn.value : '').trim() || 'ontobricks_graph';
        }
        return (schSel ? schSel.value : '').trim() || 'ontobricks_graph';
    }

    // ── cascading pickers ─────────────────────────────────────────────────────

    async function loadLakebaseProjects() {
        const projSel   = document.getElementById('lakebaseProject');
        const branchSel = document.getElementById('lakebaseBranch');
        const dbSel     = document.getElementById('lakebaseGraphDb');
        const schSel    = document.getElementById('lakebaseGraphSchema');
        const btn       = document.getElementById('btnLoadLakebaseProjects');
        const help      = document.getElementById('lakebaseProjectHelp');
        if (!projSel) return;

        _setSelectLoading(projSel, 'Loading projects…');
        if (btn) btn.disabled = true;

        // read current configured values to restore selection after reload
        let cfgDb = '', cfgProject = '', cfgBranch = '';
        try {
            const o = JSON.parse(document.getElementById('graphEngineConfig')?.value || '{}');
            cfgDb      = o.database || '';
            cfgProject = o.lakebase_project || '';
            cfgBranch  = o.lakebase_branch  || '';
        } catch (_) {}

        try {
            const resp = await fetch('/settings/graph-engine/lakebase-projects', { credentials: 'same-origin' });
            const data = resp.ok ? await resp.json() : {};
            if (!data.success || !data.projects.length) {
                _setSelectError(projSel, '(no projects found — check workspace auth)');
                if (help) help.textContent = data.message || 'Could not list projects.';
                return;
            }
            projSel.innerHTML = '<option value="">(select a project)</option>';
            let matched = false;
            for (const p of data.projects) {
                const opt = document.createElement('option');
                opt.value = p.name;
                opt.textContent = p.short_name + (p.state ? ' — ' + p.state : '');
                if (p.name === cfgProject || p.short_name === cfgProject) {
                    opt.selected = true;
                    matched = true;
                }
                projSel.appendChild(opt);
            }
            projSel.disabled = false;
            if (help) help.textContent = data.projects.length + ' project(s) found.';

            if (matched && projSel.value) {
                await loadLakebaseBranches(projSel.value, cfgBranch, cfgDb);
            }
        } catch (e) {
            _setSelectError(projSel, '(error — ' + (e.message || 'network') + ')');
        } finally {
            if (btn) btn.disabled = false;
        }
    }

    async function loadLakebaseBranches(projectPath, cfgBranch, cfgDb) {
        const branchSel = document.getElementById('lakebaseBranch');
        const help      = document.getElementById('lakebaseBranchHelp');
        if (!branchSel || !projectPath) return;

        _setSelectLoading(branchSel, 'Loading branches…');

        try {
            const resp = await fetch(
                '/settings/graph-engine/lakebase-branches?project=' + encodeURIComponent(projectPath),
                { credentials: 'same-origin' }
            );
            const data = resp.ok ? await resp.json() : {};
            if (!data.success || !data.branches.length) {
                _setSelectError(branchSel, '(no branches found)');
                if (help) help.textContent = data.message || 'No branches.';
                return;
            }
            branchSel.innerHTML = '<option value="">(select a branch)</option>';
            let matched = false;
            for (const b of data.branches) {
                const opt = document.createElement('option');
                opt.value = b.name;
                opt.textContent = b.short_name + (b.state ? ' — ' + b.state : '');
                if (b.name === cfgBranch || b.short_name === cfgBranch) {
                    opt.selected = true;
                    matched = true;
                }
                branchSel.appendChild(opt);
            }
            branchSel.disabled = false;
            if (help) help.textContent = data.branches.length + ' branch(es) found.';

            if (matched && branchSel.value) {
                await loadLakebasePgDatabases(branchSel.value, cfgDb);
            }
        } catch (e) {
            _setSelectError(branchSel, '(error — ' + (e.message || 'network') + ')');
        }
    }

    async function loadLakebasePgDatabases(branchPath, cfgDb) {
        const dbSel  = document.getElementById('lakebaseGraphDb');
        const schSel = document.getElementById('lakebaseGraphSchema');
        const help   = document.getElementById('lakebaseGraphDbHelp');
        if (!dbSel || !branchPath) return;

        _setSelectLoading(dbSel, 'Loading databases…');
        _setSelectLoading(schSel, '(select a database first)');

        // read current schema from config textarea so we can restore it
        let cfgSchema = 'ontobricks_graph';
        try {
            const o = JSON.parse(document.getElementById('graphEngineConfig')?.value || '{}');
            if (o.schema) cfgSchema = o.schema;
        } catch (_) {}

        try {
            const resp = await fetch(
                '/settings/graph-engine/lakebase-pg-databases?branch=' + encodeURIComponent(branchPath),
                { credentials: 'same-origin' }
            );
            const data = resp.ok ? await resp.json() : {};
            if (!data.success || !data.databases.length) {
                _setSelectError(dbSel, '(no databases found)');
                if (help) help.textContent = data.message || 'No databases on this branch.';
                return;
            }
            dbSel.innerHTML = '<option value="">(default — bound database)</option>';
            let matched = false;
            for (const name of data.databases) {
                const opt = document.createElement('option');
                opt.value = name;
                opt.textContent = name;
                if (name === cfgDb) { opt.selected = true; matched = true; }
                dbSel.appendChild(opt);
            }
            dbSel.disabled = false;
            if (help) help.textContent = data.databases.length + ' database(s) found.';

            if (matched && dbSel.value) {
                await loadLakebasePgSchemas(dbSel.value, cfgSchema, branchPath);
            }
        } catch (e) {
            _setSelectError(dbSel, '(error — ' + (e.message || 'network') + ')');
        }
    }

    async function loadLakebasePgSchemas(database, cfgSchema, branchPath) {
        const schSel = document.getElementById('lakebaseGraphSchema');
        const schIn  = document.getElementById('lakebaseGraphSchemaInput');
        const help   = document.getElementById('lakebaseGraphSchemaHelp');
        if (!schSel || !database) return;

        _setSelectLoading(schSel, 'Loading schemas…');

        try {
            const params = new URLSearchParams({ database });
            if (branchPath) params.set('branch_path', branchPath);
            // A bare branch is joined with this project server-side.
            const project = document.getElementById('lakebaseProject')?.value || '';
            if (branchPath && project) params.set('project', project);
            const resp = await fetch(
                '/settings/graph-engine/lakebase-pg-schemas?' + params.toString(),
                { credentials: 'same-origin' }
            );
            const data = resp.ok ? await resp.json() : {};
            if (!data.success || !data.schemas.length) {
                _setSelectError(schSel, '(no schemas — ' + (data.message || 'empty database') + ')');
                if (help) help.textContent = 'No schemas found. Use the pencil to type one manually.';
                return;
            }
            schSel.innerHTML = '<option value="">(default — ontobricks_graph)</option>';
            let matched = false;
            for (const name of data.schemas) {
                const opt = document.createElement('option');
                opt.value = name;
                opt.textContent = name;
                if (name === cfgSchema) { opt.selected = true; matched = true; }
                schSel.appendChild(opt);
            }
            schSel.disabled = false;
            if (help) help.textContent = data.schemas.length + ' schema(s) found.';
            if (!matched && cfgSchema) {
                // schema configured but not listed (might not exist yet) — add as option
                const opt = document.createElement('option');
                opt.value = cfgSchema;
                opt.textContent = cfgSchema + ' (configured)';
                opt.selected = true;
                schSel.appendChild(opt);
            }
            if (schIn) schIn.value = schSel.value || cfgSchema;
        } catch (e) {
            _setSelectError(schSel, '(error — ' + (e.message || 'network') + ')');
        }
        mergeLakebasePanelIntoConfigTextarea();
    }

    // ── schema toggle (select ↔ manual input) ────────────────────────────────

    function _initSchemaToggle() {
        const btn   = document.getElementById('btnToggleLakebaseSchemaInput');
        const schSel = document.getElementById('lakebaseGraphSchema');
        const schIn  = document.getElementById('lakebaseGraphSchemaInput');
        if (!btn || !schSel || !schIn) return;

        btn.addEventListener('click', function () {
            const isSelect = btn.dataset.mode === 'select';
            if (isSelect) {
                // switch to manual input
                schSel.classList.add('d-none');
                schIn.classList.remove('d-none');
                schIn.value = schSel.value || 'ontobricks_graph';
                btn.dataset.mode = 'input';
                btn.title = 'Use dropdown';
                btn.innerHTML = '<i class="bi bi-list"></i>';
            } else {
                // switch back to select
                schIn.classList.add('d-none');
                schSel.classList.remove('d-none');
                btn.dataset.mode = 'select';
                btn.title = 'Type schema name manually';
                btn.innerHTML = '<i class="bi bi-pencil"></i>';
            }
            mergeLakebasePanelIntoConfigTextarea();
        });

        schIn.addEventListener('input', function () {
            mergeLakebasePanelIntoConfigTextarea();
            const ucSchDisplay = document.getElementById('lakebaseUcSchemaDisplay');
            if (ucSchDisplay) ucSchDisplay.value = this.value || '';
        });
        schIn.addEventListener('change', mergeLakebasePanelIntoConfigTextarea);
    }

    // ── merge / apply ─────────────────────────────────────────────────────────

    /** Keys that belong exclusively to the Neo4j Settings panel (legacy flat). */
    const _NEO4J_FLAT_KEYS = new Set([
        'uri', 'auth_method', 'encrypted', 'username', 'password',
        'secret_scope', 'secret_key', 'neo4j_database',
    ]);

    /**
     * Normalise ``#graphEngineConfig`` JSON to ``{lakebase:{}, neo4j:{}}``.
     * Migrates legacy flat blobs so Lakebase and Neo4j never share keys.
     */
    function normalizeEngineConfigRoot(raw) {
        let o = raw;
        if (typeof o !== 'object' || o === null || Array.isArray(o)) o = {};
        if (o.lakebase || o.neo4j || o.lakehouse) {
            const lakebase = (typeof o.lakebase === 'object' && o.lakebase && !Array.isArray(o.lakebase))
                ? Object.assign({}, o.lakebase) : {};
            const neo4j = (typeof o.neo4j === 'object' && o.neo4j && !Array.isArray(o.neo4j))
                ? Object.assign({}, o.neo4j) : {};
            const lakehouse = (typeof o.lakehouse === 'object' && o.lakehouse && !Array.isArray(o.lakehouse))
                ? Object.assign({}, o.lakehouse) : {};
            if (neo4j.neo4j_database && !neo4j.database) {
                neo4j.database = neo4j.neo4j_database;
            }
            delete neo4j.neo4j_database;
            if (o.warehouse_id && !lakehouse.warehouse_id) {
                lakehouse.warehouse_id = o.warehouse_id;
            }
            return { lakebase: lakebase, neo4j: neo4j, lakehouse: lakehouse };
        }
        const lakebase = {};
        const neo4j = {};
        const lakehouse = {};
        Object.keys(o).forEach(function (k) {
            if (k === 'lakebase' || k === 'neo4j' || k === 'lakehouse' || k === 'database') return;
            if (k === 'warehouse_id') {
                if (o[k]) lakehouse.warehouse_id = o[k];
                return;
            }
            if (k === 'neo4j_database') {
                if (o[k]) neo4j.database = o[k];
                return;
            }
            if (_NEO4J_FLAT_KEYS.has(k)) {
                neo4j[k] = o[k];
                return;
            }
            lakebase[k] = o[k];
        });
        const db = String(o.database || '').trim();
        const hasNeo = !!(o.uri || o.neo4j_database);
        if (db) {
            if (hasNeo && db.toLowerCase() === 'neo4j') {
                if (!neo4j.database) neo4j.database = db;
            } else {
                lakebase.database = db;
            }
        }
        return { lakebase: lakebase, neo4j: neo4j, lakehouse: lakehouse };
    }

    function readEngineConfigRoot() {
        const ta = document.getElementById('graphEngineConfig');
        let raw = {};
        try { raw = JSON.parse(ta?.value || '{}'); } catch (_) { raw = {}; }
        return normalizeEngineConfigRoot(raw);
    }

    function writeEngineConfigRoot(root) {
        const ta = document.getElementById('graphEngineConfig');
        if (!ta) return;
        const normalized = normalizeEngineConfigRoot(root || {});
        ta.value = JSON.stringify({
            lakebase: normalized.lakebase || {},
            neo4j: normalized.neo4j || {},
            lakehouse: normalized.lakehouse || {},
        }, null, 2);
    }

    /** Merge Lakehouse warehouse picker into ``graph_engine_config.lakehouse``. */
    function mergeLakehousePanelIntoConfigTextarea() {
        if (!document.getElementById('graphEngineConfig')) return;
        const root = readEngineConfigRoot();
        const sel = document.getElementById('deltaWarehouseSelect');
        const lh = root.lakehouse || {};
        lh.warehouse_id = (sel ? sel.value : '') || currentDeltaWarehouseId || '';
        root.lakehouse = lh;
        writeEngineConfigRoot(root);
    }

    /** Merge Lakebase form fields + optional managed-sync options into the JSON textarea. */
    function mergeLakebasePanelIntoConfigTextarea() {
        const dbSel      = document.getElementById('lakebaseGraphDb');
        const projSel    = document.getElementById('lakebaseProject');
        const branchSel  = document.getElementById('lakebaseBranch');
        const syncModeEl = document.getElementById('lakebaseSyncMode');
        if (!dbSel) return;
        const root = readEngineConfigRoot();
        const o = root.lakebase || {};

        o.database          = dbSel.value || '';
        o.schema            = _getCurrentSchemaValue();
        o.lakebase_project  = (projSel   ? projSel.value   : '') || '';
        o.lakebase_branch   = (branchSel ? branchSel.value : '') || '';

        const mode = (syncModeEl && syncModeEl.value === 'managed_synced') ? 'managed_synced' : 'app_managed';
        if (mode === 'managed_synced') {
            o.sync_mode = 'managed_synced';
            const stEl   = document.getElementById('lakebaseSyncTableMode');
            const toutEl = document.getElementById('lakebaseSyncTimeout');
            const ucCat  = document.getElementById('lakebaseUcCatalog');
            if (stEl) o.sync_table_mode = (stEl.value === 'triggered') ? 'triggered' : 'snapshot';
            if (toutEl) {
                const n = parseInt(toutEl.value, 10);
                o.sync_timeout_s = (!isNaN(n) && n > 0) ? n : 600;
            }
            const cat = (ucCat ? ucCat.value : '').trim();
            if (cat) o.sync_uc_catalog = cat; else delete o.sync_uc_catalog;
            // sync_uc_schema is always derived from the Postgres graph schema — never persisted
            delete o.sync_uc_schema;
        } else {
            o.sync_mode = 'app_managed';
            delete o.sync_table_mode;
            delete o.sync_timeout_s;
            delete o.sync_uc_catalog;
            delete o.sync_uc_schema;
        }
        root.lakebase = o;
        writeEngineConfigRoot(root);
    }

    function toggleLakebaseManagedSyncPanel() {
        const sm    = document.getElementById('lakebaseSyncMode');
        const panel = document.getElementById('lakebaseManagedSyncPanel');
        if (!sm || !panel) return;
        panel.classList.toggle('d-none', sm.value !== 'managed_synced');
    }

    function updateLakebaseSyncModeHelp() {
        const sm = document.getElementById('lakebaseSyncMode');
        const v  = sm && sm.value === 'managed_synced' ? 'managed_synced' : 'app_managed';
        document.querySelectorAll('[data-lk-mode]').forEach(function (el) {
            el.classList.toggle('d-none', el.getAttribute('data-lk-mode') !== v);
        });
    }

    // ── UC catalog + schema pickers ───────────────────────────────────────────

    async function loadUcCatalogsForGraphEngine() {
        const catSel = document.getElementById('lakebaseUcCatalog');
        const msg    = document.getElementById('lakebaseUcCatalogLoadMsg');
        const btn    = document.getElementById('btnLoadUcCatalogs');
        if (!catSel) return;
        if (msg) { msg.classList.remove('d-none'); msg.className = 'form-text small mt-1 text-muted'; msg.textContent = 'Loading catalogs…'; }
        if (btn) btn.disabled = true;

        let cfgCat = '';
        try {
            cfgCat = (readEngineConfigRoot().lakebase || {}).sync_uc_catalog || '';
        } catch (_) {}

        try {
            const resp = await fetch('/settings/graph-engine/uc-catalogs', { credentials: 'same-origin' });
            const data = resp.ok ? await resp.json() : {};
            if (data.success && Array.isArray(data.catalogs)) {
                catSel.innerHTML = '<option value="">(none — use Registry catalog)</option>';
                let matched = false;
                for (const name of data.catalogs) {
                    const opt = document.createElement('option');
                    opt.value = name;
                    opt.textContent = name;
                    if (name === cfgCat) { opt.selected = true; matched = true; }
                    catSel.appendChild(opt);
                }
                catSel.disabled = false;
                if (msg) { msg.className = 'form-text small mt-1 text-success'; msg.textContent = data.catalogs.length + ' catalog(s) loaded.'; }
                // no-op: UC schema is always derived from Postgres graph schema
            } else {
                if (msg) { msg.className = 'form-text small mt-1 text-warning'; msg.textContent = data.message || 'Could not list catalogs.'; }
                catSel.disabled = false;
            }
        } catch (e) {
            if (msg) { msg.className = 'form-text small mt-1 text-warning'; msg.textContent = e.message || 'Network error'; }
            catSel.disabled = false;
        } finally {
            if (btn) btn.disabled = false;
        }
    }

    /**
     * Ensure `sel` has `value` selected, matching an existing option by exact
     * value or by short segment (last path component) so we reuse a real
     * cascade-loaded option when present, and only inject a synthetic option
     * when the value is genuinely absent. Keeps the field non-empty.
     */
    function _ensureSelectedOption(sel, value, label) {
        if (!sel || !value) return;
        const short = value.indexOf('/') >= 0 ? value.split('/').pop() : value;
        let opt = Array.from(sel.options).find((op) =>
            op.value === value ||
            op.value === short ||
            (op.value.indexOf('/') >= 0 && op.value.split('/').pop() === short)
        );
        if (!opt) {
            opt = document.createElement('option');
            opt.value = value;
            opt.textContent = label || short;
            sel.appendChild(opt);
        }
        sel.value = opt.value;
        sel.disabled = false;
    }

    /**
     * Guarantee the 4 Connection-tab fields (project, branch, database,
     * schema) always reflect the saved registry config — even when the live
     * workspace cascade can't list/match them (stale or unreachable project).
     */
    function prefillLakebaseConnectionFromConfig() {
        const o = (readEngineConfigRoot().lakebase || {});
        // Connection tab — all 4 cascading selects
        _ensureSelectedOption(document.getElementById('lakebaseProject'),    o.lakebase_project || '');
        _ensureSelectedOption(document.getElementById('lakebaseBranch'),     o.lakebase_branch  || '');
        _ensureSelectedOption(document.getElementById('lakebaseGraphDb'),    o.database         || '');
        _ensureSelectedOption(document.getElementById('lakebaseGraphSchema'), o.schema          || '');
        const schIn = document.getElementById('lakebaseGraphSchemaInput');
        if (schIn && o.schema) schIn.value = o.schema;
        // Bulk loading tab — UC catalog (managed_synced mode)
        _ensureSelectedOption(document.getElementById('lakebaseUcCatalog'),  o.sync_uc_catalog  || '');
    }

    function applyLakebaseFormFromConfigTextarea() {
        const syncModeEl = document.getElementById('lakebaseSyncMode');
        if (!document.getElementById('graphEngineConfig')) return;
        const o = (readEngineConfigRoot().lakebase || {});

        if (syncModeEl) syncModeEl.value = (o.sync_mode === 'app_managed') ? 'app_managed' : 'managed_synced';

        const stEl   = document.getElementById('lakebaseSyncTableMode');
        if (stEl) stEl.value = (o.sync_table_mode === 'triggered') ? 'triggered' : 'snapshot';

        const toutEl = document.getElementById('lakebaseSyncTimeout');
        if (toutEl && o.sync_timeout_s != null) toutEl.value = String(parseInt(o.sync_timeout_s, 10) || 600);

        // UC catalog — set value but don't reload options here (happens in loadUcCatalogsForGraphEngine)
        const ucCat = document.getElementById('lakebaseUcCatalog');
        if (ucCat && o.sync_uc_catalog != null) ucCat.value = String(o.sync_uc_catalog);

        // schema input mirror + UC schema display (always mirrors Postgres graph schema)
        const schIn = document.getElementById('lakebaseGraphSchemaInput');
        if (schIn && o.schema) schIn.value = o.schema;
        const ucSchDisplay = document.getElementById('lakebaseUcSchemaDisplay');
        if (ucSchDisplay) ucSchDisplay.value = o.schema || '';

        toggleLakebaseManagedSyncPanel();
        updateLakebaseSyncModeHelp();
    }

    // Cache the fetched option lists (avoid re-hitting the Secrets API on every
    // hydration) but always re-apply the *selected connection's* values, since
    // each named connection carries its own scope/key.
    let _neo4jScopeOptions = null;
    const _neo4jKeyOptionsByScope = {};
    // Non-zero while a scope/key dropdown is being (re)populated. The selects
    // read empty during that window, so form reads must fall back to the stored
    // profile instead of persisting an empty scope/key.
    let _neo4jSecretHydrating = 0;

    /** Populate a <select> with string options, preserving/selecting `selected` if present. */
    function _populateSelectOptions(selectEl, options, placeholder, selected) {
        if (!selectEl) return;
        const frag = document.createDocumentFragment();
        const ph = document.createElement('option');
        ph.value = '';
        ph.textContent = placeholder;
        frag.appendChild(ph);
        let found = false;
        options.forEach(opt => {
            const el = document.createElement('option');
            el.value = opt;
            el.textContent = opt;
            if (selected && opt === selected) found = true;
            frag.appendChild(el);
        });
        // Persisted value no longer visible (e.g. permission revoked) — keep
        // it selectable so Save doesn't silently drop a working config.
        if (selected && !found) {
            const el = document.createElement('option');
            el.value = selected;
            el.textContent = selected + ' (not visible to current identity)';
            frag.appendChild(el);
        }
        selectEl.innerHTML = '';
        selectEl.appendChild(frag);
        selectEl.value = selected || '';
    }

    /** Populate the Neo4j secret-scope dropdown for the selected connection, then cascade into keys. */
    async function loadNeo4jSecretScopes(forceRefresh) {
        const sel = document.getElementById('neo4jSecretScope');
        if (!sel) return;
        const selected = getSelectedNeo4jConnection();
        const persisted = String((selected && selected.secret_scope) || '').trim();
        _neo4jSecretHydrating += 1;
        try {
            if (_neo4jScopeOptions === null || forceRefresh) {
                const resp = await fetch('/settings/graph-engine/neo4j-secret-scopes', { credentials: 'same-origin' });
                const data = resp.ok ? await resp.json() : {};
                _neo4jScopeOptions = data.scopes || [];
            }
            _populateSelectOptions(sel, _neo4jScopeOptions, '— Select a scope —', persisted);
            await loadNeo4jSecretKeys(sel.value, forceRefresh);
        } catch (e) {
            console.log('Neo4j secret scopes load failed', e);
        } finally {
            _neo4jSecretHydrating -= 1;
        }
    }

    /** Populate the Neo4j secret-key dropdown for *scope*, selecting the connection's key. */
    async function loadNeo4jSecretKeys(scope, forceRefresh) {
        const sel = document.getElementById('neo4jSecretKey');
        const refreshBtn = document.getElementById('btnRefreshNeo4jSecretKeys');
        if (!sel) return;
        if (!scope) {
            sel.disabled = true;
            if (refreshBtn) refreshBtn.disabled = true;
            _populateSelectOptions(sel, [], '— Select a scope first —', '');
            return;
        }
        const selected = getSelectedNeo4jConnection();
        const persisted = String((selected && selected.secret_key) || '').trim();
        _neo4jSecretHydrating += 1;
        try {
            if (!_neo4jKeyOptionsByScope[scope] || forceRefresh) {
                const resp = await fetch(
                    '/settings/graph-engine/neo4j-secret-keys?scope=' + encodeURIComponent(scope),
                    { credentials: 'same-origin' }
                );
                const data = resp.ok ? await resp.json() : {};
                _neo4jKeyOptionsByScope[scope] = data.keys || [];
            }
            sel.disabled = false;
            if (refreshBtn) refreshBtn.disabled = false;
            _populateSelectOptions(sel, _neo4jKeyOptionsByScope[scope], '— Select a secret —', persisted);
        } catch (e) {
            console.log('Neo4j secret keys load failed', e);
        } finally {
            _neo4jSecretHydrating -= 1;
        }
    }

    // ── Named Neo4j connections (master–detail) ──────────────────────────────
    let _neo4jConnections = [];
    let _neo4jSelectedIdx = -1;
    let _neo4jSelectedOriginalName = '';

    function getSelectedNeo4jConnection() {
        if (_neo4jSelectedIdx < 0 || _neo4jSelectedIdx >= _neo4jConnections.length) return null;
        return _neo4jConnections[_neo4jSelectedIdx];
    }

    function selectedNeo4jConnectionName() {
        const c = getSelectedNeo4jConnection();
        return c ? String(c.name || '').trim() : '';
    }

    function updateNeo4jSelectionHints() {
        const del = document.getElementById('btnDeleteNeo4jConnection');
        if (del) del.disabled = _neo4jSelectedIdx < 0;
        const test = document.getElementById('btnTestNeo4jConnection');
        if (test) test.disabled = _neo4jSelectedIdx < 0;
        const fields = document.getElementById('neo4jDetailFields');
        if (fields) fields.disabled = _neo4jSelectedIdx < 0;
        const title = document.getElementById('neo4jDetailTitle');
        if (title) {
            title.textContent = _neo4jSelectedIdx < 0
                ? 'Select or add a connection'
                : ('Edit · ' + (selectedNeo4jConnectionName() || 'Untitled'));
        }
        syncNeo4jObjectsConnectionSelect();
    }

    /** Populate Objects-tab connection dropdown; prefer Connections-tab selection. */
    function syncNeo4jObjectsConnectionSelect() {
        const sel = document.getElementById('neo4jObjectsConnection');
        if (!sel) return;
        const prefer = selectedNeo4jConnectionName();
        const previous = String(sel.value || '').trim();
        const names = _neo4jConnections
            .map(c => String(c.name || '').trim())
            .filter(Boolean);
        const frag = document.createDocumentFragment();
        const ph = document.createElement('option');
        ph.value = '';
        ph.textContent = names.length ? '— Select a connection —' : '— No connections saved —';
        frag.appendChild(ph);
        names.forEach(name => {
            const opt = document.createElement('option');
            opt.value = name;
            opt.textContent = name;
            frag.appendChild(opt);
        });
        sel.innerHTML = '';
        sel.appendChild(frag);
        let next = '';
        if (prefer && names.includes(prefer)) next = prefer;
        else if (previous && names.includes(previous)) next = previous;
        sel.value = next;
        const hint = document.getElementById('neo4jSelectedHintObjects');
        if (hint) hint.classList.toggle('d-none', !!next);
        const loadBtn = document.getElementById('btnLoadNeo4jLabels');
        if (loadBtn) loadBtn.disabled = !next;
    }

    function objectsNeo4jConnectionName() {
        const sel = document.getElementById('neo4jObjectsConnection');
        return sel ? String(sel.value || '').trim() : '';
    }

    function renderNeo4jConnectionList() {
        const list = document.getElementById('neo4jConnectionList');
        if (!list) return;
        list.innerHTML = '';
        if (!_neo4jConnections.length) {
            const empty = document.createElement('div');
            empty.className = 'list-group-item text-muted small';
            empty.id = 'neo4jConnectionEmpty';
            empty.textContent = 'No Neo4j connections yet — click Add.';
            list.appendChild(empty);
            updateNeo4jSelectionHints();
            return;
        }
        _neo4jConnections.forEach((c, idx) => {
            const btn = document.createElement('button');
            btn.type = 'button';
            btn.className = 'list-group-item list-group-item-action py-2'
                + (idx === _neo4jSelectedIdx ? ' active' : '');
            const name = escapeHtmlSettings(String(c.name || 'Untitled'));
            const uri = escapeHtmlSettings(String(c.uri || ''));
            const db = escapeHtmlSettings(String(c.database || 'neo4j'));
            btn.innerHTML = '<div class="fw-semibold small">' + name + '</div>'
                + '<div class="text-muted" style="font-size:11px;">' + uri + ' · db ' + db + '</div>';
            btn.addEventListener('click', () => selectNeo4jConnection(idx));
            list.appendChild(btn);
        });
        updateNeo4jSelectionHints();
    }

    function fillNeo4jDetailForm(c) {
        const set = (id, val) => {
            const el = document.getElementById(id);
            if (el) el.value = val == null ? '' : String(val);
        };
        set('neo4jConnectionName', c?.name || '');
        set('neo4jUri', c?.uri || '');
        set('neo4jDatabase', c?.database || 'neo4j');
        set('neo4jUsername', c?.username || '');
        const enc = document.getElementById('neo4jEncrypted');
        if (enc) enc.checked = c ? (c.encrypted !== false) : true;
        // The dropdowns populate asynchronously; re-sync once they settle so the
        // config textarea reflects the connection's scope/key.
        loadNeo4jSecretScopes(false).then(() => {
            syncSelectedNeo4jFromForm();
            mergeNeo4jPanelIntoConfigTextarea();
        });
    }

    function readNeo4jDetailForm() {
        const stored = getSelectedNeo4jConnection() || {};
        const scope = (document.getElementById('neo4jSecretScope')?.value || '').trim();
        const key = (document.getElementById('neo4jSecretKey')?.value || '').trim();
        const pending = _neo4jSecretHydrating > 0;
        return {
            name: (document.getElementById('neo4jConnectionName')?.value || '').trim(),
            uri: (document.getElementById('neo4jUri')?.value || '').trim(),
            database: (document.getElementById('neo4jDatabase')?.value || '').trim() || 'neo4j',
            username: (document.getElementById('neo4jUsername')?.value || '').trim(),
            secret_scope: scope || (pending ? String(stored.secret_scope || '').trim() : ''),
            secret_key: key || (pending ? String(stored.secret_key || '').trim() : ''),
            encrypted: !!document.getElementById('neo4jEncrypted')?.checked,
            auth_method: 'databricks_secret',
        };
    }

    function syncSelectedNeo4jFromForm() {
        if (_neo4jSelectedIdx < 0) return;
        _neo4jConnections[_neo4jSelectedIdx] = readNeo4jDetailForm();
    }

    function selectNeo4jConnection(idx) {
        syncSelectedNeo4jFromForm();
        _neo4jSelectedIdx = idx;
        const c = getSelectedNeo4jConnection();
        _neo4jSelectedOriginalName = c ? String(c.name || '').trim() : '';
        fillNeo4jDetailForm(c || {});
        renderNeo4jConnectionList();
        mergeNeo4jPanelIntoConfigTextarea();
    }

    function addNeo4jConnection() {
        syncSelectedNeo4jFromForm();
        let n = 1;
        const names = new Set(_neo4jConnections.map(c => String(c.name || '')));
        while (names.has('Connection ' + n)) n += 1;
        _neo4jConnections.push({
            name: 'Connection ' + n,
            uri: '',
            database: 'neo4j',
            username: '',
            secret_scope: '',
            secret_key: '',
            encrypted: true,
            auth_method: 'databricks_secret',
        });
        selectNeo4jConnection(_neo4jConnections.length - 1);
    }

    function deleteSelectedNeo4jConnection() {
        if (_neo4jSelectedIdx < 0) return;
        _neo4jConnections.splice(_neo4jSelectedIdx, 1);
        _neo4jSelectedIdx = _neo4jConnections.length ? Math.min(_neo4jSelectedIdx, _neo4jConnections.length - 1) : -1;
        if (_neo4jSelectedIdx >= 0) {
            selectNeo4jConnection(_neo4jSelectedIdx);
        } else {
            fillNeo4jDetailForm({});
            renderNeo4jConnectionList();
            mergeNeo4jPanelIntoConfigTextarea();
        }
    }

    /**
     * Hydrate the Neo4j Settings master–detail from ``#graphEngineConfig.neo4j``.
     */
    function applyNeo4jFormFromConfigTextarea() {
        if (!document.getElementById('graphEngineConfig')) return;
        const o = (readEngineConfigRoot().neo4j || {});
        const raw = Array.isArray(o.connections) ? o.connections : [];
        _neo4jConnections = raw
            .filter(c => c && typeof c === 'object')
            .map(c => ({
                name: String(c.name || '').trim(),
                uri: String(c.uri || '').trim(),
                database: String(c.database || c.neo4j_database || 'neo4j').trim() || 'neo4j',
                username: String(c.username || '').trim(),
                secret_scope: String(c.secret_scope || '').trim(),
                secret_key: String(c.secret_key || '').trim(),
                encrypted: c.encrypted !== false,
                auth_method: 'databricks_secret',
            }))
            .filter(c => c.name);
        if (_neo4jConnections.length) {
            const keep = Math.min(Math.max(_neo4jSelectedIdx, 0), _neo4jConnections.length - 1);
            selectNeo4jConnection(keep);
        } else {
            _neo4jSelectedIdx = -1;
            fillNeo4jDetailForm({});
            renderNeo4jConnectionList();
        }
    }

    async function loadLakebaseGraphHealth() {
        const msgEl = document.getElementById('lakebaseGraphHealthMessage');
        const dl = document.getElementById('lakebaseGraphHealthDl');
        const btn = document.getElementById('btnRefreshLakebaseGraphHealth');
        if (!msgEl || !dl) return;

        if (btn) btn.disabled = true;
        dl.innerHTML = '';
        msgEl.style.display = '';
        msgEl.className = 'small mb-2 text-muted';
        msgEl.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Checking Lakebase…';

        function row(label, value) {
            return '<dt class="col-sm-4 text-muted">' + escapeHtmlSettings(label) + '</dt>'
                + '<dd class="col-sm-8 font-monospace text-break">' + value + '</dd>';
        }

        try {
            const resp = await fetch('/settings/graph-engine/lakebase-health', { credentials: 'same-origin' });
            const data = resp.ok ? await resp.json() : {};
            if (!data.success) {
                msgEl.className = 'small mb-2 text-warning';
                const m = data.message || data.reason || 'Health check failed';
                msgEl.innerHTML = '<i class="bi bi-exclamation-triangle me-1"></i>' + escapeHtmlSettings(m);
                if (data.host) {
                    dl.innerHTML = row('PGHOST', escapeHtmlSettings(String(data.host)));
                }
                return;
            }
            msgEl.className = 'small mb-2 ' + (data.schema_exists ? 'text-success' : 'text-warning');
            msgEl.innerHTML = '<i class="bi bi-' + (data.schema_exists ? 'check-circle' : 'exclamation-triangle') + ' me-1"></i>'
                + escapeHtmlSettings(data.message || 'OK');
            dl.innerHTML = (
                row('Bound host (PGHOST)', escapeHtmlSettings(String(data.host || '')))
                + row('Port', escapeHtmlSettings(String(data.port != null ? data.port : '')))
                + row('Graph database', escapeHtmlSettings(String(data.graph_database || '')))
                + row('Graph schema', escapeHtmlSettings(String(data.graph_schema || '')))
                + row('Schema exists', data.schema_exists ? 'yes' : 'no')
                + row('Tables in schema', escapeHtmlSettings(String(data.tables_in_schema != null ? data.tables_in_schema : '')))
                + '<dt class="col-sm-4 text-muted text-warning small mt-2">Registry database</dt>'
                + '<dd class="col-sm-8 font-monospace text-break small mt-2 text-muted">'
                + escapeHtmlSettings(String(data.registry_database || ''))
                + ' <span class="text-muted">(PGDATABASE — registry only, separate from graph)</span></dd>'
            );
        } catch (e) {
            msgEl.className = 'small mb-2 text-danger';
            msgEl.innerHTML = '<i class="bi bi-x-circle me-1"></i>' + escapeHtmlSettings(e.message || 'Network error');
        } finally {
            if (btn) btn.disabled = false;
        }
    }

    // Spinner scoped to the Lakebase + Delta sections (deferred heavy load).
    function setGraphDbHeavyLoading(loading) {
        const lkBanner = document.getElementById('lakebaseSectionBanner');
        const lkPanel  = document.getElementById('lakebaseGraphPanel');
        const dtBanner = document.getElementById('deltaSectionBanner');
        const dtPanel  = document.getElementById('deltaGraphPanel');
        [lkBanner, dtBanner].forEach(function (banner) {
            if (!banner) return;
            banner.classList.toggle('d-none', !loading);
            banner.classList.toggle('d-flex', loading);
        });
        if (loading) {
            if (lkPanel) lkPanel.style.display = 'none';
            if (dtPanel) dtPanel.style.display = 'none';
        } else {
            applyGraphDbEnginePanels();
        }
    }

    function applyDeltaRegistryLocation(data) {
        const regLoc = document.getElementById('deltaRegistryLocation');
        if (!regLoc || !data) return;
        regLoc.textContent = data.storage_location
            || (data.registry_catalog && data.registry_schema
                ? data.registry_catalog + '.' + data.registry_schema
                : '(not configured — set Registry catalog & schema)');
    }

    // Delta panel load: fetch the saved Delta SQL-warehouse selection + registry
    // location. Single GET, so its spinner clears fast. The graph engine config
    // and the Lakebase/Delta remote cascade are deferred (see
    // loadGraphEngineConfig / loadGraphDbHeavyFromServer).
    async function loadDeltaWarehouseState() {
        try {
            const resp = await fetch('/settings/delta-warehouse', { credentials: 'same-origin' });
            const data = resp.ok ? await resp.json() : {};
            currentDeltaWarehouseId = data.delta_warehouse_id || '';
            effectiveDeltaWarehouseId = data.effective_delta_warehouse_id || '';
            const seaEl = document.getElementById('deltaUseSea');
            if (seaEl) seaEl.checked = !!data.use_sea;
            applyDeltaRegistryLocation(data);
        } catch (e) {
            console.log('Delta warehouse state load failed', e);
        }
    }

    // Graph engine JSON config load. Needed by a Lakebase global Save (the
    // config textarea) and as a prerequisite for the heavy cascade. Local-only
    // form mirroring runs here so saved values are pre-selected.
    async function loadGraphEngineConfig() {
        const ta  = document.getElementById('graphEngineConfig');
        try {
            const cfgResp = ta
                ? await fetch('/settings/graph-engine-config', { credentials: 'same-origin' })
                : null;
            const cfgData = cfgResp && cfgResp.ok ? await cfgResp.json() : {};
            if (ta && cfgData.success) {
                writeEngineConfigRoot(
                    normalizeEngineConfigRoot(cfgData.graph_engine_config || {})
                );
                const lhWid = (readEngineConfigRoot().lakehouse || {}).warehouse_id || '';
                if (lhWid) currentDeltaWarehouseId = lhWid;
            }
            applyLakebaseFormFromConfigTextarea();
            applyNeo4jFormFromConfigTextarea();
            prefillLakebaseConnectionFromConfig();
            graphEngineConfigLoaded = true;
        } catch (e) {
            console.log('Graph engine config load failed', e);
        }
    }

    // Heavy load: the remote Lakebase/Delta cascade — Delta warehouse listing,
    // Lakebase project→branch→db→schema pickers, the Lakebase health probe and
    // (managed_synced only) the UC catalog listing. Deferred until the user
    // actually opens the Lakebase or Delta sidebar section.
    async function loadGraphDbHeavyFromServer() {
        try {
            if (!graphEngineConfigLoaded) await loadGraphEngineConfig();
            await loadDeltaWarehouseSelect(
                currentDeltaWarehouseId,
                effectiveDeltaWarehouseId
            );
            await loadLakebaseProjects();
            prefillLakebaseConnectionFromConfig();
            await loadLakebaseGraphHealth();
            const syncModeEl = document.getElementById('lakebaseSyncMode');
            if (syncModeEl && syncModeEl.value === 'managed_synced') {
                await loadUcCatalogsForGraphEngine();
            }
        } catch (e) {
            console.log('Graph DB heavy refresh failed', e);
        } finally {
            applyGraphDbEnginePanels();
        }
    }

    /**
     * Populate the graph-read bound inputs (statement timeout + chat cap).
     * They sit in the Global section next to the other global bounds, so this
     * runs on page load rather than behind a section-open trigger.
     */
    async function loadGraphLimits() {
        const timeoutEl = document.getElementById('graphQueryTimeoutS');
        const capEl = document.getElementById('graphChatResultCap');
        if (!timeoutEl && !capEl) return;
        graphLimitsHydrated = false;
        try {
            const resp = await fetch('/settings/graph-limits', { credentials: 'same-origin' });
            if (!resp.ok) return;
            const data = await resp.json();
            if (!data || !data.success) return;
            if (timeoutEl && typeof data.graph_query_timeout_s === 'number') {
                timeoutEl.value = String(data.graph_query_timeout_s);
            }
            if (capEl && typeof data.graph_chat_result_cap === 'number') {
                capEl.value = String(data.graph_chat_result_cap);
            }
            graphLimitsHydrated = true;
        } catch (e) {
            console.log('Graph limits load failed', e);
        }
    }

    async function loadDataAssetsImportLimit() {
        const el = document.getElementById('dataAssetsImportLimit');
        if (!el) return;
        try {
            const resp = await fetch('/settings/data-assets-import-limit', { credentials: 'same-origin' });
            if (!resp.ok) return;
            const data = await resp.json();
            if (data && data.success && typeof data.data_assets_import_limit === 'number') {
                el.value = String(data.data_assets_import_limit);
            }
        } catch (e) {
            console.log('Data assets import limit load failed', e);
        }
    }

    async function loadExplorerPerTypeCap() {
        const el = document.getElementById('explorerPerTypeCap');
        if (!el) return;
        try {
            const resp = await fetch('/settings/explorer-per-type-cap', { credentials: 'same-origin' });
            if (!resp.ok) return;
            const data = await resp.json();
            if (data && data.success && typeof data.explorer_per_type_cap === 'number') {
                el.value = String(data.explorer_per_type_cap);
            }
        } catch (e) {
            console.log('Explorer per-type cap load failed', e);
        }
    }

    async function loadDeltaTripleStoreHealth(options) {
        const opts = options || {};
        const healthPanel = opts.healthPanel !== false;
        const out = document.getElementById('deltaHealthResult');
        const btn = document.getElementById('btnDeltaTripleStoreHealth');
        const regLoc = document.getElementById('deltaRegistryLocation');
        if (!out && !regLoc) return;
        if (btn && healthPanel) btn.disabled = true;
        if (healthPanel && out) {
            out.innerHTML = '<span class="text-muted"><span class="spinner-border spinner-border-sm me-1"></span>Checking…</span>';
        }
        try {
            const resp = await fetch('/settings/triple-store/databricks-health', { credentials: 'same-origin' });
            if (!resp.ok) {
                throw new Error('HTTP ' + resp.status);
            }
            const data = await resp.json();

            if (regLoc && !regLoc.textContent.replace(/[—\s]/g, '')) {
                applyDeltaRegistryLocation(data);
            }

            if (!healthPanel || !out) return;

            if (!data.registry_configured) {
                out.innerHTML =
                    '<div class="alert alert-warning mb-0 py-2">' +
                    '<i class="bi bi-exclamation-triangle me-1"></i>' +
                    'Registry catalog/schema is not configured. Go to <strong>Settings → Registry</strong> first.' +
                    '</div>';
                return;
            }

            const permissions = Array.isArray(data.permissions) ? data.permissions : [];
            const probeReachable = !!data.accessible;
            const isOperational = !!data.operational;
            const statusClass = isOperational ? 'text-success' : 'text-danger';
            const statusIcon = isOperational ? 'bi-check-circle-fill' : 'bi-x-circle-fill';
            const statusLabel = isOperational ? 'Operational' : 'Missing permissions';
            const probeIcon = probeReachable ? 'bi-check-circle-fill text-success' : 'bi-x-circle-fill text-danger';
            const probeLabel = probeReachable ? 'Reachable' : 'Unreachable';
            const registryCatalog = escapeHtmlSettings(String(data.registry_catalog || ''));
            const registrySchema = escapeHtmlSettings(String(data.registry_schema || ''));
            const principal = escapeHtmlSettings(String(data.principal || ''));
            const details = [];

            permissions.forEach((item) => {
                const name = escapeHtmlSettings(String((item && item.name) || ''));
                const granted = !!(item && item.granted);
                const inheritedFrom = escapeHtmlSettings(String((item && item.inherited_from) || ''));
                const grantedClass = granted ? 'is-success' : 'is-failed';
                const grantedIcon = granted ? 'bi-check-circle-fill' : 'bi-x-circle-fill';
                const grantedLabel = granted ? 'Granted' : 'Missing';
                const inheritedLabel = inheritedFrom || '—';
                details.push(
                    '<tr>'
                    + '<td class="font-monospace small">' + name + '</td>'
                    + '<td><span class="ob-run-status ' + grantedClass + '"><i class="bi ' + grantedIcon + '" aria-hidden="true"></i>' + grantedLabel + '</span></td>'
                    + '<td class="font-monospace small">' + inheritedLabel + '</td>'
                    + '</tr>'
                );
            });

            let html = '<dl class="row small mb-3">';
            html += '<dt class="col-sm-3">Registry</dt><dd class="col-sm-9 font-monospace">'
                + registryCatalog + '.' + registrySchema + '</dd>';
            html += '<dt class="col-sm-3">Principal</dt><dd class="col-sm-9 font-monospace">'
                + principal + '</dd>';
            html += '<dt class="col-sm-3">Permission probe</dt><dd class="col-sm-9">'
                + '<span><i class="bi ' + probeIcon + ' me-1"></i>' + probeLabel + '</span></dd>';
            html += '</dl>';

            html += '<div class="small fw-semibold mb-2">Required permissions</div>';
            if (details.length) {
                html += '<div class="table-responsive mb-2">'
                    + '<table class="table table-hover align-middle ob-runs-table" data-ob-sortable>'
                    + '<thead><tr>'
                    + '<th>Permission</th><th>Status</th><th>Inherited from</th>'
                    + '</tr></thead><tbody>'
                    + details.join('')
                    + '</tbody></table></div>';
            } else {
                html += '<p class="small text-muted mb-2">No permission details returned.</p>';
            }

            html += '<p class="mb-0 fw-semibold ' + statusClass + '">'
                + '<i class="bi ' + statusIcon + ' me-1"></i>' + statusLabel + '</p>';

            if (data.error) {
                html += '<p class="small text-warning mt-2 mb-0">'
                    + '<i class="bi bi-exclamation-triangle me-1"></i>'
                    + escapeHtmlSettings(String(data.error))
                    + '</p>';
            }
            out.innerHTML = html;
        } catch (e) {
            if (healthPanel && out) {
                out.innerHTML = '<span class="text-danger">' + escapeHtmlSettings(e.message || 'Error') + '</span>';
            }
        } finally {
            if (btn && healthPanel) btn.disabled = false;
        }
    }

    document.getElementById('btnDeltaTripleStoreHealth')?.addEventListener('click', function () {
        loadDeltaTripleStoreHealth();
    });

    // Lazy-load Delta health when the Health tab is first opened
    (function () {
        const tabBtn = document.getElementById('dttab-health');
        let loaded = false;
        if (tabBtn) {
            tabBtn.addEventListener('shown.bs.tab', function () {
                if (!loaded) {
                    loaded = true;
                    loadDeltaTripleStoreHealth();
                }
            });
        }
    }());

    // ── Delta objects (UC tables / views in Registry schema) ───────────────
    async function loadDeltaObjects() {
        const btn = document.getElementById('btnLoadDeltaObjects');
        const result = document.getElementById('deltaObjectsResult');
        const regLoc = document.getElementById('deltaRegistryLocation');
        if (!result) return;

        if (btn) {
            btn.disabled = true;
            btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Loading…';
        }
        result.innerHTML = '';

        try {
            const resp = await fetch('/settings/triple-store/databricks-objects', { credentials: 'same-origin' });
            const data = resp.ok ? await resp.json() : {};
            if (!data.success) {
                result.innerHTML = '<div class="alert alert-warning small py-2 mt-2">'
                    + escapeHtmlSettings(data.message || data.detail || 'Failed to load objects') + '</div>';
                return;
            }

            applyDeltaRegistryLocation(data);

            if (!data.registry_configured) {
                result.innerHTML = '<div class="alert alert-warning small py-2 mt-2">'
                    + escapeHtmlSettings(data.message || 'Registry catalog/schema is not configured.') + '</div>';
                return;
            }

            const domains = data.domains || [];
            const orphans = data.orphans || [];
            const analyticsLocation = data.analytics_location || '';
            const analyticsByKey = {};
            (data.analytics || []).forEach(function (grp) {
                analyticsByKey[grp.key] = grp.items || [];
            });
            _dtDomainRegistry = {};
            _dtSimRegistry = {};
            _dtOrphanRegistry = {};

            const analyticsWarning = data.analytics_message
                ? '<div class="alert alert-warning small py-2 mt-2">'
                  + escapeHtmlSettings(data.analytics_message) + '</div>'
                : '';

            if (domains.length === 0 && orphans.length === 0) {
                result.innerHTML = analyticsWarning
                    + '<p class="small text-muted mt-2">No triple-store objects found in this schema.</p>';
                return;
            }

            function mkDropBtn(fullName, kind) {
                return '<button type="button" class="btn btn-outline-danger btn-sm py-0 px-2 dt-drop-obj-btn"'
                    + ' data-dt-full-name="' + escapeHtmlSettings(fullName) + '"'
                    + ' data-dt-kind="' + escapeHtmlSettings(kind) + '"'
                    + ' title="Drop ' + escapeHtmlSettings(kind) + '">'
                    + '<i class="bi bi-trash3"></i></button>';
            }

            function kindBadge(kind) {
                const map = {
                    view: 'bg-info-subtle text-info-emphasis',
                    table: 'bg-primary-subtle text-primary-emphasis',
                };
                return '<span class="badge border ' + (map[kind] || 'bg-secondary-subtle text-secondary-emphasis') + '">'
                    + kind.charAt(0).toUpperCase() + kind.slice(1) + '</span>';
            }

            function mkObjectRow(kind, name, fullName) {
                return '<tr>'
                    + '<td>' + kindBadge(kind) + '</td>'
                    + '<td class="font-monospace small">' + escapeHtmlSettings(name) + '</td>'
                    + '<td class="text-end">' + mkDropBtn(fullName, kind) + '</td>'
                    + '</tr>';
            }

            /** Scratch tables from a failed run read differently from real output. */
            function analyticsBadge(name) {
                const isWork = /_work(_|$)/.test(name);
                const cls = isWork
                    ? 'bg-warning-subtle text-warning-emphasis'
                    : 'bg-primary-subtle text-primary-emphasis';
                return '<span class="badge border ' + cls + ' lk-sync-badge">'
                    + (isWork ? 'work' : 'metrics') + '</span>';
            }

            function analyticsBlock(items, useFullName) {
                if (!items.length) return '';
                let h = '<div class="lk-sync-section border-top">';
                h += '<div class="lk-sync-header px-3 py-1 d-flex align-items-center gap-2">'
                    + '<span class="small text-muted fw-semibold" style="letter-spacing:.04em;font-size:.72rem;text-transform:uppercase">'
                    + '<i class="bi bi-graph-up me-1"></i>Analytics</span>';
                if (analyticsLocation) {
                    h += '<span class="badge bg-light border text-muted font-monospace" style="font-size:.68rem">'
                        + escapeHtmlSettings(analyticsLocation) + '</span>';
                }
                h += '</div><table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap lk-sync-table"><tbody>';
                items.forEach(function (o) {
                    h += '<tr>'
                        + '<td class="lk-col-type">' + analyticsBadge(o.name) + '</td>'
                        + '<td class="font-monospace lk-sync-uc-cell text-muted">'
                        + escapeHtmlSettings(useFullName ? o.full_name : o.name) + '</td>'
                        + '<td class="text-end lk-col-action">'
                        + mkDropBtn(o.full_name, o.kind) + '</td>'
                        + '</tr>';
                });
                h += '</tbody></table></div>';
                return h;
            }

            let html = analyticsWarning + '<div class="lk-domain-cards">';
            domains.forEach(function (grp, idx) {
                const key = grp.base;
                const analyticsItems = analyticsByKey[grp.key] || [];
                _dtDomainRegistry[key] = {
                    base: key,
                    sortedItems: grp.items || [],
                    analyticsItems: analyticsItems,
                };
                const collapseId = 'dtDomainCollapse_' + idx;

                html += '<div class="lk-domain-card">';
                html += '<div class="lk-domain-header">';
                html += '<button class="lk-domain-toggle" type="button"'
                    + ' data-bs-toggle="collapse" data-bs-target="#' + collapseId + '"'
                    + ' aria-expanded="false" aria-controls="' + collapseId + '">';
                html += '<i class="bi bi-chevron-right lk-chevron"></i>';
                html += '<i class="bi bi-box text-muted" style="font-size:.85rem"></i>';
                html += '<span class="lk-domain-name">' + escapeHtmlSettings(key) + '</span>';
                html += '<span class="badge bg-secondary-subtle text-secondary-emphasis border lk-domain-count">'
                    + ((grp.items || []).length + analyticsItems.length) + '</span>';
                html += '</button>';
                html += '<button type="button"'
                    + ' class="btn btn-sm btn-outline-danger lk-domain-delete-btn dt-drop-domain-btn"'
                    + ' data-dt-domain="' + escapeHtmlSettings(key) + '"'
                    + ' title="Delete all objects for this domain">'
                    + '<i class="bi bi-trash3 me-1"></i>Delete</button>';
                html += '</div>';
                html += '<div id="' + collapseId + '" class="collapse lk-domain-body">';
                const liveItems = (grp.items || []).filter(function (o) { return !simulationSuffix(o.name); });
                const simItems = (grp.items || []).filter(function (o) { return simulationSuffix(o.name); });
                if (liveItems.length) {
                    html += '<table class="table table-hover align-middle ob-runs-table" data-ob-sortable><thead><tr>'
                        + '<th class="lk-col-type">Type</th><th>Name</th>'
                        + '<th class="text-end lk-col-action" data-no-sort>Action</th>'
                        + '</tr></thead><tbody>';
                    liveItems.forEach(function (o) {
                        html += mkObjectRow(o.kind, o.name, o.full_name);
                    });
                    html += '</tbody></table>';
                }
                html += simulationSectionHtml(
                    key, '', simItems, _dtSimRegistry, 'dt-drop-sim-btn', 'data-dt-sim',
                    function (o) { return mkObjectRow(o.kind, o.name, o.full_name); }
                );
                html += analyticsBlock(analyticsItems, false);
                html += '</div></div>';
            });

            orphans.forEach(function (grp, idx) {
                _dtOrphanRegistry[grp.key] = { base: grp.base, sortedItems: grp.items || [] };
                const collapseId = 'dtOrphanCollapse_' + idx;

                html += '<div class="lk-domain-card">';
                html += '<div class="lk-domain-header">';
                html += '<button class="lk-domain-toggle" type="button"'
                    + ' data-bs-toggle="collapse" data-bs-target="#' + collapseId + '"'
                    + ' aria-expanded="false" aria-controls="' + collapseId + '">';
                html += '<i class="bi bi-chevron-right lk-chevron"></i>';
                html += '<i class="bi bi-exclamation-triangle text-warning" style="font-size:.85rem"></i>';
                html += '<span class="lk-domain-name">' + escapeHtmlSettings(grp.base) + '</span>';
                html += '<span class="badge bg-warning-subtle text-warning-emphasis border lk-domain-count">'
                    + (grp.items || []).length + '</span>';
                html += '</button>';
                html += '<button type="button"'
                    + ' class="btn btn-sm btn-outline-danger lk-domain-delete-btn dt-drop-orphan-btn"'
                    + ' data-dt-orphan="' + escapeHtmlSettings(grp.key) + '"'
                    + ' title="Delete these analytics tables">'
                    + '<i class="bi bi-trash3 me-1"></i>Delete</button>';
                html += '</div>';
                html += '<div id="' + collapseId + '" class="collapse lk-domain-body">';
                html += '<p class="small text-muted px-3 pt-2 mb-0">Analytics tables with no matching '
                    + 'triple-store objects — left over from a renamed or deleted context version.</p>';
                html += analyticsBlock(grp.items || [], true);
                html += '</div></div>';
            });
            html += '</div>';

            result.innerHTML = html;

            result.querySelectorAll('.dt-drop-domain-btn').forEach(function (el) {
                el.addEventListener('click', function () {
                    dropDeltaDomainObjects(this.dataset.dtDomain);
                });
            });
            result.querySelectorAll('.dt-drop-sim-btn').forEach(function (el) {
                el.addEventListener('click', function () {
                    dropDeltaSimulationObjects(this.dataset.dtSim);
                });
            });
            result.querySelectorAll('.dt-drop-orphan-btn').forEach(function (el) {
                el.addEventListener('click', function () {
                    dropDeltaOrphanObjects(this.dataset.dtOrphan);
                });
            });
            result.querySelectorAll('.dt-drop-obj-btn').forEach(function (el) {
                el.addEventListener('click', function () {
                    dropDeltaObject(this.dataset.dtFullName, this.dataset.dtKind);
                });
            });
            result.querySelectorAll('.lk-domain-card').forEach(function (card) {
                const collapseEl = card.querySelector('.collapse');
                if (!collapseEl) return;
                collapseEl.addEventListener('show.bs.collapse', function () { card.classList.add('lk-open'); });
                collapseEl.addEventListener('hide.bs.collapse', function () { card.classList.remove('lk-open'); });
            });
        } catch (e) {
            result.innerHTML = '<div class="alert alert-danger small py-2 mt-2">'
                + escapeHtmlSettings(e.message || 'Network error') + '</div>';
        } finally {
            if (btn) {
                btn.disabled = false;
                btn.innerHTML = '<i class="bi bi-arrow-clockwise me-1"></i> Load objects';
            }
        }
    }

    async function _execDropDelta(fullName) {
        const result = document.getElementById('deltaObjectsResult');
        _showDropSpinner(result, 'Dropping ' + fullName + '…');
        try {
            const resp = await fetch('/settings/graph-engine/drop-uc-object', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ full_name: fullName, is_sync: false }),
            });
            let data = {};
            try { data = await resp.json(); } catch (_) {}
            if (data.success) {
                showNotification('Dropped ' + fullName, 'success');
                await loadDeltaObjects();
            } else {
                const msg = data.detail || data.message || ('HTTP ' + resp.status);
                if (result) {
                    result.insertAdjacentHTML('afterbegin',
                        '<div class="alert alert-danger small py-2 mb-2">'
                        + escapeHtmlSettings(msg) + '</div>');
                }
                showNotification('Drop failed: ' + msg, 'danger');
            }
        } catch (e) {
            showNotification('Drop error: ' + (e.message || 'Network error'), 'danger');
        }
    }

    function _openDropConfirmModal(bodyHtml, fallbackMessage, onConfirm) {
        const modalEl = document.getElementById('lkDropConfirmModal');
        const bodyEl = document.getElementById('lkDropConfirmModalBody');
        const confirmBtn = document.getElementById('lkDropConfirmBtn');
        if (!modalEl || !bodyEl || !confirmBtn) {
            if (typeof showConfirmDialog === 'function') {
                showConfirmDialog({
                    title: 'Confirm drop',
                    message: fallbackMessage,
                    confirmText: 'Drop',
                    confirmClass: 'btn-danger',
                    icon: 'trash',
                }).then(function (ok) {
                    if (ok) onConfirm();
                });
            }
            return;
        }
        bodyEl.innerHTML = bodyHtml;
        const newBtn = confirmBtn.cloneNode(true);
        confirmBtn.parentNode.replaceChild(newBtn, confirmBtn);
        const modal = bootstrap.Modal.getOrCreateInstance(modalEl);
        newBtn.addEventListener('click', function () {
            modal.hide();
            onConfirm();
        });
        modal.show();
    }

    function dropDeltaObject(fullName, kind) {
        _openDropConfirmModal(
            'Drop <strong>' + escapeHtmlSettings(kind) + '</strong> <code>'
                + escapeHtmlSettings(fullName) + '</code>?',
            'Drop ' + kind + ' ' + fullName + '?',
            function () { _execDropDelta(fullName); }
        );
    }

    async function _execDropAllDelta(items) {
        const result = document.getElementById('deltaObjectsResult');
        const errors = [];
        const total = items.length;
        _showDropSpinner(result, 'Deleting ' + total + ' object' + (total !== 1 ? 's' : '') + '…');

        for (let i = 0; i < items.length; i++) {
            const o = items[i];
            const label = o.kind + ' ' + o.name;
            _showDropSpinner(result, 'Dropping ' + label + ' (' + (i + 1) + '/' + total + ')…');
            try {
                const resp = await fetch('/settings/graph-engine/drop-uc-object', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ full_name: o.full_name, is_sync: false }),
                });
                let data = {};
                try { data = await resp.json(); } catch (_) {}
                if (!data.success) {
                    const detail = data.detail || data.message || (resp.ok ? 'server returned failure' : 'HTTP ' + resp.status);
                    errors.push(label + ': ' + detail);
                }
            } catch (e) {
                errors.push(label + ': ' + (e.message || 'network error'));
            }
        }

        if (errors.length) {
            showNotification('Drops failed:\n' + errors.join('\n'), 'danger');
            if (result) {
                result.innerHTML = '<div class="alert alert-danger small py-2 mb-2"><strong>Drop errors:</strong><ul class="mb-0 mt-1 ps-3">'
                    + errors.map(function (err) { return '<li>' + escapeHtmlSettings(err) + '</li>'; }).join('')
                    + '</ul></div>';
            }
            return;
        }
        showNotification('All objects dropped', 'success');
        await loadDeltaObjects();
    }

    function dropDeltaSimulationObjects(simKey) {
        const entry = _dtSimRegistry[simKey];
        if (!entry) {
            showNotification('Simulation not found: ' + simKey, 'danger');
            return;
        }
        _confirmDropDelta(entry.id, entry.items || []);
    }

    function dropDeltaDomainObjects(domainKey) {
        const entry = _dtDomainRegistry[domainKey];
        if (!entry) {
            showNotification('Context not found: ' + domainKey, 'danger');
            return;
        }
        // Analytics tables come last: the triple-store drop order (views before
        // tables) is the one that matters, and these have no dependants.
        const items = (entry.sortedItems || []).concat(entry.analyticsItems || []);
        _confirmDropDelta(domainKey, items);
    }

    function dropDeltaOrphanObjects(orphanKey) {
        const entry = _dtOrphanRegistry[orphanKey];
        if (!entry) {
            showNotification('Analytics group not found: ' + orphanKey, 'danger');
            return;
        }
        _confirmDropDelta(entry.base, entry.sortedItems || []);
    }

    function _confirmDropDelta(label, items) {
        const count = items.length;
        const listHtml = items.map(function (o) {
            return '<li class="font-monospace small">' + escapeHtmlSettings(o.kind) + ': '
                + escapeHtmlSettings(o.name) + '</li>';
        }).join('');
        const bodyContent = 'Drop all <strong>' + count + ' object' + (count !== 1 ? 's' : '')
            + '</strong> for <code>' + escapeHtmlSettings(label) + '</code>?'
            + '<ul class="mt-2 mb-0 ps-3">' + listHtml + '</ul>';

        _openDropConfirmModal(
            bodyContent,
            'Drop all ' + count + ' objects for ' + label + '?',
            function () { _execDropAllDelta(items); }
        );
    }

    document.getElementById('btnLoadDeltaObjects')?.addEventListener('click', loadDeltaObjects);

    // cascading project → branch → database → schema
    document.getElementById('btnLoadLakebaseProjects')?.addEventListener('click', () => loadLakebaseProjects());
    document.getElementById('lakebaseProject')?.addEventListener('change', async function () {
        const branchSel = document.getElementById('lakebaseBranch');
        const dbSel     = document.getElementById('lakebaseGraphDb');
        const schSel    = document.getElementById('lakebaseGraphSchema');
        _setSelectLoading(branchSel, '(select a project first)');
        _setSelectLoading(dbSel,     '(select a branch first)');
        _setSelectLoading(schSel,    '(select a database first)');
        mergeLakebasePanelIntoConfigTextarea();
        if (this.value) await loadLakebaseBranches(this.value, '', '');
    });
    document.getElementById('lakebaseBranch')?.addEventListener('change', async function () {
        const dbSel  = document.getElementById('lakebaseGraphDb');
        const schSel = document.getElementById('lakebaseGraphSchema');
        _setSelectLoading(dbSel,  '(select a branch first)');
        _setSelectLoading(schSel, '(select a database first)');
        mergeLakebasePanelIntoConfigTextarea();
        if (this.value) await loadLakebasePgDatabases(this.value, '');
    });
    document.getElementById('lakebaseGraphDb')?.addEventListener('change', async function () {
        const schSel = document.getElementById('lakebaseGraphSchema');
        _setSelectLoading(schSel, '(select a database first)');
        mergeLakebasePanelIntoConfigTextarea();
        if (this.value) {
            const bp = document.getElementById('lakebaseBranch')?.value || '';
            await loadLakebasePgSchemas(this.value, _getCurrentSchemaValue(), bp);
        }
    });
    document.getElementById('lakebaseGraphSchema')?.addEventListener('change', function () {
        mergeLakebasePanelIntoConfigTextarea();
        const ucSchDisplay = document.getElementById('lakebaseUcSchemaDisplay');
        if (ucSchDisplay) ucSchDisplay.value = this.value || '';
    });

    // managed-sync options
    document.getElementById('lakebaseSyncMode')?.addEventListener('change', function () {
        toggleLakebaseManagedSyncPanel();
        updateLakebaseSyncModeHelp();
        mergeLakebasePanelIntoConfigTextarea();
    });
    document.getElementById('lakebaseSyncTableMode')?.addEventListener('change', mergeLakebasePanelIntoConfigTextarea);
    document.getElementById('lakebaseSyncTimeout')?.addEventListener('input',  mergeLakebasePanelIntoConfigTextarea);
    document.getElementById('lakebaseSyncTimeout')?.addEventListener('change', mergeLakebasePanelIntoConfigTextarea);

    // UC catalog change
    document.getElementById('btnLoadUcCatalogs')?.addEventListener('click', () => loadUcCatalogsForGraphEngine());
    document.getElementById('lakebaseUcCatalog')?.addEventListener('change', mergeLakebasePanelIntoConfigTextarea);

    document.getElementById('btnRefreshLakebaseGraphHealth')?.addEventListener('click', () => loadLakebaseGraphHealth());

    // ── Lakebase objects (schemas / tables / views) ──────────────────────────
    async function loadLakebaseObjects() {
        const btn    = document.getElementById('btnLoadLakebaseObjects');
        const result = document.getElementById('lakebaseObjectsResult');
        const dbSel  = document.getElementById('lakebaseGraphDb');
        if (!result) return;

        // Always query the BOUND Lakebase host (where GraphDBFactory writes data).
        // The branch_path from the Connection form refers to the provisioner target
        // project — not the actual connection host — so it must NOT be forwarded here.
        const database   = dbSel?.value   || '';
        if (btn) {
            btn.disabled = true;
            btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Loading…';
        }
        result.innerHTML = '';

        try {
            const params = new URLSearchParams();
            if (database) params.set('database', database);
            const url = '/settings/graph-engine/lakebase-objects'
                + (params.toString() ? '?' + params.toString() : '');
            const resp = await fetch(url, { credentials: 'same-origin' });
            const data = resp.ok ? await resp.json() : {};
            if (!data.success) {
                result.innerHTML = '<div class="alert alert-warning small py-2 mt-2">'
                    + escapeHtmlSettings(data.message || 'Failed to load objects') + '</div>';
                return;
            }

            const cu = data.current_user || '';
            const regSchema = data.registry_schema || 'ontobricks_registry';
            const schemas = (data.schemas || []).filter(o => o.name   !== regSchema);
            const tables  = (data.tables  || []).filter(o => o.schema !== regSchema);
            const views   = (data.views   || []).filter(o => o.schema !== regSchema);

            if (schemas.length === 0 && tables.length === 0 && views.length === 0) {
                result.innerHTML = '<p class="small text-muted mt-2">No objects owned by you in this database.</p>';
                return;
            }

            // ── helpers ─────────────────────────────────────────────────────
            function mkDropBtn(kind, schema, name) {
                return '<button type="button" class="btn btn-outline-danger btn-sm py-0 px-2 lk-drop-obj-btn"'
                    + ' data-lk-kind="'   + escapeHtmlSettings(kind)   + '"'
                    + ' data-lk-schema="' + escapeHtmlSettings(schema) + '"'
                    + ' data-lk-name="'   + escapeHtmlSettings(name)   + '"'
                    + ' title="Drop ' + escapeHtmlSettings(kind) + '">'
                    + '<i class="bi bi-trash3"></i></button>';
            }

            // Strip graph-storage and index suffixes to get the common base shared
            // by every physical object belonging to one domain/version card.
            // Tables: "{base}_sync", "{base}__app", "{base}_adj_*",
            //         "{base}_entity_search", "{base}_entity_search_asserted",
            //         "{base}_asserted_adj_*", "{base}_asserted_props",
            //         and "{base}_props" → base
            // Views:  "{base}"                          → base
            // Simulations: "{base}__sim_<id>", "{base}__smu_<id>",
            //              "{base}__smp_<id>", "{base}__smb_<id>",
            //              "{base}__smo_<id>", leftover "{base}__sms_<id>" → base
            function simulationSuffix(name) {
                const match = String(name || '').match(/__(sim|smu|sms|smp|smb|smo)_([a-z0-9]+)$/i);
                if (!match) return null;
                return { marker: match[1].toLowerCase(), id: match[2].toLowerCase() };
            }

            function objectBase(name, kind) {
                let base = String(name || '');
                const sim = simulationSuffix(base);
                if (sim) {
                    base = base.slice(0, -(3 + sim.marker.length + sim.id.length));
                } else if (kind === 'table') {
                    const domainSuffixes = [
                        '_entity_search_asserted',
                        '_entity_search',
                        '_asserted_adj_out',
                        '_asserted_adj_in',
                        '_asserted_props',
                        '_props',
                        '_adj_out',
                        '_adj_in',
                        '__overrides',
                        '__app',
                        '_sync',
                    ];
                    const suffix = domainSuffixes.find(candidate => base.endsWith(candidate));
                    if (suffix) base = base.slice(0, -suffix.length);
                } else if (kind === 'view' && base.endsWith('_asserted')) {
                    base = base.slice(0, -'_asserted'.length);
                }
                const contextBase = base.replace(/_v\d+$/i, '');
                if (contextBase) return contextBase;
                return name;
            }

            function kindBadge(kind) {
                const map = { view: 'bg-info-subtle text-info-emphasis', table: 'bg-primary-subtle text-primary-emphasis', schema: 'bg-secondary-subtle text-secondary-emphasis' };
                return '<span class="badge border ' + (map[kind] || 'bg-secondary-subtle text-secondary-emphasis') + '">'
                    + kind.charAt(0).toUpperCase() + kind.slice(1) + '</span>';
            }

            function mkObjectRow(kind, schemaName, name) {
                return '<tr>'
                    + '<td>' + kindBadge(kind) + '</td>'
                    + '<td class="font-monospace small">' + escapeHtmlSettings(name) + '</td>'
                    + '<td class="text-end">' + mkDropBtn(kind, schemaName, name) + '</td>'
                    + '</tr>';
            }

            // ── group tables + views by base (= domain label) ────────────────
            // Store in the module-level registry so onclick handlers can look
            // up items by key without embedding JSON in HTML attributes
            // (embedded JSON with " quotes breaks onclick="..." delimiters).
            _lkDomainRegistry = {};   // reset for this load
            _lkSimRegistry = {};
            _lkUCRegistry = {};

            [...tables.map(o => ({ kind: 'table', schemaName: o.schema, name: o.name })),
             ...views.map(o => ({ kind: 'view',  schemaName: o.schema, name: o.name }))]
            .forEach(o => {
                const base = objectBase(o.name, o.kind);
                if (!_lkDomainRegistry[base]) {
                    _lkDomainRegistry[base] = { base, schema: o.schemaName, items: [] };
                }
                _lkDomainRegistry[base].items.push(o);
            });

            // ── render ───────────────────────────────────────────────────────
            let html = '<p class="small text-muted mt-2 mb-3">Connected as: <code>'
                + escapeHtmlSettings(cu) + '</code>.'
                + ' <span><i class="bi bi-eye-slash me-1"></i>Registry schema'
                + ' (<code>' + escapeHtmlSettings(regSchema) + '</code>) hidden.</span></p>';

            // Context groups — custom collapse cards, one per domain, collapsed by default
            const domainKeys = Object.keys(_lkDomainRegistry).sort();
            if (domainKeys.length > 0) {
                html += '<div class="lk-domain-cards">';
                domainKeys.forEach((key, idx) => {
                    const grp = _lkDomainRegistry[key];
                    // views first (drop order: views before tables)
                    const sorted = [...grp.items].sort((a, b) => {
                        if (a.kind === b.kind) return 0;
                        return a.kind === 'view' ? -1 : 1;
                    });
                    // Store sorted order back so dropDomainObjects picks it up
                    grp.sortedItems = sorted;
                    const collapseId = 'lkDomainCollapse_' + idx;

                    html += '<div class="lk-domain-card">';

                    // ── header ────────────────────────────────────────────
                    html += '<div class="lk-domain-header">';
                    html += '<button class="lk-domain-toggle" type="button"'
                        + ' data-bs-toggle="collapse" data-bs-target="#' + collapseId + '"'
                        + ' aria-expanded="false" aria-controls="' + collapseId + '">';
                    html += '<i class="bi bi-chevron-right lk-chevron"></i>';
                    html += '<i class="bi bi-box text-muted" style="font-size:.85rem"></i>';
                    html += '<span class="lk-domain-name">' + escapeHtmlSettings(key) + '</span>';
                    html += '<span class="badge bg-secondary-subtle text-secondary-emphasis border lk-domain-count">'
                        + grp.items.length + '</span>';
                    html += '</button>';
                    html += '<button type="button"'
                        + ' class="btn btn-sm btn-outline-danger lk-domain-delete-btn lk-drop-domain-btn"'
                        + ' data-lk-domain="' + escapeHtmlSettings(key) + '"'
                        + ' title="Delete all objects for this domain">'
                        + '<i class="bi bi-trash3 me-1"></i>Delete</button>';
                    html += '</div>';

                    // ── body ──────────────────────────────────────────────
                    html += '<div id="' + collapseId + '" class="collapse lk-domain-body">';
                    const liveItems = sorted.filter(o => !simulationSuffix(o.name));
                    const simItems = sorted.filter(o => simulationSuffix(o.name));
                    if (liveItems.length) {
                        html += '<table class="table table-hover align-middle ob-runs-table" data-ob-sortable><thead><tr>'
                            + '<th class="lk-col-type">Type</th><th>Name</th>'
                            + '<th class="text-end lk-col-action" data-no-sort>Action</th>'
                            + '</tr></thead><tbody>';
                        liveItems.forEach(o => {
                            html += mkObjectRow(o.kind, o.schemaName, o.name);
                        });
                        html += '</tbody></table>';
                    }
                    if (simItems.length) {
                        const bySim = {};
                        simItems.forEach(o => {
                            const sim = simulationSuffix(o.name);
                            const sid = sim ? sim.id : 'simulation';
                            if (!bySim[sid]) bySim[sid] = [];
                            bySim[sid].push(o);
                        });
                        html += '<div class="lk-sim-section">';
                        html += '<div class="lk-sim-header">'
                            + '<i class="bi bi-diagram-3 text-muted"></i>'
                            + '<span>Simulations</span>'
                            + '<span class="badge bg-secondary-subtle text-secondary-emphasis border">'
                            + simItems.length + '</span></div>';
                        html += '<table class="table table-hover align-middle ob-runs-table"><thead><tr>'
                            + '<th class="lk-col-type">Type</th><th>Name</th>'
                            + '<th class="text-end lk-col-action">Action</th>'
                            + '</tr></thead><tbody>';
                        Object.keys(bySim).sort().forEach(sid => {
                            const bundle = [...bySim[sid]].sort((a, b) => {
                                if (a.kind === b.kind) return 0;
                                return a.kind === 'view' ? -1 : 1;
                            });
                            _lkSimRegistry[key + '::' + sid] = {
                                domain: key,
                                id: sid,
                                schema: grp.schema,
                                items: bundle,
                            };
                            html += '<tr class="lk-sim-group-row">'
                                + '<td colspan="2">'
                                + '<span class="font-monospace">' + escapeHtmlSettings(sid) + '</span>'
                                + '<span class="badge bg-secondary-subtle text-secondary-emphasis border ms-2">'
                                + bundle.length + '</span></td>'
                                + '<td class="text-end">'
                                + '<button type="button" class="btn btn-sm btn-outline-danger lk-sim-delete-btn lk-drop-sim-btn"'
                                + ' data-lk-sim="' + escapeHtmlSettings(key + '::' + sid) + '"'
                                + ' title="Drop this simulation sandbox and overlay">'
                                + '<i class="bi bi-trash3 me-1"></i>Delete</button>'
                                + '</td></tr>';
                            bundle.forEach(o => {
                                html += mkObjectRow(o.kind, o.schemaName, o.name);
                            });
                        });
                        html += '</tbody></table></div>';
                    }
                    // Placeholders filled after the main load by loadLakebaseSyncObjects()
                    // and loadLakebaseAnalyticsObjects()
                    html += '<div class="lk-sync-slot" data-lk-base="' + escapeHtmlSettings(key) + '"></div>';
                    html += '<div class="lk-analytics-slot" data-lk-base="' + escapeHtmlSettings(key) + '"></div>';
                    html += '</div>';

                    html += '</div>'; // /.lk-domain-card
                });
                html += '</div>'; // /.lk-domain-cards
            }


            result.innerHTML = html;

            // Wire buttons after DOM is ready — avoids JSON in HTML attributes
            result.querySelectorAll('.lk-drop-domain-btn').forEach(btn => {
                btn.addEventListener('click', function () {
                    dropDomainObjects(this.dataset.lkDomain);
                });
            });
            result.querySelectorAll('.lk-drop-sim-btn').forEach(btn => {
                btn.addEventListener('click', function () {
                    dropSimulationObjects(this.dataset.lkSim);
                });
            });
            result.querySelectorAll('.lk-drop-obj-btn').forEach(btn => {
                btn.addEventListener('click', function () {
                    dropLakebaseObject(
                        this.dataset.lkKind,
                        this.dataset.lkSchema,
                        this.dataset.lkName,
                        database,
                        '',
                    );
                });
            });

            // Toggle .lk-open on the card for chevron rotation + header style
            result.querySelectorAll('.lk-domain-card').forEach(card => {
                const collapseEl = card.querySelector('.collapse');
                if (!collapseEl) return;
                collapseEl.addEventListener('show.bs.collapse', () => card.classList.add('lk-open'));
                collapseEl.addEventListener('hide.bs.collapse', () => card.classList.remove('lk-open'));
            });

            // Best-effort: load UC/Lakeflow sync objects and inject into each domain slot
            loadLakebaseSyncObjects(database, '');
            loadLakebaseAnalyticsObjects();
        } catch (e) {
            result.innerHTML = '<div class="alert alert-danger small py-2 mt-2">'
                + escapeHtmlSettings(e.message || 'Network error') + '</div>';
        } finally {
            if (btn) {
                btn.disabled = false;
                btn.innerHTML = '<i class="bi bi-arrow-clockwise me-1"></i> Load objects';
            }
        }
    }

    function _showDropSpinner(result, msg) {
        if (result) {
            result.innerHTML = '<div class="d-flex align-items-center gap-2 py-3 text-muted small">'
                + '<span class="spinner-border spinner-border-sm" aria-hidden="true"></span>'
                + '<span>' + escapeHtmlSettings(msg) + '</span></div>';
        }
    }

    async function _execDrop(kind, schema, name, database, branchPath) {
        const label = kind === 'schema' ? '"' + name + '"' : '"' + schema + '"."' + name + '"';
        const result = document.getElementById('lakebaseObjectsResult');
        _showDropSpinner(result, 'Dropping ' + kind + ' ' + label + '…');
        try {
            const resp = await fetch('/settings/graph-engine/lakebase-drop-object', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ kind, schema, name, database: database || '' }),
            });
            let data = {};
            try { data = await resp.json(); } catch (_) {}
            if (data.success) {
                showNotification('Dropped ' + kind + ' ' + label, 'success');
                await loadLakebaseObjects();
            } else {
                const msg = data.detail || data.message || ('HTTP ' + resp.status);
                if (result) {
                    result.insertAdjacentHTML('afterbegin',
                        '<div class="alert alert-danger small py-2 mb-2">'
                        + escapeHtmlSettings(msg) + '</div>');
                }
                showNotification('Drop failed: ' + msg, 'danger');
            }
        } catch (e) {
            showNotification('Drop error: ' + (e.message || 'Network error'), 'danger');
        }
    }

    function dropLakebaseObject(kind, schema, name, database, branchPath) {
        const label = kind === 'schema' ? '"' + name + '"' : '"' + schema + '"."' + name + '"';
        const cascade = kind === 'schema' ? '<br><small class="text-muted">This will also drop all tables and views inside it (CASCADE).</small>' : '';
        _openDropConfirmModal(
            'Drop <strong>' + kind + '</strong> <code>' + escapeHtmlSettings(label) + '</code>?' + cascade,
            'Drop ' + kind + ' ' + label + (kind === 'schema' ? ' CASCADE?' : '?'),
            function () { _execDrop(kind, schema, name, database, branchPath); }
        );
    }

    // ── Permissions tab ──────────────────────────────────────────────────────

    function _lkPermEsc(s) {
        return String(s ?? '')
            .replace(/&/g, '&amp;').replace(/</g, '&lt;')
            .replace(/>/g, '&gt;').replace(/"/g, '&quot;');
    }

    function _lkPermBanner(cls, html) {
        const el = document.getElementById('lkPermBanner');
        if (!el) return;
        el.className = 'alert ' + cls + ' py-2 px-3 small mb-3';
        el.innerHTML = html;
    }

    async function _lkPermGrantEmail(email) {
        if (!email) {
            _lkPermBanner('alert-warning', 'Please select a user first.');
            return;
        }
        _lkPermBanner('alert-info',
            '<span class="spinner-border spinner-border-sm me-2" role="status"></span>Granting superuser to <strong>' + _lkPermEsc(email) + '</strong>…');
        try {
            const resp = await fetch('/settings/graph-engine/lakebase-grant-superuser', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({user_email: email}),
            });
            const data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.detail || data.message || 'Failed');
            _lkPermBanner('alert-success',
                '<i class="bi bi-check-circle me-1"></i>' + _lkPermEsc(data.message || 'Done'));
            await loadLakebasePermissions();
        } catch (e) {
            _lkPermBanner('alert-danger', 'Grant failed: ' + _lkPermEsc(e.message));
        }
    }

    async function loadLakebasePermissions() {
        const loading   = document.getElementById('lkPermLoading');
        const tableWrap = document.getElementById('lkPermTableWrap');
        const tbody     = document.getElementById('lkPermTbody');
        const empty     = document.getElementById('lkPermEmpty');
        const selUser   = document.getElementById('lkPermUserSelect');
        if (!loading) return;

        const bannerEl = document.getElementById('lkPermBanner');
        if (bannerEl) bannerEl.className = 'alert d-none py-2 px-3 small mb-3';
        loading.classList.remove('d-none');
        tableWrap.classList.add('d-none');

        let data;
        try {
            const resp = await fetch('/settings/graph-engine/lakebase-pg-roles');
            data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.detail || data.message || 'Failed');
        } catch (e) {
            loading.classList.add('d-none');
            _lkPermBanner('alert-danger', 'Could not load permissions: ' + _lkPermEsc(e.message));
            return;
        }

        // Build email→role lookup
        const roleMap = {};
        (data.roles || []).forEach(r => { roleMap[r.email.toLowerCase()] = r; });

        // Merge: app_users + any Postgres roles not in app_users
        const appUsers = data.app_users || [];
        const appEmails = new Set(appUsers.map(u => u.email.toLowerCase()));
        const extraRoles = (data.roles || []).filter(r => !appEmails.has(r.email.toLowerCase()));

        const allRows = [
            ...appUsers.map(u => ({email: u.email, display: u.display_name, fromApp: true})),
            ...extraRoles.map(r => ({email: r.email, display: r.email, fromApp: false})),
        ];

        // Populate dropdown
        if (selUser) {
            const prevVal = selUser.value;
            selUser.innerHTML = '<option value="">— select a user —</option>';
            allRows.forEach(row => {
                const opt = document.createElement('option');
                opt.value = row.email;
                opt.textContent = row.display + (row.display !== row.email ? ' (' + row.email + ')' : '');
                selUser.appendChild(opt);
            });
            if (prevVal) selUser.value = prevVal;
        }

        // Render table
        tbody.innerHTML = '';
        empty.classList.toggle('d-none', allRows.length > 0);
        allRows.forEach(row => {
            const em   = row.email.toLowerCase();
            const role = roleMap[em];
            const hasRole      = Boolean(role);
            const hasSuperuser = hasRole && role.has_superuser;

            const tr = document.createElement('tr');

            // User cell
            const tdUser = document.createElement('td');
            tdUser.className = 'align-middle';
            tdUser.innerHTML = row.display !== row.email
                ? '<span class="fw-semibold">' + _lkPermEsc(row.display) + '</span>'
                  + ' <span class="text-muted small">' + _lkPermEsc(row.email) + '</span>'
                : '<span class="font-monospace small">' + _lkPermEsc(row.email) + '</span>';
            tr.appendChild(tdUser);

            // Role cell
            const tdRole = document.createElement('td');
            tdRole.className = 'text-center align-middle';
            tdRole.innerHTML = hasRole
                ? '<span class="badge bg-success-subtle text-success-emphasis">yes</span>'
                : '<span class="badge bg-secondary-subtle text-secondary-emphasis">none</span>';
            tr.appendChild(tdRole);

            // Superuser cell
            const tdSu = document.createElement('td');
            tdSu.className = 'text-center align-middle';
            tdSu.innerHTML = hasSuperuser
                ? '<span class="badge bg-primary-subtle text-primary-emphasis"><i class="bi bi-shield-fill-check me-1"></i>superuser</span>'
                : '<span class="badge bg-warning-subtle text-warning-emphasis">no</span>';
            tr.appendChild(tdSu);

            // Action cell
            const tdBtn = document.createElement('td');
            tdBtn.className = 'text-end align-middle';
            const btn = document.createElement('button');
            btn.className = 'btn btn-xs btn-outline-primary py-0 px-2';
            btn.disabled = hasSuperuser;
            btn.dataset.email = row.email;
            btn.innerHTML = '<i class="bi bi-shield-plus me-1"></i>Grant';
            btn.addEventListener('click', function () {
                _lkPermGrantEmail(this.dataset.email);
            });
            tdBtn.appendChild(btn);
            tr.appendChild(tdBtn);

            tbody.appendChild(tr);
        });

        loading.classList.add('d-none');
        tableWrap.classList.remove('d-none');
    }

    // Wire Permissions tab listeners once
    (function () {
        const tabBtn     = document.getElementById('lktab-perms');
        const grantBtn   = document.getElementById('btnLkPermGrant');
        const refreshBtn = document.getElementById('btnLkPermRefresh');
        let loaded = false;

        if (tabBtn) {
            tabBtn.addEventListener('shown.bs.tab', function () {
                if (!loaded) { loaded = true; loadLakebasePermissions(); }
            });
        }
        if (grantBtn) {
            grantBtn.addEventListener('click', function () {
                const sel = document.getElementById('lkPermUserSelect');
                _lkPermGrantEmail(sel ? sel.value.trim() : '');
            });
        }
        if (refreshBtn) {
            refreshBtn.addEventListener('click', function () { loadLakebasePermissions(); });
        }
    }());

    /** Drop one simulation sandbox + overlay views (views first, then the table). */
    function dropSimulationObjects(simKey) {
        const entry = _lkSimRegistry[simKey];
        if (!entry) {
            showNotification('Simulation not found: ' + simKey, 'danger');
            return;
        }
        const items = entry.items || [];
        const schema = entry.schema;
        const database = document.getElementById('lakebaseGraphDb')?.value || '';
        const count = items.length;
        const listHtml = items.map(o =>
            '<li class="font-monospace small">' + escapeHtmlSettings(o.kind) + ': '
            + escapeHtmlSettings(o.name) + '</li>'
        ).join('');
        const bodyContent = 'Drop <strong>' + count + ' object' + (count !== 1 ? 's' : '')
            + '</strong> for simulation <code>' + escapeHtmlSettings(entry.id) + '</code>?'
            + '<ul class="mt-2 mb-0 ps-3">' + listHtml + '</ul>';

        _openDropConfirmModal(
            bodyContent,
            'Drop ' + count + ' objects for simulation ' + entry.id + '?',
            function () { _execDropAll(items, schema, database, '', []); }
        );
    }

    /** Drop all objects for a domain (views first, then tables, then UC/Lakeflow sync objects).
     *  Takes only the registry key — items are looked up from _lkDomainRegistry
     *  to avoid embedding JSON in HTML onclick attributes. */
    function dropDomainObjects(domainKey) {
        const entry = _lkDomainRegistry[domainKey];
        if (!entry) {
            showNotification('Context not found: ' + domainKey, 'danger');
            return;
        }
        const { schema, sortedItems: items } = entry;
        // Analytics tables drop through the same UC endpoint as the sync objects,
        // and come last because nothing depends on them.
        const ucItems = (_lkUCRegistry[domainKey] || []).concat(
            (_lkAnalyticsRegistry[domainKey] || []).map(function (o) {
                return { full_name: o.full_name, is_sync: false };
            })
        );
        const database   = document.getElementById('lakebaseGraphDb')?.value  || '';
        const branchPath = document.getElementById('lakebaseBranch')?.value   || '';
        const count = items.length + ucItems.length;

        const pgListHtml = items.map(o =>
            '<li class="font-monospace small">' + escapeHtmlSettings(o.kind) + ': '
            + escapeHtmlSettings(o.name) + '</li>'
        ).join('');
        const ucListHtml = ucItems.map(u =>
            '<li class="font-monospace small">'
            + (u.is_sync ? 'sync (Lakeflow): ' : 'delta: ')
            + escapeHtmlSettings(u.full_name) + '</li>'
        ).join('');
        const listHtml = pgListHtml + (ucListHtml
            ? '<li class="small text-muted mt-1 fw-semibold" style="list-style:none;margin-left:-1rem">Unity Catalog</li>'
              + ucListHtml
            : '');

        const bodyContent = 'Drop all <strong>' + count + ' object' + (count !== 1 ? 's' : '')
            + '</strong> for context <code>' + escapeHtmlSettings(domainKey) + '</code>?'
            + '<ul class="mt-2 mb-0 ps-3">' + listHtml + '</ul>';

        _openDropConfirmModal(
            bodyContent,
            'Drop all ' + count + ' objects for context ' + domainKey + '?',
            function () { _execDropAll(items, schema, database, branchPath, ucItems); }
        );
    }

    /** Execute sequential drops: Postgres objects first, then UC/Lakeflow sync objects. */
    async function _execDropAll(items, schema, database, branchPath, ucItems = []) {
        const result = document.getElementById('lakebaseObjectsResult');
        const errors = [];
        const total = items.length + ucItems.length;
        _showDropSpinner(result, 'Deleting ' + total + ' object' + (total !== 1 ? 's' : '') + '…');

        // ── Postgres objects ─────────────────────────────────────────────
        for (let i = 0; i < items.length; i++) {
            const o = items[i];
            _showDropSpinner(result, 'Dropping ' + o.kind + ' ' + o.name + ' (' + (i + 1) + '/' + total + ')…');
            try {
                const resp = await fetch('/settings/graph-engine/lakebase-drop-object', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ kind: o.kind, schema, name: o.name, database: database || '' }),
                });
                let data = {};
                try { data = await resp.json(); } catch (_) { /* non-JSON body */ }
                if (!data.success) {
                    const detail = data.detail || data.message || (resp.ok ? 'server returned failure' : 'HTTP ' + resp.status);
                    errors.push(o.kind + ' ' + o.name + ': ' + detail);
                }
            } catch (e) {
                errors.push(o.kind + ' ' + o.name + ': ' + (e.message || 'network error'));
            }
        }

        // ── UC / Lakeflow sync objects ────────────────────────────────────
        for (let j = 0; j < ucItems.length; j++) {
            const u = ucItems[j];
            const label = (u.is_sync ? 'sync' : 'delta') + ' ' + u.full_name;
            _showDropSpinner(result, 'Dropping ' + label + ' (' + (items.length + j + 1) + '/' + total + ')…');
            try {
                const resp = await fetch('/settings/graph-engine/drop-uc-object', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ full_name: u.full_name, is_sync: u.is_sync }),
                });
                let data = {};
                try { data = await resp.json(); } catch (_) { /* non-JSON body */ }
                if (!data.success) {
                    const detail = data.detail || data.message || (resp.ok ? 'server returned failure' : 'HTTP ' + resp.status);
                    errors.push(label + ': ' + detail);
                }
            } catch (e) {
                errors.push(label + ': ' + (e.message || 'network error'));
            }
        }

        if (errors.length) {
            showNotification('Drops failed:\n' + errors.join('\n'), 'danger');
            if (result) {
                result.innerHTML = '<div class="alert alert-danger small py-2 mb-2"><strong>Drop errors:</strong><ul class="mb-0 mt-1 ps-3">'
                    + errors.map(e => '<li>' + escapeHtmlSettings(e) + '</li>').join('')
                    + '</ul></div>';
            }
        } else {
            showNotification('All context objects dropped', 'success');
        }
        _showDropSpinner(result, 'Reloading objects…');
        await loadLakebaseObjects();
    }


    /** Fetch UC/Lakeflow synced-table objects and inject into each domain's sync slot. */
    async function loadLakebaseSyncObjects(database, branchPath) {
        const slots = document.querySelectorAll('.lk-sync-slot');
        if (!slots.length) return;

        // Show a spinner in each slot while loading
        slots.forEach(slot => {
            slot.innerHTML = '<div class="lk-sync-loading d-flex align-items-center gap-2 px-3 py-2 border-top">'
                + '<span class="spinner-border spinner-border-sm text-muted" aria-hidden="true"></span>'
                + '<span class="small text-muted">Loading sync objects…</span></div>';
        });

        function stateBadge(state) {
            const map = {
                ONLINE: 'bg-success-subtle text-success-emphasis',
                ONLINE_NO_PENDING_UPDATE: 'bg-success-subtle text-success-emphasis',
                PROVISIONING: 'bg-info-subtle text-info-emphasis',
                PROVISIONING_INITIAL_SNAPSHOT: 'bg-info-subtle text-info-emphasis',
                PROVISIONING_PIPELINE_RESOURCES: 'bg-info-subtle text-info-emphasis',
                ONLINE_TRIGGERED_UPDATE: 'bg-info-subtle text-info-emphasis',
                ONLINE_CONTINUOUS_UPDATE: 'bg-info-subtle text-info-emphasis',
                FAILED: 'bg-danger-subtle text-danger-emphasis',
                OFFLINE_FAILED: 'bg-danger-subtle text-danger-emphasis',
                TABLED_OFFLINE: 'bg-danger-subtle text-danger-emphasis',
                ERROR: 'bg-danger-subtle text-danger-emphasis',
                NOT_FOUND: 'bg-secondary-subtle text-secondary-emphasis',
                TIMEOUT: 'bg-warning-subtle text-warning-emphasis',
                UNKNOWN: 'bg-secondary-subtle text-secondary-emphasis',
            };
            const cls = map[state] || 'bg-secondary-subtle text-secondary-emphasis';
            return '<span class="badge border ' + cls + ' lk-sync-state-badge">'
                + escapeHtmlSettings(state || '—') + '</span>';
        }

        try {
            const params = new URLSearchParams();
            if (database)   params.set('database',    database);
            if (branchPath) params.set('branch_path', branchPath);
            const url = '/settings/graph-engine/lakebase-sync-objects'
                + (params.toString() ? '?' + params.toString() : '');
            const resp = await fetch(url, { credentials: 'same-origin' });
            const data = resp.ok ? await resp.json() : {};

            if (!data.success || !data.uc_tables?.length) {
                slots.forEach(slot => { slot.innerHTML = ''; });
                return;
            }

            // Group UC tables by domain base name:
            //   "domain_v1_sync"  → base "domain_v1"  (Lakeflow synced table)
            //   "domain_v1"       → base "domain_v1"  (Delta source table/view)
            const byBase = {};
            (data.uc_tables || []).forEach(t => {
                const base = t.name.endsWith('_sync') ? t.name.slice(0, -5) : t.name;
                if (!byBase[base]) byBase[base] = [];
                byBase[base].push(t);
            });
            // Publish to module-level registry so dropDomainObjects can include them.
            _lkUCRegistry = byBase;

            const ucLabel = data.uc_catalog && data.uc_schema
                ? data.uc_catalog + '.' + data.uc_schema : '';

            slots.forEach(slot => {
                const base = slot.dataset.lkBase || '';
                const tables = byBase[base];
                if (!tables || !tables.length) {
                    slot.innerHTML = '';
                    return;
                }

                let h = '<div class="lk-sync-section border-top">';
                h += '<div class="lk-sync-header px-3 py-1 d-flex align-items-center gap-2">'
                    + '<span class="small text-muted fw-semibold" style="letter-spacing:.04em;font-size:.72rem;text-transform:uppercase">'
                    + '<i class="bi bi-table me-1"></i>Unity Catalog</span>';
                if (ucLabel) {
                    h += '<span class="badge bg-light border text-muted font-monospace" style="font-size:.68rem">'
                        + escapeHtmlSettings(ucLabel) + '</span>';
                }
                h += '</div>';
                h += '<table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap lk-sync-table"><tbody>';

                function mkUCDropBtn(fullName, isSync) {
                    return '<button type="button" class="btn btn-outline-danger btn-sm py-0 px-1 lk-drop-uc-btn"'
                        + ' data-lk-full-name="' + escapeHtmlSettings(fullName) + '"'
                        + ' data-lk-is-sync="' + (isSync ? '1' : '0') + '"'
                        + ' title="Drop ' + escapeHtmlSettings(fullName) + '">'
                        + '<i class="bi bi-trash" style="font-size:.75rem"></i></button>';
                }

                tables.forEach(t => {
                    if (t.is_sync) {
                        // Lakeflow synced-table registration row
                        const pipelineLink = t.pipeline_id
                            ? ' <a href="#" class="lk-sync-pipeline-link small text-muted ms-1"'
                              + ' data-lk-pipeline-id="' + escapeHtmlSettings(t.pipeline_id) + '"'
                              + ' title="Copy pipeline ID: ' + escapeHtmlSettings(t.pipeline_id) + '">'
                              + '<i class="bi bi-clipboard" style="font-size:.7rem"></i></a>'
                            : '';
                        const errorTip = t.error
                            ? ' <span class="text-danger ms-1" title="' + escapeHtmlSettings(t.error) + '">'
                              + '<i class="bi bi-exclamation-circle" style="font-size:.75rem"></i></span>'
                            : '';
                        h += '<tr>'
                            + '<td class="lk-col-type"><span class="badge border bg-warning-subtle text-warning-emphasis lk-sync-badge">sync</span></td>'
                            + '<td class="font-monospace lk-sync-uc-cell">'
                            + escapeHtmlSettings(t.full_name) + errorTip + '</td>'
                            + '<td class="text-end text-nowrap lk-col-action">'
                            + (t.state ? stateBadge(t.state) : '') + pipelineLink
                            + ' ' + mkUCDropBtn(t.full_name, true) + '</td>'
                            + '</tr>';
                        // Lakeflow source table sub-row
                        if (t.source_table) {
                            h += '<tr class="lk-sync-source-row">'
                                + '<td></td>'
                                + '<td class="font-monospace lk-sync-uc-cell text-muted" colspan="2">'
                                + '<i class="bi bi-arrow-return-right me-1 text-muted" style="font-size:.7rem"></i>'
                                + 'source: ' + escapeHtmlSettings(t.source_table) + '</td>'
                                + '</tr>';
                        }
                    } else {
                        // Delta table / view row
                        const typeBadge = (t.table_type || '').toLowerCase() === 'view'
                            ? '<span class="badge border bg-info-subtle text-info-emphasis lk-sync-badge">view</span>'
                            : '<span class="badge border bg-primary-subtle text-primary-emphasis lk-sync-badge">delta</span>';
                        h += '<tr>'
                            + '<td class="lk-col-type">' + typeBadge + '</td>'
                            + '<td class="font-monospace lk-sync-uc-cell text-muted">'
                            + escapeHtmlSettings(t.full_name) + '</td>'
                            + '<td class="text-end text-nowrap lk-col-action">'
                            + mkUCDropBtn(t.full_name, false) + '</td>'
                            + '</tr>';
                    }
                });

                h += '</tbody></table></div>';
                slot.innerHTML = h;

                slot.querySelectorAll('.lk-sync-pipeline-link').forEach(a => {
                    a.addEventListener('click', function (e) {
                        e.preventDefault();
                        const pid = this.dataset.lkPipelineId || '';
                        if (pid && navigator.clipboard) {
                            navigator.clipboard.writeText(pid).then(() => {
                                showNotification('Pipeline ID copied: ' + pid, 'info', 2000);
                            });
                        } else if (pid) {
                            showNotification('Pipeline ID: ' + pid, 'info', 3000);
                        }
                    });
                });

                slot.querySelectorAll('.lk-drop-uc-btn').forEach(btn => {
                    btn.addEventListener('click', function () {
                        dropUCObject(
                            this.dataset.lkFullName,
                            this.dataset.lkIsSync === '1',
                        );
                    });
                });
            });
        } catch (e) {
            slots.forEach(slot => { slot.innerHTML = ''; });
        }
    }

    /** Postgres card base "<Domain>_V<n>" → the "<domain>_<n>" analytics slug. */
    function lkDomainMatchKey(base) {
        const m = /^(.+)_V([^_]+)$/i.exec(base || '');
        return m ? (m[1] + '_' + m[2]).toLowerCase() : '';
    }

    function _lkAnalyticsBlock(items, location, useFullName) {
        function badge(name) {
            const isWork = /_work(_|$)/.test(name);
            const cls = isWork
                ? 'bg-warning-subtle text-warning-emphasis'
                : 'bg-primary-subtle text-primary-emphasis';
            return '<span class="badge border ' + cls + ' lk-sync-badge">'
                + (isWork ? 'work' : 'metrics') + '</span>';
        }

        let h = '<div class="lk-sync-section border-top">';
        h += '<div class="lk-sync-header px-3 py-1 d-flex align-items-center gap-2">'
            + '<span class="small text-muted fw-semibold" style="letter-spacing:.04em;font-size:.72rem;text-transform:uppercase">'
            + '<i class="bi bi-graph-up me-1"></i>Analytics (Unity Catalog)</span>';
        if (location) {
            h += '<span class="badge bg-light border text-muted font-monospace" style="font-size:.68rem">'
                + escapeHtmlSettings(location) + '</span>';
        }
        h += '</div><table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap lk-sync-table"><tbody>';
        items.forEach(function (o) {
            h += '<tr>'
                + '<td class="lk-col-type">' + badge(o.name) + '</td>'
                + '<td class="font-monospace lk-sync-uc-cell text-muted">'
                + escapeHtmlSettings(useFullName ? o.full_name : o.name) + '</td>'
                + '<td class="text-end text-nowrap lk-col-action">'
                + '<button type="button" class="btn btn-outline-danger btn-sm py-0 px-1 lk-drop-uc-btn"'
                + ' data-lk-full-name="' + escapeHtmlSettings(o.full_name) + '"'
                + ' data-lk-is-sync="0"'
                + ' title="Drop ' + escapeHtmlSettings(o.full_name) + '">'
                + '<i class="bi bi-trash" style="font-size:.75rem"></i></button>'
                + '</td></tr>';
        });
        h += '</tbody></table></div>';
        return h;
    }

    function _wireUCDropButtons(root) {
        root.querySelectorAll('.lk-drop-uc-btn').forEach(function (btn) {
            btn.addEventListener('click', function () {
                dropUCObject(this.dataset.lkFullName, this.dataset.lkIsSync === '1');
            });
        });
    }

    /** Fetch UC analytics tables and inject them into each domain's analytics slot.
     *
     *  Orphans come from the server, which matches analytics against the UC
     *  triple-store objects every engine's Build writes. Matching them against
     *  the Postgres cards on this tab instead would flag every other backend's
     *  analytics as orphaned. */
    async function loadLakebaseAnalyticsObjects() {
        const slots = document.querySelectorAll('.lk-analytics-slot');
        const result = document.getElementById('lakebaseObjectsResult');
        if (!slots.length || !result) return;

        _lkAnalyticsRegistry = {};
        _lkOrphanRegistry = {};

        try {
            const resp = await fetch('/settings/triple-store/databricks-objects',
                                     { credentials: 'same-origin' });
            const data = resp.ok ? await resp.json() : {};
            if (!data.success) {
                slots.forEach(function (slot) { slot.innerHTML = ''; });
                return;
            }

            const location = data.analytics_location || '';
            const byKey = {};
            (data.analytics || []).forEach(function (grp) { byKey[grp.key] = grp.items || []; });

            slots.forEach(function (slot) {
                const base = slot.dataset.lkBase || '';
                const items = byKey[lkDomainMatchKey(base)] || [];
                if (!items.length) {
                    slot.innerHTML = '';
                    return;
                }
                _lkAnalyticsRegistry[base] = items;
                slot.innerHTML = _lkAnalyticsBlock(items, location, false);
                _wireUCDropButtons(slot);
            });

            const orphans = data.orphans || [];
            const cards = result.querySelector('.lk-domain-cards');
            if (!orphans.length || !cards) return;

            let html = '';
            orphans.forEach(function (grp, idx) {
                _lkOrphanRegistry[grp.key] = { base: grp.base, items: grp.items || [] };
                const collapseId = 'lkOrphanCollapse_' + idx;
                html += '<div class="lk-domain-card lk-orphan-card">';
                html += '<div class="lk-domain-header">';
                html += '<button class="lk-domain-toggle" type="button"'
                    + ' data-bs-toggle="collapse" data-bs-target="#' + collapseId + '"'
                    + ' aria-expanded="false" aria-controls="' + collapseId + '">';
                html += '<i class="bi bi-chevron-right lk-chevron"></i>';
                html += '<i class="bi bi-exclamation-triangle text-warning" style="font-size:.85rem"></i>';
                html += '<span class="lk-domain-name">' + escapeHtmlSettings(grp.base) + '</span>';
                html += '<span class="badge bg-warning-subtle text-warning-emphasis border lk-domain-count">'
                    + (grp.items || []).length + '</span>';
                html += '</button>';
                html += '<button type="button"'
                    + ' class="btn btn-sm btn-outline-danger lk-domain-delete-btn lk-drop-orphan-btn"'
                    + ' data-lk-orphan="' + escapeHtmlSettings(grp.key) + '"'
                    + ' title="Delete these analytics tables">'
                    + '<i class="bi bi-trash3 me-1"></i>Delete</button>';
                html += '</div>';
                html += '<div id="' + collapseId + '" class="collapse lk-domain-body">';
                html += '<p class="small text-muted px-3 pt-2 mb-0">Analytics tables with no matching '
                    + 'triple-store objects — left over from a renamed or deleted context version.</p>';
                html += _lkAnalyticsBlock(grp.items || [], location, true);
                html += '</div></div>';
            });
            cards.insertAdjacentHTML('beforeend', html);

            // Wire only the orphan cards — the domain cards already own their
            // handlers, and re-wiring their drop buttons would double-fire them.
            cards.querySelectorAll('.lk-orphan-card').forEach(function (card) {
                card.querySelectorAll('.lk-drop-orphan-btn').forEach(function (btn) {
                    btn.addEventListener('click', function () {
                        dropLakebaseOrphanObjects(this.dataset.lkOrphan);
                    });
                });
                _wireUCDropButtons(card);
                const collapseEl = card.querySelector('.collapse');
                if (!collapseEl) return;
                collapseEl.addEventListener('show.bs.collapse', () => card.classList.add('lk-open'));
                collapseEl.addEventListener('hide.bs.collapse', () => card.classList.remove('lk-open'));
            });
        } catch (e) {
            slots.forEach(function (slot) { slot.innerHTML = ''; });
        }
    }

    /** Confirm, then drop every analytics table of an orphaned group. */
    function dropLakebaseOrphanObjects(orphanKey) {
        const entry = _lkOrphanRegistry[orphanKey];
        if (!entry) {
            showNotification('Analytics group not found: ' + orphanKey, 'danger');
            return;
        }
        const ucItems = (entry.items || []).map(function (o) {
            return { full_name: o.full_name, is_sync: false };
        });
        const count = ucItems.length;
        const listHtml = ucItems.map(function (u) {
            return '<li class="font-monospace small">' + escapeHtmlSettings(u.full_name) + '</li>';
        }).join('');
        const bodyContent = 'Drop all <strong>' + count + ' analytics table'
            + (count !== 1 ? 's' : '') + '</strong> for <code>'
            + escapeHtmlSettings(entry.base) + '</code>?'
            + '<ul class="mt-2 mb-0 ps-3">' + listHtml + '</ul>';

        _openDropConfirmModal(
            bodyContent,
            'Drop all ' + count + ' analytics tables for ' + entry.base + '?',
            function () { _execDropAll([], '', '', '', ucItems); }
        );
    }

    /** Ask for confirmation, then DROP a Unity Catalog table or Lakeflow synced-table. */
    function dropUCObject(fullName, isSync) {
        const kindLabel = isSync ? 'Lakeflow sync table' : 'UC table';
        const warn = isSync
            ? '<br><small class="text-muted">This will also remove the Lakeflow pipeline registration.</small>'
            : '';
        const modalEl  = document.getElementById('lkDropConfirmModal');
        const bodyEl   = document.getElementById('lkDropConfirmModalBody');
        const confirmBtn = document.getElementById('lkDropConfirmBtn');
        if (!modalEl || !bodyEl || !confirmBtn) { return; }

        bodyEl.innerHTML = 'Are you sure you want to drop the ' + kindLabel
            + ' <strong>' + escapeHtmlSettings(fullName) + '</strong>?' + warn;

        const fresh = confirmBtn.cloneNode(true);
        confirmBtn.parentNode.replaceChild(fresh, confirmBtn);
        fresh.addEventListener('click', async function () {
            bootstrap.Modal.getInstance(modalEl)?.hide();
            try {
                const resp = await fetch('/settings/graph-engine/drop-uc-object', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ full_name: fullName, is_sync: isSync }),
                });
                const result = await resp.json();
                if (result.success) {
                    showNotification('Dropped: ' + fullName, 'success', 3000);
                    loadLakebaseObjects();
                } else {
                    showNotification('Error: ' + (result.message || result.detail || 'Unknown error'), 'error', 5000);
                }
            } catch (err) {
                showNotification('Request failed: ' + err.message, 'error', 5000);
            }
        });

        bootstrap.Modal.getOrCreateInstance(modalEl).show();
    }

    document.getElementById('btnLoadLakebaseObjects')?.addEventListener('click', loadLakebaseObjects);

    // ── Provision new graph DB from scratch ──────────────────────────────────
    const PROVISION_TASK_KEY = 'ontobricks_lakebase_provision_task';

    function updateProvProgress(percent, text) {
        const bar = document.getElementById('provProgressBar');
        const status = document.getElementById('provStatusText');
        if (bar) {
            const pct = Math.max(0, Math.min(100, percent || 0));
            bar.style.width = pct + '%';
            bar.textContent = pct + '%';
        }
        if (status && text) status.textContent = text;
    }

    function renderProvStepLog(task) {
        const list = document.getElementById('provStepLog');
        if (!list || !task || !Array.isArray(task.steps)) return;
        const icon = (s) => {
            if (s === 'completed') return '<i class="bi bi-check-circle-fill text-success me-2"></i>';
            if (s === 'running')   return '<span class="spinner-border spinner-border-sm text-primary me-2"></span>';
            if (s === 'failed')    return '<i class="bi bi-x-circle-fill text-danger me-2"></i>';
            if (s === 'skipped')   return '<i class="bi bi-dash-circle text-muted me-2"></i>';
            return '<i class="bi bi-circle text-muted me-2"></i>';
        };
        const rows = task.steps.map(s => {
            // Surface the live message under the running step and the error
            // under the failed step so each step has a visible log line.
            let detail = '';
            if (s.status === 'running' && task.message) {
                detail = '<div class="small text-muted ms-4">' +
                    escapeHtmlSettings(task.message) + '</div>';
            } else if (s.status === 'failed' && task.error) {
                detail = '<div class="small text-danger ms-4">' +
                    escapeHtmlSettings(task.error) + '</div>';
            }
            return '<li class="list-group-item bg-transparent px-0 py-1">' +
                '<div class="d-flex align-items-center">' +
                icon(s.status) + '<span>' +
                escapeHtmlSettings(s.description || s.name) + '</span></div>' +
                detail + '</li>';
        });
        list.innerHTML = rows.join('');
    }

    function _provDone() {
        const btn = document.getElementById('btnProvisionLakebaseGraph');
        if (btn) btn.disabled = false;
    }

    async function monitorProvisionTask(taskId) {
        const pollInterval = 1500;
        const area = document.getElementById('provProgressArea');
        if (area) area.classList.remove('d-none');
        while (true) {
            try {
                await new Promise(r => setTimeout(r, pollInterval));
                const resp = await fetch('/tasks/' + encodeURIComponent(taskId), { credentials: 'same-origin' });
                const data = await resp.json();
                if (!data.success) throw new Error('Task not found');
                const task = data.task;
                updateProvProgress(task.progress || 0, task.message || '');
                renderProvStepLog(task);

                if (task.status === 'completed') {
                    sessionStorage.removeItem(PROVISION_TASK_KEY);
                    const warnings = (task.result && task.result.warnings) || [];
                    if (warnings.length) {
                        showNotification('Graph DB created with ' + warnings.length +
                            ' warning(s): ' + warnings.join(' | '), 'warning', 8000);
                    } else {
                        showNotification('Lakebase graph DB created successfully!', 'success', 4000);
                    }
                    _provDone();
                    // Refresh the connection pickers so the new project shows up.
                    if (typeof loadLakebaseProjects === 'function') loadLakebaseProjects();
                    if (typeof refreshTasks === 'function') refreshTasks();
                    break;
                } else if (task.status === 'failed') {
                    sessionStorage.removeItem(PROVISION_TASK_KEY);
                    showNotification('Provisioning failed: ' + (task.error || 'Unknown error'), 'error', 8000);
                    _provDone();
                    break;
                } else if (task.status === 'cancelled') {
                    sessionStorage.removeItem(PROVISION_TASK_KEY);
                    showNotification('Provisioning was cancelled', 'warning');
                    _provDone();
                    break;
                }
            } catch (err) {
                sessionStorage.removeItem(PROVISION_TASK_KEY);
                showNotification('Provisioning monitoring failed: ' + (err.message || 'unknown'), 'error');
                _provDone();
                break;
            }
        }
    }

    // Lowercase + restrict to [a-z0-9_-]; mirrors the backend normaliser so
    // the value the operator sees matches what gets created.
    function normalizeProvName(raw) {
        return (raw || '').trim().toLowerCase()
            .replace(/[^a-z0-9_-]+/g, '_')
            .replace(/^[-_]+|[-_]+$/g, '');
    }

    // Per-keystroke variant: 1:1 char replacement (preserves caret position)
    // and no edge trimming so the operator can still type a leading "_".
    function normalizeProvNameLive(raw) {
        return (raw || '').toLowerCase().replace(/[^a-z0-9_-]/g, '_');
    }

    async function provisionLakebaseGraph() {
        const btn = document.getElementById('btnProvisionLakebaseGraph');
        const name = normalizeProvName(document.getElementById('provInstanceName')?.value);
        const database = normalizeProvName(document.getElementById('provDatabase')?.value);
        if (!name || !database) {
            showNotification('Instance name and Postgres database are required.', 'warning');
            return;
        }
        const payload = {
            name: name,
            capacity: document.getElementById('provCapacity')?.value || 'CU_2',
            branch: normalizeProvName(document.getElementById('provBranch')?.value) || 'production',
            database: database,
            schema: normalizeProvName(document.getElementById('provSchema')?.value) || 'ontobricks_graph',
            mcp_app_name: (document.getElementById('provMcpAppName')?.value || '').trim(),
            grant_uc_catalog: !!document.getElementById('provGrantUcCatalog')?.checked,
        };
        if (btn) btn.disabled = true;
        const list = document.getElementById('provStepLog');
        if (list) list.innerHTML = '';
        updateProvProgress(0, 'Starting…');
        const area = document.getElementById('provProgressArea');
        if (area) area.classList.remove('d-none');

        try {
            const resp = await fetch('/settings/graph-engine/lakebase-provision', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify(payload),
            });
            const data = await resp.json();
            if (!resp.ok || !data.success) {
                showNotification('Error: ' + (data.message || data.detail || 'Failed to start provisioning'), 'error', 6000);
                _provDone();
                return;
            }
            sessionStorage.setItem(PROVISION_TASK_KEY, data.task_id);
            monitorProvisionTask(data.task_id);
        } catch (err) {
            showNotification('Error: ' + err.message, 'error', 6000);
            _provDone();
        }
    }

    document.getElementById('btnProvisionLakebaseGraph')?.addEventListener('click', provisionLakebaseGraph);

    // Live-normalise the name fields on every keystroke so the operator always
    // sees a value that matches what the backend will create (lowercase,
    // [a-z0-9_-] only). The caret is restored since the replacement is 1:1.
    ['provInstanceName', 'provDatabase', 'provSchema'].forEach((id) => {
        document.getElementById(id)?.addEventListener('input', (e) => {
            const el = e.target;
            const start = el.selectionStart;
            const end = el.selectionEnd;
            const next = normalizeProvNameLive(el.value);
            if (next !== el.value) {
                el.value = next;
                try { el.setSelectionRange(start, end); } catch (_) { /* ignore */ }
            }
        });
    });

    // Resume a provisioning task across reloads (reopen the modal so the
    // live progress is visible again).
    (function _resumeProvisionTask() {
        const taskId = sessionStorage.getItem(PROVISION_TASK_KEY);
        if (taskId) {
            const btn = document.getElementById('btnProvisionLakebaseGraph');
            if (btn) btn.disabled = true;
            const modalEl = document.getElementById('lakebaseProvisionModal');
            if (modalEl && window.bootstrap) {
                bootstrap.Modal.getOrCreateInstance(modalEl).show();
            }
            monitorProvisionTask(taskId);
        }
    })();

    _initSchemaToggle();

    /** Persist the graph engine *connection* JSON config + Delta warehouse
     *  selection (used by global Save). The backend *selection* is per-domain
     *  now (Context -> General -> Knowledge Graph tab), so nothing is chosen
     *  here — only the Lakebase / Neo4j / Delta connection settings. */
    async function saveGraphDbSettings(errors) {
        const ta = document.getElementById('graphEngineConfig');
        const errDiv = document.getElementById('graphEngineConfigError');
        if (errDiv) errDiv.style.display = 'none';

        try {
            // Persist the Delta SQL-warehouse selection via its dedicated endpoint.
            if (deltaWarehouseHydrated) {
                await saveDeltaWarehouseSelection(errors);
            }

            if (!ta) {
                applyGraphDbEnginePanels();
                return;
            }

            // Fold connection panels into the textarea before POST. Always merge
            // Neo4j (form is hydrated by loadGraphEngineConfig). Lakebase panel
            // merge stays gated on the heavy load so empty Lakebase pickers
            // cannot blank project/branch/schema on a Neo4j-only Save.
            mergeNeo4jPanelIntoConfigTextarea();
            mergeLakehousePanelIntoConfigTextarea();
            if (graphDbHeavyLoaded) {
                mergeLakebasePanelIntoConfigTextarea();
            }

            let parsed;
            try {
                parsed = normalizeEngineConfigRoot(JSON.parse(ta.value || '{}'));
            } catch (parseErr) {
                errors.push('Graph DB config: invalid JSON (' + parseErr.message + ')');
                if (errDiv) {
                    errDiv.textContent = 'Invalid JSON: ' + parseErr.message;
                    errDiv.style.display = 'block';
                }
                return;
            }
            writeEngineConfigRoot(parsed);

            const cfgResp = await fetch('/settings/graph-engine-config', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ graph_engine_config: parsed }),
            });
            const cfgJson = await cfgResp.json();
            if (!cfgJson.success) {
                errors.push('Graph DB config: ' + (cfgJson.message || 'Unknown error'));
                return;
            }
            writeEngineConfigRoot(cfgJson.graph_engine_config || parsed);
            applyLakebaseFormFromConfigTextarea();
            applyNeo4jFormFromConfigTextarea();
            applyGraphDbEnginePanels();
            if (graphDbHeavyLoaded) loadLakebaseGraphHealth();
        } catch (e) {
            errors.push('Graph DB: ' + e.message);
        }
    }

    // =====================================================================
    //  TRIPLE STORE SECTIONS – lazy-load on first visit to lakebase or delta
    // =====================================================================

    document.addEventListener('sidebarSectionChanged', async (e) => {
        const s = e.detail?.section;
        if (s === 'ui') {
            await loadUIBranding();
            return;
        }
        if (s !== 'lakebase' && s !== 'delta' && s !== 'neo4j') return;

        // Neo4j only needs the registry graph_engine_config (URI / user / …).
        if (s === 'neo4j') {
            if (!graphEngineConfigLoaded) {
                const banner = document.getElementById('neo4jSectionBanner');
                if (banner) {
                    banner.classList.remove('d-none');
                    banner.classList.add('d-flex');
                }
                try {
                    await loadGraphEngineConfig();
                } finally {
                    if (banner) {
                        banner.classList.add('d-none');
                        banner.classList.remove('d-flex');
                    }
                }
            } else {
                applyNeo4jFormFromConfigTextarea();
            }
            return;
        }

        // Ensure the Delta warehouse state is present (covers a deep-link
        // race where the section activates before the page-load preload resolves).
        if (!graphDbLoaded) {
            try {
                await loadDeltaWarehouseState();
                graphDbLoaded = true;
            } catch (e) {
                console.log('Delta warehouse state load failed', e);
            }
        }

        // The heavy Lakebase/Delta data is only needed by those two sections;
        // load it lazily the first time either is opened.
        if (s === 'lakebase' || s === 'delta') {
            if (!graphDbHeavyLoaded) {
                graphDbHeavyLoaded = true;
                setGraphDbHeavyLoading(true);
                try {
                    await loadGraphDbHeavyFromServer();
                } finally {
                    setGraphDbHeavyLoading(false);
                }
            } else if (s === 'lakebase') {
                // Revisit → refresh the Lakebase health probe only.
                await loadLakebaseGraphHealth();
            }
        }
    });

    window.addEventListener('beforeunload', (event) => {
        if (!uiBrandingDirty) return;
        event.preventDefault();
        event.returnValue = '';
    });

    // =====================================================================
    //  GLOBAL SAVE BUTTON – warehouse, global prefs, CloudFetch, Graph DB
    // =====================================================================

    // ── Neo4j engine config — named connections ↔ textarea ───────────────────
    function mergeNeo4jPanelIntoConfigTextarea() {
        if (!document.getElementById('graphEngineConfig')) return;
        syncSelectedNeo4jFromForm();
        const root = readEngineConfigRoot();
        const connections = _neo4jConnections.map(c => {
            const out = {
                name: String(c.name || '').trim(),
                uri: String(c.uri || '').trim(),
                database: String(c.database || '').trim() || 'neo4j',
                username: String(c.username || '').trim(),
                secret_scope: String(c.secret_scope || '').trim(),
                secret_key: String(c.secret_key || '').trim(),
                encrypted: c.encrypted !== false,
                auth_method: 'databricks_secret',
            };
            return out;
        }).filter(c => c.name);
        root.neo4j = { connections: connections };
        writeEngineConfigRoot(root);
    }

    // Wire up Neo4j form field listeners — keep the textarea in sync as the
    // user edits the panel, so the save flow always serialises fresh values.
    [
        'neo4jConnectionName', 'neo4jUri', 'neo4jDatabase',
        'neo4jUsername', 'neo4jSecretScope', 'neo4jSecretKey',
        'neo4jEncrypted',
    ].forEach(id => {
        const el = document.getElementById(id);
        if (!el) return;
        el.addEventListener('input',  () => {
            syncSelectedNeo4jFromForm();
            renderNeo4jConnectionList();
            mergeNeo4jPanelIntoConfigTextarea();
        });
        el.addEventListener('change', () => {
            syncSelectedNeo4jFromForm();
            renderNeo4jConnectionList();
            mergeNeo4jPanelIntoConfigTextarea();
        });
    });
    // Scope change cascades into a fresh key list for that scope (the
    // previously selected key almost certainly doesn't exist in the new one).
    document.getElementById('neo4jSecretScope')?.addEventListener('change', (e) => {
        const selected = getSelectedNeo4jConnection();
        if (selected) selected.secret_key = '';
        loadNeo4jSecretKeys(e.target.value, false).then(() => {
            syncSelectedNeo4jFromForm();
            mergeNeo4jPanelIntoConfigTextarea();
        });
    });
    document.getElementById('btnRefreshNeo4jSecretScopes')?.addEventListener('click', () => {
        loadNeo4jSecretScopes(true).then(() => {
            syncSelectedNeo4jFromForm();
            mergeNeo4jPanelIntoConfigTextarea();
        });
    });
    document.getElementById('btnRefreshNeo4jSecretKeys')?.addEventListener('click', () => {
        const scope = document.getElementById('neo4jSecretScope')?.value || '';
        if (!scope) return;
        loadNeo4jSecretKeys(scope, true).then(() => {
            syncSelectedNeo4jFromForm();
            mergeNeo4jPanelIntoConfigTextarea();
        });
    });
    document.getElementById('btnAddNeo4jConnection')?.addEventListener('click', addNeo4jConnection);
    document.getElementById('btnDeleteNeo4jConnection')?.addEventListener('click', deleteSelectedNeo4jConnection);

    // Test-connection button — POSTs draft fields for the selected connection.
    document.getElementById('btnTestNeo4jConnection')?.addEventListener('click', async function () {
        const btn = this;
        const result = document.getElementById('neo4jTestResult');
        if (!result) return;
        const draft = readNeo4jDetailForm();
        if (_neo4jSelectedIdx < 0) {
            result.className = 'alert alert-warning mt-3 small';
            result.classList.remove('d-none');
            result.textContent = 'Select or add a connection first.';
            return;
        }
        const origHtml = btn.innerHTML;
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Testing…';
        result.className = 'alert alert-info mt-3 small';
        result.classList.remove('d-none');
        result.textContent = 'Sending Bolt handshake…';
        try {
            mergeNeo4jPanelIntoConfigTextarea();
            const resp = await fetch('/settings/graph-engine/neo4j-test', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({
                    connection_name: draft.name,
                    draft: draft,
                }),
            });
            const j = await resp.json();
            if (j.ok) {
                result.className = 'alert alert-success mt-3 small';
                const probe = j.cypher_probe
                    ? ' · <code>RETURN 1 AS probe</code> echoed ' +
                      j.cypher_probe.rows + ' row(s) — Cypher path live.'
                    : '';
                result.innerHTML =
                    '<i class="bi bi-check-circle me-1"></i>' +
                    '<strong>Connected</strong> to <code>' + j.uri + '</code> ' +
                    '(database <code>' + j.database + '</code>) in ' + j.latency_ms + ' ms · ' +
                    'credentials from <em>' + j.credentials_source + '</em>.' + probe;
            } else {
                result.className = 'alert alert-danger mt-3 small';
                const cat = j.category ? ' <span class="badge bg-danger-subtle text-danger-emphasis border ms-1">' + j.category + '</span>' : '';
                result.innerHTML =
                    '<i class="bi bi-x-circle me-1"></i>' +
                    '<strong>Test failed</strong>' + cat + ': ' +
                    (j.error || j.message || 'Unknown error');
            }
        } catch (e) {
            result.className = 'alert alert-danger mt-3 small';
            result.textContent = 'Test failed: ' + (e.message || e);
        } finally {
            btn.disabled = _neo4jSelectedIdx < 0;
            btn.innerHTML = origHtml;
        }
    });

    // =====================================================================
    //  NEO4J ADMIN — Objects (list + drop graphs)
    //  Reuses the shared #lkDropConfirmModal drop-confirmation modal.
    // =====================================================================

    // Graphs listed by the last loadNeo4jLabels() call, keyed by marker label,
    // so the per-row Drop handler looks up the item without embedding it in the
    // DOM (matches the _lkDomainRegistry pattern for Lakebase objects).
    let _neo4jLabelRegistry = {};

    async function loadNeo4jLabels() {
        const btn    = document.getElementById('btnLoadNeo4jLabels');
        const result = document.getElementById('neo4jLabelsResult');
        if (!result) return;

        if (btn) {
            btn.disabled = true;
            btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Loading…';
        }
        result.innerHTML = '';
        _neo4jLabelRegistry = {};

        try {
            const cname = objectsNeo4jConnectionName();
            if (!cname) {
                result.innerHTML = '<div class="alert alert-warning small py-2 mt-2">'
                    + 'Select a Neo4j connection first.</div>';
                return;
            }
            const resp = await fetch(
                '/settings/graph-engine/neo4j-labels?connection_name=' + encodeURIComponent(cname),
                { credentials: 'same-origin' }
            );
            const data = resp.ok ? await resp.json() : {};
            if (!data.success) {
                result.innerHTML = '<div class="alert alert-warning small py-2 mt-2">'
                    + escapeHtmlSettings(data.detail || data.message || 'Failed to load graphs') + '</div>';
                return;
            }

            const graphs = data.graphs || [];
            const database = data.database || '';
            if (graphs.length === 0) {
                result.innerHTML = '<p class="small text-muted mt-2">No OntoBricks graphs found in database <code>'
                    + escapeHtmlSettings(database) + '</code>.</p>';
                return;
            }

            let html = '<p class="small text-muted mt-2 mb-3">Database: <code>'
                + escapeHtmlSettings(database) + '</code> · '
                + graphs.length + ' graph' + (graphs.length === 1 ? '' : 's') + '.</p>';
            html += '<div class="ob-filter-bar" role="search" aria-label="Filter graphs">'
                + '<div class="ob-filter-search">'
                + '<i class="bi bi-search" aria-hidden="true"></i>'
                + '<input type="search" class="form-control form-control-sm" id="neo4jLabelsSearch"'
                + ' placeholder="Filter graphs" aria-label="Filter graphs by name"'
                + ' data-ob-filter="#neo4jLabelsTable" data-ob-count="#neo4jLabelsCount" data-ob-noun="graph">'
                + '</div>'
                + '<span class="ob-runs-count ms-auto" id="neo4jLabelsCount" aria-live="polite"></span>'
                + '</div>';
            html += '<div class="table-responsive" id="neo4jLabelsTable">'
                + '<table class="table table-hover align-middle ob-runs-table" data-ob-sortable>'
                + '<thead><tr>'
                + '<th>Graph</th>'
                + '<th class="text-end">Nodes</th>'
                + '<th class="text-end">Relationships</th>'
                + '<th class="text-end" data-no-sort>Action</th>'
                + '</tr></thead><tbody>';
            graphs.forEach(g => {
                _neo4jLabelRegistry[g.label] = g;
                html += '<tr>'
                    + '<td class="font-monospace small"><i class="bi bi-bezier2 me-1 text-primary"></i>'
                    + escapeHtmlSettings(g.label) + '</td>'
                    + '<td class="text-end">' + Number(g.nodes || 0).toLocaleString() + '</td>'
                    + '<td class="text-end">' + Number(g.edges || 0).toLocaleString() + '</td>'
                    + '<td class="text-end">'
                    + '<button type="button" class="btn btn-outline-danger btn-sm py-0 px-2 n4-drop-graph-btn"'
                    + ' data-n4-label="' + escapeHtmlSettings(g.label) + '" title="Drop graph">'
                    + '<i class="bi bi-trash3"></i></button>'
                    + '</td></tr>';
            });
            html += '</tbody></table></div>';
            result.innerHTML = html;

            result.querySelectorAll('.n4-drop-graph-btn').forEach(b => {
                b.addEventListener('click', () => dropNeo4jLabel(b.getAttribute('data-n4-label')));
            });
        } catch (e) {
            result.innerHTML = '<div class="alert alert-danger small py-2 mt-2">'
                + escapeHtmlSettings(e.message || 'Network error') + '</div>';
        } finally {
            if (btn) {
                btn.disabled = !objectsNeo4jConnectionName();
                btn.innerHTML = '<i class="bi bi-arrow-clockwise me-1"></i> Load graphs';
            }
        }
    }

    function dropNeo4jLabel(label) {
        const g = _neo4jLabelRegistry[label] || { label: label, nodes: 0, edges: 0 };
        const detail = '<br><small class="text-muted">Deletes all '
            + Number(g.nodes || 0).toLocaleString() + ' node(s), '
            + Number(g.edges || 0).toLocaleString() + ' relationship(s), the uniqueness '
            + 'constraint and the schema map.</small>';
        _openDropConfirmModal(
            'Drop graph <code>' + escapeHtmlSettings(label) + '</code>?' + detail,
            'Drop graph "' + label + '"? This deletes all its nodes and relationships.',
            function () { _execDropNeo4jLabel(label); }
        );
    }

    async function _execDropNeo4jLabel(label) {
        const result = document.getElementById('neo4jLabelsResult');
        if (result) {
            result.insertAdjacentHTML('afterbegin',
                '<div class="alert alert-info small py-2 mb-2" id="n4DropSpinner">'
                + '<span class="spinner-border spinner-border-sm me-1"></span> Dropping <code>'
                + escapeHtmlSettings(label) + '</code>…</div>');
        }
        try {
            const resp = await fetch('/settings/graph-engine/neo4j-drop-label', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({
                    label: label,
                    connection_name: objectsNeo4jConnectionName(),
                }),
            });
            let data = {};
            try { data = await resp.json(); } catch (_) {}
            if (data.success) {
                if (typeof showNotification === 'function') {
                    showNotification('Dropped graph ' + (data.dropped || label), 'success');
                }
                await loadNeo4jLabels();
            } else {
                const msg = data.detail || data.message || ('HTTP ' + resp.status);
                if (result) {
                    const sp = document.getElementById('n4DropSpinner');
                    if (sp) sp.remove();
                    result.insertAdjacentHTML('afterbegin',
                        '<div class="alert alert-danger small py-2 mb-2">' + escapeHtmlSettings(msg) + '</div>');
                }
            }
        } catch (e) {
            const sp = document.getElementById('n4DropSpinner');
            if (sp) sp.remove();
            if (result) {
                result.insertAdjacentHTML('afterbegin',
                    '<div class="alert alert-danger small py-2 mb-2">' + escapeHtmlSettings(e.message || 'Network error') + '</div>');
            }
        }
    }

    document.getElementById('btnLoadNeo4jLabels')?.addEventListener('click', loadNeo4jLabels);
    document.getElementById('neo4jObjectsConnection')?.addEventListener('change', () => {
        const result = document.getElementById('neo4jLabelsResult');
        if (result) result.innerHTML = '';
        _neo4jLabelRegistry = {};
        const cname = objectsNeo4jConnectionName();
        const hint = document.getElementById('neo4jSelectedHintObjects');
        if (hint) hint.classList.toggle('d-none', !!cname);
        const loadBtn = document.getElementById('btnLoadNeo4jLabels');
        if (loadBtn) loadBtn.disabled = !cname;
    });

    // Lazy-load Objects the first time the tab is shown (when a connection is set).
    document.getElementById('n4tab-objects')?.addEventListener('shown.bs.tab', function () {
        syncNeo4jObjectsConnectionSelect();
        if (objectsNeo4jConnectionName()
                && (!_neo4jLabelRegistry || Object.keys(_neo4jLabelRegistry).length === 0)) {
            loadNeo4jLabels();
        }
    });

    document.querySelectorAll('.btn-save-settings').forEach(saveBtn => saveBtn.addEventListener('click', async function () {
        const btn = this;
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Saving...';

        const errors = [];

        // 1. Save the dedicated build warehouse and transport.
        if (buildWarehouseHydrated) {
            await saveBuildWarehouseSelection(errors);
        }

        // 1b. Save CloudFetch (unchecked must persist, but only after hydrate).
        const cloudFetchInput = document.getElementById('useCloudFetch');
        if (cloudFetchInput && !cloudFetchHydrated) {
            errors.push(
                'CloudFetch: current value could not be read, so it was left '
                + 'unchanged. Reload the page and try again.'
            );
        }
        if (cloudFetchInput && cloudFetchHydrated) {
            try {
                const resp = await fetch('/settings/save-cloud-fetch', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ use_cloud_fetch: cloudFetchInput.checked })
                });
                const r = await resp.json();
                if (!r.success) errors.push('CloudFetch: ' + r.message);
            } catch (e) { errors.push('CloudFetch: ' + e.message); }
        }

        // 2. Save base URI
        const baseUri = document.getElementById('baseUriDefault').value.trim();
        if (baseUri) {
            try {
                const resp = await fetch('/settings/save-base-uri', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ base_uri: baseUri })
                });
                const r = await resp.json();
                if (!r.success) errors.push('Base URI: ' + r.message);
            } catch (e) { errors.push('Base URI: ' + e.message); }
        }

        // 3. Save registry cache TTL
        const ttlInput = document.getElementById('registryCacheTtl');
        if (ttlInput) {
            const ttl = parseInt(ttlInput.value, 10);
            if (!isNaN(ttl) && ttl >= 10) {
                try {
                    const resp = await fetch('/settings/save-registry-cache-ttl', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        credentials: 'same-origin',
                        body: JSON.stringify({ registry_cache_ttl: ttl })
                    });
                    const r = await resp.json();
                    if (!r.success) errors.push('Cache TTL: ' + r.message);
                } catch (e) { errors.push('Cache TTL: ' + e.message); }
            }
        }

        // 3b. Save edit-lock lease TTL (UI in minutes → API in seconds; 0 disables)
        const lockTtlInput = document.getElementById('editLockTtlMin');
        if (lockTtlInput) {
            const mins = parseInt(lockTtlInput.value, 10);
            if (!isNaN(mins) && mins >= 0) {
                try {
                    const resp = await fetch('/settings/save-edit-lock-ttl', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        credentials: 'same-origin',
                        body: JSON.stringify({ edit_lock_ttl_s: mins * 60 })
                    });
                    const r = await resp.json();
                    if (!r.success) errors.push('Edit lock lease: ' + r.message);
                } catch (e) { errors.push('Edit lock lease: ' + e.message); }
            }
        }

        // 3c. Save graph-read bounds (statement timeout + chat result cap;
        // 0/blank leaves the env-var / built-in default in force).
        const gTimeoutInput = document.getElementById('graphQueryTimeoutS');
        const gCapInput = document.getElementById('graphChatResultCap');
        const gTyped = (gTimeoutInput && gTimeoutInput.value.trim() !== '')
            || (gCapInput && gCapInput.value.trim() !== '');
        if ((gTimeoutInput || gCapInput) && (graphLimitsHydrated || gTyped)) {
            const body = {};
            if (gTimeoutInput) {
                const v = parseInt(gTimeoutInput.value, 10);
                body.graph_query_timeout_s = isNaN(v) ? 0 : Math.max(0, v);
            }
            if (gCapInput) {
                const v = parseInt(gCapInput.value, 10);
                body.graph_chat_result_cap = isNaN(v) ? 0 : Math.max(0, v);
            }
            try {
                const resp = await fetch('/settings/save-graph-limits', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify(body)
                });
                const r = await resp.json();
                if (!r.success) errors.push('Graph limits: ' + (r.message || 'save failed'));
            } catch (e) { errors.push('Graph limits: ' + e.message); }
        }

        const importLimitInput = document.getElementById('dataAssetsImportLimit');
        if (importLimitInput) {
            const v = parseInt(importLimitInput.value, 10);
            const limit = isNaN(v) ? 40 : Math.max(1, Math.min(500, v));
            try {
                const resp = await fetch('/settings/save-data-assets-import-limit', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ data_assets_import_limit: limit })
                });
                const r = await resp.json();
                if (!r.success) errors.push('Data assets import limit: ' + (r.message || 'save failed'));
                else if (typeof r.data_assets_import_limit === 'number') {
                    importLimitInput.value = String(r.data_assets_import_limit);
                }
            } catch (e) { errors.push('Data assets import limit: ' + e.message); }
        }

        const perTypeCapInput = document.getElementById('explorerPerTypeCap');
        if (perTypeCapInput) {
            const v = parseInt(perTypeCapInput.value, 10);
            const cap = isNaN(v) ? 20 : Math.max(0, Math.min(1000, v));
            try {
                const resp = await fetch('/settings/save-explorer-per-type-cap', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ explorer_per_type_cap: cap })
                });
                const r = await resp.json();
                if (!r.success) errors.push('Explorer entities per type: ' + (r.message || 'save failed'));
                else if (typeof r.explorer_per_type_cap === 'number') {
                    perTypeCapInput.value = String(r.explorer_per_type_cap);
                }
            } catch (e) { errors.push('Explorer entities per type: ' + e.message); }
        }

        // 3d. Save the Databricks graph-analytics job toggle. An explicit "off"
        // is sent as readily as an "on", because unchecking has to persist a
        // value that overrides the env-var default — but only once the checkbox
        // is known to hold the stored state. Posting an unhydrated box would
        // write its unchecked default over an admin's "on", and this handler is
        // shared by every section's Save button, so that would happen on a save
        // having nothing to do with analytics.
        const analyticsJobInput = document.getElementById('analyticsJobEnabled');
        if (analyticsJobInput && !analyticsJobHydrated) {
            errors.push(
                'Analytics job: current value could not be read, so it was left '
                + 'unchanged. Reload the page and try again.'
            );
        }
        if (analyticsJobInput && analyticsJobHydrated) {
            try {
                const resp = await fetch('/settings/save-analytics-job-enabled', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ analytics_job_enabled: analyticsJobInput.checked })
                });
                const r = await resp.json();
                if (!r.success) errors.push('Analytics job: ' + r.message);
                else loadAnalyticsJobEnabled();
            } catch (e) { errors.push('Analytics job: ' + e.message); }
        }

        // 3e. Save the Ontology → Evaluate toggle. Only once the checkbox holds the
        // stored state: this handler is shared by every Save button, and an
        // unhydrated (unchecked) box must not overwrite an admin's "on".
        const evolutionInput = document.getElementById('evolutionEnabled');
        if (evolutionInput && evolutionHydrated) {
            try {
                const resp = await fetch('/settings/save-evolution-enabled', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ evolution_enabled: evolutionInput.checked })
                });
                const r = await resp.json();
                if (!r.success) errors.push('Ontology Evaluate: ' + r.message);
                else loadEvolutionEnabled();
            } catch (e) { errors.push('Ontology Evaluate: ' + e.message); }
        }

        // 3f. Save the Intelligence → Communities toggle (same hydration guard).
        const communitiesInput = document.getElementById('communitiesEnabled');
        if (communitiesInput && communitiesHydrated) {
            try {
                const resp = await fetch('/settings/save-communities-enabled', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ communities_enabled: communitiesInput.checked })
                });
                const r = await resp.json();
                if (!r.success) errors.push('Intelligence Communities: ' + r.message);
                else loadCommunitiesEnabled();
            } catch (e) { errors.push('Intelligence Communities: ' + e.message); }
        }

        // 3g. Save the Intelligence → Patterns toggle (same hydration guard).
        const patternsInput = document.getElementById('patternsEnabled');
        if (patternsInput && patternsHydrated) {
            try {
                const resp = await fetch('/settings/save-patterns-enabled', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ patterns_enabled: patternsInput.checked })
                });
                const r = await resp.json();
                if (!r.success) errors.push('Intelligence Patterns: ' + r.message);
                else loadPatternsEnabled();
            } catch (e) { errors.push('Intelligence Patterns: ' + e.message); }
        }

        // 3h. Save the Allowed LLMs list (settings-allowed-llms.js).
        const allowedLlmsError = await window.AllowedLlms?.save();
        if (allowedLlmsError) errors.push('Allowed LLMs: ' + allowedLlmsError);

        // 4. Graph DB connection config + Delta warehouse (same tab; top Save only)
        if (!graphDbLoaded) {
            try {
                await loadDeltaWarehouseState();
                graphDbLoaded = true;
            } catch (e) {
                console.log('Graph DB refresh before save failed', e);
            }
        }
        // Ensure the graph engine JSON config is loaded first so the merge/save
        // cannot blank out the saved connection config.
        if (!graphEngineConfigLoaded) {
            try {
                await loadGraphEngineConfig();
            } catch (e) {
                console.log('Graph engine config load before save failed', e);
            }
        }
        await saveGraphDbSettings(errors);

        btn.disabled = false;
        btn.innerHTML = '<i class="bi bi-check-circle me-1"></i> Save';

        if (errors.length > 0) {
            showNotification('Some settings failed to save:\n' + errors.join('\n'), 'error');
        } else {
            showNotification('All settings saved', 'success', 2000);
        }
    }));
});
