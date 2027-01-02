/**
 * OntoBricks - Auto-Map Module
 * Batch automatic mapping for all unassigned entities and relationships.
 * Uses async task processing for auto-mapping.
 */

// Session storage key for persisting task ID
const AUTO_ASSIGN_TASK_KEY = 'ontobricks_autoassign_task';

const AUTO_ASSIGN_PROGRESS_CFG = {
    hostId: 'autoassign-modal-body',
    overlayId: 'autoAssignFormOverlay',
    overlayClass: 'task-progress-overlay',
    titleId: 'autoAssignOverlayTitle',
    messageId: 'autoAssignOverlayMessage',
    progressBarId: 'autoAssignOverlayProgress',
    stepLogId: 'autoAssignStepLog',
    activityPanelId: 'autoAssignActivityLogPanel',
    activityLogId: 'autoAssignActivityLog',
    agentMountId: 'autoAssignAgentStepsMount',
    title: 'Auto-mapping in progress…',
    subtitle: 'Generating SQL queries and column mappings with AI…',
};

function _drawAutoAssignGauge(canvasId, score) {
    if (typeof window._drawMappingGauge === 'function') {
        try { window._drawMappingGauge(canvasId, score); return; } catch (_) {}
    }
    const canvas = document.getElementById(canvasId);
    if (!canvas) return;
    const ctx = canvas.getContext('2d');
    if (!ctx) return;
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    if (score == null) {
        if (canvas.parentElement) canvas.parentElement.style.opacity = '0.3';
        return;
    }
    if (canvas.parentElement) canvas.parentElement.style.opacity = '1';
    const val = Math.max(0, Math.min(100, Math.round(score)));
    const color = val === 100 ? '#198754' : val >= 80 ? '#ffc107' : '#dc3545';
    const cx = canvas.width / 2;
    const cy = canvas.height - 4;
    const r = Math.min(cx, cy) - 6;
    ctx.lineWidth = 8;
    ctx.lineCap = 'round';
    ctx.beginPath();
    ctx.arc(cx, cy, r, Math.PI, 2 * Math.PI, false);
    ctx.strokeStyle = '#e9ecef';
    ctx.stroke();
    if (val > 0) {
        ctx.beginPath();
        ctx.arc(cx, cy, r, Math.PI, Math.PI + (val / 100) * Math.PI, false);
        ctx.strokeStyle = color;
        ctx.stroke();
    }
    ctx.textAlign = 'center';
    ctx.textBaseline = 'bottom';
    ctx.font = 'bold 13px system-ui, sans-serif';
    ctx.fillStyle = color;
    ctx.fillText(val + '%', cx, cy);
}

window.AutoAssignModule = {
    initialized: false,
    isRunning: false,
    isCancelled: false,
    results: [],
    currentTaskId: null,
    _modalWired: false,
    /** True while ontology / mappings / metadata are still loading for the dialog. */
    _preparing: false,
    _preparePromise: null,
    /** Task id currently being polled — prevents duplicate monitor loops. */
    _monitoringTaskId: null,
    /** True when /domain/metadata reports no UC tables — blocks Start. */
    _metadataMissing: false,
    /** Original {html, disabled} of action buttons while they show a spinner, by id. */
    _busyButtons: {},
    /** True while a one-click run from the Build page is submitting or running. */
    _pageBusy: false,
    _pageStarting: false,

    /**
     * Open the Batch Auto-Map modal (Studio / Manual / Build).
     */
    open: async function() {
        const modalEl = document.getElementById('autoAssignModal');
        if (!modalEl || typeof bootstrap === 'undefined' || !bootstrap.Modal) {
            showNotification('Auto-Map dialog is not available on this page.', 'warning');
            return;
        }
        this._wireModal(modalEl);
        // Disable Start immediately so a fast click cannot race the prepare path.
        this._setPreparing(true, 'Preparing Auto-Map…');
        bootstrap.Modal.getOrCreateInstance(modalEl).show();
        // shown.bs.modal also kicks prepare; share one in-flight promise.
        await this._prepareModal();
    },

    /**
     * One-click Auto-Map for Graph / Build: no dialog. Loads the same inputs as the
     * dialog, submits the async task through ``start()`` and keeps every
     * ``[data-automap-run]`` trigger disabled with a spinner until the run ends.
     * Progress stays in the navbar task tracker; the dialog remains reachable
     * from Studio / Manual.
     */
    runFromPage: async function() {
        if (this.isRunning) {
            // A run is already going: show its progress instead of starting another.
            await this.open();
            return;
        }
        if (this._pageStarting) return;
        this._pageStarting = true;
        this._setPageTriggersBusy(true);
        let submitted = false;
        try {
            await this.ensureLoaded();
            await this.refreshMappingConfig();
            await this.checkMetadataQuality();
            this._setPreparing(false);
            if (this._metadataMissing) {
                showNotification(
                    'No Unity Catalog metadata loaded. Load tables under Context → Metadata.',
                    'error'
                );
                return;
            }
            submitted = await this.start();
        } catch (error) {
            console.error('[AutoAssign] Run from page error:', error);
            this._setPreparing(false);
            showNotification('Error starting auto-map: ' + error.message, 'error');
        } finally {
            this._pageStarting = false;
            if (!submitted) this._setPageTriggersBusy(false);
        }
    },

    /** Disable (spinner) or restore every Build-page Auto-Map trigger. */
    _setPageTriggersBusy: function(busy) {
        this._pageBusy = !!busy;
        document.querySelectorAll('[data-automap-run]').forEach((el) => {
            this._applyPageTriggerState(el, !!busy);
        });
    },

    _applyPageTriggerState: function(el, busy) {
        const spinner = el.querySelector(':scope > .automap-run-spinner');
        const icon = el.querySelector(':scope > i.bi');
        if (busy) {
            if (spinner) return;
            el.dataset.automapWasDisabled = el.disabled ? '1' : '';
            el.disabled = true;
            el.setAttribute('aria-busy', 'true');
            const sp = document.createElement('span');
            sp.className = 'spinner-border spinner-border-sm me-1 automap-run-spinner';
            sp.setAttribute('role', 'status');
            sp.setAttribute('aria-hidden', 'true');
            if (icon) {
                icon.classList.add('d-none');
                icon.before(sp);
            } else {
                el.prepend(sp);
            }
            return;
        }
        if (!spinner) return;
        spinner.remove();
        if (icon) icon.classList.remove('d-none');
        el.disabled = el.dataset.automapWasDisabled === '1';
        delete el.dataset.automapWasDisabled;
        el.removeAttribute('aria-busy');
    },

    /** Re-apply the busy state after the Build card re-renders its buttons. */
    syncPageTriggers: function() {
        if (this._pageBusy) this._setPageTriggersBusy(true);
    },

    /** A run ended (any outcome): free the triggers and refresh Build readiness. */
    _finishPageRun: function() {
        this._setPageTriggersBusy(false);
        if (!document.querySelector('[data-automap-run]')) return;
        if (document.getElementById('dbxBuildReadinessCard')
            && typeof loadDatabricksBuildInfo === 'function') {
            loadDatabricksBuildInfo();
        } else if (typeof loadSyncInfo === 'function') {
            loadSyncInfo();
        }
    },

    _wireModal: function(modalEl) {
        if (this._modalWired) return;
        this._modalWired = true;
        const self = this;
        modalEl.addEventListener('shown.bs.modal', function() {
            self._prepareModal();
        });
        modalEl.addEventListener('hide.bs.modal', function() {
            if (self.isRunning) {
                showNotification(
                    'Auto-Map is running in the background. Track progress in the navbar.',
                    'info',
                    4000
                );
            }
        });
    },

    /**
     * Load ontology + mappings + metadata once per open. Concurrent callers
     * (open + shown.bs.modal) share the same promise so Start cannot race
     * and monitorTask cannot be started twice.
     */
    _prepareModal: async function() {
        if (this._preparePromise) return this._preparePromise;
        const self = this;
        this._preparePromise = (async function() {
            self._setPreparing(true, 'Loading ontology…');
            await self.ensureLoaded();
            self._setPreparing(true, 'Refreshing mapping status…');
            await self.init();
            self._setPreparing(false);
        })().finally(function() {
            self._preparePromise = null;
        });
        return this._preparePromise;
    },

    _setPreparing: function(preparing, message) {
        this._preparing = !!preparing;
        const el = document.getElementById('autoAssignPreparing');
        const textEl = document.getElementById('autoAssignPreparingText');
        if (textEl && message) textEl.textContent = message;
        if (el) {
            if (preparing) {
                el.classList.remove('d-none');
                el.classList.add('d-flex');
            } else {
                el.classList.add('d-none');
                el.classList.remove('d-flex');
            }
        }
        this._setStartBlocked(!!preparing || !!this._metadataMissing);
    },

    ensureLoaded: async function() {
        if (typeof window.MappingState === 'undefined') {
            window.MappingState = {
                config: { entities: [], relationships: [] },
                loadedOntology: null,
                initialized: false,
            };
        }
        if (!window.MappingState.loadedOntology) {
            try {
                const resp = await fetch('/ontology/load', { credentials: 'same-origin' });
                const data = await resp.json();
                if (data.success && data.config) {
                    window.MappingState.loadedOntology = data.config;
                }
            } catch (e) {
                console.error('[AutoAssign] Error loading ontology:', e);
            }
        }
        this._setPreparing(true, 'Loading mappings…');
        if (!window.MappingState.initialized || !window.MappingState.config?.entities?.length) {
            try {
                const resp = await fetch('/mapping/load', { credentials: 'same-origin' });
                const data = await resp.json();
                if (data.success && data.config) {
                    window.MappingState.config = data.config;
                }
            } catch (e) {
                console.error('[AutoAssign] Error loading mappings:', e);
            }
        }
        PropertyPairs.sync(window.MappingState);
        window.MappingState.initialized = true;
    },
    
    /**
     * Disable sidebar menus that should not be accessed while auto-map runs.
     */
    disableSidebarMenus: function() {
        document.querySelectorAll('.autoassign-disables').forEach(function(link) {
            link.classList.add('disabled');
            link.style.pointerEvents = 'none';
            link.style.opacity = '0.45';
            link.setAttribute('title', 'Auto-Map is running…');
        });
    },
    
    /**
     * Re-enable sidebar menus after auto-map finishes.
     */
    enableSidebarMenus: function() {
        document.querySelectorAll('.autoassign-disables').forEach(function(link) {
            link.classList.remove('disabled');
            link.style.pointerEvents = '';
            link.style.opacity = '';
            link.removeAttribute('title');
        });
    },
    
    /**
     * Refresh the mapping config from the server and update status cards.
     */
    refreshMappingConfig: async function() {
        try {
            const response = await fetch('/mapping/load', { credentials: 'same-origin' });
            const data = await response.json();
            if (data.success && data.config) {
                MappingState.config = data.config;
                if (typeof _stampExcludedFlags === 'function') _stampExcludedFlags();
                if (typeof window.refreshMappingLiveStatus === 'function') {
                    window.refreshMappingLiveStatus([]);
                }
                console.log('[AutoAssign] Mapping config refreshed from server');
            }
        } catch (e) {
            console.error('[AutoAssign] Error refreshing config:', e);
        }
        this.updateStatus();
    },
    
    /**
     * Initialize the module
     */
    init: async function() {
        if (!MappingState.initialized || !MappingState.loadedOntology) {
            console.log('AutoAssignModule: Waiting for MappingState to be ready...');
            return;
        }
        
        // Always refresh mapping config from server to get current mapping state
        await this.refreshMappingConfig();
        
        // Check for running task from previous session
        const savedTaskId = sessionStorage.getItem(AUTO_ASSIGN_TASK_KEY);
        if (savedTaskId) {
            console.log('[AutoAssign] Found saved task:', savedTaskId);
            this._setPreparing(true, 'Checking previous Auto-Map run…');
            await this.checkAndResumeTask(savedTaskId);
        }
        
        this.initialized = true;
        this.updateStatus();
        this._setPreparing(true, 'Checking Unity Catalog metadata…');
        await this.checkMetadataQuality();
    },

    /**
     * Fetch catalog metadata. Missing tables blocks Auto-Map; when tables
     * exist, warn about missing descriptions (hurts LLM mapping accuracy).
     */
    checkMetadataQuality: async function() {
        const warningEl = document.getElementById('metadataQualityWarning');
        if (!warningEl) return;

        let metadata;
        try {
            const resp = await fetch('/domain/metadata', { credentials: 'same-origin' });
            const data = await resp.json();
            if (!data.success || !data.has_metadata) {
                this._showMissingMetadataWarning(warningEl);
                return;
            }
            metadata = data.metadata;
        } catch (e) {
            console.warn('[AutoAssign] Could not fetch metadata for quality check:', e);
            this._showMissingMetadataWarning(warningEl);
            return;
        }

        const tables = metadata.tables || [];
        if (tables.length === 0) {
            this._showMissingMetadataWarning(warningEl);
            return;
        }
        this._metadataMissing = false;
        this._setStartBlocked(false);

        const tablesNoDesc = [];
        const columnsNoDesc = [];

        for (const t of tables) {
            const tName = t.full_name || t.name || '?';
            if (!t.comment || !t.comment.trim()) {
                tablesNoDesc.push(tName);
            }
            for (const col of (t.columns || [])) {
                if (!col.comment || !col.comment.trim()) {
                    columnsNoDesc.push({ table: tName, column: col.name || '?' });
                }
            }
        }

        const totalMissing = tablesNoDesc.length + columnsNoDesc.length;
        if (totalMissing === 0) {
            warningEl.classList.add('d-none');
            warningEl.style.display = 'none';
            return;
        }

        const collapseId = 'metaQualityDetails';
        const tableRows = tablesNoDesc.map(t =>
            `<li><i class="bi bi-table text-muted me-1"></i><code>${t}</code> — no table description</li>`
        ).join('');
        const colRows = columnsNoDesc.map(c =>
            `<li><i class="bi bi-columns text-muted me-1"></i><code>${c.table}</code> › <strong>${c.column}</strong> — no column description</li>`
        ).join('');

        warningEl.innerHTML = `
            <div class="alert alert-warning mb-0 py-2">
                <div class="d-flex align-items-start gap-2">
                    <i class="bi bi-exclamation-triangle-fill mt-1 flex-shrink-0"></i>
                    <div class="flex-grow-1">
                        <strong>Incomplete data asset descriptions may reduce mapping accuracy.</strong>
                        <span class="ms-1">${tablesNoDesc.length} table(s) and ${columnsNoDesc.length} column(s) are missing descriptions.</span>
                        <button class="btn btn-link btn-sm py-0 px-1 ms-1 text-warning-emphasis text-decoration-none"
                                type="button" data-bs-toggle="collapse" data-bs-target="#${collapseId}">
                            <i class="bi bi-chevron-down" style="font-size:0.75rem;"></i> Show details
                        </button>
                        <a href="/domain/?section=metadata" class="btn btn-link btn-sm py-0 px-1 ms-1 text-warning-emphasis text-decoration-none">
                            <i class="bi bi-pencil-square"></i> Edit descriptions
                        </a>
                        <div class="collapse mt-2" id="${collapseId}">
                            <ul class="list-unstyled mb-0 small" style="max-height:180px;overflow-y:auto;">
                                ${tableRows}${colRows}
                            </ul>
                        </div>
                    </div>
                </div>
            </div>`;
        warningEl.classList.remove('d-none');
        warningEl.style.display = 'block';
    },

    _showMissingMetadataWarning: function(warningEl) {
        this._metadataMissing = true;
        warningEl.innerHTML = `
            <div class="alert alert-danger mb-0 py-2">
                <div class="d-flex align-items-start gap-2">
                    <i class="bi bi-database-x mt-1 flex-shrink-0"></i>
                    <div class="flex-grow-1">
                        <strong>No Unity Catalog metadata loaded.</strong>
                        <span class="ms-1">Load tables under Context → Metadata before running Auto-Map.</span>
                        <a href="/domain/?section=metadata" class="btn btn-link btn-sm py-0 px-1 ms-1 text-danger text-decoration-none">
                            <i class="bi bi-cloud-download"></i> Load metadata
                        </a>
                    </div>
                </div>
            </div>`;
        warningEl.classList.remove('d-none');
        warningEl.style.display = 'block';
        this._setStartBlocked(true);
    },

    /**
     * Disable an action button and show a spinner inside it while a job is
     * being submitted (same pattern as the Save buttons). Restores the label
     * and the previous disabled state when called with ``busy`` false.
     */
    _setButtonBusy: function(id, busy) {
        const btn = document.getElementById(id);
        if (!btn) return;
        if (busy) {
            if (this._busyButtons[id]) return;
            this._busyButtons[id] = { html: btn.innerHTML, disabled: btn.disabled };
            btn.innerHTML = '<span class="spinner-border spinner-border-sm" role="status" aria-hidden="true"></span>';
            btn.disabled = true;
        } else if (this._busyButtons[id]) {
            btn.innerHTML = this._busyButtons[id].html;
            btn.disabled = this._busyButtons[id].disabled;
            delete this._busyButtons[id];
        }
    },

    _setStartBlocked: function(blocked) {
        const startBtn = document.getElementById('startAutoAssignBtn');
        const reassignBtn = document.getElementById('reassignAttrsBtn');
        const effectivelyBlocked = !!blocked || !!this._preparing || !!this._metadataMissing;
        if (startBtn) {
            startBtn.disabled = effectivelyBlocked || startBtn.classList.contains('btn-success');
            if (this._preparing) {
                startBtn.title = 'Preparing Auto-Map…';
            } else if (this._metadataMissing || blocked) {
                startBtn.title = 'Load Unity Catalog metadata first (Context → Metadata)';
            } else if (!startBtn.classList.contains('btn-success')) {
                startBtn.removeAttribute('title');
            }
        }
        if (reassignBtn) {
            reassignBtn.disabled = effectivelyBlocked;
        }
    },

    /**
     * Check if a saved task is still running and resume monitoring
     */
    checkAndResumeTask: async function(taskId) {
        try {
            const response = await fetch(`/tasks/${taskId}`, { credentials: 'same-origin' });
            const data = await response.json();
            
            if (!data.success) {
                sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
                return;
            }
            
            const task = data.task;
            
            if (task.status === 'running' || task.status === 'pending') {
                console.log('[AutoAssign] Resuming task monitoring:', taskId);
                this.currentTaskId = taskId;
                this.isRunning = true;
                this.disableSidebarMenus();
                this.showProgressUI();
                this.updateProgressFromTask(task);
                this.monitorTask(taskId);
            } else if (task.status === 'completed' && task.result) {
                // Stale session key only — apply results quietly (no completion toast;
                // the live monitor already notified when the run finished).
                console.log('[AutoAssign] Task completed, applying results');
                sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
                this.results = task.result.results || [];
                await this.saveMappingsFromTask(task.result);
                this.showReport({ notify: false });
                await this.refreshMappingConfig();
                this.enableSidebarMenus();
            } else if (task.status === 'failed') {
                sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
                showNotification('Previous auto-map failed: ' + (task.error || 'Unknown error'), 'error');
            } else {
                sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
            }
        } catch (error) {
            console.error('[AutoAssign] Error checking task:', error);
            sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
        }
    },
    
    /**
     * Filter to only get ObjectProperties (relationships), not DatatypeProperties (attributes)
     */
    filterObjectProperties: function(allProperties) {
        return allProperties.filter(prop => {
            if (prop.type) {
                return prop.type === 'ObjectProperty' || prop.type === 'owl:ObjectProperty';
            }
            if (prop.range) {
                const range = prop.range.toLowerCase();
                if (range.startsWith('xsd:') || range.includes('string') || range.includes('integer') || 
                    range.includes('decimal') || range.includes('date') || range.includes('boolean') ||
                    range.includes('float') || range.includes('double') || range.includes('time')) {
                    return false;
                }
            }
            return true;
        });
    },
    
    /**
     * Update the status display showing unassigned counts
     */
    updateStatus: function() {
        const ontology = MappingState.loadedOntology || {};
        const allClasses = ontology.classes || [];
        const allProperties = this.filterObjectProperties(ontology.properties || []);
        
        // Filter out excluded entities and relationships
        // Reference classes are mapped in their source context: never auto-mapped here.
        const classes = allClasses.filter(c => !c.excluded && !c.reference);
        // Relationships to a virtual entity stay in scope: Auto-Map maps them from the local
        // table's foreign key (the virtual end has no table here).
        const excludedNames = new Set(allClasses.filter(c => c.excluded).map(c => c.name || c.localName));
        const properties = allProperties.filter(p =>
            !p.excluded && !excludedNames.has(p.domain) && !excludedNames.has(p.range)
        );
        
        const entityMappings = MappingState.config?.entities || [];
        const relationshipMappings = MappingState.config?.relationships || [];
        
        // Count unassigned entities (non-excluded only)
        const assignedEntityUris = new Set(entityMappings.filter(m => m.sql_query).map(m => m.ontology_class));
        const unassignedEntities = classes.filter(c => !assignedEntityUris.has(c.uri));
        
        // Count unassigned relationships (non-excluded only)
        const assignedRelUris = new Set(relationshipMappings.filter(m => m.sql_query).map(m => m.property));
        const unassignedRels = properties.filter(p => !assignedRelUris.has(p.uri));
        
        // Count entities with missing attributes (assigned but incomplete, non-excluded)
        const mappingByClass = {};
        entityMappings.forEach(m => {
            const uri = m.ontology_class || m.class_uri;
            if (uri) mappingByClass[uri] = m;
        });
        
        const entitiesWithMissingAttrs = classes.filter(cls => {
            if (!assignedEntityUris.has(cls.uri)) return false;
            const dataProps = cls.dataProperties || [];
            if (dataProps.length === 0) return false;
            const em = mappingByClass[cls.uri] || {};
            const attrMap = em.attribute_mappings || {};
            const exclAttrs = new Set(em.excluded_attributes || []);
            // Only count included attributes as missing.
            return dataProps.some(dp => {
                const name = dp.name || dp.localName || '';
                return name && !exclAttrs.has(name) && !attrMap[name];
            });
        });
        
        // Excluded counts
        const excludedEntityCount = allClasses.filter(c => c.excluded).length;
        const excludedRelCount = allProperties.filter(p =>
            p.excluded || excludedNames.has(p.domain) || excludedNames.has(p.range)
        ).length;

        // Update UI - show assigned / total (non-excluded)
        const assignedEntityCount = classes.length - unassignedEntities.length;
        const assignedRelCount = properties.length - unassignedRels.length;
        const entityCountEl = document.getElementById('autoAssignEntityCount');
        const relCountEl = document.getElementById('autoAssignRelCount');
        const attrCountEl = document.getElementById('autoAssignAttrCount');
        const reassignBtn = document.getElementById('reassignAttrsBtn');

        const _excl = (n) => n > 0 ? ` <span class="text-warning-emphasis" title="${n} excluded" style="font-size:0.72rem;">· ${n} excl.</span>` : '';
        if (entityCountEl) entityCountEl.innerHTML = `${assignedEntityCount} / ${classes.length}${_excl(excludedEntityCount)}`;
        if (relCountEl) relCountEl.innerHTML = `${assignedRelCount} / ${properties.length}${_excl(excludedRelCount)}`;

        // Compute attribute completion across mapped entities (non-excluded)
        // Only included attributes (not in excluded_attributes) count towards the total.
        let totalAttributes = 0;
        let mappedAttributes = 0;
        let excludedAttrCount = 0;
        // Attributes of excluded entities count as excluded too.
        for (const cls of allClasses) {
            if (!cls.excluded) continue;
            excludedAttrCount += (cls.dataProperties || []).filter(dp => dp.name || dp.localName).length;
        }
        for (const cls of classes) {
            const dataProps = cls.dataProperties || [];
            if (dataProps.length === 0) continue;
            const em = mappingByClass[cls.uri] || {};
            const attrMap = em.attribute_mappings || {};
            const exclAttrs = new Set(em.excluded_attributes || []);
            for (const dp of dataProps) {
                const name = dp.name || dp.localName || '';
                if (!name) continue;
                if (exclAttrs.has(name)) { excludedAttrCount++; continue; }  // excluded — don't count in total
                totalAttributes++;
                if (attrMap[name]) mappedAttributes++;
            }
        }
        if (attrCountEl) attrCountEl.innerHTML = `${mappedAttributes} / ${totalAttributes}${_excl(excludedAttrCount)}`;

        // Draw gauges (reuses _drawMappingGauge from mapping-information.js)
        const entityPct = classes.length > 0 ? (assignedEntityCount / classes.length) * 100 : null;
        const attrPct = totalAttributes > 0 ? (mappedAttributes / totalAttributes) * 100 : null;
        const relPct = properties.length > 0 ? (assignedRelCount / properties.length) * 100 : null;
        _drawMappingGauge('gaugeAutoEntities', entityPct);
        _drawMappingGauge('gaugeAutoAttributes', attrPct);
        _drawMappingGauge('gaugeAutoRelationships', relPct);

        // Show re-assign button when entities have missing attributes
        if (reassignBtn) {
            reassignBtn.style.display = entitiesWithMissingAttrs.length > 0 ? 'inline-block' : 'none';
        }
        
        const startBtn = document.getElementById('startAutoAssignBtn');
        if (startBtn) {
            const allAssigned = unassignedEntities.length === 0 && unassignedRels.length === 0;
            if (allAssigned && classes.length > 0) {
                startBtn.disabled = true;
                startBtn.innerHTML = '<i class="bi bi-check-circle me-2"></i> All Mapped';
                startBtn.classList.remove('btn-primary');
                startBtn.classList.add('btn-success');
                startBtn.removeAttribute('title');
            } else {
                const count = unassignedEntities.length + unassignedRels.length;
                startBtn.innerHTML = `<i class="bi bi-lightning-charge me-2"></i> Auto-Map (${count})`;
                startBtn.classList.remove('btn-success');
                startBtn.classList.add('btn-primary');
                // Keep disabled while preparing or when UC metadata is missing.
                this._setStartBlocked(!!this._preparing || !!this._metadataMissing);
            }
        }
    },
    
    /**
     * Show progress overlay and disable action buttons.
     */
    showProgressUI: function() {
        const reportSection = document.getElementById('autoAssignReportSection');
        const startBtn = document.getElementById('startAutoAssignBtn');
        const reassignBtn = document.getElementById('reassignAttrsBtn');
        const cancelBtn = document.getElementById('cancelAutoAssignBtn');

        if (reportSection) reportSection.style.display = 'none';
        if (startBtn) startBtn.style.display = 'none';
        if (reassignBtn) reassignBtn.style.display = 'none';
        if (cancelBtn) cancelBtn.style.display = 'inline-block';
        this._setBackgroundBtnVisible(true);
        this._liveSigs = new Map();

        if (typeof TaskProgressUI !== 'undefined') {
            TaskProgressUI.clearPanels(AUTO_ASSIGN_PROGRESS_CFG);
            TaskProgressUI.setOverlayVisible(AUTO_ASSIGN_PROGRESS_CFG, true);
        }
    },

    /**
     * Hide progress overlay and restore action buttons.
     */
    hideProgressUI: function() {
        const startBtn = document.getElementById('startAutoAssignBtn');
        const cancelBtn = document.getElementById('cancelAutoAssignBtn');

        if (typeof TaskProgressUI !== 'undefined') {
            TaskProgressUI.setOverlayVisible(AUTO_ASSIGN_PROGRESS_CFG, false);
        }
        if (startBtn) startBtn.style.display = 'inline-block';
        if (cancelBtn) cancelBtn.style.display = 'none';
        this._setBackgroundBtnVisible(false);
    },

    /** "Run in background" closes the dialog so the Visual / List tabs can be watched live. */
    _setBackgroundBtnVisible: function(visible) {
        const btn = document.getElementById('runInBackgroundBtn');
        if (btn) btn.style.display = visible ? 'inline-block' : 'none';
    },

    /**
     * Update progress from task object (step checklist, activity log, live gauges).
     */
    updateProgressFromTask: function(task) {
        if (typeof TaskProgressUI !== 'undefined') {
            TaskProgressUI.updateFromTask(AUTO_ASSIGN_PROGRESS_CFG, task);
        }

        const res = task.result;
        if (res && res.live_stats) {
            const entityCountEl = document.getElementById('autoAssignEntityCount');
            const relCountEl = document.getElementById('autoAssignRelCount');
            if (entityCountEl) {
                entityCountEl.textContent = `${res.entities_assigned} / ${res.entities_total}`;
            }
            if (relCountEl) {
                relCountEl.textContent = `${res.relationships_assigned} / ${res.relationships_total}`;
            }

            const ePct = res.entities_total > 0
                ? (res.entities_assigned / res.entities_total) * 100
                : null;
            const rPct = res.relationships_total > 0
                ? (res.relationships_assigned / res.relationships_total) * 100
                : null;
            _drawMappingGauge('gaugeAutoEntities', ePct);
            _drawMappingGauge('gaugeAutoRelationships', rPct);
            this.applyLiveMappings(res);
        }
    },

    /** Per-URI signature of the live mappings already merged (reset per run). */
    _liveSigs: new Map(),

    /**
     * Merge the running task's per-item mappings into MappingState and repaint
     * the Visual / List tabs, so each item turns green / yellow as soon as the
     * agent submits it. Mirrors the server merge: an existing ``excluded``
     * flag is kept. The server reload on completion stays authoritative.
     */
    applyLiveMappings: function(res) {
        const cfg = window.MappingState && MappingState.config;
        if (!cfg) return;
        const changed = [];
        const merge = (key, incoming, keyOf) => {
            const entries = cfg[key] = cfg[key] || [];
            (incoming || []).forEach(m => {
                const uri = keyOf(m);
                const sig = JSON.stringify([m.sql_query, m.attribute_mappings || {}]);
                if (!uri || this._liveSigs.get(uri) === sig) return;
                this._liveSigs.set(uri, sig);
                const idx = entries.findIndex(e => keyOf(e) === uri);
                const merged = Object.assign({}, m);
                if (idx >= 0 && entries[idx].excluded && !('excluded' in m)) merged.excluded = true;
                if (idx >= 0) entries[idx] = merged; else entries.push(merged);
                changed.push(uri);
            });
        };
        merge('entities', res.live_entity_mappings, m => m.ontology_class || m.class_uri);
        merge('relationships', res.live_relationship_mappings, m => m.property);
        if (!changed.length) return;
        if (typeof window.refreshMappingLiveStatus === 'function') {
            window.refreshMappingLiveStatus(changed);
        }
    },
    
    /**
     * Save mappings from completed task result to the session (frontend-driven save).
     */
    saveMappingsFromTask: async function(taskResult) {
        // The backend's save_mappings_to_session already correctly merged the
        // agent results with existing mappings (preserving excluded flags).
        // We only need to refresh MappingState from the server — overwriting
        // MappingState.config here with agent-only results would lose excluded
        // entries and other pre-existing mappings that the agent did not touch.
        await this.refreshMappingConfig();
        console.log('[AutoAssign] Mappings refreshed from server after task completion');
    },
    
    /**
     * Monitor task until completion (polls /tasks/{taskId}).
     * Concurrent calls for the same task are ignored so completion toasts
     * fire only once (open + shown.bs.modal used to start two poll loops).
     */
    monitorTask: async function(taskId) {
        if (this._monitoringTaskId === taskId) {
            console.log('[AutoAssign] Already monitoring task', taskId);
            return;
        }
        this._monitoringTaskId = taskId;
        const pollInterval = 1500;
        
        try {
            while (true) {
                try {
                    await new Promise(r => setTimeout(r, pollInterval));
                    
                    const response = await fetch(`/tasks/${taskId}`, { credentials: 'same-origin' });
                    const data = await response.json();
                    
                    if (!data.success) {
                        throw new Error('Task not found');
                    }
                    
                    const task = data.task;
                    this.updateProgressFromTask(task);
                    
                    if (task.status === 'completed') {
                        sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
                        this.currentTaskId = null;
                        this.isRunning = false;
                        
                        if (task.result) {
                            this.results = task.result.results || [];
                            await this.saveMappingsFromTask(task.result);
                        }
                        
                        this.showReport({ notify: true });
                        await this.refreshMappingConfig();
                        this.enableSidebarMenus();
                        this._finishPageRun();
                        break;
                    } else if (task.status === 'failed') {
                        sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
                        this.currentTaskId = null;
                        this.isRunning = false;
                        this.hideProgressUI();
                        this.enableSidebarMenus();
                        this._finishPageRun();
                        await this.refreshMappingConfig();
                        showNotification('Auto-map failed: ' + (task.error || 'Unknown error'), 'error');
                        break;
                    } else if (task.status === 'cancelled') {
                        sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
                        this.currentTaskId = null;
                        this.isRunning = false;
                        this.hideProgressUI();
                        this.enableSidebarMenus();
                        this._finishPageRun();
                        await this.refreshMappingConfig();
                        showNotification('Auto-map was cancelled', 'warning');
                        break;
                    }
                } catch (error) {
                    console.error('[AutoAssign] Monitoring error:', error);
                    sessionStorage.removeItem(AUTO_ASSIGN_TASK_KEY);
                    this.currentTaskId = null;
                    this.isRunning = false;
                    this.hideProgressUI();
                    this.enableSidebarMenus();
                        this._finishPageRun();
                    showNotification('Error monitoring auto-map', 'error');
                    break;
                }
            }
        } finally {
            if (this._monitoringTaskId === taskId) this._monitoringTaskId = null;
            if (typeof refreshTasks === 'function') refreshTasks();
        }
    },
    
    /**
     * Start the auto-map process (async task via backend)
     */
    start: async function() {
        if (this._preparing) {
            showNotification('Auto-Map is still preparing — please wait a moment.', 'info', 2500);
            return false;
        }
        if (this.isRunning) return false;
        
        const ontology = MappingState.loadedOntology || {};
        const classes = ontology.classes || [];
        const properties = this.filterObjectProperties(ontology.properties || []);
        
        if (classes.length === 0 && properties.length === 0) {
            showNotification('No ontology entities or properties found', 'info');
            return false;
        }
        
        // Filter out excluded entities and relationships
        const activeClasses = classes.filter(c => !c.excluded && !c.reference);
        const excludedNames = new Set(classes.filter(c => c.excluded).map(c => c.name || c.localName));
        const activeProperties = properties.filter(p =>
            !p.excluded && !excludedNames.has(p.domain) && !excludedNames.has(p.range)
        );
        
        // Determine which items already have valid assignments
        const entityMappings = MappingState.config?.entities || [];
        const relationshipMappings = MappingState.config?.relationships || [];
        const assignedEntityUris = new Set(entityMappings.filter(m => m.sql_query).map(m => m.ontology_class));
        const assignedRelUris = new Set(relationshipMappings.filter(m => m.sql_query).map(m => m.property));
        
        // Only send unassigned entities and relationships to the backend
        const unassignedClasses = activeClasses.filter(c => !assignedEntityUris.has(c.uri));
        // Auto-Map handles the first pair of a reused relationship; the others are mapped by hand.
        const openProperties = activeProperties.filter(p => !assignedRelUris.has(p.uri));
        const unassignedProperties = openProperties.filter(p => !PropertyPairs.isExtra(p.uri));
        
        if (unassignedClasses.length === 0 && unassignedProperties.length === 0) {
            showNotification(openProperties.length
                ? `Only extra pairs of reused relationships are left (${openProperties.length}). Map them by hand.`
                : 'All entities and relationships are already assigned', 'info');
            return false;
        }
        
        const entities = unassignedClasses.map(entity => {
            const existingMapping = entityMappings.find(m => m.ontology_class === entity.uri);
            const exclAttrs = new Set(existingMapping?.excluded_attributes || []);
            const attributes = (entity.dataProperties || [])
                .map(a => a.name || a.localName || a)
                .filter(a => !exclAttrs.has(a));
            return {
                uri: entity.uri,
                name: entity.label || entity.name || entity.localName,
                attributes: attributes
            };
        });
        
        const relationships = unassignedProperties.map(rel => ({
            uri: rel.uri,
            name: rel.label || rel.name || rel.localName,
            domain: rel.domain,
            range: rel.range,
            direction: rel.direction || 'forward'
        }));
        
        if (this._metadataMissing) {
            showNotification(
                'No Unity Catalog metadata loaded. Load tables under Context → Metadata.',
                'error'
            );
            return false;
        }

        // Batch Auto-Map uses domain catalog_metadata on the server.
        const schemaContext = {};
        
        try {
            this._setButtonBusy('startAutoAssignBtn', true);
            // Start async task
            const response = await fetch('/mapping/auto-assign/start', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    entities: entities,
                    relationships: relationships,
                    schema_context: schemaContext
                }),
                credentials: 'same-origin'
            });
            
            const result = await response.json();
            
            if (!response.ok || result.success === false || result.error) {
                showNotification(
                    'Error: ' + (result.detail || result.message || 'Auto-Map failed'),
                    'error'
                );
                return false;
            }
            
            // Save task ID and start monitoring
            this.currentTaskId = result.task_id;
            sessionStorage.setItem(AUTO_ASSIGN_TASK_KEY, result.task_id);
            this.isRunning = true;
            this.isCancelled = false;
            this.results = [];
            
            // Disable other menus while running
            this.disableSidebarMenus();
            
            // Show progress UI
            this.showProgressUI();
            
            if (typeof refreshTasks === 'function') refreshTasks();
            
            showNotification(`Auto-map started for ${entities.length} entities and ${relationships.length} relationships. You can navigate away and come back.`, 'info');
            
            // Start monitoring
            this.monitorTask(result.task_id);
            return true;
            
        } catch (error) {
            console.error('[AutoAssign] Start error:', error);
            showNotification('Error starting auto-map: ' + error.message, 'error');
            return false;
        } finally {
            this._setButtonBusy('startAutoAssignBtn', false);
        }
    },
    
    /**
     * Start re-mapping for entities that have missing attributes.
     * These entities are already assigned but some attributes lack column mappings.
     * Re-running auto-map on them will regenerate the SQL and re-map attributes.
     */
    startPartial: async function() {
        if (this._preparing) {
            showNotification('Auto-Map is still preparing — please wait a moment.', 'info', 2500);
            return;
        }
        if (this.isRunning) return;
        
        const ontology = MappingState.loadedOntology || {};
        const classes = (ontology.classes || []).filter(c => !c.excluded && !c.reference);
        const entityMappings = MappingState.config?.entities || [];
        
        // Build lookup
        const assignedEntityUris = new Set(entityMappings.filter(m => m.sql_query).map(m => m.ontology_class));
        const mappingByClass = {};
        entityMappings.forEach(m => {
            const uri = m.ontology_class || m.class_uri;
            if (uri) mappingByClass[uri] = m;
        });
        
        // Find non-excluded entities with missing included attributes
        const partialEntities = classes.filter(cls => {
            if (!assignedEntityUris.has(cls.uri)) return false;
            const dataProps = cls.dataProperties || [];
            if (dataProps.length === 0) return false;
            const em = mappingByClass[cls.uri] || {};
            const attrMap = em.attribute_mappings || {};
            const exclAttrs = new Set(em.excluded_attributes || []);
            return dataProps.some(dp => {
                const name = dp.name || dp.localName || '';
                return name && !exclAttrs.has(name) && !attrMap[name];
            });
        });
        
        if (partialEntities.length === 0) {
            showNotification('All attributes are already assigned', 'info');
            return;
        }
        
        // Build data for backend (same format as start()) — exclude user-excluded attributes
        const entities = partialEntities.map(entity => {
            const existingMapping = entityMappings.find(m => m.ontology_class === entity.uri);
            const exclAttrs = new Set(existingMapping?.excluded_attributes || []);
            const attributes = (entity.dataProperties || [])
                .map(a => a.name || a.localName || a)
                .filter(a => !exclAttrs.has(a));
            return {
                uri: entity.uri,
                name: entity.label || entity.name || entity.localName,
                attributes: attributes
            };
        });
        
        if (this._metadataMissing) {
            showNotification(
                'No Unity Catalog metadata loaded. Load tables under Context → Metadata.',
                'error'
            );
            return;
        }

        const schemaContext = {};
        
        try {
            this._setButtonBusy('reassignAttrsBtn', true);
            const response = await fetch('/mapping/auto-assign/start', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    entities: entities,
                    relationships: [],
                    schema_context: schemaContext
                }),
                credentials: 'same-origin'
            });
            
            const result = await response.json();
            
            if (!response.ok || result.success === false || result.error) {
                showNotification(
                    'Error: ' + (result.detail || result.message || 'Auto-Map failed'),
                    'error'
                );
                return;
            }
            
            this.currentTaskId = result.task_id;
            sessionStorage.setItem(AUTO_ASSIGN_TASK_KEY, result.task_id);
            this.isRunning = true;
            this.isCancelled = false;
            this.results = [];

            this.disableSidebarMenus();
            this.showProgressUI();
            
            if (typeof refreshTasks === 'function') refreshTasks();
            
            showNotification(`Re-assigning ${partialEntities.length} entities with missing attributes...`, 'info');
            
            this.monitorTask(result.task_id);
            
        } catch (error) {
            console.error('[AutoAssign] StartPartial error:', error);
            showNotification('Error starting re-mapping: ' + error.message, 'error');
        } finally {
            this._setButtonBusy('reassignAttrsBtn', false);
        }
    },
    
    /**
     * Cancel the running auto-map task
     */
    cancel: async function() {
        if (!this.isRunning || !this.currentTaskId) return;
        
        try {
            await fetch(`/tasks/${this.currentTaskId}/cancel`, {
                method: 'POST',
                credentials: 'same-origin'
            });
            const messageEl = document.getElementById('autoAssignOverlayMessage');
            if (messageEl) messageEl.textContent = 'Cancelling…';
        } catch (e) {
            console.error('[AutoAssign] Cancel error:', e);
        }
        
        this.isCancelled = true;
    },
    
    /**
     * Show the report.
     * @param {{notify?: boolean}} [opts] — when notify is true (live completion),
     *   emit a single success toast. Stale resume paths pass notify:false.
     */
    showReport: function(opts) {
        const notify = !!(opts && opts.notify);
        if (typeof TaskProgressUI !== 'undefined') {
            TaskProgressUI.setOverlayVisible(AUTO_ASSIGN_PROGRESS_CFG, false);
        }
        this._setBackgroundBtnVisible(false);
        document.getElementById('autoAssignReportSection').style.display = 'block';
        document.getElementById('cancelAutoAssignBtn').style.display = 'none';
        document.getElementById('startAutoAssignBtn').style.display = 'inline-block';
        
        // Count results
        const successCount = this.results.filter(r => r.status === 'success').length;
        const failedCount = this.results.filter(r => r.status === 'failed').length;
        const skippedCount = this.results.filter(r => r.status === 'skipped').length;
        
        document.getElementById('reportSuccessCount').textContent = successCount;
        document.getElementById('reportFailedCount').textContent = failedCount;
        document.getElementById('reportSkippedCount').textContent = skippedCount;
        
        // Update badge
        const badge = document.getElementById('autoAssignReportBadge');
        if (this.isCancelled) {
            badge.textContent = 'Cancelled';
            badge.className = 'badge bg-warning';
        } else if (failedCount > 0) {
            badge.textContent = 'Completed with errors';
            badge.className = 'badge bg-warning';
        } else {
            badge.textContent = 'Complete';
            badge.className = 'badge bg-success';
        }
        
        // Build report table
        const tbody = document.getElementById('autoAssignReportBody');
        tbody.innerHTML = this.results.map(r => {
            const statusCfg = r.status === 'success'
                ? ['is-success', 'bi-check-circle-fill', 'Success']
                : r.status === 'skipped'
                    ? ['is-pending', 'bi-dash-circle-fill', 'Skipped']
                    : ['is-failed', 'bi-x-circle-fill', 'Failed'];
            const statusCell = `<span class="ob-run-status ${statusCfg[0]}"><i class="bi ${statusCfg[1]}" aria-hidden="true"></i>${statusCfg[2]}</span>`;

            const typeIcon = r.type === 'entity' ? 'bi-box' : 'bi-arrow-left-right';
            const typeLabel = r.type === 'entity' ? 'Entity' : 'Relationship';

            const details = r.status === 'success' 
                ? `<span class="text-success">${r.details || ''}</span>`
                : `<span class="text-danger">${r.error || ''}</span>`;
            
            return `
                <tr>
                    <td>${statusCell}</td>
                    <td>${typeLabel}</td>
                    <td><i class="bi ${typeIcon} me-1"></i>${r.name}</td>
                    <td class="small">${details}</td>
                </tr>
            `;
        }).join('');
        
        // One completion toast only — no redundant generic completion message.
        if (notify && successCount > 0) {
            showNotification(`Auto-mapped ${successCount} item(s) successfully`, 'success', 3000);
        }
    },
    
    /**
     * Reset to initial state
     */
    reset: function() {
        this.results = [];
        if (typeof TaskProgressUI !== 'undefined') {
            TaskProgressUI.setOverlayVisible(AUTO_ASSIGN_PROGRESS_CFG, false);
            TaskProgressUI.clearPanels(AUTO_ASSIGN_PROGRESS_CFG);
        }
        document.getElementById('autoAssignReportSection').style.display = 'none';
        document.getElementById('startAutoAssignBtn').style.display = 'inline-block';
        document.getElementById('cancelAutoAssignBtn').style.display = 'none';
        this.updateStatus();
    }
};

// Deep-link / resume: /dtwin/?open=automap (legacy /mapping/?open=automap redirects) or a saved running task opens the modal.
document.addEventListener('DOMContentLoaded', function() {
    const params = new URLSearchParams(window.location.search);
    const openAutomap = params.get('open') === 'automap'
        || window.__OB_OPEN_MAPPING_AUTOMAP === true
        || window.location.hash === '#automap'
        || window.location.hash === '#autoassign'
        || params.get('section') === 'autoassign';
    window.__OB_OPEN_MAPPING_AUTOMAP = false;
    const hasSavedTask = !!sessionStorage.getItem(AUTO_ASSIGN_TASK_KEY);
    if (!openAutomap && !hasSavedTask) return;
    setTimeout(function() {
        if (typeof AutoAssignModule !== 'undefined') AutoAssignModule.open();
    }, 300);
});
