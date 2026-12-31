/**
 * Inference Module — OWL 2 RL, Simple (IF-THEN) / Complex (SPARQL) rules,
 * and graph reasoning UI.
 */
const ReasoningModule = {
    currentTaskId: null,
    pollTimer: null,

    PAGE_SIZE: 15,
    _inferredData: [],
    _inferredView: [],
    _inferredPage: 0,
    _inferredFilters: { q: '', status: '', provenance: '' },
    _inferredSort: { key: null, dir: 'asc' },
    _rulesLoaded: false,
    _tree: null,

    async init() {
        document.querySelectorAll('[data-bs-toggle="tooltip"]').forEach(el => {
            new bootstrap.Tooltip(el, { html: true });
        });
        const root = document.getElementById('reasoningPhaseTree');
        if (root && window.PhaseTree) {
            this._tree = new PhaseTree(root);
            if (window.RuleEditorLoader) RuleEditorLoader.attach(this._tree, root);
        }
        this._initInferredList();
        this.checkAndResumeTask();
        this._loadRules();
    },

    async _loadRules() {
        if (this._rulesLoaded || !this._tree) return;
        try {
            const [ifThenResp, sparqlResp] = await Promise.all([
                fetch('/ontology/if-then/list', { credentials: 'same-origin' }),
                fetch('/ontology/rules/sparql_rules/list', { credentials: 'same-origin' }),
            ]);
            const [ifThenData, sparqlData] = await Promise.all([
                ifThenResp.json(), sparqlResp.json(),
            ]);
            this._tree.renderRules('if_then', PhaseTree.fromNamedRules(ifThenData.rules));
            this._tree.renderRules('sparql_rules', PhaseTree.fromNamedRules(sparqlData.rules));
            this._rulesLoaded = true;
        } catch (e) {
            console.error('[Reasoning] Failed to load rules:', e);
        }
    },

    _syncDeltaInput() {
        const deltaChecked = document.getElementById('materializeDelta')?.checked;
        const grp = document.getElementById('materializeDeltaGroup');
        if (grp) grp.classList.toggle('d-none', !deltaChecked);
    },

    setRunning(running) {
        const btn = document.getElementById('runReasoningBtn');
        if (running) {
            btn.disabled = true;
            btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span> Running inference…';
        } else {
            btn.disabled = false;
            btn.innerHTML = '<i class="bi bi-play-fill me-1"></i> Run';
        }
        if (this._tree) this._tree.setBusy(running);
    },

    async runReasoning() {
        const phases = this._tree ? this._tree.phases() : {};
        const { tbox = false, if_then = false, graph = false, sparql_rules = false } = phases;

        if (!tbox && !if_then && !graph && !sparql_rules) {
            if (typeof showNotification === 'function')
                showNotification('Select at least one inference phase.', 'warning');
            return;
        }

        const payload = { tbox, if_then, graph, sparql_rules };
        if (this._rulesLoaded) {
            const names = this._tree.selectedRules(phases);
            if (names.if_then) payload.if_then_rule_names = names.if_then;
            if (names.sparql_rules) payload.sparql_rule_names = names.sparql_rules;
        }

        this.setRunning(true);
        this.showProgress('Starting inference...');

        try {
            const response = await fetch('/dtwin/reasoning/start', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload),
            });
            const data = await response.json();
            if (data.success && data.task_id) {
                this.currentTaskId = data.task_id;
                sessionStorage.setItem('ontobricks_reasoning_task', data.task_id);
                this.pollTask(data.task_id);
            } else {
                this.hideProgress();
                this.setRunning(false);
                if (typeof showNotification === 'function')
                    showNotification(data.message || 'Failed to start inference.', 'error');
            }
        } catch (error) {
            this.hideProgress();
            this.setRunning(false);
            console.error('Reasoning start error:', error);
        }
    },

    pollTask(taskId) {
        if (this.pollTimer) clearInterval(this.pollTimer);
        this.pollTimer = setInterval(async () => {
            try {
                const resp = await fetch(`/tasks/${taskId}`);
                const data = await resp.json();

                if (!data.success || !data.task) {
                    clearInterval(this.pollTimer);
                    this.pollTimer = null;
                    sessionStorage.removeItem('ontobricks_reasoning_task');
                    this.hideProgress();
                    this.setRunning(false);
                    return;
                }

                const task = data.task;

                if (task.status === 'completed') {
                    clearInterval(this.pollTimer);
                    this.pollTimer = null;
                    sessionStorage.removeItem('ontobricks_reasoning_task');
                    this.hideProgress();
                    this.setRunning(false);
                    this.onTaskCompleted(task.result);
                    if (typeof showNotification === 'function')
                        showNotification('Inference completed!', 'success');
                } else if (task.status === 'failed') {
                    clearInterval(this.pollTimer);
                    this.pollTimer = null;
                    sessionStorage.removeItem('ontobricks_reasoning_task');
                    this.hideProgress();
                    this.setRunning(false);
                    if (typeof showNotification === 'function')
                        showNotification(task.message || 'Inference failed.', 'error');
                } else {
                    const pct = task.progress || 0;
                    this.updateProgress(pct, task.current_step_description || task.message || 'Running...');
                }
            } catch (e) {
                console.error('Reasoning poll error:', e);
            }
        }, 2000);
    },

    checkAndResumeTask() {
        const saved = sessionStorage.getItem('ontobricks_reasoning_task');
        if (saved) {
            this.currentTaskId = saved;
            this.setRunning(true);
            this.showProgress('Resuming inference task...');
            this.pollTask(saved);
        }
    },

    onTaskCompleted(result) {
        if (!result) return;

        const inferred = result.inferred_triples || [];
        const stats = result.stats || {};

        const statParts = [];
        if (stats.total_duration_seconds) statParts.push(`Duration: ${stats.total_duration_seconds}s`);
        if (stats.total_inferred) statParts.push(`Inferred: ${stats.total_inferred}`);
        if (stats.total_removed) statParts.push(`To hide: ${stats.total_removed}`);
        document.getElementById('reasoningStats').textContent = statParts.join(' | ');

        const removed = result.removed_triples || [];
        this._inferredData = inferred.concat(removed.map(t => ({ ...t, _removed: true })));
        this._inferredPage = 0;

        this._renderExecutionReport(stats, result);

        document.getElementById('reasoningInitMessage').classList.add('d-none');
        document.getElementById('reasoningReportContent').classList.remove('d-none');
        this._updateTabBadges(inferred.length, removed.length);

        this._showMaterializePanel(result);

        const reportTab = document.getElementById('tab-report');
        if (reportTab) bootstrap.Tab.getOrCreateInstance(reportTab).show();

        this._refreshInferredPane();
    },

    _localName(uri) {
        if (!uri) return '';
        const idx = Math.max(uri.lastIndexOf('#'), uri.lastIndexOf('/'));
        return idx >= 0 ? uri.substring(idx + 1) : uri;
    },

    // Friendly labels for inferred-triple provenance prefixes. Provenance is
    // "<phase>:<ruleName>" (e.g. "if_then:LoyalCustomer") or a bare phase; the
    // rule families use the same Simple/Complex wording as the rest of the UI.
    _PROVENANCE_LABELS: {
        if_then: 'Simple',
        sparql: 'Complex',
        graph: 'Graph',
        owlrl: 'T-Box',
    },

    _provenanceLabel(prov) {
        if (!prov) return '';
        const idx = prov.indexOf(':');
        const prefix = idx >= 0 ? prov.slice(0, idx) : prov;
        const label = this._PROVENANCE_LABELS[prefix] || prefix;
        return idx >= 0 ? `${label}:${prov.slice(idx + 1)}` : label;
    },

    _esc(s) {
        if (!s) return '';
        const d = document.createElement('div');
        d.textContent = s;
        return d.innerHTML;
    },

    searchInKnowledgeGraph(subjectUri) {
        const term = this._localName(subjectUri);
        if (!term) return;
        const link = document.querySelector('[data-section="sigmagraph"]');
        if (!link) return;
        link.click();
        setTimeout(() => {
            const valInput = document.getElementById('sgFilterValue');
            const depthSlider = document.getElementById('sgFilterDepth');
            const depthLabel = document.getElementById('sgFilterDepthValue');
            const matchSel = document.getElementById('sgFilterMatchType');
            if (valInput) valInput.value = term;
            if (depthSlider) depthSlider.value = '3';
            if (depthLabel) depthLabel.textContent = '3';
            if (matchSel) matchSel.value = 'contains';
            if (typeof SigmaGraph !== 'undefined') {
                SigmaGraph.setHighlightTerm(term);
                SigmaGraph.executeGraphFilter();
            }
        }, 400);
    },

    _updateTabBadges(inferredCount, removedCount = 0) {
        const bInf = document.getElementById('tabBadgeInferred');
        if (bInf) bInf.textContent = inferredCount > 0 ? inferredCount : '';
        const bRem = document.getElementById('tabBadgeRemoved');
        if (bRem) bRem.textContent = removedCount > 0 ? `\u2212${removedCount}` : '';
    },

    // ── Inferred Triples list (filter bar + sortable table + pagination) ──
    // Filtering and sorting run on the data, not on the DOM rows, so they
    // span every page; only the current page is rendered.

    _initInferredList() {
        const search = document.getElementById('inferredTriplesSearch');
        if (search) {
            search.addEventListener('input', () => {
                this._inferredFilters.q = search.value.trim().toLowerCase();
                this._applyInferredList();
            });
        }
        [['inferredTriplesStatusFilter', 'status'],
         ['inferredTriplesProvenanceFilter', 'provenance']].forEach(([id, field]) => {
            const btn = document.getElementById(id);
            const menu = btn && btn.parentElement.querySelector('.dropdown-menu');
            if (!menu) return;
            menu.querySelectorAll('.dropdown-item').forEach((item) => {
                item.addEventListener('click', () => {
                    const value = item.dataset.value || '';
                    this._inferredFilters[field] = value;
                    btn.dataset.value = value;
                    btn.classList.toggle('is-active', !!value);
                    btn.querySelector('.ob-filter-value').textContent =
                        value ? ': ' + item.textContent : '';
                    menu.querySelectorAll('.dropdown-item')
                        .forEach((i) => i.classList.toggle('active', i === item));
                    this._applyInferredList();
                });
            });
        });
        document.querySelectorAll('#inferredTriplesTable .ob-sort-btn').forEach((btn) => {
            btn.addEventListener('click', () => this._sortInferredBy(btn.dataset.sortKey));
        });
    },

    _inferredProvenanceKey(t) {
        const prov = t.provenance || '';
        const idx = prov.indexOf(':');
        return idx >= 0 ? prov.slice(0, idx) : prov;
    },

    _inferredSortValue(t, key) {
        if (key === 'provenance') return this._provenanceLabel(t.provenance).toLowerCase();
        if (key === 'status') return t._removed ? 'removed' : 'inferred';
        return this._localName(t[key]).toLowerCase();
    },

    _matchesInferredFilters(t) {
        const { q, status, provenance } = this._inferredFilters;
        if (status && (t._removed ? 'removed' : 'inferred') !== status) return false;
        if (provenance && this._inferredProvenanceKey(t) !== provenance) return false;
        if (!q) return true;
        const haystack = [
            t.subject, t.predicate, t.object,
            this._provenanceLabel(t.provenance),
            t._removed ? 'removed' : 'inferred',
        ].join(' ').toLowerCase();
        return haystack.includes(q);
    },

    _sortInferredBy(key) {
        const sort = this._inferredSort;
        sort.dir = sort.key === key && sort.dir === 'asc' ? 'desc' : 'asc';
        sort.key = key;
        document.querySelectorAll('#inferredTriplesTable .ob-sort-btn').forEach((btn) => {
            const th = btn.closest('th');
            const active = btn.dataset.sortKey === key;
            th.setAttribute('aria-sort', active ? (sort.dir === 'asc' ? 'ascending' : 'descending') : 'none');
            btn.querySelector('.ob-sort-icon').className = 'bi ob-sort-icon ' + (active
                ? (sort.dir === 'asc' ? 'bi-sort-up' : 'bi-sort-down')
                : 'bi-arrow-down-up');
        });
        this._applyInferredList();
    },

    // Recompute the filtered + sorted view, go back to page 1, and redraw.
    _applyInferredList() {
        const sort = this._inferredSort;
        let view = (this._inferredData || []).filter((t) => this._matchesInferredFilters(t));
        if (sort.key) {
            const factor = sort.dir === 'asc' ? 1 : -1;
            view = view.slice().sort((a, b) =>
                factor * this._inferredSortValue(a, sort.key)
                    .localeCompare(this._inferredSortValue(b, sort.key), undefined, { numeric: true }));
        }
        this._inferredView = view;
        this._inferredPage = 0;
        this._renderInferredPage();
    },

    _refreshInferredPane() {
        const data = this._inferredData;
        const tableWrap = document.getElementById('inferredTriplesTable');
        const emptyMsg = document.getElementById('inferredTriplesEmpty');
        if (!tableWrap || !emptyMsg) return;

        if (!data || data.length === 0) {
            tableWrap.classList.add('d-none');
            emptyMsg.classList.remove('d-none');
        } else {
            emptyMsg.classList.add('d-none');
            tableWrap.classList.remove('d-none');
            this._applyInferredList();
        }
    },

    _updateInferredCount(shown, total) {
        const countEl = document.getElementById('inferredTriplesCount');
        if (!countEl) return;
        const noun = total === 1 ? 'triple' : 'triples';
        countEl.textContent = shown === total
            ? `${total.toLocaleString()} ${noun}`
            : `${shown.toLocaleString()} of ${total.toLocaleString()} triples`;
    },

    _renderInferredPage() {
        const data = this._inferredView;
        const tbody = document.getElementById('inferredTriplesBody');
        if (!tbody) return;
        tbody.innerHTML = '';
        const total = data.length;
        this._updateInferredCount(total, (this._inferredData || []).length);
        const noMatch = document.getElementById('inferredTriplesNoMatch');
        if (noMatch) noMatch.classList.toggle('d-none', total > 0);

        const page = this._inferredPage;
        const ps = this.PAGE_SIZE;
        const totalPages = Math.ceil(total / ps);
        const start = page * ps;
        for (const t of data.slice(start, start + ps)) {
            const tr = document.createElement('tr');
            const cell = t._removed
                ? 'ob-cell-truncate text-muted text-decoration-line-through'
                : 'ob-cell-truncate';
            const status = t._removed
                ? '<span class="ob-run-status is-failed" title="Hidden from the graph when adding overrides"><i class="bi bi-dash-circle-fill" aria-hidden="true"></i>Removed</span>'
                : '<span class="ob-run-status is-success"><i class="bi bi-plus-circle-fill" aria-hidden="true"></i>Inferred</span>';
            tr.innerHTML =
                `<td class="${cell}" title="${this._esc(t.subject)}">${this._esc(this._localName(t.subject))}</td>` +
                `<td class="${cell}" title="${this._esc(t.predicate)}">${this._esc(this._localName(t.predicate))}</td>` +
                `<td class="${cell}" title="${this._esc(t.object)}">${this._esc(this._localName(t.object))}</td>` +
                `<td>${this._esc(this._provenanceLabel(t.provenance))}</td>` +
                `<td>${status}</td>`;
            tbody.appendChild(tr);
        }

        this._updatePagination('inferred', page, totalPages, start, ps, total);
    },

    pageInferred(delta) {
        const totalPages = Math.ceil((this._inferredView || []).length / this.PAGE_SIZE);
        const next = this._inferredPage + delta;
        if (next < 0 || next >= totalPages) return;
        this._inferredPage = next;
        this._renderInferredPage();
    },

    // ── Shared pagination helper ─────────────────────────────────

    _updatePagination(prefix, page, totalPages, start, ps, total) {
        const nav = document.getElementById(`${prefix}PaginationNav`);
        const info = document.getElementById(`${prefix}PageInfo`);
        const prevLi = document.getElementById(`${prefix}PrevLi`);
        const nextLi = document.getElementById(`${prefix}NextLi`);
        if (!nav) return;

        if (totalPages <= 1) {
            nav.classList.add('d-none');
            return;
        }
        nav.classList.remove('d-none');
        if (info) info.textContent = `${start + 1}–${Math.min(start + ps, total)} of ${total}`;
        if (prevLi) prevLi.classList.toggle('disabled', page === 0);
        if (nextLi) nextLi.classList.toggle('disabled', page >= totalPages - 1);
    },

    // ── Execution Report ─────────────────────────────────────────

    _renderExecutionReport(stats, result) {
        const phases = [
            { key: 'tbox',            label: 'T-Box (OWL 2 RL)',      icon: 'bi-diagram-3' },
            { key: 'if_then',            label: 'Simple Rules',          icon: 'bi-code-square' },
            { key: 'graph',           label: 'Graph Inference',         icon: 'bi-share' },
            { key: 'sparql_rules',    label: 'Complex Rules',         icon: 'bi-braces' },
        ];

        const tbody = document.getElementById('reasoningReportBody');
        if (!tbody) return;
        tbody.innerHTML = '';
        let totalInferred = 0;
        let anyError = false;

        for (const phase of phases) {
            const k = phase.key;
            const skipped  = stats[`${k}_skipped`] || (typeof stats[k] === 'object' && stats[k]?.skipped);
            const error    = stats[`${k}_error`] || '';
            const duration = stats[`${k}_duration_seconds`] || stats[`${k}_duration`] || '';
            const inf      = stats[`${k}_inferred_count`] || 0;
            const rem      = stats[`${k}_removed_count`] || 0;
            const reason   = stats[`${k}_reason`] || stats[`${k}_skip_reason`] || '';

            let statusBadge, details;

            if (skipped) {
                statusBadge = '<span class="badge bg-secondary">Skipped</span>';
                details = reason || 'Not executed';
            } else if (error) {
                statusBadge = '<span class="badge bg-danger">Error</span>';
                details = `<span class="text-danger">${this._esc(error)}</span>`;
                anyError = true;
            } else {
                statusBadge = '<span class="badge bg-success">OK</span>';
                const found = [];
                if (inf > 0) found.push(`${inf} inferred`);
                if (rem > 0) found.push(`${rem} to hide`);
                details = found.length ? found.join(', ') : 'No new findings';
            }

            totalInferred += inf;

            const durationStr = duration ? `${duration}s` : '—';
            const tr = document.createElement('tr');
            tr.innerHTML = `<td><i class="bi ${phase.icon} me-1 text-muted"></i>${phase.label}</td>`
                + `<td>${statusBadge}</td>`
                + `<td class="text-muted">${durationStr}</td>`
                + `<td>${details}</td>`;
            tbody.appendChild(tr);
        }

        const totalDuration = stats.total_duration_seconds ? `${stats.total_duration_seconds}s` : '—';
        const totalStatus = anyError
            ? '<span class="badge bg-danger">Error</span>'
            : '<span class="badge bg-success">OK</span>';
        document.getElementById('reportTotalStatus').innerHTML = totalStatus;
        document.getElementById('reportTotalDuration').textContent = totalDuration;
        const ruleInferred = stats.total_inferred != null ? stats.total_inferred : totalInferred;
        const schemaInferred = (stats.tbox_inferred_count || 0) + (stats.graph_inferred_count || 0);
        let detailText = `${ruleInferred} inferred`;
        if (schemaInferred > 0)
            detailText += ` (+ ${schemaInferred} schema/structural)`;
        if (stats.total_removed > 0)
            detailText += `, ${stats.total_removed} to hide`;
        document.getElementById('reportTotalDetails').textContent = detailText;

        const ts = result.last_run || new Date();
        document.getElementById('reportTimestamp').textContent =
            `Executed at ${formatDateTime(ts)}`;
    },

    // ── Materialise (post-run) ───────────────────────────────────

    // Shown when the run inferred triples or selected triples to hide. A run
    // writes nothing: Materialise inserts the inferred triples and hides the
    // removed ones. Removals apply to the graph only (the Delta export writes
    // inferred triples), so the Delta option is offered only with inferences.
    _showMaterializePanel(result) {
        const panel = document.getElementById('materializePanel');
        const area = document.getElementById('materializeResultArea');
        if (!panel) return;
        const inferred = result.inferred_triples || [];
        const removed = result.removed_triples || [];
        if (inferred.length > 0 || removed.length > 0) {
            panel.classList.remove('d-none');
            if (area) { area.classList.add('d-none'); area.innerHTML = ''; }
        } else {
            panel.classList.add('d-none');
            return;
        }
        const deltaOpt = document.getElementById('materializeDeltaOption');
        const deltaBox = document.getElementById('materializeDelta');
        if (deltaOpt) deltaOpt.classList.toggle('d-none', inferred.length === 0);
        if (deltaBox && inferred.length === 0) {
            deltaBox.checked = false;
            this._syncDeltaInput();
        }
        const graphBox = document.getElementById('materializeGraph');
        if (graphBox && removed.length > 0) graphBox.checked = true;
        const note = document.getElementById('materializeRemovalNote');
        if (note) {
            const hide = (result.stats && result.stats.total_removed) || removed.length;
            note.textContent = removed.length
                ? `${hide} triple${hide === 1 ? '' : 's'} selected by removal rules will be hidden in the graph.`
                : '';
            note.classList.toggle('d-none', removed.length === 0);
        }
        const btn = document.getElementById('runMaterializeBtn');
        if (btn) {
            btn.disabled = false;
            btn.innerHTML = '<i class="bi bi-database-add me-1"></i>Add overrides';
        }
    },

    async runMaterialize() {
        if (window.OB && typeof window.OB.canRefreshGraph === 'function'
                && !window.OB.canRefreshGraph()) {
            if (typeof showNotification === 'function')
                showNotification(
                    'Add overrides is unavailable — builder access and an unlocked context are required.',
                    'warning'
                );
            return;
        }

        const deltaChecked = document.getElementById('materializeDelta')?.checked || false;
        const graphChecked = document.getElementById('materializeGraph')?.checked || false;
        const tableName = (document.getElementById('materializeTableName')?.value || '').trim();

        if (!deltaChecked && !graphChecked) {
            if (typeof showNotification === 'function')
                showNotification('Select at least one target (Delta table or Graph).', 'warning');
            return;
        }
        if (deltaChecked && tableName.split('.').length !== 3) {
            if (typeof showNotification === 'function')
                showNotification('Delta table must be fully qualified: catalog.schema.table', 'warning');
            return;
        }
        if (!this.currentTaskId) {
            if (typeof showNotification === 'function')
                showNotification('No inference results available. Run inference first.', 'warning');
            return;
        }

        const btn = document.getElementById('runMaterializeBtn');
        const area = document.getElementById('materializeResultArea');
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>Adding overrides…';

        try {
            const resp = await fetch('/dtwin/reasoning/materialize', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    task_id: this.currentTaskId,
                    materialize_delta: deltaChecked,
                    materialize_graph: graphChecked,
                    materialize_table: tableName
                })
            });
            const data = await resp.json();
            if (!data.success) {
                if (typeof showNotification === 'function')
                    showNotification(data.message || 'Materialisation failed.', 'error');
                if (area) { area.classList.add('d-none'); }
                return;
            }

            const lines = [];
            if (data.materialize_table) {
                if (data.materialize_error) {
                    lines.push(`<span class="badge bg-danger">Error</span> Delta: ${this._esc(data.materialize_error)}`);
                } else {
                    lines.push(`<span class="badge bg-success">OK</span> ${data.materialize_count} triples &rarr; <code>${this._esc(data.materialize_table)}</code>`);
                }
            }
            const hidden = data.materialize_graph_removed_count || 0;
            if (data.materialize_graph_count != null || data.materialize_graph_error) {
                if (data.materialize_graph_error) {
                    lines.push(`<span class="badge bg-danger">Error</span> Graph: ${this._esc(data.materialize_graph_error)}`);
                } else {
                    if (data.materialize_graph_count > 0) {
                        lines.push(`<span class="badge bg-success">OK</span> ${data.materialize_graph_count} triples appended to graph`);
                    } else if ((this._inferredData || []).some(t => !t._removed)) {
                        lines.push(`<span class="badge bg-warning text-dark">Warning</span> 0 triples appended to graph — inferred triples may use non-HTTP(S) URIs (e.g. <code>urn:</code>) which are excluded from the graph write.`);
                    }
                    if (hidden > 0) {
                        lines.push(`<span class="badge bg-success">OK</span> ${hidden} triples hidden in graph`);
                    }
                }
            }
            if (area && lines.length) {
                area.innerHTML = lines.map(l => `<div class="small">${l}</div>`).join('');
                area.classList.remove('d-none');
            }
            if (typeof showNotification === 'function')
                showNotification('Overrides added!', 'success');
            btn.disabled = true;
            btn.innerHTML = '<i class="bi bi-check-circle me-1"></i>Overrides added';

            if (graphChecked && (data.materialize_graph_count > 0 || hidden > 0)) {
                if (typeof SigmaGraph !== 'undefined' && typeof SigmaGraph.refreshCurrentExpansion === 'function') {
                    const refreshed = await SigmaGraph.refreshCurrentExpansion();
                    if (!refreshed) {
                        // No active filter expansion — fall back to silently reloading the full
                        // triple store so the graph chart reflects the newly materialised triples.
                        if (typeof loadTripleStore === 'function') {
                            await loadTripleStore({ silent: true, navigate: false });
                        } else if (area) {
                            const hint = document.createElement('div');
                            hint.className = 'small text-muted mt-1';
                            hint.innerHTML = '<i class="bi bi-info-circle me-1"></i>Open the <strong>Graph Viewer</strong> tab and reload to see the new triples.';
                            area.appendChild(hint);
                        }
                    }
                }
            }
            return;
        } catch (err) {
            console.error('Materialise error:', err);
            if (typeof showNotification === 'function')
                showNotification('Materialisation request failed.', 'error');
        }
        btn.disabled = false;
        btn.innerHTML = '<i class="bi bi-database-add me-1"></i>Add overrides';
    },

    // ── Progress helpers ─────────────────────────────────────────

    showProgress(message) {
        document.getElementById('reasoningProgressArea').classList.remove('d-none');
        document.getElementById('reasoningProgressStep').textContent = message;
        document.getElementById('reasoningProgressBar').style.width = '0%';
        document.getElementById('reasoningProgressBar').textContent = '0%';
    },

    updateProgress(pct, message) {
        const bar = document.getElementById('reasoningProgressBar');
        bar.style.width = `${pct}%`;
        bar.textContent = `${pct}%`;
        bar.setAttribute('aria-valuenow', pct);
        if (message) document.getElementById('reasoningProgressStep').textContent = message;
    },

    hideProgress() {
        document.getElementById('reasoningProgressArea').classList.add('d-none');
    }
};

document.addEventListener('DOMContentLoaded', () => {
    if (typeof ReasoningModule !== 'undefined') ReasoningModule.init();
});
