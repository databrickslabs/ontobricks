/**
 * OntoBricks — query-dataquality.js
 * SHACL-driven Data Quality execution module for the Knowledge Graph menu.
 */
window.DQExecModule = {
    results: [],
    _pollTimer: null,
    _templateUiBound: false,
    _shapesCache: null,
    _shapesLoaded: false,
    _tree: null,

    CATEGORIES: [
        'completeness', 'cardinality', 'uniqueness',
        'consistency', 'conformance', 'structural',
    ],

    init() {
        this._updateTripleStoreLabel();
        this._bindTemplateUiOnce();
        this._ensureTree();
        this._loadShapes();
    },

    _ensureTree() {
        const root = document.getElementById('dqPhaseTree');
        if (!this._tree && root && window.PhaseTree) this._tree = new PhaseTree(root);
    },

    _bindTemplateUiOnce() {
        if (this._templateUiBound) return;
        const root = document.getElementById('dataquality-section');
        if (!root) return;
        this._templateUiBound = true;

        root.addEventListener('click', (e) => {
            const resBtn = e.target.closest('[data-dq-result]');
            if (resBtn && root.contains(resBtn)) {
                const sid = decodeURIComponent(resBtn.getAttribute('data-shape-id') || '');
                const kind = resBtn.getAttribute('data-dq-result');
                if (kind === 'sql') this.showSql(sid);
                else if (kind === 'viol') this.showViolations(sid);
                return;
            }

            const t = e.target.closest('[data-dq-action]');
            if (!t || !root.contains(t)) return;
            const act = t.getAttribute('data-dq-action');
            if (act === 'run-all-checks') {
                e.preventDefault();
                this.runAllChecks();
                return;
            }
            if (act === 'hide-query-viewer') {
                e.preventDefault();
                this.hideQueryViewer();
            }
        });
    },

    // ── Per-rule shape loading ───────────────────────────────────

    async _loadShapes() {
        if (this._shapesLoaded) return;
        this._shapesLoaded = true;
        try {
            const resp = await fetch('/ontology/dataquality/list', { credentials: 'same-origin' });
            const data = await resp.json();
            if (!data.success) return;
            // Simple (IF-THEN) rules run alongside the shapes, so they get a
            // checkbox of their own or picking a few rules would still run
            // every one of them.
            this._shapesCache = [...(data.shapes || []), ...(data.derived_shapes || []), ...(data.rules || [])];
            this._renderShapeCheckboxes();
        } catch (e) {
            console.error('[DQExec] Failed to load shapes:', e);
        }
    },

    _renderShapeCheckboxes() {
        if (!this._tree) return;
        const shapes = this._shapesCache || [];
        this.CATEGORIES.forEach(cat => {
            const items = shapes
                .filter(s => s.category === cat && s.enabled !== false)
                .map(s => ({
                    value: s.id,
                    label: s.label || s.id,
                    title: s.id,
                    badge: this._familyBadge(s.family),
                }));
            this._tree.renderRules(cat, items);
        });
    },

    // A dimension mixes SHACL shapes with rules authored elsewhere, so the
    // ones that are not shapes say where they come from.
    RULE_FAMILIES: {
        if_then: { label: 'Simple', title: 'Simple (IF/THEN) rule, defined in Ontology → Rules' },
    },

    _familyBadge(family) {
        const meta = this.RULE_FAMILIES[family];
        if (!meta) return null;
        return { text: meta.label, cls: 'text-bg-secondary bg-opacity-25 text-body-secondary fw-normal', title: meta.title };
    },

    _getSelectedDimensions() {
        const phases = this._tree ? this._tree.phases() : {};
        return Object.keys(phases).filter(key => phases[key]);
    },

    _getSelectedShapeIds() {
        return this._tree ? this._tree.checkedValues() : [];
    },

    _setDimensionsDisabled(disabled) {
        if (this._tree) this._tree.setBusy(disabled);
    },

    _updateTripleStoreLabel() {
        const el = document.getElementById('dqExecTripleStoreTable');
        if (!el) return;
        el.textContent = this._getTripleStoreTable() || 'Not configured';
    },

    // Checks always run as SQL against the triple-store VIEW, which the build
    // creates whatever graph engine the domain uses.
    _getTripleStoreTable() {
        return (window.__TRIPLESTORE_CONFIG || {}).view_table || '';
    },

    async runAllChecks() {
        const table = this._getTripleStoreTable();
        if (!table) {
            showNotification(
                'The triple-store VIEW is not available. Build the Knowledge Graph first.',
                'warning'
            );
            return;
        }

        const shapeIds = this._getSelectedShapeIds();
        const dimensions = this._getSelectedDimensions();

        // A dimension with no shape of its own may still carry IF-THEN rules,
        // so either selection can stand alone.
        if (!shapeIds.length && !dimensions.length) {
            showNotification('Select at least one rule or dimension to run.', 'warning');
            return;
        }

        this._setDimensionsDisabled(true);

        document.getElementById('dqExecInitMessage').classList.add('d-none');
        document.getElementById('dqExecResults').classList.add('d-none');
        document.getElementById('dqExecProgressArea').classList.remove('d-none');
        document.getElementById('dqExecProgressBar').style.width = '0%';
        document.getElementById('dqExecProgressBar').textContent = '0%';
        document.getElementById('dqExecProgressBar').classList.add('progress-bar-animated', 'progress-bar-striped');
        document.getElementById('dqExecProgressStep').textContent = 'Starting data quality checks...';
        const spinner = document.querySelector('#dqExecProgressArea .spinner-border');
        if (spinner) spinner.classList.remove('d-none');
        this._renderProgressLog({ log_entries: [], status: 'pending' });

        const payload = {
            violation_limit: parseInt(document.getElementById('dqViolationLimit')?.value || '10'),
        };
        // The dimensions travel even when individual rules are picked: they
        // are what selects the rule families that have no checkbox.
        payload.dimensions = dimensions;
        if (shapeIds.length > 0) {
            payload.shape_ids = shapeIds;
        }

        try {
            const resp = await fetch('/dtwin/dataquality/start', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify(payload),
            });
            const data = await resp.json();
            if (data.success && data.task_id) {
                this._pollTask(data.task_id);
            } else {
                this._showError(data.message || 'Failed to start checks');
            }
        } catch (e) {
            console.error('[DQExec] Error:', e);
            this._showError('Error starting data quality checks');
        }
    },

    _pollTask(taskId) {
        if (this._pollTimer) clearInterval(this._pollTimer);
        const tick = async () => {
            try {
                const resp = await fetch(`/tasks/${taskId}`, { credentials: 'same-origin' });
                const data = await resp.json();
                const task = data.task;
                if (!task) return;

                if (task.status === 'running' || task.status === 'pending') {
                    this._updateProgressChrome(task);
                    this._renderProgressLog(task);
                } else if (task.status === 'completed') {
                    clearInterval(this._pollTimer);
                    this._pollTimer = null;
                    this._updateProgressChrome(task);
                    this._renderProgressLog(task);
                    this._showResults(task.result || {}, { keepProgress: true });
                } else if (task.status === 'failed') {
                    clearInterval(this._pollTimer);
                    this._pollTimer = null;
                    this._renderProgressLog(task);
                    this._showError(task.message || 'Checks failed');
                }
            } catch (e) {
                console.error('[DQExec] Poll error:', e);
            }
        };
        tick();
        this._pollTimer = setInterval(tick, 1500);
    },

    _updateProgressChrome(task) {
        const pct = task.progress || 0;
        const bar = document.getElementById('dqExecProgressBar');
        if (bar) {
            bar.style.width = pct + '%';
            bar.textContent = pct + '%';
            if (task.status === 'completed') {
                bar.classList.remove('progress-bar-animated', 'progress-bar-striped');
            }
        }
        const step = document.getElementById('dqExecProgressStep');
        if (step) step.textContent = task.message || 'Running...';
        const spinner = document.querySelector('#dqExecProgressArea .spinner-border');
        if (spinner && task.status === 'completed') spinner.classList.add('d-none');
    },

    _renderProgressLog(task) {
        const el = document.getElementById('dqExecProgressLog');
        if (!el) return;
        if (window.TaskProgressUI && typeof TaskProgressUI.renderActivityLog === 'function') {
            TaskProgressUI.renderActivityLog(el, task);
            return;
        }
        const entries = (task && task.log_entries) || [];
        if (!entries.length) {
            el.innerHTML = '<div class="small text-muted">Waiting for activity…</div>';
            return;
        }
        const active = task.status === 'running' || task.status === 'pending';
        el.innerHTML = entries.map((entry, idx) => {
            const running = active && idx === entries.length - 1;
            const icon = running
                ? '<span class="spinner-border spinner-border-sm text-primary flex-shrink-0" role="status"></span>'
                : '<i class="bi bi-check-circle-fill text-success flex-shrink-0 mt-1"></i>';
            const text = String((entry && entry.message) || '')
                .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
            return '<div class="task-activity-row d-flex align-items-start gap-2 mb-1 small">' +
                icon + '<span class="flex-grow-1">' + text + '</span></div>';
        }).join('');
        el.scrollTop = el.scrollHeight;
    },

    _showResults(result, opts) {
        const keepProgress = opts && opts.keepProgress;
        const area = document.getElementById('dqExecProgressArea');
        if (area && !keepProgress) area.classList.add('d-none');
        this._setDimensionsDisabled(false);

        const reportTab = document.getElementById('dq-tab-report');
        if (reportTab) bootstrap.Tab.getOrCreateInstance(reportTab).show();

        this.results = result.results || [];
        let firstWithResults = null;

        this.CATEGORIES.forEach(cat => {
            const container = document.querySelector(`.dq-exec-result-list[data-category="${cat}"]`);
            if (!container) return;
            const catResults = this.results.filter(r => r.category === cat);
            const scoreEl = document.querySelector(`.dq-cat-score[data-cat-score="${cat}"]`);
            const countEl = document.querySelector(`.dq-cat-count[data-cat-count="${cat}"]`);
            const accordionItem = document.getElementById(`dqExecResults${cat.charAt(0).toUpperCase() + cat.slice(1)}`);
            const collapseEl = document.getElementById(`dqCollapse${cat.charAt(0).toUpperCase() + cat.slice(1)}`);

            if (countEl) countEl.textContent = catResults.length;

            if (!catResults.length) {
                container.innerHTML = '<div class="text-muted small py-1">No rules in this category</div>';
                if (scoreEl) scoreEl.innerHTML = '';
                if (accordionItem) accordionItem.classList.add('opacity-50');
                if (collapseEl) collapseEl.classList.remove('show');
                return;
            }

            if (accordionItem) accordionItem.classList.remove('opacity-50');
            if (!firstWithResults) firstWithResults = collapseEl;

            const rows = catResults.map(r => this._renderResultRow(r)).join('');
            container.innerHTML = `
                <div class="ob-filter-bar" role="search" aria-label="Filter ${cat} checks">
                    <div class="ob-filter-search">
                        <i class="bi bi-search" aria-hidden="true"></i>
                        <input type="search" class="form-control form-control-sm"
                               placeholder="Filter checks" aria-label="Filter ${cat} checks by name or message"
                               data-ob-filter="#dqResultsTable-${cat}" data-ob-count="#dqResultsCount-${cat}" data-ob-noun="check">
                    </div>
                    <span class="ob-runs-count ms-auto" id="dqResultsCount-${cat}" aria-live="polite"></span>
                </div>
                <div class="table-responsive" id="dqResultsTable-${cat}">
                    <table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap dq-results-table" data-ob-sortable>
                        <thead><tr>
                            <th>Pass rate</th><th>Status</th><th>Check</th><th>Message</th>
                            <th data-no-sort><span class="visually-hidden">Actions</span></th>
                        </tr></thead>
                        <tbody>${rows}</tbody>
                    </table>
                </div>`;
            if (scoreEl) scoreEl.innerHTML = this._categoryScoreBadge(catResults);
        });

        if (firstWithResults) {
            firstWithResults.classList.add('show');
            const btn = firstWithResults.previousElementSibling?.querySelector('.accordion-button');
            if (btn) btn.classList.remove('collapsed');
        }

        document.getElementById('dqExecResults').classList.remove('d-none');
        this._renderGauges();
    },

    _renderResultRow(r) {
        const statusCell = r.status === 'success'
            ? '<span class="ob-run-status is-success"><i class="bi bi-check-circle-fill"></i>Passed</span>'
            : r.status === 'error'
                ? '<span class="ob-run-status is-failed"><i class="bi bi-x-circle-fill"></i>Failed</span>'
                : r.status === 'warning'
                    ? '<span class="ob-run-status"><i class="bi bi-exclamation-circle-fill text-warning"></i>Warning</span>'
                    : '<span class="ob-run-status is-pending"><i class="bi bi-info-circle-fill"></i>Skipped</span>';
        const violCount = (r.violations && r.violations.length) || 0;
        const shapeId = r.shape_id || '';
        const sidEnc = encodeURIComponent(shapeId || '');
        const sqlBtn = r.sql
            ? `<button type="button" class="btn btn-outline-secondary btn-sm py-0 px-1" data-dq-result="sql" data-shape-id="${sidEnc}" title="View SQL"><i class="bi bi-code-slash"></i></button>`
            : '';
        const violBtn = violCount > 0
            ? `<button type="button" class="btn btn-outline-danger btn-sm py-0 px-1" data-dq-result="viol" data-shape-id="${sidEnc}" title="View violations"><i class="bi bi-list-ul"></i> ${violCount}</button>`
            : '';

        // A check that could not run reports no violations, which must not be
        // read as a clean bill of health.
        const executed = r.status === 'success' || r.status === 'error';
        const hasPop = r.pass_pct != null && r.total_population > 0;
        const pct = hasPop ? r.pass_pct : (executed && violCount === 0 ? 100 : null);
        const pctDisplay = pct != null ? `${pct}%` : '-';
        const pctClass = pct == null ? 'text-muted' : pct === 100 ? 'text-success' : pct >= 80 ? 'text-warning fw-bold' : 'text-danger fw-bold';
        const goodCount = r.total_population > 0 ? (r.total_population - violCount) : 0;
        const pctTitle = !executed ? 'This check did not run'
            : (r.total_population > 0) ? `${goodCount} of ${r.total_population} entities pass (${violCount} violation${violCount !== 1 ? 's' : ''})` : '';

        return `<tr class="dq-row-${r.status}" data-shape-id="${shapeId}">
            <td class="dq-col-pct ${pctClass}" title="${pctTitle}">${pctDisplay}</td>
            <td class="dq-col-status">${statusCell}</td>
            <td class="dq-col-name fw-medium">${this._escHtml(r.name || 'Check')}</td>
            <td class="dq-col-msg text-muted" title="${this._escAttr(r.message || '')}">${this._escHtml(r.message || '')}</td>
            <td class="dq-col-actions text-end text-nowrap">${sqlBtn} ${violBtn}</td>
        </tr>`;
    },

    showSql(shapeId) {
        const r = this.results.find(r => r.shape_id === shapeId);
        if (!r || !r.sql) return;
        document.getElementById('dqExecQueryCode').textContent = r.sql;
        document.getElementById('dqExecQueryViewer').classList.remove('d-none');
    },

    hideQueryViewer() {
        document.getElementById('dqExecQueryViewer').classList.add('d-none');
    },

    showViolations(shapeId) {
        const r = this.results.find(r => r.shape_id === shapeId);
        if (!r || !r.violations || !r.violations.length) return;

        document.getElementById('dqExecViolationsTitle').innerHTML =
            `<i class="bi bi-exclamation-triangle me-2"></i>${this._escHtml(r.name || 'Violations')}`;
        let countText = `${r.violations.length} violation${r.violations.length !== 1 ? 's' : ''}`;
        if (r.violation_total != null && r.violation_total > r.violations.length) {
            countText += ` shown (${r.violation_total} total)`;
        } else {
            countText += ' found';
        }
        if (r.pass_pct != null && r.total_population > 0) {
            countText += ` — ${r.pass_pct}% pass on ${r.total_population} entities`;
        }
        document.getElementById('dqExecViolationsCount').textContent = countText;

        const sample = r.violations[0] || {};
        const cols = Array.isArray(sample) ? sample.map((_, i) => `col_${i}`) : Object.keys(sample);
        const subjectCol = ['s', 'focus_node', 'subject'].find(k => cols.includes(k)) || cols[0];

        // A fresh table per open: the columns change with the check, and the
        // shared sort helper enhances a sortable table header only once.
        const table = document.createElement('table');
        table.className = 'table table-hover align-middle ob-runs-table';
        table.setAttribute('data-ob-sortable', '');
        table.innerHTML = '<thead class="sticky-top bg-white"><tr>'
            + cols.map(c => `<th>${this._escHtml(c)}</th>`).join('')
            + '<th class="text-center dq-violations-actions-col" data-no-sort></th>'
            + '</tr></thead><tbody></tbody>';
        const body = table.tBodies[0];
        const search = document.getElementById('dqExecViolationsSearch');
        if (search) search.value = '';

        r.violations.forEach(row => {
            const vals = Array.isArray(row) ? row : cols.map(c => row[c] ?? '');
            const subjectVal = Array.isArray(row) ? vals[0] : (row[subjectCol] || '');
            const tr = document.createElement('tr');
            tr.innerHTML = vals.map(v => `<td class="ob-cell-truncate" title="${this._escAttr(String(v))}">${this._escHtml(String(v))}</td>`).join('')
                + '<td class="text-center">'
                + '<a href="#" class="text-primary dq-kg-link" title="Search in Graph Viewer">'
                + '<i class="bi bi-diagram-3"></i></a></td>';
            tr.querySelector('.dq-kg-link').addEventListener('click', (e) => {
                e.preventDefault();
                bootstrap.Modal.getInstance(document.getElementById('dqExecViolationsModal'))?.hide();
                this.searchInKnowledgeGraph(String(subjectVal));
            });
            body.appendChild(tr);
        });
        document.getElementById('dqExecViolationsTable').replaceChildren(table);

        new bootstrap.Modal(document.getElementById('dqExecViolationsModal')).show();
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
            if (valInput) {
                valInput.value = term;
                valInput.dispatchEvent(new Event('input', { bubbles: true }));
            }
            if (depthSlider) depthSlider.value = '3';
            if (typeof SigmaGraph !== 'undefined' && SigmaGraph.executeGraphFilter) {
                SigmaGraph.executeGraphFilter();
            }
        }, 400);
    },

    _localName(uri) {
        if (!uri) return '';
        const i = Math.max(uri.lastIndexOf('#'), uri.lastIndexOf('/'));
        return i >= 0 ? uri.substring(i + 1) : uri;
    },

    _gaugeCharts: {},

    _categoryScore(results) {
        const scored = (results || []).filter(r => r.status === 'success' || r.status === 'error');
        if (!scored.length) return null;
        const scores = scored.map(r => {
            if (r.pass_pct != null && r.total_population > 0) return r.pass_pct;
            const violCount = r.violation_total != null ? r.violation_total
                : ((r.violations && r.violations.length) || 0);
            return violCount === 0 ? 100 : 0;
        });
        return Math.round(scores.reduce((a, b) => a + b, 0) / scores.length * 10) / 10;
    },

    _renderGauges() {
        const gaugeMap = {
            completeness: 'gaugeCompleteness',
            cardinality:  'gaugeCardinality',
            uniqueness:   'gaugeUniqueness',
            consistency:  'gaugeConsistency',
            conformance:  'gaugeConformance',
            structural:   'gaugeStructural',
        };

        let hasAny = false;
        for (const [cat, canvasId] of Object.entries(gaugeMap)) {
            const catResults = this.results.filter(r => r.category === cat);
            const score = this._categoryScore(catResults);
            if (score != null) hasAny = true;
            this._drawGauge(canvasId, score);
        }
        const ga = document.getElementById('dqGaugesArea');
        if (ga) {
            if (hasAny) ga.classList.remove('d-none');
            else ga.classList.add('d-none');
        }
    },

    _drawGauge(canvasId, score) {
        if (this._gaugeCharts[canvasId]) {
            this._gaugeCharts[canvasId].destroy();
            delete this._gaugeCharts[canvasId];
        }
        const canvas = document.getElementById(canvasId);
        if (!canvas) return;
        const ctx = canvas.getContext('2d');

        if (score == null) {
            ctx.clearRect(0, 0, canvas.width, canvas.height);
            canvas.parentElement.style.opacity = '0.3';
            return;
        }
        canvas.parentElement.style.opacity = '1';

        const val = Math.max(0, Math.min(100, score));
        const color = val === 100 ? '#198754' : val >= 80 ? '#ffc107' : '#dc3545';
        const remaining = 100 - val;

        this._gaugeCharts[canvasId] = new Chart(ctx, {
            type: 'doughnut',
            data: {
                datasets: [{
                    data: [val, remaining],
                    backgroundColor: [color, '#e9ecef'],
                    borderWidth: 0,
                    circumference: 180,
                    rotation: 270,
                }]
            },
            options: {
                responsive: false,
                cutout: '70%',
                plugins: {
                    legend: { display: false },
                    tooltip: { enabled: false },
                },
                layout: { padding: 0 },
            },
            plugins: [{
                id: 'gaugeLabel',
                afterDraw(chart) {
                    const { ctx: c, width, height } = chart;
                    const cx = width / 2;
                    const cy = height - 6;
                    c.save();
                    c.textAlign = 'center';
                    c.textBaseline = 'bottom';
                    c.font = 'bold 15px system-ui, sans-serif';
                    c.fillStyle = color;
                    c.fillText(`${val}%`, cx, cy);
                    c.restore();
                }
            }],
        });
    },

    _categoryScoreBadge(results) {
        const avg = this._categoryScore(results);
        if (avg == null) return '';
        const cls = avg === 100 ? 'bg-success' : avg >= 80 ? 'bg-warning text-dark' : 'bg-danger';
        return `<span class="badge ${cls} ms-2">${avg}%</span>`;
    },

    _showError(msg) {
        this._setDimensionsDisabled(false);
        const reportTab = document.getElementById('dq-tab-report');
        if (reportTab) bootstrap.Tab.getOrCreateInstance(reportTab).show();
        document.getElementById('dqExecInitMessage').classList.remove('d-none');
        document.getElementById('dqExecInitMessage').innerHTML =
            `<i class="bi bi-exclamation-triangle text-danger fs-1 d-block mb-2"></i><p class="text-danger">${this._escHtml(msg)}</p>`;
    },

    _escHtml(s) {
        const d = document.createElement('div');
        d.textContent = s || '';
        return d.innerHTML;
    },

    _escAttr(s) {
        return (s || '').replace(/'/g, "\\'").replace(/"/g, '&quot;');
    },
};
