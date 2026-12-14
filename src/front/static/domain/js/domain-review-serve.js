/**
 * Context → Publication: the Serve card.
 *
 * Shows where the published version is served from (read-only: the target is
 * configured on Context Backend) and the build status of the served graph:
 * the progress of the running Serve (bar + its steps), then the last served time or the error.
 * Lists the objects the Serve creates (GET /dtwin/serve/plan) under the target.
 * Also hosts the Refresh serve action.
 *
 * Exposes window.ReviewServe: render(detail, ctx), watch(ctx), stateBadge(serve).
 */
(function () {
    'use strict';

    // Serve targets, shown read-only in the card with their brand icon (same marks as Context Backend).
    const TARGETS = {
        lakehouse: { label: 'Lakehouse', brand: 'lakehouse' },
        lakebase: { label: 'Lakebase', brand: 'postgresql' },
        neo4j: { label: 'Neo4j', brand: 'neo4j' },
    };
    // Bootstrap icon per kind of object the Serve creates.
    const KIND_ICONS = { table: 'table', view: 'eye', sync: 'arrow-repeat', graph: 'diagram-3' };
    const PLAN_ENDPOINT = '/dtwin/serve/plan';

    const POLL_MS = 3000;
    const POLL_MAX = 600; // ~30 minutes
    let current = { detail: null, ctx: null };

    function esc(v) {
        return (typeof escapeHtml === 'function') ? escapeHtml(String(v ?? '')) : String(v ?? '');
    }

    function stateBadge(serve) {
        if (!serve) return '';
        const map = {
            serving: ['bg-info-subtle text-dark border-info', 'hourglass-split', 'Serving…'],
            online: ['bg-success-subtle text-dark border-success', 'broadcast', 'Online'],
            failed: ['bg-danger-subtle text-dark border-danger', 'x-octagon', 'Failed'],
            not_served: ['bg-light text-muted border', 'dash-circle', 'Not served'],
        };
        const key = serve.stale ? 'failed' : serve.status;
        const [cls, icon, label] = map[key] || map.not_served;
        return '<span class="badge border ' + cls + '"><i class="bi bi-' + icon + ' me-1"></i>' +
            esc(serve.stale ? 'Interrupted' : label) + '</span>';
    }

    function targetHtml(backend) {
        const t = TARGETS[backend];
        if (!t) return '<span class="fw-medium">' + esc(backend || 'Not configured') + '</span>';
        return '<span class="fw-medium"><span class="ob-brand-icon ob-icon-' + t.brand +
            ' me-1" aria-hidden="true"></span>' + esc(t.label) + '</span>';
    }

    function planItemHtml(item) {
        const icon = KIND_ICONS[item.kind] || 'dot';
        return '<li class="review-serve-plan-item d-flex align-items-baseline gap-2">' +
            '<i class="bi bi-' + icon + ' text-muted" title="' + esc(item.kind) + '"></i>' +
            '<span class="font-monospace text-break">' + esc(item.name) + '</span>' +
            (item.detail ? '<span class="text-muted">' + esc(item.detail) + '</span>' : '') +
            '</li>';
    }

    /** Objects the Serve creates, grouped by source (Unity Catalog, Postgres, Neo4j…). */
    function planHtml(plan, online) {
        const groups = (plan && plan.groups) || [];
        const count = groups.reduce((n, g) => n + g.items.length, 0);
        if (!count) {
            return plan && plan.message
                ? '<div class="small text-muted mt-3">' + esc(plan.message) + '</div>' : '';
        }
        const title = online ? 'Objects created by this Serve' : 'Objects to be created';
        const body = groups.map((g) =>
            '<div class="review-serve-plan-group mt-2">' +
            '<div class="small fw-medium">' + esc(g.title) +
            (g.location ? ' <span class="text-muted fw-normal font-monospace">' + esc(g.location) + '</span>' : '') +
            '</div><ul class="list-unstyled small mb-0">' + g.items.map(planItemHtml).join('') + '</ul></div>'
        ).join('');
        return '<details class="review-serve-plan mt-3">' +
            '<summary class="small fw-medium"><i class="bi bi-box-seam me-1"></i>' + esc(title) +
            ' <span class="badge text-bg-light border">' + count + '</span></summary>' + body + '</details>';
    }

    /** Fill the plan slot; a failure only hides the list, never the card. */
    async function loadPlan(online) {
        const slot = document.getElementById('reviewServePlanSlot');
        if (!slot) return;
        try {
            const r = await fetch(PLAN_ENDPOINT, { credentials: 'same-origin' });
            const d = await r.json();
            slot.innerHTML = d.success ? planHtml(d, online) : '';
        } catch (e) {
            slot.innerHTML = '';
        }
    }

    // Same per-step log (icons, durations, details) as the former Build page.
    let stepLog = null;

    /** Paint the progress of the running Serve: the bar, then its steps beneath. */
    function paintProgress(task) {
        const bar = document.getElementById('reviewServeBar');
        const list = document.getElementById('reviewServeSteps');
        if (!bar || !list) return;
        const pct = Math.max(0, Math.min(100, Number(task && task.progress) || 0));
        bar.style.width = pct + '%';
        bar.setAttribute('aria-valuenow', String(pct));
        if (task && Array.isArray(task.steps) && task.steps.length && typeof TimedTaskLog !== 'undefined') {
            stepLog = stepLog || TimedTaskLog.create({ listId: 'reviewServeSteps' });
            stepLog.render(task);
        } else {
            list.innerHTML = '<div class="text-muted small py-1"><i class="bi bi-hourglass-split me-1"></i>' +
                esc((task && task.message) || 'Building the served graph…') + '</div>';
        }
    }

    /** Read the serve task on the TaskManager and repaint the progress bar. */
    async function pollTask(taskId) {
        if (!taskId || !document.getElementById('reviewServeBar')) return;
        try {
            const r = await fetch('/tasks/' + encodeURIComponent(taskId), { credentials: 'same-origin' });
            const d = await r.json();
            if (d.success) paintProgress(d.task);
        } catch (e) {
            // Transient: the next watch tick retries.
        }
    }

    function render(detail, ctx) {
        current.detail = detail;
        current.ctx = ctx;
        const slot = document.getElementById('reviewServeSlot');
        if (!slot) return;
        const serve = detail.serve || {};
        const a = detail.actions || {};

        if (detail.build_mode === 'none') {
            slot.innerHTML = '<div class="text-muted small">There is no graph to serve: publishing only validates the ontology.</div>';
            const rulesSlot = document.getElementById('reviewServeRulesSlot');
            if (rulesSlot) {
                rulesSlot.innerHTML = '';
                rulesSlot.classList.add('d-none');
            }
            return;
        }

        const cfg = detail.serve_config || {};
        const running = serve.status === 'serving' && serve.active;
        const cfgLinkLabel = cfg.backend ? 'Change target' : 'Configure target';
        let body = '<div class="d-flex justify-content-between align-items-center gap-2">' +
            '<div><div class="small text-muted">Serve target</div>' + targetHtml(cfg.backend) + '</div>' +
            '<div class="d-flex align-items-center gap-2 text-end">' +
            stateBadge(serve) +
            '<a class="small text-decoration-none review-serve-config-link" href="/domain/?section=serve">' +
            '<i class="bi bi-sliders me-1" aria-hidden="true"></i>' + esc(cfgLinkLabel) + '</a>' +
            '</div></div>';

        if (running) {
            body += '<div class="progress review-serve-progress mt-3" role="progressbar" aria-label="Serve progress" ' +
                'aria-valuemin="0" aria-valuemax="100" aria-valuenow="0">' +
                '<div class="progress-bar progress-bar-striped progress-bar-animated" id="reviewServeBar"></div></div>' +
                '<div class="timed-task-log-card mt-2"><div class="sync-build-log" id="reviewServeSteps"></div></div>';
        } else if (serve.last_served) {
            body += '<div class="small text-muted mt-2">Last served ' + esc(serve.last_served) + '</div>';
        } else if (!serve.error && !serve.stale) {
            body += '<div class="small text-muted mt-2">Not served yet.</div>';
        }
        if (serve.error) {
            body += '<div class="alert alert-danger small mt-2 py-2 mb-0"><i class="bi bi-exclamation-triangle me-1"></i>' +
                esc(serve.error) + '</div>';
        }
        if (serve.stale) {
            body += '<div class="alert alert-warning small mt-2 py-2 mb-0">The serve was interrupted (the app restarted). ' +
                (detail.status === 'IN-REVIEW' ? 'Publish again to retry.' : 'Refresh the serve to retry.') + '</div>';
        }
        body += '<div id="reviewServePlanSlot"></div>';
        if (a.can_serve_refresh) {
            body += '<div class="mt-3"><button type="button" class="btn btn-sm btn-outline-primary" id="btnServeRefresh">' +
                '<i class="bi bi-arrow-repeat me-1"></i>Refresh serve</button></div>';
        }
        slot.innerHTML = body;
        document.getElementById('btnServeRefresh')?.addEventListener('click', refresh);
        loadPlan(serve.status === 'online');
        renderBusinessRules(detail);

        if (running) {
            paintProgress(null);
            pollTask(serve.task_id);
            watch(ctx);
        }
    }

    // ---- Business rules & reasoning phases selection ---------------------

    let rulesTree = null;

    function normalizeSavedRules(cfg) {
        const raw = (cfg && cfg.business_rules) || {};
        return {
            tbox: Boolean(raw.tbox),
            graph: Boolean(raw.graph),
            if_then: Array.isArray(raw.if_then) ? raw.if_then : [],
            sparql: Array.isArray(raw.sparql) ? raw.sparql : [],
        };
    }

    function renderBusinessRules(detail) {
        const slot = document.getElementById('reviewServeRulesSlot');
        if (!slot) return;
        slot.classList.remove('d-none');

        const cfg = detail.serve_config || {};
        const a = detail.actions || {};
        const backend = String(cfg.backend || '').toLowerCase();
        const isNeo4j = backend === 'neo4j';
        const avail = detail.available_business_rules || {};
        const saved = normalizeSavedRules(cfg);

        const ifThenByName = new Map(
            (Array.isArray(avail.if_then) ? avail.if_then : []).map((r) => [r.name, r])
        );
        const sparqlByName = new Map(
            (Array.isArray(avail.sparql) ? avail.sparql : []).map((r) => [r.name, r])
        );

        const selectedIfThen = saved.if_then
            .map((name) => ifThenByName.get(name) || { name, description: '' });
        const selectedSparql = saved.sparql
            .map((name) => sparqlByName.get(name) || { name, description: '' });

        const total = (saved.tbox ? 1 : 0) + (saved.graph ? 1 : 0) +
            selectedIfThen.length + selectedSparql.length;

        const configureBtn = a.can_edit_serve_rules
            ? '<button type="button" class="btn btn-sm btn-outline-primary" id="btnConfigureServeRules">' +
              '<i class="bi bi-sliders me-1" aria-hidden="true"></i>Configure</button>'
            : '';

        let html =
            '<div class="d-flex flex-wrap justify-content-between align-items-center gap-2 mb-1">' +
            '<div class="small fw-semibold">' +
            '<i class="bi bi-lightning me-1" aria-hidden="true"></i>Business rules applied on serve ' +
            '<span class="badge text-bg-light border ms-1" id="reviewServeRulesCount">' + total + '</span>' +
            '</div>' +
            '<div class="d-flex align-items-center gap-2">' +
            configureBtn +
            '<a class="small text-decoration-none" href="/ontology/?section=if-then">' +
            '<i class="bi bi-box-arrow-up-right me-1" aria-hidden="true"></i>Ontology &rarr; Business Rules' +
            '</a>' +
            '</div>' +
            '</div>';
        html +=
            '<p class="text-muted small mb-2">' +
            'Prepare overrides are not pushed to the published backend. Selected reasoning phases and rules run on the loaded backend before the search cache is built.' +
            '</p>';

        if (total === 0) {
            html +=
                '<div class="text-muted small">' +
                '<i class="bi bi-info-circle me-1" aria-hidden="true"></i>' +
                'No rules selected for serve.' +
                (a.can_edit_serve_rules ? ' Click <strong>Configure</strong> to select OWL 2 RL, Graph reasoning, Simple, or Complex rules.' : '') +
                '</div>';
            slot.innerHTML = html;
            document.getElementById('btnConfigureServeRules')?.addEventListener('click', openRulesModal);
            return;
        }

        const rows = [];
        if (saved.tbox) {
            rows.push(phaseRowHtml('T-Box (OWL 2 RL)', 'Deductive closure over the ontology axioms', 'bg-primary bg-opacity-75', 'OWL 2 RL'));
        }
        selectedIfThen.forEach((rule) => {
            rows.push(ruleRowHtml('if_then', rule, false));
        });
        if (saved.graph) {
            rows.push(phaseRowHtml('Graph reasoning', 'Transitive / symmetric / inverse closure', 'bg-info text-dark bg-opacity-75', 'Graph'));
        }
        selectedSparql.forEach((rule) => {
            rows.push(ruleRowHtml('sparql', rule, isNeo4j));
        });

        html += '<div class="review-serve-rules-list" id="reviewServeRulesList">' + rows.join('') + '</div>';
        slot.innerHTML = html;
        document.getElementById('btnConfigureServeRules')?.addEventListener('click', openRulesModal);
    }

    function phaseRowHtml(title, desc, badgeCls, badgeText) {
        return '<div class="review-serve-rule-row">' +
            '<i class="bi bi-check2 text-success mt-1 flex-shrink-0" aria-hidden="true"></i>' +
            '<div class="review-serve-rule-label small">' +
            '<div><span class="fw-medium">' + esc(title) + '</span>' +
            '<span class="badge ' + badgeCls + ' ms-1">' + esc(badgeText) + '</span></div>' +
            '<div class="text-muted small text-truncate">' + esc(desc) + '</div>' +
            '</div></div>';
    }

    function ruleRowHtml(group, rule, unsupported) {
        const typeBadge = group === 'if_then'
            ? '<span class="badge bg-primary bg-opacity-75 ms-1">Simple</span>'
            : '<span class="badge bg-warning text-dark bg-opacity-75 ms-1">Complex</span>';
        const noteHtml = unsupported
            ? ' <span class="text-muted">(SQL backends only &mdash; skipped on Neo4j)</span>'
            : '';
        const descHtml = rule.description
            ? '<div class="text-muted small text-truncate" title="' + esc(rule.description) + '">' + esc(rule.description) + '</div>'
            : '';
        return '<div class="review-serve-rule-row' + (unsupported ? ' review-serve-rule-row--disabled' : '') + '">' +
            '<i class="bi bi-' + (unsupported ? 'dash-circle text-muted' : 'check2 text-success') + ' mt-1 flex-shrink-0" aria-hidden="true"></i>' +
            '<div class="review-serve-rule-label small">' +
            '<div><span class="fw-medium">' + esc(rule.name) + '</span>' + typeBadge + noteHtml + '</div>' +
            descHtml +
            '</div></div>';
    }

    function _toModalTreeItems(rules) {
        return (rules || []).map((r, i) => {
            const name = r.name || ('Rule ' + (i + 1));
            return {
                value: r.name || '',
                label: name,
                title: r.description || name,
                link: false,
            };
        });
    }

    function _setPhaseBadge(root, key, text, cls) {
        const badge = root.querySelector('[data-tree-count="' + key + '"]');
        if (!badge) return;
        badge.textContent = text;
        badge.className = 'badge ob-tree-badge ' + cls;
    }

    function openRulesModal() {
        const detail = current.detail;
        const modalEl = document.getElementById('serveRulesModal');
        const root = document.getElementById('serveRulesPhaseTree');
        if (!detail || !modalEl || !root || !window.PhaseTree) return;

        if (!rulesTree) {
            rulesTree = new window.PhaseTree(root);
            document.getElementById('btnSaveServeRules')?.addEventListener('click', saveRulesSelection);
        }

        const avail = detail.available_business_rules || {};
        const ifThenRules = Array.isArray(avail.if_then) ? avail.if_then : [];
        const sparqlRules = Array.isArray(avail.sparql) ? avail.sparql : [];
        const objPropsCount = Number(avail.object_properties_count) || 0;
        const owlrlOk = avail.owlrl_available !== false;
        const saved = normalizeSavedRules(detail.serve_config || {});

        // Reset all nodes off before populating rules, then apply saved selection.
        rulesTree.setAll(false);
        rulesTree.renderRules('if_then', _toModalTreeItems(ifThenRules));
        rulesTree.renderRules('sparql_rules', _toModalTreeItems(sparqlRules));

        // Update phase badges to reflect the loaded version.
        _setPhaseBadge(root, 'tbox', owlrlOk ? 'owlrl ready' : 'owlrl missing', owlrlOk ? 'text-bg-success' : 'text-bg-warning');
        _setPhaseBadge(root, 'graph', objPropsCount + ' object prop' + (objPropsCount !== 1 ? 's' : ''), 'text-bg-info');
        if (!ifThenRules.length) _setPhaseBadge(root, 'if_then', 'no rules', 'text-bg-secondary');
        if (!sparqlRules.length) _setPhaseBadge(root, 'sparql_rules', 'no rules', 'text-bg-secondary');

        const tboxCb = document.getElementById('serveRulesTbox');
        const graphCb = document.getElementById('serveRulesGraph');
        const ifThenCb = document.getElementById('serveRulesIfThen');
        const sparqlCb = document.getElementById('serveRulesSparqlRules');
        if (tboxCb) tboxCb.checked = saved.tbox;
        if (graphCb) graphCb.checked = saved.graph;

        if (ifThenCb) {
            ifThenCb.checked = saved.if_then.length > 0;
            ifThenCb.indeterminate = false;
        }
        if (sparqlCb) {
            sparqlCb.checked = saved.sparql.length > 0;
            sparqlCb.indeterminate = false;
        }
        rulesTree.applyRules({
            if_then: saved.if_then,
            sparql_rules: saved.sparql,
        });
        // Expand rule lists that have a partial selection so the user sees what is checked.
        rulesTree.expand('if_then', saved.if_then.length > 0 && saved.if_then.length < ifThenRules.length);
        rulesTree.expand('sparql_rules', saved.sparql.length > 0 && saved.sparql.length < sparqlRules.length);

        const isNeo4j = String((detail.serve_config || {}).backend || '').toLowerCase() === 'neo4j';
        document.getElementById('serveRulesNeo4jNotice')?.classList.toggle('d-none', !isNeo4j);

        bootstrap.Modal.getOrCreateInstance(modalEl).show();
    }

    async function saveRulesSelection() {
        if (!rulesTree || !current.ctx) return;
        const btn = document.getElementById('btnSaveServeRules');
        if (btn) btn.disabled = true;
        try {
            const phases = rulesTree.phases();
            const picked = rulesTree.selectedRules(phases);
            const payload = {
                tbox: Boolean(phases.tbox),
                graph: Boolean(phases.graph),
                if_then: phases.if_then ? (picked.if_then || []) : [],
                sparql: phases.sparql_rules ? (picked.sparql_rules || []) : [],
            };
            const r = await fetch(url(current.ctx, 'serve-rules'), {
                method: 'POST',
                credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ business_rules: payload }),
            });
            const d = await r.json();
            if (!r.ok || !d.success) throw new Error(d.message || 'Could not save serve rules');
            if (current.detail) {
                current.detail.serve_config = current.detail.serve_config || {};
                current.detail.serve_config.business_rules = d.business_rules || payload;
                renderBusinessRules(current.detail);
            }
            const modalEl = document.getElementById('serveRulesModal');
            if (modalEl) bootstrap.Modal.getOrCreateInstance(modalEl).hide();
            showNotification('Serve rules selection saved.', 'success');
        } catch (e) {
            showNotification('Error: ' + e.message, 'error');
        } finally {
            if (btn) btn.disabled = false;
        }
    }

    async function refresh() {
        const btn = document.getElementById('btnServeRefresh');
        if (btn) btn.disabled = true;
        try {
            const r = await fetch(url(current.ctx, 'serve-refresh'), {
                method: 'POST', credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: '{}',
            });
            const d = await r.json();
            if (!r.ok || !d.success) throw new Error(d.message || 'Refresh failed');
            showNotification('Serve started…', 'info');
            if (current.ctx.reload) current.ctx.reload();
        } catch (e) {
            showNotification('Error: ' + e.message, 'error');
            if (btn) btn.disabled = false;
        }
    }

    function url(ctx, tail) {
        return '/review/' + encodeURIComponent(ctx.folder) + '/' + encodeURIComponent(ctx.version) + '/' + tail;
    }

    // Poll the review detail until the running Serve settles, then let the page react.
    let polling = false;
    async function watch(ctx) {
        if (polling) return;
        polling = true;
        try {
            for (let i = 0; i < POLL_MAX; i += 1) {
                await new Promise((res) => setTimeout(res, POLL_MS));
                const r = await fetch('/review/' + encodeURIComponent(ctx.folder) + '/' +
                    encodeURIComponent(ctx.version), { credentials: 'same-origin' });
                const d = await r.json();
                if (!d.success) break;
                const s = d.serve || {};
                if (!(s.status === 'serving' && s.active)) {
                    if (s.status === 'online') {
                        showNotification('Serve complete — version is ' + (d.status || '') + '.', 'success');
                    } else if (s.status === 'failed' || s.error) {
                        showNotification('Serve failed: ' + (s.error || 'see the Serve card'), 'error');
                    }
                    if (ctx.settle) ctx.settle(d);
                    return;
                }
                pollTask(s.task_id);
            }
        } finally {
            polling = false;
        }
    }

    window.ReviewServe = { render, watch, stateBadge };
})();
