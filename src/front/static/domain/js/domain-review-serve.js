/**
 * Context → Publication: the Serve card.
 *
 * Shows where the published version is served from (read-only: the target is
 * configured on Context → Serve) and the build status of the served graph:
 * the progress of the running Serve, then the last served time or the error.
 * Lists the objects the Serve creates (GET /dtwin/serve/plan) under the target.
 * Also hosts the Refresh serve action.
 *
 * Exposes window.ReviewServe: render(detail, ctx), watch(ctx), stateBadge(serve).
 */
(function () {
    'use strict';

    // Serve targets, shown read-only in the card with their brand icon (same marks as Context → Serve).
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
        return '<details class="review-serve-plan mt-3" open>' +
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

    /** Paint the build progress of the running Serve (bar + current step). */
    function paintProgress(task) {
        const bar = document.getElementById('reviewServeBar');
        const msg = document.getElementById('reviewServeMsg');
        if (!bar || !msg) return;
        const pct = Math.max(0, Math.min(100, Number(task && task.progress) || 0));
        bar.style.width = pct + '%';
        bar.setAttribute('aria-valuenow', String(pct));
        msg.textContent = (task && task.message) || 'Building the served graph…';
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
            return;
        }

        const cfg = detail.serve_config || {};
        const running = serve.status === 'serving' && serve.active;
        let body = '<div class="d-flex justify-content-between align-items-center gap-2">' +
            '<div><div class="small text-muted">Serve target</div>' + targetHtml(cfg.backend) + '</div>' +
            '<div class="text-end">' + stateBadge(serve) + '</div></div>';

        if (running) {
            body += '<div class="progress review-serve-progress mt-3" role="progressbar" aria-label="Serve progress" ' +
                'aria-valuemin="0" aria-valuemax="100" aria-valuenow="0">' +
                '<div class="progress-bar progress-bar-striped progress-bar-animated" id="reviewServeBar"></div></div>' +
                '<small class="text-muted d-block mt-1" id="reviewServeMsg"></small>';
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

        if (running) {
            paintProgress(null);
            pollTask(serve.task_id);
            watch(ctx);
        }
    }

    async function refresh() {
        const btn = document.getElementById('btnServeRefresh');
        if (btn) btn.disabled = true;
        try {
            const r = await fetch(url(current.ctx, 'serve-refresh'), {
                method: 'POST', credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' }, body: '{}',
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
