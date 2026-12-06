/**
 * Context → Publication: the Serve card.
 *
 * Shows how the version is prepared (always a virtual Lakehouse graph, or none
 * for ontology-only) and lets the Builder confirm where the published graph is
 * served from (Lakehouse, Lakebase, Neo4j) with the non-secret overrides each
 * backend accepts. The backend itself is configured on Context → Serve. Secrets
 * and endpoints stay in Settings → Back end. Also shows the operational serve
 * state (serving / online / failed) and the Refresh action.
 *
 * Exposes window.ReviewServe: render(detail, ctx), serveConfig(), watch(ctx),
 * stateBadge(serve).
 */
(function () {
    'use strict';

    const BACKENDS = [
        { key: 'lakehouse', label: 'Lakehouse (served in place)', icon: 'bricks' },
        { key: 'lakebase', label: 'Lakebase (Postgres)', icon: 'database' },
        { key: 'neo4j', label: 'Neo4j', icon: 'diagram-3' },
    ];

    // Non-secret override fields per backend (mirrors SERVE_OVERRIDE_KEYS).
    const FIELDS = {
        lakehouse: [
            { key: 'warehouse_id', label: 'SQL warehouse id', hint: 'Empty = Settings default' },
            { key: 'materialization', label: 'Lakehouse serving', choices: ['', 'view', 'table'] },
            { key: 'search_cache', label: 'Search cache', type: 'bool' },
        ],
        lakebase: [
            { key: 'database', label: 'Database', hint: 'Empty = Settings default' },
            { key: 'schema', label: 'Schema', hint: 'Empty = Settings default' },
            { key: 'lakebase_branch', label: 'Branch', hint: 'Empty = Settings default' },
            { key: 'sync_mode', label: 'Sync mode', choices: ['', 'managed_synced', 'app_managed'] },
            { key: 'search_cache', label: 'Search cache', type: 'bool' },
        ],
        neo4j: [
            { key: 'connection', label: 'Connection', required: true, type: 'neo4j-connection' },
            { key: 'database', label: 'Database', hint: 'Empty = connection default' },
        ],
    };

    const POLL_MS = 3000;
    const POLL_MAX = 600; // ~30 minutes
    let current = { detail: null, ctx: null, connections: null };

    function esc(v) {
        return (typeof escapeHtml === 'function') ? escapeHtml(String(v ?? '')) : String(v ?? '');
    }

    const BUILD_LABELS = {
        view: 'Virtual graph on the Lakehouse (no copy)',
        none: 'No graph (ontology only)',
    };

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

    function fieldHtml(backend, f, value) {
        const id = 'serveOv_' + backend + '_' + f.key;
        const label = '<label class="form-label small mb-1" for="' + id + '">' + esc(f.label) +
            (f.required ? ' <span class="text-danger">*</span>' : '') + '</label>';
        let input;
        if (f.type === 'bool') {
            const sel = (v) => (String(value ?? '') === v ? ' selected' : '');
            input = '<select class="form-select form-select-sm" id="' + id + '" data-serve-ov="' + f.key + '">' +
                '<option value=""' + sel('') + '>Inherit</option>' +
                '<option value="true"' + sel('true') + '>On</option>' +
                '<option value="false"' + sel('false') + '>Off</option></select>';
        } else if (f.choices) {
            input = '<select class="form-select form-select-sm" id="' + id + '" data-serve-ov="' + f.key + '">' +
                f.choices.map((c) => '<option value="' + esc(c) + '"' + (String(value || '') === c ? ' selected' : '') + '>' +
                    esc(({ view: 'Virtual (no copy)', table: 'Delta table' })[c] || c || 'Inherit') + '</option>').join('') + '</select>';
        } else if (f.type === 'neo4j-connection') {
            input = '<select class="form-select form-select-sm" id="' + id + '" data-serve-ov="' + f.key +
                '" data-saved="' + esc(value || '') + '"><option value="">Loading…</option></select>';
        } else {
            input = '<input type="text" class="form-control form-control-sm" id="' + id + '" data-serve-ov="' + f.key +
                '" value="' + esc(value || '') + '" placeholder="' + esc(f.hint || '') + '">';
        }
        return '<div class="col-md-6">' + label + input + '</div>';
    }

    function overridesHtml(backend, overrides) {
        const fields = FIELDS[backend] || [];
        if (!fields.length) return '';
        return '<div class="row g-2 mt-1" id="serveOverrides">' +
            fields.map((f) => fieldHtml(backend, f, (overrides || {})[f.key])).join('') + '</div>' +
            '<div class="form-text small">Only non-secret settings. Credentials and endpoints are managed in ' +
            'Settings &rarr; Back end.</div>';
    }

    function render(detail, ctx) {
        current.detail = detail;
        current.ctx = ctx;
        const slot = document.getElementById('reviewServeSlot');
        if (!slot) return;
        const mode = detail.build_mode || 'view';
        const cfg = detail.serve_config || { backend: 'lakehouse', overrides: {} };
        const serve = detail.serve || {};
        const editable = detail.status === 'IN-REVIEW' && (detail.actions || {}).can_publish;
        const a = detail.actions || {};

        let body = '<div class="d-flex justify-content-between align-items-center mb-2">' +
            '<div><span class="small text-muted">Prepare</span><div class="fw-medium">' +
            '<i class="bi bi-diagram-3 me-1"></i>' + esc(BUILD_LABELS[mode] || mode) + '</div></div>' +
            (mode === 'none' ? '' : '<div class="text-end">' + stateBadge(serve) + '</div>') + '</div>';

        if (mode === 'none') {
            body += '<div class="text-muted small">There is no graph to serve: publishing only validates the ontology.</div>';
            slot.innerHTML = body;
            return;
        }

        const selectOpts = BACKENDS.map((b) => '<option value="' + b.key + '"' +
            (cfg.backend === b.key ? ' selected' : '') + '>' + esc(b.label) + '</option>').join('');
        body += '<label class="form-label small mb-1" for="serveBackend">Serve from</label>' +
            '<select class="form-select form-select-sm" id="serveBackend"' + (editable ? '' : ' disabled') + '>' +
            selectOpts + '</select>';
        body += '<div id="serveOverridesSlot">' + overridesHtml(cfg.backend, cfg.overrides) + '</div>';
        if (editable) {
            body += '<div class="d-flex gap-2 mt-2"><button type="button" class="btn btn-sm btn-outline-secondary" ' +
                'id="btnTestServeTarget"><i class="bi bi-plug me-1"></i>Test target</button>' +
                '<span class="small align-self-center" id="serveTestResult"></span></div>';
        }
        if (serve.last_served) {
            body += '<div class="small text-muted mt-2">Last served ' + esc(serve.last_served) +
                (serve.backend ? ' to ' + esc(serve.backend) : '') + '</div>';
        }
        if (serve.error) {
            body += '<div class="alert alert-danger small mt-2 py-2 mb-0"><i class="bi bi-exclamation-triangle me-1"></i>' +
                esc(serve.error) + '</div>';
        }
        if (serve.stale) {
            body += '<div class="alert alert-warning small mt-2 py-2 mb-0">The Serve was interrupted (the app restarted). ' +
                (detail.status === 'IN-REVIEW' ? 'Publish again to retry.' : 'Refresh the serve to retry.') + '</div>';
        }
        if (a.can_serve_refresh) {
            body += '<div class="mt-2"><button type="button" class="btn btn-sm btn-outline-primary" id="btnServeRefresh">' +
                '<i class="bi bi-arrow-repeat me-1"></i>Refresh serve</button>' +
                '<span class="small text-muted ms-2">Re-publish the latest build to ' + esc(cfg.backend) + '.</span></div>';
        }
        slot.innerHTML = body;
        wire(editable);
        hydrateConnections(cfg.backend);
        if (serve.status === 'serving' && serve.active) watch(ctx);
    }

    function readOverrides() {
        const out = {};
        document.querySelectorAll('#serveOverrides [data-serve-ov]').forEach((el) => {
            const v = (el.value || '').trim();
            if (!v) return;
            out[el.dataset.serveOv] = (v === 'true' || v === 'false') ? v === 'true' : v;
        });
        return out;
    }

    function serveConfig() {
        const sel = document.getElementById('serveBackend');
        if (!sel || sel.disabled) return undefined;
        return { backend: sel.value, overrides: readOverrides() };
    }

    function wire(editable) {
        const sel = document.getElementById('serveBackend');
        if (sel && editable) {
            sel.addEventListener('change', () => {
                document.getElementById('serveOverridesSlot').innerHTML = overridesHtml(sel.value, {});
                hydrateConnections(sel.value);
                const res = document.getElementById('serveTestResult');
                if (res) res.textContent = '';
            });
        }
        document.getElementById('btnTestServeTarget')?.addEventListener('click', testTarget);
        document.getElementById('btnServeRefresh')?.addEventListener('click', refresh);
    }

    async function hydrateConnections(backend) {
        const el = document.querySelector('#serveOverrides select[data-serve-ov="connection"]');
        if (!el || backend !== 'neo4j') return;
        try {
            if (!current.connections) {
                const r = await fetch('/settings/graph-engine/neo4j-connections', { credentials: 'same-origin' });
                const d = await r.json();
                current.connections = (d.connections || []).map((c) => c && c.name).filter(Boolean);
            }
            const saved = el.dataset.saved || '';
            el.innerHTML = '<option value="">— Select a connection —</option>' +
                current.connections.map((n) => '<option value="' + esc(n) + '"' + (n === saved ? ' selected' : '') + '>' +
                    esc(n) + '</option>').join('');
            if (saved && !current.connections.includes(saved)) {
                el.add(new Option(saved + ' (missing in Settings)', saved, true, true));
            }
        } catch (e) {
            el.innerHTML = '<option value="">Could not list connections</option>';
        }
    }

    function url(ctx, tail) {
        return '/review/' + encodeURIComponent(ctx.folder) + '/' + encodeURIComponent(ctx.version) + '/' + tail;
    }

    async function testTarget() {
        const cfg = serveConfig();
        const out = document.getElementById('serveTestResult');
        if (!cfg || !out) return;
        out.innerHTML = '<span class="text-muted">Testing…</span>';
        try {
            const r = await fetch(url(current.ctx, 'test-serve-target'), {
                method: 'POST', credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ serve_config: cfg }),
            });
            const d = await r.json();
            if (!r.ok || !d.success) throw new Error(d.message || 'Test failed');
            out.innerHTML = d.ok
                ? '<span class="text-success"><i class="bi bi-check-circle me-1"></i>' + esc(d.message || 'Reachable') + '</span>'
                : '<span class="text-danger"><i class="bi bi-x-circle me-1"></i>' + esc(d.error || 'Unreachable') + '</span>';
        } catch (e) {
            out.innerHTML = '<span class="text-danger">' + esc(e.message) + '</span>';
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
            }
        } finally {
            polling = false;
        }
    }

    window.ReviewServe = { render, serveConfig, watch, stateBadge };
})();
