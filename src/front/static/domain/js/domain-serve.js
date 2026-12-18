/**
 * OntoBricks - domain-serve.js
 *
 * Context Backend: the operational half of the page. The backend controls
 * themselves (cards, Neo4j connection, Lakehouse serving, search cache) are
 * plain ``domain-editable`` fields owned by domain-information.js and saved
 * with the top-bar Save. This module adds the live serve state of the loaded
 * version — status badge, last served, errors — and the Refresh serve action,
 * reusing the review endpoints and the shared ReviewServe helpers.
 */
(function () {
    'use strict';

    const state = { folder: '', version: '', loaded: false, engineConfig: null };

    const el = (id) => document.getElementById(id);
    const esc = (v) => (typeof escapeHtml === 'function')
        ? escapeHtml(String(v ?? '')) : String(v ?? '');

    function selectedBackend() {
        const checked = document.querySelector('input[name="domainGraphBackendChoice"]:checked');
        if (checked) return checked.value;
        return (el('domainGraphBackend') || {}).value || 'lakebase';
    }

    function renderBackendConfigAlert(backend) {
        const box = el('serveBackendConfigAlert');
        if (!box) return;
        const cfg = state.engineConfig;
        const key = String(backend || selectedBackend() || '').toLowerCase();
        if (!cfg || !key || key === 'none') {
            box.className = 'd-none mt-2';
            box.innerHTML = '';
            return;
        }
        const settingsLink = '<a href="/settings" class="alert-link">Settings &rarr; Back end</a>';
        if (key === 'lakebase') {
            const lb = cfg.lakebase || {};
            const missing = [];
            if (!String(lb.lakebase_project || '').trim()) missing.push('project');
            if (!String(lb.database || '').trim()) missing.push('database');
            if (missing.length) {
                box.className = 'alert alert-danger border small mt-2 py-2 mb-0';
                box.innerHTML = '<i class="bi bi-exclamation-octagon me-1"></i>'
                    + '<strong>Lakebase is not configured</strong> (missing: ' + esc(missing.join(', ')) + '). '
                    + 'Configure Lakebase under ' + settingsLink + ' before publishing.';
                return;
            }
        } else if (key === 'neo4j') {
            const conns = (cfg.neo4j && Array.isArray(cfg.neo4j.connections)) ? cfg.neo4j.connections : [];
            if (conns.length === 0) {
                box.className = 'alert alert-danger border small mt-2 py-2 mb-0';
                box.innerHTML = '<i class="bi bi-exclamation-octagon me-1"></i>'
                    + '<strong>No Neo4j connection configured.</strong> '
                    + 'Add at least one Neo4j connection under ' + settingsLink + ' before publishing.';
                return;
            }
        } else if (key === 'databricks') {
            const lh = cfg.lakehouse || {};
            if (!String(lh.warehouse_id || '').trim()) {
                box.className = 'alert alert-info border small mt-2 py-2 mb-0';
                box.innerHTML = '<i class="bi bi-info-circle me-1"></i>'
                    + 'No dedicated Lakehouse//RT warehouse is configured yet &mdash; the default SQL warehouse will be used. '
                    + 'You can configure one under ' + settingsLink + '.';
                return;
            }
        }
        box.className = 'd-none mt-2';
        box.innerHTML = '';
    }

    async function loadEngineConfig() {
        try {
            const r = await fetch('/settings/graph-engine-config', { credentials: 'same-origin' });
            const d = await r.json();
            if (d && d.success && d.graph_engine_config) {
                state.engineConfig = d.graph_engine_config;
                renderBackendConfigAlert();
            }
        } catch (e) {
            console.log('Could not load graph engine config:', e);
        }
    }

    function reviewUrl(tail) {
        return '/review/' + encodeURIComponent(state.folder) + '/' +
            encodeURIComponent(state.version) + (tail ? '/' + tail : '');
    }

    function renderState(detail) {
        const badge = el('serveStateBadge');
        const info = el('serveStateDetail');
        const refreshBtn = el('btnServePageRefresh');
        const serve = detail.serve || {};
        const actions = detail.actions || {};
        const graphless = detail.build_mode === 'none';

        if (badge) {
            badge.innerHTML = graphless || !window.ReviewServe
                ? '' : window.ReviewServe.stateBadge(serve);
        }
        if (refreshBtn) {
            refreshBtn.classList.toggle('d-none', !actions.can_serve_refresh);
            refreshBtn.disabled = false;
        }
        if (!info) return;
        const parts = [];
        if (graphless) {
            parts.push('<span class="text-muted">Ontology-only context: there is no graph to serve.</span>');
        } else if (serve.last_served) {
            parts.push('<span class="text-muted">Last served ' + esc(serve.last_served) +
                (serve.backend ? ' to ' + esc(serve.backend) : '') + '</span>');
        } else {
            parts.push('<span class="text-muted">Not served yet &mdash; the graph is served when the version is published.</span>');
        }
        if (serve.error) {
            parts.push('<div class="alert alert-danger small mt-2 py-2 mb-0"><i class="bi bi-exclamation-triangle me-1"></i>' +
                esc(serve.error) + '</div>');
        }
        if (serve.stale) {
            parts.push('<div class="alert alert-warning small mt-2 py-2 mb-0">The serve was interrupted (the app restarted). ' +
                'Use <strong>Refresh serve</strong> to retry.</div>');
        }
        info.innerHTML = parts.join('');
        info.classList.remove('d-none');
        if (serve.status === 'serving' && serve.active && window.ReviewServe) {
            window.ReviewServe.watch({
                folder: state.folder,
                version: state.version,
                settle: () => load(true),
            });
        }
    }

    async function load(force) {
        if (state.loaded && !force) return;
        loadEngineConfig();
        try {
            const vs = await (await fetch('/domain/version-status', { credentials: 'same-origin' })).json();
            state.folder = vs.domain_folder || '';
            state.version = vs.version || '';
            if (!state.folder || !vs.has_registry) return;
            const r = await fetch(reviewUrl(), { credentials: 'same-origin' });
            const d = await r.json();
            if (!d.success) return;
            state.loaded = true;
            renderState(d);
        } catch (e) {
            console.log('Could not load the serve state:', e);
        }
    }

    /**
     * Previous Serve counts of an incremental Lakebase sync, or null when the
     * refresh choice does not apply (other backends, Snapshot sync) or the plan
     * cannot be read; the Serve then runs with the server default (auto).
     */
    async function loadRefreshPlan() {
        try {
            const r = await fetch(reviewUrl('serve-refresh-plan'), { credentials: 'same-origin' });
            if (!r.ok) return null;
            const plan = await r.json();
            return (plan && plan.success && plan.incremental) ? plan : null;
        } catch (e) {
            console.warn('Serve refresh plan unavailable:', e);
            return null;
        }
    }

    function refreshHintsHtml(plan) {
        if (plan.first_load) {
            return '<li>First incremental serve: every triple is copied to Lakebase once.</li>';
        }
        const last = plan.last;
        if (!last) return '';
        const pct = (100 * (last.ratio || 0)).toFixed(2) + '%';
        return '<li>Last serve changed <span class="font-monospace">+' +
            Number(last.inserted || 0).toLocaleString() + ' / -' +
            Number(last.deleted || 0).toLocaleString() + ' (' + esc(pct) + ')</span> of ' +
            Number(last.rows || 0).toLocaleString() + ' triples.</li>';
    }

    /** Resolve to 'auto' | 'incremental' | 'full', or null when cancelled. */
    function askRefreshChoice(plan) {
        const modalEl = el('serveRefreshModal');
        if (!modalEl || !window.bootstrap) return Promise.resolve('auto');
        el('serveRefreshHints').innerHTML = refreshHintsHtml(plan);
        el('serveRefreshAuto').checked = true;
        const modal = bootstrap.Modal.getOrCreateInstance(modalEl);
        return new Promise((resolve) => {
            let choice = null;
            const start = el('serveRefreshStart');
            const onStart = () => {
                const picked = modalEl.querySelector('input[name="serveRefreshChoice"]:checked');
                choice = picked ? picked.value : 'auto';
                modal.hide();
            };
            start.addEventListener('click', onStart);
            modalEl.addEventListener('hidden.bs.modal', () => {
                start.removeEventListener('click', onStart);
                resolve(choice);
            }, { once: true });
            modal.show();
        });
    }

    function setRefreshBusy(btn, busy) {
        if (!btn) return;
        btn.disabled = busy;
        if (busy) {
            btn.dataset.label = btn.innerHTML;
            btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1" role="status"></span>Checking changes…';
        } else if (btn.dataset.label) {
            btn.innerHTML = btn.dataset.label;
        }
    }

    async function refreshServe() {
        const btn = el('btnServePageRefresh');
        // The plan runs warehouse queries (slow on a cold warehouse): keep the
        // button busy so a second click cannot start another Serve.
        setRefreshBusy(btn, true);
        const plan = await loadRefreshPlan();
        setRefreshBusy(btn, false);
        let syncRefresh = 'auto';
        if (plan) {
            syncRefresh = await askRefreshChoice(plan);
            if (!syncRefresh) return;
        }
        if (btn) btn.disabled = true;
        try {
            const r = await fetch(reviewUrl('serve-refresh'), {
                method: 'POST', credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ sync_refresh: syncRefresh }),
            });
            const d = await r.json();
            if (!r.ok || !d.success) throw new Error(d.message || 'Refresh failed');
            showNotification('Serve started…', 'info');
            await load(true);
        } catch (e) {
            showNotification('Error: ' + e.message, 'error');
            if (btn) btn.disabled = false;
        }
    }

    document.addEventListener('DOMContentLoaded', function () {
        el('btnServePageRefresh')?.addEventListener('click', refreshServe);
        document.querySelectorAll('input[name="domainGraphBackendChoice"]').forEach((radio) => {
            radio.addEventListener('change', () => renderBackendConfigAlert(radio.value));
        });
        el('domainGraphBackend')?.addEventListener('change', (e) => renderBackendConfigAlert(e.target.value));
        if ((new URLSearchParams(window.location.search).get('section') || '') === 'serve') {
            load();
        }
        document.addEventListener('sidebarSectionChanged', function (e) {
            if (e.detail?.section === 'serve') load(true);
        });
    });

    window.ServePage = { load };
})();
