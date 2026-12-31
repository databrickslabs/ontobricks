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

    async function refreshServe() {
        const btn = el('btnServePageRefresh');
        if (btn) btn.disabled = true;
        try {
            const r = await fetch(reviewUrl('serve-refresh'), {
                method: 'POST', credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' }, body: '{}',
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
