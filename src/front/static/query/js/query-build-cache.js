/**
 * Build page → Cache tab: Search-cache status, companion tables, Refresh cache.
 *
 * Status badges are painted by query-sync.js (`renderBuildGraphCacheStatus`).
 * This module loads `/dtwin/sync/stats`, fills the companion table, and
 * reloads whenever the Cache tab is shown.
 */
const BuildCacheModule = (() => {
    const ENDPOINT = '/dtwin/sync/stats';
    const STATE_IDS = [
        'buildCacheLoading',
        'buildCacheNotice',
        'buildCacheError',
        'buildCacheContent',
    ];
    const numberFormat = new Intl.NumberFormat();

    const el = (id) => document.getElementById(id);

    function showOnly(visibleId) {
        STATE_IDS.forEach((id) => {
            const node = el(id);
            if (node) node.classList.toggle('d-none', id !== visibleId);
        });
    }

    function setReloadBusy(busy) {
        const btn = el('buildCacheReloadBtn');
        if (!btn) return;
        btn.disabled = !!busy;
        const icon = btn.querySelector('i');
        if (!icon) return;
        if (busy) {
            icon.className = 'spinner-border spinner-border-sm me-1';
            icon.setAttribute('role', 'status');
        } else {
            icon.className = 'bi bi-arrow-counterclockwise me-1';
            icon.removeAttribute('role');
        }
    }

    // One row per companion family: the Certified Graph and Original Graph
    // companions sit side by side. Keys are the `companions[].key` values
    // returned by /dtwin/sync/stats.
    const COMPANION_GROUPS = [
        { label: 'Adjacency out', certified: 'adj_out', original: 'adj_out_asserted' },
        { label: 'Adjacency in', certified: 'adj_in', original: 'adj_in_asserted' },
        { label: 'Properties', certified: 'props', original: 'props_asserted' },
        { label: 'Entity search', certified: 'entity_search', original: 'entity_search_asserted' },
    ];

    function companionCell(item) {
        const ready = !!(item && item.ready);
        return {
            table: (item && item.table) || '—',
            ready,
            rows: ready && item.row_count != null
                ? numberFormat.format(Number(item.row_count))
                : '—',
        };
    }

    function companionGroups(companions) {
        const byKey = {};
        (companions || []).forEach((item) => {
            if (item && item.key) byKey[item.key] = item;
        });
        return COMPANION_GROUPS.map((group) => ({
            label: group.label,
            certified: companionCell(byKey[group.certified]),
            original: companionCell(byKey[group.original]),
        }));
    }

    function cellElement(className) {
        const td = document.createElement('td');
        if (className) td.className = className;
        return td;
    }

    function appendCompanionCells(tr, cell, groupClass) {
        const tableTd = cellElement(groupClass);
        const code = document.createElement('code');
        code.textContent = cell.table;
        tableTd.appendChild(code);

        const statusTd = cellElement();
        const badge = document.createElement('span');
        badge.className = cell.ready
            ? 'badge bg-success bg-opacity-10 text-success border border-success'
            : 'badge bg-warning bg-opacity-10 text-warning border border-warning';
        badge.textContent = cell.ready ? 'Ready' : 'Missing';
        statusTd.appendChild(badge);

        const rowsTd = cellElement('text-end');
        rowsTd.textContent = cell.rows;

        tr.append(tableTd, statusTd, rowsTd);
    }

    function renderCompanions(cache) {
        const body = el('buildCacheCompanionsBody');
        const empty = el('buildCacheCompanionsEmpty');
        if (!body) return;
        body.textContent = '';
        const groups = companionGroups(cache.companions);
        let anyReady = false;
        groups.forEach((group) => {
            const tr = document.createElement('tr');
            const labelTd = cellElement('fw-semibold');
            labelTd.textContent = group.label;
            tr.appendChild(labelTd);
            appendCompanionCells(tr, group.certified, 'border-start');
            appendCompanionCells(tr, group.original, 'border-start');
            body.appendChild(tr);
            anyReady = anyReady || group.certified.ready || group.original.ready;
        });
        if (empty) empty.classList.toggle('d-none', anyReady);
    }

    // Triple counts per graph (Certified = mapped + user edits + derived,
    // Original = mapped + user edits) and the derived breakdown.
    function graphCards(versions) {
        const count = (value) => (value == null ? '—' : numberFormat.format(Number(value)));
        const certified = versions.certified || {};
        const original = versions.original || {};
        const derived = versions.derived;
        const categoryHint = derived
            ? derived.categories
                .map((c) => `${c.label} ${numberFormat.format(c.triples)}`)
                .join(' · ')
            : '';
        return [
            {
                label: 'Certified Graph triples',
                value: count(certified.triples),
                icon: 'bi-diagram-3',
                color: 'primary',
                hint: 'Mapped + user edits + derived',
            },
            {
                label: 'Original Graph triples',
                value: count(original.triples),
                icon: 'bi-file-earmark-text',
                color: 'success',
                hint: 'Mapped + user edits only',
            },
            {
                label: 'Derived triples',
                value: derived ? numberFormat.format(derived.triples) : '—',
                icon: 'bi-lightbulb',
                color: 'warning',
                hint: categoryHint,
            },
        ];
    }

    function renderGraphVersions(cache) {
        const row = el('buildCacheGraphsRow');
        if (!row) return;
        const versions = cache.graph_versions;
        if (!versions || typeof _insightKpiHtml !== 'function') {
            row.innerHTML = '';
            return;
        }
        row.innerHTML = _insightKpiHtml(graphCards(versions), 'col-md-4');
    }

    function showUnsupported(message) {
        const notice = el('buildCacheNoticeMessage');
        if (notice) {
            notice.textContent = message
                || 'Search cache is only available for Lakehouse and Lakebase.';
        }
        showOnly('buildCacheNotice');
    }

    function showError(message) {
        const node = el('buildCacheErrorMessage');
        if (node) node.textContent = message;
        showOnly('buildCacheError');
    }

    function render(data) {
        const cache = (data && data.graph_cache) || {};
        if (typeof renderBuildGraphCacheStatus === 'function') {
            renderBuildGraphCacheStatus(cache);
        }
        const statusLine = el('buildCacheStatusLine');
        if (statusLine && typeof _insightCacheStateLabel === 'function') {
            statusLine.textContent = _insightCacheStateLabel(cache);
        }
        if (!cache.supported) {
            showUnsupported();
            return;
        }
        renderGraphVersions(cache);
        renderCompanions(cache);
        showOnly('buildCacheContent');
    }

    async function load() {
        setReloadBusy(true);
        showOnly('buildCacheLoading');
        try {
            const response = await fetch(ENDPOINT, { method: 'GET', credentials: 'include' });
            const data = await response.json();
            if (!response.ok || data.success === false) {
                throw new Error(data.message || 'Could not load graph cache status');
            }
            render(data);
            if (typeof window._obInsights === 'object') {
                window._obInsights.loaded = true;
                window._obInsights.data = data;
            }
            if (typeof renderInsights === 'function') {
                try { renderInsights(data); } catch (_) { /* Overview may be absent */ }
            }
        } catch (error) {
            showError(error.message || 'Could not load graph cache status');
        } finally {
            setReloadBusy(false);
        }
    }

    function init() {
        const tabBtn = el('buildTabCacheBtn');
        if (tabBtn) tabBtn.addEventListener('shown.bs.tab', load);
        const reloadBtn = el('buildCacheReloadBtn');
        if (reloadBtn) reloadBtn.addEventListener('click', load);
    }

    return { init, load, render };
})();

window.BuildCacheModule = BuildCacheModule;
document.addEventListener('DOMContentLoaded', () => BuildCacheModule.init());
