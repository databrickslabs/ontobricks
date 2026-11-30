/**
 * OntoBricks - list-filter.js
 * Shared filter + sort for every flat work list (.ob-runs-table).
 *
 * Loaded on every page (base.html). Idempotent: extra <script> includes are
 * harmless.
 *
 * Filter - an <input type="search"> inside .ob-filter-bar, a container (a
 * <tbody>, or any element holding one or several tables) and an optional
 * count element (.ob-runs-count). Only body rows are filtered and counted;
 * rows are matched on their visible text; the count reads "N of M runs" while
 * a filter is active.
 *
 *   Imperative: const f = ObListFilter.bind(inputEl, containerEl, countEl, 'run');
 *               f.apply();   // call again after the rows are re-rendered
 *
 *   Declarative (preferred for rendered-later content):
 *     <input type="search" data-ob-filter="#container" data-ob-count="#count"
 *            data-ob-noun="run">
 *   The container may be re-rendered at will: the filter is re-applied
 *   automatically after every change inside it.
 *
 * Sort - add `data-ob-sortable` to a table (static or rendered later). Every
 * <thead> header with text becomes a sort button (`.ob-sort-btn`, `aria-sort`
 * on the <th>); click toggles ascending / descending. Numbers sort
 * numerically, everything else with a natural, case-insensitive compare. Use
 * `data-no-sort` on a <th> to opt a column out and `data-sort="..."` on a
 * <td> to override the sort value. Sort order survives a re-render of the
 * table body. Not for tables with expandable detail rows or grouped headers.
 */
window.ObListFilter = window.ObListFilter || (function () {
    'use strict';

    const bindings = [];
    const SORT_ICON = 'bi ob-sort-icon ';
    const ICON_NONE = 'bi-arrow-down-up';
    const ICON_ASC = 'bi-sort-up';
    const ICON_DESC = 'bi-sort-down';
    const NUMERIC = /^[-+]?[\d\s.,]*\d[\d\s.,]*%?$/;
    let observer = null;

    // ---- filter ---------------------------------------------------------

    // `container` is an element, or a function returning it (re-resolved on every
    // apply, so a container that gets replaced wholesale stays bound);
    // `countEl` follows the same rule.
    function resolve(ref) {
        return typeof ref === 'function' ? ref() : ref;
    }

    function bind(input, containerRef, countRef, noun) {
        if (!input || !containerRef) return null;

        function apply() {
            const container = resolve(containerRef);
            if (!container) return;
            const countEl = resolve(countRef);
            const q = input.value.trim().toLowerCase();
            const rows = Array.from(container.querySelectorAll('tbody > tr'));
            let shown = 0;
            rows.forEach(function (tr) {
                const hit = !q || tr.textContent.toLowerCase().indexOf(q) !== -1;
                tr.style.display = hit ? '' : 'none';
                if (hit) shown++;
            });
            if (!countEl) return;
            const total = rows.length;
            const label = noun || 'row';
            if (!total) {
                countEl.textContent = '';
            } else if (shown === total) {
                countEl.textContent = total.toLocaleString() + ' ' + label + (total === 1 ? '' : 's');
            } else {
                countEl.textContent = shown + ' of ' + total + ' ' + label + 's';
            }
        }

        input.addEventListener('input', apply);
        bindings.push({ input: input, container: containerRef, apply: apply });
        return { apply: apply };
    }

    function bindDeclarative(root) {
        (root || document).querySelectorAll('input[data-ob-filter]').forEach(function (input) {
            if (input._obFilterBound) return;
            const containerSel = input.getAttribute('data-ob-filter');
            const countSel = input.getAttribute('data-ob-count');
            input._obFilterBound = true;
            const f = bind(input,
                function () { return document.querySelector(containerSel); },
                countSel ? function () { return document.querySelector(countSel); } : null,
                input.getAttribute('data-ob-noun'));
            if (f) f.apply();
        });
    }

    // ---- sort -----------------------------------------------------------

    function cellValue(tr, idx) {
        const td = tr.cells[idx];
        if (!td) return '';
        const override = td.getAttribute('data-sort');
        return (override !== null ? override : td.textContent).trim();
    }

    function compare(a, b) {
        if (NUMERIC.test(a) && NUMERIC.test(b)) {
            const na = parseFloat(a.replace(/[\s,%]/g, ''));
            const nb = parseFloat(b.replace(/[\s,%]/g, ''));
            if (isFinite(na) && isFinite(nb)) return na - nb;
        }
        if (!a && b) return 1;   // blanks last
        if (a && !b) return -1;
        return a.localeCompare(b, undefined, { numeric: true, sensitivity: 'base' });
    }

    function isPlaceholderRow(tr) {
        return tr.cells.length === 1 && tr.cells[0].colSpan > 1;
    }

    function sortTable(table) {
        const state = table._obSort;
        if (!state) return;
        Array.from(table.tBodies).forEach(function (tbody) {
            const all = Array.from(tbody.rows);
            const rows = all.filter(function (tr) { return !isPlaceholderRow(tr); });
            const rest = all.filter(isPlaceholderRow);
            const factor = state.dir === 'asc' ? 1 : -1;
            rows.sort(function (ra, rb) {
                return factor * compare(cellValue(ra, state.col), cellValue(rb, state.col));
            });
            rows.concat(rest).forEach(function (tr) { tbody.appendChild(tr); });
        });
        state.sig = signature(table);
    }

    function signature(table) {
        const body = table.tBodies[0];
        return body ? body.rows.length + ':' + (body.rows[0] ? body.rows[0]._obId || (body.rows[0]._obId = Math.random()) : '') : '';
    }

    function paintHeaders(table) {
        const state = table._obSort;
        table.querySelectorAll('thead th').forEach(function (th) {
            const btn = th.querySelector('.ob-sort-btn');
            if (!btn) return;
            const active = !!state && th.cellIndex === state.col;
            th.setAttribute('aria-sort', active ? (state.dir === 'asc' ? 'ascending' : 'descending') : 'none');
            btn.querySelector('.ob-sort-icon').className =
                SORT_ICON + (active ? (state.dir === 'asc' ? ICON_ASC : ICON_DESC) : ICON_NONE);
        });
    }

    function enhance(table) {
        if (table._obSortable || !table.tHead || table.tHead.rows.length !== 1) return;
        table._obSortable = true;
        Array.from(table.tHead.rows[0].cells).forEach(function (th) {
            if (th.colSpan > 1 || th.hasAttribute('data-no-sort') || !th.textContent.trim()) return;
            if (th.querySelector('.ob-sort-btn, input, button, select')) return;
            const btn = document.createElement('button');
            btn.type = 'button';
            btn.className = 'ob-sort-btn';
            while (th.firstChild) btn.appendChild(th.firstChild);
            const icon = document.createElement('i');
            icon.className = SORT_ICON + ICON_NONE;
            icon.setAttribute('aria-hidden', 'true');
            btn.appendChild(icon);
            th.appendChild(btn);
            th.setAttribute('aria-sort', 'none');
            btn.addEventListener('click', function () {
                const prev = table._obSort;
                const col = th.cellIndex;
                table._obSort = {
                    col: col,
                    dir: prev && prev.col === col && prev.dir === 'asc' ? 'desc' : 'asc'
                };
                paintHeaders(table);
                sortTable(table);
                refreshFilters(table);
            });
        });
    }

    function enhanceAll(root) {
        (root || document).querySelectorAll('table[data-ob-sortable]').forEach(enhance);
    }

    function containerOf(binding) {
        return resolve(binding.container);
    }

    function refreshFilters(node) {
        bindings.forEach(function (b) {
            const c = containerOf(b);
            if (c && c.contains(node)) b.apply();
        });
    }

    // Forget filters whose input left the page (re-rendered markup).
    function pruneBindings() {
        for (let i = bindings.length - 1; i >= 0; i--) {
            if (!bindings[i].input.isConnected) bindings.splice(i, 1);
        }
    }

    // ---- keep up with content that is rendered later ---------------------

    function handleMutations(records) {
        const touched = new Set();
        records.forEach(function (m) {
            m.addedNodes.forEach(function (n) {
                if (n.nodeType !== 1) return;
                if (n.matches && n.matches('table[data-ob-sortable]')) touched.add(n);
                if (n.querySelectorAll) n.querySelectorAll('table[data-ob-sortable]').forEach(function (t) { touched.add(t); });
            });
            const owner = m.target.closest ? m.target.closest('table[data-ob-sortable]') : null;
            if (owner) touched.add(owner);
        });
        touched.forEach(function (table) {
            enhance(table);
            const state = table._obSort;
            if (state && state.sig !== signature(table)) sortTable(table);
        });
        pruneBindings();
        bindDeclarative();
        bindings.forEach(function (b) {
            const c = containerOf(b);
            if (c && records.some(function (m) { return c.contains(m.target); })) b.apply();
        });
        observer.takeRecords();   // drop the records our own sorting just produced
    }

    function init() {
        enhanceAll();
        bindDeclarative();
        observer = new MutationObserver(handleMutations);
        observer.observe(document.body, { childList: true, subtree: true });
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }

    return { bind: bind, enhance: enhanceAll };
})();
