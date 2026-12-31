/**
 * OntoBricks - ontology-term-picker.js
 * OntologyTermPicker: search the classes and relationships already in the current
 * ontology (local, linked or copied from another context, imported vocabularies)
 * by label, local name, IRI or prefix:localName, and hand the chosen term back
 * with its original IRI. Used by Studio "Add Entity" and "Add Relationship".
 *
 * Reusing a term never mints a new IRI: the caller either points at the existing
 * item or creates one carrying the term's IRI. A relationship is bound to a single
 * source/target pair; binding it to a second pair (issue #286) is refused here.
 */
(function () {
    'use strict';

    const DEFAULT_LIMIT = 20;
    const BUILTIN_PREFIXES = {
        owl: 'http://www.w3.org/2002/07/owl#',
        rdf: 'http://www.w3.org/1999/02/22-rdf-syntax-ns#',
        rdfs: 'http://www.w3.org/2000/01/rdf-schema#',
        xsd: 'http://www.w3.org/2001/XMLSchema#',
        skos: 'http://www.w3.org/2004/02/skos/core#',
        dcterms: 'http://purl.org/dc/terms/',
        prov: 'http://www.w3.org/ns/prov#',
        foaf: 'http://xmlns.com/foaf/0.1/',
        schema: 'https://schema.org/',
    };
    const KIND_LABELS = { class: 'Entity', relationship: 'Relationship' };

    // ------------------------------------------------------------------
    // Pure helpers (exercised by tests/units/front/test_term_picker_ui.py)
    // ------------------------------------------------------------------

    // Imported configs may carry non-string labels (numbers, language maps): never trust the type.
    function textOf(value) {
        return typeof value === 'string' ? value : '';
    }

    function localNameOf(iri) {
        const value = String(iri || '');
        const idx = Math.max(value.lastIndexOf('#'), value.lastIndexOf('/'));
        return idx >= 0 ? value.slice(idx + 1) : value;
    }

    // Mirrors ClassModel.ensure_uris: a term saved without a URI gets <base><name>.
    function baseNamespace(config) {
        const base = String((config && config.base_uri) || '');
        if (!base) return '';
        return base.endsWith('#') || base.endsWith('/') ? base : `${base}#`;
    }

    function prefixMap(config) {
        const map = Object.assign({}, BUILTIN_PREFIXES, (config && config.prefixes) || {});
        const base = baseNamespace(config);
        if (base && !Object.values(map).includes(base)) map[''] = base;
        return map;
    }

    // The longest bound namespace wins; the remainder must be a plain local name.
    function curieOf(iri, prefixes) {
        let best = null;
        Object.entries(prefixes || {}).forEach(([prefix, ns]) => {
            if (!ns || !iri.startsWith(ns) || iri.length === ns.length) return;
            const rest = iri.slice(ns.length);
            if (/[#/]/.test(rest)) return;
            if (!best || ns.length > best.ns.length) best = { prefix, ns, rest };
        });
        return best ? `${best.prefix}:${best.rest}` : '';
    }

    function isObjectProperty(prop) {
        const type = prop && prop.type;
        return !type || type === 'ObjectProperty' || type === 'owl:ObjectProperty';
    }

    function sourceOf(item, iri, base) {
        const domain = item && item.importedFrom && item.importedFrom.domain;
        if (domain) return { type: 'context', label: domain };
        if (base && iri.startsWith(base)) return { type: 'local', label: 'This context' };
        return { type: 'external', label: 'Imported vocabulary' };
    }

    function markAmbiguous(entries) {
        const groups = new Map();
        entries.forEach(e => {
            [e.label, e.localName].forEach(text => {
                const key = `${e.kind}|${String(text || '').toLowerCase()}`;
                if (!groups.has(key)) groups.set(key, new Set());
                groups.get(key).add(e.iri);
            });
        });
        entries.forEach(e => {
            e.ambiguous = [e.label, e.localName].some(text =>
                groups.get(`${e.kind}|${String(text || '').toLowerCase()}`).size > 1);
        });
    }

    /**
     * One entry per distinct IRI. Classes and relationships come from the config;
     * a parent class referenced only by IRI (e.g. an imported vocabulary's
     * superclass) is listed too, with existing=false. The first item holding an
     * IRI wins; later ones only bump its duplicates counter.
     */
    function buildIndex(config) {
        const cfg = config || {};
        const base = baseNamespace(cfg);
        const prefixes = prefixMap(cfg);
        const entries = [];
        const byIri = new Map();

        function add(kind, item, fields) {
            const iri = String(fields.iri || '');
            if (!iri) return;
            const seen = byIri.get(iri);
            if (seen) {
                if (fields.existing && seen.existing) seen.duplicates += 1;
                if (fields.referencedBy) seen.referencedBy.push(...fields.referencedBy);
                return;
            }
            const localName = textOf(fields.localName) || localNameOf(iri);
            const name = textOf(fields.name) || localName;
            const entry = {
                kind,
                iri,
                localName,
                name,
                label: textOf(fields.label) || name,
                curie: curieOf(iri, prefixes),
                source: sourceOf(item, iri, base),
                existing: Boolean(fields.existing),
                referencedBy: fields.referencedBy || [],
                duplicates: 0,
                domain: fields.domain || '',
                range: fields.range || '',
                item: item || null,
            };
            byIri.set(iri, entry);
            entries.push(entry);
        }

        const classes = cfg.classes || [];
        classes.forEach(c => {
            const name = c.name || c.localName || '';
            add('class', c, {
                iri: c.uri || (name && base ? base + name : ''),
                name,
                localName: c.localName || name,
                label: c.label,
                existing: true,
            });
        });
        (cfg.properties || []).filter(isObjectProperty).forEach(p => {
            const name = p.name || p.localName || '';
            add('relationship', p, {
                iri: p.uri || (name && base ? base + name : ''),
                name,
                localName: p.localName || name,
                label: p.label,
                domain: p.domain,
                range: p.range,
                existing: true,
            });
        });
        classes.forEach(c => {
            if (c.parent_uri) add('class', null, { iri: c.parent_uri, referencedBy: [c.name] });
        });

        markAmbiguous(entries);
        return { entries, prefixes };
    }

    function matchScore(entry, q) {
        const label = entry.label.toLowerCase();
        const local = entry.localName.toLowerCase();
        const name = entry.name.toLowerCase();
        const curie = entry.curie.toLowerCase();
        const iri = entry.iri.toLowerCase();
        if ([label, local, name, curie, iri].includes(q)) return 0;
        if (label.startsWith(q) || local.startsWith(q) || name.startsWith(q)) return 1;
        if (curie && curie.startsWith(q)) return 2;
        if (label.includes(q) || local.includes(q) || name.includes(q)) return 3;
        if (iri.includes(q) || curie.includes(q)) return 4;
        return null;
    }

    /** Ranked matches: exact > prefix of label/local name > CURIE prefix > substring > IRI. */
    function search(index, query, options) {
        const q = String(query || '').trim().toLowerCase();
        if (!q || !index) return [];
        const opts = options || {};
        const kinds = opts.kinds ? new Set(opts.kinds) : null;
        const limit = opts.limit || DEFAULT_LIMIT;
        return index.entries
            .filter(e => !kinds || kinds.has(e.kind))
            .map(e => ({ entry: e, score: matchScore(e, q) }))
            .filter(r => r.score !== null)
            .sort((a, b) => a.score - b.score
                || Number(b.entry.existing) - Number(a.entry.existing)
                || a.entry.label.localeCompare(b.entry.label)
                || a.entry.iri.localeCompare(b.entry.iri))
            .slice(0, limit)
            .map(r => r.entry);
    }

    /**
     * What reusing a class term means for Add Entity:
     * 'existing'   the class is already an entity here: point at it, never duplicate it;
     * 'create'     only referenced by IRI: create the entity carrying that IRI;
     * 'name-taken' a local entity already uses its local name, so the IRI cannot be kept.
     */
    function classReuse(entry, config) {
        if (entry.existing) return 'existing';
        const taken = ((config && config.classes) || [])
            .some(c => String(c.name || '').toLowerCase() === entry.localName.toLowerCase());
        return taken ? 'name-taken' : 'create';
    }

    /**
     * Whether an existing relationship may serve source -> target:
     * 'bind'     unbound (or bound on matching sides only): set the missing sides in place;
     * 'exists'   it already links this exact pair;
     * 'conflict' it is bound to another pair. Reusing one relationship across several
     *            pairs is issue #286 and is not done here.
     */
    function relationshipReuse(prop, domain, range) {
        const d = (prop && prop.domain) || '';
        const r = (prop && prop.range) || '';
        if (d === domain && r === range) return 'exists';
        if ((!d || d === domain) && (!r || r === range)) return 'bind';
        return 'conflict';
    }

    // ------------------------------------------------------------------
    // Search box widget
    // ------------------------------------------------------------------

    function esc(text) {
        if (typeof escapeHtml === 'function') return escapeHtml(text);
        return String(text === null || text === undefined ? '' : text)
            .replace(/[&<>"']/g, ch => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]));
    }

    function currentConfig() {
        return (typeof OntologyState !== 'undefined' && OntologyState.config) || null;
    }

    function ontologyReady() {
        return typeof OntologyState === 'undefined' || OntologyState.loaded !== false;
    }

    function sourceBadge(entry) {
        if (!entry.existing) return '<span class="badge text-bg-light border">Not an entity yet</span>';
        return `<span class="badge text-bg-light border">${esc(entry.source.label)}</span>`;
    }

    function entryRow(entry, i, active) {
        const curie = entry.curie ? `<span class="term-picker-meta" data-i18n-skip>${esc(entry.curie)}</span>` : '';
        const ambiguous = entry.ambiguous
            ? '<span class="small text-warning-emphasis"><i class="bi bi-exclamation-triangle me-1"></i>Same name as another term: check the IRI</span>'
            : '';
        const endpoints = entry.kind === 'relationship' && (entry.domain || entry.range)
            ? `<span class="small term-picker-meta" data-i18n-skip>${esc(entry.domain || '?')} → ${esc(entry.range || '?')}</span>`
            : '';
        return `
            <button type="button" class="list-group-item list-group-item-action term-picker-option${active ? ' active' : ''}"
                    role="option" id="__ID__-opt-${i}" data-term-option="${i}" aria-selected="${active}">
                <span class="d-flex align-items-center gap-2 flex-wrap">
                    <strong data-i18n-skip>${esc(entry.label)}</strong>
                    <span class="badge text-bg-secondary">${KIND_LABELS[entry.kind] || entry.kind}</span>
                    ${sourceBadge(entry)} ${curie} ${endpoints}
                </span>
                <code class="d-block small text-break term-picker-iri">${esc(entry.iri)}</code>
                ${ambiguous}
            </button>`;
    }

    /**
     * Attach the picker to a search input. options.kinds limits the term kinds,
     * options.onSelect(entry) receives the chosen term. Returns { clear, close }.
     */
    function attach(input, options) {
        const opts = options || {};
        const menuId = `${input.id}Menu`;
        const menu = document.createElement('div');
        menu.id = menuId;
        menu.className = 'list-group term-picker-menu d-none';
        menu.setAttribute('role', 'listbox');
        input.insertAdjacentElement('afterend', menu);
        input.parentElement.classList.add('term-picker');
        input.setAttribute('role', 'combobox');
        input.setAttribute('aria-autocomplete', 'list');
        input.setAttribute('aria-controls', menuId);
        input.setAttribute('aria-expanded', 'false');

        const view = { index: null, results: [], active: -1 };

        function open(html) {
            menu.innerHTML = html;
            menu.classList.remove('d-none');
            input.setAttribute('aria-expanded', 'true');
        }

        function close() {
            menu.classList.add('d-none');
            menu.innerHTML = '';
            view.results = [];
            view.active = -1;
            input.setAttribute('aria-expanded', 'false');
            input.removeAttribute('aria-activedescendant');
        }

        function message(html) {
            open(`<div class="list-group-item small text-muted term-picker-message">${html}</div>`);
        }

        function render() {
            const query = input.value.trim();
            if (!query) { close(); return; }
            if (!ontologyReady()) {
                message('<span class="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>Loading ontology terms…');
                if (typeof window.waitForOntologyLoaded === 'function') {
                    window.waitForOntologyLoaded().then(() => { view.index = null; render(); });
                }
                return;
            }
            try {
                if (!view.index) view.index = buildIndex(currentConfig());
                view.results = search(view.index, query, { kinds: opts.kinds });
            } catch (err) {
                message(`<span class="text-danger">Could not read the ontology terms: ${esc(err.message)}</span>`);
                return;
            }
            if (!view.results.length) {
                message(`No existing term matches “${esc(query)}”.`);
                return;
            }
            view.active = Math.min(Math.max(view.active, 0), view.results.length - 1);
            open(view.results.map((e, i) => entryRow(e, i, i === view.active))
                .join('').replace(/__ID__/g, esc(input.id)));
            input.setAttribute('aria-activedescendant', `${input.id}-opt-${view.active}`);
        }

        function choose(i) {
            const entry = view.results[i];
            if (!entry) return;
            close();
            if (typeof opts.onSelect === 'function') opts.onSelect(entry);
        }

        input.addEventListener('focus', () => { view.index = null; });
        input.addEventListener('input', () => { view.active = 0; render(); });
        input.addEventListener('keydown', e => {
            const isOpen = !menu.classList.contains('d-none');
            if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                if (!view.results.length) return;
                e.preventDefault();
                const step = e.key === 'ArrowDown' ? 1 : -1;
                view.active = (view.active + step + view.results.length) % view.results.length;
                render();
            } else if (e.key === 'Enter') {
                // Never let Enter fall through to the dialog's own submit handler.
                e.preventDefault();
                e.stopPropagation();
                if (view.results.length) choose(view.active);
            } else if (e.key === 'Escape' && isOpen) {
                e.stopPropagation();
                close();
            }
        });
        input.addEventListener('blur', () => setTimeout(close, 150));
        // Keep the focus in the input while clicking an option.
        menu.addEventListener('mousedown', e => e.preventDefault());
        menu.addEventListener('click', e => {
            const btn = e.target.closest('[data-term-option]');
            if (btn) choose(Number(btn.dataset.termOption));
        });

        return {
            close,
            clear() { input.value = ''; close(); },
        };
    }

    window.OntologyTermPicker = {
        localNameOf, curieOf, prefixMap, buildIndex, search, classReuse, relationshipReuse, attach,
    };
})();
