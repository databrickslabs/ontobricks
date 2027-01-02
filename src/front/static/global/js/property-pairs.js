/**
 * OntoBricks - property-pairs.js
 * PropertyPairs: a relationship reused between several source/target pairs (#286).
 *
 * Such a relationship carries `usages`, a list of {domain, range} whose first
 * entry equals its own domain/range. Mirrors back/core/w3c/PropertyUsages.py.
 *
 * Mapping screens find a relationship and its mapping by URI. There, sync()
 * turns every pair into its own row, and gives the pairs after the first one a
 * page-only URI (`<uri>||<source>||<target>`) on both the row and its mapping.
 * toServer() / plainUri() put the real URI back before anything is sent.
 */
(function () {
    'use strict';

    const SEP = '||';

    const samePair = (a, b) => a.domain === b.domain && a.range === b.range;

    /** Distinct pairs of a relationship, its own domain/range first. */
    function of(prop) {
        const rest = Array.isArray(prop.usages) ? prop.usages.slice(1) : [];
        const pairs = [];
        [prop, ...rest].forEach(p => {
            const pair = { domain: p.domain || '', range: p.range || '' };
            if ((pair.domain || pair.range) && !pairs.some(q => samePair(q, pair))) pairs.push(pair);
        });
        return pairs;
    }

    /** Store pairs on prop; `usages` only exists from two pairs up. */
    function set(prop, pairs) {
        const distinct = pairs.filter((p, i) => pairs.findIndex(q => samePair(p, q)) === i);
        const first = distinct[0] || { domain: '', range: '' };
        prop.domain = first.domain;
        prop.range = first.range;
        if (distinct.length > 1) prop.usages = distinct;
        else delete prop.usages;
    }

    function add(prop, domain, range) {
        set(prop, [...of(prop), { domain, range }]);
    }

    function renameClass(prop, oldName, newName) {
        const swap = name => (name === oldName ? newName : name);
        set(prop, of(prop).map(p => ({ domain: swap(p.domain), range: swap(p.range) })));
    }

    /** The relationships left once the classes of a Set are deleted. */
    function withoutClasses(properties, names) {
        return (properties || []).filter(prop => {
            const pairs = of(prop);
            const kept = pairs.filter(p => !names.has(p.domain) && !names.has(p.range));
            if (kept.length === pairs.length) return true;
            if (kept.length) set(prop, kept);
            return kept.length > 0;
        });
    }

    /** One single-pair row per pair; a single-pair relationship is passed through. */
    function expand(properties) {
        return (properties || []).flatMap(prop => {
            if (!Array.isArray(prop.usages) || prop.usages.length < 2) return [prop];
            const { usages, ...base } = prop;
            return of(prop).map(pair => ({ ...base, ...pair, reused: true }));
        });
    }

    /** "Document → Person, Dataset → Agent", in the direction the triple is written. */
    function describe(prop) {
        return of(prop).map(p => (prop.direction === 'reverse'
            ? `${p.range || '?'} → ${p.domain || '?'}`
            : `${p.domain || '?'} → ${p.range || '?'}`)).join(', ');
    }

    const plainUri = uri => String(uri || '').split(SEP)[0];
    const isExtra = uri => String(uri || '').includes(SEP);

    function classOf(ontology, name) {
        return ((ontology && ontology.classes) || [])
            .find(c => c.name === name || c.localName === name || c.uri === name) || {};
    }

    /** Prepare state.loadedOntology and state.config after a load. Idempotent. */
    function sync(state) {
        const ontology = state && state.loadedOntology;
        const config = state && state.config;
        if (!ontology || !Array.isArray(ontology.properties)) return;

        const seen = new Set();
        ontology.properties = expand(ontology.properties).map(row => {
            if (!row.reused || isExtra(row.uri)) return row;
            if (!seen.has(row.uri)) { seen.add(row.uri); return row; }
            return { ...row, uri: [row.uri, row.domain, row.range].join(SEP) };
        });

        const extras = new Map();
        ontology.properties.filter(row => isExtra(row.uri)).forEach(row => {
            const key = [plainUri(row.uri), classOf(ontology, row.domain).uri, classOf(ontology, row.range).uri];
            extras.set(key.join(SEP), row.uri);
        });
        if (!config || !Array.isArray(config.relationships)) return;
        const byUri = new Map();
        config.relationships.forEach(m => {
            const key = [m.property, m.source_class, m.target_class].join(SEP);
            if (extras.has(key)) m.property = extras.get(key);
            if (m.property) byUri.set(m.property, m);
        });
        config.relationships = Array.from(byUri.values());
    }

    /** A mapping as the server stores it: real URI, and the classes of its pair. */
    function toServer(mapping, ontology) {
        const row = ((ontology && ontology.properties) || []).find(p => p.uri === mapping.property);
        const plain = { ...mapping, property: plainUri(mapping.property) };
        if (!row || !row.reused) return plain;
        const source = classOf(ontology, row.domain);
        const target = classOf(ontology, row.range);
        return Object.assign(plain, {
            source_class: source.uri || '',
            source_class_label: source.label || source.name || '',
            target_class: target.uri || '',
            target_class_label: target.label || target.name || '',
        });
    }

    /** state.config ready for POST /mapping/save. */
    function configToServer(state) {
        const config = state.config || {};
        return {
            ...config,
            relationships: (config.relationships || []).map(m => toServer(m, state.loadedOntology)),
        };
    }

    window.PropertyPairs = {
        of, set, add, renameClass, withoutClasses, expand, describe,
        plainUri, isExtra, sync, toServer, configToServer,
    };
})();
