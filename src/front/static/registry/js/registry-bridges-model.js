/**
 * OntoBricks - registry-bridges-model.js
 *
 * Pure model of the Home "Context ecosystem" canvas (no DOM, no d3).
 *
 * Input: the ``domains`` array of ``GET /settings/registry/bridges``. Each
 * entry has ``name``, ``base_uri``, ``bridges`` (cross-context links declared
 * on a class) and ``virtual_links`` (reference classes: the entity lives in
 * another context).
 *
 * Output ``{ domainGroups, entities, links }``:
 *   - ``domainGroups``: EVERY registry context (linked or not), each with the
 *     entity names drawn inside its bubble and its ``graphBackend`` (``lakebase``,
 *     ``databricks``, ``neo4j``, ``none``; empty for a context not in the registry). A link naming a context that is not
 *     in the registry (stale target) is kept, so no bridge is hidden: its target
 *     becomes a group flagged ``missing: true`` (drawn as "not in registry").
 *   - ``entities``: ``context::name`` -> { id, name, domain, emoji, virtual }.
 *   - ``links``: { kind: 'bridge' | 'virtual', sourceId, targetId,
 *     sourceDomain, targetDomain, label }. A virtual link runs from the
 *     referencing entity to the entity it points at in the owning context.
 *
 * The renderer lives in registry.js.
 */
(function () {
    'use strict';

    const DEFAULT_EMOJI = '📦';

    function buildGraphModel(domains) {
        const domainMap = {};
        const entityMap = {};
        const links = [];

        function addDomain(id, baseUri, graphBackend) {
            if (!domainMap[id]) {
                domainMap[id] = {
                    id: id, baseUri: baseUri || '', graphBackend: graphBackend || '',
                    entities: new Set(),
                };
            } else {
                if (baseUri && !domainMap[id].baseUri) domainMap[id].baseUri = baseUri;
                if (graphBackend && !domainMap[id].graphBackend) {
                    domainMap[id].graphBackend = graphBackend;
                }
            }
        }

        function addEntity(domain, name, emoji, isVirtual) {
            addDomain(domain, '');
            domainMap[domain].entities.add(name);
            const key = domain + '::' + name;
            let ent = entityMap[key];
            if (!ent) {
                ent = { id: key, name: name, domain: domain, emoji: DEFAULT_EMOJI, virtual: false };
                entityMap[key] = ent;
            }
            // The placeholder emoji of a link target never hides the real one.
            if (emoji && ent.emoji === DEFAULT_EMOJI) ent.emoji = emoji;
            if (isVirtual) ent.virtual = true;
            return key;
        }

        // Every context first: isolated ones are part of the ecosystem too.
        (domains || []).forEach(d => addDomain(d.name, d.base_uri, d.graph_backend));
        const registered = new Set(Object.keys(domainMap));

        (domains || []).forEach(d => {
            (d.bridges || []).forEach(b => {
                const target = b.target_domain;
                if (!target) return;
                const sourceId = addEntity(d.name, b.source_class, b.source_emoji, false);
                const targetId = addEntity(target, b.target_class_name, '', false);
                links.push({
                    kind: 'bridge',
                    sourceId: sourceId, targetId: targetId,
                    sourceDomain: d.name, targetDomain: target,
                    label: b.label || ''
                });
            });

            (d.virtual_links || []).forEach(v => {
                const source = v.source_domain;
                if (!source || source === d.name) return;
                const sourceId = addEntity(d.name, v.class, v.emoji, true);
                const targetId = addEntity(source, v.source_class_name || v.class, '', false);
                links.push({
                    kind: 'virtual',
                    sourceId: sourceId, targetId: targetId,
                    sourceDomain: d.name, targetDomain: source,
                    label: ''
                });
            });
        });

        const domainGroups = Object.values(domainMap)
            .map(d => ({ ...d, entities: Array.from(d.entities), missing: !registered.has(d.id) }));

        return { domainGroups: domainGroups, entities: entityMap, links: links };
    }

    window.RegistryBridgesModel = { buildGraphModel: buildGraphModel };
})();
