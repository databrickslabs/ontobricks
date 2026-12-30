/**
 * OntoBricks - query-type-groups.js
 * Entity-centric Explorer layout (#331): around each focus entity, neighbours
 * that share a direction, predicate and type fold into one `Type (N)` node.
 * No DOM here; query-sigmagraph.js draws the result.
 */

var ExplorerTypeGroups = (function () {
    'use strict';

    var MIN_GROUP_SIZE = 2;

    // '|' never appears unescaped in an IRI.
    function groupKey(focusId, direction, predicate, typeUri) {
        return [focusId, direction, predicate, typeUri].join('|');
    }

    // Index the expand payload's `type_counts` rows by group key.
    function buildCountIndex(typeCounts) {
        var index = {};
        (typeCounts || []).forEach(function (row) {
            index[groupKey(row.seed, row.direction, row.predicate, row.entity_type)] = row;
        });
        return index;
    }

    // A group collapses when it has MIN_GROUP_SIZE loaded members or when the
    // graph holds more members than are loaded. Members of the other groups,
    // and of expanded ones, become focus entities in turn, so the view unfolds
    // one level at a time. Returns null when no focus entity is loaded.
    function compute(nodes, links, focusIds, expandedKeys, counts) {
        var byId = {};
        nodes.forEach(function (n) { byId[n.id] = n; });

        var adjacency = {};
        links.forEach(function (l) {
            var s = typeof l.source === 'object' ? l.source.id : l.source;
            var t = typeof l.target === 'object' ? l.target.id : l.target;
            if (s === t || !byId[s] || !byId[t]) return;
            var pred = l.predicateUri || l.predicate;
            (adjacency[s] = adjacency[s] || []).push({ other: t, direction: 'out', predicate: pred, label: l.predicate });
            (adjacency[t] = adjacency[t] || []).push({ other: s, direction: 'in', predicate: pred, label: l.predicate });
        });

        var queue = focusIds.filter(function (id) { return byId[id]; });
        if (!queue.length) return null;
        var visible = new Set(queue);
        var placed = new Set(queue);
        var groups = {};
        var memberToKey = {};

        while (queue.length) {
            var focusId = queue.shift();
            var found = {};
            (adjacency[focusId] || []).forEach(function (edge) {
                if (placed.has(edge.other)) return;
                placed.add(edge.other);
                var node = byId[edge.other];
                var key = groupKey(focusId, edge.direction, edge.predicate, node.typeUri || node.type);
                found[key] = found[key] || {
                    key: key,
                    focusId: focusId,
                    direction: edge.direction,
                    predicateLabel: edge.label,
                    typeName: node.type || 'Unknown',
                    memberIds: []
                };
                found[key].memberIds.push(edge.other);
            });
            Object.keys(found).forEach(function (key) {
                var g = found[key];
                g.loaded = g.memberIds.length;
                g.trueCount = Math.max(counts[key] ? counts[key].count : 0, g.loaded);
                g.expanded = expandedKeys.has(key);
                if (!g.expanded && (g.loaded >= MIN_GROUP_SIZE || g.trueCount > g.loaded)) {
                    g.id = '__type__' + key;
                    groups[key] = g;
                    return;
                }
                if (g.expanded) groups[key] = g;
                g.memberIds.forEach(function (id) {
                    visible.add(id);
                    queue.push(id);
                    if (g.expanded) memberToKey[id] = key;
                });
            });
        }
        return { visible: visible, groups: groups, memberToKey: memberToKey };
    }

    function label(group) {
        return group.typeName + ' (' + group.trueCount + ')';
    }

    return { buildCountIndex: buildCountIndex, compute: compute, label: label };
})();
