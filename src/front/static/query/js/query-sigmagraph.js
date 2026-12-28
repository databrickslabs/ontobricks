/**
 * OntoBricks - query-sigmagraph.js
 * Sigma.js + Graphology graph view for the Knowledge Graph section.
 * Reuses the same data (lastQueryResults / d3NodesData / d3LinksData) built by query.js.
 */

// Resize handle for sigma.js details panel
document.addEventListener('DOMContentLoaded', function () {
    (function () {
        var handle = document.getElementById('sgResizeHandle');
        var panel = document.getElementById('sgDetailsPanel');
        var layout = document.getElementById('sgLayout');
        if (!handle || !panel || !layout) return;
        var resizing = false, startX, startW;
        handle.addEventListener('mousedown', function (e) {
            resizing = true; startX = e.clientX; startW = panel.offsetWidth;
            handle.classList.add('active');
            document.body.style.cursor = 'col-resize';
            document.body.style.userSelect = 'none';
            e.preventDefault();
        });
        document.addEventListener('mousemove', function (e) {
            if (!resizing) return;
            panel.style.width = Math.max(200, Math.min(600, startW + (startX - e.clientX))) + 'px';
        });
        document.addEventListener('mouseup', function () {
            if (resizing) { resizing = false; handle.classList.remove('active'); document.body.style.cursor = ''; document.body.style.userSelect = ''; }
        });
    })();
});

var SigmaGraph = (function () {
    var _renderer = null;
    var _graph = null;
    var _hoveredNode = null;
    var _selectedNode = null;
    // Search response-time readout. The stopwatch pauses immediately before
    // the seed modal opens and resumes only after an Explore action closes it,
    // excluding all time spent choosing an entity. `_searchTimerPending` gates
    // updates to search-driven renders only (not filter/group toggles).
    var _searchTimerPending = false;
    var _searchTimerRunning = false;
    var _searchElapsedMs = 0;
    var _searchSegmentStart = 0;
    var _searchTiming = {
        previewMs: null,
        expansionMs: null,
        displayMs: null,
        totalMs: null
    };

    function _searchTimerStart() {
        _searchElapsedMs = 0;
        _searchSegmentStart = performance.now();
        _searchTimerRunning = true;
        _searchTimerPending = true;
    }
    function _searchTimerPause() {
        if (_searchTimerRunning) {
            _searchElapsedMs += performance.now() - _searchSegmentStart;
            _searchTimerRunning = false;
        }
    }
    function _searchTimerResume() {
        if (_searchTimerPending && !_searchTimerRunning) {
            _searchSegmentStart = performance.now();
            _searchTimerRunning = true;
        }
    }
    function _searchTimerStop() {
        if (_searchTimerRunning) {
            _searchElapsedMs += performance.now() - _searchSegmentStart;
            _searchTimerRunning = false;
        }
        return _searchElapsedMs;
    }
    function _resetSearchTiming() {
        _searchTiming = {
            previewMs: null,
            expansionMs: null,
            displayMs: null,
            totalMs: null
        };
        _setSearchTimingExpanded(false);
        var timingButton = document.getElementById('sgSearchTiming');
        if (timingButton) timingButton.hidden = true;
    }
    var _visibleTypes = new Set();
    var _visibleEdgeTypes = new Set();
    var _searchMatched = null;   // null = no search active; Set of directly matched node IDs
    var _searchNeighbors = null; // Set of neighbor node IDs of matched nodes
    var _pathHighlightNodes = null; // null = no path highlight; Set of node IDs on shortest path(s)
    var _pathHighlightEdges = null; // Set of undirected edge keys (nodeA\0nodeB)
    var _highlightedSeeds = null; // Set of node IDs to visually emphasize (ring effect)
    var _pendingHighlightTerm = null; // term to auto-highlight after next filter execution
    var _graphFilterActive = false;
    var _lastExpandedSeedUris = null;
    var _initialized = false;
    var _cachedStats = null;
    var _libsRequested = false;
    var _pendingFocusLoad = false;

    // --- Group expand/collapse state ---
    var _groupsDefs = [];          // group definitions from /dtwin/groups
    var _collapsedGroups = new Set(); // group names currently collapsed
    var _groupMemberMap = {};      // entityType → group name (for quick lookup)
    var _groupsLoaded = false;
    var _expandedInstanceMembers = new Set(); // node IDs individually expanded from a super-node

    // Entity-centric view (#331), laid out by query-type-groups.js
    var _typeGroupMode = true;            // false: View → Show all instances
    var _typeGroupFocusIds = [];
    var _typeGroupCounts = {};            // group key → type_counts row + offset of the next page
    var _expandedTypeGroups = new Set();
    var _typeGroupLayout = null;
    var _perTypeCap = 0;                  // per_type_cap of the last expand

    // --- Data cluster state ---
    var _clusterAssignments = null;  // node ID → cluster integer, or null
    var _clusterCount = 0;
    var _clusterColorByActive = false;
    var _showQualityRings = true;  // SHACL facet ring on checked nodes
    var _collapsedClusters = new Set();
    var _clusterCollapseActive = false;

    // --- Graph metrics state ---
    var _nodeMetrics = {};       // node URI → { degree, pagerank, betweenness, closeness, clustering }
    var _metricMode = null;      // active metric key, or null
    var _metricStatsData = null; // aggregate MetricsStats from last compute

    // --- Last right-click anchor for contextual info bubbles ---
    var _lastNodeMenuX = null;
    var _lastNodeMenuY = null;
    var _infoBubbleTimer = null;

    function _clearExpandedForGroup(groupName) {
        if (_expandedInstanceMembers.size === 0) return;
        var nodes = (typeof d3NodesData !== 'undefined' && d3NodesData) ? d3NodesData : [];
        var nodeTypeMap = {};
        nodes.forEach(function (n) { if (n && n.id) nodeTypeMap[n.id] = n.type || ''; });
        var toRemove = [];
        _expandedInstanceMembers.forEach(function (nid) {
            var nType = nodeTypeMap[nid] || '';
            if (_groupMemberMap[nType] === groupName) toRemove.push(nid);
        });
        toRemove.forEach(function (nid) { _expandedInstanceMembers.delete(nid); });
    }

    function _perTypeCapValue() {
        var cap = parseInt(document.getElementById('sgPerTypeCap')?.value, 10);
        return isNaN(cap) ? 20 : cap;
    }

    function _resetTypeGroups(focusIds, data) {
        _typeGroupFocusIds = focusIds.slice();
        _expandedTypeGroups = new Set();
        _typeGroupLayout = null;
        _perTypeCap = (data && data.per_type_cap) || 0;
        _typeGroupCounts = ExplorerTypeGroups.buildCountIndex(data && data.type_counts);
        Object.values(_typeGroupCounts).forEach(function (row) {
            row.offset = Math.min(row.count, _perTypeCap);
        });
    }

    var _perTypeDefaultLoaded = false;
    function _loadPerTypeCapDefault() {
        var sel = document.getElementById('sgPerTypeCap');
        if (_perTypeDefaultLoaded || !sel) return;
        _perTypeDefaultLoaded = true;
        fetch('/settings/explorer-per-type-cap', { credentials: 'same-origin' })
            .then(function (resp) { return resp.ok ? resp.json() : null; })
            .then(function (data) {
                if (!data || typeof data.explorer_per_type_cap !== 'number') return;
                var value = String(data.explorer_per_type_cap);
                if (!sel.querySelector('option[value="' + value + '"]')) sel.add(new Option(value + ' / type', value));
                sel.value = value;
            })
            .catch(function () {});
    }

    var _GRAPH_LIB_URLS = [
        'https://d3js.org/d3.v7.min.js',
        'https://cdnjs.cloudflare.com/ajax/libs/graphology/0.26.0/graphology.umd.min.js',
        'https://cdn.jsdelivr.net/npm/graphology-library@0.8.0/dist/graphology-library.min.js',
        'https://cdnjs.cloudflare.com/ajax/libs/sigma.js/3.0.2/sigma.min.js'
    ];

    function _loadGraphLibs() {
        if (_libsRequested) return;
        _libsRequested = true;
        _GRAPH_LIB_URLS.forEach(function (src) {
            var s = document.createElement('script');
            s.src = src;
            document.head.appendChild(s);
        });
    }

    function _waitForGraphLibs(maxMs) {
        return new Promise(function (resolve) {
            if (typeof Sigma !== 'undefined' && typeof graphology !== 'undefined') { resolve(true); return; }
            var t0 = Date.now();
            var iv = setInterval(function () {
                if (typeof Sigma !== 'undefined' && typeof graphology !== 'undefined') { clearInterval(iv); resolve(true); }
                else if (Date.now() - t0 > maxMs) { clearInterval(iv); resolve(false); }
            }, 80);
        });
    }

    var _simulationSelectLoading = false;
    var _chosenSimulationId = 'live:inferred';
    var LIVE_INFERRED = 'live:inferred';
    var LIVE_ASSERTED = 'live';

    function _urlSimulationId() {
        try {
            return new URLSearchParams(window.location.search || '').get('simulation') || '';
        } catch (_) {
            return '';
        }
    }

    function _graphSourceFromSelect() {
        if (typeof KgGraphSource !== 'undefined') return KgGraphSource.current();
        var sel = document.getElementById('sgSimulationSelect');
        var raw = (sel && sel.value) ? String(sel.value) : LIVE_INFERRED;
        if (raw === LIVE_INFERRED) return { value: LIVE_INFERRED, simulationId: '', includeInferred: true };
        if (raw === LIVE_ASSERTED || raw === '') {
            return { value: LIVE_ASSERTED, simulationId: '', includeInferred: false };
        }
        var sid = raw.replace(/:asserted$/, '');
        return { value: sid, simulationId: sid, includeInferred: true };
    }

    function _graphSourceKey() {
        var source = _graphSourceFromSelect();
        return source.value || (source.simulationId
            ? source.simulationId
            : (source.includeInferred ? LIVE_INFERRED : LIVE_ASSERTED));
    }

    function _selectedSimulationId() {
        return _graphSourceFromSelect().simulationId;
    }

    function _includeInferred() {
        return _graphSourceFromSelect().includeInferred;
    }

    function _rememberSimulationChoice(id) {
        _chosenSimulationId = id || LIVE_INFERRED;
    }

    function _withGraphSource(body) {
        var source = _graphSourceFromSelect();
        body.include_inferred = source.includeInferred;
        if (source.simulationId) body.simulation_id = source.simulationId;
        return body;
    }

    function _applySimulationChrome() {
        var source = _graphSourceFromSelect();
        var sel = document.getElementById('sgSimulationSelect');
        var banner = document.getElementById('sgSimulationBanner');
        var label = document.getElementById('sgSimulationBannerLabel');
        if (banner) banner.classList.toggle('d-none', !source.simulationId);
        if (label && sel) {
            var opt = sel.options[sel.selectedIndex];
            label.textContent = opt ? opt.textContent : '';
        }
    }

    function _liveGraphOptions() {
        return '<option value="' + LIVE_INFERRED + '">Overridden Graph</option>'
            + '<option value="' + LIVE_ASSERTED + '">Original Graph</option>';
    }

    function _sandboxGraphOptions(sim) {
        return '<option value="' + _esc(sim.id) + '">' + _esc(sim.label || sim.id) + '</option>';
    }

    function _resolveGraphChoice(wanted, previous, ready) {
        var ids = {};
        ready.forEach(function (s) { ids[s.id] = true; });
        function normalize(value) {
            if (!value) return '';
            if (value === LIVE_INFERRED || value === LIVE_ASSERTED) return value;
            return value.replace(/:asserted$/, '');
        }
        function available(value) {
            if (!value) return false;
            if (value === LIVE_INFERRED || value === LIVE_ASSERTED) return true;
            return !!ids[value];
        }
        wanted = normalize(wanted);
        previous = normalize(previous);
        if (available(wanted)) return wanted;
        if (available(previous)) return previous;
        return LIVE_INFERRED;
    }

    async function _loadSimulationSelect(opts) {
        opts = opts || {};
        if (typeof KgGraphSource !== 'undefined') {
            _simulationSelectLoading = true;
            try {
                await KgGraphSource.populate({ simulationId: opts.simulationId, forceDefault: opts.forceDefault });
                var src = KgGraphSource.current();
                _rememberSimulationChoice(src.value || LIVE_INFERRED);
            } catch (err) {
                console.warn('[SigmaGraph] could not load simulations', err);
            } finally {
                _simulationSelectLoading = false;
                _applySimulationChrome();
            }
            return;
        }
        var sel = document.getElementById('sgSimulationSelect');
        if (!sel) return;
        var previous = sel.value || _chosenSimulationId;
        var wanted = opts.simulationId
            || (opts.forceDefault ? LIVE_INFERRED : (_urlSimulationId() || _chosenSimulationId));
        try {
            var resp = await fetch('/simulation/list', { credentials: 'same-origin' });
            var data = await resp.json();
            var rows = (data && data.simulations) || [];
            var ready = rows.filter(function (s) { return s && s.status === 'ready' && s.id; });
            var html = _liveGraphOptions();
            ready.forEach(function (s) { html += _sandboxGraphOptions(s); });
            _simulationSelectLoading = true;
            sel.innerHTML = html;
            sel.value = _resolveGraphChoice(wanted, previous, ready);
            _rememberSimulationChoice(sel.value);
        } catch (err) {
            console.warn('[SigmaGraph] could not load simulations', err);
        } finally {
            _simulationSelectLoading = false;
            _applySimulationChrome();
        }
    }

    async function _retargetCurrentView() {
        _showGraphLoading('Loading graph data…');
        try {
            if (_graphFilterActive && _lastExpandedSeedUris && _lastExpandedSeedUris.length) {
                await _expandAndRenderGraph(_lastExpandedSeedUris);
            } else if (_hasData() && typeof loadTripleStore === 'function') {
                await loadTripleStore({ silent: true, navigate: false });
            } else {
                _showEmptyState();
            }
        } catch (error) {
            if (typeof showNotification === 'function') {
                showNotification('Graph refresh failed: ' + error.message, 'error');
            }
        } finally {
            _hideGraphLoading();
        }
    }

    async function _onSimulationChange() {
        if (_simulationSelectLoading) return;
        if (typeof KgGraphSource !== 'undefined' && KgGraphSource.isLoading()) return;
        var sel = document.getElementById('sgSimulationSelect');
        _rememberSimulationChoice(sel ? sel.value : LIVE_INFERRED);
        if (typeof KgGraphSource !== 'undefined') {
            _rememberSimulationChoice(KgGraphSource.current().value || LIVE_INFERRED);
        }
        _applySimulationChrome();
        await _retargetCurrentView();
    }

    var TYPE_COLORS = [
        '#FF3621', '#6366F1', '#4ECDC4', '#F59E0B', '#EC4899',
        '#10B981', '#8B5CF6', '#F97316', '#06B6D4', '#EF4444',
        '#84CC16', '#14B8A6', '#A855F7', '#E11D48', '#0EA5E9'
    ];
    var _typeColorMap = {};

    function _colorForType(type) {
        if (!type) return '#6c757d';
        if (_typeColorMap[type]) return _typeColorMap[type];
        var idx = Object.keys(_typeColorMap).length % TYPE_COLORS.length;
        _typeColorMap[type] = TYPE_COLORS[idx];
        return _typeColorMap[type];
    }

    function _iconForType(type) {
        if (typeof getEntityIconByType === 'function') return getEntityIconByType(type);
        if (typeof taxonomyIcons !== 'undefined' && type) {
            var t = type.toLowerCase();
            if (taxonomyIcons[t]) return taxonomyIcons[t];
            var local = _extractLocalName(type).toLowerCase();
            if (taxonomyIcons[local]) return taxonomyIcons[local];
        }
        return '📦';
    }

    function _extractLocalName(uri) { return extractLocalName(uri); }

    // -----------------------------------------------------------
    // Group helpers
    // -----------------------------------------------------------
    function _loadGroups() {
        return fetch('/dtwin/groups')
            .then(function (r) { return r.json(); })
            .then(function (data) {
                if (!data.success) return;
                _groupsDefs = data.groups || [];
                _groupMemberMap = {};
                _groupsDefs.forEach(function (g) {
                    (g.memberUris || []).forEach(function (uri) { _groupMemberMap[uri] = g.name; });
                    (g.members || []).forEach(function (m) { _groupMemberMap[m] = g.name; });
                });
                _groupsLoaded = true;
                _populateGroupsPanel();
            })
            .catch(function (err) { console.warn('[SigmaGraph] groups load error:', err); });
    }

    function _nodeGroupName(nodeData) {
        if (!nodeData) return null;
        var id = nodeData.id || '';
        var type = nodeData.type || nodeData.entityType || '';
        return _groupMemberMap[id] || _groupMemberMap[type] || _groupMemberMap[_extractLocalName(id)] || _groupMemberMap[_extractLocalName(type)] || null;
    }

    function _groupsAllCollapsed() {
        return _groupsDefs.length > 0 && _groupsDefs.every(function (g) {
            return _collapsedGroups.has(g.name);
        });
    }

    function _applyExplorerGroupsToggle() {
        var btn = document.getElementById('sgToggleAllGroupsBtn');
        if (!btn) return;
        var has = _groupsDefs.length > 0;
        btn.disabled = !has;
        var allCollapsed = has && _groupsAllCollapsed();
        btn.classList.toggle('active', allCollapsed);
        btn.setAttribute('aria-pressed', allCollapsed ? 'true' : 'false');
        var icon = btn.querySelector('i');
        if (allCollapsed) {
            btn.title = 'Expand all groups';
            if (icon) icon.className = 'bi bi-arrows-expand';
        } else {
            btn.title = 'Collapse all groups';
            if (icon) icon.className = 'bi bi-arrows-collapse';
        }
        btn.setAttribute('aria-label', btn.title);
    }

    function _populateGroupsPanel() {
        _applyExplorerGroupsToggle();
        var container = document.getElementById('sgGroupsChips');
        if (!container) return;
        if (!_groupsDefs || _groupsDefs.length === 0) {
            container.innerHTML = '<span class="text-muted small">No groups defined.</span>';
            return;
        }
        var html = '';
        _groupsDefs.forEach(function (g) {
            var name = g.name;
            var collapsed = _collapsedGroups.has(name);
            var color = g.color || '#4A90D9';
            var count = (g.members || []).length;
            var iconCls = collapsed ? 'bi-arrows-angle-expand' : 'bi-arrows-angle-contract';
            html += '<button class="btn btn-sm me-1 mb-1' + (collapsed ? ' btn-outline-secondary' : ' btn-primary') + '" ' +
                'onclick="SigmaGraph.toggleGroup(\'' + name.replace(/'/g, "\\'") + '\')" ' +
                'title="' + (collapsed ? 'Expand' : 'Collapse') + ' group: ' + name + '">' +
                '<span style="display:inline-block;width:10px;height:10px;border-radius:50%;background:' + color + ';margin-right:4px;vertical-align:middle;"></span>' +
                (g.icon ? g.icon + ' ' : '') +
                (g.label || name) + ' (' + count + ') ' +
                '<i class="bi ' + iconCls + '"></i></button>';
        });
        container.innerHTML = html;
    }

    // -----------------------------------------------------------
    // Data cluster helpers
    // -----------------------------------------------------------

    var CLUSTER_COLORS = [
        '#E63946', '#457B9D', '#2A9D8F', '#E9C46A', '#F4A261',
        '#264653', '#A8DADC', '#8338EC', '#FF006E', '#3A86FF',
        '#06D6A0', '#FFD166', '#118AB2', '#EF476F', '#073B4C',
        '#9B5DE5', '#F15BB5', '#00BBF9', '#00F5D4', '#FEE440'
    ];

    function _clusterColor(clusterId) {
        return CLUSTER_COLORS[clusterId % CLUSTER_COLORS.length];
    }

    var _clustersHydrated = false;

    function _applyClusterAssignmentsToGraph() {
        if (!_graph || !_clusterAssignments) return;
        _graph.forEachNode(function (node) {
            if (_clusterAssignments[node] !== undefined) {
                _graph.setNodeAttribute(node, '_cluster', _clusterAssignments[node]);
            }
        });
    }

    // Materialized partitions can span millions of entities: the summary
    // comes from /dtwin/clusters/current, and memberships are looked up only
    // for the nodes actually drawn.
    var ASSIGNMENTS_BATCH = 5000;
    var _assignmentsAsked = {};

    function _fetchClusterAssignments() {
        if (!_graph || !_clusterCount) return;
        var pending = [];
        _graph.forEachNode(function (node, attrs) {
            if (attrs._isGroup || attrs._isClusterNode || attrs._isTypeGroup || _assignmentsAsked[node]) return;
            _assignmentsAsked[node] = true;
            pending.push(node);
        });
        if (!pending.length) {
            _applyClusterAssignmentsToGraph();
            return;
        }
        var batches = [];
        for (var i = 0; i < pending.length; i += ASSIGNMENTS_BATCH) {
            batches.push(pending.slice(i, i + ASSIGNMENTS_BATCH));
        }
        Promise.all(batches.map(function (uris) {
            return fetch('/dtwin/clusters/assignments', {
                method: 'POST',
                credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ uris: uris })
            }).then(function (resp) { return resp.json(); });
        })).then(function (results) {
            results.forEach(function (data) {
                var found = (data && data.assignments) || {};
                for (var uri in found) _clusterAssignments[uri] = found[uri];
            });
            _applyClusterAssignmentsToGraph();
            _populateClustersPanel();
            if (_renderer) _renderer.refresh();
        }).catch(function (err) {
            console.warn('[SigmaGraph] Could not load cluster assignments:', err);
        });
    }

    function _ensureMaterializedClusters() {
        if (_clustersHydrated) {
            _fetchClusterAssignments();
            return;
        }
        _clustersHydrated = true;
        fetch('/dtwin/clusters/current?top=1', { credentials: 'same-origin' })
            .then(function (resp) { return resp.json(); })
            .then(function (data) {
                var stats = (data && data.stats) || {};
                _clusterCount = ((data && data.clusters) || []).length ? (stats.cluster_count || 0) : 0;
                _clusterAssignments = _clusterCount ? {} : null;
                _assignmentsAsked = {};
                _populateClustersPanel();
                _fetchClusterAssignments();
            })
            .catch(function (err) {
                console.warn('[SigmaGraph] Could not load materialized clusters:', err);
                _populateClustersPanel();
            });
    }

    function _getClusterStats() {
        if (!_clusterAssignments) return [];
        var stats = {};
        for (var nodeId in _clusterAssignments) {
            var c = _clusterAssignments[nodeId];
            if (!stats[c]) stats[c] = { id: c, size: 0, types: {} };
            stats[c].size++;
            if (_graph && _graph.hasNode(nodeId)) {
                var t = _graph.getNodeAttributes(nodeId).entityType || 'Unknown';
                stats[c].types[t] = (stats[c].types[t] || 0) + 1;
            }
        }
        var list = [];
        for (var k in stats) list.push(stats[k]);
        list.sort(function (a, b) { return b.size - a.size; });
        return list;
    }

    function _populateClustersPanel() {
        var container = document.getElementById('sgClusterList');
        if (!container) return;

        var stats = _getClusterStats();
        if (stats.length === 0) {
            container.innerHTML = '<span class="text-muted small">No materialized clusters — run Intelligence → Discovery → Communities.</span>';
            var countEl = document.getElementById('sgClusterCount');
            if (countEl) countEl.textContent = '';
            return;
        }

        var countEl = document.getElementById('sgClusterCount');
        if (countEl) {
            countEl.textContent = _clusterCount > stats.length
                ? stats.length + ' of ' + _clusterCount.toLocaleString() + ' clusters in view'
                : stats.length + ' clusters found';
        }

        var html = '';
        stats.forEach(function (cl) {
            var color = _clusterColor(cl.id);
            var collapsed = _collapsedClusters.has(cl.id);
            var topTypes = Object.keys(cl.types).sort(function (a, b) { return cl.types[b] - cl.types[a]; }).slice(0, 3);
            var typeStr = topTypes.map(function (t) {
                var name = t.indexOf('#') >= 0 ? t.split('#').pop() : (t.indexOf('/') >= 0 ? t.split('/').pop() : t);
                return name + '(' + cl.types[t] + ')';
            }).join(', ');

            html += '<div class="sg-cluster-chip d-flex align-items-center gap-1 mb-1">' +
                '<span class="sg-cluster-dot" style="background:' + color + '"></span>' +
                '<span class="small flex-grow-1">' +
                '<strong>Cluster #' + cl.id + '</strong> <span class="text-muted">(' + cl.size + ')</span>' +
                '<br><span class="text-muted" style="font-size:.7rem">' + typeStr + '</span>' +
                '</span>' +
                '<button class="btn btn-sm py-0 px-1 ' + (collapsed ? 'btn-outline-secondary' : 'btn-outline-primary') + '" ' +
                'onclick="SigmaGraph.toggleClusterCollapse(' + cl.id + ')" title="' + (collapsed ? 'Expand' : 'Collapse') + '">' +
                '<i class="bi bi-' + (collapsed ? 'arrows-angle-expand' : 'arrows-angle-contract') + '"></i>' +
                '</button>' +
                '</div>';
        });
        container.innerHTML = html;
    }

    // -----------------------------------------------------------
    // Build graphology graph from the data already parsed by query.js
    // -----------------------------------------------------------
    function _buildGraph(filterIds) {
        var GraphClass;
        if (typeof graphology !== 'undefined') {
            GraphClass = graphology.Graph || (typeof graphology === 'function' ? graphology : null);
        }
        if (!GraphClass) { console.error('[SigmaGraph] graphology.Graph not found'); return null; }

        var graph;
        try {
            graph = new GraphClass({ multi: true, type: 'directed' });
        } catch (err) {
            console.error('[SigmaGraph] Graph constructor error:', err);
            return null;
        }

        var nodes = (typeof d3NodesData !== 'undefined' && d3NodesData) ? d3NodesData : [];
        var links = (typeof d3LinksData !== 'undefined' && d3LinksData) ? d3LinksData : [];

        console.log('[SigmaGraph] _buildGraph: d3NodesData=' + nodes.length + ', d3LinksData=' + links.length);
        if (nodes.length === 0) return null;

        var hideOrphans = document.getElementById('sgHideOrphans')?.checked || false;
        var connectedIds = new Set();
        if (hideOrphans) {
            links.forEach(function (l) {
                var s = typeof l.source === 'object' ? l.source.id : l.source;
                var t = typeof l.target === 'object' ? l.target.id : l.target;
                connectedIds.add(s);
                connectedIds.add(t);
            });
        }

        _typeColorMap = {};
        _visibleTypes = new Set();
        _visibleEdgeTypes = new Set();
        var addedNodes = new Set();

        // Entity-centric view: only draw what is not folded behind a `Type (N)` node.
        _typeGroupLayout = null;
        if (_typeGroupMode && _graphFilterActive && _typeGroupFocusIds.length) {
            _typeGroupLayout = ExplorerTypeGroups.compute(
                nodes.filter(function (n) { return !filterIds || filterIds.has(n.id); }),
                links, _typeGroupFocusIds, _expandedTypeGroups, _typeGroupCounts
            );
        }
        if (_typeGroupLayout) {
            nodes = nodes.filter(function (n) { return _typeGroupLayout.visible.has(n.id); });
        }

        // --- Union-Find helpers for connected-component detection ---
        var _ufParent = {};
        function _ufFind(x) {
            if (_ufParent[x] === undefined) _ufParent[x] = x;
            while (_ufParent[x] !== x) {
                _ufParent[x] = _ufParent[_ufParent[x]];
                x = _ufParent[x];
            }
            return x;
        }
        function _ufUnion(a, b) {
            var ra = _ufFind(a), rb = _ufFind(b);
            if (ra !== rb) _ufParent[ra] = rb;
        }

        // Build type-based lookup: class name/URI -> group name
        // Groups contain class names, but graph nodes are entity instances whose
        // `type` field holds the class name. We match on type, not on node id.
        var _collapsedTypeToGroup = {};
        var _collapsedInstanceToSuper = {};
        var _superNodeIds = new Set();

        if (_groupsDefs.length > 0) {
            _groupsDefs.forEach(function (g) {
                if (!_collapsedGroups.has(g.name)) return;
                (g.memberUris || []).forEach(function (uri) { _collapsedTypeToGroup[uri] = g.name; });
                (g.members || []).forEach(function (m) { _collapsedTypeToGroup[m] = g.name; });
            });
        }

        function _groupForType(nodeType, nodeTypeUri) {
            if (!nodeType && !nodeTypeUri) return null;
            return _collapsedTypeToGroup[nodeType] || _collapsedTypeToGroup[nodeTypeUri] ||
                   _collapsedTypeToGroup[_extractLocalName(nodeTypeUri || '')] || null;
        }

        function _resolveNodeId(nodeId) {
            if (_collapsedInstanceToSuper[nodeId]) return _collapsedInstanceToSuper[nodeId];
            return nodeId;
        }

        // --- Pre-scan: collect group member instances and run union-find ---
        var _groupInstances = {};   // groupName -> { nodeId: node, ... }
        var _instanceGroup = {};    // nodeId -> groupName

        nodes.forEach(function (n) {
            if (!n || !n.id) return;
            if (filterIds && !filterIds.has(n.id)) return;
            if (hideOrphans && !connectedIds.has(n.id)) return;
            var gName = _groupForType(n.type || '', n.typeUri || '');
            if (gName && !_expandedInstanceMembers.has(n.id)) {
                if (!_groupInstances[gName]) _groupInstances[gName] = {};
                _groupInstances[gName][n.id] = n;
                _instanceGroup[n.id] = gName;
            }
        });

        links.forEach(function (l) {
            var s = typeof l.source === 'object' ? l.source.id : l.source;
            var t = typeof l.target === 'object' ? l.target.id : l.target;
            var gs = _instanceGroup[s], gt = _instanceGroup[t];
            if (gs && gs === gt) _ufUnion(s, t);
        });

        // --- Build connected components and create one super-node per cluster ---
        var _groupDefs = {};
        _groupsDefs.forEach(function (g) { _groupDefs[g.name] = g; });

        for (var gName in _groupInstances) {
            var instances = _groupInstances[gName];
            var components = {};
            for (var nid in instances) {
                var root = _ufFind(nid);
                if (!components[root]) components[root] = [];
                components[root].push(nid);
            }
            var g = _groupDefs[gName];
            var color = (g && g.color) || '#4A90D9';
            var groupIcon = (g && g.icon) || '📁';
            var groupLabel = (g && g.label) || gName;
            var compIdx = 0;
            var compKeys = Object.keys(components);
            var multiComponent = compKeys.length > 1;
            compKeys.forEach(function (root) {
                var memberIds = components[root];
                var superNodeId = '__group__' + gName + '__' + compIdx;
                compIdx++;
                _superNodeIds.add(superNodeId);
                var instanceCount = memberIds.length;
                var label = groupIcon + ' ' + groupLabel +
                    (multiComponent ? ' #' + compIdx : '') +
                    ' (' + instanceCount + ')';
                try {
                    graph.addNode(superNodeId, {
                        label: label,
                        entityType: '__group__',
                        icon: groupIcon,
                        color: color,
                        size: Math.min(14 + instanceCount, 24),
                        _isGroup: true,
                        _groupName: gName,
                        _memberIds: memberIds,
                        _data: { id: superNodeId, label: groupLabel, type: '__group__' }
                    });
                    addedNodes.add(superNodeId);
                    _visibleTypes.add('__group__');
                } catch (_) {}
                memberIds.forEach(function (mid) {
                    _collapsedInstanceToSuper[mid] = superNodeId;
                });
            });
        }

        // --- Cluster collapse: build super-nodes for collapsed clusters ---
        var _clusterInstanceToSuper = {};
        if (_clusterCollapseActive && _clusterAssignments && _collapsedClusters.size > 0) {
            var _clusterMembers = {};
            nodes.forEach(function (n) {
                if (!n || !n.id) return;
                if (filterIds && !filterIds.has(n.id)) return;
                if (hideOrphans && !connectedIds.has(n.id)) return;
                if (_instanceGroup[n.id]) return;
                var cid = _clusterAssignments[n.id];
                if (cid !== undefined && _collapsedClusters.has(cid)) {
                    if (!_clusterMembers[cid]) _clusterMembers[cid] = [];
                    _clusterMembers[cid].push(n.id);
                }
            });

            for (var cid in _clusterMembers) {
                var memberIds = _clusterMembers[cid];
                var cidInt = parseInt(cid);
                var color = _clusterColor(cidInt);
                var superNodeId = '__cluster__' + cid;
                _superNodeIds.add(superNodeId);
                var label = '🔵 Cluster #' + cid + ' (' + memberIds.length + ')';
                try {
                    graph.addNode(superNodeId, {
                        label: label,
                        entityType: '__cluster__',
                        color: color,
                        size: Math.min(14 + memberIds.length, 24),
                        _isClusterNode: true,
                        _clusterId: cidInt,
                        _memberIds: memberIds,
                        _data: { id: superNodeId, label: 'Cluster #' + cid, type: '__cluster__' }
                    });
                    addedNodes.add(superNodeId);
                    _visibleTypes.add('__cluster__');
                } catch (_) {}
                memberIds.forEach(function (mid) {
                    _clusterInstanceToSuper[mid] = superNodeId;
                    _collapsedInstanceToSuper[mid] = superNodeId;
                });
            }
        }

        if (_typeGroupLayout) {
            Object.values(_typeGroupLayout.groups).forEach(function (tg) {
                if (tg.expanded) return;
                var tgIcon = _iconForType(tg.typeName);
                graph.addNode(tg.id, {
                    label: tgIcon + ' ' + ExplorerTypeGroups.label(tg),
                    entityType: tg.typeName,
                    icon: tgIcon,
                    color: _colorForType(tg.typeName),
                    size: Math.min(10 + tg.loaded, 22),
                    _isTypeGroup: true,
                    _typeGroupKey: tg.key,
                    _memberIds: tg.memberIds,
                    _data: { id: tg.id, label: ExplorerTypeGroups.label(tg), type: tg.typeName }
                });
                addedNodes.add(tg.id);
                _superNodeIds.add(tg.id);
                _visibleTypes.add(tg.typeName);
                tg.memberIds.forEach(function (mid) { _collapsedInstanceToSuper[mid] = tg.id; });
            });
        }

        // --- Add non-group nodes ---
        nodes.forEach(function (n) {
            if (!n || !n.id) return;
            if (filterIds && !filterIds.has(n.id)) return;
            if (hideOrphans && !connectedIds.has(n.id)) return;
            if (_instanceGroup[n.id]) return;
            if (_clusterInstanceToSuper[n.id]) return;

            if (addedNodes.has(n.id)) return;
            var entityType = n.type || 'Unknown';
            _visibleTypes.add(entityType);
            var icon = _iconForType(entityType);
            var rawLabel = n.label || _extractLocalName(n.id);
            try {
                var nodeSize = 6;
                if (_metricMode && _nodeMetrics[n.id]) {
                    var score = _nodeMetrics[n.id][_metricMode] || 0;
                    nodeSize = 4 + Math.round(score * 16);
                }
                graph.addNode(n.id, {
                    label: icon + ' ' + rawLabel,
                    entityType: entityType,
                    icon: icon,
                    color: _colorForType(entityType),
                    size: nodeSize,
                    _data: n
                });
                addedNodes.add(n.id);
            } catch (_) {}
        });

        var _addedEdgeKeys = new Set();
        links.forEach(function (l) {
            var s = typeof l.source === 'object' ? l.source.id : l.source;
            var t = typeof l.target === 'object' ? l.target.id : l.target;

            // Redirect edges to super-nodes for collapsed groups
            s = _resolveNodeId(s);
            t = _resolveNodeId(t);

            if (!graph.hasNode(s) || !graph.hasNode(t)) return;
            if (s === t) return; // skip self-loops caused by collapsing

            var pred = l.predicate || '';
            _visibleEdgeTypes.add(pred);
            var isInferred = !!(l.provenance || l.inferred);
            var edgeColor = isInferred ? '#4ECDC4' : '#bbb';
            var edgeSize = isInferred ? 2.5 : 1.5;

            // Resolve predicate display label from ontology; always fall back to pred name
            var predDisplay = pred;
            try {
                if (typeof findOntologyProperty === 'function') {
                    var predPropInfo = findOntologyProperty(pred) || findOntologyProperty(l.predicateUri || '');
                    if (predPropInfo && predPropInfo.label) predDisplay = predPropInfo.label;
                }
            } catch (_) {}
            if (!predDisplay) predDisplay = pred;

            // Deduplicate edges to/from super-nodes
            var edgeKey = s + '|' + t + '|' + pred;
            if (_superNodeIds.has(s) || _superNodeIds.has(t)) {
                if (_addedEdgeKeys.has(edgeKey)) return;
                _addedEdgeKeys.add(edgeKey);
            }

            try {
                graph.addEdge(s, t, {
                    label: isInferred ? predDisplay + ' [inferred]' : predDisplay,
                    predicateKey: pred,
                    size: edgeSize,
                    color: edgeColor,
                    type: isInferred ? 'dashed' : undefined,
                    _data: l,
                    _inferred: isInferred,
                    _provenance: l.provenance || ''
                });
            } catch (_) {}
        });

        console.log('[SigmaGraph] graphology result: ' + graph.order + ' nodes, ' + graph.size + ' edges');
        return graph;
    }

    // -----------------------------------------------------------
    // ForceAtlas2 layout
    // -----------------------------------------------------------
    var _savedPositions = null;

    function _savePositions() {
        if (!_graph) { _savedPositions = null; return; }
        var pos = {};
        _graph.forEachNode(function (node, attrs) {
            if (attrs.x !== undefined && attrs.y !== undefined) {
                pos[node] = { x: attrs.x, y: attrs.y };
            }
        });
        _savedPositions = pos;
    }

    function _applyLayout(graph, isGroupToggle) {
        if (!graph || graph.order === 0) return;

        var fa2 = (typeof graphologyLibrary !== 'undefined' && graphologyLibrary.layoutForceAtlas2)
            ? graphologyLibrary.layoutForceAtlas2
            : (typeof ForceAtlas2 !== 'undefined' ? ForceAtlas2 : null);

        if (isGroupToggle && _savedPositions) {
            var groupCentroids = {};
            for (var sn in _savedPositions) {
                if (sn.indexOf('__group__') !== 0) continue;
                var parts = sn.split('__');
                var gn = parts.length >= 4 ? parts[2] : '';
                if (!gn) continue;
                if (!groupCentroids[gn]) groupCentroids[gn] = { x: 0, y: 0, c: 0 };
                groupCentroids[gn].x += _savedPositions[sn].x;
                groupCentroids[gn].y += _savedPositions[sn].y;
                groupCentroids[gn].c++;
            }
            for (var gn in groupCentroids) {
                groupCentroids[gn].x /= groupCentroids[gn].c;
                groupCentroids[gn].y /= groupCentroids[gn].c;
            }

            var newNodes = [];
            graph.forEachNode(function (node, attrs) {
                var saved = _savedPositions[node];
                if (saved) {
                    graph.setNodeAttribute(node, 'x', saved.x);
                    graph.setNodeAttribute(node, 'y', saved.y);
                } else {
                    newNodes.push(node);
                }
            });

            if (newNodes.length > 0) {
                newNodes.forEach(function (node) {
                    var attrs = graph.getNodeAttributes(node);
                    var refX = 0, refY = 0, refCount = 0;

                    if ((attrs._isGroup || attrs._isTypeGroup) && attrs._memberIds) {
                        attrs._memberIds.forEach(function (mid) {
                            var p = _savedPositions[mid];
                            if (p) { refX += p.x; refY += p.y; refCount++; }
                        });
                    }

                    if (refCount === 0) {
                        graph.forEachNeighbor(node, function (neighbor) {
                            var na = graph.getNodeAttributes(neighbor);
                            if (na.x !== undefined && na.y !== undefined) {
                                refX += na.x; refY += na.y; refCount++;
                            }
                        });
                    }

                    if (refCount === 0) {
                        var nodeGroup = _groupMemberMap[attrs.entityType] || null;
                        if (nodeGroup && groupCentroids[nodeGroup]) {
                            refX = groupCentroids[nodeGroup].x;
                            refY = groupCentroids[nodeGroup].y;
                            refCount = 1;
                        } else if (attrs._isGroup && attrs._groupName && groupCentroids[attrs._groupName]) {
                            refX = groupCentroids[attrs._groupName].x;
                            refY = groupCentroids[attrs._groupName].y;
                            refCount = 1;
                        }
                    }

                    if (refCount > 0) {
                        var jitter = 40;
                        graph.setNodeAttribute(node, 'x', refX / refCount + (Math.random() - 0.5) * jitter);
                        graph.setNodeAttribute(node, 'y', refY / refCount + (Math.random() - 0.5) * jitter);
                    } else {
                        graph.setNodeAttribute(node, 'x', Math.random() * 1000);
                        graph.setNodeAttribute(node, 'y', Math.random() * 1000);
                    }
                });

                if (fa2 && fa2.assign) {
                    fa2.assign(graph, {
                        iterations: 30,
                        settings: {
                            gravity: 1,
                            scalingRatio: 10,
                            barnesHutOptimize: graph.order > 500,
                            strongGravityMode: true,
                            slowDown: 10
                        }
                    });
                }
            }
            _savedPositions = null;
            return;
        }

        graph.forEachNode(function (node) {
            graph.setNodeAttribute(node, 'x', Math.random() * 1000);
            graph.setNodeAttribute(node, 'y', Math.random() * 1000);
        });

        if (fa2 && fa2.assign) {
            fa2.assign(graph, {
                iterations: 100,
                settings: {
                    gravity: 1,
                    scalingRatio: 10,
                    barnesHutOptimize: graph.order > 500,
                    strongGravityMode: true,
                    slowDown: 5
                }
            });
        }
    }

    // -----------------------------------------------------------
    // Render / Re-render
    // -----------------------------------------------------------
    function _setGraphLoadingStep(label) {
        var loadingLabel = document.getElementById('sgLoadingLabel');
        if (loadingLabel) loadingLabel.textContent = label;
    }

    function _showGraphLoading(label) {
        var loading = document.getElementById('sgLoading');
        var container = document.getElementById('sgContainer');
        var searchButton = document.getElementById('sgGraphSearchBtn');
        _setGraphLoadingStep(label || 'Loading graph data…');
        if (loading) loading.classList.add('is-active');
        if (container) container.setAttribute('aria-busy', 'true');
        if (searchButton) searchButton.disabled = true;
    }

    function _waitForGraphLoadingPaint() {
        return new Promise(function (resolve) {
            if (typeof window.requestAnimationFrame !== 'function') {
                setTimeout(resolve, 0);
                return;
            }
            window.requestAnimationFrame(function () {
                setTimeout(resolve, 0);
            });
        });
    }

    function _hideGraphLoading() {
        var loading = document.getElementById('sgLoading');
        var container = document.getElementById('sgContainer');
        var searchButton = document.getElementById('sgGraphSearchBtn');
        if (loading) loading.classList.remove('is-active');
        if (container) container.setAttribute('aria-busy', 'false');
        if (searchButton) searchButton.disabled = false;
    }

    function _render(filterIds, isGroupToggle) {
        var container = document.getElementById('sgContainer');
        if (!container) { console.warn('[SigmaGraph] container #sgContainer not found'); _hideGraphLoading(); return; }
        _setGraphLoadingStep('Rendering graph…');
        _hideEmptyState();

        // Ensure groups are loaded before first render
        if (!_groupsLoaded) {
            _loadGroups().then(function () { _render(filterIds); });
            return;
        }

        var SigmaModule = (typeof Sigma !== 'undefined') ? Sigma : null;
        if (!SigmaModule) { console.error('[SigmaGraph] Sigma library not loaded'); _hideGraphLoading(); return; }
        var SigmaClass = (typeof SigmaModule === 'function') ? SigmaModule : (SigmaModule.Sigma || SigmaModule.default || null);
        if (!SigmaClass) { console.error('[SigmaGraph] Could not find Sigma constructor in', Object.keys(SigmaModule)); _hideGraphLoading(); return; }

        var savedCamera = null;
        if (isGroupToggle) {
            _savePositions();
            if (_renderer) {
                try { savedCamera = _renderer.getCamera().getState(); } catch (_) {}
            }
        }

        if (_renderer) {
            try { _renderer.kill(); } catch (_) {}
            _renderer = null;
        }

        _graph = _buildGraph(filterIds);
        _ensureMaterializedClusters();
        if (!_graph || _graph.order === 0) {
            console.warn('[SigmaGraph] graph is empty (0 nodes)');
            _searchTimerPending = false;
            _searchTimerRunning = false;
            _hideGraphLoading();
            return;
        }

        console.log('[SigmaGraph] graph built:', _graph.order, 'nodes,', _graph.size, 'edges');

        _applyLayout(_graph, isGroupToggle);

        // Ensure container has actual dimensions
        var rect = container.getBoundingClientRect();
        console.log('[SigmaGraph] container size:', rect.width, 'x', rect.height);
        if (rect.width < 10 || rect.height < 10) {
            console.warn('[SigmaGraph] container too small, deferring render');
            setTimeout(function () { _render(filterIds); }, 300);
            return;
        }

        var sigmaSettings = {
            renderLabels: document.getElementById('sgShowLabels')?.checked !== false,
            renderEdgeLabels: document.getElementById('sgShowEdgeLabels')?.checked !== false,
            labelSize: 12,
            labelColor: { color: '#333' },
            edgeLabelSize: 10,
            edgeLabelColor: { color: '#666' },
            nodeReducer: _nodeReducer,
            edgeReducer: _edgeReducer,
            enableEdgeEvents: true,
            allowInvalidContainer: true
        };

        // Register arrow edge program if available (sigma v3: Sigma.rendering.EdgeArrowProgram)
        var rendering = SigmaModule.rendering || {};
        if (rendering.EdgeArrowProgram) {
            sigmaSettings.defaultEdgeType = 'arrow';
            sigmaSettings.edgeProgramClasses = { arrow: rendering.EdgeArrowProgram };
        }

        try {
            _renderer = new SigmaClass(_graph, container, sigmaSettings);
        } catch (err) {
            console.error('[SigmaGraph] Sigma constructor error:', err);
            _hideGraphLoading();
            return;
        }

        _renderer.on('clickNode', function (e) {
            var clicked = _graph.getNodeAttributes(e.node);
            if (clicked._isTypeGroup) {
                SigmaGraph.expandTypeGroup(clicked._typeGroupKey);
                return;
            }
            _searchMatched = null;
            _searchNeighbors = null;
            _clearPathHighlight(false);
            _selectedNode = e.node;
            _hoveredNode = null;
            _switchToTab('sgTabDetails');
            _showNodeDetails(e.node);
            _renderer.refresh();
            _focusCameraOnNodes(_nodeSetWithNeighbors(new Set([e.node])));
        });

        _renderer.on('doubleClickNode', function (e) {
            var attrs = _graph.getNodeAttributes(e.node);
            var typeGroupKey = _typeGroupLayout && _typeGroupLayout.memberToKey[e.node];
            if (attrs && attrs._isGroup && attrs._groupName) {
                SigmaGraph.expandInstance(e.node);
            } else if (typeGroupKey) {
                SigmaGraph.collapseTypeGroup(typeGroupKey);
            } else if (_expandedInstanceMembers.has(e.node)) {
                SigmaGraph.collapseInstance(e.node);
            } else {
                var groupName = _nodeGroupName(attrs && attrs._data) ||
                    _groupMemberMap[attrs && attrs.entityType] || null;
                if (groupName && !_collapsedGroups.has(groupName)) {
                    SigmaGraph.toggleGroup(groupName);
                }
            }
            if (e.preventSigmaDefault) e.preventSigmaDefault();
        });

        _renderer.on('clickStage', function () {
            _searchMatched = null;
            _searchNeighbors = null;
            _clearPathHighlight(false);
            _selectedNode = null;
            _hoveredNode = null;
            _showPlaceholder();
            _renderer.refresh();
        });

        _renderer.on('enterNode', function (e) {
            if (!_selectedNode) {
                _hoveredNode = e.node;
                _renderer.refresh();
            }
        });

        _renderer.on('leaveNode', function () {
            if (!_selectedNode) {
                _hoveredNode = null;
                _renderer.refresh();
            }
        });

        _renderer.on('clickEdge', function (e) {
            _selectedNode = null;
            _hoveredNode = null;
            _switchToTab('sgTabDetails');
            _showEdgeDetails(e.edge);
            _renderer.refresh();
        });

        _renderer.on('rightClickStage', function (e) {
            if (e.event && e.event.original) e.event.original.preventDefault();
            _showContextMenu(e.event ? e.event.original : null);
        });

        _renderer.on('rightClickNode', function (e) {
            if (e.event && e.event.original) e.event.original.preventDefault();
            _showNodeContextMenu(e.node, e.event ? e.event.original : null);
        });

        _updateStats();
        _populateTypes();
        _populateGroupsPanel();

        if (savedCamera && _renderer) {
            try { _renderer.getCamera().setState(savedCamera); } catch (_) {}
        }

        _hideGraphLoading();
        console.log('[SigmaGraph] render complete');
    }

    function _formatSearchTiming(ms) {
        if (!Number.isFinite(ms) || ms < 0) return '—';
        return (ms / 1000).toFixed(2) + 's';
    }

    function _setSearchTimingExpanded(expanded) {
        var el = document.getElementById('sgSearchTiming');
        var details = document.getElementById('sgSearchTimingDetails');
        if (!el || !details) return;
        var isExpanded = !!expanded;
        el.setAttribute('aria-expanded', String(isExpanded));
        details.hidden = !isExpanded;
    }

    function _appendSearchTimingRow(list, label, ms) {
        var term = document.createElement('dt');
        term.textContent = label;
        var value = document.createElement('dd');
        value.textContent = _formatSearchTiming(ms);
        list.appendChild(term);
        list.appendChild(value);
    }

    /**
     * Show the latest search's total time and an accessible phase breakdown.
     * Updated only on completed search-driven renders; ordinary canvas refreshes
     * leave the latest record untouched.
     */
    function _showSearchTiming(timing) {
        var container = document.getElementById('sgContainer');
        if (!container) return;

        var el = document.getElementById('sgSearchTiming');
        var details = document.getElementById('sgSearchTimingDetails');
        if (!el) {
            el = document.createElement('button');
            el.id = 'sgSearchTiming';
            el.type = 'button';
            el.className = 'sg-search-timing';
            el.setAttribute('aria-controls', 'sgSearchTimingDetails');
            el.setAttribute('aria-expanded', 'false');

            var icon = document.createElement('i');
            icon.className = 'bi bi-stopwatch';
            icon.setAttribute('aria-hidden', 'true');
            var total = document.createElement('span');
            total.className = 'sg-search-timing-total';
            el.appendChild(icon);
            el.appendChild(total);
            container.appendChild(el);

            details = document.createElement('div');
            details.id = 'sgSearchTimingDetails';
            details.className = 'sg-search-timing-details';
            details.setAttribute('role', 'region');
            details.setAttribute('aria-label', 'Latest search timing details');
            details.hidden = true;
            container.appendChild(details);

            el.addEventListener('click', function (event) {
                event.stopPropagation();
                _setSearchTimingExpanded(
                    el.getAttribute('aria-expanded') !== 'true'
                );
            });
            details.addEventListener('click', function (event) {
                event.stopPropagation();
            });
            document.addEventListener('click', function (event) {
                if (
                    !container.contains(event.target)
                    || (!el.contains(event.target) && !details.contains(event.target))
                ) {
                    _setSearchTimingExpanded(false);
                }
            });
            document.addEventListener('keydown', function (event) {
                if (event.key === 'Escape') {
                    var wasExpanded = el.getAttribute('aria-expanded') === 'true';
                    _setSearchTimingExpanded(false);
                    if (wasExpanded) el.focus();
                }
            });
        }

        el.hidden = false;
        var totalText = _formatSearchTiming(timing.totalMs);
        var totalEl = el.querySelector('.sg-search-timing-total');
        if (totalEl) totalEl.textContent = totalText;
        el.setAttribute(
            'aria-label',
            'Latest search total ' + totalText + '. Show timing details'
        );
        el.title = 'Show latest search timing details';

        details.replaceChildren();
        var heading = document.createElement('div');
        heading.className = 'sg-search-timing-heading';
        heading.textContent = 'Latest search';
        details.appendChild(heading);
        var list = document.createElement('dl');
        _appendSearchTimingRow(list, 'Preview request', timing.previewMs);
        _appendSearchTimingRow(list, 'Expansion request', timing.expansionMs);
        _appendSearchTimingRow(list, 'Display', timing.displayMs);
        _appendSearchTimingRow(list, 'Total', timing.totalMs);
        details.appendChild(list);
        _setSearchTimingExpanded(false);
    }

    // -----------------------------------------------------------
    // Camera helpers
    // -----------------------------------------------------------
    // Sigma camera `ratio` is inverse zoom (1 = full graph). Tight values
    // make a single node fill the canvas and hide its neighbourhood.
    var CAMERA_FIT_PADDING = 2.4;
    var CAMERA_MIN_RATIO = 0.22;
    var CAMERA_MAX_RATIO = 1;

    function _nodeSetWithNeighbors(nodeSet) {
        var expanded = new Set();
        if (!_graph || !nodeSet) return expanded;
        nodeSet.forEach(function (nodeId) {
            if (!_graph.hasNode(nodeId)) return;
            expanded.add(nodeId);
            _graph.forEachNeighbor(nodeId, function (neighbor) {
                expanded.add(neighbor);
            });
        });
        return expanded;
    }

    function _focusCameraOnNodes(nodeSet) {
        if (!_renderer || !_graph || !nodeSet || nodeSet.size === 0) return;

        // Camera state uses framedGraph coordinates (normalized 0-1 space).
        // Convert: graph attributes -> viewport pixels -> framedGraph.
        function toFramedGraph(graphPos) {
            var vp = _renderer.graphToViewport(graphPos);
            return _renderer.viewportToFramedGraph(vp);
        }

        var fgPositions = [];
        nodeSet.forEach(function (n) {
            if (!_graph.hasNode(n)) return; // folded into a `Type (N)` node
            var attrs = _graph.getNodeAttributes(n);
            if (attrs && attrs.x !== undefined && attrs.y !== undefined) {
                fgPositions.push(toFramedGraph({ x: attrs.x, y: attrs.y }));
            }
        });
        if (fgPositions.length === 0) return;

        var cam = _renderer.getCamera();

        if (fgPositions.length === 1) {
            cam.animate(
                { x: fgPositions[0].x, y: fgPositions[0].y, ratio: CAMERA_MIN_RATIO },
                { duration: 400 }
            );
            return;
        }

        var minX = Infinity, maxX = -Infinity, minY = Infinity, maxY = -Infinity;
        fgPositions.forEach(function (p) {
            if (p.x < minX) minX = p.x;
            if (p.x > maxX) maxX = p.x;
            if (p.y < minY) minY = p.y;
            if (p.y > maxY) maxY = p.y;
        });

        var centerX = (minX + maxX) / 2;
        var centerY = (minY + maxY) / 2;
        var spanX = (maxX - minX) || 0.001;
        var spanY = (maxY - minY) || 0.001;
        var ratio = Math.max(spanX, spanY) * CAMERA_FIT_PADDING;
        ratio = Math.min(CAMERA_MAX_RATIO, Math.max(CAMERA_MIN_RATIO, ratio));

        cam.animate({ x: centerX, y: centerY, ratio: ratio }, { duration: 400 });
    }

    // -----------------------------------------------------------
    // Node / Edge reducers (highlighting, filtering)
    // -----------------------------------------------------------
    function _nodeReducer(node, data) {
        var res = Object.assign({}, data);

        // Type filter
        if (_visibleTypes.size > 0 && !_visibleTypes.has(data.entityType)) {
            res.hidden = true;
            return res;
        }

        // Group super-nodes: always show label, larger, with border ring
        if (data._isGroup) {
            res.forceLabel = true;
            res.labelSize = 14;
            res.labelWeight = 'bold';
            res.zIndex = 5;
            res.borderColor = data.color || '#4A90D9';
            res.borderSize = 3;
        }

        // Cluster super-nodes
        if (data._isClusterNode) {
            res.forceLabel = true;
            res.labelSize = 14;
            res.labelWeight = 'bold';
            res.zIndex = 5;
            res.borderColor = data.color || '#999';
            res.borderSize = 3;
        }

        if (data._isTypeGroup) {
            res.forceLabel = true;
            res.labelWeight = 'bold';
            res.zIndex = 4;
        }

        // Color by cluster mode
        if (_clusterColorByActive && _clusterAssignments && !data._isGroup && !data._isClusterNode) {
            var cid = _clusterAssignments[node];
            if (cid !== undefined) {
                res.color = _clusterColor(cid);
            }
        }

        // Color by metric mode (5-tier heatmap: blue → green → yellow → orange → red)
        if (_metricMode && _nodeMetrics[node] && !data._isGroup && !data._isClusterNode) {
            var mScore = _nodeMetrics[node][_metricMode] || 0;
            var _metricPalette = ['#2196F3', '#4CAF50', '#FFEB3B', '#FF9800', '#F44336'];
            var tier = Math.min(4, Math.floor(mScore * 5));
            res.color = _metricPalette[tier];
        }

        // SHACL facet ring: set before the seed / path highlights so they win.
        if (_showQualityRings && typeof getShaclFacetStatus === 'function'
            && !data._isGroup && !data._isClusterNode) {
            var qStatus = getShaclFacetStatus(node);
            if (qStatus && typeof shaclStatusColor === 'function') {
                res.borderColor = shaclStatusColor(qStatus);
                res.borderSize = 3;
            }
        }

        if (_highlightedSeeds && _highlightedSeeds.has(node)) {
            res.highlighted = true;
            res.size = (data.size || 6) * 1.5;
            res.borderColor = '#FF3621';
            res.borderSize = 3;
            res.labelSize = 16;
            res.labelWeight = 'bold';
            res.forceLabel = true;
            res.zIndex = 10;
        }

        // Find Path: nodes on a shortest path stay bright; everything else is dimmed
        if (_pathHighlightNodes !== null) {
            if (_pathHighlightNodes.has(node)) {
                res.highlighted = true;
                res.size = data.size * 1.6;
            } else {
                res.color = '#e0e0e0';
                res.label = '';
                res.size = 3;
            }
            return res;
        }

        // Search filter: matched nodes get highlighted, neighbors stay visible, rest dimmed
        if (_searchMatched !== null) {
            if (_searchMatched.has(node)) {
                res.highlighted = true;
                res.size = data.size * 1.6;
            } else if (_searchNeighbors && _searchNeighbors.has(node)) {
                res.highlighted = true;
            } else {
                res.color = '#e0e0e0';
                res.label = '';
                res.size = 3;
            }
            return res;
        }

        // Determine the focus node (selected takes priority, then hovered)
        var focusNode = _selectedNode || _hoveredNode;

        if (focusNode && _graph) {
            if (node === focusNode) {
                res.highlighted = true;
                res.size = data.size * 1.6;
            } else if (_graph.hasEdge(focusNode, node) || _graph.hasEdge(node, focusNode)) {
                res.highlighted = true;
            } else {
                res.color = '#e0e0e0';
                res.label = '';
            }
        }

        return res;
    }

    function _edgeReducer(edge, data) {
        var res = Object.assign({}, data);
        var pred = data.predicateKey || data.label || '';

        // Edge type filter
        if (_visibleEdgeTypes.size > 0 && pred && !_visibleEdgeTypes.has(pred)) {
            res.hidden = true;
            return res;
        }

        // Find Path: only edges that sit on a reconstructed shortest path
        if (_pathHighlightNodes !== null) {
            var pathSrc = _graph.source(edge);
            var pathTgt = _graph.target(edge);
            var pathKey = (typeof ExplorerFindPath !== 'undefined' && ExplorerFindPath.undirectedEdgeKey)
                ? ExplorerFindPath.undirectedEdgeKey(pathSrc, pathTgt)
                : (pathSrc < pathTgt ? pathSrc + '\0' + pathTgt : pathTgt + '\0' + pathSrc);
            if (_pathHighlightEdges && _pathHighlightEdges.has(pathKey)) {
                res.color = '#333';
                res.size = 2.5;
            } else {
                res.color = '#f0f0f0';
                res.label = '';
            }
            return res;
        }

        // Search: show edges connected to matched nodes, dim the rest
        if (_searchMatched !== null) {
            var src = _graph.source(edge);
            var tgt = _graph.target(edge);
            var srcVisible = _searchMatched.has(src) || (_searchNeighbors && _searchNeighbors.has(src));
            var tgtVisible = _searchMatched.has(tgt) || (_searchNeighbors && _searchNeighbors.has(tgt));
            var srcIsMatch = _searchMatched.has(src);
            var tgtIsMatch = _searchMatched.has(tgt);
            if ((srcIsMatch || tgtIsMatch) && srcVisible && tgtVisible) {
                res.color = '#333';
                res.size = 2;
            } else {
                res.color = '#f0f0f0';
                res.label = '';
            }
            return res;
        }

        // Focus highlighting (selected or hovered node)
        var focusNode = _selectedNode || _hoveredNode;
        if (focusNode && _graph) {
            var source = _graph.source(edge);
            var target = _graph.target(edge);
            if (source !== focusNode && target !== focusNode) {
                res.color = '#f0f0f0';
                res.label = '';
            } else {
                res.color = '#333';
                res.size = 2.5;
            }
        }

        return res;
    }

    // -----------------------------------------------------------
    // Details Panel
    // -----------------------------------------------------------
    function _switchToTab(tabId) {
        var tab = document.getElementById(tabId);
        if (tab && typeof bootstrap !== 'undefined') {
            bootstrap.Tab.getOrCreateInstance(tab).show();
        }
    }

    function _showPlaceholder() {
        var el = document.getElementById('sgDetailsContent');
        if (!el) return;
        el.innerHTML = '<div class="entity-details-placeholder"><i class="bi bi-cursor"></i><p class="small mb-0">Click on an entity or<br>relationship to view details</p></div>';
    }

    function _typeGroupActions(group) {
        var row = _typeGroupCounts[group.key];
        var more = row ? group.trueCount - Math.max(row.offset, group.loaded) : 0;
        var key = escapeHtml(group.key);
        var html = '<div class="entity-detail-section d-grid gap-1">' +
            '<button type="button" class="btn btn-sm btn-outline-secondary" data-sg-action="collapseTypeGroup" data-sg-key="' + key + '">' +
            '<i class="bi bi-arrows-collapse me-1"></i>Collapse to ' + escapeHtml(ExplorerTypeGroups.label(group)) + '</button>';
        if (more > 0) {
            html += '<button type="button" class="btn btn-sm btn-outline-primary" data-sg-action="loadMoreTypeGroup" data-sg-key="' + key + '">' +
                '<i class="bi bi-plus-circle me-1"></i>Show more (+' + Math.min(more, _perTypeCap || more) + ')</button>';
        }
        return html + '</div>';
    }

    function _showTypeGroupDetails(group) {
        var el = document.getElementById('sgDetailsContent');
        if (!el) return;
        el.innerHTML = '<div class="entity-detail-header">' +
            '<span class="entity-detail-icon">' + _iconForType(group.typeName) + '</span>' +
            '<div class="entity-detail-title"><h6>' + escapeHtml(ExplorerTypeGroups.label(group)) + '</h6>' +
            '<small class="text-muted">' + escapeHtml(group.predicateLabel) + ' &middot; ' +
            group.loaded + ' of ' + group.trueCount + ' loaded</small></div></div>' +
            _typeGroupActions(group);
    }

    async function _showNodeDetails(nodeId) {
        var el = document.getElementById('sgDetailsContent');
        if (!el || !_graph) return;
        var attrs = _graph.getNodeAttributes(nodeId);
        var entity = attrs._data || {};

        if (attrs._isTypeGroup) {
            _showTypeGroupDetails(_typeGroupLayout.groups[attrs._typeGroupKey]);
            return;
        }

        // --- Group super-node: show group info + member list ---
        if (attrs._isGroup) {
            var esc = (typeof escapeHtml === 'function') ? escapeHtml : _esc;
            var gIcon = attrs.icon || '📁';
            var gLabel = (attrs._data && attrs._data.label) || attrs._groupName || '';
            var gColor = attrs.color || '#4A90D9';
            var memberIds = attrs._memberIds || [];
            var nodes = (typeof d3NodesData !== 'undefined' && d3NodesData) ? d3NodesData : [];
            var nodeMap = {};
            nodes.forEach(function (n) { if (n && n.id) nodeMap[n.id] = n; });

            var html = '<div class="entity-detail-header">' +
                '<span class="entity-detail-icon" style="font-size:1.6rem;">' + gIcon + '</span>' +
                '<div class="entity-detail-title">' +
                '<h6>' + esc(gLabel) + '</h6>' +
                '<small class="text-muted">Group &mdash; ' + memberIds.length + ' entities</small>' +
                '</div></div>';

            html += '<div class="entity-detail-section">' +
                '<h6><i class="bi bi-collection" style="color:' + esc(gColor) + '"></i> Included Entities</h6>';
            if (memberIds.length === 0) {
                html += '<p class="small text-muted mb-0">No entities in this cluster.</p>';
            } else {
                memberIds.forEach(function (mid) {
                    var n = nodeMap[mid];
                    var mLabel = n ? ((typeof getDisplayLabel === 'function') ? getDisplayLabel(n) : (n.label || _extractLocalName(mid))) : _extractLocalName(mid);
                    var mIcon = n ? ((typeof getEntityIcon === 'function') ? getEntityIcon(n) : '📦') : '📦';
                    var mType = n ? (n.type || '') : '';
                    html += '<div class="entity-relationship-item">' +
                        mIcon + ' <strong>' + esc(mLabel) + '</strong>' +
                        (mType ? ' <span class="text-muted small">(' + esc(mType) + ')</span>' : '') +
                        '</div>';
                });
            }
            html += '</div>';

            var escapedNodeId = esc(nodeId).replace(/'/g, "\\'");
            html += '<div class="entity-detail-section">' +
                '<button class="btn btn-sm btn-outline-warning w-100" onclick="SigmaGraph.expandInstance(\'' + escapedNodeId + '\')">' +
                '<i class="bi bi-arrows-expand me-1"></i>Expand this cluster</button></div>';

            el.innerHTML = html;
            return;
        }

        // --- Cluster super-node: show cluster info + member list ---
        if (attrs._isClusterNode) {
            var esc = (typeof escapeHtml === 'function') ? escapeHtml : _esc;
            var clusterId = attrs._clusterId;
            var clColor = attrs.color || _clusterColor(clusterId);
            var memberIds = attrs._memberIds || [];
            var nodes = (typeof d3NodesData !== 'undefined' && d3NodesData) ? d3NodesData : [];
            var nodeMap = {};
            nodes.forEach(function (n) { if (n && n.id) nodeMap[n.id] = n; });

            var html = '<div class="entity-detail-header">' +
                '<span class="entity-detail-icon" style="font-size:1.6rem;">🔵</span>' +
                '<div class="entity-detail-title">' +
                '<h6>Cluster #' + clusterId + '</h6>' +
                '<small class="text-muted">Data cluster &mdash; ' + memberIds.length + ' entities</small>' +
                '</div></div>';

            html += '<div class="entity-detail-section">' +
                '<h6><i class="bi bi-people" style="color:' + esc(clColor) + '"></i> Members (' + memberIds.length + ')</h6>' +
                '<div style="max-height:300px; overflow-y:auto;">';
            memberIds.forEach(function (mid) {
                var n = nodeMap[mid];
                var mLabel = n ? ((typeof getDisplayLabel === 'function') ? getDisplayLabel(n) : (n.label || _extractLocalName(mid))) : _extractLocalName(mid);
                var mIcon = n ? ((typeof getEntityIcon === 'function') ? getEntityIcon(n) : '📦') : '📦';
                var mType = n ? (n.type || '') : '';
                var mTypeName = mType ? (mType.indexOf('#') >= 0 ? mType.split('#').pop() : (mType.indexOf('/') >= 0 ? mType.split('/').pop() : mType)) : '';
                html += '<div class="entity-relationship-item">' +
                    mIcon + ' <strong>' + esc(mLabel) + '</strong>' +
                    (mTypeName ? ' <span class="text-muted small">(' + esc(mTypeName) + ')</span>' : '') +
                    '</div>';
            });
            html += '</div></div>';

            var escapedNodeId = esc(nodeId).replace(/'/g, "\\'");
            html += '<div class="entity-detail-section">' +
                '<button class="btn btn-sm btn-outline-warning w-100" onclick="SigmaGraph.expandCluster(' + clusterId + ')">' +
                '<i class="bi bi-arrows-expand me-1"></i>Expand this cluster</button></div>';

            el.innerHTML = html;
            return;
        }

        if (typeof entityMappings !== 'undefined' && Object.keys(entityMappings).length === 0 && typeof loadEntityMappings === 'function') {
            await loadEntityMappings();
        }

        var esc = (typeof escapeHtml === 'function') ? escapeHtml : _esc;
        var icon = (typeof getEntityIcon === 'function') ? getEntityIcon(entity) : (attrs.icon || '📦');
        var displayLabel = (typeof getDisplayLabel === 'function') ? getDisplayLabel(entity) : (entity.label || _extractLocalName(nodeId));

        var typeLower = (entity.type || '').toLowerCase();
        var entityMapping = null;
        // A virtual entity is mapped in its source context: never match it against
        // this context's mappings by name (partial matches would pick another class).
        if (!entity.virtual) {
            if (typeof entityMappings !== 'undefined') {
                entityMapping = entityMappings[typeLower] || (typeof findMappingByType === 'function' ? findMappingByType(entity.type) : null);
            }
            if (!entityMapping && entity.typeUri && typeof findMappingByType === 'function') entityMapping = findMappingByType(entity.typeUri);
            if (!entityMapping && entity.id && typeof findMappingByUri === 'function') entityMapping = findMappingByUri(entity.id);
        }

        var classInfo = null;
        var ontologyTypeName = 'Unknown';

        if (entityMapping) {
            if (entityMapping.className) {
                ontologyTypeName = entityMapping.className;
                if (typeof findOntologyClass === 'function') classInfo = findOntologyClass(entityMapping.className) || findOntologyClass(entityMapping.classUri);
            } else if (entityMapping.classUri) {
                var uriParts = entityMapping.classUri.split(/[#\/]/);
                ontologyTypeName = uriParts[uriParts.length - 1] || 'Unknown';
                if (typeof findOntologyClass === 'function') classInfo = findOntologyClass(entityMapping.classUri);
            }
        } else if (entity.typeUri) {
            if (typeof findOntologyClass === 'function') classInfo = findOntologyClass(entity.typeUri);
            if (classInfo) { ontologyTypeName = classInfo.label || classInfo.name; }
            else { ontologyTypeName = entity.typeUri.split('#').pop().split('/').pop() || entity.type || 'Unknown'; }
        } else if (entity.id) {
            var extractedClass = (typeof extractClassFromUri === 'function') ? extractClassFromUri(entity.id) : null;
            if (extractedClass) {
                if (typeof findOntologyClass === 'function') classInfo = findOntologyClass(extractedClass);
                ontologyTypeName = classInfo ? (classInfo.label || classInfo.name) : extractedClass;
            }
        }
        if (ontologyTypeName === 'Unknown' && entity.type && typeof findOntologyClass === 'function') {
            classInfo = findOntologyClass(entity.type);
            if (classInfo) ontologyTypeName = classInfo.label || classInfo.name;
        }

        var ontologyTypeEmoji = (classInfo && classInfo.emoji) || (entityMapping && entityMapping.emoji) || icon;

        var allAttributes = {};
        var normalizeAttr = function (s) { return s.toLowerCase().replace(/[_-]/g, ''); };
        var validAttributeNames = {};
        if (entityMapping) {
            if (entityMapping.idColumn) validAttributeNames[entityMapping.idColumn.toLowerCase()] = true;
            if (entityMapping.labelColumn) validAttributeNames[entityMapping.labelColumn.toLowerCase()] = true;
            if (entityMapping.attributeMappings) {
                Object.entries(entityMapping.attributeMappings).forEach(function (kv) {
                    validAttributeNames[kv[0].toLowerCase()] = true;
                    validAttributeNames[kv[1].toLowerCase()] = true;
                });
            }
            validAttributeNames['label'] = true;
            validAttributeNames['name'] = true;
        }
        var hasValidNames = Object.keys(validAttributeNames).length > 0;
        var validNormalized = {};
        Object.keys(validAttributeNames).forEach(function (v) { validNormalized[normalizeAttr(v)] = true; });

        function isValidAttr(key) {
            if (!entityMapping || !hasValidNames) return true;
            var kl = key.toLowerCase(); var kn = normalizeAttr(key);
            if (validAttributeNames[kl] || validNormalized[kn]) return true;
            return Object.keys(validAttributeNames).some(function (v) { return kl.indexOf(v) >= 0 || v.indexOf(kl) >= 0; }) ||
                   Object.keys(validNormalized).some(function (v) { return kn.indexOf(v) >= 0 || v.indexOf(kn) >= 0; });
        }

        if (entity.attributes) {
            Object.entries(entity.attributes).forEach(function (kv) {
                if (kv[1] && isValidAttr(kv[0])) allAttributes[kv[0]] = kv[1];
            });
        }

        if (typeof getEntityAttributes === 'function') {
            var queryAttrs = getEntityAttributes(entity.id);
            queryAttrs.forEach(function (attr) {
                if (attr.value && !allAttributes[attr.predicate] && isValidAttr(attr.predicate)) allAttributes[attr.predicate] = attr.value;
            });
        }

        var specialAttrNames = { id: true, label: true, name: true, dashboard: true };
        var actualIdValue = entity.instanceId;
        var actualLabelValue = entity.label;
        var dashboardUrl = (entityMapping && entityMapping.dashboard) || (classInfo && classInfo.dashboard) || null;
        var dashboardParams = (entityMapping && entityMapping.dashboardParams) || (classInfo && classInfo.dashboardParams) || {};

        if (entityMapping) {
            if (entityMapping.idColumn) {
                specialAttrNames[entityMapping.idColumn.toLowerCase()] = true;
                specialAttrNames[normalizeAttr(entityMapping.idColumn)] = true;
                actualIdValue = _findAttrValue(allAttributes, entityMapping.idColumn) || entity.instanceId;
            }
            if (entityMapping.labelColumn) {
                specialAttrNames[entityMapping.labelColumn.toLowerCase()] = true;
                specialAttrNames[normalizeAttr(entityMapping.labelColumn)] = true;
                actualLabelValue = _findAttrValue(allAttributes, entityMapping.labelColumn) || entity.label;
            }
        }

        var html = '<div class="entity-detail-header">' +
            '<span class="entity-detail-icon">' + ontologyTypeEmoji + '</span>' +
            '<div class="entity-detail-title">' +
            '<h6>' + esc(displayLabel) + '</h6>' +
            '<small title="' + esc(entity.id) + '">' + esc(entity.id) + '</small>' +
            '</div></div>';

        var _secIdx = 0;
        function _sec(icon, title, body, expanded) {
            var id = 'sgSec' + (_secIdx++);
            return '<div class="entity-detail-section' + (expanded ? '' : ' collapsed') + '" id="' + id + '">' +
                '<h6 onclick="this.parentElement.classList.toggle(\'collapsed\')">' +
                '<i class="' + icon + '"></i> ' + title +
                '<i class="bi bi-chevron-down entity-section-chevron"></i></h6>' +
                '<div class="entity-detail-body">' + body + '</div></div>';
        }

        var infoBody = '<div class="entity-detail-item"><span class="detail-key"><i class="bi bi-box text-primary"></i> Type</span>' +
            '<span class="detail-value">' + esc(ontologyTypeName) + '</span></div>' +
            '<div class="entity-detail-item"><span class="detail-key"><i class="bi bi-key-fill text-warning"></i> ID</span>' +
            '<span class="detail-value">' + esc(actualIdValue || 'N/A') + '</span></div>' +
            (actualLabelValue ? '<div class="entity-detail-item"><span class="detail-key"><i class="bi bi-tag text-info"></i> Label</span>' +
            '<span class="detail-value">' + esc(actualLabelValue) + '</span></div>' : '');
        // Domain: a virtual entity belongs to the context it is mapped in; any other
        // entity belongs to the context loaded in the session (navbar badge).
        var _domainEl = document.getElementById('currentDomainName');
        var virtualSource = (entity.virtual && classInfo && classInfo.sourceDomain) || '';
        var entityDomain = virtualSource || (_domainEl ? _domainEl.textContent.trim() : '');
        // A virtual entity is pinned to the context version it was imported from:
        // show that version and offer to open exactly it.
        var virtualVersion = (virtualSource && classInfo && classInfo.sourceVersion) || '';
        infoBody += '<div class="entity-detail-item"><span class="detail-key"><i class="bi bi-diagram-2 text-secondary"></i> Context</span>' +
            '<span class="detail-value">' + esc(entityDomain || 'N/A') + '</span></div>';
        if (virtualSource) {
            infoBody += '<div class="entity-detail-item"><span class="detail-key"><i class="bi bi-tag-fill text-secondary"></i> Version</span>' +
                '<span class="detail-value">' + (virtualVersion ? 'v' + esc(virtualVersion) : '<span class="text-muted">not recorded</span>') + '</span></div>' +
                '<a class="btn btn-sm btn-outline-primary w-100 mt-1" href="' +
                esc(_sourceContextUrl(entity.id, virtualSource, virtualVersion)) + '" title="Open ' +
                esc(virtualSource + (virtualVersion ? ' v' + virtualVersion : '')) + ' in the Explorer">' +
                '<i class="bi bi-box-arrow-up-right me-1"></i>Open ' +
                esc(virtualSource + (virtualVersion ? ' v' + virtualVersion : '')) + '</a>';
        }
        if (_clusterAssignments && _clusterAssignments[nodeId] !== undefined) {
            var _cid = _clusterAssignments[nodeId];
            infoBody += '<div class="entity-detail-item"><span class="detail-key"><i class="bi bi-bezier2 text-success"></i> Cluster</span>' +
                '<span class="detail-value"><span class="sg-cluster-dot" style="background:' + _clusterColor(_cid) + ';width:10px;height:10px;display:inline-block;border-radius:50%;vertical-align:middle;margin-right:4px;"></span>' +
                'Cluster #' + _cid + '</span></div>';
        }
        html += _sec('bi bi-card-list', 'Entity Info', infoBody);

        var customAttrs = {};
        if (entityMapping && entityMapping.attributeMappings) {
            Object.entries(entityMapping.attributeMappings).forEach(function (kv) {
                var attrName = kv[0], columnName = kv[1];
                if (specialAttrNames[attrName.toLowerCase()] || specialAttrNames[columnName.toLowerCase()] ||
                    specialAttrNames[normalizeAttr(attrName)] || specialAttrNames[normalizeAttr(columnName)]) return;
                var val = _findAttrValue(allAttributes, columnName) || _findAttrValue(allAttributes, attrName);
                if (val) customAttrs[attrName] = val;
            });
        } else {
            Object.entries(allAttributes).forEach(function (kv) {
                var kl = kv[0].toLowerCase(), kn = normalizeAttr(kv[0]);
                if (!specialAttrNames[kl] && !specialAttrNames[kn]) customAttrs[kv[0]] = kv[1];
            });
        }

        var attrBody = '';
        if (virtualSource && typeof renderVirtualEntityAttributes === 'function') {
            // A virtual entity is mapped in its source context: this one holds no
            // attributes for it, so they are read from there on demand.
            attrBody = renderVirtualEntityAttributes(entity.id, virtualSource);
        } else if (Object.keys(customAttrs).length > 0) {
            Object.entries(customAttrs).forEach(function (kv) {
                attrBody += '<div class="entity-detail-item"><span class="detail-key"><i class="bi bi-card-text text-secondary"></i> ' + esc(kv[0]) + '</span>' +
                    '<span class="detail-value">' + esc(kv[1]) + '</span></div>';
            });
        } else {
            attrBody = '<p class="small text-muted mb-0">No custom attributes found for this entity.</p>';
        }
        html += _sec('bi bi-tags', 'Attributes', attrBody, true);

        // Virtual attributes — declarations only. Values cost a warehouse
        // round-trip, so they are computed when the user clicks, never here.
        var virtualGroups = (entityMapping && entityMapping.virtualAttributes) || (classInfo && classInfo.virtualAttributes) || [];
        if (virtualGroups.length > 0 && typeof renderVirtualAttributeSection === 'function') {
            var vaCount = virtualGroups.reduce(function (n, g) {
                return n + ((g.attributes || []).length);
            }, 0);
            html += _sec('bi bi-magic', 'Virtual Attributes (' + vaCount + ')',
                renderVirtualAttributeSection(entity.id, virtualGroups));
        }

        var shaclCount = (classInfo && classInfo.shaclShapeCount) || 0;
        if (shaclCount > 0 && typeof renderShaclFacetSection === 'function') {
            html += _sec('bi bi-shield-check', 'Data quality',
                renderShaclFacetSection(entity.id, shaclCount));
        }

        if (dashboardUrl && typeof buildDashboardUrl === 'function') {
            var paramValues = {};
            Object.entries(dashboardParams).forEach(function (kv) {
                var paramKeyword = kv[0], mapping = kv[1];
                var attrName = (typeof mapping === 'object') ? mapping.attribute : mapping;
                var pageId = (typeof mapping === 'object') ? (mapping.pageId || '') : '';
                var widgetId = (typeof mapping === 'object') ? (mapping.widgetId || '') : '';
                var value = (attrName === '__ID__') ? actualIdValue : _findAttrValue(allAttributes, attrName);
                if (value) paramValues[paramKeyword] = { value: value, pageId: pageId, widgetId: widgetId };
            });
            var dashUrl = buildDashboardUrl(dashboardUrl, actualIdValue, paramValues);
            var dashBody = '<div class="entity-detail-item"><button onclick="openDashboardModal(\'' + esc(dashUrl) + '\', \'' + esc(ontologyTypeName) + '\', \'' + esc(actualIdValue || '') + '\')" ' +
                'class="btn btn-sm btn-outline-info w-100" title="Open dashboard"><i class="bi bi-speedometer2 me-1"></i>View Dashboard</button></div>';
            html += _sec('bi bi-speedometer2', 'Dashboard', dashBody);
        }

        var datasets = (entityMapping && entityMapping.datasets)
            || (classInfo && classInfo.datasets)
            || null;
        if (!datasets || !datasets.length) {
            var one = (entityMapping && entityMapping.dataset) || (classInfo && classInfo.dataset) || null;
            datasets = one ? [one] : [];
        }
        datasets = datasets.filter(function (d) { return d && (d.fullName || d.asset); });
        if (datasets.length) {
            var hasKeyCol = datasets.some(function (d) { return Boolean(d.key_column); });
            var dsBody = datasets.map(function (dataset) {
                var dsFullName = dataset.fullName
                    || [dataset.catalog, dataset.schema, dataset.asset].filter(Boolean).join('.');
                var kind = String(dataset.type || '').toUpperCase();
                var kindLabel = kind === 'METRIC_VIEW' ? 'Metric View'
                    : (kind === 'VIEW' ? 'View' : 'Table');
                var block = '<div class="entity-detail-item"><span class="detail-key">' + esc(kindLabel) + '</span>' +
                    '<span class="detail-value"><code>' + esc(dsFullName) + '</code></span></div>';
                if (dataset.key_column) {
                    block += '<div class="entity-detail-item"><span class="detail-key">Key</span>' +
                        '<span class="detail-value"><code>' + esc(dataset.key_column) + '</code></span></div>';
                }
                if (dataset.description) {
                    block += '<div class="entity-detail-item"><span class="detail-key">Description</span>' +
                        '<span class="detail-value">' + esc(dataset.description) + '</span></div>';
                }
                return block;
            }).join('');
            if (hasKeyCol) {
                dsBody += '<div class="entity-detail-item"><button type="button" onclick="openDatasetPreviewModal(\'' +
                    esc(entity.id) + '\', \'' + esc(ontologyTypeName) + '\', \'' + esc(actualIdValue || '') +
                    '\')" class="btn btn-sm btn-outline-info w-100" title="Preview up to 10 matching rows">' +
                    '<i class="bi bi-table me-1"></i>Preview rows</button></div>';
            } else {
                dsBody += '<div class="entity-detail-item"><button type="button" disabled ' +
                    'class="btn btn-sm btn-outline-info w-100" title="Key column is not configured — preview unavailable">' +
                    '<i class="bi bi-table me-1"></i>Preview rows</button></div>';
            }
            html += _sec('bi bi-table', 'Datasets', dsBody);
        }

        // Behaviour: UC functions, jobs, and IF-THEN rules — one section.
        var nodeActions = (entityMapping && entityMapping.actions) || (classInfo && classInfo.actions) || [];
        var nodeRules = (classInfo && classInfo.businessRules) || [];
        var behaviourBody = '';
        var behaviourCount = 0;
        nodeActions.forEach(function (action) {
            var isJob = typeof _entityActionIsJob === 'function' && _entityActionIsJob(action);
            var actFullName = action.fullName
                || (isJob ? ('job:' + action.job_id) : [action.catalog, action.schema, action.function].filter(Boolean).join('.'));
            if (!actFullName) return;
            var actLabel = action.job_name || action.function || actFullName;
            var actTitle = action.description || ('Run ' + actFullName);
            var actDesc = action.description || '';
            var icon = isJob ? 'bi bi-play-circle' : 'bi bi-lightning-charge';
            behaviourBody += '<div class="entity-detail-item"><button type="button" onclick="openEntityActionModal(\'' +
                esc(entity.id) + '\', \'' + esc(actFullName) + '\', \'' + esc(actLabel) + '\', \'' + esc(actDesc) +
                '\')" class="btn btn-sm btn-outline-primary w-100" title="' + esc(actTitle) + '">' +
                '<i class="' + icon + ' me-1"></i>' + esc(actLabel) + '</button></div>';
            behaviourCount += 1;
        });
        if (nodeRules.length > 0 && typeof renderBusinessRuleSection === 'function') {
            var ruleBody = renderBusinessRuleSection(entity.id, nodeRules);
            if (ruleBody) {
                behaviourBody += ruleBody;
                behaviourCount += nodeRules.length;
            }
        }
        if (behaviourBody) {
            html += _sec('bi bi-lightning', 'Behaviour (' + behaviourCount + ')', behaviourBody);
        }

        var bridges = (entityMapping && entityMapping.bridges) || (classInfo && classInfo.bridges) || [];
        if (bridges.length > 0) {
            var bridgeBody = '';
            bridges.forEach(function (bridge) {
                var tgtDom = bridge.target_domain || bridge.target_project || '';
                var targetEntityUri = actualIdValue
                    ? (bridge.target_class_uri || '') + '#' + actualIdValue
                    : (bridge.target_class_uri || '');
                var resolveUrl = '/resolve?uri=' + encodeURIComponent(targetEntityUri) +
                    '&domain=' + encodeURIComponent(tgtDom);
                var tooltip = bridge.label || ('Navigate to ' + (bridge.target_class_name || '') + ' in ' + tgtDom);
                var safeDom = esc(tgtDom).replace(/'/g, "\\'");
                var onClickSpinner = "if(typeof showDomainLoading===&#39;function&#39;){showDomainLoading(&#39;Loading " + safeDom + "...&#39;);}";
                bridgeBody += '<div class="entity-detail-item">' +
                    '<a href="' + esc(resolveUrl) + '" onclick="' + onClickSpinner + '" class="btn btn-sm btn-outline-primary w-100 text-start" title="' + esc(tooltip) + '">' +
                    '<i class="bi bi-signpost-2 me-1"></i>' +
                    '<span class="fw-semibold">' + esc(bridge.target_class_name || '') + '</span>' +
                    '<small class="text-muted ms-1"><i class="bi bi-box ms-1 me-1"></i>' + esc(tgtDom) + '</small>' +
                    '<i class="bi bi-box-arrow-up-right ms-auto float-end mt-1"></i>' +
                    '</a></div>';
            });
            html += _sec('bi bi-signpost-2', 'Bridges (' + bridges.length + ')', bridgeBody);
        }

        var outgoingRels = (typeof d3LinksData !== 'undefined' && d3LinksData) ? d3LinksData.filter(function (l) {
            return (typeof l.source === 'object' ? l.source.id : l.source) === entity.id;
        }) : [];
        var incomingRels = (typeof d3LinksData !== 'undefined' && d3LinksData) ? d3LinksData.filter(function (l) {
            return (typeof l.target === 'object' ? l.target.id : l.target) === entity.id;
        }) : [];

        if (outgoingRels.length > 0) {
            var outBody = '';
            outgoingRels.forEach(function (rel) {
                var targetId = typeof rel.target === 'object' ? rel.target.id : rel.target;
                var targetNode = d3NodesData.find(function (n) { return n.id === targetId; });
                var targetLabel = targetNode ? ((typeof getDisplayLabel === 'function') ? getDisplayLabel(targetNode) : (targetNode.label || '')) : _extractLocalName(targetId);
                var targetIcon = targetNode ? ((typeof getEntityIcon === 'function') ? getEntityIcon(targetNode) : '🔷') : '🔷';
                var outPredInfo = (typeof findOntologyProperty === 'function') ? findOntologyProperty(rel.predicate) : null;
                var outPredLabel = (outPredInfo && (outPredInfo.label || outPredInfo.name)) ? (outPredInfo.label || outPredInfo.name) : rel.predicate;
                outBody += '<div class="entity-relationship-item">' +
                    '<span class="rel-direction">→</span> ' +
                    '<span class="rel-predicate">' + esc(outPredLabel) + '</span> ' +
                    '<span class="rel-direction">→</span> ' +
                    '<span class="rel-target" onclick="SigmaGraph.selectEntity(\'' + esc(targetId) + '\')">' + targetIcon + ' ' + esc(targetLabel) + '</span></div>';
            });
            html += _sec('bi bi-arrow-right-circle', 'Outgoing (' + outgoingRels.length + ')', outBody);
        }

        if (incomingRels.length > 0) {
            var inBody = '';
            incomingRels.forEach(function (rel) {
                var sourceId = typeof rel.source === 'object' ? rel.source.id : rel.source;
                var sourceNode = d3NodesData.find(function (n) { return n.id === sourceId; });
                var sourceLabel = sourceNode ? ((typeof getDisplayLabel === 'function') ? getDisplayLabel(sourceNode) : (sourceNode.label || '')) : _extractLocalName(sourceId);
                var sourceIcon = sourceNode ? ((typeof getEntityIcon === 'function') ? getEntityIcon(sourceNode) : '🔷') : '🔷';
                var inPredInfo = (typeof findOntologyProperty === 'function') ? findOntologyProperty(rel.predicate) : null;
                var inPredLabel = (inPredInfo && (inPredInfo.label || inPredInfo.name)) ? (inPredInfo.label || inPredInfo.name) : rel.predicate;
                inBody += '<div class="entity-relationship-item">' +
                    '<span class="rel-target" onclick="SigmaGraph.selectEntity(\'' + esc(sourceId) + '\')">' + sourceIcon + ' ' + esc(sourceLabel) + '</span> ' +
                    '<span class="rel-direction">→</span> ' +
                    '<span class="rel-predicate">' + esc(inPredLabel) + '</span> ' +
                    '<span class="rel-direction">→</span></div>';
            });
            html += _sec('bi bi-arrow-left-circle', 'Incoming (' + incomingRels.length + ')', inBody);
        }

        var fromKey = _typeGroupLayout && _typeGroupLayout.memberToKey[nodeId];
        if (fromKey) html += _typeGroupActions(_typeGroupLayout.groups[fromKey]);

        var _dNid = esc(nodeId).replace(/'/g, "\\'");
        var _dNlbl = esc(displayLabel).replace(/'/g, "\\'");
        html += '<div class="entity-detail-section">' +
            '<button class="btn btn-sm btn-outline-primary w-100" onclick="SigmaGraph.discussNode(\'' + _dNid + '\', \'' + _dNlbl + '\')">' +
            '<i class="bi bi-chat-dots me-1"></i>Discuss this entity</button></div>';

        el.innerHTML = html;
    }

    function _showEdgeDetails(edgeId) {
        var el = document.getElementById('sgDetailsContent');
        if (!el || !_graph) return;
        var attrs = _graph.getEdgeAttributes(edgeId);
        var data = attrs._data || {};
        var source = _graph.source(edgeId);
        var target = _graph.target(edgeId);

        var esc = (typeof escapeHtml === 'function') ? escapeHtml : _esc;

        var sourceNode = (typeof d3NodesData !== 'undefined') ? d3NodesData.find(function (n) { return n.id === source; }) : null;
        var targetNode = (typeof d3NodesData !== 'undefined') ? d3NodesData.find(function (n) { return n.id === target; }) : null;

        var predicateUri = data.predicate || attrs.label || '';
        var predicateLocalName = predicateUri.indexOf('#') >= 0 ? predicateUri.split('#').pop() :
            predicateUri.indexOf('/') >= 0 ? predicateUri.split('/').pop() : predicateUri;
        var _propInfo = (typeof findOntologyProperty === 'function') ? findOntologyProperty(predicateUri) : null;
        var predicateLabel = (_propInfo && (_propInfo.label || _propInfo.name)) ? (_propInfo.label || _propInfo.name) : predicateLocalName;

        var sourceIcon = sourceNode ? ((typeof getEntityIcon === 'function') ? getEntityIcon(sourceNode) : '📦') : '📦';
        var targetIcon = targetNode ? ((typeof getEntityIcon === 'function') ? getEntityIcon(targetNode) : '📦') : '📦';
        var sourceLabel = sourceNode ? ((typeof getDisplayLabel === 'function') ? getDisplayLabel(sourceNode) : (sourceNode.label || 'Unknown')) : 'Unknown';
        var targetLabel = targetNode ? ((typeof getDisplayLabel === 'function') ? getDisplayLabel(targetNode) : (targetNode.label || 'Unknown')) : 'Unknown';

        var html = '<div class="entity-detail-header">' +
            '<span class="entity-detail-icon">🔗</span>' +
            '<div class="entity-detail-title"><h6>' + esc(predicateLabel) + '</h6><small>Relationship</small></div></div>';

        html += '<div class="entity-detail-section"><h6><i class="bi bi-card-list"></i> Relationship Info</h6>' +
            '<div class="entity-detail-item"><span class="detail-key">Name</span><span class="detail-value">' + esc(predicateLabel) + '</span></div>' +
            '<div class="entity-detail-item"><span class="detail-key">URI</span><span class="detail-value small" style="word-break: break-all;">' + esc(predicateUri) + '</span></div></div>';

        if (typeof relationshipMappings !== 'undefined' && relationshipMappings) {
            var predLower = predicateLabel.toLowerCase();
            var relMapping = relationshipMappings[predLower] ||
                Object.values(relationshipMappings).find(function (m) { return m.predicate && m.predicate.toLowerCase().indexOf(predLower) >= 0; });
            if (relMapping) {
                var mappingAttrs = [];
                if (relMapping.sourceTable) mappingAttrs.push({ key: 'Source Table', value: relMapping.sourceTable });
                if (relMapping.targetTable) mappingAttrs.push({ key: 'Target Table', value: relMapping.targetTable });
                if (relMapping.joinColumn) mappingAttrs.push({ key: 'Join Column', value: relMapping.joinColumn });
                if (relMapping.sourceColumn) mappingAttrs.push({ key: 'Source Column', value: relMapping.sourceColumn });
                if (relMapping.targetColumn) mappingAttrs.push({ key: 'Target Column', value: relMapping.targetColumn });
                if (mappingAttrs.length > 0) {
                    html += '<div class="entity-detail-section"><h6><i class="bi bi-database"></i> Mapping Info</h6>';
                    mappingAttrs.forEach(function (attr) {
                        html += '<div class="entity-detail-item"><span class="detail-key">' + esc(attr.key) + '</span><span class="detail-value">' + esc(attr.value) + '</span></div>';
                    });
                    html += '</div>';
                }
            }
        }

        html += '<div class="entity-detail-section"><h6><i class="bi bi-box-arrow-right"></i> Source Entity</h6>' +
            '<div class="entity-relationship-item" style="cursor:pointer;" onclick="SigmaGraph.selectEntity(\'' + esc(source) + '\')">' +
            '<span class="me-2">' + sourceIcon + '</span><span class="rel-target">' + esc(sourceLabel) + '</span></div></div>';

        html += '<div class="entity-detail-section"><h6><i class="bi bi-box-arrow-in-right"></i> Target Entity</h6>' +
            '<div class="entity-relationship-item" style="cursor:pointer;" onclick="SigmaGraph.selectEntity(\'' + esc(target) + '\')">' +
            '<span class="me-2">' + targetIcon + '</span><span class="rel-target">' + esc(targetLabel) + '</span></div></div>';

        html += '<div class="entity-detail-section"><h6><i class="bi bi-diagram-3"></i> Triple Pattern</h6>' +
            '<div class="p-2 bg-light rounded small"><div class="d-flex align-items-center justify-content-between flex-wrap gap-1">' +
            '<span class="badge bg-success">' + sourceIcon + ' ' + esc(sourceLabel) + '</span>' +
            ' <i class="bi bi-arrow-right text-muted"></i> ' +
            '<span class="badge bg-primary">' + esc(predicateLabel) + '</span>' +
            ' <i class="bi bi-arrow-right text-muted"></i> ' +
            '<span class="badge bg-info">' + targetIcon + ' ' + esc(targetLabel) + '</span>' +
            '</div></div></div>';

        var _dSrc = esc(source).replace(/'/g, "\\'");
        var _dPred = esc(predicateUri).replace(/'/g, "\\'");
        var _dTgt = esc(target).replace(/'/g, "\\'");
        var _dPlbl = esc(predicateLabel).replace(/'/g, "\\'");
        html += '<div class="entity-detail-section">' +
            '<button class="btn btn-sm btn-outline-primary w-100" onclick="SigmaGraph.discussEdge(\'' + _dSrc + '\', \'' + _dPred + '\', \'' + _dTgt + '\', \'' + _dPlbl + '\')">' +
            '<i class="bi bi-chat-dots me-1"></i>Discuss this relationship</button></div>';

        el.innerHTML = html;
    }

    function _findAttrValue(attrs, columnName) {
        if (typeof findAttributeValue === 'function') {
            var map = new Map(Object.entries(attrs));
            return findAttributeValue(map, columnName);
        }
        if (attrs[columnName]) return attrs[columnName];
        var lower = columnName.toLowerCase();
        for (var k in attrs) { if (k.toLowerCase() === lower) return attrs[k]; }
        return null;
    }

    function _esc(t) {
        if (t == null) return '';
        var d = document.createElement('div');
        d.textContent = String(t);
        return d.innerHTML;
    }

    // -----------------------------------------------------------
    // Stats & Types panels
    // -----------------------------------------------------------
    function _updateStats() {
        if (!_graph) return;
        var nodeEl = document.getElementById('sgNodeCount');
        var edgeEl = document.getElementById('sgEdgeCount');
        var statsEl = document.getElementById('sgStats');
        if (nodeEl) nodeEl.textContent = _graph.order + ' entities';
        if (edgeEl) edgeEl.textContent = _graph.size + ' relationships';
        if (statsEl) {
            statsEl.classList.remove('d-none');
            statsEl.classList.add('d-flex');
        }
    }

    function _populateTypes() {
        var entityCont = document.getElementById('sgEntityTypeFilters');
        var relCont = document.getElementById('sgRelTypeFilters');
        if (!entityCont || !relCont || !_graph) return;

        // Entity types
        var types = {};
        _graph.forEachNode(function (n, attrs) {
            var t = attrs.entityType || 'Unknown';
            types[t] = (types[t] || 0) + 1;
        });
        var eHtml = '';
        Object.keys(types).sort().forEach(function (t) {
            var active = _visibleTypes.has(t);
            var color = _colorForType(t);
            var icon = _iconForType(t);
            eHtml += '<button class="btn btn-sm me-1 mb-1 ' + (active ? '' : 'btn-outline-secondary') + '" '
                + 'style="' + (active ? 'background:' + color + ';color:#fff;border-color:' + color : '') + '" '
                + 'onclick="SigmaGraph.toggleType(\'' + _esc(t) + '\')">'
                + icon + ' ' + _esc(t) + ' <span class="badge bg-light text-dark">' + types[t] + '</span></button>';
        });
        entityCont.innerHTML = eHtml || '<span class="text-muted small">No entities loaded</span>';

        // Edge types
        var rels = {};
        _graph.forEachEdge(function (e, attrs) {
            var p = attrs.predicateKey || attrs.label || 'unknown';
            rels[p] = (rels[p] || 0) + 1;
        });
        var rHtml = '';
        Object.keys(rels).sort().forEach(function (r) {
            var active = _visibleEdgeTypes.has(r);
            rHtml += '<button class="btn btn-sm me-1 mb-1 ' + (active ? 'btn-outline-info' : 'btn-outline-secondary') + '" '
                + 'onclick="SigmaGraph.toggleEdgeType(\'' + _esc(r) + '\')">'
                + _esc(r) + ' <span class="badge bg-light text-dark">' + rels[r] + '</span></button>';
        });
        relCont.innerHTML = rHtml || '<span class="text-muted small">No relationships loaded</span>';
    }

    // Name the advanced filters that differ from the defaults. The section is
    // closed most of the time, so a filter would otherwise apply unnoticed.
    function _updateActiveFilters() {
        var box = document.getElementById('sgActiveFilters');
        var text = document.getElementById('sgActiveFiltersText');
        if (!box || !text) return;
        var active = [];
        [['sgFilterEntityType', ''], ['sgFilterMatchType', 'contains']].forEach(function (filter) {
            var sel = document.getElementById(filter[0]);
            var option = sel && sel.value !== filter[1] && sel.selectedOptions[0];
            if (option) active.push(option.textContent.trim());
        });
        text.textContent = active.join(' · ');
        box.classList.toggle('d-none', !active.length);
    }

    function _resetSearchFilters() {
        var type = document.getElementById('sgFilterEntityType');
        if (type) type.value = '';
        var match = document.getElementById('sgFilterMatchType');
        if (match) match.value = 'contains';
        _updateActiveFilters();
    }

    async function _populateFilterEntityTypes() {
        var sel = document.getElementById('sgFilterEntityType');
        if (!sel) return;

        // If the graph filter is active and we have loaded nodes, use those
        if (_graphFilterActive) {
            var nodes = (typeof d3NodesData !== 'undefined' && d3NodesData) ? d3NodesData : [];
            if (nodes.length > 0) {
                var types = {};
                nodes.forEach(function (n) { var t = n.type || 'Unknown'; types[t] = (types[t] || 0) + 1; });
                var html = '<option value="">All</option>';
                Object.keys(types).sort().forEach(function (t) {
                    html += '<option value="' + _esc(t) + '">' + _iconForType(t) + ' ' + _esc(t) + '</option>';
                });
                sel.innerHTML = html;
                _updateActiveFilters();
                return;
            }
        }

        // Fill from the ontology first: instant, no graph query. Then narrow to
        // the types that have instances from the server's cached stats. The
        // cache is cleared by every build, so it matches the current graph;
        // forcing a refresh here recounted the whole store on every open.
        sel.innerHTML = '<option value="">Loading types...</option>';
        _updateActiveFilters();
        var ontologyTypes = await _ontologyEntityTypes();
        if (ontologyTypes.length > 0) _renderStatsDropdown(sel, ontologyTypes);
        try {
            var resp = await fetch('/dtwin/sync/stats', { credentials: 'same-origin' });
            var stats = await resp.json();
            if (stats.success && stats.entity_types && stats.entity_types.length > 0) {
                _cachedStats = stats.entity_types;
                _renderStatsDropdown(sel, _cachedStats);
            } else if (ontologyTypes.length === 0) {
                sel.innerHTML = '<option value="">All</option>';
            }
        } catch (err) {
            console.warn('[SigmaGraph] Failed to load stats for entity types:', err);
            if (ontologyTypes.length === 0) sel.innerHTML = '<option value="">All</option>';
        }
    }

    async function _ontologyEntityTypes() {
        try {
            var resp = await fetch('/ontology/get-loaded-ontology', { credentials: 'same-origin' });
            if (!resp.ok) return [];
            var data = await resp.json();
            var classes = (data.ontology && data.ontology.classes) || [];
            return classes
                .filter(function (c) { return c && c.uri; })
                .map(function (c) { return { uri: c.uri }; })
                .sort(function (a, b) { return a.uri.localeCompare(b.uri); });
        } catch (err) {
            return [];
        }
    }

    function _renderStatsDropdown(sel, entityTypes) {
        // Re-rendered when the stats arrive: keep what the user already picked.
        var previous = sel.value;
        var html = '<option value="">All</option>';
        var sorted = (entityTypes || []).map(function (et) {
            var uri = (et && et.uri) || '';
            var shortName = uri.indexOf('#') >= 0 ? uri.split('#').pop() :
                            uri.indexOf('/') >= 0 ? uri.split('/').pop() : uri;
            return { uri: uri, shortName: shortName };
        }).sort(function (a, b) {
            return a.shortName.localeCompare(b.shortName, undefined, { sensitivity: 'base' });
        });
        sorted.forEach(function (item) {
            html += '<option value="' + _esc(item.uri) + '">' + _iconForType(item.uri) + ' ' + _esc(item.shortName) + '</option>';
        });
        sel.innerHTML = html;
        if (previous && Array.prototype.some.call(sel.options, function (o) { return o.value === previous; })) {
            sel.value = previous;
        }
        _updateActiveFilters();
    }

    // -- Seed preview modal state ---------------------------------------
    var _seedData = [];
    var _seedSearchTerm = '';

    var _TYPE_COLORS = [
        '#6366F1', '#EC4899', '#14B8A6', '#F59E0B', '#EF4444',
        '#3B82F6', '#8B5CF6', '#10B981', '#F97316', '#06B6D4',
    ];
    var _typeColorMap = {};
    var _typeColorIdx = 0;

    function _typeColor(typeName) {
        if (!_typeColorMap[typeName]) {
            _typeColorMap[typeName] = _TYPE_COLORS[_typeColorIdx % _TYPE_COLORS.length];
            _typeColorIdx++;
        }
        return _typeColorMap[typeName];
    }

    function _updateSeedSelectedCount() {
        var checks = document.querySelectorAll('#sgSeedTableBody .sg-seed-check');
        var checked = 0;
        checks.forEach(function (c) { if (c.checked) checked++; });
        var el = document.getElementById('sgSeedSelectedCount');
        if (el) el.textContent = checked;
        var btn = document.getElementById('sgSeedExploreBtn');
        if (btn) btn.disabled = (checked === 0);
    }

    function _renderSeedTable() {
        var tbody = document.getElementById('sgSeedTableBody');
        if (!tbody) return;
        var filter = _seedSearchTerm.toLowerCase();
        var html = '';
        for (var i = 0; i < _seedData.length; i++) {
            var s = _seedData[i];
            if (filter && s.label.toLowerCase().indexOf(filter) < 0 &&
                s.type.toLowerCase().indexOf(filter) < 0 &&
                s.uri.toLowerCase().indexOf(filter) < 0) {
                continue;
            }
            var color = _typeColor(s.type);
            var shortUri = s.uri.length > 60 ? '...' + s.uri.slice(-57) : s.uri;
            html += '<tr style="cursor:pointer;">'
                + '<td><input class="form-check-input sg-seed-check" type="checkbox" data-uri="' + _esc(s.uri) + '" onchange="SigmaGraph.updateSeedSelection()"></td>'
                + '<td><span class="badge sg-type-badge" style="background:' + color + ';">' + _esc(s.type) + '</span></td>'
                + '<td class="small">' + _esc(s.label) + '</td>'
                + '<td class="small text-muted text-truncate" style="max-width:200px;" title="' + _esc(s.uri) + '">' + _esc(shortUri) + '</td>'
                + '</tr>';
        }
        tbody.innerHTML = html || '<tr><td colspan="4" class="text-center text-muted small py-3">No matches</td></tr>';

        if (!tbody._rowClickBound) {
            tbody.addEventListener('click', function (e) {
                if (e.target.tagName === 'INPUT') return;
                var tr = e.target.closest('tr');
                if (!tr) return;
                var cb = tr.querySelector('.sg-seed-check');
                if (cb) {
                    cb.checked = !cb.checked;
                    _updateSeedSelectedCount();
                }
            });
            tbody._rowClickBound = true;
        }

        _updateSeedSelectedCount();
    }

    function _toggleSeedSelectAll() {
        var allCb = document.getElementById('sgSeedSelectAll');
        var checked = allCb ? allCb.checked : true;
        document.querySelectorAll('#sgSeedTableBody .sg-seed-check').forEach(function (c) {
            c.checked = checked;
        });
        _updateSeedSelectedCount();
    }

    function _filterSeedTable() {
        _seedSearchTerm = (document.getElementById('sgSeedQuickFilter')?.value || '').trim();
        _renderSeedTable();
    }

    async function _fetchWithTimeout(url, options, timeoutMs, timeoutLabel) {
        var ms = Number(timeoutMs || 0);
        if (!ms || ms <= 0 || typeof AbortController === 'undefined') {
            return fetch(url, options);
        }
        var controller = new AbortController();
        var timer = setTimeout(function () {
            controller.abort();
        }, ms);
        try {
            var requestOptions = Object.assign({}, options || {}, { signal: controller.signal });
            return await fetch(url, requestOptions);
        } catch (err) {
            if (err && err.name === 'AbortError') {
                throw new Error((timeoutLabel || 'Request timed out') + ' after ' + Math.round(ms / 1000) + 's');
            }
            throw err;
        } finally {
            clearTimeout(timer);
        }
    }

    async function _parseJsonResponse(resp, contextLabel) {
        var raw = '';
        try {
            raw = await resp.text();
        } catch (_e) {
            raw = '';
        }

        var data = null;
        if (raw) {
            try {
                data = JSON.parse(raw);
            } catch (_e) {
                data = null;
            }
        }

        if (!resp.ok) {
            // A structured backend error (e.g. a missing simulation sandbox)
            // carries its own actionable message — surface it before falling
            // back to the generic gateway-timeout text, which only applies to a
            // bodiless proxy 502.
            if (data && typeof data === 'object' && data.message) {
                throw new Error(data.message);
            }
            if (resp.status === 502 && /graph expansion/i.test(contextLabel || '')) {
                throw new Error('Graph expansion exceeded gateway time limit. Reduce Depth/Max entities and retry.');
            }
            var detail = (raw || '').trim();
            if (detail) {
                detail = detail.replace(/\s+/g, ' ');
                if (detail.length > 220) detail = detail.slice(0, 220) + '...';
                throw new Error((contextLabel || 'Request failed') + ': ' + detail);
            }
            throw new Error((contextLabel || 'Request failed') + ' (' + resp.status + ')');
        }

        if (data === null) {
            var nonJson = (raw || '').trim();
            if (nonJson) {
                nonJson = nonJson.replace(/\s+/g, ' ');
                if (nonJson.length > 180) nonJson = nonJson.slice(0, 180) + '...';
                throw new Error((contextLabel || 'Request failed') + ': non-JSON response (' + nonJson + ')');
            }
            throw new Error((contextLabel || 'Request failed') + ': empty response');
        }
        return data;
    }

    function _getSelectedSeedUris() {
        var uris = [];
        document.querySelectorAll('#sgSeedTableBody .sg-seed-check:checked').forEach(function (c) {
            uris.push(c.getAttribute('data-uri'));
        });
        return uris;
    }

    // -- Phase 1: preview search ----------------------------------------
    async function _executeGraphSearch() {
        var entityType = (document.getElementById('sgFilterEntityType')?.value || '').trim();
        var matchType = document.getElementById('sgFilterMatchType')?.value || 'contains';
        var searchValue = (document.getElementById('sgFilterValue')?.value || '').trim();

        if (!searchValue && !entityType) return;
        // Other pages set the filters without firing a change event.
        _updateActiveFilters();

        // Start at Search; the seed-selection modal lifecycle pauses this timer.
        _resetSearchTiming();
        _searchTimerStart();
        _showGraphLoading('Searching…');
        _clearPathHighlight(false);

        try {
            var previewStartedAt = performance.now();
            var resp = await _fetchWithTimeout('/dtwin/sync/filter', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(_withGraphSource({
                    phase: 'preview',
                    entity_type: entityType,
                    field: 'any',
                    match_type: matchType,
                    value: searchValue,
                })),
                credentials: 'same-origin'
            }, 45000, 'Search request timed out');
            var data = await _parseJsonResponse(resp, 'Search request failed');
            _searchTiming.previewMs = performance.now() - previewStartedAt;

            if (!data.success) {
                _hideGraphLoading();
                if (typeof showNotification === 'function') {
                    showNotification(data.message || 'Search failed.', 'error');
                }
                return;
            }

            var seeds = data.seeds || [];
            if (seeds.length === 0) {
                var noResultMsg = data.message || 'No entities found matching the filter criteria.';
                _hideGraphLoading();
                if (typeof showInfoDialog === 'function') {
                    showInfoDialog({ title: 'No results', message: noResultMsg, icon: 'search' });
                }
                return;
            }

            // Single result: skip the selection modal and render directly
            if (seeds.length === 1) {
                _setGraphLoadingStep('1 entity found — expanding…');
                try {
                    await _expandAndRenderGraph([seeds[0].uri]);
                } catch (err) {
                    console.error('[SigmaGraph] single-seed expand error:', err);
                    _hideGraphLoading();
                    if (typeof showNotification === 'function') {
                        showNotification('Graph expansion failed: ' + err.message, 'error');
                    }
                }
                return;
            }

            _seedData = seeds;
            _seedSearchTerm = '';
            _typeColorMap = {};
            _typeColorIdx = 0;
            var quickFilter = document.getElementById('sgSeedQuickFilter');
            if (quickFilter) quickFilter.value = '';
            var selectAll = document.getElementById('sgSeedSelectAll');
            if (selectAll) selectAll.checked = false;

            var countEl = document.getElementById('sgSeedCount');
            if (countEl) countEl.textContent = seeds.length;

            var cappedWarn = document.getElementById('sgSeedCappedWarning');
            var totalEl = document.getElementById('sgSeedTotalCount');
            if (data.capped && cappedWarn) {
                if (totalEl) totalEl.textContent = data.total;
                cappedWarn.classList.remove('d-none');
            } else if (cappedWarn) {
                cappedWarn.classList.add('d-none');
            }

            _renderSeedTable();

            var modalEl = document.getElementById('sgSeedPreviewModal');
            _hideGraphLoading();
            if (modalEl) {
                var modal = bootstrap.Modal.getOrCreateInstance(modalEl);
                _searchTimerPause();
                modal.show();
            }

        } catch (err) {
            console.error('[SigmaGraph] _executeGraphSearch error:', err);
            _hideGraphLoading();
            if (typeof showNotification === 'function') {
                showNotification('Search failed: ' + err.message, 'error');
            }
        }
    }

    // -- Shared expand + render pipeline ----------------------------------
    async function _expandAndRenderGraph(uris, opts) {
        opts = opts || {};
        _lastExpandedSeedUris = uris && uris.length ? uris.slice() : null;
        var maxDepth = parseInt(document.getElementById('sgFilterDepth')?.value || '3');
        var maxEntities = parseInt(document.getElementById('sgMaxEntities')?.value || '5000');
        var highlightTerm = opts.highlightTerm || (document.getElementById('sgFilterValue')?.value || '').trim();

        _showGraphLoading('Expanding ' + uris.length + ' entities…');
        _hideEmptyState();

        var expansionStartedAt = performance.now();
        var resp = await _fetchWithTimeout('/dtwin/sync/filter', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(_withGraphSource({
                phase: 'expand',
                selected_uris: uris,
                include_rels: true,
                depth: maxDepth,
                max_entities: maxEntities,
                per_type_cap: _perTypeCapValue(),
            })),
            credentials: 'same-origin'
        }, 90000, 'Graph expansion timed out');
        var data = await _parseJsonResponse(resp, 'Graph expansion failed');
        _searchTiming.expansionMs = performance.now() - expansionStartedAt;

        if (!data.success) {
            _hideGraphLoading();
            if (typeof showNotification === 'function') {
                showNotification(data.message || 'Expansion failed.', 'error');
            }
            return null;
        }

        if (!data.results || data.results.length === 0) {
            _hideGraphLoading();
            if (typeof showNotification === 'function') {
                showNotification('No triples found for the selected entities.', 'info');
            }
            return null;
        }

        var displayStartedAt = performance.now();
        lastQueryResults = { results: data.results, columns: data.columns };
        _resetTypeGroups(uris, data);

        var libsOk = await _waitForGraphLibs(10000);
        if (!libsOk) {
            _hideGraphLoading();
            if (typeof showNotification === 'function') {
                showNotification('Graph libraries failed to load. Check your network and reload.', 'error');
            }
            return null;
        }

        if (typeof buildGraph === 'function') {
            await buildGraph(data.results, data.columns);
        }

        _graphFilterActive = true;
        _searchMatched = null;
        _searchNeighbors = null;
        _selectedNode = null;
        _hoveredNode = null;
        if (highlightTerm) _pendingHighlightTerm = highlightTerm;
        _setGraphLoadingStep('Rendering graph…');
        await _waitForGraphLoadingPaint();
        _render();

        if (_searchTimerPending) {
            _searchTiming.displayMs = performance.now() - displayStartedAt;
            _searchTiming.totalMs = _searchTimerStop();
            _searchTimerPending = false;
            _showSearchTiming(_searchTiming);
        }

        setTimeout(function () { _applyPendingHighlight(); }, 200);

        var clearBtn = document.getElementById('sgClearGraphFilterBtn');
        if (clearBtn) {
            clearBtn.classList.remove('d-none');
            clearBtn.classList.add('d-inline-block');
        }

        return data;
    }

    function _hideSeedPreviewModal() {
        var modalEl = document.getElementById('sgSeedPreviewModal');
        if (!modalEl) return Promise.resolve();

        var modal = bootstrap.Modal.getInstance(modalEl);
        if (!modal || !modalEl.classList.contains('show')) {
            return Promise.resolve();
        }

        return new Promise(function (resolve) {
            modalEl.addEventListener('hidden.bs.modal', resolve, { once: true });
            modal.hide();
        });
    }

    // -- Phase 2: expand selected seeds ---------------------------------
    async function _expandSelectedSeeds() {
        var selectedUris = _getSelectedSeedUris();
        if (selectedUris.length === 0) return;

        await _hideSeedPreviewModal();
        _searchTimerResume();

        try {
            await _expandAndRenderGraph(selectedUris);
        } catch (err) {
            console.error('[SigmaGraph] _expandSelectedSeeds error:', err);
            _hideGraphLoading();
            if (typeof showNotification === 'function') {
                showNotification('Graph expansion failed: ' + err.message, 'error');
            }
        }
    }

    function _clearGraphFilter() {
        _graphFilterActive = false;
        _searchMatched = null;
        _searchNeighbors = null;
        _pathHighlightNodes = null;
        _pathHighlightEdges = null;
        _highlightedSeeds = null;
        _pendingHighlightTerm = null;
        _selectedNode = null;
        _hoveredNode = null;

        if (_renderer) {
            try { _renderer.kill(); } catch (_) {}
            _renderer = null;
        }
        _graph = null;
        d3NodesData = [];
        d3LinksData = [];

        var clearBtn = document.getElementById('sgClearGraphFilterBtn');
        if (clearBtn) {
            clearBtn.classList.add('d-none');
            clearBtn.classList.remove('d-inline-block');
        }
        var val = document.getElementById('sgFilterValue');
        if (val) val.value = '';
        _resetSearchFilters();

        var statsEl = document.getElementById('sgStats');
        if (statsEl) {
            statsEl.classList.add('d-none');
            statsEl.classList.remove('d-flex');
        }

        _showPlaceholder();
        _showEmptyState();
    }

    // -----------------------------------------------------------
    // Context menu + Find popup
    // -----------------------------------------------------------
    function _resolveNodeMeta(nodeId) {
        if (!_graph) return { bridges: [], dashboardUrl: null, dashboardParams: {}, dataset: null, actions: [], entity: {}, actualIdValue: '' };
        var attrs = _graph.getNodeAttributes(nodeId);
        if (attrs._isGroup || attrs._isClusterNode || attrs._isTypeGroup) return { bridges: [], dashboardUrl: null, dashboardParams: {}, dataset: null, actions: [], entity: {}, actualIdValue: '' };
        var entity = attrs._data || {};

        var entityMapping = null;
        var typeLower = (entity.type || '').toLowerCase();
        if (!entity.virtual) {
            if (typeof entityMappings !== 'undefined') {
                entityMapping = entityMappings[typeLower] || (typeof findMappingByType === 'function' ? findMappingByType(entity.type) : null);
            }
            if (!entityMapping && entity.typeUri && typeof findMappingByType === 'function') entityMapping = findMappingByType(entity.typeUri);
            if (!entityMapping && entity.id && typeof findMappingByUri === 'function') entityMapping = findMappingByUri(entity.id);
        }

        var classInfo = null;
        if (entityMapping) {
            if (entityMapping.className && typeof findOntologyClass === 'function') classInfo = findOntologyClass(entityMapping.className) || findOntologyClass(entityMapping.classUri);
            else if (entityMapping.classUri && typeof findOntologyClass === 'function') classInfo = findOntologyClass(entityMapping.classUri);
        } else if (entity.typeUri && typeof findOntologyClass === 'function') {
            classInfo = findOntologyClass(entity.typeUri);
        }
        if (!classInfo && entity.type && typeof findOntologyClass === 'function') classInfo = findOntologyClass(entity.type);

        var actualIdValue = entity.instanceId;
        if (entityMapping && entityMapping.idColumn) {
            var allAttributes = {};
            if (entity.attributes) Object.entries(entity.attributes).forEach(function (kv) { if (kv[1]) allAttributes[kv[0]] = kv[1]; });
            actualIdValue = _findAttrValue(allAttributes, entityMapping.idColumn) || entity.instanceId;
        }

        var bridges = (entityMapping && entityMapping.bridges) || (classInfo && classInfo.bridges) || [];
        var dashboardUrl = (entityMapping && entityMapping.dashboard) || (classInfo && classInfo.dashboard) || null;
        var dashboardParams = (entityMapping && entityMapping.dashboardParams) || (classInfo && classInfo.dashboardParams) || {};
        var datasets = (entityMapping && entityMapping.datasets)
            || (classInfo && classInfo.datasets)
            || null;
        if (!datasets || !datasets.length) {
            var oneDs = (entityMapping && entityMapping.dataset) || (classInfo && classInfo.dataset) || null;
            datasets = oneDs ? [oneDs] : [];
        }
        var dataset = datasets[0] || null;
        var actions = (entityMapping && entityMapping.actions) || (classInfo && classInfo.actions) || [];
        var businessRules = (classInfo && classInfo.businessRules) || [];
        var virtualAttributes = (entityMapping && entityMapping.virtualAttributes) || (classInfo && classInfo.virtualAttributes) || [];
        var shaclShapeCount = (classInfo && classInfo.shaclShapeCount) || 0;

        return { bridges: bridges, dashboardUrl: dashboardUrl, dashboardParams: dashboardParams, datasets: datasets, dataset: dataset, actions: actions, businessRules: businessRules, virtualAttributes: virtualAttributes, shaclShapeCount: shaclShapeCount, entity: entity, actualIdValue: actualIdValue, classInfo: classInfo, entityMapping: entityMapping };
    }

    // Link that opens a virtual entity's context at the version it is pinned to,
    // focused on the entity (served by the /resolve route).
    function _sourceContextUrl(entityUri, domainName, version) {
        var url = '/resolve?uri=' + encodeURIComponent(entityUri) + '&domain=' + encodeURIComponent(domainName);
        if (version) url += '&version=' + encodeURIComponent(version);
        return url;
    }

    function _showNodeContextMenu(nodeId, mouseEvent) {
        _hideContextMenu();
        var nodeMenu = document.getElementById('sgNodeContextMenu');
        if (!nodeMenu) return;
        var esc = (typeof escapeHtml === 'function') ? escapeHtml : _esc;
        var meta = _resolveNodeMeta(nodeId);
        var items = '';

        var nodeAttrs = _graph ? _graph.getNodeAttributes(nodeId) : null;
        var isVirtualNode = !!(nodeAttrs && (nodeAttrs._isGroup || nodeAttrs._isClusterNode || nodeAttrs._isTypeGroup));
        if (!isVirtualNode) {
            items += '<div class="ctx-item" data-sg-node-action="find-path-from" data-uri="' + esc(nodeId) + '">' +
                '<i class="bi bi-signpost-split"></i> Find path (From)</div>';
            items += '<div class="ctx-item" data-sg-node-action="find-path-to" data-uri="' + esc(nodeId) + '">' +
                '<i class="bi bi-signpost-2"></i> Find path (To)</div>';
            var menuDepth = 1;
            var hopLabel = menuDepth + ' hop' + (menuDepth > 1 ? 's' : '');
            items += '<div class="ctx-divider"></div>';
            items += '<div class="ctx-header">Graph</div>';
            items += '<div class="ctx-item" data-sg-node-action="expandHop" ' +
                'data-uri="' + esc(nodeId) + '" data-depth="' + menuDepth + '">' +
                '<i class="bi bi-diagram-3"></i> Expand neighbours (' + hopLabel + ')</div>';
        }

        if (meta.dashboardUrl) {
            var allAttributes = {};
            if (meta.entity.attributes) Object.entries(meta.entity.attributes).forEach(function (kv) { if (kv[1]) allAttributes[kv[0]] = kv[1]; });
            var paramValues = {};
            Object.entries(meta.dashboardParams).forEach(function (kv) {
                var paramKeyword = kv[0], mapping = kv[1];
                var attrName = (typeof mapping === 'object') ? mapping.attribute : mapping;
                var pageId = (typeof mapping === 'object') ? (mapping.pageId || '') : '';
                var widgetId = (typeof mapping === 'object') ? (mapping.widgetId || '') : '';
                var value = (attrName === '__ID__') ? meta.actualIdValue : _findAttrValue(allAttributes, attrName);
                if (value) paramValues[paramKeyword] = { value: value, pageId: pageId, widgetId: widgetId };
            });
            var dashUrl = (typeof buildDashboardUrl === 'function') ? buildDashboardUrl(meta.dashboardUrl, meta.actualIdValue, paramValues) : meta.dashboardUrl;
            var className = (meta.classInfo && (meta.classInfo.label || meta.classInfo.name)) || (meta.entityMapping && meta.entityMapping.className) || '';
            if (items) items += '<div class="ctx-divider"></div>';
            items += '<div class="ctx-header">Dashboard</div>';
            items += '<div class="ctx-item" data-sg-node-action="dashboard" data-url="' + esc(dashUrl) + '" data-class="' + esc(className) + '" data-id="' + esc(meta.actualIdValue || '') + '">' +
                '<i class="bi bi-speedometer2"></i> View Dashboard</div>';
        }

        var menuDatasets = (meta.datasets || []).filter(function (d) {
            return d && (d.fullName || d.asset);
        });
        if (!menuDatasets.length && meta.dataset && (meta.dataset.fullName || meta.dataset.asset)) {
            menuDatasets = [meta.dataset];
        }
        if (menuDatasets.length && meta.entity && meta.entity.id) {
            var dsClassName = (meta.classInfo && (meta.classInfo.label || meta.classInfo.name)) || (meta.entityMapping && meta.entityMapping.className) || '';
            if (items) items += '<div class="ctx-divider"></div>';
            items += '<div class="ctx-header">Datasets</div>';
            items += '<div class="ctx-item" data-sg-node-action="dataset-preview" data-uri="' + esc(meta.entity.id) +
                '" data-class="' + esc(dsClassName) + '" data-id="' + esc(meta.actualIdValue || '') + '">' +
                '<i class="bi bi-table"></i> Dataset preview</div>';
        }

        var ctxActions = meta.actions || [];
        var ctxRules = meta.businessRules || [];
        var behaviourItems = '';
        if (ctxActions.length > 0 && meta.entity && meta.entity.id) {
            ctxActions.forEach(function (action) {
                var isJob = typeof _entityActionIsJob === 'function' && _entityActionIsJob(action);
                var actFullName = action.fullName
                    || (isJob ? ('job:' + action.job_id) : [action.catalog, action.schema, action.function].filter(Boolean).join('.'));
                if (!actFullName) return;
                var actLabel = action.job_name || action.function || actFullName;
                var actDesc = action.description || '';
                var icon = isJob ? 'bi bi-play-circle' : 'bi bi-lightning-charge';
                behaviourItems += '<div class="ctx-item" data-sg-node-action="action-invoke" data-uri="' + esc(meta.entity.id) +
                    '" data-action="' + esc(actFullName) + '" data-label="' + esc(actLabel) +
                    '" data-description="' + esc(actDesc) + '">' +
                    '<i class="' + icon + '"></i> ' + esc(actLabel) + '</div>';
            });
        }
        if (ctxRules.length > 0 && meta.entity && meta.entity.id
            && (typeof canRunBusinessRules !== 'function' || canRunBusinessRules())) {
            ctxRules.forEach(function (rule) {
                if (!rule || !rule.name) return;
                behaviourItems += '<div class="ctx-item" data-sg-node-action="business-rule" data-uri="' + esc(meta.entity.id) +
                    '" data-rule="' + esc(rule.name) + '">' +
                    '<i class="bi bi-diagram-3"></i> ' + esc(rule.name) + '</div>';
            });
        }
        if (behaviourItems) {
            if (items) items += '<div class="ctx-divider"></div>';
            items += '<div class="ctx-header">Behaviour</div>' + behaviourItems;
        }

        // Shortcut to the detail panel's "Compute all": right-click does not
        // open the panel, so the handler selects the node first.
        var ctxVirtual = meta.virtualAttributes || [];
        if (ctxVirtual.length > 0 && meta.entity && meta.entity.id) {
            var vaCount = ctxVirtual.reduce(function (n, g) { return n + ((g.attributes || []).length); }, 0);
            if (items) items += '<div class="ctx-divider"></div>';
            items += '<div class="ctx-header">Virtual attributes</div>';
            items += '<div class="ctx-item" data-sg-node-action="virtual-attributes" data-uri="' + esc(meta.entity.id) + '">' +
                '<i class="bi bi-magic"></i> Compute virtual attributes (' + vaCount + ')</div>';
        }

        if (meta.shaclShapeCount > 0 && meta.entity && meta.entity.id) {
            if (items) items += '<div class="ctx-divider"></div>';
            items += '<div class="ctx-header">Data quality</div>';
            items += '<div class="ctx-item" data-sg-node-action="shacl-facets" data-uri="' + esc(meta.entity.id) + '">' +
                '<i class="bi bi-shield-check"></i> Data Quality Checks (' + meta.shaclShapeCount + ')</div>';
        }

        if (meta.bridges.length > 0) {
            if (items) items += '<div class="ctx-divider"></div>';
            items += '<div class="ctx-header">Bridges</div>';
            meta.bridges.forEach(function (bridge) {
                var tgtDom = bridge.target_domain || bridge.target_project || '';
                var targetEntityUri = meta.actualIdValue
                    ? (bridge.target_class_uri || '') + '#' + meta.actualIdValue
                    : (bridge.target_class_uri || '');
                var resolveUrl = '/resolve?uri=' + encodeURIComponent(targetEntityUri) + '&domain=' + encodeURIComponent(tgtDom);
                var label = bridge.label || ((bridge.target_class_name || '') + ' \u2014 ' + tgtDom);
                items += '<div class="ctx-item" data-sg-node-action="bridge" data-url="' + esc(resolveUrl) + '">' +
                    '<i class="bi bi-signpost-2"></i> ' + esc(label) + '</div>';
            });
        }

        // Virtual entity: explicit way to open the context that owns it. Reading
        // its attributes ("Retrieve from ...") keeps the current context.
        var ownerDomain = (meta.entity && meta.entity.virtual && meta.classInfo && meta.classInfo.sourceDomain) || '';
        var ownerVersion = (ownerDomain && meta.classInfo && meta.classInfo.sourceVersion) || '';
        if (ownerDomain && meta.entity.id) {
            var ownerUrl = _sourceContextUrl(meta.entity.id, ownerDomain, ownerVersion);
            if (items) items += '<div class="ctx-divider"></div>';
            items += '<div class="ctx-header">Context</div>';
            items += '<div class="ctx-item" data-sg-node-action="open-source-context" data-url="' + esc(ownerUrl) + '">' +
                '<i class="bi bi-box-arrow-up-right"></i> Open in ' + esc(ownerDomain + (ownerVersion ? ' v' + ownerVersion : '')) + '</div>';
        }

        if (!items) {
            items = '<div class="ctx-header">No actions available</div>';
        }

        nodeMenu.innerHTML = items;
        if (mouseEvent) {
            _lastNodeMenuX = mouseEvent.clientX;
            _lastNodeMenuY = mouseEvent.clientY;
            _placeContextMenu(nodeMenu, mouseEvent.clientX, mouseEvent.clientY);
        } else {
            nodeMenu.style.display = 'block';
        }
    }

    var MENU_MARGIN = 8;

    /**
     * Show *menu* at the click point, flipped up / left when it would cross
     * the bottom / right edge and clamped inside the viewport. A menu taller
     * than the viewport is capped and scrolls, so every item stays reachable.
     */
    function _placeContextMenu(menu, x, y) {
        var vw = window.innerWidth;
        var vh = window.innerHeight;
        menu.style.visibility = 'hidden';
        menu.style.display = 'block';
        menu.style.left = '0px';
        menu.style.top = '0px';
        menu.style.maxHeight = (vh - 2 * MENU_MARGIN) + 'px';
        var w = menu.offsetWidth;
        var h = Math.min(menu.offsetHeight, vh - 2 * MENU_MARGIN);
        var left = (x + w + MENU_MARGIN > vw) ? x - w : x;
        var top = (y + h + MENU_MARGIN > vh) ? y - h : y;
        left = Math.max(MENU_MARGIN, Math.min(left, vw - w - MENU_MARGIN));
        top = Math.max(MENU_MARGIN, Math.min(top, vh - h - MENU_MARGIN));
        menu.style.left = left + 'px';
        menu.style.top = top + 'px';
        menu.style.visibility = '';
    }

    function _showExpandInfoBubble(message) {
        var bubble = document.getElementById('sgExpandInfoBubble');
        if (!bubble) {
            bubble = document.createElement('div');
            bubble.id = 'sgExpandInfoBubble';
            bubble.className = 'sg-info-bubble';
            document.body.appendChild(bubble);
        }
        bubble.innerHTML =
            '<i class="bi bi-info-circle me-1"></i>' +
            '<span></span>';
        bubble.querySelector('span').textContent = message;

        var x = (_lastNodeMenuX != null) ? _lastNodeMenuX : (window.innerWidth / 2);
        var y = (_lastNodeMenuY != null) ? _lastNodeMenuY : (window.innerHeight / 2);
        bubble.style.left = x + 'px';
        bubble.style.top = (y + 8) + 'px';
        bubble.classList.add('show');

        if (_infoBubbleTimer) {
            clearTimeout(_infoBubbleTimer);
            _infoBubbleTimer = null;
        }
        _infoBubbleTimer = setTimeout(function () {
            bubble.classList.remove('show');
            _infoBubbleTimer = null;
        }, 4000);
    }

    function _hideNodeContextMenu() {
        var menu = document.getElementById('sgNodeContextMenu');
        if (menu) menu.style.display = 'none';
    }

    function _showContextMenu(mouseEvent) {
        _hideNodeContextMenu();
        var menu = document.getElementById('sgContextMenu');
        if (!menu) return;
        if (mouseEvent) {
            _placeContextMenu(menu, mouseEvent.clientX, mouseEvent.clientY);
        } else {
            menu.style.display = 'block';
        }
    }

    function _hideContextMenu() {
        var menu = document.getElementById('sgContextMenu');
        if (menu) menu.style.display = 'none';
    }

    function _openFindPopup() {
        _hideContextMenu();
        _closeGroupsPopup();
        var popup = document.getElementById('sgFindPopup');
        if (!popup) return;
        popup.classList.remove('d-none');
        var input = document.getElementById('sgSearchValue');
        if (input) {
            input.focus();
            input.select();
        }
    }

    function _closeFindPopup() {
        var popup = document.getElementById('sgFindPopup');
        if (popup) popup.classList.add('d-none');
    }

    function _openGroupsPopup() {
        _hideContextMenu();
        _closeFindPopup();
        var popup = document.getElementById('sgGroupsPopup');
        if (!popup) return;
        popup.classList.remove('d-none');
        _loadGroups();
    }

    function _closeGroupsPopup() {
        var popup = document.getElementById('sgGroupsPopup');
        if (popup) popup.classList.add('d-none');
    }

    function _clearPathHighlight(refreshCamera) {
        var hadPath = _pathHighlightNodes !== null;
        _pathHighlightNodes = null;
        _pathHighlightEdges = null;
        if (hadPath && _renderer) {
            if (refreshCamera) _renderer.getCamera().animatedReset({ duration: 300 });
            _renderer.refresh();
        }
    }

    function _applyHighlightQuery(query) {
        if (!_graph) return;
        var typeFilter = '';

        _clearPathHighlight(false);

        if (!query) {
            SigmaGraph.clearSearch();
            return;
        }

        _searchMatched = new Set();
        _searchNeighbors = new Set();
        _graph.forEachNode(function (node, attrs) {
            var matchType = !typeFilter || attrs.entityType === typeFilter;
            var rawLabel = (attrs._data && attrs._data.label) ? attrs._data.label : (attrs.label || '');
            var matchQuery = !query || rawLabel.toLowerCase().includes(query);
            if (matchType && matchQuery) _searchMatched.add(node);
        });

        _searchMatched.forEach(function (node) {
            _graph.forEachNeighbor(node, function (neighbor) {
                if (!_searchMatched.has(neighbor)) _searchNeighbors.add(neighbor);
            });
        });

        var info = document.getElementById('sgSearchInfo');
        var infoText = document.getElementById('sgSearchInfoText');
        if (info && infoText) {
            info.classList.remove('d-none');
            infoText.textContent = 'Found ' + _searchMatched.size + ' entit' + (_searchMatched.size === 1 ? 'y' : 'ies');
        }
        var clearBtn = document.getElementById('sgClearSearchBtn');
        if (clearBtn) {
            clearBtn.classList.remove('d-none');
            clearBtn.classList.add('d-inline-block');
        }

        _selectedNode = null;
        _hoveredNode = null;

        _closeFindPopup();

        if (_renderer) {
            _renderer.refresh();
            var allVisible = new Set(_searchMatched);
            if (_searchNeighbors) _searchNeighbors.forEach(function (n) { allVisible.add(n); });
            _focusCameraOnNodes(allVisible);
        }
    }

    // -----------------------------------------------------------
    // Public API
    // -----------------------------------------------------------
    function _openOpts(raw) {
        if (!raw || typeof raw === 'string') {
            return { simulationId: raw || '', fromNavClick: false };
        }
        return {
            simulationId: raw.simulationId || '',
            fromNavClick: !!raw.fromNavClick
        };
    }

    function init(focusUri, openOpts) {
        console.log('[SigmaGraph] init called, focusUri:', focusUri || 'none');
        var alreadyInitialized = _initialized;
        var opts = _openOpts(openOpts);
        var linkSimulationId = opts.simulationId || '';
        var forceLiveOnOpen = !linkSimulationId && (!alreadyInitialized || opts.fromNavClick);
        _pendingFocusLoad = !!focusUri;
        _loadGraphLibs();
        _loadPerTypeCapDefault();

        function applyOpenGraphSource() {
            var before = _graphSourceKey();
            return _loadSimulationSelect({
                simulationId: linkSimulationId,
                forceDefault: forceLiveOnOpen
            }).then(function () {
                if (alreadyInitialized && !focusUri && forceLiveOnOpen && _graphSourceKey() !== before) {
                    return _retargetCurrentView();
                }
                if (!focusUri) return;
                return _waitForGraphLibs(10000).then(function () {
                    return SigmaGraph.focusEntityByUri(focusUri).finally(function () {
                        _pendingFocusLoad = false;
                    });
                });
            });
        }

        if (alreadyInitialized && !focusUri && !forceLiveOnOpen) {
            return;
        }

        if (alreadyInitialized && !focusUri) {
            applyOpenGraphSource();
            return;
        }

        if (!_graphFilterActive) {
            d3NodesData = [];
            d3LinksData = [];
            if (_renderer) {
                try { _renderer.kill(); } catch (_) {}
                _renderer = null;
            }
            _graph = null;
            if (focusUri) {
                _hideEmptyState();
                _showGraphLoading('Loading graph data…');
            } else {
                _showEmptyState();
            }
        } else {
            _showGraphLoading('Loading graph data…');
            _waitForGraphLoadingPaint()
                .then(function () {
                    _setGraphLoadingStep('Rendering graph…');
                    return _waitForGraphLoadingPaint();
                })
                .then(function () { _render(); });
        }
        _initialized = true;

        applyOpenGraphSource();
    }

    function _hasData() {
        return typeof d3NodesData !== 'undefined' && d3NodesData && d3NodesData.length > 0;
    }

    function _showEmptyState() {
        if (_pendingFocusLoad) return;
        _hideGraphLoading();
        var container = document.getElementById('sgContainer');
        if (container) {
            var placeholder = document.getElementById('sgEmptyState');
            if (!placeholder) {
                placeholder = document.createElement('div');
                placeholder.id = 'sgEmptyState';
                placeholder.className = 'position-absolute top-50 start-50 translate-middle text-center';
                placeholder.innerHTML =
                    '<div class="text-muted">' +
                    '<i class="bi bi-compass" style="font-size:2.5rem;"></i>' +
                    '<p class="mt-2 mb-1 fw-semibold">Graph Viewer</p>' +
                    '<p class="small">Use the Search tab to search and explore entities.</p>' +
                    '</div>';
                container.appendChild(placeholder);
            }
            placeholder.style.display = '';
        }
        _switchToTab('sgTabFilter');
        _populateFilterEntityTypes();
    }

    function _applyPendingHighlight() {
        if (!_pendingHighlightTerm || !_graph) {
            _highlightedSeeds = null;
            return;
        }
        var term = _pendingHighlightTerm.toLowerCase();
        _pendingHighlightTerm = null;
        var matched = new Set();
        _graph.forEachNode(function (nodeId, attrs) {
            var label = (attrs.label || '').toLowerCase();
            var localId = nodeId.toLowerCase();
            var frag = localId.indexOf('#') >= 0
                ? localId.substring(localId.lastIndexOf('#') + 1)
                : localId.substring(localId.lastIndexOf('/') + 1);
            if (label === term || frag === term || label.indexOf(term) >= 0 || frag.indexOf(term) >= 0) {
                matched.add(nodeId);
            }
        });
        _highlightedSeeds = matched.size > 0 ? matched : null;
        if (_renderer) {
            _renderer.refresh();
        }
    }

    function _hideEmptyState() {
        var el = document.getElementById('sgEmptyState');
        if (el) el.style.display = 'none';
    }

    return {
        init: init,
        // Explicit bridge used by the SPARQL playground's "Show in
        // Explorer" action. Only triple-shaped rows reach this call — the
        // caller is responsible for that check and for switching to the
        // sigmagraph section before invoking it. No implicit navigation
        // happens here, and this function is self-sufficient: it kicks off
        // `_loadGraphLibs()` itself and does not rely on `SigmaGraph.init()`
        // having been scheduled elsewhere.
        //
        // Race note: `query.js` wires a `sidebarSectionChanged` listener
        // that schedules `SigmaGraph.init()` ~100ms after the section
        // becomes active (see `initQueryPlayground`'s `onSectionChange`).
        // Because the caller switches to the sigmagraph section and then
        // calls this function with no artificial delay, that scheduled
        // `init()` can run concurrently with the awaits below. `init()`
        // only wipes `d3NodesData`/`d3LinksData`/`_graph` when
        // `_graphFilterActive` is falsy, so we flip that flag (and cache
        // the rows into `lastQueryResults`) synchronously, before the first
        // `await`, so a concurrent `init()` always takes its "already
        // active" branch and never clears the rows we are about to render.
        // On failure we restore the prior flag/cache so a genuine load
        // failure cannot mask an existing, already-rendered graph as
        // "active" when nothing new was actually built.
        loadQueryResults: async function (results, columns) {
            if (!Array.isArray(results) || results.length === 0) return false;

            var priorFilterActive = _graphFilterActive;
            var priorQueryResults = lastQueryResults;

            _graphFilterActive = true;
            lastQueryResults = {
                results: results.slice(),
                columns: (columns || []).slice(),
            };
            _searchMatched = null;
            _searchNeighbors = null;
            _selectedNode = null;
            _hoveredNode = null;

            _hideEmptyState();
            _showGraphLoading('Loading SPARQL results…');
            _loadGraphLibs();
            await _waitForGraphLoadingPaint();

            var librariesReady = await _waitForGraphLibs(10000);
            if (!librariesReady || typeof buildGraph !== 'function') {
                console.error('[SigmaGraph] loadQueryResults: graph libraries unavailable');
                _hideGraphLoading();
                _graphFilterActive = priorFilterActive;
                lastQueryResults = priorQueryResults;
                return false;
            }

            await buildGraph(lastQueryResults.results, lastQueryResults.columns);
            _setGraphLoadingStep('Rendering graph…');
            await _waitForGraphLoadingPaint();
            _render();
            return true;
        },
        reload: async function () {
            _clearPathHighlight(false);
            if (_hasData()) {
                _showGraphLoading('Loading graph data…');
                await _waitForGraphLoadingPaint();
                _setGraphLoadingStep('Rendering graph…');
                await _waitForGraphLoadingPaint();
                _render();
            } else {
                _showEmptyState();
            }
        },
        refresh: function (isGroupToggle) { _render(undefined, isGroupToggle); },
        refreshCurrentExpansion: async function () {
            if (!_graphFilterActive || !_lastExpandedSeedUris || !_lastExpandedSeedUris.length) return false;
            try {
                await _expandAndRenderGraph(_lastExpandedSeedUris);
                return true;
            } catch (error) {
                _hideGraphLoading();
                if (typeof showNotification === 'function') {
                    showNotification('Graph refresh failed: ' + error.message, 'error');
                }
                return false;
            }
        },

        selectEntity: function (entityId) {
            if (!_graph || !_graph.hasNode(entityId)) return;
            _searchMatched = null;
            _searchNeighbors = null;
            _clearPathHighlight(false);
            _selectedNode = entityId;
            _hoveredNode = null;
            _showNodeDetails(entityId);
            if (_renderer) {
                _renderer.refresh();
                _focusCameraOnNodes(_nodeSetWithNeighbors(new Set([entityId])));
            }
        },

        // Open the contextual discussion thread anchored to a graph node
        // (subject URI) or edge (source|predicate|target). Auto-resolves
        // the loaded domain + version via OntoComments.
        discussNode: function (nodeId, label) {
            if (window.OntoComments) {
                window.OntoComments.openForSelection('graph_node', nodeId, label || nodeId);
            }
        },

        discussEdge: function (source, predicate, target, label) {
            if (window.OntoComments) {
                window.OntoComments.openForSelection(
                    'graph_edge', source + '|' + predicate + '|' + target,
                    label || predicate
                );
            }
        },

        focusEntityByUri: async function (uri) {
            if (!uri) return false;

            var localName = uri;
            if (uri.indexOf('#') !== -1) localName = uri.split('#').pop();
            else if (uri.indexOf('/') !== -1) {
                var parts = uri.split('/');
                localName = parts[parts.length - 1] || parts[parts.length - 2] || '';
            }
            if (!localName) return false;

            var isFullUri = /^https?:\/\//i.test(uri) || uri.indexOf('urn:') === 0;
            var searchValue = isFullUri ? uri : localName;
            var matchType = isFullUri ? 'exact' : 'contains';
            var field = isFullUri ? 'id' : 'any';
            var filterInput = document.getElementById('sgFilterValue');
            _showGraphLoading('Searching…');

            async function _previewSeeds(field, matchType, value, entityType) {
                if (filterInput) filterInput.value = value;
                var resp = await _fetchWithTimeout('/dtwin/sync/filter', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(_withGraphSource({
                        phase: 'preview',
                        entity_type: entityType || '',
                        field: field,
                        match_type: matchType,
                        value: value,
                    })),
                    credentials: 'same-origin'
                }, 45000, 'Search request timed out');
                return _parseJsonResponse(resp, 'Search request failed');
            }

            try {
                var previewData = await _previewSeeds(field, matchType, searchValue, '');
                if (isFullUri && previewData.success && !(previewData.seeds || []).length) {
                    // A bridge jump builds "<class URI>#<id>", which is not the
                    // instance IRI minted in the target graph ({base}{Class}/{id}).
                    // Look the entity up by the IRI's trailing id instead, typed by
                    // the class URI the jump names (the preview filter takes a full
                    // class URI), and expand the match directly: no selection modal.
                    var viaClass = /^(.+#[^#\/]+)#[^#]+$/.exec(uri);
                    var idSuffix = '/' + localName;
                    if (viaClass) previewData = await _previewSeeds('id', 'ends', idSuffix, viaClass[1]);
                    if (!viaClass || (previewData.success && !(previewData.seeds || []).length)) {
                        previewData = await _previewSeeds('id', 'ends', idSuffix, '');
                    }
                }

                if (!previewData.success || !(previewData.seeds || []).length) {
                    _hideGraphLoading();
                    if (typeof showNotification === 'function') {
                        showNotification('No entity "' + localName + '" found in this context.', 'info');
                    }
                    return false;
                }

                var seeds = previewData.seeds || [];
                var exact = seeds.filter(function (s) { return s.uri === uri; });
                var seedUris = (exact.length ? exact : seeds).map(function (s) { return s.uri; });
                var data = await _expandAndRenderGraph(seedUris, { highlightTerm: localName });
                if (!data) return false;

                if (_graph) {
                    var found = null;
                    if (_graph.hasNode(uri)) {
                        found = uri;
                    } else {
                        _graph.forEachNode(function (nodeId, attrs) {
                            if (found) return;
                            var nodeUri = (attrs._data && attrs._data.uri) ? attrs._data.uri : '';
                            if (nodeUri === uri) { found = nodeId; return; }
                            var label = (attrs._data && attrs._data.label) ? attrs._data.label : (attrs.label || '');
                            var lowId = nodeId.toLowerCase();
                            var lowName = localName.toLowerCase();
                            if (label.toLowerCase() === lowName || lowId === lowName || lowId.endsWith('/' + lowName)) {
                                found = nodeId;
                            }
                        });
                    }
                    if (found) {
                        SigmaGraph.selectEntity(found);
                    }
                }
                return true;
            } catch (err) {
                console.error('[SigmaGraph] focusEntityByUri error:', err);
                _hideGraphLoading();
                if (typeof showNotification === 'function') {
                    showNotification('Entity focus failed: ' + err.message, 'error');
                }
                return false;
            }
        },

        zoomIn: function () { if (_renderer) { var c = _renderer.getCamera(); c.animatedZoom({ duration: 200 }); } },
        zoomOut: function () { if (_renderer) { var c = _renderer.getCamera(); c.animatedUnzoom({ duration: 200 }); } },
        fitToView: function () { if (_renderer) { var c = _renderer.getCamera(); c.animatedReset({ duration: 300 }); } },
        resetLayout: function () { if (_graph) { _applyLayout(_graph); if (_renderer) _renderer.refresh(); } },

        toggleLabels: function () { if (_renderer) _renderer.setSetting('renderLabels', document.getElementById('sgShowLabels')?.checked !== false); },
        toggleEdgeLabels: function () { if (_renderer) _renderer.setSetting('renderEdgeLabels', document.getElementById('sgShowEdgeLabels')?.checked !== false); },

        toggleTypesPanel: function () {
            _switchToTab('sgTabView');
            _populateTypes();
        },

        toggleGroupsPanel: function () {
            _openGroupsPopup();
        },

        openGroupsPopup: function () { _openGroupsPopup(); },
        closeGroupsPopup: function () { _closeGroupsPopup(); },

        toggleFilterPane: function () {
            _openFindPopup();
        },

        openFindPopup: function () { _openFindPopup(); },
        closeFindPopup: function () { _closeFindPopup(); },

        openCanvasHelp: function () {
            var modalEl = document.getElementById('sgCanvasHelpModal');
            if (!modalEl || typeof bootstrap === 'undefined') return;
            bootstrap.Modal.getOrCreateInstance(modalEl).show();
        },
        openFindPathModal: function () {
            if (typeof ExplorerFindPath !== 'undefined') ExplorerFindPath.open();
        },
        applyFindPath: function () {
            if (typeof ExplorerFindPath !== 'undefined') ExplorerFindPath.apply();
        },
        getGraph: function () { return _graph; },
        getSelectedNodeId: function () { return _selectedNode; },
        getFilterAnchorNodeId: function (excludeId) {
            if (!_graph) return null;
            var resolve = (typeof ExplorerFindPath !== 'undefined' && ExplorerFindPath.resolveDisplayedNodeId)
                ? ExplorerFindPath.resolveDisplayedNodeId
                : function (graph, id) { return graph.hasNode(id) ? id : null; };
            function usable(id) {
                if (!id || id === excludeId) return null;
                var displayed = resolve(_graph, id);
                if (!displayed || displayed === excludeId) return null;
                return displayed;
            }
            if (_lastExpandedSeedUris && _lastExpandedSeedUris.length) {
                if (_lastExpandedSeedUris.length === 1) {
                    var onlySeed = usable(_lastExpandedSeedUris[0]);
                    if (onlySeed) return onlySeed;
                }
                for (var i = 0; i < _lastExpandedSeedUris.length; i++) {
                    var mappedSeed = usable(_lastExpandedSeedUris[i]);
                    if (mappedSeed) return mappedSeed;
                }
            }
            if (_highlightedSeeds && _highlightedSeeds.size === 1) {
                var only = null;
                _highlightedSeeds.forEach(function (id) { only = id; });
                var mappedHighlight = usable(only);
                if (mappedHighlight) return mappedHighlight;
            }
            var term = (document.getElementById('sgFilterValue')?.value || '').trim();
            if (term && typeof ExplorerFindPath !== 'undefined' && ExplorerFindPath.searchLoadedNodes) {
                var hits = ExplorerFindPath.searchLoadedNodes(_graph, term, 20).filter(function (hit) {
                    return usable(hit.id);
                });
                var needle = term.toLowerCase();
                var exact = hits.filter(function (hit) {
                    return (hit.label || '').toLowerCase() === needle;
                });
                if (exact.length === 1) return usable(exact[0].id);
                if (hits.length === 1) return usable(hits[0].id);
                if (hits.length > 0) return usable(hits[0].id);
            }
            return null;
        },
        applyPathHighlight: function (result) {
            if (!result || !result.nodes || !result.nodes.length) return;
            _searchMatched = null;
            _searchNeighbors = null;
            _pathHighlightNodes = new Set(result.nodes);
            _pathHighlightEdges = new Set();
            var keyFn = (typeof ExplorerFindPath !== 'undefined' && ExplorerFindPath.undirectedEdgeKey)
                ? ExplorerFindPath.undirectedEdgeKey
                : function (a, b) { return a < b ? a + '\0' + b : b + '\0' + a; };
            (result.edges || []).forEach(function (edge) {
                if (!edge || !edge.source || !edge.target) return;
                _pathHighlightEdges.add(keyFn(edge.source, edge.target));
            });
            _selectedNode = null;
            _hoveredNode = null;
            if (_renderer) {
                _renderer.refresh();
                _focusCameraOnNodes(_pathHighlightNodes);
            }
            if (typeof showNotification === 'function') {
                var hops = result.hopCount || 0;
                var paths = result.pathCount || 1;
                showNotification(
                    'Highlighted ' + paths + ' shortest path' + (paths === 1 ? '' : 's') +
                    ' (' + hops + ' hop' + (hops === 1 ? '' : 's') + ').',
                    'success'
                );
            }
        },
        clearFindPath: function () { _clearPathHighlight(true); },

        toggleType: function (type) {
            if (_visibleTypes.has(type)) _visibleTypes.delete(type);
            else _visibleTypes.add(type);
            _populateTypes();
            if (_renderer) _renderer.refresh();
        },

        toggleEdgeType: function (type) {
            if (_visibleEdgeTypes.has(type)) _visibleEdgeTypes.delete(type);
            else _visibleEdgeTypes.add(type);
            _populateTypes();
            if (_renderer) _renderer.refresh();
        },

        selectAllTypes: function () {
            if (!_graph) return;
            _graph.forEachNode(function (n, a) { _visibleTypes.add(a.entityType || 'Unknown'); });
            _graph.forEachEdge(function (e, a) { _visibleEdgeTypes.add(a.predicateKey || a.label || ''); });
            _populateTypes();
            if (_renderer) _renderer.refresh();
        },

        clearAllTypes: function () {
            _visibleTypes.clear();
            _visibleEdgeTypes.clear();
            _populateTypes();
            if (_renderer) _renderer.refresh();
        },

        applySearch: function () {
            _applyHighlightQuery((document.getElementById('sgSearchValue')?.value || '').toLowerCase().trim());
        },

        highlightFilterValue: function () {
            _applyHighlightQuery((document.getElementById('sgFilterValue')?.value || '').toLowerCase().trim());
        },

        clearSearch: function () {
            _searchMatched = null;
            _searchNeighbors = null;
            _clearPathHighlight(false);
            _selectedNode = null;
            _hoveredNode = null;
            var info = document.getElementById('sgSearchInfo');
            if (info) info.classList.add('d-none');
            var clearBtn = document.getElementById('sgClearSearchBtn');
            if (clearBtn) {
                clearBtn.classList.add('d-none');
                clearBtn.classList.remove('d-inline-block');
            }
            var val = document.getElementById('sgSearchValue');
            if (val) val.value = '';
            if (_renderer) {
                _renderer.getCamera().animatedReset({ duration: 300 });
                _renderer.refresh();
            }
        },

        toggleGraphFilterPane: function () {
            _switchToTab('sgTabFilter');
            _populateFilterEntityTypes();
        },

        populateFilterEntityTypes: function () { _populateFilterEntityTypes(); },
        loadSimulations: function () { return _loadSimulationSelect(); },
        graphSource: function () { return _graphSourceFromSelect(); },
        onSimulationChange: function () { _onSimulationChange(); },
        executeGraphFilter: function () { _executeGraphSearch(); },
        executeGraphSearch: function () { _executeGraphSearch(); },
        updateFilterDepthLabel: function () {
            var depthEl = document.getElementById('sgFilterDepth');
            var labelEl = document.getElementById('sgFilterDepthValue');
            if (labelEl && depthEl) labelEl.textContent = depthEl.value;
        },
        expandSelectedSeeds: function () { _expandSelectedSeeds(); },
        toggleSeedSelectAll: function () { _toggleSeedSelectAll(); },
        filterSeedTable: function () { _filterSeedTable(); },
        updateSeedSelection: function () { _updateSeedSelectedCount(); },
        clearGraphFilter: function () { _clearGraphFilter(); },
        updateActiveFilters: function () { _updateActiveFilters(); },
        resetSearchFilters: function () { _resetSearchFilters(); },
        setHighlightTerm: function (term) { _pendingHighlightTerm = term || null; },
        clearHighlight: function () { _highlightedSeeds = null; _pendingHighlightTerm = null; if (_renderer) _renderer.refresh(); },

        loadInferredTriples: async function () {
            try {
                var resp = await fetch('/dtwin/reasoning/inferred');
                var data = await resp.json();
                if (!data.success) return;
                var reasoning = data.reasoning || {};
                var inferred = reasoning.inferred_triples || [];
                if (inferred.length === 0) return;
                var count = 0;
                for (var i = 0; i < inferred.length; i++) {
                    var t = inferred[i];
                    if (!t.subject || t.subject === '(batch)') continue;
                    if (typeof d3LinksData !== 'undefined' && d3LinksData) {
                        d3LinksData.push({
                            source: t.subject,
                            target: t.object,
                            predicate: t.predicate,
                            provenance: t.provenance || 'inferred',
                            inferred: true
                        });
                        count++;
                    }
                }
                if (count > 0 && typeof showNotification === 'function') {
                    showNotification('Added ' + count + ' inferred triples to graph.', 'info');
                    SigmaGraph.refresh();
                }
            } catch (e) { console.error('loadInferredTriples error:', e); }
        },

        // --- Right-click "Expand neighbours" (default 1 hop) ---
        // Pulls the induced subgraph around `seedUri` from the backend,
        // merges new triples into `lastQueryResults`, rebuilds d3 data via
        // `buildGraph`, and refreshes the Sigma view. Newly added nodes get
        // a transient highlight ring so the user can see what was added.
        expandHop: async function (seedUri, depth) {
            if (!seedUri) return;
            if (typeof lastQueryResults === 'undefined' || !lastQueryResults || !lastQueryResults.results) {
                if (typeof showNotification === 'function') {
                    showNotification('No graph loaded yet — run a query first.', 'warning');
                }
                return;
            }
            // Default depth follows the right-pane "Depth" slider; falls back to 1.
            if (depth === undefined || depth === null) {
                var depthEl = document.getElementById('sgFilterDepth');
                depth = parseInt(depthEl && depthEl.value, 10);
                if (!depth || depth < 1) depth = 1;
            }
            var includeInferredHop = _includeInferred();
            var url = '/dtwin/neighbors?uri=' + encodeURIComponent(seedUri) +
                '&depth=' + encodeURIComponent(depth) + '&limit=2000' +
                '&include_inferred=' + includeInferredHop;
            var simHop = _selectedSimulationId();
            if (simHop) url += '&simulation_id=' + encodeURIComponent(simHop);
            _showGraphLoading('Expanding neighbours (' + depth + ' hop)…');
            await _waitForGraphLoadingPaint();
            try {
                var resp = await fetch(url, { credentials: 'same-origin' });
                var data = await resp.json();
                if (!resp.ok || !data.success) {
                    var msg = (data && (data.message || data.detail)) || 'Neighbour expansion failed.';
                    if (typeof showNotification === 'function') showNotification(msg, 'error');
                    return;
                }

                var fetched = data.triples || [];
                if (fetched.length === 0) {
                    var emptyMsg = 'No related entities found at ' + depth + ' hop.';
                    _showExpandInfoBubble(emptyMsg);
                    if (typeof showNotification === 'function') {
                        showNotification(emptyMsg, 'info');
                    }
                    return;
                }

                // Snapshot existing node IDs to detect what is *new*.
                var prevNodeIds = new Set();
                if (typeof d3NodesData !== 'undefined' && d3NodesData) {
                    d3NodesData.forEach(function (n) { if (n && n.id) prevNodeIds.add(n.id); });
                }

                // Reconcile column casing — the existing query may have used
                // 'subject'/'predicate'/'object' or shorter aliases. We push
                // rows using whatever the existing dataset uses.
                var cols = lastQueryResults.columns || ['subject', 'predicate', 'object'];
                var subjectCol = cols.find(function (c) { return c.toLowerCase() === 'subject' || c.toLowerCase() === 's'; }) || 'subject';
                var predicateCol = cols.find(function (c) { return c.toLowerCase() === 'predicate' || c.toLowerCase() === 'p'; }) || 'predicate';
                var objectCol = cols.find(function (c) { return c.toLowerCase() === 'object' || c.toLowerCase() === 'o'; }) || 'object';

                // Build a de-dup key set from existing rows.
                var existing = new Set();
                lastQueryResults.results.forEach(function (row) {
                    var s = row[subjectCol] || '';
                    var p = row[predicateCol] || '';
                    var o = row[objectCol] || '';
                    existing.add(s + '\u0001' + p + '\u0001' + o);
                });

                var addedTriples = 0;
                fetched.forEach(function (t) {
                    var key = (t.subject || '') + '\u0001' + (t.predicate || '') + '\u0001' + (t.object || '');
                    if (existing.has(key)) return;
                    existing.add(key);
                    var newRow = {};
                    newRow[subjectCol] = t.subject;
                    newRow[predicateCol] = t.predicate;
                    newRow[objectCol] = t.object;
                    lastQueryResults.results.push(newRow);
                    addedTriples++;
                });

                if (addedTriples === 0) {
                    var dupMsg = 'Neighbours already on the graph.';
                    var dupDetail = 'All ' + fetched.length + ' triple' +
                        (fetched.length > 1 ? 's are' : ' is') +
                        ' already loaded (depth ' + depth + ').';
                    _showExpandInfoBubble(dupMsg);
                    if (typeof showNotification === 'function') {
                        showNotification(dupDetail, 'info');
                    }
                    return;
                }

                if (typeof d3NodesData !== 'undefined') d3NodesData = [];
                if (typeof d3LinksData !== 'undefined') d3LinksData = [];
                _setGraphLoadingStep('Rendering graph…');
                await _waitForGraphLoadingPaint();
                if (typeof buildGraph === 'function') {
                    await buildGraph(lastQueryResults.results, lastQueryResults.columns);
                }

                // Highlight newly added nodes for a few seconds.
                var newNodeIds = new Set();
                if (typeof d3NodesData !== 'undefined' && d3NodesData) {
                    d3NodesData.forEach(function (n) {
                        if (n && n.id && !prevNodeIds.has(n.id)) newNodeIds.add(n.id);
                    });
                }
                if (newNodeIds.size > 0) _highlightedSeeds = newNodeIds;

                // Show the new neighbours grouped by type around the expanded entity.
                if (_typeGroupFocusIds.indexOf(seedUri) === -1) _typeGroupFocusIds.push(seedUri);
                SigmaGraph.refresh(true);

                if (newNodeIds.size > 0) {
                    setTimeout(function () {
                        try { _focusCameraOnNodes(newNodeIds); } catch (_) {}
                    }, 300);
                    setTimeout(function () { SigmaGraph.clearHighlight(); }, 6000);
                }

                if (typeof showNotification === 'function') {
                    var addedNodes = newNodeIds.size;
                    showNotification(
                        'Added ' + addedNodes + ' entities and ' + addedTriples + ' triples.',
                        'success'
                    );
                }
            } catch (e) {
                console.error('[SigmaGraph] expandHop error:', e);
                if (typeof showNotification === 'function') {
                    showNotification('Neighbour expansion failed: ' + (e && e.message ? e.message : e), 'error');
                }
            } finally {
                _hideGraphLoading();
            }
        },

        // --- Entity-centric `Type (N)` groups ---

        expandTypeGroup: function (key) {
            _expandedTypeGroups.add(key);
            _selectedNode = null;
            SigmaGraph.refresh(true);
            var group = _typeGroupLayout && _typeGroupLayout.groups[key];
            if (!group) return;
            _switchToTab('sgTabDetails');
            _showTypeGroupDetails(group);
            _focusCameraOnNodes(new Set([group.focusId].concat(group.memberIds)));
        },

        collapseTypeGroup: function (key) {
            _expandedTypeGroups.delete(key);
            _selectedNode = null;
            _showPlaceholder();
            SigmaGraph.refresh(true);
        },

        // "Show more": the next page of one group, merged into the loaded triples.
        loadMoreTypeGroup: async function (key) {
            var row = _typeGroupCounts[key];
            if (!row || !lastQueryResults) return;
            _showGraphLoading('Loading more entities…');
            await _waitForGraphLoadingPaint();
            try {
                var resp = await _fetchWithTimeout('/dtwin/sync/filter/expand-type', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(_withGraphSource({
                        seed_uri: row.seed,
                        entity_type: row.entity_type,
                        predicate: row.predicate,
                        direction: row.direction,
                        offset: row.offset,
                        limit: _perTypeCap
                    })),
                    credentials: 'same-origin'
                }, 90000, 'Loading more entities timed out');
                var data = await _parseJsonResponse(resp, 'Loading more entities failed');
                row.offset = data.next_offset;
                var tripleKey = function (t) { return t.subject + '\u0001' + t.predicate + '\u0001' + t.object; };
                var seen = new Set(lastQueryResults.results.map(tripleKey));
                data.results.forEach(function (t) {
                    if (!seen.has(tripleKey(t))) lastQueryResults.results.push(t);
                });
                d3NodesData = [];
                d3LinksData = [];
                await buildGraph(lastQueryResults.results, lastQueryResults.columns);
                SigmaGraph.refresh(true);
                var group = _typeGroupLayout && _typeGroupLayout.groups[key];
                if (group) _showTypeGroupDetails(group);
            } catch (e) {
                showNotification('Loading more entities failed: ' + e.message, 'error');
            } finally {
                _hideGraphLoading();
            }
        },

        toggleShowAllInstances: function () {
            _typeGroupMode = !document.getElementById('sgShowAllInstances')?.checked;
            _selectedNode = null;
            _showPlaceholder();
            if (_hasData()) SigmaGraph.refresh(true);
        },

        // --- Group expand / collapse ---

        expandInstance: function (superNodeId) {
            if (!_graph || !_graph.hasNode(superNodeId)) return;
            var attrs = _graph.getNodeAttributes(superNodeId);
            if (!attrs || !attrs._memberIds) return;
            attrs._memberIds.forEach(function (mid) {
                _expandedInstanceMembers.add(mid);
            });
            _selectedNode = null;
            _showPlaceholder();
            SigmaGraph.refresh(true);
        },

        collapseInstance: function (nodeId) {
            if (!_graph || !_graph.hasNode(nodeId)) return;
            var attrs = _graph.getNodeAttributes(nodeId);
            var groupName = _groupMemberMap[attrs && attrs.entityType] || null;
            if (!groupName) return;

            var component = new Set([nodeId]);
            var queue = [nodeId];
            while (queue.length > 0) {
                var current = queue.shift();
                _graph.forEachNeighbor(current, function (neighbor) {
                    if (component.has(neighbor)) return;
                    var na = _graph.getNodeAttributes(neighbor);
                    var nGroup = _groupMemberMap[na && na.entityType] || null;
                    if (nGroup === groupName && _expandedInstanceMembers.has(neighbor)) {
                        component.add(neighbor);
                        queue.push(neighbor);
                    }
                });
            }

            component.forEach(function (mid) {
                _expandedInstanceMembers.delete(mid);
            });
            _selectedNode = null;
            _showPlaceholder();
            SigmaGraph.refresh(true);
        },

        toggleGroup: function (groupName) {
            if (_collapsedGroups.has(groupName)) {
                _collapsedGroups.delete(groupName);
            } else {
                _collapsedGroups.add(groupName);
            }
            _clearExpandedForGroup(groupName);
            _selectedNode = null;
            _showPlaceholder();
            _populateGroupsPanel();
            SigmaGraph.refresh(true);
        },

        collapseAllGroups: function () {
            _groupsDefs.forEach(function (g) { _collapsedGroups.add(g.name); });
            _expandedInstanceMembers.clear();
            _populateGroupsPanel();
            SigmaGraph.refresh(true);
        },

        expandAllGroups: function () {
            _collapsedGroups.clear();
            _expandedInstanceMembers.clear();
            _populateGroupsPanel();
            SigmaGraph.refresh(true);
        },

        toggleAllGroups: function () {
            if (!_groupsDefs.length) return;
            if (_groupsAllCollapsed()) {
                SigmaGraph.expandAllGroups();
            } else {
                SigmaGraph.collapseAllGroups();
            }
        },

        reloadGroups: function () {
            _loadGroups().then(function () {
                if (_hasData()) SigmaGraph.refresh();
            });
        },

        toggleQualityRings: function () {
            _showQualityRings = document.getElementById('sgShowQualityRings')?.checked || false;
            if (_renderer) _renderer.refresh();
        },

        toggleClusterColorBy: function () {
            var checked = document.getElementById('sgClusterColorBy')?.checked || false;
            _clusterColorByActive = checked;
            if (_renderer) _renderer.refresh();
        },

        toggleClusterCollapse: function (clusterId) {
            if (_collapsedClusters.has(clusterId)) {
                _collapsedClusters.delete(clusterId);
            } else {
                _collapsedClusters.add(clusterId);
            }
            _clusterCollapseActive = _collapsedClusters.size > 0;
            _populateClustersPanel();
            SigmaGraph.refresh(true);
        },

        collapseAllClusters: function () {
            if (!_clusterAssignments) return;
            for (var nodeId in _clusterAssignments) {
                _collapsedClusters.add(_clusterAssignments[nodeId]);
            }
            _clusterCollapseActive = true;
            _populateClustersPanel();
            SigmaGraph.refresh(true);
        },

        expandAllClusters: function () {
            _collapsedClusters.clear();
            _clusterCollapseActive = false;
            _populateClustersPanel();
            SigmaGraph.refresh(true);
        },

        expandCluster: function (clusterId) {
            _collapsedClusters.delete(clusterId);
            _clusterCollapseActive = _collapsedClusters.size > 0;
            _selectedNode = null;
            _showPlaceholder();
            _populateClustersPanel();
            SigmaGraph.refresh(true);
        },

        computeMetrics: async function () {
            var btn = document.getElementById('sgComputeMetricsBtn');
            var spinner = document.getElementById('sgMetricsSpinner');
            if (btn) btn.disabled = true;
            if (spinner) spinner.classList.remove('d-none');
            try {
                var resp = await fetch('/dtwin/metrics/compute', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({})
                });
                var data = await resp.json();
                if (!data.success) {
                    if (typeof showNotification === 'function') showNotification(data.message || 'Metrics computation failed', 'danger');
                    return;
                }
                _nodeMetrics = data.nodes || {};
                _metricStatsData = data.stats || null;
                var topNodes = data.top_pagerank || [];

                // Normalise scores per metric to [0,1] range for sizing/coloring
                var metrics = ['degree', 'pagerank', 'betweenness', 'closeness', 'clustering'];
                var maxVals = {};
                metrics.forEach(function (m) { maxVals[m] = 0; });
                Object.values(_nodeMetrics).forEach(function (nm) {
                    metrics.forEach(function (m) {
                        if ((nm[m] || 0) > maxVals[m]) maxVals[m] = nm[m];
                    });
                });
                Object.keys(_nodeMetrics).forEach(function (uri) {
                    var nm = _nodeMetrics[uri];
                    metrics.forEach(function (m) {
                        nm[m] = maxVals[m] > 0 ? nm[m] / maxVals[m] : 0;
                    });
                });

                // Populate stats panel
                var statsEl = document.getElementById('sgMetricsStats');
                if (statsEl && _metricStatsData) {
                    document.getElementById('sgMetricStatNodes').textContent = _metricStatsData.node_count || '—';
                    document.getElementById('sgMetricStatEdges').textContent = _metricStatsData.edge_count || '—';
                    document.getElementById('sgMetricStatComponents').textContent = _metricStatsData.connected_components || '—';
                    document.getElementById('sgMetricStatAvgDegree').textContent = _metricStatsData.avg_degree != null ? _metricStatsData.avg_degree.toFixed(2) : '—';
                    document.getElementById('sgMetricStatDensity').textContent = _metricStatsData.density != null ? _metricStatsData.density.toFixed(6) : '—';
                    statsEl.classList.remove('d-none');
                }

                // Populate ranking list (top-PageRank by default)
                _populateMetricRanking(topNodes, 'pagerank');

                var sel = document.getElementById('sgMetricSelector');
                if (sel && !sel.value) sel.value = 'pagerank';
                _metricMode = 'pagerank';

                SigmaGraph.refresh(true);

                if (typeof showNotification === 'function') {
                    showNotification(
                        'Metrics computed: ' + Object.keys(_nodeMetrics).length + ' nodes (' +
                        (_metricStatsData ? _metricStatsData.elapsed_ms : '?') + 'ms)',
                        'success'
                    );
                }
            } catch (e) {
                console.error('[SigmaGraph] Graph metrics error:', e);
                if (typeof showNotification === 'function') showNotification('Metrics error: ' + e.message, 'danger');
            } finally {
                if (btn) btn.disabled = false;
                if (spinner) spinner.classList.add('d-none');
            }
        },

        onMetricSelectorChange: function () {
            var sel = document.getElementById('sgMetricSelector');
            _metricMode = (sel && sel.value) ? sel.value : null;
            if (_metricMode && Object.keys(_nodeMetrics).length > 0) {
                var ranked = Object.keys(_nodeMetrics).sort(function (a, b) {
                    return (_nodeMetrics[b][_metricMode] || 0) - (_nodeMetrics[a][_metricMode] || 0);
                }).slice(0, 10);
                _populateMetricRanking(ranked, _metricMode);
            }
            SigmaGraph.refresh(false);
        },

        openGraphSwitcher: function () { _openGraphSwitcherModal(); }
    };

    function _populateMetricRanking(uris, metric) {
        var el = document.getElementById('sgMetricRanking');
        if (!el) return;
        if (!uris || uris.length === 0) {
            el.innerHTML = '<span class="text-muted small">No data.</span>';
            return;
        }
        var html = '';
        uris.forEach(function (uri, idx) {
            var nm = _nodeMetrics[uri];
            var score = nm ? (nm[metric] || 0) : 0;
            var label = _extractLocalName(uri) || uri;
            html += '<div class="d-flex justify-content-between align-items-center py-1 border-bottom">' +
                '<span class="small text-truncate me-2" title="' + uri + '">' +
                    '<span class="text-muted me-1">' + (idx + 1) + '.</span>' + label +
                '</span>' +
                '<span class="badge bg-primary ms-auto">' + score.toFixed(4) + '</span>' +
            '</div>';
        });
        el.innerHTML = html;
    }
})();

// =====================================================
// GRAPH SWITCHER MODAL (global scope for onclick access)
// =====================================================

async function _openGraphSwitcherModal() {
    var modalId = 'graphSwitcherModal';
    var existing = document.getElementById(modalId);
    if (existing) existing.remove();

    var currentGraph = (window.__TRIPLESTORE_CONFIG && window.__TRIPLESTORE_CONFIG.graph_name) || '';
    var esc = (typeof escapeHtml === 'function') ? escapeHtml : function (s) { var d = document.createElement('div'); d.textContent = s; return d.innerHTML; };

    var html = '<div class="modal fade" id="' + modalId + '" tabindex="-1" data-bs-backdrop="static">' +
        '<div class="modal-dialog modal-lg modal-dialog-centered" style="max-height:50vh;">' +
        '<div class="modal-content" style="max-height:50vh;">' +
        '<div class="modal-header flex-shrink-0">' +
        '<h5 class="modal-title"><i class="bi bi-arrow-left-right me-2"></i>Switch Context</h5>' +
        '<button type="button" class="btn-close" data-bs-dismiss="modal"></button>' +
        '</div>' +
        '<div class="modal-body" style="overflow-y:auto;">' +
        '<div class="mb-3 p-2 bg-light rounded border">' +
        '<small class="text-muted">Current graph:</small> ' +
        '<code class="text-primary fw-semibold">' + esc(currentGraph) + '</code>' +
        '</div>' +
        '<div id="graphSwitcherLoading" class="text-center py-4">' +
        '<div class="spinner-border spinner-border-sm text-primary"></div>' +
        '<span class="ms-2">Loading registry contexts...</span>' +
        '</div>' +
        '<div id="graphSwitcherContent" style="display:none;">' +
        '<div id="graphSwitcherList"></div>' +
        '</div>' +
        '</div></div></div></div>';

    document.body.insertAdjacentHTML('beforeend', html);
    var modal = new bootstrap.Modal(document.getElementById(modalId));
    modal.show();

    try {
        var resp = await fetch('/settings/registry/domains', { credentials: 'same-origin' });
        var data = await resp.json();

        document.getElementById('graphSwitcherLoading').style.display = 'none';
        document.getElementById('graphSwitcherContent').style.display = '';

        var list = document.getElementById('graphSwitcherList');
        var rows = data.domains || data.projects || [];
        if (!data.success || !rows.length) {
            list.innerHTML = '<div class="text-muted text-center p-3">No contexts found in the registry</div>';
            return;
        }

        var domainsHtml = '';
        rows.forEach(function (p) {
            var versions = p.versions || [];
            if (versions.length === 0) return;

            var versionsHtml = versions.map(function (v) {
                var ver = (typeof v === 'object' && v !== null) ? v.version : v;
                var isActive = (typeof v === 'object' && v !== null) && v.active;
                var graphName = p.name + '_V' + ver;
                var isCurrent = graphName === currentGraph;
                var btnClass = isCurrent ? 'btn-primary disabled' : (isActive ? 'btn-outline-success' : 'btn-outline-primary');
                var badge = isCurrent ? ' <span class="badge bg-success ms-1">current</span>'
                    : (isActive ? ' <span class="badge bg-success-subtle text-success ms-1" style="font-size:.6rem">Active</span>' : '');
                return '<button type="button" class="btn btn-sm ' + btnClass + ' me-1 mb-1" ' +
                    'onclick="_graphSwitcherSelect(\'' + esc(p.name) + '\', \'' + esc(ver) + '\')" ' +
                    'title="Graph: ' + esc(graphName) + '">' +
                    'v' + esc(ver) + badge + '</button>';
            }).join('');

            domainsHtml += '<div class="border rounded p-2 mb-2">' +
                '<div class="d-flex align-items-center gap-2">' +
                '<i class="bi bi-box text-primary"></i>' +
                '<span class="fw-semibold">' + esc(p.name) + '</span>' +
                '</div>' +
                (p.description ? '<div class="ms-4 mb-1"><small class="text-muted" style="font-size:.8rem">' + esc(p.description) + '</small></div>' : '') +
                (p.base_uri ? '<div class="ms-4 mb-1"><small class="text-muted"><i class="bi bi-link-45deg me-1"></i>URI: <code>' + esc(p.base_uri) + '</code></small></div>' : '') +
                '<div class="ms-4">' + versionsHtml + '</div>' +
                '</div>';
        });

        list.innerHTML = domainsHtml || '<div class="text-muted text-center p-3">No contexts with versions found</div>';
    } catch (err) {
        console.error('[GraphSwitcher] Error:', err);
        document.getElementById('graphSwitcherLoading').innerHTML =
            '<div class="text-danger"><i class="bi bi-exclamation-triangle"></i> Failed to load domains</div>';
    }
}

function _closeGraphSwitcherModal() {
    var el = document.getElementById('graphSwitcherModal');
    if (el) {
        var m = bootstrap.Modal.getInstance(el);
        if (m) m.hide();
        el.addEventListener('hidden.bs.modal', function () { el.remove(); }, { once: true });
    }
}

async function _graphSwitcherSelect(domainName, version) {
    var esc = (typeof escapeHtml === 'function') ? escapeHtml : function (s) { var d = document.createElement('div'); d.textContent = s; return d.innerHTML; };
    var list = document.getElementById('graphSwitcherList');
    if (list) {
        list.innerHTML = '<div class="text-center py-4">' +
            '<div class="spinner-border spinner-border-sm text-primary"></div>' +
            '<span class="ms-2">Loading <strong>' + esc(domainName) + '</strong> v' + esc(version) + '...</span>' +
            '</div>';
    }
    if (typeof showDomainLoading === 'function') showDomainLoading('Loading ' + domainName + '...');

    try {
        var resp = await fetch('/domain/load-from-uc', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ domain: domainName, version: version })
        });
        var data = await resp.json();
        if (data.success) {
            if (typeof fetchCachedInvalidate === 'function') fetchCachedInvalidate('/navbar/state');
            _closeGraphSwitcherModal();
            window.location.href = '/dtwin/?section=sigmagraph';
        } else {
            if (typeof hideDomainLoading === 'function') hideDomainLoading();
            if (list) list.innerHTML = '<div class="text-danger p-3"><i class="bi bi-exclamation-triangle me-1"></i>' +
                esc(data.message || 'Failed to load context') + '</div>';
        }
    } catch (err) {
        if (typeof hideDomainLoading === 'function') hideDomainLoading();
        console.error('[GraphSwitcher] Load error:', err);
        if (list) list.innerHTML = '<div class="text-danger p-3"><i class="bi bi-exclamation-triangle me-1"></i>Failed to load domain</div>';
    }
}

/**
 * Replaces inline onclick/onchange/oninput handlers from _query_sigmagraph.html
 * (section + seed preview modal, which is rendered outside #sigmagraph-section).
 */
document.addEventListener('DOMContentLoaded', function () {
    function _sgUiContains(node) {
        if (!node) return false;
        var sec = document.getElementById('sigmagraph-section');
        var seedModal = document.getElementById('sgSeedPreviewModal');
        var pathModal = document.getElementById('sgFindPathModal');
        var canvasHelp = document.getElementById('sgCanvasHelpModal');
        return (sec && sec.contains(node))
            || (seedModal && seedModal.contains(node))
            || (pathModal && pathModal.contains(node))
            || (canvasHelp && canvasHelp.contains(node));
    }

    var sgContainer = document.getElementById('sgContainer');
    if (sgContainer) {
        sgContainer.addEventListener('contextmenu', function (e) { e.preventDefault(); });
    }

    document.addEventListener('click', function (e) {
        var btn = e.target.closest('[data-sg-action]');
        if (!btn || !_sgUiContains(btn)) return;
        var act = btn.getAttribute('data-sg-action');
        if (act === 'openOntologyViewer') {
            if (typeof OntologyViewer !== 'undefined' && typeof OntologyViewer.open === 'function') {
                OntologyViewer.open();
            }
            return;
        }
        if (typeof SigmaGraph !== 'undefined' && typeof SigmaGraph[act] === 'function') {
            SigmaGraph[act](btn.getAttribute('data-sg-key') || undefined);
        }
    });

    document.addEventListener('change', function (e) {
        var el = e.target;
        if (!_sgUiContains(el)) return;
        var m = el.getAttribute('data-sg-change');
        if (m && typeof SigmaGraph !== 'undefined' && typeof SigmaGraph[m] === 'function') {
            SigmaGraph[m]();
        }
    });

    document.addEventListener('shacl-facets:updated', function () {
        if (_renderer) _renderer.refresh();
    });

    document.addEventListener('input', function (e) {
        var el = e.target;
        if (!_sgUiContains(el)) return;
        var m = el.getAttribute('data-sg-input');
        if (m && typeof SigmaGraph !== 'undefined' && typeof SigmaGraph[m] === 'function') {
            SigmaGraph[m]();
        }
    });

    document.addEventListener('keydown', function (e) {
        if (e.key !== 'Enter') return;
        var el = e.target;
        if (!_sgUiContains(el) || !el || el.tagName !== 'INPUT') return;
        var m = el.getAttribute('data-sg-keyenter');
        if (m && typeof SigmaGraph !== 'undefined' && typeof SigmaGraph[m] === 'function') {
            SigmaGraph[m]();
        }
    });

    // Populate the Filter tab's Entity dropdown whenever that tab is opened
    // (directly clicking the tab does not go through _switchToTab).
    var _sgFilterTabBtn = document.getElementById('sgTabFilter');
    if (_sgFilterTabBtn) {
        _sgFilterTabBtn.addEventListener('shown.bs.tab', function () {
            if (typeof SigmaGraph !== 'undefined' && typeof SigmaGraph.populateFilterEntityTypes === 'function') {
                SigmaGraph.populateFilterEntityTypes();
            }
        });
    }

    if (document.getElementById('sgSimulationSelect')
            && typeof SigmaGraph !== 'undefined'
            && typeof SigmaGraph.loadSimulations === 'function') {
        SigmaGraph.loadSimulations();
    }
    if (typeof KgGraphSource !== 'undefined') {
        document.addEventListener(KgGraphSource.CHANGE_EVENT, function () {
            if (typeof SigmaGraph !== 'undefined' && typeof SigmaGraph.onSimulationChange === 'function') {
                SigmaGraph.onSimulationChange();
            }
        });
    }

    document.addEventListener('click', function (e) {
        var nodeItem = e.target.closest('[data-sg-node-action]');
        if (nodeItem) {
            var nodeMenu = document.getElementById('sgNodeContextMenu');
            if (nodeMenu) nodeMenu.style.display = 'none';
            var action = nodeItem.getAttribute('data-sg-node-action');
            if (action === 'find-path-from' || action === 'find-path-to') {
                var pathUri = nodeItem.getAttribute('data-uri');
                if (typeof ExplorerFindPath !== 'undefined' && typeof ExplorerFindPath.open === 'function') {
                    ExplorerFindPath.open({
                        selectedId: pathUri,
                        role: action === 'find-path-to' ? 'to' : 'from'
                    });
                }
            } else if (action === 'expandHop') {
                var seedUri = nodeItem.getAttribute('data-uri');
                var depth = parseInt(nodeItem.getAttribute('data-depth') || '1', 10);
                if (!depth || depth < 1) depth = 1;
                if (seedUri && typeof SigmaGraph !== 'undefined' && typeof SigmaGraph.expandHop === 'function') {
                    SigmaGraph.expandHop(seedUri, depth);
                } else if (typeof showNotification === 'function') {
                    showNotification('No graph entity selected for expansion.', 'warning');
                }
            } else if (action === 'dashboard') {
                var url = nodeItem.getAttribute('data-url');
                var cls = nodeItem.getAttribute('data-class');
                var id = nodeItem.getAttribute('data-id');
                if (url && typeof openDashboardModal === 'function') openDashboardModal(url, cls, id);
            } else if (action === 'dataset-preview') {
                var dsUri = nodeItem.getAttribute('data-uri');
                var dsCls = nodeItem.getAttribute('data-class');
                var dsId = nodeItem.getAttribute('data-id');
                if (dsUri && typeof openDatasetPreviewModal === 'function') {
                    openDatasetPreviewModal(dsUri, dsCls, dsId);
                } else if (typeof showNotification === 'function') {
                    showNotification('Dataset preview is unavailable.', 'warning');
                }
            } else if (action === 'action-invoke') {
                var actUri = nodeItem.getAttribute('data-uri');
                var actName = nodeItem.getAttribute('data-action');
                var actLbl = nodeItem.getAttribute('data-label');
                var actDesc = nodeItem.getAttribute('data-description') || '';
                if (actUri && actName && typeof openEntityActionModal === 'function') {
                    openEntityActionModal(actUri, actName, actLbl, actDesc);
                } else if (typeof showNotification === 'function') {
                    showNotification('Action execution is unavailable.', 'warning');
                }
            } else if (action === 'business-rule') {
                var brUri = nodeItem.getAttribute('data-uri');
                var brName = nodeItem.getAttribute('data-rule');
                if (brUri && brName && typeof openEntityBusinessRuleModal === 'function') {
                    openEntityBusinessRuleModal(brUri, brName);
                } else if (typeof showNotification === 'function') {
                    showNotification('Business rule execution is unavailable.', 'warning');
                }
            } else if (action === 'virtual-attributes') {
                var vaUri = nodeItem.getAttribute('data-uri');
                if (vaUri && typeof computeVirtualAttributesForNode === 'function') {
                    computeVirtualAttributesForNode(vaUri);
                } else if (typeof showNotification === 'function') {
                    showNotification('Virtual attribute computation is unavailable.', 'warning');
                }
            } else if (action === 'shacl-facets') {
                var shUri = nodeItem.getAttribute('data-uri');
                if (shUri && typeof checkShaclFacetsForNode === 'function') {
                    checkShaclFacetsForNode(shUri);
                } else if (typeof showNotification === 'function') {
                    showNotification('Data quality checks are unavailable.', 'warning');
                }
            } else if (action === 'bridge' || action === 'open-source-context') {
                var url = nodeItem.getAttribute('data-url');
                if (url) {
                    try {
                        var qs = url.split('?')[1] || '';
                        var params = new URLSearchParams(qs);
                        var tgtDom = params.get('domain') || params.get('project') || '';
                        if (typeof showDomainLoading === 'function') {
                            showDomainLoading('Loading ' + (tgtDom || 'context') + '...');
                        }
                    } catch (_) { /* ignore */ }
                    window.location.href = url;
                }
            }
            return;
        }

        var ctxItem = e.target.closest('[data-sg-ctx]');
        if (ctxItem) {
            var menu = document.getElementById('sgContextMenu');
            if (menu) menu.style.display = 'none';
            var action = ctxItem.getAttribute('data-sg-ctx');
            if (typeof SigmaGraph !== 'undefined' && typeof SigmaGraph[action] === 'function') {
                SigmaGraph[action]();
            }
            return;
        }
        var menu = document.getElementById('sgContextMenu');
        if (menu && menu.style.display === 'block' && !menu.contains(e.target)) {
            menu.style.display = 'none';
        }
        var nodeMenu = document.getElementById('sgNodeContextMenu');
        if (nodeMenu && nodeMenu.style.display === 'block' && !nodeMenu.contains(e.target)) {
            nodeMenu.style.display = 'none';
        }
    });

    document.addEventListener('keydown', function (e) {
        if (e.key === 'Escape') {
            var menu = document.getElementById('sgContextMenu');
            if (menu) menu.style.display = 'none';
            var nodeMenu = document.getElementById('sgNodeContextMenu');
            if (nodeMenu) nodeMenu.style.display = 'none';
            var findPopup = document.getElementById('sgFindPopup');
            if (findPopup && !findPopup.classList.contains('d-none')) {
                findPopup.classList.add('d-none');
            }
            var groupsPopup = document.getElementById('sgGroupsPopup');
            if (groupsPopup && !groupsPopup.classList.contains('d-none')) {
                groupsPopup.classList.add('d-none');
            }
        }
    });
});
