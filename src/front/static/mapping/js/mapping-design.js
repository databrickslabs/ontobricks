/**
 * OntoBricks - Mapping Design JavaScript
 * D3.js Force-Directed Graph for Visual Mapping Designer
 * Extracted from _mapping_design.html per code_instructions.txt
 */


// MAPPING DESIGN - D3.js Force-Directed Graph
// =====================================================

let mappingMapInitialized = false;
let mappingMapSvg = null;
let mappingMapSimulation = null;
let mappingMapZoom = null;
let mappingMapNodes = [];
let mappingMapHasCentered = false;
let isMappingResizing = false;
/** Bumps on every initMappingDesigner call so a superseded concurrent run aborts. */
let mappingDesignerInitSeq = 0;

const MAPPING_PANEL_DEFAULT_HEIGHT = 320;
const MAPPING_PANEL_MIN_HEIGHT = 200;
const MAPPING_PANEL_HEIGHT_STORAGE_KEY = 'mappingDesignerPanelHeight';
const MAPPING_MAP_GRID_STORAGE_KEY = 'mappingMapGridVisible';

function isMappingMapGridVisible() {
    return sessionStorage.getItem(MAPPING_MAP_GRID_STORAGE_KEY) !== 'false';
}

function applyMappingMapGridVisibility() {
    const container = document.getElementById('mapping-map-container');
    const btn = document.getElementById('mappingMapToggleGrid');
    const visible = isMappingMapGridVisible();
    if (container) {
        container.classList.toggle('mapping-grid-visible', visible);
    }
    if (btn) {
        btn.classList.toggle('active', visible);
        btn.setAttribute('aria-pressed', visible ? 'true' : 'false');
        btn.title = visible ? 'Hide dot grid' : 'Show dot grid';
    }
}

function initMappingMapGridToggle() {
    const btn = document.getElementById('mappingMapToggleGrid');
    applyMappingMapGridVisibility();
    if (!btn || btn.dataset.bound === '1') return;
    btn.dataset.bound = '1';
    btn.onclick = () => {
        sessionStorage.setItem(
            MAPPING_MAP_GRID_STORAGE_KEY,
            String(!isMappingMapGridVisible())
        );
        applyMappingMapGridVisibility();
    };
}

/**
 * Bound columns that no longer exist in their source table, keyed by entity
 * class URI / relationship property URI. Populated from /mapping/schema-drift
 * so the designer can flag upstream schema changes without the user having to
 * run full diagnostics.
 */
const MappingDriftState = {
    entities: {},
    relationships: {}
};

// Drift is fetched once per designer render cycle. The fetch triggers a
// re-render to paint the markers, and that re-render must not fetch again —
// otherwise the designer loops, re-querying the warehouse forever.
let mappingDriftLoaded = false;

/**
 * Refresh MappingDriftState. Advisory only — a failure (no warehouse, no
 * permissions) leaves the designer working with no drift markers.
 */
async function loadSchemaDrift() {
    try {
        const response = await fetch('/mapping/schema-drift', { credentials: 'same-origin' });
        const data = await response.json();
        MappingDriftState.entities = (data.success && data.entities) || {};
        MappingDriftState.relationships = (data.success && data.relationships) || {};
    } catch (error) {
        console.log('[MappingDrift] Schema drift check unavailable:', error);
        MappingDriftState.entities = {};
        MappingDriftState.relationships = {};
    }
    mappingDriftLoaded = true;
}

/**
 * Columns of the currently open entity that have drifted, as a Set for
 * cheap per-column lookup while rendering the results grid.
 */
function driftedColumnsForEntity(classUri) {
    return new Set(MappingDriftState.entities[classUri]?.columns || []);
}

/**
 * Show/hide loading overlay for mapping designer
 */
function showMappingDesignerLoading(show) {
    const loadingEl = document.getElementById('mappingDesignerLoading');
    if (loadingEl) {
        loadingEl.style.display = show ? 'flex' : 'none';
        loadingEl.setAttribute('aria-hidden', show ? 'false' : 'true');
    }
}

/**
 * Load saved map layout from the Ontology Designer.
 * Hard-capped so a hung warehouse/session call cannot leave the Visual spinner on.
 */
async function loadMapLayout() {
    const ctrl = (typeof AbortController !== 'undefined') ? new AbortController() : null;
    const timer = ctrl ? setTimeout(() => ctrl.abort(), 8000) : null;
    try {
        const response = await fetch('/domain/map-layout', {
            credentials: 'same-origin',
            signal: ctrl ? ctrl.signal : undefined,
        });
        const data = await response.json();
        if (data.success && data.layout) {
            return data.layout;
        }
    } catch (error) {
        console.log('[MappingMap] Could not load map layout:', error);
    } finally {
        if (timer) clearTimeout(timer);
    }
    return null;
}

/** True for a relationship (ObjectProperty), false for an attribute (DatatypeProperty). */
function isRelationshipProperty(prop) {
    if (prop.type) {
        return prop.type === 'ObjectProperty' || prop.type === 'owl:ObjectProperty';
    }
    if (prop.range) {
        const range = prop.range.toLowerCase();
        if (range.startsWith('xsd:') || range.includes('string') || range.includes('integer') ||
            range.includes('decimal') || range.includes('date') || range.includes('boolean') ||
            range.includes('float') || range.includes('double') || range.includes('time')) {
            return false;
        }
    }
    return true;
}

/**
 * Initialize the mapping designer (D3.js Designer)
 */
async function initMappingDesigner(opts) {
    const seq = ++mappingDesignerInitSeq;
    const showLoading = !(opts && opts.showLoading === false);
    if (showLoading) {
        showMappingDesignerLoading(true);
    }
    initMappingMapGridToggle();
    setupMappingDesignerResizeHandle();
    restoreMappingDesignerPanelHeight();
    ensureMappingDesignerPlaceholder();
    
    // Wait for MappingState initialization (ontology + mappings fetched)
    if (!MappingState.initialized) {
        let attempts = 0;
        while (!MappingState.initialized && attempts < 50) {
            await new Promise(resolve => setTimeout(resolve, 100));
            attempts++;
        }
    }
    if (seq !== mappingDesignerInitSeq) return;
    
    const container = document.getElementById('mapping-map-container');
    if (!container) {
        console.error('Mapping Designer: Container not found');
        showMappingDesignerLoading(false);
        return;
    }
    
    try {
        // Clear every previous canvas layer (keep the loading overlay). A concurrent
        // init used to leave a second SVG behind because only the first was removed
        // — that ghost layer showed duplicate "Not Mapped" relationship paths until
        // a later re-init happened to clear one of them.
        container.querySelectorAll(':scope > svg').forEach(el => el.remove());
        container.querySelectorAll(':scope > .mapping-map-legend').forEach(el => el.remove());
        container.querySelectorAll(':scope > .map-empty-message').forEach(el => el.remove());
        
        // Get ontology data from MappingState; if missing, try fetching it once
        if (!MappingState.loadedOntology) {
            try {
                const resp = await fetch('/ontology/get-loaded-ontology', { credentials: 'same-origin' });
                const data = await resp.json();
                if (data.success && data.ontology) {
                    MappingState.loadedOntology = data.ontology;
                    PropertyPairs.sync(MappingState);
                    console.log('Mapping Designer: Fetched ontology on-demand —', data.ontology.classes?.length, 'classes');
                }
            } catch (e) {
                console.warn('Mapping Designer: On-demand ontology fetch failed:', e);
            }
        }
        if (seq !== mappingDesignerInitSeq) return;
        if (!MappingState.loadedOntology) {
            container.innerHTML += `
                <div class="map-empty-message text-center text-muted py-5">
                    <i class="bi bi-diagram-3 fs-1 d-block mb-3 opacity-50"></i>
                    <p class="mb-0">No ontology loaded.</p>
                    <p class="small">Load an ontology first to see the mapping design.</p>
                </div>
            `;
            showMappingDesignerLoading(false);
            mappingMapInitialized = true;
            return;
        }
        
        const classes = MappingState.loadedOntology.classes || [];
        const allProperties = MappingState.loadedOntology.properties || [];
        
        // Filter to only show ObjectProperties (relationships), not DatatypeProperties (attributes)
        const properties = allProperties.filter(isRelationshipProperty);
        
        if (classes.length === 0) {
            container.innerHTML += `
                <div class="map-empty-message text-center text-muted py-5">
                    <i class="bi bi-diagram-3 fs-1 d-block mb-3 opacity-50"></i>
                    <p class="mb-0">No entities defined in the ontology.</p>
                </div>
            `;
            showMappingDesignerLoading(false);
            mappingMapInitialized = true;
            applyMappingFocus();
            return;
        }
        
        // Load saved layout from Ontology Designer synchronously (fast, session-local).
        // Schema-drift is advisory (warehouse query, can take tens of seconds) — fire it
        // in the background so it never blocks the spinner.  Once it resolves, re-render
        // to pick up any drift indicators on nodes and panels.
        const savedLayout = await loadMapLayout();
        if (seq !== mappingDesignerInitSeq) return;
        if (!mappingDriftLoaded) {
            loadSchemaDrift().then(() => {
                if (mappingMapInitialized) initMappingDesigner({ showLoading: false });
            }).catch(() => {});
        }
        
        // Get mapping status (only count entries that have a SQL query as truly assigned)
        const mappedClassUris = new Set(
            MappingState.config.entities.filter(m => m.sql_query).map(m => m.ontology_class || m.class_uri)
        );
        const mappedPropertyUris = new Set(
            MappingState.config.relationships.filter(m => m.sql_query).map(m => m.property)
        );
        
        // Build lookup: class URI -> entity mapping (for attribute checks)
        const mappingByClassUri = {};
        MappingState.config.entities.forEach(m => {
            const uri = m.ontology_class || m.class_uri;
            if (uri) mappingByClassUri[uri] = m;
        });
        
        // Build nodes from classes with saved positions
        const nodes = classes.map((cls, idx) => {
            const savedPos = savedLayout?.positions?.[cls.name || cls.localName];
            const x = savedPos?.x ?? (100 + (idx % 5) * 150);
            const y = savedPos?.y ?? (100 + Math.floor(idx / 5) * 120);
            
            const isExcluded = !!cls.excluded;
            const isVirtual = !!cls.reference;
            const isMapped = mappedClassUris.has(cls.uri);
            const mappingStatus = isExcluded
                ? 'excluded'
                : (isVirtual ? 'virtual' : (isMapped ? entityAttributeStatus(cls, mappingByClassUri[cls.uri]) : 'unmapped'));
            
            return {
                id: cls.name || cls.localName,
                uri: cls.uri,
                name: cls.name || cls.localName,
                label: cls.label || cls.name || cls.localName,
                icon: cls.emoji || '📦',
                parent: cls.parent,
                mapped: isMapped,
                excluded: isExcluded,
                virtual: isVirtual,
                mappingStatus: mappingStatus,
                driftedColumns: MappingDriftState.entities[cls.uri]?.columns || [],
                x: x,
                y: y,
                // Fix positions - no animation
                fx: x,
                fy: y
            };
        });
        
        mappingMapNodes = nodes;
        
        // Build a set of excluded entity names for relationship exclusion
        const excludedEntityNames = new Set(
            nodes.filter(n => n.excluded).map(n => n.id)
        );
        
        // Build links from properties (relationships) and inheritance
        const links = [];
        const validNodeIds = new Set(nodes.map(n => n.id));
        // Resolve a class reference (name, local-name, or full URI) to the canonical node id.
        // Tries: exact → case-insensitive → URI local-part extraction (case-insensitive).
        const nodeIdByLower = new Map(nodes.map(n => [n.id.toLowerCase(), n.id]));
        const resolveNodeId = id => {
            if (!id) return null;
            if (validNodeIds.has(id)) return id;
            const lower = id.toLowerCase();
            if (nodeIdByLower.has(lower)) return nodeIdByLower.get(lower);
            // URI: extract local name after last '#' or '/'
            const localPart = id.includes('#') ? id.split('#').pop() : id.includes('/') ? id.split('/').pop() : null;
            if (localPart) {
                if (validNodeIds.has(localPart)) return localPart;
                if (nodeIdByLower.has(localPart.toLowerCase())) return nodeIdByLower.get(localPart.toLowerCase());
            }
            return null;
        };

        // Add relationship links (only if both domain and range exist as nodes)
        properties.forEach(prop => {
            if (prop.domain && prop.range) {
                const srcId = resolveNodeId(prop.domain);
                const tgtId = resolveNodeId(prop.range);
                if (!srcId || !tgtId) {
                    console.log(`[MappingMap] Skipping property "${prop.name}": domain="${prop.domain}" or range="${prop.range}" not found in nodes`);
                    return;
                }
                const isExcluded = !!prop.excluded
                    || excludedEntityNames.has(srcId)
                    || excludedEntityNames.has(tgtId);
                links.push({
                    source: srcId,
                    target: tgtId,
                    name: prop.name || prop.localName,
                    uri: prop.uri,
                    type: 'relationship',
                    direction: prop.direction || 'forward',
                    mapped: mappedPropertyUris.has(prop.uri),
                    excluded: isExcluded
                });
            }
        });

        (classes || []).forEach(cls => {
            const className = cls.name || cls.localName;
            if (!className || typeof outgoingRelationsForClass !== 'function') return;
            outgoingRelationsForClass(classes, properties, className).forEach(rel => {
                if (!rel.inherited) return;
                const srcId = resolveNodeId(className);
                const tgtId = resolveNodeId(rel.range);
                if (!srcId || !tgtId) return;
                const isExcluded = !!rel.excluded
                    || excludedEntityNames.has(rel.inheritedFrom)
                    || excludedEntityNames.has(srcId)
                    || excludedEntityNames.has(tgtId);
                links.push({
                    source: srcId,
                    target: tgtId,
                    name: rel.name || rel.localName,
                    uri: rel.uri,
                    type: 'relationship',
                    direction: rel.direction || 'forward',
                    mapped: mappedPropertyUris.has(rel.uri),
                    excluded: isExcluded,
                    inherited: true,
                    inheritedFrom: rel.inheritedFrom || '',
                });
            });
        });
        
        // Add inheritance links (only if parent exists as a node)
        classes.forEach(cls => {
            if (cls.parent) {
                const childId = cls.name || cls.localName;
                const parentId = resolveNodeId(cls.parent);
                if (!parentId) {
                    console.log(`[MappingMap] Skipping inheritance for "${childId}": parent "${cls.parent}" not found in nodes`);
                    return;
                }
                const isExcluded = !!cls.excluded || excludedEntityNames.has(parentId);
                links.push({
                    source: parentId,
                    target: childId,
                    name: 'inherits',
                    type: 'inheritance',
                    mapped: true,
                    excluded: isExcluded
                });
            }
        });
        
        // Count links between same pairs for offsetting
        const linkCountMap = new Map();
        links.forEach(link => {
            const key = [link.source, link.target].sort().join('|');
            linkCountMap.set(key, (linkCountMap.get(key) || 0) + 1);
        });
        
        const linkIndexMap = new Map();
        links.forEach(link => {
            const key = [link.source, link.target].sort().join('|');
            const count = linkCountMap.get(key);
            const idx = linkIndexMap.get(key) || 0;
            link.linkCount = count;
            link.linkIndex = idx;
            linkIndexMap.set(key, idx + 1);
        });
        
        // Create SVG (abort if a newer init superseded this run while we awaited)
        if (seq !== mappingDesignerInitSeq) return;
        const width = container.clientWidth;
        const height = container.clientHeight;
        
        const svg = d3.select(container)
            .append('svg')
            .attr('width', width)
            .attr('height', height);
        
        mappingMapSvg = svg;
        
        // Add zoom behavior
        mappingMapZoom = d3.zoom()
            .scaleExtent([0.3, 3])
            .on('zoom', (event) => {
                g.attr('transform', event.transform);
            });
        
        svg.call(mappingMapZoom);
        
        // Main group for transforms
        const g = svg.append('g');
        
        // Define arrow markers
        const defs = svg.append('defs');
        
        // Arrow for mapped relationships (green)
        defs.append('marker')
            .attr('id', 'mapping-arrow-mapped')
            .attr('viewBox', '0 -5 10 10')
            .attr('refX', 28)
            .attr('refY', 0)
            .attr('markerWidth', 6)
            .attr('markerHeight', 6)
            .attr('orient', 'auto')
            .append('path')
            .attr('d', 'M0,-5L10,0L0,5')
            .attr('fill', '#198754');
        
        // Arrow for unmapped relationships (red)
        defs.append('marker')
            .attr('id', 'mapping-arrow-unmapped')
            .attr('viewBox', '0 -5 10 10')
            .attr('refX', 28)
            .attr('refY', 0)
            .attr('markerWidth', 6)
            .attr('markerHeight', 6)
            .attr('orient', 'auto')
            .append('path')
            .attr('d', 'M0,-5L10,0L0,5')
            .attr('fill', '#dc3545');
        
        // Arrow for self-loops mapped
        defs.append('marker')
            .attr('id', 'mapping-arrow-self-mapped')
            .attr('viewBox', '0 -5 10 10')
            .attr('refX', 10)
            .attr('refY', 0)
            .attr('markerWidth', 5)
            .attr('markerHeight', 5)
            .attr('orient', 'auto')
            .append('path')
            .attr('d', 'M0,-5L10,0L0,5')
            .attr('fill', '#198754');
        
        // Arrow for self-loops unmapped
        defs.append('marker')
            .attr('id', 'mapping-arrow-self-unmapped')
            .attr('viewBox', '0 -5 10 10')
            .attr('refX', 10)
            .attr('refY', 0)
            .attr('markerWidth', 5)
            .attr('markerHeight', 5)
            .attr('orient', 'auto')
            .append('path')
            .attr('d', 'M0,-5L10,0L0,5')
            .attr('fill', '#dc3545');
        
        // Arrow for excluded relationships (grey)
        defs.append('marker')
            .attr('id', 'mapping-arrow-excluded')
            .attr('viewBox', '0 -5 10 10')
            .attr('refX', 28)
            .attr('refY', 0)
            .attr('markerWidth', 6)
            .attr('markerHeight', 6)
            .attr('orient', 'auto')
            .append('path')
            .attr('d', 'M0,-5L10,0L0,5')
            .attr('fill', '#ced4da');

        // Arrows for reverse-direction relationships — drawn at the path start
        // and rotated, so the head points back toward the source node.
        [
            ['mapping-arrow-start-mapped', '#198754'],
            ['mapping-arrow-start-unmapped', '#dc3545'],
            ['mapping-arrow-start-excluded', '#ced4da']
        ].forEach(([id, fill]) => {
            defs.append('marker')
                .attr('id', id)
                .attr('viewBox', '0 -5 10 10')
                .attr('refX', 28)
                .attr('refY', 0)
                .attr('markerWidth', 6)
                .attr('markerHeight', 6)
                .attr('orient', 'auto-start-reverse')
                .append('path')
                .attr('d', 'M0,-5L10,0L0,5')
                .attr('fill', fill);
        });

        // Arrow for inheritance (hollow)
        defs.append('marker')
            .attr('id', 'mapping-arrow-inheritance')
            .attr('viewBox', '0 -5 10 10')
            .attr('refX', 28)
            .attr('refY', 0)
            .attr('markerWidth', 8)
            .attr('markerHeight', 8)
            .attr('orient', 'auto')
            .append('path')
            .attr('d', 'M0,-5L10,0L0,5Z')
            .attr('fill', 'white')
            .attr('stroke', '#adb5bd')
            .attr('stroke-width', 1);
        
        // Create force simulation (static - no animation)
        mappingMapSimulation = d3.forceSimulation(nodes)
            .force('link', d3.forceLink(links).id(d => d.id).distance(180))
            .alphaDecay(1) // Instant decay - no animation
            .velocityDecay(1); // No velocity
        
        // Only add layout forces if no saved layout
        if (!savedLayout) {
            mappingMapSimulation
                .force('charge', d3.forceManyBody().strength(-400))
                .force('collision', d3.forceCollide().radius(60))
                .force('center', d3.forceCenter(width / 2, height / 2));
        }
        
        // Drag handlers - static mode, just update position
        function dragStarted(event, d) {
            d.fx = d.x;
            d.fy = d.y;
        }
        
        function dragged(event, d) {
            d.fx = event.x;
            d.fy = event.y;
            // Immediately update the tick
            mappingMapSimulation.alpha(0.01).restart();
        }
        
        function dragEnded(event, d) {
            // Keep fixed position
        }
        
        // Separate self-loops from regular links
        const selfLoopLinks = links.filter(l => {
            const sourceId = typeof l.source === 'object' ? l.source.id : l.source;
            const targetId = typeof l.target === 'object' ? l.target.id : l.target;
            return sourceId === targetId;
        });
        const regularLinks = links.filter(l => !selfLoopLinks.includes(l));
        
        // Count and index self-loops per node
        const selfLoopCountMap = new Map();
        selfLoopLinks.forEach(link => {
            const nodeId = typeof link.source === 'object' ? link.source.id : link.source;
            const count = selfLoopCountMap.get(nodeId) || 0;
            link.selfLoopIndex = count;
            selfLoopCountMap.set(nodeId, count + 1);
        });
        selfLoopLinks.forEach(link => {
            const nodeId = typeof link.source === 'object' ? link.source.id : link.source;
            link.selfLoopCount = selfLoopCountMap.get(nodeId);
        });
        
        // Draw regular relationship links
        const relationshipLinkElements = g.append('g')
            .selectAll('path')
            .data(regularLinks.filter(l => l.type === 'relationship'))
            .enter()
            .append('path')
            .attr('class', d => `mapping-map-link ${d.excluded ? 'excluded' : (d.mapped ? 'mapped' : 'unmapped')}${d.direction === 'reverse' ? ' reverse' : ''}${d.inherited ? ' inherited' : ''}`);
        
        // Draw inheritance links
        const inheritanceLinkElements = g.append('g')
            .selectAll('path')
            .data(regularLinks.filter(l => l.type === 'inheritance'))
            .enter()
            .append('path')
            .attr('class', d => `mapping-map-link inheritance${d.excluded ? ' excluded' : ''}`);
        
        // Draw self-loop links
        const selfLoopElements = g.append('g')
            .selectAll('path')
            .data(selfLoopLinks)
            .enter()
            .append('path')
            .attr('class', d => {
                const inherited = d.inherited ? ' inherited' : '';
                if (d.excluded) return `mapping-map-link self-loop excluded${inherited}`;
                return `mapping-map-link self-loop ${d.mapped ? 'mapped' : 'unmapped'}${inherited}`;
            })
            .attr('marker-end', d => {
                if (d.excluded) return 'url(#mapping-arrow-excluded)';
                return d.mapped ? 'url(#mapping-arrow-self-mapped)' : 'url(#mapping-arrow-self-unmapped)';
            });
        
        // Draw clickable hitareas at link midpoints (for relationships only)
        const linkHitareas = g.append('g')
            .selectAll('circle')
            .data(links.filter(l => l.type === 'relationship'))
            .enter()
            .append('circle')
            .attr('class', d => `mapping-map-link-hitarea ${d.excluded ? 'excluded' : (d.mapped ? 'mapped' : 'unmapped')}`)
            .attr('r', 8)
            .attr('stroke-width', 1.5)
            .on('click', function(event, d) {
                event.stopPropagation();
                
                // Highlight clicked hitarea
                d3.selectAll('.mapping-map-link-hitarea').classed('selected', false);
                d3.select(this).classed('selected', true);
                
                // Clear entity selection
                d3.selectAll('.mapping-map-node').classed('selected', false);
                
                // Open relationship mapping panel
                openRelationshipMappingFromDesign(d);
            })
            .on('contextmenu', function(event, d) {
                event.preventDefault();
                event.stopPropagation();

                if (window.isActiveVersion === false) return;
                
                // Highlight clicked hitarea
                d3.selectAll('.mapping-map-link-hitarea').classed('selected', false);
                d3.select(this).classed('selected', true);
                
                // Clear entity selection
                d3.selectAll('.mapping-map-node').classed('selected', false);
                
                // Show context menu for relationship
                showMappingMapContextMenu(event, d, 'relationship', container);
            });
        
        // Draw relationship labels
        const linkLabels = g.append('g')
            .selectAll('text')
            .data(links.filter(l => l.type === 'relationship'))
            .enter()
            .append('text')
            .attr('class', d => `mapping-map-link-label ${d.excluded ? 'excluded' : (d.mapped ? 'mapped' : 'unmapped')}`)
            .text(d => d.name);
        
        // Track if we're dragging
        let isDragging = false;
        
        // Draw nodes
        const nodeElements = g.append('g')
            .selectAll('g')
            .data(nodes)
            .enter()
            .append('g')
            .attr('class', d => `mapping-map-node ${d.excluded ? 'excluded' : (d.mappingStatus || (d.mapped ? 'mapped' : 'unmapped'))}`)
            .call(d3.drag()
                .on('start', function(event, d) {
                    isDragging = false;
                    dragStarted(event, d);
                })
                .on('drag', function(event, d) {
                    isDragging = true;
                    dragged(event, d);
                })
                .on('end', dragEnded));
        
        // Invisible hitarea circle
        nodeElements.append('circle')
            .attr('class', 'mapping-map-node-hitarea')
            .attr('r', 25);
        
        // Emoji icon (centered via CSS dominant-baseline: central)
        nodeElements.append('text')
            .attr('class', 'mapping-map-node-icon')
            .text(d => d.icon);

        // Virtual entity: green like a mapped one, marked with the reference glyph
        _appendVirtualBadge(nodeElements.filter(d => d.virtual));
        
        // Node label
        nodeElements.append('text')
            .attr('class', 'mapping-map-node-label')
            .attr('dy', 35)
            .text(d => d.name);
        
        // Passive schema-drift marker — the mapping is intact, the source
        // table lost a column it is bound to.
        nodeElements.filter(d => d.driftedColumns.length > 0)
            .append('text')
            .attr('class', 'mapping-map-node-drift')
            .attr('dx', 16)
            .attr('dy', -14)
            .text('⚠');
        
        // Tooltip
        const statusLabels = { mapped: 'Mapped', unmapped: 'Not Mapped', partial: 'Attributes Missing', excluded: 'Excluded', virtual: 'Virtual (mapped in another context)' };
        nodeElements.append('title')
            .text(d => {
                const status = `${d.name} (${statusLabels[d.mappingStatus] || 'Not Mapped'})`;
                return d.driftedColumns.length
                    ? `${status}\nSchema drift — missing in source: ${d.driftedColumns.join(', ')}`
                    : status;
            });
        
        // Click to open mapping panel
        nodeElements.on('click', function(event, d) {
            if (isDragging) {
                isDragging = false;
                return;
            }
            
            event.stopPropagation();
            
            // Clear relationship selection
            d3.selectAll('.mapping-map-link-hitarea').classed('selected', false);
            
            // Highlight selected node
            d3.selectAll('.mapping-map-node').classed('selected', false);
            d3.select(this).classed('selected', true);
            
            // Open entity mapping panel
            openEntityMappingFromDesign(d);
        });
        
        // Right-click context menu for entities (suppressed in view mode)
        nodeElements.on('contextmenu', function(event, d) {
            event.preventDefault();
            event.stopPropagation();

            if (window.isActiveVersion === false) return;
            
            // Highlight selected node
            d3.selectAll('.mapping-map-node').classed('selected', false);
            d3.select(this).classed('selected', true);
            
            // Show context menu
            showMappingMapContextMenu(event, d, 'entity', container);
        });
        
        // Hide context menu and close panel when clicking on SVG background
        svg.on('click', function() {
            hideMappingMapContextMenu();
            d3.selectAll('.mapping-map-node').classed('selected', false);
            d3.selectAll('.mapping-map-link-hitarea').classed('selected', false);
            guardedCloseMappingPanel();
        });
        
        svg.on('contextmenu', function(event) {
            // Only show canvas context menu if clicking on background (not on a node or link)
            if (event.target.tagName === 'svg' || 
                (event.target.closest('g.mapping-map-node') === null && 
                 !event.target.classList.contains('mapping-map-link-hitarea'))) {
                event.preventDefault();
                hideMappingMapContextMenu();
                if (window.isActiveVersion !== false) {
                    showMappingMapCanvasContextMenu(event, container);
                }
            }
        });
        
        // Update positions on simulation tick
        mappingMapSimulation.on('tick', () => {
            // Regular relationship links
            relationshipLinkElements.attr('d', d => {
                const sx = d.source.x, sy = d.source.y;
                const tx = d.target.x, ty = d.target.y;
                
                if (d.linkCount > 1) {
                    const offset = (d.linkIndex - (d.linkCount - 1) / 2) * 40;
                    const mx = (sx + tx) / 2;
                    const my = (sy + ty) / 2;
                    const rawDx = tx - sx;
                    const rawDy = ty - sy;
                    const canonFwd = d.source.id <= d.target.id;
                    const dx = canonFwd ? rawDx : -rawDx;
                    const dy = canonFwd ? rawDy : -rawDy;
                    const len = Math.sqrt(dx * dx + dy * dy) || 1;
                    const px = -dy / len;
                    const py = dx / len;
                    const cx = mx + px * offset;
                    const cy = my + py * offset;
                    return `M${sx},${sy} Q${cx},${cy} ${tx},${ty}`;
                }
                
                return `M${sx},${sy} L${tx},${ty}`;
            });
            
            // Inheritance links
            inheritanceLinkElements.attr('d', d => {
                const sx = d.source.x, sy = d.source.y;
                const tx = d.target.x, ty = d.target.y;
                return `M${sx},${sy} L${tx},${ty}`;
            });
            
            // Self-loop links
            selfLoopElements.attr('d', d => {
                const node = typeof d.source === 'object' ? d.source : nodes.find(n => n.id === d.source);
                if (!node) return '';
                
                const x = node.x;
                const y = node.y;
                const r = 35;
                const loopSize = 40;
                
                const baseAngle = -45;
                const angleStep = 90;
                const angle = (baseAngle + d.selfLoopIndex * angleStep) * Math.PI / 180;
                
                const nodeRadius = 25;
                const startAngle = angle - 0.3;
                const endAngle = angle + 0.3;
                
                const startX = x + Math.cos(startAngle) * nodeRadius;
                const startY = y + Math.sin(startAngle) * nodeRadius;
                const endX = x + Math.cos(endAngle) * nodeRadius;
                const endY = y + Math.sin(endAngle) * nodeRadius;
                
                const ctrlDist = loopSize + r;
                const ctrl1X = x + Math.cos(startAngle) * ctrlDist;
                const ctrl1Y = y + Math.sin(startAngle) * ctrlDist;
                const ctrl2X = x + Math.cos(endAngle) * ctrlDist;
                const ctrl2Y = y + Math.sin(endAngle) * ctrlDist;
                
                return `M${startX},${startY} C${ctrl1X},${ctrl1Y} ${ctrl2X},${ctrl2Y} ${endX},${endY}`;
            });
            
            // Link hitareas
            linkHitareas.attr('cx', d => {
                const sourceId = typeof d.source === 'object' ? d.source.id : d.source;
                const targetId = typeof d.target === 'object' ? d.target.id : d.target;
                const sx = typeof d.source === 'object' ? d.source.x : nodes.find(n => n.id === d.source)?.x || 0;
                const tx = typeof d.target === 'object' ? d.target.x : nodes.find(n => n.id === d.target)?.x || 0;
                
                if (sourceId === targetId) {
                    const baseAngle = -45;
                    const angleStep = 90;
                    const angle = (baseAngle + (d.selfLoopIndex || 0) * angleStep) * Math.PI / 180;
                    return sx + Math.cos(angle) * 55;
                }
                
                if (d.linkCount > 1) {
                    const mx = (sx + tx) / 2;
                    const rawDx = tx - sx;
                    const rawDy = (typeof d.target === 'object' ? d.target.y : nodes.find(n => n.id === d.target)?.y || 0) - 
                               (typeof d.source === 'object' ? d.source.y : nodes.find(n => n.id === d.source)?.y || 0);
                    const canonFwd = d.source.id <= d.target.id;
                    const dx = canonFwd ? rawDx : -rawDx;
                    const dy = canonFwd ? rawDy : -rawDy;
                    const len = Math.sqrt(dx * dx + dy * dy) || 1;
                    const offset = (d.linkIndex - (d.linkCount - 1) / 2) * 40;
                    return mx + (-dy / len) * offset * 0.5;
                }
                
                return (sx + tx) / 2;
            })
            .attr('cy', d => {
                const sourceId = typeof d.source === 'object' ? d.source.id : d.source;
                const targetId = typeof d.target === 'object' ? d.target.id : d.target;
                const sy = typeof d.source === 'object' ? d.source.y : nodes.find(n => n.id === d.source)?.y || 0;
                const ty = typeof d.target === 'object' ? d.target.y : nodes.find(n => n.id === d.target)?.y || 0;
                
                if (sourceId === targetId) {
                    const baseAngle = -45;
                    const angleStep = 90;
                    const angle = (baseAngle + (d.selfLoopIndex || 0) * angleStep) * Math.PI / 180;
                    return sy + Math.sin(angle) * 55;
                }
                
                if (d.linkCount > 1) {
                    const my = (sy + ty) / 2;
                    const rawDx = (typeof d.target === 'object' ? d.target.x : nodes.find(n => n.id === d.target)?.x || 0) - 
                               (typeof d.source === 'object' ? d.source.x : nodes.find(n => n.id === d.source)?.x || 0);
                    const rawDy = ty - sy;
                    const canonFwd = d.source.id <= d.target.id;
                    const dx = canonFwd ? rawDx : -rawDx;
                    const dy = canonFwd ? rawDy : -rawDy;
                    const len = Math.sqrt(dx * dx + dy * dy) || 1;
                    const offset = (d.linkIndex - (d.linkCount - 1) / 2) * 40;
                    return my + (dx / len) * offset * 0.5;
                }
                
                return (sy + ty) / 2;
            });
            
            // Link labels
            linkLabels.each(function(d) {
                const sourceId = typeof d.source === 'object' ? d.source.id : d.source;
                const targetId = typeof d.target === 'object' ? d.target.id : d.target;
                const sx = typeof d.source === 'object' ? d.source.x : 0;
                const sy = typeof d.source === 'object' ? d.source.y : 0;
                const tx = typeof d.target === 'object' ? d.target.x : 0;
                const ty = typeof d.target === 'object' ? d.target.y : 0;
                
                let mx, my;
                
                if (sourceId === targetId) {
                    const node = typeof d.source === 'object' ? d.source : nodes.find(n => n.id === d.source);
                    const baseAngle = -45;
                    const angleStep = 90;
                    const angle = (baseAngle + (d.selfLoopIndex || 0) * angleStep) * Math.PI / 180;
                    mx = node.x + Math.cos(angle) * 75;
                    my = node.y + Math.sin(angle) * 75;
                    d3.select(this).classed('self-loop-label', true);
                } else if (d.linkCount > 1) {
                    mx = (sx + tx) / 2;
                    my = (sy + ty) / 2;
                    const rawDx = tx - sx;
                    const rawDy = ty - sy;
                    const canonFwd = d.source.id <= d.target.id;
                    const dx = canonFwd ? rawDx : -rawDx;
                    const dy = canonFwd ? rawDy : -rawDy;
                    const len = Math.sqrt(dx * dx + dy * dy) || 1;
                    const offset = (d.linkIndex - (d.linkCount - 1) / 2) * 40;
                    // Use offset*0.5: label at Bezier midpoint (t=0.5), not at control point.
                    mx += (-dy / len) * offset * 0.5;
                    my += (dx / len) * offset * 0.5;
                } else {
                    mx = (sx + tx) / 2;
                    my = (sy + ty) / 2 - 8;
                }
                
                d3.select(this)
                    .attr('x', mx)
                    .attr('y', my);
            });
            
            // Node positions
            nodeElements.attr('transform', d => `translate(${d.x},${d.y})`);
        });
        
        // Add legend
        const legend = document.createElement('div');
        legend.className = 'mapping-map-legend';
        legend.innerHTML = `
            <div class="mapping-map-legend-title">Legend</div>
            <div class="mapping-map-legend-item">
                <div class="mapping-map-legend-line mapped"></div>
                <span>Mapped</span>
            </div>
            <div class="mapping-map-legend-item">
                <div class="mapping-map-legend-line partial"></div>
                <span>Attributes Missing</span>
            </div>
            <div class="mapping-map-legend-item">
                <div class="mapping-map-legend-line unmapped"></div>
                <span>Not Mapped</span>
            </div>
            <div class="mapping-map-legend-item">
                <div class="mapping-map-legend-line inheritance"></div>
                <span>Inheritance</span>
            </div>
            <div class="mapping-map-legend-item">
                <div class="mapping-map-legend-line inherited"></div>
                <span>Inherited relation</span>
            </div>
            <div class="mapping-map-legend-item">
                <div class="mapping-map-legend-line virtual"></div>
                <span>Virtual</span>
            </div>
            <div class="mapping-map-legend-item">
                <div class="mapping-map-legend-line excluded"></div>
                <span>Excluded</span>
            </div>
        `;
        container.appendChild(legend);
        
        mappingMapInitialized = true;
        centerMappingDiagram(false);
        // Re-apply the open panel selection after a Visual redraw.
        if (currentPanelType && currentPanelUri) {
            highlightMappingMapSelection(currentPanelType, currentPanelUri, null);
        }
        applyMappingFocus();
        
        // Bind zoom controls
        document.getElementById('mappingMapZoomIn')?.addEventListener('click', () => {
            svg.transition().duration(300).call(mappingMapZoom.scaleBy, 1.3);
        });
        
        document.getElementById('mappingMapZoomOut')?.addEventListener('click', () => {
            svg.transition().duration(300).call(mappingMapZoom.scaleBy, 0.7);
        });
        
        document.getElementById('mappingMapResetView')?.addEventListener('click', () => {
            centerMappingDiagram(true);
        });
        
        document.getElementById('mappingMapResetLayout')?.addEventListener('click', async () => {
            // Reload saved layout from Ontology Designer
            const layout = await loadMapLayout();
            if (layout && layout.positions) {
                nodes.forEach((node, idx) => {
                    const savedPos = layout.positions[node.id];
                    if (savedPos) {
                        node.x = savedPos.x;
                        node.y = savedPos.y;
                        node.fx = savedPos.x;
                        node.fy = savedPos.y;
                    } else {
                        // Default grid position
                        node.x = 100 + (idx % 5) * 150;
                        node.y = 100 + Math.floor(idx / 5) * 120;
                        node.fx = node.x;
                        node.fy = node.y;
                    }
                });
                mappingMapSimulation.alpha(0.01).restart();
                centerMappingDiagram(true);
                
                if (typeof showNotification === 'function') {
                    showNotification('Layout restored from Ontology Studio', 'info', 2000);
                }
            } else {
                if (typeof showNotification === 'function') {
                    showNotification('No saved layout found', 'warning', 2000);
                }
            }
        });
        
    } catch (error) {
        console.error('Error initializing mapping map:', error);
    } finally {
        // Always clear — a prior show(true) can outlive a silent re-init
        // (showLoading:false), and a hung overlay is worse than a brief flash.
        const hide = () => showMappingDesignerLoading(false);
        if (showLoading) setTimeout(hide, 500);
        else hide();
    }
}

/**
 * Refresh the mapping design view (update mapping status)
 */
function refreshMappingDesign() {
    // An explicit refresh follows a mapping change, so the drift picture may
    // have changed too — allow exactly one new drift fetch.
    mappingDriftLoaded = false;
    initMappingDesigner();
}

/**
 * 'mapped' when every included data property of *cls* has a column in *em*,
 * else 'partial' (excluded attributes never create a gap).
 */
function entityAttributeStatus(cls, em) {
    const attrMap = (em && em.attribute_mappings) || {};
    const excludedAttrs = new Set((em && em.excluded_attributes) || []);
    const missing = ((cls && cls.dataProperties) || []).some(dp => {
        const name = dp.name || dp.localName || '';
        return name && !excludedAttrs.has(name) && !attrMap[name];
    });
    return missing ? 'partial' : 'mapped';
}

/**
 * Briefly pulse a node / link / tree row that a running Auto-Map just mapped.
 */
/**
 * Top-right reference glyph (↗) on a virtual entity node: it is mapped in another context.
 */
function _appendVirtualBadge(nodeSelection) {
    nodeSelection.append('circle')
        .attr('class', 'mapping-map-node-virtual-bg')
        .attr('cx', 16)
        .attr('cy', -16)
        .attr('r', 9)
        .attr('role', 'img')
        .attr('aria-label', 'Virtual entity');

    nodeSelection.append('text')
        .attr('class', 'mapping-map-node-virtual-icon')
        .attr('x', 16)
        .attr('y', -16)
        .attr('aria-hidden', 'true')
        .text('\u2197');
}

function flashLiveMapped(el) {
    if (!el || !el.classList) return;
    el.classList.remove('live-mapped');
    void el.getBoundingClientRect();
    el.classList.add('live-mapped');
    setTimeout(() => el.classList.remove('live-mapped'), 2500);
}

/**
 * Re-colour the existing Visual canvas from MappingState in place — no
 * redraw, so zoom / pan / selection survive the 1.5s Auto-Map poll.
 */
function refreshMappingMapStatus(changedUris) {
    if (typeof d3 === 'undefined' || !mappingMapInitialized) return;
    const cfg = MappingState.config || {};
    const classByUri = new Map(((MappingState.loadedOntology || {}).classes || []).map(c => [c.uri, c]));
    const entityByUri = new Map();
    (cfg.entities || []).forEach(m => entityByUri.set(m.ontology_class || m.class_uri, m));
    const mappedProps = new Set((cfg.relationships || []).filter(m => m.sql_query).map(m => m.property));
    const changed = new Set(changedUris || []);

    d3.selectAll('.mapping-map-node').each(function(d) {
        // A virtual entity is mapped in its source context: its status never changes here.
        if (!d || d.excluded || d.virtual) return;
        const em = entityByUri.get(d.uri);
        d.mapped = !!(em && em.sql_query);
        d.mappingStatus = d.mapped ? entityAttributeStatus(classByUri.get(d.uri), em) : 'unmapped';
        d3.select(this)
            .classed('mapped', d.mappingStatus === 'mapped')
            .classed('partial', d.mappingStatus === 'partial')
            .classed('unmapped', d.mappingStatus === 'unmapped');
        if (changed.has(d.uri)) flashLiveMapped(this);
    });

    d3.selectAll('.mapping-map-link, .mapping-map-link-hitarea, .mapping-map-link-label').each(function(d) {
        if (!d || d.type !== 'relationship' || d.excluded) return;
        d.mapped = mappedProps.has(d.uri);
        const sel = d3.select(this).classed('mapped', d.mapped).classed('unmapped', !d.mapped);
        if (sel.classed('self-loop')) {
            sel.attr('marker-end', d.mapped ? 'url(#mapping-arrow-self-mapped)' : 'url(#mapping-arrow-self-unmapped)');
        }
        if (changed.has(d.uri) && sel.classed('mapping-map-link-hitarea')) flashLiveMapped(this);
    });
}

/**
 * Repaint Visual + List + status cards after MappingState changed outside
 * the panels (a running Auto-Map streaming per-item results).
 */
function refreshMappingLiveStatus(changedUris) {
    refreshMappingMapStatus(changedUris);
    if (window.ManualModule && typeof ManualModule.refreshLive === 'function') {
        ManualModule.refreshLive(changedUris);
    }
    if (typeof window.updateMappingCompletionStatus === 'function') {
        window.updateMappingCompletionStatus();
    }
}

// Alias for compatibility
function loadOntologyIntoMappingDesigner() {
    refreshMappingDesign();
}

// ==========================================================================
// MAPPING RIGHT PANEL MANAGEMENT
// ==========================================================================

let currentPanelType = null; // 'entity' or 'relationship'
let currentPanelUri = null;
let currentPanelDirty = false;
// Body element id of the host holding the panel. Studio Visual and List share
// `#panelBody` in `#mappingRightPanel`.
let currentPanelHostId = null;

/**
 * Highlight the matching node/link on the Visual canvas (no panel open).
 * Matches by URI first, then by name / localName / id.
 */
function highlightMappingMapSelection(type, uri, name) {
    if (typeof d3 === 'undefined') return;
    d3.selectAll('.mapping-map-node').classed('selected', false);
    d3.selectAll('.mapping-map-link-hitarea').classed('selected', false);

    const matches = (d) => {
        if (!d) return false;
        if (uri && d.uri && d.uri === uri) return true;
        if (name && (d.name === name || d.id === name || d.localName === name)) return true;
        return false;
    };

    if (type === 'entity') {
        d3.selectAll('.mapping-map-node').filter(matches).classed('selected', true);
        return;
    }
    d3.selectAll('.mapping-map-link-hitarea').filter(matches).classed('selected', true);
}

/**
 * Highlight the matching row in the List tree (no panel open).
 * Expands collapsed ancestors and scrolls the row into view when found.
 */
function highlightMappingListSelection(type, uri, name) {
    if (window.ManualModule && typeof ManualModule.selectInTree === 'function') {
        ManualModule.selectInTree(type, uri, name);
        return;
    }
    const tree = document.getElementById('manualAssignmentTree');
    if (!tree) return;
    tree.querySelectorAll('.manual-tree-node-content.selected').forEach(el => {
        el.classList.remove('selected');
    });
    let node = null;
    if (uri) {
        node = tree.querySelector(`.manual-tree-node.item-node[data-type="${type}"][data-uri="${CSS.escape(uri)}"]`);
    }
    if (!node && name) {
        node = Array.from(tree.querySelectorAll(`.manual-tree-node.item-node[data-type="${type}"]`))
            .find(el => el.dataset.name === name);
    }
    if (!node) return;
    const content = node.querySelector('.manual-tree-node-content');
    if (content) content.classList.add('selected');
}

/**
 * Keep Visual and List selection in sync for the open panel item.
 */
function syncMappingSelection(type, uri, name) {
    highlightMappingMapSelection(type, uri, name);
    highlightMappingListSelection(type, uri, name);
}
window.syncMappingSelection = syncMappingSelection;
window.highlightMappingMapSelection = highlightMappingMapSelection;
window.highlightMappingListSelection = highlightMappingListSelection;

/**
 * Find a class or property by IRI, falling back to its name. The IRI goes first
 * because two namespaces can hold the same name.
 */
function findOntologyItem(items, ref) {
    return (ref.uri && items.find(i => i.uri === ref.uri))
        || (ref.name && items.find(i => i.name === ref.name || i.localName === ref.name))
        || undefined;
}

/**
 * Open the right panel for entity mapping
 */
function openEntityMappingFromDesign(entity) {
    if (!MappingState.loadedOntology || !MappingState.loadedOntology.classes) {
        showNotification('No ontology loaded', 'warning');
        return;
    }
    
    const ontologyClass = findOntologyItem(MappingState.loadedOntology.classes, entity);
    
    if (!ontologyClass) {
        showNotification(`Entity "${entity.name}" not found in ontology`, 'warning');
        return;
    }

    if (ontologyClass.reference) {
        renderVirtualEntityPanel(ontologyClass);
        return;
    }
    
    currentPanelType = 'entity';
    currentPanelUri = ontologyClass.uri;
    
    const panelTitle = document.getElementById('panelTitle');
    panelTitle.innerHTML = `<i class="bi bi-box"></i> <span id="panelItemName">${ontologyClass.label || ontologyClass.name}</span>`;
    
    syncMappingSelection(
        'entity',
        ontologyClass.uri,
        ontologyClass.name || ontologyClass.localName
    );
    loadEntityPanelContent(ontologyClass.uri, ontologyClass.label || ontologyClass.name);
    openMappingPanel();
}

/**
 * Read-only panel for a virtual entity: it is mapped in its source context and
 * cannot be mapped here. Its relationships are mapped as usual.
 */
function renderVirtualEntityPanel(cls) {
    const panelBody = document.getElementById('panelBody');
    const label = cls.label || cls.name || cls.localName;
    const name = cls.name || cls.localName;
    const origin = escapeHtml((cls.importedFrom || {}).domain || 'another context');
    claimMappingPanel(panelBody, 'entity', cls.uri);
    document.getElementById('panelTitle').innerHTML =
        `<i class="bi bi-box"></i> <span id="panelItemName">${escapeHtml(label)}</span>`;
    syncMappingSelection('entity', cls.uri, name);
    panelBody.innerHTML = `
        <div class="p-3">
            <div class="alert alert-success small mb-3">
                <i class="bi bi-box-arrow-up-right me-1"></i>
                Virtual entity: mapped in <strong>${origin}</strong>. Nothing to map here.
            </div>
            <p class="small text-muted mb-3">
                Its relationships are mapped in this context. The entity IRIs are those of ${origin}.
            </p>
            <button type="button" class="btn btn-outline-secondary btn-sm" id="virtualEntityUnlinkBtn">
                <i class="bi bi-link-45deg"></i> Unlink to map it here
            </button>
        </div>`;
    document.getElementById('virtualEntityUnlinkBtn')
        .addEventListener('click', () => unlinkVirtualEntity(name));
    openMappingPanel();
}

async function unlinkVirtualEntity(name) {
    try {
        const resp = await fetch('/ontology/entity-import/unlink', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ entity: name }),
        });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok || body.success === false) {
            throw new Error(body.message || `Request failed (${resp.status})`);
        }
    } catch (err) {
        showNotification(`Unlink failed: ${err.message}`, 'danger');
        return;
    }
    closeActiveMappingPanel();
    MappingState.loadedOntology = null;
    refreshMappingDesign();
    showNotification(`${name} is now local to this context`, 'success', 3000);
}

/**
 * Open the right panel for relationship mapping
 */
function openRelationshipMappingFromDesign(rel) {
    if (!MappingState.loadedOntology || !MappingState.loadedOntology.properties) {
        showNotification('No ontology loaded', 'warning');
        return;
    }
    
    const ontologyProperty = findOntologyItem(MappingState.loadedOntology.properties, rel);
    
    if (!ontologyProperty) {
        showNotification(`Relationship "${rel.name}" not found in ontology`, 'warning');
        return;
    }
    
    currentPanelType = 'relationship';
    currentPanelUri = ontologyProperty.uri;
    
    const panelTitle = document.getElementById('panelTitle');
    panelTitle.innerHTML = `<i class="bi bi-arrow-left-right"></i> <span id="panelItemName">${ontologyProperty.label || ontologyProperty.name}</span>`;
    
    syncMappingSelection(
        'relationship',
        ontologyProperty.uri,
        ontologyProperty.name || ontologyProperty.localName
    );
    loadRelationshipPanelContent(ontologyProperty);
    openMappingPanel();
}

/**
 * Open the mapping panel
 */
function openMappingPanel() {
    setTimeout(resizeMapSvg, 0);
}

/**
 * Register the host that now holds the entity/relationship panel markup.
 * Any other host is closed first so only one copy of those ids exists.
 * Callers that render panel content must call this before initialising it —
 * runEntityPanelQuery() / runRelPanelQuery() drop their results when the
 * panel type does not match the host they were started from.
 *
 * @param {HTMLElement} panelBody - The body element receiving the markup
 * @param {string} type - 'entity' or 'relationship'
 * @param {string} uri - URI of the ontology item being mapped
 */
function claimMappingPanel(panelBody, type, uri) {
    const hostId = panelBody?.id || 'panelBody';
    if (currentPanelHostId && currentPanelHostId !== hostId) {
        closeActiveMappingPanel();
    }
    currentPanelHostId = hostId;
    currentPanelType = type;
    currentPanelUri = uri;
    currentPanelDirty = false;
    _renderAutoMapPanelButton();
}

function markMappingPanelDirty() {
    currentPanelDirty = true;
}

/**
 * Drop panel ownership and invalidate in-flight panel queries.
 * Called by every host when it tears its panel down.
 */
function releaseMappingPanel() {
    currentPanelHostId = null;
    currentPanelType = null;
    currentPanelUri = null;
    currentPanelDirty = false;
    _renderAutoMapPanelButton();
    
    if (EntityPanelState._autoLoadTimer) {
        clearTimeout(EntityPanelState._autoLoadTimer);
        EntityPanelState._autoLoadTimer = null;
    }
    EntityPanelState._generation++;
}

/**
 * Close whichever host currently holds the panel.
 */
function closeActiveMappingPanel() {
    closeMappingPanel();
}

/**
 * Close the mapping panel
 */
function closeMappingPanel() {
    releaseMappingPanel();
    
    const panelBody = document.getElementById('panelBody');
    if (panelBody) {
        panelBody.innerHTML = renderMappingPanelPlaceholder();
    }
    const panelTitle = document.getElementById('panelTitle');
    if (panelTitle) {
        panelTitle.innerHTML = '<span id="panelItemName">Select Item</span>';
    }
    
    // Clear selections on map and List tree
    d3.selectAll('.mapping-map-node').classed('selected', false);
    d3.selectAll('.mapping-map-link-hitarea').classed('selected', false);
    document.querySelectorAll('#manualAssignmentTree .manual-tree-node-content.selected').forEach(el => {
        el.classList.remove('selected');
    });
    if (window.ManualModule) {
        window.ManualModule.currentItem = null;
    }
    
    setTimeout(resizeMapSvg, 0);
}

/**
 * Close the panel with auto-save (used for explicit user dismissal via X or background click).
 * Skips save when viewing a non-active (read-only) version.
 * savePanelMapping() calls closeMappingPanel() internally, so no double-close.
 */
function guardedCloseMappingPanel() {
    if (!currentPanelType) {
        closeMappingPanel();
        return;
    }
    if (window.isActiveVersion === false) {
        closeMappingPanel();
        return;
    }
    if (!currentPanelDirty) {
        closeMappingPanel();
        return;
    }
    savePanelMapping();
}

/**
 * Center and fit the mapping diagram in the canvas container.
 *
 * @param {boolean} [animate=false] - Whether to animate the transform transition.
 */
function centerMappingDiagram(animate = false) {
    const container = document.getElementById('mapping-map-container');
    if (!container || !mappingMapSvg || !mappingMapZoom) return;

    const width = container.clientWidth;
    const height = container.clientHeight;
    if (width <= 0 || height <= 0) return;

    const nodes = mappingMapNodes || [];
    if (!nodes.length) {
        mappingMapSvg.call(mappingMapZoom.transform, d3.zoomIdentity);
        return;
    }

    let minX = Infinity, maxX = -Infinity, minY = Infinity, maxY = -Infinity;
    nodes.forEach(n => {
        const x = Number.isFinite(n.x) ? n.x : (Number.isFinite(n.fx) ? n.fx : null);
        const y = Number.isFinite(n.y) ? n.y : (Number.isFinite(n.fy) ? n.fy : null);
        if (x !== null && y !== null) {
            if (x < minX) minX = x;
            if (x > maxX) maxX = x;
            if (y < minY) minY = y;
            if (y > maxY) maxY = y;
        }
    });

    if (!Number.isFinite(minX) || !Number.isFinite(maxX) || !Number.isFinite(minY) || !Number.isFinite(maxY)) {
        return;
    }

    // Node radius / card size margin (node circles are r=25 + text labels)
    const padding = 70;
    const graphWidth = Math.max(maxX - minX + padding * 2, 80);
    const graphHeight = Math.max(maxY - minY + padding * 2, 80);

    // Compute scale so the whole diagram fits comfortably without over-zooming on small graphs
    const scale = Math.min(Math.max(Math.min(width / graphWidth, height / graphHeight), 0.35), 1.0);
    const midX = (minX + maxX) / 2;
    const midY = (minY + maxY) / 2;
    const tx = width / 2 - midX * scale;
    const ty = height / 2 - midY * scale;

    const transform = d3.zoomIdentity.translate(tx, ty).scale(scale);
    if (animate) {
        mappingMapSvg.transition().duration(500).call(mappingMapZoom.transform, transform);
    } else {
        mappingMapSvg.call(mappingMapZoom.transform, transform);
    }
    mappingMapHasCentered = true;
}
window.centerMappingDiagram = centerMappingDiagram;

/**
 * Item the Visual canvas is focused on. It is kept while the item's panel is
 * open, because every redraw (the one after the schema-drift check, for
 * example) first fits the whole diagram again.
 */
let mappingFocusTarget = null;

/**
 * Show an entity or relationship on Prepare → Visual: open its panel, select it
 * and centre the canvas on it.
 *
 * @param {string} type - 'entity' or 'relationship'
 * @param {string} uri - IRI of the ontology item
 * @param {string} [label] - Text to name it by when it is not in the ontology
 */
function focusMappingItem(type, uri, label) {
    mappingFocusTarget = { type, uri, label: label || uri, opened: false };
    if (typeof SidebarNav !== 'undefined' && SidebarNav.getActiveSection() !== 'sync') {
        SidebarNav.switchTo('sync');
    }
    // The canvas calls applyMappingFocus() once it is drawn.
    MappingStudioTabs.show('visual');
}
window.focusMappingItem = focusMappingItem;

/**
 * Apply the pending focus to a canvas that has just been drawn or shown.
 */
function applyMappingFocus() {
    const target = mappingFocusTarget;
    if (!target || !MappingState.loadedOntology) return;

    if (!target.opened) {
        const isEntity = target.type === 'entity';
        const items = MappingState.loadedOntology[isEntity ? 'classes' : 'properties'] || [];
        const item = items.find(i => i.uri === target.uri);
        if (!item) {
            mappingFocusTarget = null;
            showNotification(`"${target.label}" is no longer in the ontology`, 'warning');
            return;
        }
        target.opened = true;
        (isEntity ? openEntityMappingFromDesign : openRelationshipMappingFromDesign)({ uri: item.uri });
    } else if (currentPanelUri !== target.uri) {
        mappingFocusTarget = null;
        return;
    }
    centerMappingItem(target.type, target.uri);
}

/**
 * Pan and zoom the canvas to one entity, or to the middle of a relationship.
 */
function centerMappingItem(type, uri) {
    const container = document.getElementById('mapping-map-container');
    if (!container || !mappingMapSvg || !mappingMapZoom) return;
    const width = container.clientWidth;
    const height = container.clientHeight;
    if (width <= 0 || height <= 0) return;

    let ends;
    if (type === 'entity') {
        ends = [mappingMapNodes.find(n => n.uri === uri)];
    } else {
        // Subclasses repeat an inherited relationship: prefer the original link.
        const links = mappingMapSvg.selectAll('.mapping-map-link-hitarea').data()
            .filter(d => d.uri === uri);
        const link = links.find(d => !d.inherited) || links[0];
        ends = link ? [link.source, link.target] : [];
    }
    if (!ends.length || !ends.every(n => n && Number.isFinite(n.x) && Number.isFinite(n.y))) return;

    const scale = 1.2;
    const midX = ends.reduce((sum, n) => sum + n.x, 0) / ends.length;
    const midY = ends.reduce((sum, n) => sum + n.y, 0) / ends.length;
    mappingMapSvg.transition().duration(500).call(
        mappingMapZoom.transform,
        d3.zoomIdentity.translate(width / 2 - midX * scale, height / 2 - midY * scale).scale(scale)
    );
}

/**
 * "Jump to concept" box of the canvas toolbar: find an entity or relationship
 * by label, name or IRI, then show it with focusMappingItem().
 */
const MappingJump = {
    /** What can be found. `value` is the text of the suggestion. */
    _items: function () {
        const ontology = MappingState.loadedOntology || {};
        const toItem = type => item => ({
            type,
            uri: item.uri,
            name: item.name || item.localName || '',
            label: item.label || item.name || item.localName || item.uri,
        });
        const items = (ontology.classes || []).map(toItem('entity'))
            .concat((ontology.properties || []).filter(isRelationshipProperty).map(toItem('relationship')))
            .filter(item => item.uri);
        const uses = new Map();
        items.forEach(item => uses.set(item.label, (uses.get(item.label) || 0) + 1));
        items.forEach(item => {
            item.value = uses.get(item.label) > 1 ? `${item.label} (${item.uri})` : item.label;
        });
        return items;
    },

    /**
     * Best match: the whole text first, as typed and then in any case, then its
     * start, then any part of it. Part of an IRI only counts when the text looks
     * like one, because items share their namespace: "exam" would match all of
     * https://example.org/.
     */
    _find: function (text) {
        const typed = text.trim();
        if (!typed) return null;
        const term = typed.toLowerCase();
        const items = MappingJump._items();
        const wholeKeys = ['label', 'name', 'value', 'uri'];
        const match = (keys, test) => items.find(item => keys.some(key => test(item[key].toLowerCase())));
        const partKeys = /[:/#]/.test(term) ? ['label', 'name', 'uri'] : ['label', 'name'];
        return items.find(item => wholeKeys.some(key => item[key] === typed))
            || match(wholeKeys, field => field === term)
            || match(partKeys, field => field.startsWith(term))
            || match(partKeys, field => field.includes(term))
            || null;
    },

    _jump: function (input, item) {
        focusMappingItem(item.type, item.uri, item.label);
        input.select();
    },

    bind: function () {
        const input = document.getElementById('mappingJumpInput');
        const list = document.getElementById('mappingJumpOptions');
        if (!input || !list) return;
        // Filled on focus, so it always follows the loaded ontology.
        input.addEventListener('focus', () => {
            list.replaceChildren(...MappingJump._items().map(item => {
                const option = document.createElement('option');
                option.value = item.value;
                // Firefox shows the label instead of the value, so it needs the name too.
                option.label = `${item.label} · ${item.type === 'entity' ? 'Entity' : 'Relationship'} · ${item.uri}`;
                return option;
            }));
        });
        input.addEventListener('input', e => {
            // A picked suggestion is a replacement (Safari gives no type). Typed text waits for Enter.
            if (e.inputType && e.inputType !== 'insertReplacementText') return;
            const item = MappingJump._items().find(i => i.value === input.value);
            if (item) MappingJump._jump(input, item);
        });
        input.addEventListener('keydown', e => {
            if (e.key !== 'Enter' || !input.value.trim()) return;
            e.preventDefault();
            const item = MappingJump._find(input.value);
            if (item) {
                MappingJump._jump(input, item);
            } else {
                showNotification(`No entity or relationship matches "${input.value.trim()}"`, 'warning');
            }
        });
    },
};
MappingJump.bind();

/**
 * Resize the map SVG to fit its container
 */
function resizeMapSvg() {
    const container = document.getElementById('mapping-map-container');
    if (!container || !mappingMapSvg) return;
    
    const width = container.clientWidth;
    const height = container.clientHeight;
    
    mappingMapSvg
        .attr('width', width)
        .attr('height', height);
    
    // Update simulation center if active
    if (mappingMapSimulation) {
        const centerForce = mappingMapSimulation.force('center');
        if (centerForce) {
            centerForce.x(width / 2).y(height / 2);
        }
    }

    if (!mappingMapHasCentered && width > 0 && height > 0) {
        centerMappingDiagram(false);
    }
}

function renderMappingPanelPlaceholder() {
    return `
        <div class="panel-placeholder">
            <i class="bi bi-cursor"></i>
            <p class="mb-0">Click on an entity or relationship to configure its mapping.</p>
        </div>
    `;
}

function ensureMappingDesignerPlaceholder() {
    const panelBody = document.getElementById('panelBody');
    if (!panelBody) return;
    if (panelBody.children.length > 0) return;
    panelBody.innerHTML = renderMappingPanelPlaceholder();
}

function restoreMappingDesignerPanelHeight() {
    const panel = document.getElementById('mappingRightPanel');
    const container = document.getElementById('mappingDesignerContainer');
    if (!panel || !container) return;

    const maxHeight = Math.max(MAPPING_PANEL_MIN_HEIGHT, Math.floor(container.clientHeight * 0.5));
    const persistedHeight = Number.parseInt(
        window.sessionStorage.getItem(MAPPING_PANEL_HEIGHT_STORAGE_KEY) || '',
        10
    );
    const safeHeight = Number.isFinite(persistedHeight)
        ? Math.max(MAPPING_PANEL_MIN_HEIGHT, Math.min(maxHeight, persistedHeight))
        : Math.max(MAPPING_PANEL_MIN_HEIGHT, Math.min(maxHeight, MAPPING_PANEL_DEFAULT_HEIGHT));
    panel.style.height = `${safeHeight}px`;
}

function setupMappingDesignerResizeHandle() {
    const container = document.getElementById('mappingDesignerContainer');
    const panel = document.getElementById('mappingRightPanel');
    const handle = container?.querySelector('.detail-panel-resize-handle');
    if (!container || !panel || !handle) return;
    if (handle.dataset.mappingResizeBound === 'true') return;

    handle.style.cursor = 'row-resize';

    const onMouseMove = (event) => {
        if (!isMappingResizing) return;
        if ((event.buttons & 1) !== 1) {
            onMouseUp();
            return;
        }
        const containerRect = container.getBoundingClientRect();
        const maxHeight = Math.max(
            MAPPING_PANEL_MIN_HEIGHT,
            Math.floor(containerRect.height * 0.5)
        );
        const nextHeight = Math.round(containerRect.bottom - event.clientY);
        const clampedHeight = Math.max(
            MAPPING_PANEL_MIN_HEIGHT,
            Math.min(maxHeight, nextHeight)
        );
        panel.style.height = `${clampedHeight}px`;
        window.sessionStorage.setItem(MAPPING_PANEL_HEIGHT_STORAGE_KEY, String(clampedHeight));
    };

    const onMouseUp = () => {
        if (!isMappingResizing) return;
        isMappingResizing = false;
        handle.classList.remove('active');
        document.body.classList.remove('resizing-panel');
        document.removeEventListener('mousemove', onMouseMove);
        document.removeEventListener('mouseup', onMouseUp);
        resizeMapSvg();
    };

    handle.addEventListener('mousedown', (event) => {
        if (event.button !== 0) return;
        event.preventDefault();
        event.stopPropagation();
        isMappingResizing = true;
        handle.classList.add('active');
        document.body.classList.add('resizing-panel');
        document.addEventListener('mousemove', onMouseMove);
        document.addEventListener('mouseup', onMouseUp);
    });

    handle.dataset.mappingResizeBound = 'true';
}

/**
 * Load entity panel content
 * @param {string} classUri - The class URI
 * @param {string} className - The class name
 * @param {HTMLElement} targetPanelBody - Optional target panel body element (defaults to 'panelBody')
 */
function loadEntityPanelContent(classUri, className, targetPanelBody = null) {
    const panelBody = targetPanelBody || document.getElementById('panelBody');
    claimMappingPanel(panelBody, 'entity', classUri);
    const existingMapping = MappingState.config.entities.find(m => m.ontology_class === classUri);
    const classInfo = MappingState.loadedOntology?.classes?.find(c => c.uri === classUri);
    
    const epAttrMap = existingMapping?.attribute_mappings || {};
    // Primary source: ontology dataProperties. Fallback: synthesize from already-saved
    // attribute_mappings so mapped attributes always appear even if the ontology config
    // hasn't had sync_class_data_properties applied.
    const ontologyAttrs = classInfo?.dataProperties || [];
    const mappedOnlyAttrs = Object.keys(epAttrMap)
        .filter(k => !ontologyAttrs.some(a => (a.name || a.localName) === k))
        .map(k => ({ name: k }));
    const attributes = [...ontologyAttrs, ...mappedOnlyAttrs];
    const epHasSql = !!(existingMapping?.sql_query);
    const epHasId = !!(existingMapping?.id_column);
    const epHasLabel = !!(existingMapping?.label_column);
    const epMappedAttrCount = attributes.filter(a => {
        const n = a.name || a.localName || '';
        return n && epAttrMap[n];
    }).length;
    const epStatusIcon = (ok) => ok
        ? '<i class="bi bi-check-circle-fill text-success"></i>'
        : '<i class="bi bi-x-circle-fill text-danger"></i>';
    const epExcludedAttrs = existingMapping?.excluded_attributes || [];
    const epOntologyRows = attributes.map((a) => {
        const name = a.name || a.localName || '';
        const isExcluded = epExcludedAttrs.includes(name);
        const assigned = !!(name && epAttrMap[name]) && !isExcluded;
        const nameCell = isExcluded ? `<span class="text-muted text-decoration-line-through">${name}</span>` : name;
        const mappedCell = isExcluded
            ? '<i class="bi bi-dash text-muted" title="Excluded from mapping"></i>'
            : epStatusIcon(assigned);
        return `<tr>
            <td><input type="checkbox" class="ep-attr-include-cb form-check-input form-check-input-sm" data-attr="${name}" ${isExcluded ? '' : 'checked'} title="${isExcluded ? 'Click to include this attribute' : 'Click to exclude this attribute'}"></td>
            <td>${nameCell}</td>
            <td class="text-center">${mappedCell}</td>
        </tr>`;
    }).join('');

    const epDrift = MappingDriftState.entities[classUri]?.columns || [];

    panelBody.innerHTML = `
        <input type="hidden" id="panelEntityClass" value="${classUri}" />
        
        ${epDrift.length ? `
            <div class="alert alert-warning py-2 px-3 mb-2" style="font-size:0.78rem;">
                <i class="bi bi-database-exclamation me-1"></i>
                <strong>Source schema changed.</strong>
                ${epDrift.length} mapped column(s) no longer exist upstream:
                ${epDrift.map(c => `<code>${c}</code>`).join(', ')}.
                Remap them or restore the column in the source table.
            </div>
        ` : ''}
        
        <ul class="nav nav-tabs ob-tabs ob-tabs--compact" id="entityPanelTabs" role="tablist">
            <li class="nav-item" role="presentation">
                <button class="nav-link active" id="ep-status-tab" data-bs-toggle="tab" data-bs-target="#ep-status-pane" type="button">
                    <i class="bi bi-clipboard-check"></i> Status
                </button>
            </li>
            <li class="nav-item" role="presentation">
                <button class="nav-link" id="ep-sql-tab" data-bs-toggle="tab" data-bs-target="#ep-sql-pane" type="button">
                    <i class="bi bi-code-square"></i> SQL
                </button>
            </li>
            <li class="nav-item" role="presentation">
                <button class="nav-link" id="ep-mapping-tab" data-bs-toggle="tab" data-bs-target="#ep-mapping-pane" type="button" ${!existingMapping?.sql_query ? 'disabled' : ''}>
                    <i class="bi bi-diagram-3"></i> Mapping
                </button>
            </li>
        </ul>
        
        <div class="tab-content">
            <div class="tab-pane fade show active" id="ep-status-pane" role="tabpanel">
                <div class="small mb-2">
                    <span class="fw-semibold">${className}</span>
                    ${classInfo?.parent ? '<span class="text-muted ms-1">inherits <span class="fst-italic">' + classInfo.parent + '</span></span>' : ''}
                    <div id="epInheritedRelations" class="mt-2"></div>
                    <a href="/ontology/?section=entities&select=${encodeURIComponent(className)}" class="ms-2 small" title="View ${className} in Ontology Editor"><i class="bi bi-box-arrow-up-right"></i> Ontology</a>
                    ${classInfo?.comment ? '<p class="text-muted mt-1 mb-0" style="font-size:0.78rem;">' + classInfo.comment + '</p>' : ''}
                </div>
                <div class="form-check mb-2">
                    <input class="form-check-input" type="checkbox" id="epExcludeCheck" ${classInfo?.excluded ? '' : 'checked'}>
                    <label class="form-check-label small" for="epExcludeCheck">Include in mapping <span class="text-muted" style="font-size:0.72rem;">(uncheck to exclude this entity and its relationships from mapping, validation & R2RML generation)</span></label>
                </div>
                <div class="row g-2">
                    <div class="${attributes.length > 0 ? 'col-6' : 'col-12'}">
                        <div class="border rounded mb-2">
                            <table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap">
                                <tbody>
                                    <tr><td>${epStatusIcon(epHasSql)}</td><td>SQL Query</td><td class="text-muted small">${epHasSql ? 'Defined' : 'Not defined'}</td></tr>
                                    <tr><td id="epStatusIdIcon">${epStatusIcon(epHasId)}</td><td>ID column</td><td id="epStatusIdDetail" class="text-muted small">${epHasId ? existingMapping.id_column : 'Not assigned'}</td></tr>
                                    <tr><td id="epStatusLabelIcon">${epStatusIcon(epHasLabel)}</td><td>Label column</td><td id="epStatusLabelDetail" class="text-muted small">${epHasLabel ? existingMapping.label_column : 'Not assigned'}</td></tr>
                                    ${attributes.length > 0 ? '<tr><td>' + epStatusIcon(epMappedAttrCount === attributes.length) + '</td><td>Attributes</td><td class="text-muted small">' + epMappedAttrCount + ' / ' + attributes.length + ' assigned</td></tr>' : ''}
                                </tbody>
                            </table>
                        </div>
                        <div class="text-muted small">
                            ${existingMapping
                                ? '<i class="bi bi-check-circle text-success"></i> This entity has a mapping'
                                : '<i class="bi bi-info-circle"></i> No mapping yet — use Auto-Map or the SQL tab'}
                        </div>
                    </div>
                    ${attributes.length > 0
                        ? `<div class="col-6">
                            <div class="ob-filter-bar" role="search" aria-label="Filter attributes">
                                <span class="text-muted small fw-semibold">Attributes</span>
                                <div class="ob-filter-search">
                                    <i class="bi bi-search" aria-hidden="true"></i>
                                    <input type="search" class="form-control form-control-sm"
                                           placeholder="Filter attributes" aria-label="Filter attributes"
                                           data-ob-filter="#epAttrList" data-ob-count="#epAttrCount"
                                           data-ob-noun="attribute">
                                </div>
                                <span class="ob-runs-count" id="epAttrCount" aria-live="polite"></span>
                                <div class="d-flex align-items-center gap-2 ms-auto">
                                    <button id="epAttrToggleAllBtn" type="button" class="btn btn-link btn-sm py-0 px-0 text-muted"
                                            style="font-size:0.72rem;" onclick="toggleAllEntityAttrs()"
                                            title="Include or exclude all attributes">
                                        <i class="bi bi-x-square me-1"></i>Exclude all
                                    </button>
                                    <button type="button" class="btn btn-link btn-sm py-0 px-0 text-muted"
                                            style="font-size:0.72rem;" onclick="autoExcludeUnmappedEntityAttrs()"
                                            title="Automatically exclude all attributes not yet assigned to a column">
                                        <i class="bi bi-slash-circle me-1"></i>Exclude unmapped
                                    </button>
                                </div>
                            </div>
                            <div class="border rounded" id="epAttrList" style="max-height:185px;overflow-y:auto;">
                                <table class="table table-hover align-middle ob-runs-table ob-runs-table--sticky" data-ob-sortable>
                                    <thead>
                                        <tr><th title="Include in mapping"><i class="bi bi-check2-square text-muted"></i></th><th>Attribute</th><th class="text-center" data-no-sort>Mapped</th></tr>
                                    </thead>
                                    <tbody>${epOntologyRows}</tbody>
                                </table>
                            </div>
                          </div>`
                        : ''}
                </div>
            </div>

            <div class="tab-pane fade" id="ep-sql-pane" role="tabpanel">
                <div class="d-flex justify-content-between align-items-center mb-1">
                    <label class="form-label mb-0">SQL Query <span class="text-danger">*</span></label>
                    <button type="button" class="btn btn-sm btn-outline-primary py-0 px-2" id="epSqlRunBtn" onclick="runEntityPanelQuery()" title="Run query">
                        <i class="bi bi-play-fill me-1"></i><span style="font-size:0.75rem;">Run</span>
                    </button>
                </div>
                <textarea class="form-control form-control-sm font-monospace" id="epSqlQuery" placeholder="SELECT id, name FROM catalog.schema.table" style="resize: none;">${existingMapping?.sql_query || ''}</textarea>
                <div class="d-flex justify-content-end align-items-center mt-2">
                    <span id="epQueryStatus" class="text-muted small"></span>
                </div>
            </div>
            
            <div class="tab-pane fade" id="ep-mapping-pane" role="tabpanel">
                <div id="epMappingLoading" class="text-center py-4" style="display:${existingMapping ? 'flex' : 'none'}; flex-direction: column; align-items: center; justify-content: center;">
                    <div class="ob-loading-spinner">
                        <svg class="ob-spinner-svg" viewBox="0 0 80 80" fill="none">
                            <g class="ob-ring">
                                <g stroke="#CBD5E1" stroke-width="1.2" opacity="0.5">
                                    <line x1="40" y1="10" x2="61" y2="19"/><line x1="61" y1="19" x2="70" y2="40"/>
                                    <line x1="70" y1="40" x2="61" y2="61"/><line x1="61" y1="61" x2="40" y2="70"/>
                                    <line x1="40" y1="70" x2="19" y2="61"/><line x1="19" y1="61" x2="10" y2="40"/>
                                    <line x1="10" y1="40" x2="19" y2="19"/><line x1="19" y1="19" x2="40" y2="10"/>
                                </g>
                                <circle cx="40" cy="10" r="5" fill="#FF3621"/><circle cx="61" cy="19" r="5" fill="#6366F1"/>
                                <circle cx="70" cy="40" r="5" fill="#4ECDC4"/><circle cx="61" cy="61" r="5" fill="#F59E0B"/>
                                <circle cx="40" cy="70" r="5" fill="#FF3621"/><circle cx="19" cy="61" r="5" fill="#6366F1"/>
                                <circle cx="10" cy="40" r="5" fill="#4ECDC4"/><circle cx="19" cy="19" r="5" fill="#F59E0B"/>
                            </g>
                            <g transform="translate(40,40)">
                                <g class="ob-center">
                                    <path d="M0-12 L10-6 L0 0 L-10-6Z" fill="#FF3621"/>
                                    <path d="M0-5 L10 1 L0 7 L-10 1Z" fill="#FF3621" opacity="0.85"/>
                                    <path d="M0 2 L10 8 L0 14 L-10 8Z" fill="#FF3621" opacity="0.7"/>
                                </g>
                            </g>
                        </svg>
                        <span class="ob-spinner-label" style="font-size:0.8rem;">Loading mapping data...</span>
                    </div>
                </div>
                <div id="epMappingGrid" style="display:none; flex-direction:column; flex:1; min-height:0;">
                    <div class="ob-filter-bar flex-shrink-0" role="search" aria-label="Filter preview rows">
                        <div class="ob-filter-search">
                            <i class="bi bi-search" aria-hidden="true"></i>
                            <input type="search" class="form-control form-control-sm"
                                   placeholder="Filter rows" aria-label="Filter preview rows"
                                   data-ob-filter="#epResultsBody" data-ob-count="#epResultsCount"
                                   data-ob-noun="row">
                        </div>
                        <span class="ob-runs-count" id="epResultsCount" aria-live="polite"></span>
                        <span class="small text-muted"><i class="bi bi-info-circle"></i> Click column headers to assign mappings</span>
                        <div class="d-flex align-items-center gap-2 ms-auto">
                            <label class="small text-muted mb-0 text-nowrap">Limit:</label>
                            <input type="number" class="form-control form-control-sm" id="epPreviewLimit" value="10" min="1" max="1000" style="width: 55px;">
                            <button type="button" class="btn btn-outline-dark btn-sm" id="epRunQueryBtn"><i class="bi bi-arrow-clockwise"></i> Refresh</button>
                        </div>
                    </div>
                    <!-- Not data-ob-sortable: header clicks open the column-mapping menu -->
                    <div class="table-responsive border rounded mb-2" style="flex:1; min-height:0; overflow:auto;">
                        <table class="table table-hover align-middle ob-runs-table ob-runs-table--sticky" id="epResultsTable">
                            <thead><tr id="epResultsHeader"></tr></thead>
                            <tbody id="epResultsBody"></tbody>
                        </table>
                    </div>
                    <div id="epMappingStatus" class="small text-danger flex-shrink-0"><i class="bi bi-x-circle"></i> ID required</div>
                </div>
            </div>
        </div>
    `;
    
    const inhBox = document.getElementById('epInheritedRelations');
    if (inhBox && typeof outgoingRelationsForClass === 'function') {
        const ontoClasses = MappingState.loadedOntology?.classes || [];
        const ontoProperties = MappingState.loadedOntology?.properties || [];
        const inherited = outgoingRelationsForClass(ontoClasses, ontoProperties, className)
            .filter(r => r.inherited);
        const mappedUris = new Set((MappingState.config.relationships || []).map(m => m.property));
        inhBox.innerHTML = inherited.length
            ? `<div class="text-muted small fw-semibold mb-1">Inherited relations</div>` +
              inherited.map(r => {
                  const mapped = mappedUris.has(r.uri);
                  const icon = mapped
                      ? '<i class="bi bi-check-circle-fill text-success"></i>'
                      : '<i class="bi bi-x-circle-fill text-danger"></i>';
                  return `<button type="button" class="btn btn-link btn-sm py-0 px-0 d-block text-start"
                      onclick="openRelationshipMappingFromDesign({ uri: ${JSON.stringify(r.uri)} })">
                      ${icon}
                      <span class="ms-1">${r.label || r.name}</span>
                      <span class="text-muted"> via ${r.inheritedFrom}</span>
                  </button>`;
              }).join('')
            : '';
    }

    initEntityPanel(classUri, className, existingMapping, classInfo);
}

/**
 * Load relationship panel content
 * @param {Object} ontologyProperty - The ontology property object
 * @param {HTMLElement} targetPanelBody - Optional target panel body element (defaults to 'panelBody')
 */
function loadRelationshipPanelContent(ontologyProperty, targetPanelBody = null) {
    const panelBody = targetPanelBody || document.getElementById('panelBody');
    claimMappingPanel(panelBody, 'relationship', ontologyProperty.uri);
    const existingMapping = MappingState.config.relationships.find(m => m.property === ontologyProperty.uri);
    
    const domainUri = ontologyProperty.domain;
    const rangeUri = ontologyProperty.range;
    const direction = ontologyProperty.direction || 'forward';
    const sourceUri = direction === 'reverse' ? rangeUri : domainUri;
    const targetUri = direction === 'reverse' ? domainUri : rangeUri;
    
    const getLocalName = (uri) => uri ? uri.split('#').pop().split('/').pop() : '';
    const sourceName = getLocalName(sourceUri);
    const targetName = getLocalName(targetUri);
    
    const relName = ontologyProperty.label || ontologyProperty.name || '';
    const relComment = ontologyProperty.comment || '';
    const hasSql = !!(existingMapping?.sql_query);
    const hasSrcId = !!(existingMapping?.source_id_column);
    const hasTgtId = !!(existingMapping?.target_id_column);
    const relAttrMap = existingMapping?.attribute_mappings || {};
    // Primary source: ontology properties. Fallback: synthesize from saved attribute_mappings.
    const ontologyRelAttrs = ontologyProperty?.properties || [];
    const relMappedOnlyAttrs = Object.keys(relAttrMap)
        .filter(k => !ontologyRelAttrs.some(a => (a.name || a.localName) === k))
        .map(k => ({ name: k }));
    const relAttributes = [...ontologyRelAttrs, ...relMappedOnlyAttrs];
    const mappedAttrCount = relAttributes.filter(a => {
        const n = a.name || a.localName || '';
        return n && relAttrMap[n];
    }).length;

    const allClasses = MappingState.loadedOntology?.classes || [];
    const excludedClassNames = new Set(allClasses.filter(c => c.excluded).map(c => c.name || c.localName || ''));
    const isParentExcluded = excludedClassNames.has(ontologyProperty.domain) || excludedClassNames.has(ontologyProperty.range);
    const isRelExcluded = !!ontologyProperty.excluded || isParentExcluded;
    const rpExcludeDisabled = isParentExcluded ? 'disabled' : '';
    const rpExcludeTitle = isParentExcluded
        ? 'Excluded because a connected entity is excluded'
        : (isRelExcluded ? 'Include in mapping' : 'Exclude from mapping');

    const statusIcon = (ok) => ok
        ? '<i class="bi bi-check-circle-fill text-success"></i>'
        : '<i class="bi bi-x-circle-fill text-danger"></i>';

    const rpStatusRows = `
        <tr><td>${statusIcon(hasSql)}</td><td>SQL Query</td><td class="text-muted small">${hasSql ? 'Defined' : 'Not defined'}</td></tr>
        <tr><td id="rpStatusSourceIcon">${statusIcon(hasSrcId)}</td><td>Source ID column</td><td id="rpStatusSourceDetail" class="text-muted small">${hasSrcId ? existingMapping.source_id_column : 'Not assigned'}</td></tr>
        <tr><td id="rpStatusTargetIcon">${statusIcon(hasTgtId)}</td><td>Target ID column</td><td id="rpStatusTargetDetail" class="text-muted small">${hasTgtId ? existingMapping.target_id_column : 'Not assigned'}</td></tr>
        ${relAttributes.length > 0 ? `<tr><td>${statusIcon(mappedAttrCount === relAttributes.length)}</td><td>Attributes</td><td class="text-muted small">${mappedAttrCount} / ${relAttributes.length} assigned</td></tr>` : ''}
    `;

    const rpExcludedAttrs = existingMapping?.excluded_attributes || [];
    const rpOntologyRows = relAttributes.map((a) => {
        const name = a.name || a.localName || '';
        const isExcluded = rpExcludedAttrs.includes(name);
        const assigned = !!(name && relAttrMap[name]) && !isExcluded;
        const nameCell = isExcluded ? `<span class="text-muted text-decoration-line-through">${name}</span>` : name;
        const mappedCell = isExcluded
            ? '<i class="bi bi-dash text-muted" title="Excluded from mapping"></i>'
            : statusIcon(assigned);
        return `<tr>
            <td><input type="checkbox" class="rp-attr-include-cb form-check-input form-check-input-sm" data-attr="${name}" ${isExcluded ? '' : 'checked'} title="${isExcluded ? 'Click to include this attribute' : 'Click to exclude this attribute'}"></td>
            <td>${nameCell}</td>
            <td class="text-center">${mappedCell}</td>
        </tr>`;
    }).join('');

    const rpDrift = MappingDriftState.relationships[PropertyPairs.plainUri(ontologyProperty.uri)]?.columns || [];

    panelBody.innerHTML = `
        <input type="hidden" id="panelPropertyUri" value="${ontologyProperty.uri}" />
        
        ${rpDrift.length ? `
            <div class="alert alert-warning py-2 px-3 mb-2" style="font-size:0.78rem;">
                <i class="bi bi-database-exclamation me-1"></i>
                <strong>Source schema changed.</strong>
                ${rpDrift.length} mapped column(s) no longer exist upstream:
                ${rpDrift.map(c => `<code>${c}</code>`).join(', ')}.
            </div>
        ` : ''}
        
        <div class="d-flex align-items-center justify-content-center gap-2 py-2 mb-2 bg-light rounded">
            <span class="badge bg-primary small">${sourceName}</span>
            <i class="bi bi-arrow-right text-muted"></i>
            <span class="badge bg-success small">${targetName}</span>
        </div>
        
        <ul class="nav nav-tabs ob-tabs ob-tabs--compact" id="relPanelTabs" role="tablist">
            <li class="nav-item" role="presentation">
                <button class="nav-link active" id="rp-status-tab" data-bs-toggle="tab" data-bs-target="#rp-status-pane" type="button">
                    <i class="bi bi-clipboard-check"></i> Status
                </button>
            </li>
            <li class="nav-item" role="presentation">
                <button class="nav-link" id="rp-sql-tab" data-bs-toggle="tab" data-bs-target="#rp-sql-pane" type="button">
                    <i class="bi bi-code-square"></i> SQL
                </button>
            </li>
            <li class="nav-item" role="presentation">
                <button class="nav-link" id="rp-mapping-tab" data-bs-toggle="tab" data-bs-target="#rp-mapping-pane" type="button" ${!existingMapping?.sql_query ? 'disabled' : ''}>
                    <i class="bi bi-diagram-3"></i> Mapping
                </button>
            </li>
        </ul>
        
        <div class="tab-content">
            <div class="tab-pane fade show active" id="rp-status-pane" role="tabpanel">
                <div class="small mb-2">
                    <span class="fw-semibold">${relName}</span>
                    <span class="text-muted ms-1">(${sourceName} &rarr; ${targetName})</span>
                    <a href="/ontology/?section=relationships&select=${encodeURIComponent(relName)}" class="ms-2 small" title="View ${relName} in Ontology Editor"><i class="bi bi-box-arrow-up-right"></i> Ontology</a>
                    ${relComment ? '<p class="text-muted mt-1 mb-0" style="font-size:0.78rem;">' + relComment + '</p>' : ''}
                </div>
                <div class="form-check mb-2">
                    <input class="form-check-input" type="checkbox" id="rpExcludeCheck" ${isRelExcluded ? '' : 'checked'} ${rpExcludeDisabled} title="${rpExcludeTitle}">
                    <label class="form-check-label small" for="rpExcludeCheck">Include in mapping <span class="text-muted" style="font-size:0.72rem;">(${isParentExcluded ? 'inherited from excluded connected entity' : 'uncheck to exclude this relationship from mapping, validation & R2RML generation'})</span></label>
                </div>
                <div class="row g-2">
                    <div class="${relAttributes.length > 0 ? 'col-6' : 'col-12'}">
                        <div class="border rounded mb-2">
                            <table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap">
                                <tbody>${rpStatusRows}</tbody>
                            </table>
                        </div>
                        <div class="text-muted small">
                            ${existingMapping
                                ? '<i class="bi bi-check-circle text-success"></i> This relationship has a mapping'
                                : '<i class="bi bi-info-circle"></i> No mapping yet — use Auto-Map or the SQL tab'}
                        </div>
                    </div>
                    ${relAttributes.length > 0
                        ? `<div class="col-6">
                            <div class="ob-filter-bar" role="search" aria-label="Filter attributes">
                                <span class="text-muted small fw-semibold">Attributes</span>
                                <div class="ob-filter-search">
                                    <i class="bi bi-search" aria-hidden="true"></i>
                                    <input type="search" class="form-control form-control-sm"
                                           placeholder="Filter attributes" aria-label="Filter attributes"
                                           data-ob-filter="#rpAttrList" data-ob-count="#rpAttrCount"
                                           data-ob-noun="attribute">
                                </div>
                                <span class="ob-runs-count" id="rpAttrCount" aria-live="polite"></span>
                                <div class="d-flex align-items-center gap-2 ms-auto">
                                    <button id="rpAttrToggleAllBtn" type="button" class="btn btn-link btn-sm py-0 px-0 text-muted"
                                            style="font-size:0.72rem;" onclick="toggleAllRelAttrs()"
                                            title="Include or exclude all attributes">
                                        <i class="bi bi-x-square me-1"></i>Exclude all
                                    </button>
                                    <button type="button" class="btn btn-link btn-sm py-0 px-0 text-muted"
                                            style="font-size:0.72rem;" onclick="autoExcludeUnmappedRelAttrs()"
                                            title="Automatically exclude all attributes not yet assigned to a column">
                                        <i class="bi bi-slash-circle me-1"></i>Exclude unmapped
                                    </button>
                                </div>
                            </div>
                            <div class="border rounded" id="rpAttrList" style="max-height:185px;overflow-y:auto;">
                                <table class="table table-hover align-middle ob-runs-table ob-runs-table--sticky" data-ob-sortable>
                                    <thead>
                                        <tr><th title="Include in mapping"><i class="bi bi-check2-square text-muted"></i></th><th>Attribute</th><th class="text-center" data-no-sort>Mapped</th></tr>
                                    </thead>
                                    <tbody>${rpOntologyRows}</tbody>
                                </table>
                            </div>
                          </div>`
                        : ''}
                </div>
            </div>

            <div class="tab-pane fade" id="rp-sql-pane" role="tabpanel">
                <div class="d-flex justify-content-between align-items-center mb-1">
                    <label class="form-label mb-0">SQL Query <span class="text-danger">*</span></label>
                    <button type="button" class="btn btn-sm btn-outline-primary py-0 px-2" id="rpSqlRunBtn" onclick="runRelPanelQuery()" title="Run query">
                        <i class="bi bi-play-fill me-1"></i><span style="font-size:0.75rem;">Run</span>
                    </button>
                </div>
                <textarea class="form-control form-control-sm font-monospace" id="rpSqlQuery" placeholder="SELECT source_id, target_id FROM ..." style="resize: none;">${existingMapping?.sql_query || ''}</textarea>
                <div class="d-flex justify-content-end align-items-center mt-2">
                    <span id="rpQueryStatus" class="text-muted small"></span>
                </div>
            </div>
            
            <div class="tab-pane fade" id="rp-mapping-pane" role="tabpanel">
                <div id="rpMappingLoading" class="text-center py-4" style="display:${existingMapping ? 'flex' : 'none'}; flex-direction: column; align-items: center; justify-content: center;">
                    <div class="ob-loading-spinner">
                        <svg class="ob-spinner-svg" viewBox="0 0 80 80" fill="none">
                            <g class="ob-ring">
                                <g stroke="#CBD5E1" stroke-width="1.2" opacity="0.5">
                                    <line x1="40" y1="10" x2="61" y2="19"/><line x1="61" y1="19" x2="70" y2="40"/>
                                    <line x1="70" y1="40" x2="61" y2="61"/><line x1="61" y1="61" x2="40" y2="70"/>
                                    <line x1="40" y1="70" x2="19" y2="61"/><line x1="19" y1="61" x2="10" y2="40"/>
                                    <line x1="10" y1="40" x2="19" y2="19"/><line x1="19" y1="19" x2="40" y2="10"/>
                                </g>
                                <circle cx="40" cy="10" r="5" fill="#FF3621"/><circle cx="61" cy="19" r="5" fill="#6366F1"/>
                                <circle cx="70" cy="40" r="5" fill="#4ECDC4"/><circle cx="61" cy="61" r="5" fill="#F59E0B"/>
                                <circle cx="40" cy="70" r="5" fill="#FF3621"/><circle cx="19" cy="61" r="5" fill="#6366F1"/>
                                <circle cx="10" cy="40" r="5" fill="#4ECDC4"/><circle cx="19" cy="19" r="5" fill="#F59E0B"/>
                            </g>
                            <g transform="translate(40,40)">
                                <g class="ob-center">
                                    <path d="M0-12 L10-6 L0 0 L-10-6Z" fill="#FF3621"/>
                                    <path d="M0-5 L10 1 L0 7 L-10 1Z" fill="#FF3621" opacity="0.85"/>
                                    <path d="M0 2 L10 8 L0 14 L-10 8Z" fill="#FF3621" opacity="0.7"/>
                                </g>
                            </g>
                        </svg>
                        <span class="ob-spinner-label" style="font-size:0.8rem;">Loading mapping data...</span>
                    </div>
                </div>
                <div id="rpMappingGrid" style="display:none; flex-direction:column; flex:1; min-height:0;">
                    <div class="ob-filter-bar flex-shrink-0" role="search" aria-label="Filter preview rows">
                        <div class="ob-filter-search">
                            <i class="bi bi-search" aria-hidden="true"></i>
                            <input type="search" class="form-control form-control-sm"
                                   placeholder="Filter rows" aria-label="Filter preview rows"
                                   data-ob-filter="#rpResultsBody" data-ob-count="#rpResultsCount"
                                   data-ob-noun="row">
                        </div>
                        <span class="ob-runs-count" id="rpResultsCount" aria-live="polite"></span>
                        <span class="small text-muted"><i class="bi bi-info-circle"></i> Click column headers to assign mappings</span>
                        <div class="d-flex align-items-center gap-2 ms-auto">
                            <label class="small text-muted mb-0 text-nowrap">Limit:</label>
                            <input type="number" class="form-control form-control-sm" id="rpPreviewLimit" value="10" min="1" max="1000" style="width: 55px;">
                            <button type="button" class="btn btn-outline-dark btn-sm" id="rpRunQueryBtn"><i class="bi bi-arrow-clockwise"></i> Refresh</button>
                        </div>
                    </div>
                    <!-- Not data-ob-sortable: header clicks open the column-mapping menu -->
                    <div class="table-responsive border rounded mb-2" style="flex:1; min-height:0; overflow:auto;">
                        <table class="table table-hover align-middle ob-runs-table ob-runs-table--sticky" id="rpResultsTable">
                            <thead><tr id="rpResultsHeader"></tr></thead>
                            <tbody id="rpResultsBody"></tbody>
                        </table>
                    </div>
                    <div id="rpMappingStatus" class="small text-danger flex-shrink-0"><i class="bi bi-x-circle"></i> Source & Target required</div>
                </div>
            </div>
        </div>
    `;
    
    initRelationshipPanel(ontologyProperty, existingMapping);
}

// ==========================================================================
// ENTITY PANEL INITIALIZATION
// ==========================================================================

const EntityPanelState = {
    columns: [],
    rows: [],
    idColumn: null,
    labelColumn: null,
    attributeMappings: {},
    attributes: [],
    excludedAttributes: [],
    driftedColumns: new Set(),
    _generation: 0,
    _autoLoadTimer: null
};

const EntityPreviewCache = new Map();

function entityPreviewCacheKey(classUri, sql, previewLimit) {
    return JSON.stringify([classUri, sql, previewLimit]);
}

function applyEntityPanelPreview(result, options = {}) {
    EntityPanelState.columns = result.columns;
    EntityPanelState.rows = result.rows || [];

    if (!EntityPanelState.idColumn || !result.columns.includes(EntityPanelState.idColumn)) {
        EntityPanelState.idColumn = null;
    }
    if (EntityPanelState.labelColumn && !result.columns.includes(EntityPanelState.labelColumn)) {
        EntityPanelState.labelColumn = null;
    }

    autoMapEntityColumns(result.columns);
    renderEntityPanelGrid();
    const epSummary = document.getElementById('epMappingSummary');
    if (epSummary) epSummary.style.display = 'none';
    const epLoading = document.getElementById('epMappingLoading');
    if (epLoading) epLoading.style.display = 'none';
    const epGrid = document.getElementById('epMappingGrid');
    if (epGrid) epGrid.style.display = 'flex';

    const epTab = document.getElementById('ep-mapping-tab');
    if (epTab) {
        epTab.disabled = false;
        if (!options.autoLoad) bootstrap.Tab.getOrCreateInstance(epTab).show();
    }

    const statusEl = document.getElementById('epQueryStatus');
    if (statusEl) {
        statusEl.innerHTML = '<span class="text-success"><i class="bi bi-check-circle"></i> ' + result.row_count + ' rows</span>';
    }
}

function cacheEntityPreview(classUri, sql, previewLimit, result) {
    EntityPreviewCache.set(
        entityPreviewCacheKey(classUri, sql, previewLimit),
        {
            ...result,
            columns: [...result.columns],
            rows: (result.rows || []).map(row => Array.isArray(row) ? [...row] : {...row})
        }
    );
}

function restoreCachedEntityPreview(classUri, sql, previewLimit) {
    const cached = EntityPreviewCache.get(
        entityPreviewCacheKey(classUri, sql, previewLimit)
    );
    if (!cached) return false;

    applyEntityPanelPreview(cached, { autoLoad: true });
    return true;
}

function initEntityPanel(classUri, className, existingMapping, classInfo) {
    // Cancel any pending autoLoad from a previous entity to prevent race conditions
    if (EntityPanelState._autoLoadTimer) {
        clearTimeout(EntityPanelState._autoLoadTimer);
        EntityPanelState._autoLoadTimer = null;
    }
    // Increment generation so in-flight fetches from a previous entity are discarded
    EntityPanelState._generation++;

    EntityPanelState.columns = [];
    EntityPanelState.rows = [];
    EntityPanelState.idColumn = existingMapping?.id_column || null;
    EntityPanelState.labelColumn = existingMapping?.label_column || null;
    EntityPanelState.attributeMappings = existingMapping?.attribute_mappings ? {...existingMapping.attribute_mappings} : {};
    const _epOntAttrs = classInfo?.dataProperties || [];
    const _epMappedOnly = Object.keys(EntityPanelState.attributeMappings)
        .filter(k => !_epOntAttrs.some(a => (a.name || a.localName) === k))
        .map(k => ({ name: k }));
    EntityPanelState.attributes = [..._epOntAttrs, ..._epMappedOnly];
    EntityPanelState.excludedAttributes = existingMapping?.excluded_attributes ? [...existingMapping.excluded_attributes] : [];
    EntityPanelState.driftedColumns = driftedColumnsForEntity(classUri);
    
    updateEntityPanelSaveBtn();
    
    document.getElementById('epRunQueryBtn')?.addEventListener('click', runEntityPanelQuery);
    document.getElementById('epSqlQuery')?.addEventListener('input', markMappingPanelDirty);
    
    // Exclude checkbox
    const epExcludeCb = document.getElementById('epExcludeCheck');
    if (epExcludeCb) {
        epExcludeCb.addEventListener('change', function() {
            markMappingPanelDirty();
            toggleEntityExclusion(classUri, !this.checked, 'entity');
        });
    }

    // Per-attribute include/exclude checkboxes
    document.querySelectorAll('.ep-attr-include-cb').forEach(cb => {
        cb.addEventListener('change', function() {
            markMappingPanelDirty();
            const attrName = this.dataset.attr;
            const row = this.closest('tr');
            const nameCell = row.querySelector('td:nth-child(2)');
            const mappedCell = row.querySelector('td:nth-child(3)');
            if (this.checked) {
                EntityPanelState.excludedAttributes = EntityPanelState.excludedAttributes.filter(a => a !== attrName);
                const isMapped = !!EntityPanelState.attributeMappings[attrName];
                nameCell.innerHTML = attrName;
                mappedCell.innerHTML = isMapped
                    ? '<i class="bi bi-check-circle-fill text-success"></i>'
                    : '<i class="bi bi-x-circle-fill text-danger"></i>';
            } else {
                if (!EntityPanelState.excludedAttributes.includes(attrName)) {
                    EntityPanelState.excludedAttributes.push(attrName);
                }
                nameCell.innerHTML = `<span class="text-muted text-decoration-line-through">${attrName}</span>`;
                mappedCell.innerHTML = '<i class="bi bi-dash text-muted" title="Excluded from mapping"></i>';
            }
            _updateEntityAttrToggleBtn();
        });
    });
    _updateEntityAttrToggleBtn();

    // Auto-load query data in background when there is an existing mapping with SQL
    if (existingMapping?.sql_query) {
        const previewLimit = parseInt(document.getElementById('epPreviewLimit')?.value) || 10;
        if (!restoreCachedEntityPreview(classUri, existingMapping.sql_query, previewLimit)) {
            EntityPanelState._autoLoadTimer = setTimeout(() => {
                EntityPanelState._autoLoadTimer = null;
                runEntityPanelQuery({ autoLoad: true });
            }, 100);
        }
    }
}

async function runEntityPanelQuery(options = {}) {
    const sqlEl = document.getElementById('epSqlQuery');
    if (!sqlEl) return;
    const sql = sqlEl.value.trim();
    if (!sql) {
        showNotification('Please enter a SQL query', 'warning');
        return;
    }
    
    // Capture the generation at call time so we can detect stale responses
    const capturedGeneration = EntityPanelState._generation;
    const capturedPanelUri = currentPanelUri;
    
    const previewLimit = parseInt(document.getElementById('epPreviewLimit')?.value) || 10;
    const btn = document.getElementById('epRunQueryBtn');
    const statusEl = document.getElementById('epQueryStatus');
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="bi bi-hourglass-split"></i> Refreshing...'; }
    if (statusEl) statusEl.textContent = 'Executing...';
    
    try {
        const response = await fetch('/mapping/test-query', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({query: sql, limit: previewLimit}),
            credentials: 'same-origin'
        });
        const result = await response.json();
        
        // Discard stale response if the user switched to a different entity
        if (currentPanelType !== 'entity' || capturedGeneration !== EntityPanelState._generation) return;
        
        if (result.success) {
            cacheEntityPreview(capturedPanelUri, sql, previewLimit, result);
            applyEntityPanelPreview(result, options);
        } else {
            const epLoading = document.getElementById('epMappingLoading');
            if (epLoading) epLoading.style.display = 'none';
            if (statusEl) statusEl.innerHTML = '<span class="text-danger"><i class="bi bi-x-circle"></i> Error</span>';
            const reason = [result.message, result.detail].filter(Boolean).join(' — ');
            showNotification('Query failed: ' + (reason || 'Unknown error'), 'error');
        }
    } catch (error) {
        if (capturedGeneration !== EntityPanelState._generation) return;
        const epLoading = document.getElementById('epMappingLoading');
        if (epLoading) epLoading.style.display = 'none';
        if (statusEl) statusEl.innerHTML = '<span class="text-danger"><i class="bi bi-x-circle"></i> Error</span>';
        showNotification('Error: ' + error.message, 'error');
    } finally {
        if (capturedGeneration === EntityPanelState._generation && btn) {
            btn.disabled = false;
            btn.innerHTML = '<i class="bi bi-arrow-clockwise"></i> Refresh';
        }
    }
}

/** One query-preview cell: long values are ellipsized, the full value is in the title. */
function previewCellHtml(value) {
    if (value === null || value === undefined) return '<td><em class="text-muted">null</em></td>';
    const text = escapeHtml(value);
    return `<td class="ob-cell-truncate" title="${text}">${text}</td>`;
}

function renderEntityPanelGrid() {
    const headerRow = document.getElementById('epResultsHeader');
    const tbody = document.getElementById('epResultsBody');
    if (!headerRow || !tbody) return;
    
    headerRow.innerHTML = EntityPanelState.columns.map(col => {
        let badge = '';
        if (EntityPanelState.idColumn === col) {
            badge = '<span class="badge bg-primary">ID</span>';
        } else if (EntityPanelState.labelColumn === col) {
            badge = '<span class="badge bg-info">Label</span>';
        } else {
            const attr = Object.entries(EntityPanelState.attributeMappings).find(([a, c]) => c === col);
            if (attr) badge = `<span class="badge bg-secondary">${attr[0]}</span>`;
            else badge = '<span class="badge bg-light text-muted border">Map</span>';
        }
        if (EntityPanelState.driftedColumns.has(col)) {
            badge += ' <span class="badge bg-warning text-dark" ' +
                'title="This column no longer exists in the source table">' +
                '<i class="bi bi-database-exclamation"></i></span>';
        }
        return `<th data-col="${col}" style="cursor:pointer;">${col}<br>${badge}</th>`;
    }).join('');
    
    tbody.innerHTML = EntityPanelState.rows.map(row => 
        '<tr>' + EntityPanelState.columns.map(col => previewCellHtml(row[col])).join('') + '</tr>'
    ).join('') || '<tr><td colspan="' + EntityPanelState.columns.length + '" class="text-center text-muted">No data</td></tr>';
    
    headerRow.querySelectorAll('th').forEach(th => {
        th.addEventListener('click', () => showEntityColumnMenu(th, th.dataset.col));
    });
    
    refreshEntityPanelStatus();
    updateEntityPanelSaveBtn();
}

function refreshEntityPanelStatus() {
    const assignments = [
        ['epStatusIdIcon', 'epStatusIdDetail', EntityPanelState.idColumn],
        ['epStatusLabelIcon', 'epStatusLabelDetail', EntityPanelState.labelColumn]
    ];
    assignments.forEach(([iconId, detailId, column]) => {
        const icon = document.getElementById(iconId);
        const detail = document.getElementById(detailId);
        if (icon) {
            icon.innerHTML = column
                ? '<i class="bi bi-check-circle-fill text-success"></i>'
                : '<i class="bi bi-x-circle-fill text-danger"></i>';
        }
        if (detail) detail.textContent = column || 'Not assigned';
    });
}

function showEntityColumnMenu(th, column) {
    document.querySelectorAll('.panel-col-menu').forEach(m => m.remove());
    
    const menu = document.createElement('div');
    menu.className = 'panel-col-menu dropdown-menu show';
    menu.style.cssText = 'position:fixed;z-index:9999;';
    
    const attrOptions = EntityPanelState.attributes.map(attr => {
        const name = attr.name || attr.localName;
        const isSel = EntityPanelState.attributeMappings[name] === column;
        return `<a class="dropdown-item ${isSel ? 'active' : ''}" data-action="attr" data-attr="${name}"><i class="bi bi-list"></i> ${name}</a>`;
    }).join('');
    
    menu.innerHTML = `
        <a class="dropdown-item ${EntityPanelState.idColumn === column ? 'active' : ''}" data-action="id"><i class="bi bi-key text-primary"></i> Set as ID</a>
        <a class="dropdown-item ${EntityPanelState.labelColumn === column ? 'active' : ''}" data-action="label"><i class="bi bi-tag text-info"></i> Set as Label</a>
        <hr class="my-1">
        ${attrOptions || '<span class="dropdown-item text-muted">No attributes</span>'}
        <hr class="my-1">
        <a class="dropdown-item text-danger" data-action="clear"><i class="bi bi-x-circle"></i> Clear</a>
    `;
    
    const rect = th.getBoundingClientRect();
    menu.style.top = (rect.bottom + 2) + 'px';
    menu.style.left = rect.left + 'px';
    document.body.appendChild(menu);
    
    menu.querySelectorAll('.dropdown-item').forEach(item => {
        item.addEventListener('click', () => {
            markMappingPanelDirty();
            const action = item.dataset.action;
            if (EntityPanelState.idColumn === column) EntityPanelState.idColumn = null;
            if (EntityPanelState.labelColumn === column) EntityPanelState.labelColumn = null;
            Object.keys(EntityPanelState.attributeMappings).forEach(a => {
                if (EntityPanelState.attributeMappings[a] === column) delete EntityPanelState.attributeMappings[a];
            });
            
            if (action === 'id') EntityPanelState.idColumn = column;
            else if (action === 'label') EntityPanelState.labelColumn = column;
            else if (action === 'attr') EntityPanelState.attributeMappings[item.dataset.attr] = column;

            menu.remove();
            renderEntityPanelGrid();
        });
    });
    
    setTimeout(() => {
        document.addEventListener('click', function closeMenu(e) {
            if (!menu.contains(e.target)) {
                menu.remove();
                document.removeEventListener('click', closeMenu);
            }
        });
    }, 10);
}

function autoMapEntityColumns(columns) {
    const lowerColumns = columns.map(c => c.toLowerCase());
    
    if (!EntityPanelState.idColumn) {
        const idCandidates = ['id', 'identifier', '_id', 'pk', 'key', 'entity_id'];
        for (const candidate of idCandidates) {
            const idx = lowerColumns.findIndex(c => c === candidate || c.endsWith('_id') || c.endsWith('_pk'));
            if (idx !== -1) {
                EntityPanelState.idColumn = columns[idx];
                break;
            }
        }
    }
    
    if (!EntityPanelState.labelColumn) {
        const labelCandidates = ['label', 'name', 'title', 'description', 'display_name'];
        for (const candidate of labelCandidates) {
            const idx = lowerColumns.findIndex(c => c === candidate || c.endsWith('_name') || c.endsWith('_label'));
            if (idx !== -1 && columns[idx] !== EntityPanelState.idColumn) {
                EntityPanelState.labelColumn = columns[idx];
                break;
            }
        }
    }
    
    if (EntityPanelState.attributes && EntityPanelState.attributes.length > 0) {
        for (const attr of EntityPanelState.attributes) {
            const attrName = (attr.name || attr.localName || attr).toLowerCase();
            if (EntityPanelState.attributeMappings[attr.name || attr.localName || attr]) continue;
            
            const idx = lowerColumns.findIndex(c => 
                c === attrName || 
                c === attrName.replace(/_/g, '') ||
                c.replace(/_/g, '') === attrName ||
                c.includes(attrName) ||
                attrName.includes(c)
            );
            
            if (idx !== -1 && 
                columns[idx] !== EntityPanelState.idColumn && 
                columns[idx] !== EntityPanelState.labelColumn) {
                EntityPanelState.attributeMappings[attr.name || attr.localName || attr] = columns[idx];
            }
        }
    }
}

function updateEntityPanelSaveBtn() {
    const saveBtn = document.getElementById('savePanelBtn');
    const statusEl = document.getElementById('epMappingStatus');

    if (window.isActiveVersion === false) {
        if (saveBtn) saveBtn.disabled = true;
        return;
    }

    // Save button is always enabled — validation happens on click.
    if (saveBtn) saveBtn.disabled = false;

    if (statusEl) {
        if (EntityPanelState.idColumn) {
            statusEl.innerHTML = '<span class="text-success"><i class="bi bi-check-circle"></i> ID: ' + EntityPanelState.idColumn + '</span>';
        } else {
            const classUri = document.getElementById('panelEntityClass')?.value;
            const configEntry = classUri
                ? MappingState.config.entities.find(m => m.ontology_class === classUri)
                : null;
            if (configEntry?.id_column) {
                statusEl.innerHTML = '<span class="text-warning"><i class="bi bi-exclamation-triangle"></i> ID: ' + configEntry.id_column + ' (verify in Mapping tab)</span>';
            } else {
                statusEl.innerHTML = '<span class="text-muted"><i class="bi bi-info-circle"></i> Set SQL + ID column to create mapping</span>';
            }
        }
    }
}

// ==========================================================================
// RELATIONSHIP PANEL INITIALIZATION
// ==========================================================================

const RelPanelState = {
    columns: [],
    rows: [],
    sourceIdColumn: null,
    targetIdColumn: null,
    attributeMappings: {},
    attributes: [],
    excludedAttributes: []
};

function initRelationshipPanel(ontologyProperty, existingMapping) {
    RelPanelState.columns = [];
    RelPanelState.rows = [];
    RelPanelState.propertyUri = ontologyProperty?.uri || null;
    RelPanelState.sourceIdColumn = existingMapping?.source_id_column || null;
    RelPanelState.targetIdColumn = existingMapping?.target_id_column || null;
    RelPanelState.attributeMappings = existingMapping?.attribute_mappings ? {...existingMapping.attribute_mappings} : {};
    const _rpOntAttrs = ontologyProperty?.properties || [];
    const _rpMappedOnly = Object.keys(RelPanelState.attributeMappings)
        .filter(k => !_rpOntAttrs.some(a => (a.name || a.localName) === k))
        .map(k => ({ name: k }));
    RelPanelState.attributes = [..._rpOntAttrs, ..._rpMappedOnly];
    RelPanelState.excludedAttributes = existingMapping?.excluded_attributes ? [...existingMapping.excluded_attributes] : [];
    
    updateRelPanelSaveBtn();
    
    document.getElementById('rpRunQueryBtn')?.addEventListener('click', runRelPanelQuery);
    document.getElementById('rpSqlQuery')?.addEventListener('input', markMappingPanelDirty);
    
    // Exclude checkbox
    const rpExcludeCb = document.getElementById('rpExcludeCheck');
    if (rpExcludeCb) {
        rpExcludeCb.addEventListener('change', function() {
            markMappingPanelDirty();
            toggleEntityExclusion(ontologyProperty.uri, !this.checked, 'relationship');
        });
    }

    // Per-attribute include/exclude checkboxes
    document.querySelectorAll('.rp-attr-include-cb').forEach(cb => {
        cb.addEventListener('change', function() {
            markMappingPanelDirty();
            const attrName = this.dataset.attr;
            const row = this.closest('tr');
            const nameCell = row.querySelector('td:nth-child(2)');
            const mappedCell = row.querySelector('td:nth-child(3)');
            if (this.checked) {
                RelPanelState.excludedAttributes = RelPanelState.excludedAttributes.filter(a => a !== attrName);
                const isMapped = !!RelPanelState.attributeMappings[attrName];
                nameCell.innerHTML = attrName;
                mappedCell.innerHTML = isMapped
                    ? '<i class="bi bi-check-circle-fill text-success"></i>'
                    : '<i class="bi bi-x-circle-fill text-danger"></i>';
            } else {
                if (!RelPanelState.excludedAttributes.includes(attrName)) {
                    RelPanelState.excludedAttributes.push(attrName);
                }
                nameCell.innerHTML = `<span class="text-muted text-decoration-line-through">${attrName}</span>`;
                mappedCell.innerHTML = '<i class="bi bi-dash text-muted" title="Excluded from mapping"></i>';
            }
            _updateRelAttrToggleBtn();
        });
    });
    _updateRelAttrToggleBtn();

    // Auto-load query data in background when there is an existing mapping with SQL
    if (existingMapping?.sql_query) {
        setTimeout(() => {
            runRelPanelQuery({ autoLoad: true });
        }, 100);
    }
}

async function runRelPanelQuery(options = {}) {
    const sqlEl = document.getElementById('rpSqlQuery');
    if (!sqlEl) return;
    const sql = sqlEl.value.trim();
    if (!sql) {
        showNotification('Please enter a SQL query', 'warning');
        return;
    }
    
    const previewLimit = parseInt(document.getElementById('rpPreviewLimit')?.value) || 10;
    const btn = document.getElementById('rpRunQueryBtn');
    const statusEl = document.getElementById('rpQueryStatus');
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="bi bi-hourglass-split"></i> Refreshing...'; }
    if (statusEl) statusEl.textContent = 'Executing...';
    
    try {
        const response = await fetch('/mapping/test-query', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({query: sql, limit: previewLimit}),
            credentials: 'same-origin'
        });
        const result = await response.json();
        
        if (currentPanelType !== 'relationship') return;
        
        if (result.success) {
            RelPanelState.columns = result.columns;
            RelPanelState.rows = result.rows || [];
            
            autoMapRelColumns(result.columns);
            renderRelPanelGrid();
            const rpSummary = document.getElementById('rpMappingSummary');
            if (rpSummary) rpSummary.style.display = 'none';
            const rpLoading = document.getElementById('rpMappingLoading');
            if (rpLoading) rpLoading.style.display = 'none';
            const rpGrid = document.getElementById('rpMappingGrid');
            if (rpGrid) rpGrid.style.display = 'flex';
            
            const rpTab = document.getElementById('rp-mapping-tab');
            if (rpTab) {
                rpTab.disabled = false;
                if (!options.autoLoad) bootstrap.Tab.getOrCreateInstance(rpTab).show();
            }
            
            if (statusEl) statusEl.innerHTML = '<span class="text-success"><i class="bi bi-check-circle"></i> ' + result.row_count + ' rows</span>';
        } else {
            const rpLoading = document.getElementById('rpMappingLoading');
            if (rpLoading) rpLoading.style.display = 'none';
            if (statusEl) statusEl.innerHTML = '<span class="text-danger"><i class="bi bi-x-circle"></i> Error</span>';
            const reason = [result.message, result.detail].filter(Boolean).join(' — ');
            showNotification('Query failed: ' + (reason || 'Unknown error'), 'error');
        }
    } catch (error) {
        const rpLoading = document.getElementById('rpMappingLoading');
        if (rpLoading) rpLoading.style.display = 'none';
        if (statusEl) statusEl.innerHTML = '<span class="text-danger"><i class="bi bi-x-circle"></i> Error</span>';
        showNotification('Error: ' + error.message, 'error');
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = '<i class="bi bi-arrow-clockwise"></i> Refresh'; }
    }
}

function renderRelPanelGrid() {
    const headerRow = document.getElementById('rpResultsHeader');
    const tbody = document.getElementById('rpResultsBody');
    if (!headerRow || !tbody) return;
    
    headerRow.innerHTML = RelPanelState.columns.map(col => {
        let badge = '';
        if (RelPanelState.sourceIdColumn === col) {
            badge = '<span class="badge bg-primary">Source</span>';
        } else if (RelPanelState.targetIdColumn === col) {
            badge = '<span class="badge bg-success">Target</span>';
        } else {
            const attr = Object.entries(RelPanelState.attributeMappings).find(([a, c]) => c === col);
            if (attr) badge = `<span class="badge bg-secondary">${attr[0]}</span>`;
            else badge = '<span class="badge bg-light text-muted border">Map</span>';
        }
        return `<th data-col="${col}" style="cursor:pointer;">${col}<br>${badge}</th>`;
    }).join('');
    
    tbody.innerHTML = RelPanelState.rows.map(row => 
        '<tr>' + RelPanelState.columns.map(col => previewCellHtml(row[col])).join('') + '</tr>'
    ).join('') || '<tr><td colspan="' + RelPanelState.columns.length + '" class="text-center text-muted">No data</td></tr>';
    
    headerRow.querySelectorAll('th').forEach(th => {
        th.addEventListener('click', () => showRelColumnMenu(th, th.dataset.col));
    });
    
    refreshRelationshipPanelStatus();
    updateRelPanelSaveBtn();
}

function refreshRelationshipPanelStatus() {
    const assignments = [
        ['rpStatusSourceIcon', 'rpStatusSourceDetail', RelPanelState.sourceIdColumn],
        ['rpStatusTargetIcon', 'rpStatusTargetDetail', RelPanelState.targetIdColumn]
    ];
    assignments.forEach(([iconId, detailId, column]) => {
        const icon = document.getElementById(iconId);
        const detail = document.getElementById(detailId);
        if (icon) {
            icon.innerHTML = column
                ? '<i class="bi bi-check-circle-fill text-success"></i>'
                : '<i class="bi bi-x-circle-fill text-danger"></i>';
        }
        if (detail) detail.textContent = column || 'Not assigned';
    });
}

function showRelColumnMenu(th, column) {
    document.querySelectorAll('.panel-col-menu').forEach(m => m.remove());
    
    const menu = document.createElement('div');
    menu.className = 'panel-col-menu dropdown-menu show';
    menu.style.cssText = 'position:fixed;z-index:9999;';
    
    const attrOptions = RelPanelState.attributes.map(attr => {
        const name = attr.name || attr.localName;
        const isSel = RelPanelState.attributeMappings[name] === column;
        return `<a class="dropdown-item ${isSel ? 'active' : ''}" data-action="attr" data-attr="${name}"><i class="bi bi-list"></i> ${name}</a>`;
    }).join('');
    
    menu.innerHTML = `
        <a class="dropdown-item ${RelPanelState.sourceIdColumn === column ? 'active' : ''}" data-action="source"><i class="bi bi-box-arrow-right text-primary"></i> Set as Source ID</a>
        <a class="dropdown-item ${RelPanelState.targetIdColumn === column ? 'active' : ''}" data-action="target"><i class="bi bi-box-arrow-in-right text-success"></i> Set as Target ID</a>
        <hr class="my-1">
        ${attrOptions || '<span class="dropdown-item text-muted">No attributes</span>'}
        <hr class="my-1">
        <a class="dropdown-item text-danger" data-action="clear"><i class="bi bi-x-circle"></i> Clear</a>
    `;
    
    const rect = th.getBoundingClientRect();
    menu.style.top = (rect.bottom + 2) + 'px';
    menu.style.left = rect.left + 'px';
    document.body.appendChild(menu);
    
    menu.querySelectorAll('.dropdown-item').forEach(item => {
        item.addEventListener('click', () => {
            markMappingPanelDirty();
            const action = item.dataset.action;
            if (RelPanelState.sourceIdColumn === column) RelPanelState.sourceIdColumn = null;
            if (RelPanelState.targetIdColumn === column) RelPanelState.targetIdColumn = null;
            Object.keys(RelPanelState.attributeMappings).forEach(a => {
                if (RelPanelState.attributeMappings[a] === column) delete RelPanelState.attributeMappings[a];
            });
            
            if (action === 'source') RelPanelState.sourceIdColumn = column;
            else if (action === 'target') RelPanelState.targetIdColumn = column;
            else if (action === 'attr') RelPanelState.attributeMappings[item.dataset.attr] = column;

            menu.remove();
            renderRelPanelGrid();
        });
    });
    
    setTimeout(() => {
        document.addEventListener('click', function closeMenu(e) {
            if (!menu.contains(e.target)) {
                menu.remove();
                document.removeEventListener('click', closeMenu);
            }
        });
    }, 10);
}

function autoMapRelColumns(columns) {
    const lowerColumns = columns.map(c => c.toLowerCase());
    
    if (!RelPanelState.sourceIdColumn) {
        const sourceCandidates = ['source_id', 'source', 'from_id', 'from', 'src_id', 'parent_id'];
        for (const candidate of sourceCandidates) {
            const idx = lowerColumns.findIndex(c => c === candidate || c.startsWith('source') || c.startsWith('from'));
            if (idx !== -1) {
                RelPanelState.sourceIdColumn = columns[idx];
                break;
            }
        }
    }
    
    if (!RelPanelState.targetIdColumn) {
        const targetCandidates = ['target_id', 'target', 'to_id', 'to', 'dest_id', 'child_id'];
        for (const candidate of targetCandidates) {
            const idx = lowerColumns.findIndex(c => c === candidate || c.startsWith('target') || c.startsWith('to_'));
            if (idx !== -1 && columns[idx] !== RelPanelState.sourceIdColumn) {
                RelPanelState.targetIdColumn = columns[idx];
                break;
            }
        }
    }
    
    if (RelPanelState.attributes && RelPanelState.attributes.length > 0) {
        for (const attr of RelPanelState.attributes) {
            const attrName = (attr.name || attr.localName || attr).toLowerCase();
            if (RelPanelState.attributeMappings[attr.name || attr.localName || attr]) continue;
            
            const idx = lowerColumns.findIndex(c => 
                c === attrName || 
                c === attrName.replace(/_/g, '') ||
                c.replace(/_/g, '') === attrName ||
                c.includes(attrName) ||
                attrName.includes(c)
            );
            
            if (idx !== -1 && 
                columns[idx] !== RelPanelState.sourceIdColumn && 
                columns[idx] !== RelPanelState.targetIdColumn) {
                RelPanelState.attributeMappings[attr.name || attr.localName || attr] = columns[idx];
            }
        }
    }
}

function updateRelPanelSaveBtn() {
    const saveBtn = document.getElementById('savePanelBtn');
    const statusEl = document.getElementById('rpMappingStatus');

    if (window.isActiveVersion === false) {
        if (saveBtn) saveBtn.disabled = true;
        return;
    }

    // Save button is always enabled — validation happens on click.
    if (saveBtn) saveBtn.disabled = false;

    if (statusEl) {
        if (RelPanelState.sourceIdColumn && RelPanelState.targetIdColumn) {
            statusEl.innerHTML = '<span class="text-success"><i class="bi bi-check-circle"></i> Source: ' + RelPanelState.sourceIdColumn + ' | Target: ' + RelPanelState.targetIdColumn + '</span>';
        } else {
            const propUri = RelPanelState.propertyUri;
            const configEntry = propUri
                ? MappingState.config.relationships.find(m => m.property === propUri)
                : null;
            if (configEntry?.source_id_column && configEntry?.target_id_column) {
                statusEl.innerHTML = '<span class="text-warning"><i class="bi bi-exclamation-triangle"></i> Source/Target IDs from saved mapping (verify in Mapping tab)</span>';
            } else {
                statusEl.innerHTML = '<span class="text-muted"><i class="bi bi-info-circle"></i> Set SQL + Source & Target ID columns to create mapping</span>';
            }
        }
    }
}

// ==========================================================================
// PANEL SAVE AND CLOSE HANDLERS
// ==========================================================================


function savePanelMapping() {
    if (currentPanelType === 'entity') {
        saveEntityPanelMapping();
    } else if (currentPanelType === 'relationship') {
        saveRelPanelMapping();
    }
}

function saveEntityPanelMapping() {
    const classUri = document.getElementById('panelEntityClass')?.value;
    const sqlQueryRaw = document.getElementById('epSqlQuery')?.value?.trim();
    const sqlQuery = stripLimitClause(sqlQueryRaw);

    const classInfo = MappingState.loadedOntology?.classes?.find(c => c.uri === classUri);
    const classLabel = classInfo ? (classInfo.label || classInfo.name) : 'Unknown';
    const existingIndex = MappingState.config.entities.findIndex(m => m.ontology_class === classUri);
    const existingInConfig = existingIndex >= 0 ? MappingState.config.entities[existingIndex] : null;

    // Fall back to previously saved values when the Mapping tab hasn't been opened yet
    const effectiveSql = sqlQuery || existingInConfig?.sql_query || '';
    const effectiveIdCol = EntityPanelState.idColumn || existingInConfig?.id_column || '';

    if (!effectiveSql || !effectiveIdCol) {
        // No full mapping yet — save only the attribute exclusion state (no warning).
        const excl = EntityPanelState.excludedAttributes;
        if (existingInConfig) {
            if (excl.length > 0) {
                existingInConfig.excluded_attributes = [...excl];
            } else {
                delete existingInConfig.excluded_attributes;
            }
        } else {
            // Lightweight stub — backend skips it for R2RML / gap computation (no sql_query).
            MappingState.config.entities.push({
                ontology_class: classUri,
                ontology_class_label: classLabel,
                sql_query: '',
                ...(excl.length > 0 && { excluded_attributes: [...excl] })
            });
        }
        autoSaveMappings();
        showNotification('Attribute selections applied', 'success', 2000);
        closeMappingPanel();
        refreshMappingDesign();
        return;
    }

    const filteredAttrMappings = Object.fromEntries(
        Object.entries(EntityPanelState.attributeMappings).filter(([k]) => !EntityPanelState.excludedAttributes.includes(k))
    );
    const newMapping = {
        ontology_class: classUri,
        ontology_class_label: classLabel,
        sql_query: effectiveSql,
        id_column: effectiveIdCol,
        label_column: EntityPanelState.labelColumn,
        attribute_mappings: filteredAttrMappings
    };
    if (existingInConfig?.excluded) newMapping.excluded = existingInConfig.excluded;
    if (EntityPanelState.excludedAttributes.length > 0) {
        newMapping.excluded_attributes = [...EntityPanelState.excludedAttributes];
    }

    if (existingIndex >= 0) {
        MappingState.config.entities[existingIndex] = newMapping;
        showNotification(`Mapping for "${classLabel}" updated`, 'success', 2000);
    } else {
        MappingState.config.entities.push(newMapping);
        showNotification(`Mapping created for "${classLabel}"`, 'success', 2000);
    }

    autoSaveMappings();
    closeMappingPanel();
    refreshMappingDesign();
}

function saveRelPanelMapping() {
    const propertyUri = document.getElementById('panelPropertyUri')?.value;
    const sqlQueryRaw = document.getElementById('rpSqlQuery')?.value?.trim();
    const sqlQuery = stripLimitClause(sqlQueryRaw);

    const existingIndex = MappingState.config.relationships.findIndex(m => m.property === propertyUri);
    const existingInConfig = existingIndex >= 0 ? MappingState.config.relationships[existingIndex] : null;

    // Fall back to previously saved values when the Mapping tab hasn't been opened yet
    const effectiveSql = sqlQuery || existingInConfig?.sql_query || '';
    const effectiveSrc = RelPanelState.sourceIdColumn || existingInConfig?.source_id_column || '';
    const effectiveTgt = RelPanelState.targetIdColumn || existingInConfig?.target_id_column || '';

    if (!effectiveSql || !effectiveSrc || !effectiveTgt) {
        // No full mapping yet — save only the attribute exclusion state (no warning).
        const excl = RelPanelState.excludedAttributes;
        if (existingInConfig) {
            if (excl.length > 0) {
                existingInConfig.excluded_attributes = [...excl];
            } else {
                delete existingInConfig.excluded_attributes;
            }
        } else {
            MappingState.config.relationships.push({
                property: propertyUri,
                sql_query: '',
                ...(excl.length > 0 && { excluded_attributes: [...excl] })
            });
        }
        autoSaveMappings();
        showNotification('Attribute selections applied', 'success', 2000);
        closeMappingPanel();
        refreshMappingDesign();
        return;
    }

    const propertyInfo = MappingState.loadedOntology?.properties?.find(p => p.uri === propertyUri);
    const propertyLabel = propertyInfo ? (propertyInfo.label || propertyInfo.name) : 'Unknown';

    const sourceEntityId = propertyInfo?.sourceEntityId || propertyInfo?.domain || propertyInfo?.source || '';
    const targetEntityId = propertyInfo?.targetEntityId || propertyInfo?.range || propertyInfo?.target || '';

    const sourceClass = MappingState.loadedOntology?.classes?.find(c =>
        c.id === sourceEntityId || c.uri === sourceEntityId || c.name === sourceEntityId || c.localName === sourceEntityId
    );
    const targetClass = MappingState.loadedOntology?.classes?.find(c =>
        c.id === targetEntityId || c.uri === targetEntityId || c.name === targetEntityId || c.localName === targetEntityId
    );

    const sourceClassLabel = sourceClass ? (sourceClass.label || sourceClass.name || sourceClass.localName || '') : '';
    const targetClassLabel = targetClass ? (targetClass.label || targetClass.name || targetClass.localName || '') : '';
    const sourceClassUri = sourceClass?.uri || '';
    const targetClassUri = targetClass?.uri || '';

    const filteredRelAttrMappings = Object.fromEntries(
        Object.entries(RelPanelState.attributeMappings).filter(([k]) => !RelPanelState.excludedAttributes.includes(k))
    );
    const newMapping = {
        property: propertyUri,
        property_label: propertyLabel,
        sql_query: effectiveSql,
        source_id_column: effectiveSrc,
        target_id_column: effectiveTgt,
        source_class: sourceClassUri,
        source_class_label: sourceClassLabel,
        target_class: targetClassUri,
        target_class_label: targetClassLabel,
        attribute_mappings: filteredRelAttrMappings,
        direction: propertyInfo?.direction || 'forward'
    };
    if (existingInConfig?.excluded) newMapping.excluded = existingInConfig.excluded;
    if (RelPanelState.excludedAttributes.length > 0) {
        newMapping.excluded_attributes = [...RelPanelState.excludedAttributes];
    }

    if (existingIndex >= 0) {
        MappingState.config.relationships[existingIndex] = newMapping;
        showNotification(`Mapping for "${propertyLabel}" updated`, 'success', 2000);
    } else {
        MappingState.config.relationships.push(newMapping);
        showNotification(`Mapping created for "${propertyLabel}"`, 'success', 2000);
    }

    autoSaveMappings();
    closeMappingPanel();
    refreshMappingDesign();
}

// ==========================================================================
// ATTRIBUTE EXCLUSION PERSISTENCE HELPERS
// ==========================================================================

/**
 * Persist EntityPanelState.excludedAttributes into MappingState.config and auto-save.
 * Works whether or not the entity has a full mapping (stub entry is created if needed).
 */
function _syncEntityAttrExclusions(classUri) {
    if (!classUri) return;
    const existing = MappingState.config.entities.find(m => m.ontology_class === classUri);
    if (!existing) return;  // no mapping yet — exclusions live in EntityPanelState until Save
    const excl = [...EntityPanelState.excludedAttributes];
    if (excl.length > 0) {
        existing.excluded_attributes = excl;
    } else {
        delete existing.excluded_attributes;
    }
    autoSaveMappings();
}

/**
 * Persist RelPanelState.excludedAttributes into MappingState.config and auto-save.
 */
function _syncRelAttrExclusions(propertyUri) {
    if (!propertyUri) return;
    const existing = MappingState.config.relationships.find(m => m.property === propertyUri);
    if (!existing) return;  // no mapping yet — exclusions live in RelPanelState until Save
    const excl = [...RelPanelState.excludedAttributes];
    if (excl.length > 0) {
        existing.excluded_attributes = excl;
    } else {
        delete existing.excluded_attributes;
    }
    autoSaveMappings();
}

/**
 * Persist column assignment state (id/label/attribute→column) from EntityPanelState
 * into the matching MappingState.config entry and auto-save.
 * Only operates when an existing mapping is present (won't create stubs).
 */
function _syncEntityColAssignments() {
    const classUri = document.getElementById('panelEntityClass')?.value;
    if (!classUri) return;
    const existing = MappingState.config.entities.find(m => m.ontology_class === classUri);
    if (!existing) return;
    if (EntityPanelState.idColumn) existing.id_column = EntityPanelState.idColumn;
    if (EntityPanelState.labelColumn !== undefined) existing.label_column = EntityPanelState.labelColumn || '';
    const excl = EntityPanelState.excludedAttributes || [];
    existing.attribute_mappings = Object.fromEntries(
        Object.entries(EntityPanelState.attributeMappings).filter(([k]) => !excl.includes(k))
    );
    autoSaveMappings();
}

/**
 * Persist column assignment state from RelPanelState into the matching config entry and auto-save.
 */
function _syncRelColAssignments() {
    const propertyUri = RelPanelState.propertyUri;
    if (!propertyUri) return;
    const existing = MappingState.config.relationships.find(m => m.property === propertyUri);
    if (!existing) return;
    if (RelPanelState.sourceIdColumn) existing.source_id_column = RelPanelState.sourceIdColumn;
    if (RelPanelState.targetIdColumn) existing.target_id_column = RelPanelState.targetIdColumn;
    const excl = RelPanelState.excludedAttributes || [];
    existing.attribute_mappings = Object.fromEntries(
        Object.entries(RelPanelState.attributeMappings).filter(([k]) => !excl.includes(k))
    );
    autoSaveMappings();
}

// ==========================================================================
// SELECT / UNSELECT ALL ATTRIBUTES
// ==========================================================================

/**
 * Update the entity-panel toggle-all button label to reflect current state.
 * - All included  → button offers "Exclude all"
 * - Any excluded  → button offers "Include all"
 */
function _updateEntityAttrToggleBtn() {
    const btn = document.getElementById('epAttrToggleAllBtn');
    if (!btn) return;
    const anyExcluded = EntityPanelState.excludedAttributes.length > 0;
    if (anyExcluded) {
        btn.innerHTML = '<i class="bi bi-check2-all me-1"></i>Include all';
        btn.title = 'Include all attributes in the mapping';
    } else {
        btn.innerHTML = '<i class="bi bi-x-square me-1"></i>Exclude all';
        btn.title = 'Exclude all attributes from the mapping';
    }
}

/**
 * Toggle all entity attributes: include all if any are excluded, otherwise exclude all.
 */
function toggleAllEntityAttrs() {
    const cbs = document.querySelectorAll('.ep-attr-include-cb');
    if (!cbs.length) return;
    markMappingPanelDirty();
    const includeAll = EntityPanelState.excludedAttributes.length > 0;
    cbs.forEach(cb => {
        const attrName = cb.dataset.attr;
        const row = cb.closest('tr');
        const nameCell = row?.querySelector('td:nth-child(2)');
        const mappedCell = row?.querySelector('td:nth-child(3)');
        if (includeAll) {
            cb.checked = true;
            EntityPanelState.excludedAttributes = EntityPanelState.excludedAttributes.filter(a => a !== attrName);
            const isMapped = !!EntityPanelState.attributeMappings[attrName];
            if (nameCell) nameCell.innerHTML = attrName;
            if (mappedCell) mappedCell.innerHTML = isMapped
                ? '<i class="bi bi-check-circle-fill text-success"></i>'
                : '<i class="bi bi-x-circle-fill text-danger"></i>';
        } else {
            cb.checked = false;
            if (!EntityPanelState.excludedAttributes.includes(attrName)) {
                EntityPanelState.excludedAttributes.push(attrName);
            }
            if (nameCell) nameCell.innerHTML = `<span class="text-muted text-decoration-line-through">${attrName}</span>`;
            if (mappedCell) mappedCell.innerHTML = '<i class="bi bi-dash text-muted" title="Excluded from mapping"></i>';
        }
    });
    _updateEntityAttrToggleBtn();
    const classUri = document.getElementById('panelEntityClass')?.value;
    _syncEntityAttrExclusions(classUri);
    const msg = includeAll ? 'All attributes included' : `${cbs.length} attribute(s) excluded`;
    showNotification(msg, 'info', 2000);
}

/**
 * Update the relationship-panel toggle-all button label to reflect current state.
 */
function _updateRelAttrToggleBtn() {
    const btn = document.getElementById('rpAttrToggleAllBtn');
    if (!btn) return;
    const anyExcluded = RelPanelState.excludedAttributes.length > 0;
    if (anyExcluded) {
        btn.innerHTML = '<i class="bi bi-check2-all me-1"></i>Include all';
        btn.title = 'Include all attributes in the mapping';
    } else {
        btn.innerHTML = '<i class="bi bi-x-square me-1"></i>Exclude all';
        btn.title = 'Exclude all attributes from the mapping';
    }
}

/**
 * Toggle all relationship attributes: include all if any are excluded, otherwise exclude all.
 */
function toggleAllRelAttrs() {
    const cbs = document.querySelectorAll('.rp-attr-include-cb');
    if (!cbs.length) return;
    markMappingPanelDirty();
    const includeAll = RelPanelState.excludedAttributes.length > 0;
    cbs.forEach(cb => {
        const attrName = cb.dataset.attr;
        const row = cb.closest('tr');
        const nameCell = row?.querySelector('td:nth-child(2)');
        const mappedCell = row?.querySelector('td:nth-child(3)');
        if (includeAll) {
            cb.checked = true;
            RelPanelState.excludedAttributes = RelPanelState.excludedAttributes.filter(a => a !== attrName);
            const isMapped = !!RelPanelState.attributeMappings[attrName];
            if (nameCell) nameCell.innerHTML = attrName;
            if (mappedCell) mappedCell.innerHTML = isMapped
                ? '<i class="bi bi-check-circle-fill text-success"></i>'
                : '<i class="bi bi-x-circle-fill text-danger"></i>';
        } else {
            cb.checked = false;
            if (!RelPanelState.excludedAttributes.includes(attrName)) {
                RelPanelState.excludedAttributes.push(attrName);
            }
            if (nameCell) nameCell.innerHTML = `<span class="text-muted text-decoration-line-through">${attrName}</span>`;
            if (mappedCell) mappedCell.innerHTML = '<i class="bi bi-dash text-muted" title="Excluded from mapping"></i>';
        }
    });
    _updateRelAttrToggleBtn();
    const propertyUri = RelPanelState.propertyUri;
    _syncRelAttrExclusions(propertyUri);
    const msg = includeAll ? 'All attributes included' : `${cbs.length} attribute(s) excluded`;
    showNotification(msg, 'info', 2000);
}

// ==========================================================================
// AUTO-EXCLUDE UNMAPPED ATTRIBUTES
// ==========================================================================

/**
 * Exclude all entity attributes that have no column assigned in the current session.
 * Mapped attributes (green checkmark) are left untouched.
 */
function autoExcludeUnmappedEntityAttrs() {
    const attrs = EntityPanelState.attributes || [];
    let changed = 0;
    attrs.forEach(a => {
        const name = a.name || a.localName || '';
        if (!name) return;
        const isMapped = !!EntityPanelState.attributeMappings[name];
        const isAlreadyExcluded = EntityPanelState.excludedAttributes.includes(name);
        if (!isMapped && !isAlreadyExcluded) {
            EntityPanelState.excludedAttributes.push(name);
            const cb = document.querySelector(`.ep-attr-include-cb[data-attr="${CSS.escape(name)}"]`);
            if (cb) {
                cb.checked = false;
                const row = cb.closest('tr');
                const nameCell = row?.querySelector('td:nth-child(2)');
                const mappedCell = row?.querySelector('td:nth-child(3)');
                if (nameCell) nameCell.innerHTML = `<span class="text-muted text-decoration-line-through">${name}</span>`;
                if (mappedCell) mappedCell.innerHTML = '<i class="bi bi-dash text-muted" title="Excluded from mapping"></i>';
            }
            changed++;
        }
    });
    _updateEntityAttrToggleBtn();
    if (changed > 0) {
        markMappingPanelDirty();
        showNotification(`${changed} unmapped attribute(s) excluded`, 'info', 2500);
    } else {
        showNotification('No unmapped attributes to exclude', 'info', 2000);
    }
}

/**
 * Exclude all relationship attributes that have no column assigned in the current session.
 */
function autoExcludeUnmappedRelAttrs() {
    const attrs = RelPanelState.attributes || [];
    let changed = 0;
    attrs.forEach(a => {
        const name = a.name || a.localName || '';
        if (!name) return;
        const isMapped = !!RelPanelState.attributeMappings[name];
        const isAlreadyExcluded = RelPanelState.excludedAttributes.includes(name);
        if (!isMapped && !isAlreadyExcluded) {
            RelPanelState.excludedAttributes.push(name);
            const cb = document.querySelector(`.rp-attr-include-cb[data-attr="${CSS.escape(name)}"]`);
            if (cb) {
                cb.checked = false;
                const row = cb.closest('tr');
                const nameCell = row?.querySelector('td:nth-child(2)');
                const mappedCell = row?.querySelector('td:nth-child(3)');
                if (nameCell) nameCell.innerHTML = `<span class="text-muted text-decoration-line-through">${name}</span>`;
                if (mappedCell) mappedCell.innerHTML = '<i class="bi bi-dash text-muted" title="Excluded from mapping"></i>';
            }
            changed++;
        }
    });
    _updateRelAttrToggleBtn();
    if (changed > 0) {
        markMappingPanelDirty();
        showNotification(`${changed} unmapped attribute(s) excluded`, 'info', 2500);
    } else {
        showNotification('No unmapped attributes to exclude', 'info', 2000);
    }
}

// ==========================================================================
// RESET PANEL FUNCTIONALITY
// ==========================================================================

/**
 * Reset the panel: remove the mapping entirely (unmap the entity/relationship)
 */
function resetPanel() {
    if (currentPanelType === 'entity') {
        resetEntityPanel();
    } else if (currentPanelType === 'relationship') {
        resetRelPanel();
    }
}

/**
 * Reset Entity panel - removes the mapping entirely
 */
function resetEntityPanel() {
    const classUri = document.getElementById('panelEntityClass')?.value;
    if (!classUri) return;
    
    // Remove the mapping from state (exclusions are kept - see unmapMappingEntry)
    if (unmapMappingEntry(MappingState.config.entities, 'ontology_class', classUri, 'ontology_class_label')) {
        const classInfo = MappingState.loadedOntology?.classes?.find(c => c.uri === classUri);
        const className = classInfo ? (classInfo.label || classInfo.name) : 'Entity';
        
        showNotification(`Mapping for "${className}" removed`, 'success', 2000);
        
        // Save and refresh
        autoSaveMappings();
    }
    
    // Clear SQL
    const sqlEl = document.getElementById('epSqlQuery');
    if (sqlEl) sqlEl.value = '';
    
    // Cancel pending autoLoad and invalidate in-flight queries
    if (EntityPanelState._autoLoadTimer) {
        clearTimeout(EntityPanelState._autoLoadTimer);
        EntityPanelState._autoLoadTimer = null;
    }
    EntityPanelState._generation++;

    // Reset state
    EntityPanelState.columns = [];
    EntityPanelState.rows = [];
    EntityPanelState.idColumn = null;
    EntityPanelState.labelColumn = null;
    EntityPanelState.attributeMappings = {};
    
    // Clear results table
    const headerEl = document.getElementById('epResultsHeader');
    const bodyEl = document.getElementById('epResultsBody');
    if (headerEl) headerEl.innerHTML = '';
    if (bodyEl) bodyEl.innerHTML = '';
    
    // Reset mapping summary
    const summaryIdEl = document.getElementById('epSummaryId');
    const summaryLabelEl = document.getElementById('epSummaryLabel');
    const summaryAttrsEl = document.getElementById('epSummaryAttrs');
    const summaryAttrListEl = document.getElementById('epSummaryAttrList');
    if (summaryIdEl) summaryIdEl.textContent = 'Not set';
    if (summaryLabelEl) summaryLabelEl.textContent = 'Not set';
    if (summaryAttrsEl) summaryAttrsEl.style.display = 'none';
    if (summaryAttrListEl) summaryAttrListEl.innerHTML = '';
    
    // Reset status
    const statusEl = document.getElementById('epMappingStatus');
    if (statusEl) statusEl.innerHTML = '<i class="bi bi-x-circle"></i> ID required';
    
    // Show summary view, hide grid
    const summaryView = document.getElementById('epMappingSummary');
    const gridView = document.getElementById('epMappingGrid');
    if (summaryView) summaryView.style.display = 'block';
    if (gridView) gridView.style.display = 'none';
    
    // Disable mapping tab
    const mappingTab = document.getElementById('ep-mapping-tab');
    if (mappingTab) mappingTab.disabled = true;
    
    // Switch to status tab
    const statusTab = document.getElementById('ep-status-tab');
    if (statusTab) bootstrap.Tab.getOrCreateInstance(statusTab).show();
    
    // Disable save button
    updateEntityPanelSaveBtn();
    
    // Close panel and refresh the map
    closeMappingPanel();
    refreshMappingDesign();
}

/**
 * Reset Relationship panel - removes the mapping entirely
 */
function resetRelPanel() {
    const propertyUri = document.getElementById('panelPropertyUri')?.value;
    if (!propertyUri) return;
    
    // Remove the mapping from state (exclusions are kept - see unmapMappingEntry)
    if (unmapMappingEntry(MappingState.config.relationships, 'property', propertyUri, 'property_label')) {
        const propertyInfo = MappingState.loadedOntology?.properties?.find(p => p.uri === propertyUri);
        const propertyName = propertyInfo ? (propertyInfo.label || propertyInfo.name) : 'Relationship';
        
        showNotification(`Mapping for "${propertyName}" removed`, 'success', 2000);
        
        // Save and refresh
        autoSaveMappings();
    }
    
    // Clear SQL
    const sqlEl = document.getElementById('rpSqlQuery');
    if (sqlEl) sqlEl.value = '';
    
    // Reset state
    RelPanelState.columns = [];
    RelPanelState.rows = [];
    RelPanelState.sourceIdColumn = null;
    RelPanelState.targetIdColumn = null;
    RelPanelState.attributeMappings = {};
    
    // Clear results table
    const headerEl = document.getElementById('rpResultsHeader');
    const bodyEl = document.getElementById('rpResultsBody');
    if (headerEl) headerEl.innerHTML = '';
    if (bodyEl) bodyEl.innerHTML = '';
    
    // Reset mapping summary
    const summarySourceEl = document.getElementById('rpSummarySource');
    const summaryTargetEl = document.getElementById('rpSummaryTarget');
    if (summarySourceEl) summarySourceEl.textContent = 'Not set';
    if (summaryTargetEl) summaryTargetEl.textContent = 'Not set';
    
    // Reset status
    const statusEl = document.getElementById('rpMappingStatus');
    if (statusEl) statusEl.innerHTML = '<i class="bi bi-x-circle"></i> Source & Target required';
    
    // Show summary view, hide grid
    const summaryView = document.getElementById('rpMappingSummary');
    const gridView = document.getElementById('rpMappingGrid');
    if (summaryView) summaryView.style.display = 'block';
    if (gridView) gridView.style.display = 'none';
    
    // Disable mapping tab
    const mappingTab = document.getElementById('rp-mapping-tab');
    if (mappingTab) mappingTab.disabled = true;
    
    // Switch to status tab
    const statusTab = document.getElementById('rp-status-tab');
    if (statusTab) bootstrap.Tab.getOrCreateInstance(statusTab).show();
    
    // Disable save button
    updateRelPanelSaveBtn();
    
    // Close panel and refresh the map
    closeMappingPanel();
    refreshMappingDesign();
}

// ==========================================================================
// AUTO-MAP FUNCTIONALITY  (async agent — fire-and-forget, URI-keyed saves)
// ==========================================================================

/**
 * Build the item payload for the single auto-map agent endpoint.
 */
function _buildAgentEntityItem(uri) {
    const lookupUri = uri || currentPanelUri;
    const classInfo = MappingState.loadedOntology?.classes?.find(c => c.uri === lookupUri);
    if (!classInfo) return null;
    const existingMapping = MappingState.config.entities.find(m => m.ontology_class === lookupUri);
    const excluded = new Set(existingMapping?.excluded_attributes || []);
    const attributes = (classInfo.dataProperties || [])
        .map(a => a.name || a.localName || a)
        .filter(a => !excluded.has(a));
    return {
        uri: classInfo.uri,
        name: classInfo.label || classInfo.name || classInfo.localName,
        attributes: attributes
    };
}

function _buildAgentRelItem(uri) {
    const lookupUri = uri || currentPanelUri;
    const propInfo = MappingState.loadedOntology?.properties?.find(p => p.uri === lookupUri);
    if (!propInfo) return null;
    return {
        uri: propInfo.uri,
        name: propInfo.label || propInfo.name || propInfo.localName,
        domain: propInfo.domain,
        range: propInfo.range,
        direction: propInfo.direction || 'forward'
    };
}

const _SINGLE_POLL_MS = 1500;

/**
 * Start a single-item auto-map task and return the task_id (or null on error).
 */
async function _startSingleAutoAssign(itemType, item) {
    const response = await fetch('/mapping/auto-assign/single', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        credentials: 'same-origin',
        body: JSON.stringify({ type: itemType, item })
    });
    const data = await response.json();
    if (!data.success) {
        showNotification('Auto-map failed: ' + (data.error || 'Unknown error'), 'error');
        return null;
    }
    return data.task_id;
}

/**
 * Poll a task until it completes and return the task result (or null).
 */
async function _pollSingleTask(taskId) {
    while (true) {
        await new Promise(r => setTimeout(r, _SINGLE_POLL_MS));
        const resp = await fetch(`/tasks/${taskId}`, { credentials: 'same-origin' });
        const data = await resp.json();
        if (!data.success) throw new Error('Task not found');
        const task = data.task;
        if (task.status === 'completed') return task.result;
        if (task.status === 'failed') {
            showNotification('Auto-map failed: ' + (task.error || 'Unknown error'), 'error');
            return null;
        }
        if (task.status === 'cancelled') {
            showNotification('Auto-map was cancelled', 'warning');
            return null;
        }
    }
}

/**
 * Save an entity mapping result directly to MappingState.config (URI-keyed).
 * Does NOT depend on the panel — safe to call regardless of what is currently displayed.
 */
function _saveEntityAgentResult(targetUri, itemName, m) {
    const classInfo = MappingState.loadedOntology?.classes?.find(c => c.uri === targetUri);
    const classLabel = classInfo ? (classInfo.label || classInfo.name) : itemName;
    const existingEntry = MappingState.config.entities.find(x => x.ontology_class === targetUri);
    // Preserve excluded_attributes: agent result takes precedence, then existing config.
    const excl = (m.excluded_attributes && m.excluded_attributes.length > 0)
        ? m.excluded_attributes
        : (existingEntry?.excluded_attributes || []);
    const mapping = {
        ontology_class: m.ontology_class || targetUri,
        ontology_class_label: m.class_name || classLabel,
        sql_query: m.sql_query,
        id_column: m.id_column,
        label_column: m.label_column,
        attribute_mappings: m.attribute_mappings || {}
    };
    if (excl.length > 0) mapping.excluded_attributes = excl;
    const idx = MappingState.config.entities.findIndex(x => x.ontology_class === targetUri);
    if (idx >= 0) MappingState.config.entities[idx] = mapping;
    else MappingState.config.entities.push(mapping);
}

/**
 * Save a relationship mapping result directly to MappingState.config (URI-keyed).
 */
function _saveRelAgentResult(targetUri, itemName, m) {
    const propInfo = MappingState.loadedOntology?.properties?.find(p => p.uri === targetUri);
    const propLabel = propInfo ? (propInfo.label || propInfo.name) : itemName;
    const existingEntry = MappingState.config.relationships.find(x => x.property === targetUri);
    const excl = (m.excluded_attributes && m.excluded_attributes.length > 0)
        ? m.excluded_attributes
        : (existingEntry?.excluded_attributes || []);
    const mapping = {
        property: m.property || targetUri,
        property_label: m.property_label || m.property_name || propLabel,
        sql_query: m.sql_query,
        source_id_column: m.source_id_column,
        target_id_column: m.target_id_column,
        source_class: m.source_class || '',
        source_class_label: m.source_class_label || '',
        target_class: m.target_class || '',
        target_class_label: m.target_class_label || '',
        attribute_mappings: m.attribute_mappings || {},
        direction: m.direction || propInfo?.direction || 'forward'
    };
    if (excl.length > 0) mapping.excluded_attributes = excl;
    const idx = MappingState.config.relationships.findIndex(x => x.property === targetUri);
    if (idx >= 0) MappingState.config.relationships[idx] = mapping;
    else MappingState.config.relationships.push(mapping);
}

/**
 * Poll a task, save the result by URI, persist, and refresh the design map.
 * Runs in the background (not awaited by caller).
 */
async function _pollAndSaveResult(taskId, itemType, targetUri, itemName) {
    try {
        const result = await _pollSingleTask(taskId);
        if (!result || !result.mapping) return;

        if (itemType === 'entity') {
            _saveEntityAgentResult(targetUri, itemName, result.mapping);
        } else {
            _saveRelAgentResult(targetUri, itemName, result.mapping);
        }

        autoSaveMappings();
        refreshMappingDesign();

        showNotification(
            `Auto-mapped "${itemName}"` +
            (result.iterations ? ` (${result.iterations} iterations)` : ''),
            'success', 4000
        );

        if (currentPanelUri === targetUri) {
            closeActiveMappingPanel();
        }
    } catch (error) {
        console.error('[Auto-Map] Poll/save error for ' + itemName + ':', error);
        showNotification(`Auto-map failed for "${itemName}": ` + error.message, 'error');
    }
}

/**
 * Auto-Map: Launch the auto-mapping agent and return immediately.
 * The result is polled and saved in the background — the user can keep working.
 */
/** Items ("entity" or "relationship" URIs) whose single Auto-Map agent run is still in progress. */
const _autoMapRunning = new Set();

/**
 * Sync the panel footer Auto-Map button with the item shown in the panel: disabled,
 * with its spinner, while that item's agent run is in progress (also on read-only versions).
 */
function _renderAutoMapPanelButton() {
    const btn = document.getElementById('autoMapPanelBtn');
    if (!btn) return;
    const running = !!currentPanelUri && _autoMapRunning.has(currentPanelUri);
    btn.querySelector('.spinner-border')?.classList.toggle('d-none', !running);
    btn.disabled = running || window.isActiveVersion === false;
}

/**
 * Auto-Map: Launch the auto-mapping agent. The button stays disabled with a spinner
 * until the agent's result is saved; the user can keep working meanwhile.
 */
async function autoMapPanel() {
    const targetUri = currentPanelUri;
    const targetType = currentPanelType;
    if (!targetUri || !targetType) return;
    if (_autoMapRunning.has(targetUri)) return;

    const item = (targetType === 'entity')
        ? _buildAgentEntityItem(targetUri)
        : _buildAgentRelItem(targetUri);
    if (!item) { showNotification('Item not found in ontology', 'warning'); return; }
    if (PropertyPairs.isExtra(targetUri)) {
        showNotification('Auto-Map only handles the first pair of a reused relationship. Map this one by hand.', 'info', 5000);
        return;
    }

    _autoMapRunning.add(targetUri);
    _renderAutoMapPanelButton();

    let taskId = null;
    try {
        taskId = await _startSingleAutoAssign(targetType, item);
    } catch (error) {
        console.error('[Auto-Map] Error:', error);
        showNotification('Auto-Map failed: ' + error.message, 'error');
    }
    if (!taskId) {
        _autoMapRunning.delete(targetUri);
        _renderAutoMapPanelButton();
        return;
    }
    showNotification(`Agent is working on "${item.name}"…`, 'info', 15000);
    _pollAndSaveResult(taskId, targetType, targetUri, item.name).finally(() => {
        _autoMapRunning.delete(targetUri);
        _renderAutoMapPanelButton();
    });
}

// ==========================================================================
// MAPPING MAP CONTEXT MENU
// ==========================================================================

/**
 * Show context menu for entity or relationship in the mapping map
 */
function showMappingMapContextMenu(event, itemData, type, container) {
    // Remove existing menu
    hideMappingMapContextMenu();
    
    // Check if item is assigned
    const isAssigned = type === 'entity'
        ? MappingState.config.entities.some(m => m.ontology_class === itemData.uri && m.sql_query)
        : MappingState.config.relationships.some(m => m.property === itemData.uri && m.sql_query);
    
    const isExcluded = !!itemData.excluded;
    const isVirtual = type === 'entity' && !!itemData.virtual;
    
    // Determine icon based on type
    const icon = type === 'entity' ? (itemData.icon || '📦') : '🔗';
    const displayName = itemData.label || itemData.name;
    
    // Create context menu
    const menu = document.createElement('div');
    menu.id = 'mappingMapContextMenu';
    menu.className = 'mapping-map-context-menu';
    menu.innerHTML = `
        <div class="mapping-map-context-header">
            <span class="mapping-map-context-icon">${icon}</span>
            <span class="mapping-map-context-title">${displayName}</span>
            ${isExcluded ? '<span class="badge bg-secondary ms-1" style="font-size:10px">Excluded</span>' : ''}
            ${isVirtual ? '<span class="badge bg-success ms-1" style="font-size:10px">Virtual</span>' : ''}
        </div>
        <div class="mapping-map-context-divider"></div>
        ${isVirtual ? '<div class="mapping-map-context-item disabled"><i class="bi bi-info-circle"></i><span>Virtual: mapped in another context</span></div>' : !isExcluded ? `
        <div class="mapping-map-context-item" data-action="auto-assign" data-requires-llm>
            <i class="bi bi-lightning-charge text-primary"></i>
            <span>Auto-Map</span>
        </div>
        ${isAssigned ? `
        <div class="mapping-map-context-item mapping-map-context-danger" data-action="unassign">
            <i class="bi bi-arrow-counterclockwise"></i>
            <span>Unmap</span>
        </div>
        ` : ''}
        <div class="mapping-map-context-divider"></div>
        <div class="mapping-map-context-item mapping-map-context-warning" data-action="exclude">
            <i class="bi bi-eye-slash"></i>
            <span>Exclude from Mapping</span>
        </div>
        ` : `
        <div class="mapping-map-context-item" data-action="include">
            <i class="bi bi-eye text-success"></i>
            <span>Include in Mapping</span>
        </div>
        `}
    `;
    
    // Position the menu
    const containerRect = container.getBoundingClientRect();
    let x = event.clientX - containerRect.left;
    let y = event.clientY - containerRect.top;
    
    // Ensure menu stays within container bounds
    menu.style.left = x + 'px';
    menu.style.top = y + 'px';
    
    container.appendChild(menu);
    
    // Adjust if menu goes off-screen
    const menuRect = menu.getBoundingClientRect();
    if (menuRect.right > containerRect.right) {
        menu.style.left = (x - menuRect.width) + 'px';
    }
    if (menuRect.bottom > containerRect.bottom) {
        menu.style.top = (y - menuRect.height) + 'px';
    }
    
    // Handle menu item clicks based on type
    const autoAssignItem = menu.querySelector('[data-action="auto-assign"]');
    if (autoAssignItem) {
        autoAssignItem.addEventListener('click', async () => {
            hideMappingMapContextMenu();
            if (type === 'entity') {
                await contextMenuAutoAssignEntity(itemData);
            } else {
                await contextMenuAutoAssignRelationship(itemData);
            }
        });
    }
    
    const unassignItem = menu.querySelector('[data-action="unassign"]');
    if (unassignItem) {
        unassignItem.addEventListener('click', () => {
            hideMappingMapContextMenu();
            if (type === 'entity') {
                contextMenuUnassignEntity(itemData);
            } else {
                contextMenuUnassignRelationship(itemData);
            }
        });
    }
    
    const excludeItem = menu.querySelector('[data-action="exclude"]');
    if (excludeItem) {
        excludeItem.addEventListener('click', () => {
            hideMappingMapContextMenu();
            toggleEntityExclusion(itemData.uri, true, type);
        });
    }
    
    const includeItem = menu.querySelector('[data-action="include"]');
    if (includeItem) {
        includeItem.addEventListener('click', () => {
            hideMappingMapContextMenu();
            toggleEntityExclusion(itemData.uri, false, type);
        });
    }
    
    // Close menu when clicking outside
    setTimeout(() => {
        document.addEventListener('click', hideMappingMapContextMenuOnClickOutside);
        document.addEventListener('contextmenu', hideMappingMapContextMenuOnClickOutside);
    }, 0);
}

/**
 * Hide the mapping map context menu
 */
function hideMappingMapContextMenu() {
    const menu = document.getElementById('mappingMapContextMenu');
    if (menu) {
        menu.remove();
    }
    document.removeEventListener('click', hideMappingMapContextMenuOnClickOutside);
    document.removeEventListener('contextmenu', hideMappingMapContextMenuOnClickOutside);
}

/**
 * Handler to hide context menu when clicking outside
 */
function hideMappingMapContextMenuOnClickOutside(event) {
    const menu = document.getElementById('mappingMapContextMenu');
    if (menu && !menu.contains(event.target)) {
        hideMappingMapContextMenu();
    }
}

/**
 * Show canvas context menu (right-click on empty area)
 */
function showMappingMapCanvasContextMenu(event, container) {
    // Remove existing menu
    hideMappingMapContextMenu();
    
    // Create context menu
    const menu = document.createElement('div');
    menu.id = 'mappingMapContextMenu';
    menu.className = 'mapping-map-context-menu';
    menu.innerHTML = `
        <div class="mapping-map-context-header">
            <span class="mapping-map-context-icon">🗺️</span>
            <span class="mapping-map-context-title">Canvas</span>
        </div>
        <div class="mapping-map-context-divider"></div>
        <div class="mapping-map-context-item" data-action="zoom-in">
            <i class="bi bi-zoom-in text-secondary"></i>
            <span>Zoom In</span>
        </div>
        <div class="mapping-map-context-item" data-action="zoom-out">
            <i class="bi bi-zoom-out text-secondary"></i>
            <span>Zoom Out</span>
        </div>
        <div class="mapping-map-context-divider"></div>
        <div class="mapping-map-context-item" data-action="auto-layout">
            <i class="bi bi-grid-3x3 text-primary"></i>
            <span>Auto-Layout</span>
        </div>
    `;
    
    // Position the menu
    const containerRect = container.getBoundingClientRect();
    let x = event.clientX - containerRect.left;
    let y = event.clientY - containerRect.top;
    
    menu.style.left = x + 'px';
    menu.style.top = y + 'px';
    
    container.appendChild(menu);
    
    // Adjust if menu goes off-screen
    const menuRect = menu.getBoundingClientRect();
    if (menuRect.right > containerRect.right) {
        menu.style.left = (x - menuRect.width) + 'px';
    }
    if (menuRect.bottom > containerRect.bottom) {
        menu.style.top = (y - menuRect.height) + 'px';
    }
    
    // Handle menu item clicks
    menu.querySelector('[data-action="zoom-in"]')?.addEventListener('click', () => {
        hideMappingMapContextMenu();
        if (mappingMapZoom) {
            const svg = d3.select(container).select('svg');
            svg.transition().duration(300).call(mappingMapZoom.scaleBy, 1.3);
        }
    });
    
    menu.querySelector('[data-action="zoom-out"]')?.addEventListener('click', () => {
        hideMappingMapContextMenu();
        if (mappingMapZoom) {
            const svg = d3.select(container).select('svg');
            svg.transition().duration(300).call(mappingMapZoom.scaleBy, 0.7);
        }
    });
    
    menu.querySelector('[data-action="auto-layout"]')?.addEventListener('click', () => {
        hideMappingMapContextMenu();
        // Trigger the reset layout button click
        document.getElementById('mappingMapResetLayout')?.click();
    });
    
    // Close menu when clicking outside
    setTimeout(() => {
        document.addEventListener('click', hideMappingMapContextMenuOnClickOutside);
        document.addEventListener('contextmenu', hideMappingMapContextMenuOnClickOutside);
    }, 0);
}

/**
 * Context menu action: Auto-Map Entity (uses the auto-mapping agent)
 */
async function contextMenuAutoAssignEntity(entityData) {
    const uri = entityData.uri;
    const label = entityData.label || entityData.name;
    const item = _buildAgentEntityItem(uri);
    if (!item) { showNotification('Entity not found in ontology', 'warning'); return; }

    try {
        const taskId = await _startSingleAutoAssign('entity', item);
        if (!taskId) return;
        showNotification(`Agent is auto-mapping "${label}"…`, 'info', 15000);
        _pollAndSaveResult(taskId, 'entity', uri, label);
    } catch (error) {
        console.error('[Context Auto-Assign] Error:', error);
        showNotification('Auto-Map failed: ' + error.message, 'error');
    }
}

/**
 * Context menu action: Unmap Entity
 */
function contextMenuUnassignEntity(entityData) {
    const uri = entityData.uri;
    const displayName = entityData.label || entityData.name;

    // Exclusions (hidden item, excluded attributes) survive the unmap.
    if (unmapMappingEntry(MappingState.config.entities, 'ontology_class', uri, 'ontology_class_label')) {
        showNotification(`Mapping for "${displayName}" removed`, 'success', 2000);
        autoSaveMappings();
        refreshMappingDesign();
    } else {
        showNotification(`No mapping to remove for "${displayName}"`, 'info', 1500);
    }
}

/**
 * Context menu action: Auto-Map Relationship (uses the auto-mapping agent)
 */
async function contextMenuAutoAssignRelationship(relData) {
    const uri = relData.uri;
    const label = relData.label || relData.name;
    const item = _buildAgentRelItem(uri);
    if (!item) { showNotification('Relationship not found in ontology', 'warning'); return; }

    try {
        const taskId = await _startSingleAutoAssign('relationship', item);
        if (!taskId) return;
        showNotification(`Agent is auto-mapping "${label}"…`, 'info', 15000);
        _pollAndSaveResult(taskId, 'relationship', uri, label);
    } catch (error) {
        console.error('[Context Auto-Assign Relationship] Error:', error);
        showNotification('Auto-Map failed: ' + error.message, 'error');
    }
}

/**
 * Context menu action: Unmap Relationship
 */
function contextMenuUnassignRelationship(relData) {
    const uri = relData.uri;
    const displayName = relData.label || relData.name;

    // Exclusions (hidden item, excluded attributes) survive the unmap.
    if (unmapMappingEntry(MappingState.config.relationships, 'property', uri, 'property_label')) {
        showNotification(`Mapping for "${displayName}" removed`, 'success', 2000);
        autoSaveMappings();
        refreshMappingDesign();
    } else {
        showNotification(`No mapping to remove for "${displayName}"`, 'info', 1500);
    }
}

/**
 * Toggle exclusion of an entity or relationship via backend and refresh the map.
 */
async function toggleEntityExclusion(uri, excluded, itemType) {
    try {
        const response = await fetch('/mapping/exclude', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                uris: [PropertyPairs.plainUri(uri)],
                excluded: excluded,
                item_type: itemType
            }),
            credentials: 'same-origin'
        });
        const result = await response.json();
        if (!result.success) {
            showNotification('Error toggling exclusion: ' + (result.message || ''), 'error');
            return;
        }

        // Update the local mapping entry
        const entries = itemType === 'entity'
            ? (MappingState.config.entities || [])
            : (MappingState.config.relationships || []);
        const key = itemType === 'entity' ? 'ontology_class' : 'property';
        // Excluding covers every pair of a reused relationship.
        const isTarget = other => PropertyPairs.plainUri(other) === PropertyPairs.plainUri(uri);
        const own = entries.filter(m => isTarget(m[key]));
        own.forEach(m => { if (excluded) { m.excluded = true; } else { delete m.excluded; } });
        if (!own.length && excluded) {
            entries.push({ [key]: PropertyPairs.plainUri(uri), excluded: true });
        }

        // Stamp excluded flag onto ontology object so UI reads work
        const collection = itemType === 'entity'
            ? (MappingState.loadedOntology?.classes || [])
            : (MappingState.loadedOntology?.properties || []);
        const item = collection.find(c => c.uri === uri);
        collection.filter(c => isTarget(c.uri)).forEach(c => { c.excluded = excluded; });

        showNotification(
            excluded ? `"${item?.label || item?.name || uri}" excluded from mapping` : `"${item?.label || item?.name || uri}" included in mapping`,
            'success', 2000
        );

        refreshMappingDesign();
        if (typeof updateMappingCompletionStatus === 'function') updateMappingCompletionStatus();
    } catch (error) {
        showNotification('Error: ' + error.message, 'error');
    }
}

// Expose globally so the status tab can call it
window.toggleEntityExclusion = toggleEntityExclusion;

/**
 * Returns only ObjectProperty entries from an allProperties array,
 * using the same heuristic as buildMappingGraph().
 */
function _filterObjectProperties(allProperties) {
    return allProperties.filter(prop => {
        if (prop.type) {
            return prop.type === 'ObjectProperty' || prop.type === 'owl:ObjectProperty';
        }
        if (prop.range) {
            const range = prop.range.toLowerCase();
            if (range.startsWith('xsd:') || range.includes('string') || range.includes('integer') ||
                range.includes('decimal') || range.includes('date') || range.includes('boolean') ||
                range.includes('float') || range.includes('double') || range.includes('time')) {
                return false;
            }
        }
        return true;
    });
}

/**
 * Auto-exclude entities and relationships that are noise:
 *  • Unmapped entities (no sql_query)
 *  • Orphans / pure-parent entities: not the domain or range of any ObjectProperty
 *    (they only participate in inheritance — abstract base classes, isolated nodes)
 * Unmapped ObjectProperties are excluded too.
 * Already-excluded items are skipped.
 */
async function autoExcludeAll() {
    const classes = MappingState.loadedOntology?.classes || [];
    const allProperties = MappingState.loadedOntology?.properties || [];
    const objectProperties = _filterObjectProperties(allProperties);

    // Resolve domain/range references (local-name or full URI) to canonical node names.
    const validNodeIds = new Set(classes.map(c => c.name || c.localName));
    const nodeIdByLower = new Map(classes.map(c => [(c.name || c.localName).toLowerCase(), c.name || c.localName]));
    const resolveNodeId = id => {
        if (!id) return null;
        if (validNodeIds.has(id)) return id;
        const lower = id.toLowerCase();
        if (nodeIdByLower.has(lower)) return nodeIdByLower.get(lower);
        const local = id.includes('#') ? id.split('#').pop() : id.includes('/') ? id.split('/').pop() : null;
        if (local) {
            if (validNodeIds.has(local)) return local;
            if (nodeIdByLower.has(local.toLowerCase())) return nodeIdByLower.get(local.toLowerCase());
        }
        return null;
    };

    // Entities that appear in at least one ObjectProperty (as domain OR range).
    // Entities connected ONLY by inheritance (rdfs:subClassOf) are not counted.
    const nodesWithRelationships = new Set();
    objectProperties.forEach(prop => {
        if (prop.domain && prop.range) {
            const srcId = resolveNodeId(prop.domain);
            const tgtId = resolveNodeId(prop.range);
            if (srcId) nodesWithRelationships.add(srcId);
            if (tgtId) nodesWithRelationships.add(tgtId);
        }
    });

    // Entities to exclude: not already excluded AND not connected via any ObjectProperty.
    // This covers both pure orphans and inheritance-only entities.
    const candidateEntityUris = classes
        .filter(c => !c.excluded && !nodesWithRelationships.has(c.name || c.localName))
        .map(c => c.uri);

    // Relationships are never auto-excluded.
    const candidateRelUris = [];

    if (candidateEntityUris.length === 0 && candidateRelUris.length === 0) {
        showNotification('Nothing to auto-exclude', 'info', 2000);
        return;
    }

    await applyBulkExclude(
        candidateEntityUris, candidateRelUris, 'Auto-excluded', 'Auto-exclude'
    );
}

/**
 * Apply a bulk exclude through the shared checked POST, then refresh.
 * Shared by Auto-Exclude and Exclude unmapped.
 */
async function applyBulkExclude(entityUris, relationshipUris, doneLabel, failLabel) {
    try {
        // Checks each response and stamps local state only on success.
        await postBulkExclude(entityUris, relationshipUris);

        const total = entityUris.length + relationshipUris.length;
        showNotification(`${doneLabel} ${total} item(s)`, 'success', 2500);
        refreshMappingDesign();
        if (typeof updateMappingCompletionStatus === 'function') updateMappingCompletionStatus();
    } catch (error) {
        showNotification(`${failLabel} failed: ` + error.message, 'error');
    }
}

/**
 * Exclude every unmapped class, plus the object properties whose domain or
 * range is one of them (issue #143).
 *
 * Auto-Exclude only drops orphans and inheritance-only nodes, so a connected
 * BFO/CCO class that Auto-Map never mapped stays active and keeps blocking
 * Build. Reversible through Include excluded.
 */
async function excludeUnmappedAll() {
    const classes = MappingState.loadedOntology?.classes || [];
    const objectProperties = _filterObjectProperties(
        MappingState.loadedOntology?.properties || []
    );
    const { entityUris, relationshipUris } = computeUnmappedExcludeTargets(
        classes, objectProperties, MappingState.config.entities || []
    );

    if (entityUris.length === 0 && relationshipUris.length === 0) {
        showNotification('Nothing to exclude - every class has a mapping SQL', 'info', 2500);
        return;
    }

    const confirmed = await showConfirmDialog({
        title: 'Exclude unmapped',
        message: `Exclude ${entityUris.length} unmapped class(es) and `
            + `${relationshipUris.length} object property(ies) that reference them?`,
        detailHtml: 'Excluded terms are left out of R2RML and the graph. '
            + 'Nothing is deleted, and <strong>Include excluded</strong> '
            + 'reverses this.',
        confirmText: 'Exclude',
        confirmClass: 'btn-danger',
        icon: 'dash-circle'
    });
    if (!confirmed) return;

    await applyBulkExclude(
        entityUris, relationshipUris, 'Excluded', 'Exclude unmapped'
    );
}

/**
 * Include (un-exclude) all currently excluded entities and relationships in bulk.
 */
async function includeAllExcluded() {
    const classes = MappingState.loadedOntology?.classes || [];
    const properties = MappingState.loadedOntology?.properties || [];

    const excludedEntityUris = classes.filter(c => c.excluded).map(c => c.uri);
    const excludedRelUris = [...new Set(
        properties.filter(p => p.excluded).map(p => PropertyPairs.plainUri(p.uri)))];

    if (excludedEntityUris.length === 0 && excludedRelUris.length === 0) {
        showNotification('No excluded items to include', 'info', 2000);
        return;
    }

    try {
        const requests = [];
        if (excludedEntityUris.length > 0) {
            requests.push(
                fetch('/mapping/exclude', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ uris: excludedEntityUris, excluded: false, item_type: 'entity' }),
                    credentials: 'same-origin'
                })
            );
        }
        if (excludedRelUris.length > 0) {
            requests.push(
                fetch('/mapping/exclude', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ uris: excludedRelUris, excluded: false, item_type: 'relationship' }),
                    credentials: 'same-origin'
                })
            );
        }

        await Promise.all(requests);

        // Update local state
        excludedEntityUris.forEach(uri => {
            const entry = (MappingState.config.entities || []).find(m => m.ontology_class === uri);
            if (entry) delete entry.excluded;
            const cls = classes.find(c => c.uri === uri);
            if (cls) delete cls.excluded;
        });
        excludedRelUris.forEach(uri => {
            (MappingState.config.relationships || [])
                .filter(m => PropertyPairs.plainUri(m.property) === uri)
                .forEach(m => { delete m.excluded; });
            properties.filter(p => PropertyPairs.plainUri(p.uri) === uri)
                .forEach(p => { delete p.excluded; });
        });

        const total = excludedEntityUris.length + excludedRelUris.length;
        showNotification(`${total} excluded item(s) included`, 'success', 2500);
        refreshMappingDesign();
        if (typeof updateMappingCompletionStatus === 'function') updateMappingCompletionStatus();
    } catch (error) {
        showNotification('Error including excluded items: ' + error.message, 'error');
    }
}

window.autoExcludeAll = autoExcludeAll;
window.excludeUnmappedAll = excludeUnmappedAll;
window.includeAllExcluded = includeAllExcluded;

/**
 * Prepare tab bar → mapping editor glue. Visual and List are tabs of the Prepare page
 * (``?section=sync&tab=visual|list``); the URL / history sync of every tab is owned by
 * domain-runs.js (_syncBuildPageTab). This object only reacts to tab changes: it shows the
 * mapping toolbar and the shared bottom panel on Visual / List, refreshes the mapping summary
 * on Prepare, and initialises the canvas / tree.
 */
const MappingStudioTabs = {
    _bound: false,

    _normalize: function (tab) {
        if (tab === 'visual' || tab === 'list' || tab === 'runs' || tab === 'inferred') return tab;
        if (tab === 'manual') return 'list';
        return 'build';
    },

    current: function () {
        const active = document.querySelector('#buildPageTabs .nav-link.active[data-build-tab]');
        return MappingStudioTabs._normalize(active && active.dataset.buildTab);
    },

    show: function (tab) {
        const name = MappingStudioTabs._normalize(tab);
        const btn = document.querySelector('#buildPageTabs [data-build-tab="' + name + '"]');
        // Bootstrap Tab.show() fires shown.bs.tab → _onShown. Calling _onShown
        // here as well used to schedule two concurrent Visual inits and leave a
        // ghost SVG of duplicate "Not Mapped" relationship paths.
        if (btn && typeof bootstrap !== 'undefined' && bootstrap.Tab) {
            if (btn.classList.contains('active')) {
                MappingStudioTabs._onShown(name);
            } else {
                try {
                    bootstrap.Tab.getOrCreateInstance(btn).show();
                } catch (_) {
                    MappingStudioTabs._onShown(name);
                }
            }
        } else {
            MappingStudioTabs._onShown(name);
        }
    },

    /** Toolbar + shared bottom panel exist for Visual / List only. */
    _applyChrome: function (name) {
        const isMapping = name === 'visual' || name === 'list';
        const container = document.getElementById('mappingDesignerContainer');
        const resizeHandle = container?.querySelector('.detail-panel-resize-handle');
        const rightPanel = document.getElementById('mappingRightPanel');
        document.getElementById('mappingStudioActions')?.classList.toggle('d-none', !isMapping);
        if (resizeHandle) resizeHandle.classList.toggle('d-none', !isMapping);
        if (rightPanel) rightPanel.classList.toggle('d-none', !isMapping);
    },

    _onShown: function (tab) {
        const name = MappingStudioTabs._normalize(tab);
        MappingStudioTabs._applyChrome(name);

        if (name === 'build' && typeof updateTaxonomyStatus === 'function') {
            setTimeout(function() {
                try { updateTaxonomyStatus(); } catch (e) {
                    console.warn('Prepare mapping summary: updateTaxonomyStatus failed', e);
                }
            }, 30);
        }
        if (name === 'list' && typeof ManualModule !== 'undefined') {
            // Deep-linked ?tab=list can fire before MappingState has loaded — wait for it.
            const initList = function (attempt) {
                if (typeof MappingState !== 'undefined'
                        && !(MappingState.initialized && MappingState.loadedOntology)
                        && attempt < 50) {
                    setTimeout(function () { initList(attempt + 1); }, 100);
                    return;
                }
                try { ManualModule.init(); } catch (e) {
                    console.warn('Prepare List: ManualModule.init failed', e);
                }
                // Tree rebuild clears selection — restore from the open panel.
                if (currentPanelType && currentPanelUri
                        && typeof highlightMappingListSelection === 'function') {
                    highlightMappingListSelection(currentPanelType, currentPanelUri, null);
                }
            };
            setTimeout(function () { initList(0); }, 50);
        }
        if (name === 'visual') {
            if (typeof mappingMapInitialized !== 'undefined' && mappingMapInitialized) {
                setTimeout(function () {
                    if (typeof resizeMapSvg === 'function') resizeMapSvg();
                    if (typeof centerMappingDiagram === 'function') centerMappingDiagram(false);
                    if (currentPanelType && currentPanelUri
                            && typeof highlightMappingMapSelection === 'function') {
                        highlightMappingMapSelection(currentPanelType, currentPanelUri, null);
                    }
                    applyMappingFocus();
                }, 80);
            } else if (typeof initMappingDesigner === 'function') {
                // Always start (and clear) the Visual spinner. Do not require
                // MappingState.initialized yet — initMappingDesigner waits for it.
                // Skipping here used to leave the CSS-default overlay stuck forever
                // when the user opened Visual before MappingState finished loading.
                if (typeof showMappingDesignerLoading === 'function') {
                    showMappingDesignerLoading(true);
                }
                setTimeout(function () {
                    initMappingDesigner();
                }, 50);
            }
        }
    },

    init: function () {
        if (MappingStudioTabs._bound || !document.getElementById('buildPageTabs')) return;
        MappingStudioTabs._bound = true;
        // Delegated on the document: Bootstrap bubbles shown.bs.tab up, and binding at script
        // load means a deep-linked tab's event (fired after its fade) cannot be missed.
        document.addEventListener('shown.bs.tab', function (e) {
            const btn = e.target;
            if (!btn || !btn.closest || !btn.closest('#buildPageTabs')) return;
            MappingStudioTabs._onShown(btn.dataset.buildTab);
        });
        // Re-entering the section with the same tab still active fires no Bootstrap event
        // (see _showBuildPageTab in domain-runs.js) — the canvas still needs a resize.
        document.addEventListener('buildPageTabReentered', function (e) {
            MappingStudioTabs._onShown(e.detail && e.detail.tab);
        });
        MappingStudioTabs._applyChrome(MappingStudioTabs.current());
    }
};
window.MappingStudioTabs = MappingStudioTabs;
MappingStudioTabs.init();

// Initialize panel close/save buttons
document.addEventListener('DOMContentLoaded', function() {
    document.getElementById('closePanelBtn')?.addEventListener('click', guardedCloseMappingPanel);
    document.getElementById('autoMapPanelBtn')?.addEventListener('click', autoMapPanel);
    document.getElementById('resetPanelBtn')?.addEventListener('click', resetPanel);
    
    const panel = document.getElementById('mappingRightPanel');
    if (panel) {
        const eventsToBlock = ['click', 'mousedown', 'mouseup', 'dblclick', 'pointerdown', 'pointerup', 'focusin', 'focusout'];
        eventsToBlock.forEach(eventType => {
            panel.addEventListener(eventType, function(e) {
                e.stopPropagation();
            });
        });
    }
});

// Expose functions globally
window.initMappingDesigner = initMappingDesigner;
window.loadOntologyIntoMappingDesigner = loadOntologyIntoMappingDesigner;
window.refreshMappingDesign = refreshMappingDesign;
window.refreshMappingLiveStatus = refreshMappingLiveStatus;
window.entityAttributeStatus = entityAttributeStatus;
window.flashLiveMapped = flashLiveMapped;
window.resizeMapSvg = resizeMapSvg;
window.centerMappingDiagram = centerMappingDiagram;

// Handle window resize
window.addEventListener('resize', function() {
    if (mappingMapInitialized) {
        resizeMapSvg();
    }
});
