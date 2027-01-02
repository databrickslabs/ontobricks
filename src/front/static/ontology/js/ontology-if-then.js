/**
 * OntoBricks — ontology-if-then.js
 * IF-THEN Visual Graph Editor + rules list
 *
 * Replaces the 4-step wizard with a fullscreen D3 ontology graph
 * where the user clicks entities/relationships and assigns them
 * to IF (blue) or THEN (red) via a contextual menu.
 */

window.IfThenModule = {

    // ── Persistent state ─────────────────────────────────
    rules: [],
    editingIndex: -1,
    classes: [],
    properties: [],
    _rawClasses: [],
    _rawProperties: [],
    _rawCodeLists: [],

    // ── Graph editor state ───────────────────────────────
    _svg: null,
    _zoom: null,
    _simulation: null,
    _graphNodes: [],
    _graphLinks: [],
    _modal: null,
    _readOnly: false,

    // Selection state
    ifNodes: new Set(),
    thenNodes: new Set(),
    ifLinks: new Set(),
    thenLinks: new Set(),
    nodeVars: new Map(),

    // Attribute conditions (data-property + IF-THEN builtin), e.g.
    // loyaltyPoints(?c, ?lp) ^ builtin:greaterThanOrEqual(?lp, 1000).
    // Each entry: { subjectNodeId, property, op, value }.
    conditions: [],

    // THEN set-attribute actions (data-property literal assignment), e.g.
    // priority(?c, "high").  Each entry: { subjectNodeId, property, value }.
    assignments: [],

    // Context menu state
    _ctxTarget: null,
    _ctxType: null,

    ATOM_RE: /([A-Za-z_][\w.]*)\(([^)]+)\)/g,
    VAR_NAMES: ['?x', '?y', '?z', '?w', '?v1', '?v2', '?v3', '?v4', '?v5'],
    // IF-THEN builtin comparison/string operators offered for attribute conditions.
    IF_THEN_BUILTINS: [
        { op: 'greaterThan', label: '>' },
        { op: 'greaterThanOrEqual', label: '\u2265' },
        { op: 'lessThan', label: '<' },
        { op: 'lessThanOrEqual', label: '\u2264' },
        { op: 'equal', label: '=' },
        { op: 'notEqual', label: '\u2260' },
        { op: 'contains', label: 'contains' },
        { op: 'startsWith', label: 'starts with' },
        { op: 'endsWith', label: 'ends with' },
    ],
    // Advanced (non-representable) rule state — preserved verbatim for save.
    _nonRepresentable: false,
    _origAntecedent: '',
    _origConsequent: '',

    // ── Initialisation ───────────────────────────────────

    init() {
        this.loadRules();
        this.loadOntologyItems();
    },

    async loadRules() {
        const spinner = document.getElementById('ifThenRulesSpinner');
        const list = document.getElementById('ifThenRulesList');
        if (spinner) spinner.classList.remove('d-none');
        if (list) list.classList.add('d-none');
        try {
            const r = await fetch('/ontology/if-then/list');
            const d = await r.json();
            if (d.success) {
                this.rules = d.rules || [];
                this.renderRulesList();
            }
        } catch (e) {
            console.error('Error loading IF-THEN rules:', e);
        } finally {
            if (spinner) spinner.classList.add('d-none');
            if (list) list.classList.remove('d-none');
        }
    },

    async loadOntologyItems() {
        try {
            const r = await fetch('/ontology/get-loaded-ontology?rules=true');
            const d = await r.json();
            if (d.success && d.ontology) {
                this._rawClasses = d.ontology.classes || [];
                this._rawProperties = d.ontology.properties || [];
                this._rawCodeLists = d.ontology.code_lists || [];
                this.classes = this._rawClasses.map(c => c.name || c.uri);
                this.properties = this._rawProperties.map(p => p.name || p.uri);
            }
        } catch (e) {
            console.log('Could not load ontology items:', e);
        }
    },

    _classEmoji(name) {
        const cls = (this._rawClasses || []).find(c => (c.name || c.uri) === name);
        if (cls && cls.emoji) return cls.emoji;
        return (typeof OntologyState !== 'undefined' && OntologyState.defaultClassEmoji)
            ? OntologyState.defaultClassEmoji : '📦';
    },

    // ── Rules list ───────────────────────────────────────

    renderRulesList() {
        const container = document.getElementById('ifThenRulesList');
        const noMsg = document.getElementById('noIfThenRulesMessage');
        if (!container) return;

        // Same card renderer as Complex (BusinessRulesModule._renderRuleCard).
        // Cards are permanent siblings of the empty-state message; only the
        // cards are cleared, the empty message is toggled.
        container.querySelectorAll('.br-rule-card').forEach(c => c.remove());

        if (this.rules.length === 0) {
            if (noMsg) noMsg.classList.remove('d-none');
            return;
        }
        if (noMsg) noMsg.classList.add('d-none');
        if (!window.BusinessRulesModule || !BusinessRulesModule._renderRuleCard) return;

        const badge =
            `<span class="badge bg-primary bg-opacity-75 small">` +
            `<i class="bi bi-code-square me-1"></i>Simple</span>`;
        const retractBadge =
            `<span class="br-kind-badge-removal small"><i class="bi bi-eraser me-1"></i>Remove</span>`;
        this.rules.forEach((rule, i) => {
            const ante = this._esc(rule.antecedent || '');
            const cons = this._esc(rule.consequent || '');
            BusinessRulesModule._renderRuleCard(container, {
                name: rule.name || `Simple Rule ${i + 1}`,
                meta: `${ante} → ${cons}`,
                enabled: rule.enabled,
                badge: this._actionOf(rule) === 'retract' ? retractBadge : badge,
                onEdit: () => this.editRule(i),
                onDelete: () => this.deleteRule(i),
            });
        });
    },

    async toggleEnabled(index) {
        if (!this.rules[index]) return;
        const rule = { ...this.rules[index], enabled: !this.rules[index].enabled };
        try {
            const r = await fetch('/ontology/if-then/save', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ rule, index })
            });
            const d = await r.json();
            if (d.success) {
                this.rules = d.rules || [];
                this.renderRulesList();
                if (typeof OntologyState !== 'undefined' && OntologyState.config) {
                    OntologyState.config.if_then_rules = this.rules;
                }
                if (typeof BusinessRulesModule !== 'undefined') BusinessRulesModule._refreshAllBadges();
            }
        } catch (e) {
            console.error('Error toggling IF-THEN rule:', e);
        }
    },

    // ── Editor open / close ──────────────────────────────

    _resetEditor() {
        this.editingIndex = -1;
        this._setActionUi('assert');
        this.ifNodes = new Set();
        this.thenNodes = new Set();
        this.ifLinks = new Set();
        this.thenLinks = new Set();
        this.nodeVars = new Map();
        this.conditions = [];
        const condWrap = document.getElementById('ifThenConditions');
        if (condWrap) condWrap.innerHTML = '';
        this.assignments = [];
        const assignWrap = document.getElementById('ifThenAssignments');
        if (assignWrap) assignWrap.innerHTML = '';
        // Non-representable rules (built-ins / negation) keep their original
        // body here so a read-only SHACL view never drops it on save.
        this._nonRepresentable = false;
        this._origAntecedent = '';
        this._origConsequent = '';
        this._ctxTarget = null;
        this._ctxType = null;
        this._readOnly = false;

        const name = document.getElementById('ifThenRuleName');
        const desc = document.getElementById('ifThenRuleDescription');
        if (name) name.value = '';
        if (desc) desc.value = '';
        const note = document.getElementById('ifThenAdvancedNote');
        if (note) note.classList.add('d-none');
        // Collapse the generated-SHACL code pane back to its default.
        const previewWrap = document.getElementById('ifThenPreviewWrap');
        if (previewWrap) previewWrap.classList.add('d-none');
        const toggle = document.getElementById('ifThenToggleShacl');
        if (toggle) {
            toggle.setAttribute('aria-expanded', 'false');
            toggle.innerHTML = '<i class="bi bi-code-slash me-1"></i>Show SHACL code';
        }

        this._hideContextMenu();
    },

    async _openEditor(title) {
        this._hideContextMenu();
        const modalEl = document.getElementById('ifThenGraphEditorModal');
        document.getElementById('ifThenEditorTitle').innerHTML = `<i class="bi bi-lightning me-2"></i>${this._esc(title)}`;
        this._modal = bootstrap.Modal.getOrCreateInstance(modalEl);
        this._modal.show();

        const container = document.getElementById('ifThenGraphContainer');
        container.querySelectorAll('svg, .if-then-legend').forEach(el => el.remove());
        container.insertAdjacentHTML('afterbegin',
            '<div class="d-flex justify-content-center align-items-center h-100 if-then-graph-loading">' +
            '<div class="text-center text-muted"><div class="spinner-border spinner-border-sm text-primary mb-3"></div>' +
            '<div>Loading ontology graph...</div></div></div>');

        try {
            await this._ensureD3();
            const config = await this._getOntologyConfig();
            const layout = await this._fetchMapLayout();

            // The editor can open long after init(), so re-seed the attribute
            // source from the very config the graph is built on — otherwise
            // conditions would resolve attributes against a stale ontology. Virtual
            // entities add their source attributes (read live) for the conditions.
            const rules = await this._fetchRuleOntology();
            const source = rules && Array.isArray(rules.classes) ? rules : config;
            if (source && Array.isArray(source.classes)) {
                this._rawClasses = source.classes;
                this._rawProperties = source.properties || [];
                if (Array.isArray(source.code_lists)) {
                    this._rawCodeLists = source.code_lists;
                }
            }

            container.querySelector('.if-then-graph-loading')?.remove();

            if (!config || !config.classes || config.classes.length === 0) {
                container.insertAdjacentHTML('afterbegin',
                    '<div class="d-flex justify-content-center align-items-center h-100">' +
                    '<div class="text-center text-muted"><i class="bi bi-diagram-3 fs-1 d-block mb-2"></i>' +
                    '<p>No ontology defined yet.<br>Create entities first.</p></div></div>');
                return;
            }

            await new Promise(resolve => {
                if (container.clientWidth > 0 && container.clientHeight > 0) resolve();
                else modalEl.addEventListener('shown.bs.modal', resolve, { once: true });
            });

            this._buildGraph(container, config, layout);

            if (layout) {
                setTimeout(() => this.fitToView(), 200);
            } else {
                this._simulation.on('end', () => this.fitToView());
                setTimeout(() => this.fitToView(), 2000);
            }
        } catch (err) {
            console.error('[IfThenModule] Graph error:', err);
            container.querySelector('.if-then-graph-loading')?.remove();
            container.insertAdjacentHTML('afterbegin',
                `<div class="d-flex justify-content-center align-items-center h-100">` +
                `<div class="text-center text-danger"><i class="bi bi-exclamation-triangle fs-1 d-block mb-2"></i>` +
                `<p>Failed to load graph.<br><small>${this._esc(err.message)}</small></p></div></div>`);
        }

        this._updateRulePane();
    },

    addRule() {
        this._resetEditor();
        this._openEditor('Add Simple Rule');
    },

    editRule(index) {
        this._resetEditor();
        this.editingIndex = index;
        const rule = this.rules[index];
        document.getElementById('ifThenRuleName').value = rule.name || '';
        document.getElementById('ifThenRuleDescription').value = rule.description || '';
        this._openEditor('Edit Simple Rule').then(() => {
            this._prefillFromRule(rule);
        });
    },

    viewRule(index) {
        this._resetEditor();
        this._readOnly = true;
        this.editingIndex = index;
        const rule = this.rules[index];
        document.getElementById('ifThenRuleName').value = rule.name || '';
        document.getElementById('ifThenRuleDescription').value = rule.description || '';
        this._openEditor('View Simple Rule').then(() => {
            this._prefillFromRule(rule);
            document.querySelectorAll('#ifThenRulePane input, #ifThenRulePane textarea').forEach(el => { el.disabled = true; });
            document.getElementById('ifThenSaveBtn').classList.add('d-none');
        });
    },

    // ── D3 Helpers ───────────────────────────────────────

    _ensureD3() {
        if (typeof d3 !== 'undefined') return Promise.resolve();
        return new Promise((resolve, reject) => {
            const script = document.createElement('script');
            script.src = 'https://d3js.org/d3.v7.min.js';
            script.onload = resolve;
            script.onerror = () => reject(new Error('Failed to load D3.js'));
            document.head.appendChild(script);
        });
    },

    // The loaded ontology with each virtual entity's source attributes (read live).
    async _fetchRuleOntology() {
        try {
            const resp = await fetch('/ontology/get-loaded-ontology?rules=true', { credentials: 'same-origin' });
            const data = await resp.json();
            return data.success ? data.ontology : null;
        } catch (e) {
            return null;
        }
    },

    async _getOntologyConfig() {
        if (typeof OntologyState !== 'undefined' && OntologyState.config &&
            OntologyState.config.classes && OntologyState.config.classes.length > 0) {
            return OntologyState.config;
        }
        const resp = await fetch('/ontology/load', { credentials: 'same-origin' });
        const data = await resp.json();
        return data.success ? data.config : null;
    },

    async _fetchMapLayout() {
        try {
            const resp = await fetch('/domain/map-layout', { credentials: 'same-origin' });
            const data = await resp.json();
            return (data.success && data.layout) ? data.layout : null;
        } catch { return null; }
    },

    // ── Graph construction ───────────────────────────────

    _buildGraph(container, config, savedLayout) {
        const classes = config.classes || [];
        const properties = config.properties || [];
        const width = container.clientWidth || window.innerWidth * 0.7;
        const height = container.clientHeight || window.innerHeight - 60;

        let nodes = classes.map((cls, idx) => {
            const saved = savedLayout?.positions?.[cls.name];
            return {
                id: cls.name,
                label: cls.label || cls.name,
                icon: cls.emoji || '📦',
                parent: cls.parent,
                x: saved?.x ?? (100 + (idx % 5) * 150),
                y: saved?.y ?? (100 + Math.floor(idx / 5) * 120),
                fx: saved ? (saved.x ?? saved.fx) : null,
                fy: saved ? (saved.y ?? saved.fy) : null
            };
        });

        const validIds = new Set(nodes.map(n => n.id));
        // Resolve a class reference (parent / domain / range) to its canonical
        // node id, tolerating case differences. Some saved ontologies store
        // parent names with flattened casing (e.g. "Customerengagement" vs the
        // class "CustomerEngagement"), which would otherwise drop inheritance
        // edges from the graph.
        const idByLower = new Map(nodes.map(n => [n.id.toLowerCase(), n.id]));
        const resolveId = (ref) => {
            if (!ref) return null;
            if (validIds.has(ref)) return ref;
            return idByLower.get(String(ref).toLowerCase()) || null;
        };
        let links = [];

        PropertyPairs.expand(properties).forEach(prop => {
            const src = resolveId(prop.domain);
            const tgt = resolveId(prop.range);
            if (src && tgt) {
                links.push({
                    source: src, target: tgt,
                    name: prop.name, type: 'relationship',
                    direction: prop.direction || 'forward',
                    linkId: `rel__${prop.name}__${src}__${tgt}`
                });
            }
        });

        classes.forEach(cls => {
            const par = resolveId(cls.parent);
            if (par) {
                links.push({
                    source: par, target: cls.name,
                    name: 'inherits', type: 'inheritance',
                    linkId: `inh__${par}__${cls.name}`
                });
            }
        });

        // Only display entities that participate in at least one business
        // relationship (object property). Entities with no relationships — or
        // with inheritance links only — are hidden, and their inheritance edges
        // are dropped so no orphan nodes remain.
        const connectedIds = new Set();
        links.forEach(l => {
            if (l.type !== 'relationship') return;
            connectedIds.add(typeof l.source === 'object' ? l.source.id : l.source);
            connectedIds.add(typeof l.target === 'object' ? l.target.id : l.target);
        });
        nodes = nodes.filter(n => connectedIds.has(n.id));
        this._graphNodes = nodes;
        links = links.filter(l => {
            const s = typeof l.source === 'object' ? l.source.id : l.source;
            const t = typeof l.target === 'object' ? l.target.id : l.target;
            return connectedIds.has(s) && connectedIds.has(t);
        });
        this._graphLinks = links;

        // Multi-edge indexing
        const linkCountMap = new Map();
        links.forEach(l => {
            const key = [typeof l.source === 'object' ? l.source.id : l.source,
                         typeof l.target === 'object' ? l.target.id : l.target].sort().join('|');
            linkCountMap.set(key, (linkCountMap.get(key) || 0) + 1);
        });
        const linkIndexMap = new Map();
        links.forEach(l => {
            const key = [typeof l.source === 'object' ? l.source.id : l.source,
                         typeof l.target === 'object' ? l.target.id : l.target].sort().join('|');
            const idx = linkIndexMap.get(key) || 0;
            l.linkCount = linkCountMap.get(key);
            l.linkIndex = idx;
            linkIndexMap.set(key, idx + 1);
        });

        const selfLoopLinks = links.filter(l => {
            const s = typeof l.source === 'object' ? l.source.id : l.source;
            const t = typeof l.target === 'object' ? l.target.id : l.target;
            return s === t;
        });
        const regularLinks = links.filter(l => {
            const s = typeof l.source === 'object' ? l.source.id : l.source;
            const t = typeof l.target === 'object' ? l.target.id : l.target;
            return s !== t;
        });

        const selfLoopCountMap = new Map();
        selfLoopLinks.forEach(l => {
            const sid = typeof l.source === 'object' ? l.source.id : l.source;
            const count = selfLoopCountMap.get(sid) || 0;
            l.selfLoopIndex = count;
            selfLoopCountMap.set(sid, count + 1);
        });
        selfLoopLinks.forEach(l => {
            const sid = typeof l.source === 'object' ? l.source.id : l.source;
            l.selfLoopCount = selfLoopCountMap.get(sid);
        });

        this._svg = d3.select(container).append('svg').attr('width', width).attr('height', height);
        this._zoom = d3.zoom().scaleExtent([0.2, 4]).on('zoom', (e) => g.attr('transform', e.transform));
        this._svg.call(this._zoom);
        this._svg.on('click', () => this._hideContextMenu());

        const g = this._svg.append('g');
        const defs = this._svg.append('defs');

        defs.append('marker').attr('id', 'if-then-arrow').attr('viewBox', '0 -5 10 10')
            .attr('refX', 28).attr('refY', 0).attr('markerWidth', 6).attr('markerHeight', 6).attr('orient', 'auto')
            .append('path').attr('d', 'M0,-5L10,0L0,5').attr('fill', '#6c757d');

        defs.append('marker').attr('id', 'if-then-arrow-self').attr('viewBox', '0 -5 10 10')
            .attr('refX', 10).attr('refY', 0).attr('markerWidth', 5).attr('markerHeight', 5).attr('orient', 'auto')
            .append('path').attr('d', 'M0,-5L10,0L0,5').attr('fill', '#495057');

        defs.append('marker').attr('id', 'if-then-arrow-inh').attr('viewBox', '0 -5 10 10')
            .attr('refX', 28).attr('refY', 0).attr('markerWidth', 8).attr('markerHeight', 8).attr('orient', 'auto')
            .append('path').attr('d', 'M0,-5L10,0L0,5Z').attr('fill', 'white').attr('stroke', '#adb5bd').attr('stroke-width', 1);

        const simulation = d3.forceSimulation(nodes)
            .force('link', d3.forceLink(links).id(d => d.id).distance(180));

        if (!savedLayout) {
            simulation
                .force('charge', d3.forceManyBody().strength(-400))
                .force('collision', d3.forceCollide().radius(60))
                .force('center', d3.forceCenter(width / 2, height / 2));
        } else {
            simulation.alphaDecay(1).velocityDecay(1);
        }
        this._simulation = simulation;

        // Relationship paths
        const relLinks = g.append('g').attr('class', 'if-then-rel-links').selectAll('path')
            .data(regularLinks.filter(l => l.type === 'relationship'))
            .enter().append('path').attr('class', 'map-link')
            .attr('data-link-id', d => d.linkId)
            .style('marker-end', 'url(#if-then-arrow)');

        // Relationship hitareas (invisible wider targets)
        const relHitareas = g.append('g').attr('class', 'if-then-rel-hitareas').selectAll('path')
            .data(regularLinks.filter(l => l.type === 'relationship'))
            .enter().append('path').attr('class', 'if-then-link-hitarea')
            .attr('data-link-id', d => d.linkId)
            .on('click', (event, d) => { event.stopPropagation(); this._onLinkClick(event, d); });

        // Inheritance paths
        const inhLinks = g.append('g').selectAll('path')
            .data(regularLinks.filter(l => l.type === 'inheritance'))
            .enter().append('path').attr('class', 'map-link inheritance')
            .style('marker-end', 'url(#if-then-arrow-inh)');

        // Self-loop paths
        const selfLoops = g.append('g').selectAll('path')
            .data(selfLoopLinks).enter().append('path')
            .attr('class', d => d.type === 'relationship' ? 'map-link self-loop' : 'map-link self-loop inheritance')
            .attr('data-link-id', d => d.linkId)
            .style('marker-end', d => d.type === 'relationship' ? 'url(#if-then-arrow-self)' : 'url(#if-then-arrow-inh)');

        // Self-loop hitareas
        const selfHitareas = g.append('g').selectAll('path')
            .data(selfLoopLinks.filter(l => l.type === 'relationship'))
            .enter().append('path').attr('class', 'if-then-link-hitarea')
            .attr('data-link-id', d => d.linkId)
            .on('click', (event, d) => { event.stopPropagation(); this._onLinkClick(event, d); });

        // Link labels
        const linkLabels = g.append('g').selectAll('text')
            .data(links.filter(l => l.type === 'relationship'))
            .enter().append('text').attr('class', 'if-then-link-label').text(d => d.name);

        // Nodes
        const nodeEls = g.append('g').selectAll('g').data(nodes).enter().append('g')
            .attr('class', 'map-node')
            .attr('data-node-id', d => d.id)
            .on('click', (event, d) => { event.stopPropagation(); this._onNodeClick(event, d); });

        nodeEls.append('circle').attr('class', 'map-node-hitarea').attr('r', 25);
        nodeEls.append('text').attr('class', 'map-node-icon').text(d => d.icon);
        nodeEls.append('text').attr('class', 'map-node-label').attr('dy', 35).text(d => d.label);
        nodeEls.append('text').attr('class', 'if-then-var-label').attr('dy', -30).text('');
        nodeEls.append('title').text(d => d.id);

        // Tick handler
        simulation.on('tick', () => {
            const pathFn = (d) => {
                const sx = d.source.x, sy = d.source.y, tx = d.target.x, ty = d.target.y;
                if (d.linkCount > 1) {
                    const offset = (d.linkIndex - (d.linkCount - 1) / 2) * 40;
                    const mx = (sx + tx) / 2, my = (sy + ty) / 2;
                    const dx = tx - sx, dy = ty - sy, len = Math.sqrt(dx * dx + dy * dy) || 1;
                    return `M${sx},${sy} Q${mx + (-dy / len) * offset},${my + (dx / len) * offset} ${tx},${ty}`;
                }
                return `M${sx},${sy} L${tx},${ty}`;
            };

            relLinks.attr('d', pathFn);
            relHitareas.attr('d', pathFn);
            inhLinks.attr('d', d => `M${d.source.x},${d.source.y} L${d.target.x},${d.target.y}`);

            const selfFn = (d) => {
                const node = d.source;
                const baseAngle = -45, angleStep = 90;
                const angle = (baseAngle + (d.selfLoopIndex || 0) * angleStep) * Math.PI / 180;
                const nr = 25, loopSize = 40, ctrlDist = loopSize + 35;
                const sa = angle - 0.3, ea = angle + 0.3;
                return `M${node.x + Math.cos(sa) * nr},${node.y + Math.sin(sa) * nr} ` +
                       `C${node.x + Math.cos(sa) * ctrlDist},${node.y + Math.sin(sa) * ctrlDist} ` +
                       `${node.x + Math.cos(ea) * ctrlDist},${node.y + Math.sin(ea) * ctrlDist} ` +
                       `${node.x + Math.cos(ea) * nr},${node.y + Math.sin(ea) * nr}`;
            };
            selfLoops.attr('d', selfFn);
            selfHitareas.attr('d', selfFn);

            linkLabels.each(function (d) {
                const sx = d.source.x, sy = d.source.y, tx = d.target.x, ty = d.target.y;
                let mx, my;
                if (d.source.id === d.target.id) {
                    const angle = (-45 + (d.selfLoopIndex || 0) * 90) * Math.PI / 180;
                    mx = d.source.x + Math.cos(angle) * 75;
                    my = d.source.y + Math.sin(angle) * 75;
                } else if (d.linkCount > 1) {
                    mx = (sx + tx) / 2; my = (sy + ty) / 2;
                    const dx = tx - sx, dy = ty - sy, len = Math.sqrt(dx * dx + dy * dy) || 1;
                    const offset = (d.linkIndex - (d.linkCount - 1) / 2) * 40;
                    mx += (-dy / len) * offset; my += (dx / len) * offset;
                } else {
                    mx = (sx + tx) / 2; my = (sy + ty) / 2 - 8;
                }
                d3.select(this).attr('x', mx).attr('y', my);
            });

            nodeEls.attr('transform', d => `translate(${d.x},${d.y})`);
        });

        // Legend
        const legend = document.createElement('div');
        legend.className = 'if-then-legend';
        legend.innerHTML =
            '<div class="if-then-legend-item"><div class="if-then-legend-swatch" style="background:#6c757d"></div><span>Relationship</span></div>' +
            '<div class="if-then-legend-item"><div class="if-then-legend-swatch" style="background:#adb5bd;border:1px dashed #adb5bd"></div><span>Inheritance</span></div>' +
            '<div class="if-then-legend-item"><div class="if-then-legend-swatch" style="background:#0d6efd"></div><span>IF (condition)</span></div>' +
            '<div class="if-then-legend-item"><div class="if-then-legend-swatch" style="background:#dc3545"></div><span>THEN (conclusion)</span></div>';
        container.appendChild(legend);
    },

    // ── Zoom controls ────────────────────────────────────

    fitToView() {
        if (!this._svg || !this._zoom) return;
        const g = this._svg.select('g');
        const bounds = g.node().getBBox();
        if (bounds.width === 0 || bounds.height === 0) return;
        const container = document.getElementById('ifThenGraphContainer');
        const w = container.clientWidth, h = container.clientHeight;
        const padding = 60;
        const scale = Math.min((w - padding * 2) / bounds.width, (h - padding * 2) / bounds.height, 2);
        const tx = w / 2 - scale * (bounds.x + bounds.width / 2);
        const ty = h / 2 - scale * (bounds.y + bounds.height / 2);
        this._svg.transition().duration(500).call(this._zoom.transform, d3.zoomIdentity.translate(tx, ty).scale(scale));
    },

    zoomIn() {
        if (this._svg && this._zoom) this._svg.transition().duration(300).call(this._zoom.scaleBy, 1.4);
    },

    zoomOut() {
        if (this._svg && this._zoom) this._svg.transition().duration(300).call(this._zoom.scaleBy, 0.7);
    },

    // ── Click handlers ───────────────────────────────────

    _onNodeClick(event, d) {
        if (this._readOnly) return;
        this._ctxTarget = d.id;
        this._ctxType = 'node';
        this._showContextMenu(event, d.id);
    },

    _onLinkClick(event, d) {
        if (this._readOnly) return;
        this._ctxTarget = d.linkId;
        this._ctxType = 'link';
        this._showContextMenu(event, d.linkId);
    },

    // ── Context menu ─────────────────────────────────────

    _showContextMenu(event, elementId) {
        const menu = document.getElementById('ifThenContextMenu');
        const isSelected = this.ifNodes.has(elementId) || this.thenNodes.has(elementId) ||
                          this.ifLinks.has(elementId) || this.thenLinks.has(elementId);

        const ifItem = menu.querySelector('.if-then-ctx-if');
        const thenItem = menu.querySelector('.if-then-ctx-then');
        const removeItem = menu.querySelector('.if-then-ctx-remove');
        if (ifItem) ifItem.classList.toggle('d-none', isSelected);
        if (thenItem) thenItem.classList.toggle('d-none', !this._canAddToThen(elementId));
        if (removeItem) removeItem.classList.toggle('d-none', !isSelected);

        menu.classList.remove('d-none');
        menu.style.left = event.clientX + 'px';
        menu.style.top = event.clientY + 'px';

        const rect = menu.getBoundingClientRect();
        if (rect.right > window.innerWidth) menu.style.left = (window.innerWidth - rect.width - 8) + 'px';
        if (rect.bottom > window.innerHeight) menu.style.top = (window.innerHeight - rect.height - 8) + 'px';
    },

    _hideContextMenu() {
        const menu = document.getElementById('ifThenContextMenu');
        if (menu) menu.classList.add('d-none');
    },

    // Whether "Add to THEN" applies to an element. Normally an element has one
    // role. A removal (Remove action) may name an element that is also a
    // condition: the IF part binds its variables, the THEN part names the triple
    // to delete (a class membership, a relationship or an attribute value).
    _canAddToThen(elementId) {
        if (this._actionValue() !== 'retract') {
            return !(this.ifNodes.has(elementId) || this.thenNodes.has(elementId) ||
                     this.ifLinks.has(elementId) || this.thenLinks.has(elementId));
        }
        return !(this.thenNodes.has(elementId) || this.thenLinks.has(elementId));
    },

    ctxAddToIf() {
        this._hideContextMenu();
        if (this._ctxType === 'node') this._selectNode(this._ctxTarget, 'if');
        else if (this._ctxType === 'link') this._selectLink(this._ctxTarget, 'if');
        this._applyVisualSelection();
        this._updateRulePane();
    },

    ctxAddToThen() {
        this._hideContextMenu();
        if (this._ctxType === 'node') this._selectNode(this._ctxTarget, 'then');
        else if (this._ctxType === 'link') this._selectLink(this._ctxTarget, 'then');
        this._applyVisualSelection();
        this._updateRulePane();
    },

    ctxRemove() {
        this._hideContextMenu();
        if (this._ctxType === 'node') this._removeNode(this._ctxTarget);
        else if (this._ctxType === 'link') this._removeLink(this._ctxTarget);
        this._applyVisualSelection();
        this._updateRulePane();
    },

    // ── Selection logic ──────────────────────────────────

    _nextFreeVar() {
        const used = new Set(this.nodeVars.values());
        for (const v of this.VAR_NAMES) {
            if (!used.has(v)) return v;
        }
        return `?v${this.nodeVars.size + 1}`;
    },

    _ensureNodeVar(nodeId) {
        if (!this.nodeVars.has(nodeId)) {
            this.nodeVars.set(nodeId, this._nextFreeVar());
        }
        return this.nodeVars.get(nodeId);
    },

    _selectNode(nodeId, side) {
        if (side === 'if') {
            this.thenNodes.delete(nodeId);
            this.ifNodes.add(nodeId);
        } else if (this._actionValue() === 'retract') {
            // A removal keeps the class as a condition: the IF part binds the
            // variable, the THEN part names the membership to delete.
            this.ifNodes.add(nodeId);
            this.thenNodes.add(nodeId);
        } else {
            this.ifNodes.delete(nodeId);
            this.thenNodes.add(nodeId);
        }
        this._ensureNodeVar(nodeId);
    },

    _selectLink(linkId, side) {
        const link = this._graphLinks.find(l => l.linkId === linkId);
        if (!link) return;

        // A removal keeps the relationship as a condition and binds its
        // endpoints in IF, so the THEN part stays a relationship (see _canAddToThen).
        const removal = this._actionValue() === 'retract';
        const endpointSide = removal ? 'if' : side;

        if (side === 'if') {
            this.thenLinks.delete(linkId);
            this.ifLinks.add(linkId);
        } else {
            if (!removal) this.ifLinks.delete(linkId);
            this.thenLinks.add(linkId);
        }

        const srcId = typeof link.source === 'object' ? link.source.id : link.source;
        const tgtId = typeof link.target === 'object' ? link.target.id : link.target;

        if (!this.ifNodes.has(srcId) && !this.thenNodes.has(srcId)) {
            if (endpointSide === 'if') this.ifNodes.add(srcId); else this.thenNodes.add(srcId);
        }
        if (!this.ifNodes.has(tgtId) && !this.thenNodes.has(tgtId)) {
            if (endpointSide === 'if') this.ifNodes.add(tgtId); else this.thenNodes.add(tgtId);
        }
        this._ensureNodeVar(srcId);
        this._ensureNodeVar(tgtId);
    },

    _removeNode(nodeId) {
        this.ifNodes.delete(nodeId);
        this.thenNodes.delete(nodeId);

        const orphanedLinks = this._graphLinks.filter(l => {
            const sid = typeof l.source === 'object' ? l.source.id : l.source;
            const tid = typeof l.target === 'object' ? l.target.id : l.target;
            return (sid === nodeId || tid === nodeId) && (this.ifLinks.has(l.linkId) || this.thenLinks.has(l.linkId));
        });
        orphanedLinks.forEach(l => {
            this.ifLinks.delete(l.linkId);
            this.thenLinks.delete(l.linkId);
        });

        const stillReferenced = new Set();
        for (const lid of [...this.ifLinks, ...this.thenLinks]) {
            const l = this._graphLinks.find(x => x.linkId === lid);
            if (l) {
                stillReferenced.add(typeof l.source === 'object' ? l.source.id : l.source);
                stillReferenced.add(typeof l.target === 'object' ? l.target.id : l.target);
            }
        }
        if (!stillReferenced.has(nodeId) && !this.ifNodes.has(nodeId) && !this.thenNodes.has(nodeId)) {
            this.nodeVars.delete(nodeId);
        }
    },

    _removeLink(linkId) {
        this.ifLinks.delete(linkId);
        this.thenLinks.delete(linkId);

        const link = this._graphLinks.find(l => l.linkId === linkId);
        if (!link) return;

        const srcId = typeof link.source === 'object' ? link.source.id : link.source;
        const tgtId = typeof link.target === 'object' ? link.target.id : link.target;

        [srcId, tgtId].forEach(nid => {
            const hasOtherLinks = this._graphLinks.some(l => {
                if (l.linkId === linkId) return false;
                const s = typeof l.source === 'object' ? l.source.id : l.source;
                const t = typeof l.target === 'object' ? l.target.id : l.target;
                return (s === nid || t === nid) && (this.ifLinks.has(l.linkId) || this.thenLinks.has(l.linkId));
            });
            if (!hasOtherLinks && !this.ifNodes.has(nid) && !this.thenNodes.has(nid)) {
                this.nodeVars.delete(nid);
            }
        });
    },

    // ── Visual highlight application ─────────────────────

    _applyVisualSelection() {
        if (!this._svg) return;

        this._svg.selectAll('.map-node').each(function(d) {
            const el = d3.select(this);
            el.classed('if-then-node-if', IfThenModule.ifNodes.has(d.id));
            el.classed('if-then-node-then', IfThenModule.thenNodes.has(d.id));

            const varLabel = el.select('.if-then-var-label');
            const v = IfThenModule.nodeVars.get(d.id);
            varLabel.text(v || '');
        });

        this._svg.selectAll('[data-link-id]').each(function(d) {
            if (!d || !d.linkId) return;
            const el = d3.select(this);
            if (el.classed('if-then-link-hitarea')) return;
            el.classed('if-then-link-if', IfThenModule.ifLinks.has(d.linkId));
            el.classed('if-then-link-then', IfThenModule.thenLinks.has(d.linkId));
        });
    },

    // ── Rule pane update ─────────────────────────────────

    _updateRulePane() {
        const atoms = this._buildAtomsFromSelection();
        const condAtoms = this._conditionAtoms();
        // Attribute conditions are part of the antecedent (IF).
        const ifAtoms = atoms.ifAtoms.concat(condAtoms);
        const thenAtoms = atoms.thenAtoms;

        // Render the editable condition / set-attribute rows (separate from the
        // auto-derived class/relationship badges).
        this._renderConditions();
        this._renderAssignments();
        const assignAtoms = this._assignmentAtoms();

        // IF section — badges show class/relationship atoms only; attribute
        // conditions are listed in their own editable rows below.
        const ifBadgeAtoms = atoms.ifAtoms;
        const ifContainer = document.getElementById('ifThenIfAtoms');
        const ifEmpty = document.getElementById('ifThenIfEmpty');
        const ifCount = document.getElementById('ifThenIfCount');
        if (ifContainer) {
            if (ifBadgeAtoms.length === 0) {
                ifContainer.innerHTML = '';
                if (ifEmpty) { ifEmpty.style.display = ''; ifContainer.appendChild(ifEmpty); }
            } else {
                let html = '';
                ifBadgeAtoms.forEach((a, i) => {
                    const display = a.kind === 'class'
                        ? `${this._esc(a.name)}(${this._esc(a.args[0])})`
                        : `${this._esc(a.name)}(${this._esc(a.args[0])}, ${this._esc(a.args[1])})`;
                    html += `<div class="if-then-atom-badge if-atom">` +
                        `<span class="if-then-atom-type">${a.kind === 'class' ? 'CLS' : 'REL'}</span>` +
                        `<span>${display}</span>` +
                        (this._readOnly ? '' : `<span class="if-then-atom-remove" onclick="IfThenModule._removeAtomByIndex('if',${i})" title="Remove"><i class="bi bi-x-lg"></i></span>`) +
                        `</div>`;
                });
                ifContainer.innerHTML = html;
            }
            if (ifCount) ifCount.textContent = ifAtoms.length;
        }

        // THEN section
        const thenContainer = document.getElementById('ifThenThenAtoms');
        const thenEmpty = document.getElementById('ifThenThenEmpty');
        const thenCount = document.getElementById('ifThenThenCount');
        if (thenContainer) {
            if (thenAtoms.length === 0) {
                thenContainer.innerHTML = '';
                if (thenEmpty) { thenEmpty.style.display = ''; thenContainer.appendChild(thenEmpty); }
            } else {
                let html = '';
                thenAtoms.forEach((a, i) => {
                    const display = a.kind === 'class'
                        ? `${this._esc(a.name)}(${this._esc(a.args[0])})`
                        : `${this._esc(a.name)}(${this._esc(a.args[0])}, ${this._esc(a.args[1])})`;
                    html += `<div class="if-then-atom-badge then-atom">` +
                        `<span class="if-then-atom-type">${a.kind === 'class' ? 'CLS' : 'REL'}</span>` +
                        `<span>${display}</span>` +
                        (this._readOnly ? '' : `<span class="if-then-atom-remove" onclick="IfThenModule._removeAtomByIndex('then',${i})" title="Remove"><i class="bi bi-x-lg"></i></span>`) +
                        `</div>`;
                });
                thenContainer.innerHTML = html;
            }
            if (thenCount) thenCount.textContent = thenAtoms.length + assignAtoms.length;
        }

        // Generated SHACL preview — built from the visual selection, or from
        // the preserved original body for advanced (non-representable) rules.
        const antStr = this._nonRepresentable
            ? this._origAntecedent
            : this._buildIfThenString(ifAtoms);
        const conStr = this._nonRepresentable
            ? this._origConsequent
            : this._buildIfThenString(thenAtoms.concat(assignAtoms));
        this._currentAntecedent = antStr;
        this._currentConsequent = conStr;
        this._refreshShaclPreview(antStr, conStr);
    },

    // Toggle the (collapsed-by-default) generated-SHACL code pane. Fetching is
    // skipped while hidden, so opening it triggers a fresh render.
    toggleShaclPreview() {
        const wrap = document.getElementById('ifThenPreviewWrap');
        const btn = document.getElementById('ifThenToggleShacl');
        if (!wrap) return;
        const show = wrap.classList.contains('d-none');
        wrap.classList.toggle('d-none', !show);
        if (btn) {
            btn.setAttribute('aria-expanded', show ? 'true' : 'false');
            btn.innerHTML = show
                ? '<i class="bi bi-code-slash me-1"></i>Hide SHACL code'
                : '<i class="bi bi-code-slash me-1"></i>Show SHACL code';
        }
        if (show) this._refreshShaclPreview(this._currentAntecedent, this._currentConsequent);
    },

    // ── Action (assert / retract) ────────────────────────

    _actionValue() {
        return document.getElementById('ifThenAction')?.value || 'assert';
    },

    _actionOf(rule) {
        return (rule && rule.action) || 'assert';
    },

    // Sync the action select and the retraction hint; a retraction previews
    // as its SPARQL Update, so refresh the preview when the action changes.
    _setActionUi(action) {
        const sel = document.getElementById('ifThenAction');
        if (sel) sel.value = action === 'retract' ? 'retract' : 'assert';
        document.getElementById('ifThenRetractNote')
            ?.classList.toggle('d-none', action !== 'retract');
    },

    _onActionChanged() {
        this._setActionUi(this._actionValue());
        this._refreshShaclPreview(this._currentAntecedent, this._currentConsequent);
    },

    // Fetch and render the generated SHACL-AF for the rule being built.
    // Read-only: transpilation is one-directional (no SHACL->rule parser).
    // No-ops while the code pane is collapsed (avoids needless fetches).
    _refreshShaclPreview(antecedent, consequent) {
        const wrap = document.getElementById('ifThenPreviewWrap');
        if (wrap && wrap.classList.contains('d-none')) return;
        const preview = document.getElementById('ifThenPreview');
        if (!preview) return;
        if (!antecedent && !consequent) {
            preview.innerHTML = '<span class="text-muted fst-italic">Select elements to build the rule</span>';
            return;
        }
        const token = (this._previewToken = (this._previewToken || 0) + 1);
        clearTimeout(this._previewTimer);
        this._previewTimer = setTimeout(async () => {
            try {
                const resp = await fetch('/ontology/shacl-rules/preview', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({
                        name: document.getElementById('ifThenRuleName')?.value || 'rule',
                        antecedent, consequent,
                        action: this._actionValue(),
                    }),
                });
                const data = await resp.json().catch(() => ({}));
                if (token !== this._previewToken) return;  // superseded
                if (data && data.success && data.turtle) {
                    preview.innerHTML = `<pre class="mb-0 if-then-shacl-preview">${this._esc(data.turtle)}</pre>`;
                } else {
                    preview.innerHTML = `${this._esc(antecedent)} <span class="if-then-arrow">&rarr;</span> ${this._esc(consequent)}`;
                }
            } catch (e) {
                if (token !== this._previewToken) return;
                preview.innerHTML = `${this._esc(antecedent)} <span class="if-then-arrow">&rarr;</span> ${this._esc(consequent)}`;
            }
        }, 250);
    },

    _buildAtomsFromSelection() {
        const ifAtoms = [];
        const thenAtoms = [];

        for (const nodeId of this.ifNodes) {
            const v = this.nodeVars.get(nodeId) || '?';
            ifAtoms.push({ kind: 'class', name: nodeId, args: [v] });
        }
        for (const linkId of this.ifLinks) {
            const link = this._graphLinks.find(l => l.linkId === linkId);
            if (!link) continue;
            const srcId = typeof link.source === 'object' ? link.source.id : link.source;
            const tgtId = typeof link.target === 'object' ? link.target.id : link.target;
            const sv = this.nodeVars.get(srcId) || '?';
            const tv = this.nodeVars.get(tgtId) || '?';
            ifAtoms.push({ kind: 'property', name: link.name, args: [sv, tv] });
        }

        for (const nodeId of this.thenNodes) {
            const v = this.nodeVars.get(nodeId) || '?';
            thenAtoms.push({ kind: 'class', name: nodeId, args: [v] });
        }
        for (const linkId of this.thenLinks) {
            const link = this._graphLinks.find(l => l.linkId === linkId);
            if (!link) continue;
            const srcId = typeof link.source === 'object' ? link.source.id : link.source;
            const tgtId = typeof link.target === 'object' ? link.target.id : link.target;
            const sv = this.nodeVars.get(srcId) || '?';
            const tv = this.nodeVars.get(tgtId) || '?';
            thenAtoms.push({ kind: 'property', name: link.name, args: [sv, tv] });
        }

        return { ifAtoms, thenAtoms };
    },

    _removeAtomByIndex(side, index) {
        const atoms = this._buildAtomsFromSelection();
        const list = side === 'if' ? atoms.ifAtoms : atoms.thenAtoms;
        if (index < 0 || index >= list.length) return;

        const atom = list[index];
        if (atom.kind === 'class') {
            const nodeId = atom.name;
            if (side === 'if') this._removeNode(nodeId); else { this.thenNodes.delete(nodeId); this._cleanupOrphanedVars(); }
        } else {
            const link = this._graphLinks.find(l => l.name === atom.name);
            if (link) {
                if (side === 'if') this._removeLink(link.linkId); else { this.thenLinks.delete(link.linkId); this._cleanupOrphanedVars(); }
            }
        }
        this._applyVisualSelection();
        this._updateRulePane();
    },

    _cleanupOrphanedVars() {
        const referenced = new Set();
        for (const nid of [...this.ifNodes, ...this.thenNodes]) referenced.add(nid);
        for (const lid of [...this.ifLinks, ...this.thenLinks]) {
            const l = this._graphLinks.find(x => x.linkId === lid);
            if (l) {
                referenced.add(typeof l.source === 'object' ? l.source.id : l.source);
                referenced.add(typeof l.target === 'object' ? l.target.id : l.target);
            }
        }
        for (const nid of this.nodeVars.keys()) {
            if (!referenced.has(nid)) this.nodeVars.delete(nid);
        }
    },

    // ── Attribute conditions ─────────────────────────────

    // Class plus its ancestors, tolerating the flattened parent casing some
    // saved ontologies carry (same leniency as the graph builder).
    _classChain(nodeId) {
        const byLower = new Map(
            (this._rawClasses || []).map(c => [String(c.name || c.uri || '').toLowerCase(), c])
        );
        const chain = [];
        const seen = new Set();
        let ref = nodeId;
        while (ref) {
            const key = String(ref).toLowerCase();
            if (seen.has(key)) break;
            seen.add(key);
            const cls = byLower.get(key);
            chain.push({ name: ref, cls });
            ref = cls ? cls.parent : null;
        }
        return chain;
    },

    // A virtual entity (mapped in another context) is read-only for a rule: its
    // attributes can be conditions, but a set-attribute action can never target it.
    _isVirtualClass(nodeId) {
        const key = String(nodeId || '').toLowerCase();
        return (this._rawClasses || []).some(c =>
            c.reference && String(c.name || c.uri || '').toLowerCase() === key);
    },

    // IF entities that may carry attribute conditions (virtual ones included).
    _attributeSubjects() {
        return [...this.ifNodes];
    },

    // IF entities that a set-attribute action may write to (local ones only).
    _assignmentSubjects() {
        return [...this.ifNodes].filter(id => !this._isVirtualClass(id));
    },

    // Empty-state hint when no IF entity can carry an attribute.
    _noAttributeSubjectHint(action) {
        if (!this.ifNodes.size) return `Select an IF entity to ${action}`;
        return action === 'set attributes'
            ? 'Only local entities can be written to: a rule never changes a virtual entity'
            : `Select an IF entity to ${action}`;
    },

    _dataPropsForClass(nodeId) {
        const names = new Set();
        const classNames = new Set((this._rawClasses || []).map(c => String(c.name || c.uri || '').toLowerCase()));
        // Inherited attributes are eligible too: an ontology may keep them on
        // the ancestor only instead of flattening them onto the child.
        this._classChain(nodeId).forEach(({ name, cls }) => {
            if (cls && Array.isArray(cls.dataProperties)) {
                cls.dataProperties.forEach(dp => { const n = dp.name || dp.localName; if (n) names.add(n); });
            }
            // Also surface global datatype properties whose domain is this class.
            (this._rawProperties || []).forEach(p => {
                if (String(p.domain || '').toLowerCase() !== String(name).toLowerCase()) return;
                const rng = String(p.range || '').toLowerCase();
                if (rng && classNames.has(rng)) return; // object property → not an attribute
                const n = p.name || p.localName;
                if (n) names.add(n);
            });
        });
        return [...names];
    },

    // Resolve allowed values (inline enumValues or referenced SKOS code list) for an attribute.
    _allowedValuesForAttr(nodeId, propName) {
        if (!nodeId || !propName) return [];
        const target = String(propName);
        let attrDef = null;
        for (const { name, cls } of this._classChain(nodeId)) {
            if (cls && Array.isArray(cls.dataProperties)) {
                const dp = cls.dataProperties.find(
                    p => (p.name || p.localName) === target && (p.codeListUri || (Array.isArray(p.enumValues) && p.enumValues.length))
                );
                if (dp) { attrDef = dp; break; }
            }
            const gp = (this._rawProperties || []).find(
                p => String(p.domain || '').toLowerCase() === String(name).toLowerCase()
                    && (p.name || p.localName) === target
                    && (p.codeListUri || (Array.isArray(p.enumValues) && p.enumValues.length))
            );
            if (gp) { attrDef = gp; break; }
        }
        if (!attrDef) return [];

        const seen = new Set();
        const out = [];
        if (attrDef.codeListUri) {
            const lists = (Array.isArray(this._rawCodeLists) && this._rawCodeLists.length)
                ? this._rawCodeLists
                : (typeof CodeLists !== 'undefined' ? CodeLists.cached() : []);
            const list = lists.find(entry => entry.uri === attrDef.codeListUri);
            const key = attrDef.codeListValueField === 'label' ? 'label' : 'notation';
            (list?.concepts || []).forEach(concept => {
                const value = String(concept[key] ?? '').trim();
                if (!value || seen.has(value)) return;
                seen.add(value);
                const label = String(concept.label ?? '').trim();
                out.push({ value, label: label && label !== value ? label : '' });
            });
            return out;
        }
        (attrDef.enumValues || []).forEach(item => {
            const entry = typeof item === 'string' ? { value: item } : (item || {});
            const value = String(entry.value ?? '').trim();
            if (!value || seen.has(value)) return;
            seen.add(value);
            const label = String(entry.label ?? '').trim();
            out.push({ value, label: label && label !== value ? label : '' });
        });
        return out;
    },

    _renderValueControl(allowed, currentValue, onchangeExpr, dis) {
        if (!allowed.length) {
            return `<input type="text" class="form-control form-control-sm" style="max-width:6rem" placeholder="value" value="${this._esc(currentValue)}"${dis} onchange="${onchangeExpr}">`;
        }
        const opts = ['<option value="">value\u2026</option>'];
        const hasCurrent = currentValue !== '' && currentValue != null;
        if (hasCurrent && !allowed.some(item => item.value === String(currentValue))) {
            opts.push(`<option value="${this._esc(currentValue)}" selected>${this._esc(currentValue)} (not in list)</option>`);
        }
        allowed.forEach(item => {
            const sel = String(currentValue) === item.value ? ' selected' : '';
            const text = item.label ? `${item.value} (${item.label})` : item.value;
            opts.push(`<option value="${this._esc(item.value)}"${sel}>${this._esc(text)}</option>`);
        });
        return `<select class="form-select form-select-sm" style="max-width:8rem"${dis} onchange="${onchangeExpr}">${opts.join('')}</select>`;
    },

    _formatLiteral(value) {
        const s = String(value == null ? '' : value).trim();
        if (/^-?\d+(\.\d+)?$/.test(s)) return s;
        if (s === 'true' || s === 'false') return s;
        return '"' + s.replace(/"/g, '\\"') + '"';
    },

    _parseLiteral(token) {
        let t = String(token == null ? '' : token).trim();
        if ((t.startsWith('"') && t.endsWith('"')) || (t.startsWith("'") && t.endsWith("'"))) {
            t = t.slice(1, -1);
        }
        return t.replace(/\\"/g, '"');
    },

    // Build the data-property + builtin atom pairs for every complete condition.
    _conditionAtoms() {
        const atoms = [];
        const used = new Set(this.nodeVars.values());
        (this.conditions || []).forEach(c => {
            const subjVar = this.nodeVars.get(c.subjectNodeId);
            if (!subjVar || !this.ifNodes.has(c.subjectNodeId)) return;
            if (!c.property || !c.op || c.value === '' || c.value == null) return;
            let base = '?' + String(c.property).replace(/[^A-Za-z0-9]/g, '');
            if (base === '?') base = '?val';
            let v = base, k = 1;
            while (used.has(v)) { v = base + k; k++; }
            used.add(v);
            atoms.push({ kind: 'data', name: c.property, args: [subjVar, v] });
            atoms.push({ kind: 'builtin', name: 'builtin:' + c.op, args: [v, this._formatLiteral(c.value)] });
        });
        return atoms;
    },

    addConditionRow() {
        if (this._readOnly) return;
        // Default to the first IF entity exposing attributes, but fall back to
        // any IF entity so the row is never left without a subject.
        const ifIds = this._attributeSubjects();
        const subject = ifIds.find(id => this._dataPropsForClass(id).length) || ifIds[0] || '';
        this.conditions.push({ subjectNodeId: subject, property: '', op: 'greaterThanOrEqual', value: '' });
        this._updateRulePane();
    },

    _removeCondition(index) {
        if (index < 0 || index >= this.conditions.length) return;
        this.conditions.splice(index, 1);
        this._updateRulePane();
    },

    _onConditionChange(index, field, value) {
        const c = this.conditions[index];
        if (!c) return;
        if (field === 'subject') { c.subjectNodeId = value; c.property = ''; c.value = ''; }
        else if (field === 'property') {
            c.property = value;
            const allowed = this._allowedValuesForAttr(c.subjectNodeId, value);
            if (allowed.length) {
                if (c.op !== 'equal' && c.op !== 'notEqual') c.op = 'equal';
                if (c.value && !allowed.some(item => item.value === String(c.value))) c.value = '';
            }
        }
        else if (field === 'op') c.op = value;
        else if (field === 'value') c.value = value;
        this._updateRulePane();
    },

    _renderConditions() {
        const wrap = document.getElementById('ifThenConditions');
        if (!wrap) return;
        const ro = this._readOnly;
        // Every IF entity is a legal condition subject, so the dropdown mirrors
        // the graph selection instead of silently dropping entities whose
        // attributes cannot be resolved. Virtual entities are the only exception.
        const entIds = this._attributeSubjects();

        if (!this.conditions.length) {
            wrap.innerHTML = entIds.length
                ? '<div class="text-muted small fst-italic">No attribute conditions</div>'
                : `<div class="text-muted small fst-italic">${this._noAttributeSubjectHint('define conditions')}</div>`;
            return;
        }

        let html = '';
        this.conditions.forEach((c, i) => {
            const entOpts = ['<option value="">entity\u2026</option>'].concat(
                entIds.map(id => {
                    const v = this.nodeVars.get(id) || '';
                    const sel = id === c.subjectNodeId ? ' selected' : '';
                    return `<option value="${this._esc(id)}"${sel}>${this._esc(id)} (${this._esc(v)})</option>`;
                })
            ).join('');

            const props = this._dataPropsForClass(c.subjectNodeId);
            if (c.property && !props.includes(c.property)) props.unshift(c.property);
            const propPlaceholder = (c.subjectNodeId && !props.length) ? 'no attribute' : 'attribute\u2026';
            const propOpts = [`<option value="">${propPlaceholder}</option>`].concat(
                props.map(p => `<option value="${this._esc(p)}"${p === c.property ? ' selected' : ''}>${this._esc(p)}</option>`)
            ).join('');

            const allowed = this._allowedValuesForAttr(c.subjectNodeId, c.property);
            const builtins = allowed.length
                ? this.IF_THEN_BUILTINS.filter(b => b.op === 'equal' || b.op === 'notEqual')
                : this.IF_THEN_BUILTINS.slice();
            if (c.op && !builtins.some(b => b.op === c.op)) builtins.unshift({ op: c.op, label: c.op });
            const opOpts = builtins.map(b =>
                `<option value="${this._esc(b.op)}"${b.op === c.op ? ' selected' : ''}>${this._esc(b.label)}</option>`
            ).join('');

            const dis = ro ? ' disabled' : '';
            const valCtrl = this._renderValueControl(allowed, c.value, `IfThenModule._onConditionChange(${i},'value',this.value)`, dis);
            html +=
                `<div class="if-then-condition-row d-flex align-items-center gap-1 mb-1">` +
                `<select class="form-select form-select-sm"${dis} onchange="IfThenModule._onConditionChange(${i},'subject',this.value)">${entOpts}</select>` +
                `<select class="form-select form-select-sm"${dis} onchange="IfThenModule._onConditionChange(${i},'property',this.value)">${propOpts}</select>` +
                `<select class="form-select form-select-sm" style="max-width:5.5rem"${dis} onchange="IfThenModule._onConditionChange(${i},'op',this.value)">${opOpts}</select>` +
                valCtrl +
                (ro ? '' : `<button type="button" class="btn btn-sm btn-link text-danger p-0 px-1" onclick="IfThenModule._removeCondition(${i})" title="Remove"><i class="bi bi-x-lg"></i></button>`) +
                `</div>`;
        });
        wrap.innerHTML = html;
    },

    // ── THEN set-attribute actions ───────────────────────

    // Build the data-property assignment atoms, e.g. priority(?c, "high").
    // Subject must be an IF entity so it is bound in the generated SQL.
    _assignmentAtoms() {
        const atoms = [];
        (this.assignments || []).forEach(a => {
            const subjVar = this.nodeVars.get(a.subjectNodeId);
            if (!subjVar || !this.ifNodes.has(a.subjectNodeId)) return;
            if (!a.property || a.value === '' || a.value == null) return;
            atoms.push({ kind: 'data', name: a.property, args: [subjVar, this._formatLiteral(a.value)] });
        });
        return atoms;
    },

    addAssignmentRow() {
        if (this._readOnly) return;
        // Subject must be bound by the antecedent, and a virtual entity is never written to.
        const ifIds = this._assignmentSubjects();
        const subject = ifIds.find(id => this._dataPropsForClass(id).length) || ifIds[0] || '';
        this.assignments.push({ subjectNodeId: subject, property: '', value: '' });
        this._updateRulePane();
    },

    _removeAssignment(index) {
        if (index < 0 || index >= this.assignments.length) return;
        this.assignments.splice(index, 1);
        this._updateRulePane();
    },

    _onAssignmentChange(index, field, value) {
        const a = this.assignments[index];
        if (!a) return;
        if (field === 'subject') { a.subjectNodeId = value; a.property = ''; a.value = ''; }
        else if (field === 'property') {
            a.property = value;
            const allowed = this._allowedValuesForAttr(a.subjectNodeId, value);
            if (allowed.length && a.value && !allowed.some(item => item.value === String(a.value))) {
                a.value = '';
            }
        }
        else if (field === 'value') a.value = value;
        this._updateRulePane();
    },

    _renderAssignments() {
        const wrap = document.getElementById('ifThenAssignments');
        if (!wrap) return;
        const ro = this._readOnly;
        const entIds = this._assignmentSubjects();

        if (!this.assignments.length) {
            wrap.innerHTML = entIds.length
                ? '<div class="text-muted small fst-italic">No attribute actions</div>'
                : `<div class="text-muted small fst-italic">${this._noAttributeSubjectHint('set attributes')}</div>`;
            return;
        }

        let html = '';
        this.assignments.forEach((a, i) => {
            const entOpts = ['<option value="">entity\u2026</option>'].concat(
                entIds.map(id => {
                    const v = this.nodeVars.get(id) || '';
                    const sel = id === a.subjectNodeId ? ' selected' : '';
                    return `<option value="${this._esc(id)}"${sel}>${this._esc(id)} (${this._esc(v)})</option>`;
                })
            ).join('');

            const props = this._dataPropsForClass(a.subjectNodeId);
            if (a.property && !props.includes(a.property)) props.unshift(a.property);
            const propPlaceholder = (a.subjectNodeId && !props.length) ? 'no attribute' : 'attribute\u2026';
            const propOpts = [`<option value="">${propPlaceholder}</option>`].concat(
                props.map(p => `<option value="${this._esc(p)}"${p === a.property ? ' selected' : ''}>${this._esc(p)}</option>`)
            ).join('');

            const dis = ro ? ' disabled' : '';
            const allowed = this._allowedValuesForAttr(a.subjectNodeId, a.property);
            const valCtrl = this._renderValueControl(allowed, a.value, `IfThenModule._onAssignmentChange(${i},'value',this.value)`, dis);
            html +=
                `<div class="if-then-condition-row d-flex align-items-center gap-1 mb-1">` +
                `<select class="form-select form-select-sm"${dis} onchange="IfThenModule._onAssignmentChange(${i},'subject',this.value)">${entOpts}</select>` +
                `<select class="form-select form-select-sm"${dis} onchange="IfThenModule._onAssignmentChange(${i},'property',this.value)">${propOpts}</select>` +
                `<span class="small text-muted px-1">=</span>` +
                valCtrl +
                (ro ? '' : `<button type="button" class="btn btn-sm btn-link text-danger p-0 px-1" onclick="IfThenModule._removeAssignment(${i})" title="Remove"><i class="bi bi-x-lg"></i></button>`) +
                `</div>`;
        });
        wrap.innerHTML = html;
    },

    // ── IF-THEN string utilities ────────────────────────────

    _buildIfThenString(atoms) {
        return atoms.map(a => `${a.name}(${a.args.join(', ')})`).join(' \u2227 ');
    },

    _parseIfThenString(str) {
        if (!str) return [];
        const atoms = [];
        const re = new RegExp(this.ATOM_RE.source, 'g');
        let m;
        while ((m = re.exec(str)) !== null) {
            const name = m[1];
            const args = m[2].split(',').map(s => s.trim());
            atoms.push({ kind: args.length === 1 ? 'class' : 'property', name, args });
        }
        return atoms;
    },

    // Like _parseIfThenString but keeps the namespace prefix so IF-THEN builtins
    // (builtin:greaterThanOrEqual …) can be told apart from ontology atoms.
    _parseAtomsDetailed(str) {
        const out = [];
        if (!str) return out;
        const re = /(?:([A-Za-z_]\w*):)?([A-Za-z_][\w.]*)\s*\(([^)]*)\)/g;
        let m;
        while ((m = re.exec(str)) !== null) {
            out.push({
                prefix: m[1] || '',
                name: m[2],
                args: m[3].split(',').map(s => s.trim()).filter(Boolean),
            });
        }
        return out;
    },

    // ── Pre-fill from existing rule ──────────────────────

    _prefillFromRule(rule) {
        if (!rule) return;
        this._setActionUi(this._actionOf(rule));
        const antD = this._parseAtomsDetailed(rule.antecedent || '');
        const conD = this._parseAtomsDetailed(rule.consequent || '');

        // Preserve the original body so an advanced (non-representable) rule is
        // never dropped on save — the SHACL view is read-only.
        this._origAntecedent = rule.antecedent || '';
        this._origConsequent = rule.consequent || '';

        const varToNodeId = new Map();
        // Atoms the graph cannot represent (data-property atoms, IF-THEN builtins
        // like builtin:*, or derived classes not present in the ontology) are
        // counted here; if any exist the rule is not faithfully editable in
        // the visual graph, so we fall back to raw mode (keeps the full
        // IF/THEN — including derived consequents — visible and editable).
        let unmapped = 0;

        const processClassAtom = (atom, side) => {
            const nodeId = atom.name;
            const varName = atom.args[0];
            if (!this._graphNodes.find(n => n.id === nodeId)) { unmapped++; return; }
            if (side === 'if') this.ifNodes.add(nodeId); else this.thenNodes.add(nodeId);
            this.nodeVars.set(nodeId, varName);
            varToNodeId.set(varName, nodeId);
        };

        const processPropertyAtom = (atom, side) => {
            const link = this._graphLinks.find(l => l.name === atom.name && l.type === 'relationship');
            if (!link) { unmapped++; return; }

            const srcVar = atom.args[0];
            const tgtVar = atom.args[1];
            const srcId = typeof link.source === 'object' ? link.source.id : link.source;
            const tgtId = typeof link.target === 'object' ? link.target.id : link.target;

            if (side === 'if') this.ifLinks.add(link.linkId); else this.thenLinks.add(link.linkId);

            if (!this.nodeVars.has(srcId)) this.nodeVars.set(srcId, srcVar);
            if (!this.nodeVars.has(tgtId)) this.nodeVars.set(tgtId, tgtVar);

            if (!this.ifNodes.has(srcId) && !this.thenNodes.has(srcId)) {
                if (side === 'if') this.ifNodes.add(srcId); else this.thenNodes.add(srcId);
            }
            if (!this.ifNodes.has(tgtId) && !this.thenNodes.has(tgtId)) {
                if (side === 'if') this.ifNodes.add(tgtId); else this.thenNodes.add(tgtId);
            }

            varToNodeId.set(srcVar, srcId);
            varToNodeId.set(tgtVar, tgtId);
        };

        // ── Antecedent ──────────────────────────────────
        // 1) Class atoms first so their variables resolve before conditions.
        antD.filter(a => !a.prefix && a.args.length <= 1).forEach(a => processClassAtom(a, 'if'));

        // 2) Two-arg atoms: object-property → graph link; otherwise a candidate
        //    data-property atom feeding an attribute condition.
        const dataAtomByObjVar = new Map();
        antD.filter(a => !a.prefix && a.args.length === 2).forEach(a => {
            const link = this._graphLinks.find(l => l.name === a.name && l.type === 'relationship');
            if (link) processPropertyAtom(a, 'if');
            else dataAtomByObjVar.set(a.args[1], { subjVar: a.args[0], property: a.name });
        });

        // 3) Builtins (builtin:*) pair with a data atom to form a condition.
        const consumed = new Set();
        antD.filter(a => a.prefix).forEach(b => {
            if (b.args.length < 2) { unmapped++; return; }
            const objVar = b.args[0];
            const data = dataAtomByObjVar.get(objVar);
            const subjNode = data ? varToNodeId.get(data.subjVar) : null;
            if (!data || !subjNode) { unmapped++; return; }
            consumed.add(objVar);
            this.conditions.push({
                subjectNodeId: subjNode,
                property: data.property,
                op: b.name,
                value: this._parseLiteral(b.args[1]),
            });
        });

        // 4) A data atom not consumed by a builtin can't be shown visually.
        dataAtomByObjVar.forEach((d, objVar) => { if (!consumed.has(objVar)) unmapped++; });

        // ── Consequent ──────────────────────────────────
        conD.forEach(a => {
            if (a.prefix) { unmapped++; return; }
            if (a.args.length <= 1) { processClassAtom(a, 'then'); return; }
            const link = this._graphLinks.find(l => l.name === a.name && l.type === 'relationship');
            if (link) { processPropertyAtom(a, 'then'); return; }
            // Set-attribute action: property(?subj, "literal"). The object is a
            // literal (not a ?-variable) and the property is not a relationship.
            const objTok = a.args[1] || '';
            const subjId = varToNodeId.get(a.args[0]);
            if (objTok && !objTok.startsWith('?') && subjId) {
                this.assignments.push({
                    subjectNodeId: subjId,
                    property: a.name,
                    value: this._parseLiteral(objTok),
                });
                return;
            }
            unmapped++;
        });

        // If the visual graph cannot fully represent the rule (built-ins,
        // negation, derived classes), mark it non-representable: its original
        // body is kept verbatim and shown as read-only SHACL, so nothing
        // (notably the THEN clause) is silently dropped on save.
        this._nonRepresentable = unmapped > 0;
        const note = document.getElementById('ifThenAdvancedNote');
        if (note) note.classList.toggle('d-none', !this._nonRepresentable);

        this._applyVisualSelection();
        this._updateRulePane();
    },

    // ── Save & Delete ────────────────────────────────────

    async saveRule() {
        let antecedent, consequent;

        if (this._nonRepresentable) {
            // Advanced rule shown read-only: persist its original body verbatim.
            antecedent = (this._origAntecedent || '').trim();
            consequent = (this._origConsequent || '').trim();
        } else {
            const atoms = this._buildAtomsFromSelection();
            antecedent = this._buildIfThenString(atoms.ifAtoms.concat(this._conditionAtoms()));
            consequent = this._buildIfThenString(atoms.thenAtoms.concat(this._assignmentAtoms()));
        }

        const rule = {
            name: document.getElementById('ifThenRuleName').value.trim(),
            description: document.getElementById('ifThenRuleDescription').value.trim(),
            antecedent,
            consequent,
            action: this._actionValue(),
            enabled: true
        };
        if (this.editingIndex >= 0 && this.rules[this.editingIndex]) {
            rule.enabled = this.rules[this.editingIndex].enabled !== false;
        }

        if (!rule.name || !rule.antecedent || !rule.consequent) {
            if (typeof showNotification === 'function') {
                const message = rule.action === 'retract' && !rule.consequent
                    ? 'Remove needs a class, relationship or attribute under THEN: right-click one and choose "Add to THEN".'
                    : 'Rule name, IF conditions, and THEN conclusions are all required.';
                showNotification(message, 'warning');
            }
            return;
        }

        const previousName = this.editingIndex >= 0 ? (this.rules[this.editingIndex] || {}).name : null;
        try {
            const r = await fetch('/ontology/if-then/save', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ rule, index: this.editingIndex })
            });
            const d = await r.json();

            if (d.success) {
                bootstrap.Modal.getInstance(document.getElementById('ifThenGraphEditorModal'))?.hide();
                if (previousName && previousName !== rule.name) this._renameBusinessRuleRefs(previousName, rule.name);
                this.rules = d.rules || [];
                this.renderRulesList();
                if (typeof OntologyState !== 'undefined' && OntologyState.config) {
                    OntologyState.config.if_then_rules = this.rules;
                }
                if (typeof autoGenerateOwl === 'function') autoGenerateOwl();
                if (typeof BusinessRulesModule !== 'undefined') BusinessRulesModule._refreshAllBadges();
                document.dispatchEvent(new CustomEvent('ob:rules-saved', { detail: { key: 'if_then' } }));
            } else {
                if (typeof showNotification === 'function')
                    showNotification('Error saving rule: ' + d.message, 'error');
            }
        } catch (e) {
            if (typeof showNotification === 'function')
                showNotification('Error: ' + e.message, 'error');
        }
    },

    // Keep entity business-rule references (cls.business_rules) in step with
    // rule renames/deletions; the backend applies the same cascade.
    _renameBusinessRuleRefs(oldName, newName) {
        const classes = (typeof OntologyState !== 'undefined' && OntologyState.config && OntologyState.config.classes) || [];
        classes.forEach(c => (c.business_rules || []).forEach(ref => { if (ref.name === oldName) ref.name = newName; }));
    },

    _dropBusinessRuleRefs(name) {
        const classes = (typeof OntologyState !== 'undefined' && OntologyState.config && OntologyState.config.classes) || [];
        classes.forEach(c => {
            if (c.business_rules) c.business_rules = c.business_rules.filter(ref => ref.name !== name);
        });
    },

    async deleteRule(index) {
        const confirmed = await showConfirmDialog({
            title: 'Delete IF-THEN Rule',
            message: 'Are you sure you want to delete this IF-THEN rule?',
            confirmText: 'Delete',
            confirmClass: 'btn-danger',
            icon: 'trash'
        });
        if (!confirmed) return;

        const removedName = (this.rules[index] || {}).name;
        try {
            const r = await fetch('/ontology/if-then/delete', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ index })
            });
            const d = await r.json();

            if (d.success) {
                this.rules = d.rules || [];
                if (removedName && !this.rules.some(x => x.name === removedName)) this._dropBusinessRuleRefs(removedName);
                this.renderRulesList();
                if (typeof OntologyState !== 'undefined' && OntologyState.config) {
                    OntologyState.config.if_then_rules = this.rules;
                }
                if (typeof autoGenerateOwl === 'function') autoGenerateOwl();
                if (typeof BusinessRulesModule !== 'undefined') BusinessRulesModule._refreshAllBadges();
            } else {
                if (typeof showNotification === 'function')
                    showNotification('Error deleting rule: ' + d.message, 'error');
            }
        } catch (e) {
            if (typeof showNotification === 'function')
                showNotification('Error: ' + e.message, 'error');
        }
    },

    // ── SHACL rules text modal (view / export, read-only) ─

    openIfThenModal() {
        bootstrap.Modal.getOrCreateInstance(document.getElementById('brIfThenModal')).show();
        this.refreshIfThenText();
    },

    async refreshIfThenText() {
        try {
            const resp = await fetch('/ontology/shacl-rules/text', { credentials: 'same-origin' });
            const data = await resp.json();
            if (data.success) {
                const el = document.getElementById('brIfThenEditor');
                if (el) el.value = data.text || '';
            }
        } catch (e) {
            console.error('[SHACL] Rules text refresh error:', e);
        }
    },

    exportIfThen() {
        window.location.href = '/ontology/shacl-rules/export';
    },

    _esc(s) { return typeof escapeHtml === 'function' ? escapeHtml(s || '') : (s || ''); }
};

// ── Bootstrap wiring ─────────────────────────────────────

// Editor DOM bindings. Idempotent, so both the Ontology page (DOMContentLoaded)
// and the standalone path (RuleEditorLoader) can call it.
IfThenModule.bindEditorDom = function () {
    if (this._editorDomBound) return;
    this._editorDomBound = true;

    const modal = document.getElementById('ifThenGraphEditorModal');
    if (modal) {
        modal.addEventListener('hidden.bs.modal', function () {
            modal.querySelectorAll('input, textarea').forEach(el => { el.disabled = false; });
            document.getElementById('ifThenSaveBtn').classList.remove('d-none');
            IfThenModule._resetEditor();
            if (IfThenModule._simulation) { IfThenModule._simulation.stop(); IfThenModule._simulation = null; }
            IfThenModule._svg = null;
            IfThenModule._zoom = null;
        });
    }

    document.addEventListener('click', function (e) {
        const menu = document.getElementById('ifThenContextMenu');
        if (menu && !menu.classList.contains('d-none') && !menu.contains(e.target)) {
            IfThenModule._hideContextMenu();
        }
    });

    const ifThenSec = document.getElementById('if-then-section');
    if (ifThenSec) {
        ifThenSec.addEventListener('click', function (e) {
            const b = e.target.closest('[data-if-then-action]');
            if (!b || !ifThenSec.contains(b)) return;
            const act = b.getAttribute('data-if-then-action');
            if (act && typeof IfThenModule[act] === 'function') IfThenModule[act]();
        });
    }

    const ifThenAction = document.getElementById('ifThenAction');
    if (ifThenAction) {
        ifThenAction.addEventListener('change', () => IfThenModule._onActionChanged());
    }

    const ifThenCtx = document.getElementById('ifThenContextMenu');
    if (ifThenCtx) {
        ifThenCtx.addEventListener('click', function (e) {
            const item = e.target.closest('[data-if-then-ctx]');
            if (!item || !ifThenCtx.contains(item)) return;
            const k = item.getAttribute('data-if-then-ctx');
            if (k === 'if') IfThenModule.ctxAddToIf();
            else if (k === 'then') IfThenModule.ctxAddToThen();
            else if (k === 'remove') IfThenModule.ctxRemove();
        });
    }
};

// Standalone entry point for pages without the Ontology section
// (Graph → Inference, Simulation → Reasoning). Called by RuleEditorLoader.
IfThenModule.initStandalone = function () {
    this.bindEditorDom();
    return Promise.all([this.loadRules(), this.loadOntologyItems()]);
};

document.addEventListener('DOMContentLoaded', function () {
    if (document.getElementById('if-then-section')?.classList.contains('active')) {
        IfThenModule.init();
    }
    IfThenModule.bindEditorDom();
});
