/**
 * OntoBricks — semantic-entities.js
 * Semantic > Entity usage: the entities of every context.
 *
 * `EntityConstellation` computes positions (no DOM). Contexts sit on an outer
 * orbit and each entity is pulled towards the contexts that use it, so widely
 * used concepts end up in the centre.
 * `SemanticEntities` drives the page: constellation, matrix and details.
 */
window.EntityConstellation = {
    GOLDEN_ANGLE: Math.PI * (3 - Math.sqrt(5)),

    radius(entity) {
        return Math.min(28, 11 + 4 * (entity.contexts.length - 1));
    },

    /**
     * Rough width of the name drawn under a node (11px text, at most 18 characters
     * as the map shortens it). Used to keep neighbouring names apart.
     */
    labelWidth(entity) {
        return Math.min(Array.from(entity.label).length, 18) * 6.6 + 4;
    },

    /** Positions for `contexts` and `entities`; the canvas grows with the number of entities. */
    layout(contexts, entities) {
        const minScaleForHubs = contexts.length > 6
            ? Math.max(
                (contexts.length * 52) / (2 * Math.PI * 310),
                (contexts.length * 100) / (2 * Math.PI * 455),
            )
            : 1;
        const scale = Math.max(1, Math.sqrt(entities.length / 32), contexts.length / 22, minScaleForHubs);
        const width = Math.round(1100 * scale);
        const height = Math.round(700 * scale);
        const cx = width / 2;
        const cy = height / 2;
        const rx = width / 2 - 95;
        const ry = height / 2 - 40;
        const hubs = contexts.map((context, i) => {
            const angle = -Math.PI / 2 + (2 * Math.PI * i) / contexts.length;
            return { context, x: cx + rx * Math.cos(angle), y: cy + ry * Math.sin(angle) };
        });
        // Neighbours are closest at the top and bottom of the orbit: fit the boxes there.
        const spacing = contexts.length > 6 ? rx * Math.sin((2 * Math.PI) / contexts.length) : Infinity;
        const hubWidth = Math.min(150, Math.max(60, spacing * 0.85));
        const hubOf = new Map(hubs.map(hub => [hub.context.name, hub]));

        // Entities used by the same contexts start as one sunflower-shaped cluster.
        const clusters = new Map();
        const nodes = entities.map(entity => {
            const members = entity.contexts.map(name => hubOf.get(name)).filter(Boolean);
            const mean = axis => members.reduce((sum, hub) => sum + hub[axis], 0) / (members.length || 1);
            const pull = members.length > 1 ? 0.68 : 0.58;
            const signature = entity.contexts.join('\u0000');
            const rank = clusters.get(signature) || 0;
            clusters.set(signature, rank + 1);
            const spread = 32 * Math.sqrt(rank);
            const r = this.radius(entity);
            return {
                entity,
                r,
                // Footprint = circle + name: half width, and half height from the top of
                // the circle to the bottom of the name (r + 14), so centred 7px below the node.
                hw: Math.max(r, this.labelWidth(entity) / 2),
                h: r + 7,
                x: cx + (mean('x') - cx) * pull + spread * Math.cos(rank * this.GOLDEN_ANGLE),
                y: cy + (mean('y') - cy) * pull + spread * Math.sin(rank * this.GOLDEN_ANGLE),
            };
        });
        const innerRx = Math.max(80, rx - hubWidth / 2 - 42);
        const innerRy = Math.max(80, ry - 20 - 46);
        this._separate(nodes, hubs, hubWidth, cx, cy, innerRx, innerRy);
        return { width, height, cx, cy, rx, ry, hubWidth, hubs, nodes };
    },

    /**
     * Push overlapping footprints apart (circle + name) and keep them clear of every
     * context box. Each push goes along the axis where the two footprints overlap least.
     */
    _separate(nodes, hubs, hubWidth, cx, cy, rx, ry) {
        const gap = 10;
        const halfW = hubWidth / 2;
        const halfH = 20;
        for (let pass = 0; pass < 1000; pass++) {
            let moved = false;
            for (let i = 0; i < nodes.length; i++) {
                for (let j = i + 1; j < nodes.length; j++) {
                    const a = nodes[i];
                    const b = nodes[j];
                    const dx = b.x - a.x;
                    const dy = b.y - a.y;
                    const overX = a.hw + b.hw + gap - Math.abs(dx);
                    const overY = a.h + b.h + gap - Math.abs(dy);
                    if (overX <= 0 || overY <= 0) continue;
                    if (overX < overY) {
                        const push = overX / 2 * (dx >= 0 ? 1 : -1);
                        a.x -= push;
                        b.x += push;
                    } else {
                        const push = overY / 2 * (dy >= 0 ? 1 : -1);
                        a.y -= push;
                        b.y += push;
                    }
                    moved = true;
                }
            }
            nodes.forEach(node => {
                const reach = Math.hypot((node.x - cx) / rx, (node.y - cy) / ry);
                if (reach > 1) {
                    node.x = cx + (node.x - cx) / reach;
                    node.y = cy + (node.y - cy) / reach;
                    moved = true;
                }
                const padX = halfW + node.hw + 10;
                const padY = halfH + node.h + 10;
                hubs.forEach(hub => {
                    const dx = node.x - hub.x;
                    const dy = node.y - hub.y;
                    if (Math.abs(dx) < padX && Math.abs(dy) < padY) {
                        const overlapX = padX - Math.abs(dx);
                        const overlapY = padY - Math.abs(dy);
                        if (overlapX < overlapY) {
                            node.x += dx >= 0 ? overlapX : -overlapX;
                        } else {
                            node.y += dy >= 0 ? overlapY : -overlapY;
                        }
                        moved = true;
                    }
                });
            });
            if (!moved) break;
        }
    },
};

window.SemanticEntities = {
    KINDS: {
        shared: { label: 'Shared', icon: 'bi-share', hint: 'Its contexts are tied together by a link, a copy, a bridge or a common IRI.' },
        partial: { label: 'Partly shared', icon: 'bi-diagram-2', hint: 'Some contexts are tied together, others define it on their own.' },
        homonym: { label: 'Same name only', icon: 'bi-exclamation-triangle', hint: 'Each context defines it on its own, with nothing tying them together. Check that it means the same thing everywhere.' },
        unique: { label: 'One context', icon: 'bi-circle', hint: 'No other context has an entity with this name.' },
    },
    USAGES: {
        one_context: { label: 'One context', icon: 'bi-circle', hint: 'Defined only in this context.' },
        shared_iri: { label: 'Shared by IRI', icon: 'bi-circle-fill', hint: 'Own definition, shared with at least one other context (common IRI, or referenced by a virtual entity, copy or bridge).' },
        virtual: { label: 'Virtual entity', icon: 'bi-link-45deg', hint: 'Read from another context, nothing is stored here.' },
        bridge: { label: 'Bridge', icon: 'bi-signpost-split', hint: 'Own definition, with a bridge to an entity of another context.' },
        copied: { label: 'Copied', icon: 'bi-copy', hint: 'Imported from another context, then independent.' },
        full_duplicate: { label: 'Full duplicate', icon: 'bi-exclamation-diamond-fill', hint: 'Exact same name (case-insensitive) and exact same attributes, defined separately with nothing tying it to the others.' },
        simple_duplicate: { label: 'Simple duplicate', icon: 'bi-exclamation-triangle', hint: 'Exact same name (case-insensitive) but different attributes, defined separately with nothing tying it to the others.' },
    },
    VERSIONS: {
        published: 'Published version',
        latest: 'Latest version',
        all: 'All',
    },
    DENSE_FROM: 60,

    _data: null,
    _bound: false,
    _kind: '',
    _version: 'published',
    /** `{type: 'entity' | 'context', id}` or null. */
    _selected: null,

    init() {
        if (!this._bound) this._bind();
        if (!this._data) return this.load();
        return Promise.resolve();
    },

    async load() {
        this._show('loading');
        try {
            const resp = await fetch(`/semantic/entities?version=${encodeURIComponent(this._version)}`, { credentials: 'same-origin' });
            const data = await resp.json().catch(() => ({}));
            if (!resp.ok || data.success === false) {
                throw new Error(data.message || 'Could not load the entities');
            }
            this._data = data;
            this._selected = null;
            if (!data.entities.length) {
                this._show('empty', 'No entity yet in the contexts you can open');
                return;
            }
            this._show('body');
            this.render();
        } catch (err) {
            this._data = null;
            this._show('empty', 'The entities could not be loaded. Use Refresh to try again.');
            showNotification(err.message, 'error');
        }
    },

    render() {
        const entities = this._visible();
        const drawn = this._drawn(entities);
        const s = this._data.summary;
        this._el('semEntSummary').textContent =
            `${s.entities} entities in ${s.contexts} contexts: ${s.shared} shared, ${s.partial} partly shared, ${s.homonym} same name only, ${s.unique} in one context`;
        this._el('semEntMap').innerHTML = this.mapHtml(this._data.contexts, drawn);
        const left = entities.length - drawn.length;
        this._el('semEntMapNote').textContent = left
            ? `${left} entities used in one context are not drawn. Click a context to list them, or open the Matrix.` : '';
        this._el('semEntMatrix').innerHTML = this.matrixHtml(this._data.contexts, entities);
        this._paint();
    },

    select(type, id) {
        const same = this._selected && this._selected.type === type && this._selected.id === id;
        this._selected = same ? null : { type, id };
        this._paint();
    },

    // ---- markup (pure) --------------------------------------------------

    mapHtml(contexts, entities) {
        const map = EntityConstellation.layout(contexts, entities);
        const hubOf = new Map(map.hubs.map(hub => [hub.context.name, hub]));
        const at = value => value.toFixed(1);
        const half = map.hubWidth / 2;
        const halfH = 20;
        const links = map.nodes.flatMap(node => {
            const occOf = new Map(node.entity.occurrences.map(o => [o.context, o]));
            return node.entity.contexts.map(name => {
                const hub = hubOf.get(name);
                const usage = this._usage(node.entity, occOf.get(name));
                const dx = hub.x - node.x;
                const dy = hub.y - node.y;
                const dist = Math.hypot(dx, dy) || 1;
                const x1 = node.x + (dx / dist) * node.r;
                const y1 = node.y + (dy / dist) * node.r;
                const t = Math.min(
                    1,
                    Math.abs(dx) > 1e-6 ? half / Math.abs(dx) : Infinity,
                    Math.abs(dy) > 1e-6 ? halfH / Math.abs(dy) : Infinity
                );
                const x2 = hub.x - dx * t;
                const y2 = hub.y - dy * t;
                return `<line class="sem-ent-link is-${node.entity.kind} usage-${usage}" data-entity="${escapeHtml(node.entity.key)}" data-context="${escapeHtml(name)}"
                    x1="${at(x1)}" y1="${at(y1)}" x2="${at(x2)}" y2="${at(y2)}"></line>`;
            });
        });
        const hubs = map.hubs.map(({ context, x, y }) => {
            const current = context.name === this._data?.current_context;
            const meta = context.version_count > 1
                ? `${context.entity_count} entities · ${context.version_count}v`
                : `${context.entity_count} entities`;
            const title = context.version_count > 1
                ? `${context.name}: ${context.entity_count} entities (${context.version_count} versions)`
                : `${context.name}: ${context.entity_count} entities`;
            return `<g class="sem-ent-hub${current ? ' is-current' : ''}" role="button" tabindex="0" data-context="${escapeHtml(context.name)}"
                aria-label="Context ${escapeHtml(context.name)}, ${context.entity_count} entities">
                <title>${escapeHtml(title)}</title>
                <rect x="${at(x - half)}" y="${at(y - 20)}" width="${at(map.hubWidth)}" height="40" rx="4"></rect>
                <text x="${at(x)}" y="${at(y - 2)}">${escapeHtml(this._short(context.name, Math.floor(map.hubWidth / 7.8)))}</text>
                <text class="sem-ent-hub-meta" x="${at(x)}" y="${at(y + 13)}">${escapeHtml(meta)}</text>
            </g>`;
        });
        const nodes = map.nodes.map(({ entity, x, y, r }) => `<g class="sem-ent-node is-${entity.kind}" role="button" tabindex="0" data-entity="${escapeHtml(entity.key)}"
                aria-label="${escapeHtml(entity.label)}, ${this.KINDS[entity.kind].label}, used in ${escapeHtml(entity.contexts.join(', '))}">
                <title>${escapeHtml(entity.label)}: ${escapeHtml(entity.contexts.join(', '))}</title>
                <circle cx="${at(x)}" cy="${at(y)}" r="${r}"></circle>
                <text x="${at(x)}" y="${at(y)}" font-size="${r}">${escapeHtml(entity.emoji)}</text>
                <text class="sem-ent-name" x="${at(x)}" y="${at(y + r + 11)}">${escapeHtml(this._short(entity.label, 18))}</text>
            </g>`);
        return `<svg viewBox="0 0 ${map.width} ${map.height}" role="group" aria-label="Entities placed between the contexts that use them">
            <ellipse class="sem-ent-orbit" cx="${map.cx}" cy="${map.cy}" rx="${map.rx}" ry="${map.ry}"></ellipse>
            ${links.join('')}${hubs.join('')}${nodes.join('')}
        </svg>`;
    },

    matrixHtml(contexts, entities) {
        const cell = (entity, context) => {
            const matching = entity.occurrences.filter(o => o.context === context.name);
            if (!matching.length) return '<td data-sort=""></td>';
            const usages = [...new Set(matching.map(o => this._usage(entity, o)))];
            const label = usages.map(u => this.USAGES[u].label).join(', ');
            const versions = matching.length > 1
                ? ` (${matching.map(o => `v${o.version || '?'}`).join(', ')})` : '';
            const icons = usages.map(u => `<i class="bi ${this.USAGES[u].icon} sem-ent-usage is-${u}" aria-hidden="true"></i>`).join(' ');
            return `<td data-sort="${label}" title="${escapeHtml(label + versions)}">${icons}<span class="visually-hidden">${label}</span></td>`;
        };
        const rows = entities.map(entity => {
            const kind = this.KINDS[entity.kind];
            return `<tr>
                <td data-sort="${escapeHtml(entity.label)}"><button type="button" class="sem-ent-open" data-entity="${escapeHtml(entity.key)}">${escapeHtml(entity.emoji)} ${escapeHtml(entity.label)}</button></td>
                <td><i class="bi ${kind.icon} me-1" aria-hidden="true"></i>${kind.label}</td>
                <td>${entity.contexts.length}</td>
                ${contexts.map(context => cell(entity, context)).join('')}
            </tr>`;
        });
        return `<table class="table table-hover align-middle ob-runs-table ob-runs-table--sticky" data-ob-sortable>
            <thead><tr><th>Entity</th><th>Type</th><th>Contexts</th>${contexts.map(c => `<th>${escapeHtml(c.name)}</th>`).join('')}</tr></thead>
            <tbody>${rows.join('')}</tbody>
        </table>`;
    },

    entityHtml(entity) {
        const kind = this.KINDS[entity.kind];
        const contextOf = new Map(this._data.contexts.map(c => [c.name, c]));
        const contextBlockHtml = (contextName, occs) => {
            const context = contextOf.get(contextName) || {};
            const occ = occs[0];
            const versionBadge = occs.length > 1
                ? occs.map(o => `v${escapeHtml(o.version || '?')} ${escapeHtml(String(o.status || '').toLowerCase())}`).join(', ')
                : `v${escapeHtml(occ.version || context.version || '?')} ${escapeHtml(String(occ.status || context.status || '').toLowerCase())}`;
            const from = occ.origin
                ? `From ${escapeHtml(occ.origin.context)}${occ.origin.version ? ` v${escapeHtml(occ.origin.version)}` : ''}`
                : (occ.role === 'defined' ? '' : 'From a context that is not available');
            const bridges = occ.bridges.map(b => `<div><i class="bi bi-signpost-split me-1" aria-hidden="true"></i>Bridge to ${escapeHtml(b.entity)} in ${escapeHtml(b.context)}</div>`).join('');
            const open = contextName === this._data.current_context
                ? '<a href="/ontology/?section=semantic">Open in Ontology</a>' : '';
            return `<div class="sem-ent-occurrence small">
                <div class="d-flex justify-content-between gap-2">
                    <strong>${escapeHtml(contextName)}</strong>
                    <span class="text-muted">${versionBadge}</span>
                </div>
                ${from ? `<div>${from}</div>` : ''}
                ${occ.parent ? `<div class="text-muted">Inherits from ${escapeHtml(occ.parent)}</div>` : ''}
                ${bridges}
                <div class="text-muted sem-ent-uri">${escapeHtml(occ.uri)}</div>
                ${open}
            </div>`;
        };
        const occurrences = Object.entries(this.USAGES).map(([key, usage]) => {
            const found = entity.occurrences.filter(occ => this._usage(entity, occ) === key);
            if (!found.length) return '';
            const byContext = new Map();
            found.forEach(occ => {
                if (!byContext.has(occ.context)) byContext.set(occ.context, []);
                byContext.get(occ.context).push(occ);
            });
            return `<section class="sem-ent-group">
                <h6 class="sem-ent-usage is-${key} mb-0"><i class="bi ${usage.icon} me-1" aria-hidden="true"></i>${usage.label} (${byContext.size})</h6>
                <p class="small text-muted mb-1">${usage.hint}</p>
                ${[...byContext.entries()].map(([name, occs]) => contextBlockHtml(name, occs)).join('')}
            </section>`;
        }).join('');

        // A virtual entity usually stores no attribute (its source has them): compare it only when it does.
        const compared = entity.contexts.filter(name =>
            entity.occurrences.some(o => o.context === name && o.role !== 'linked')
            || entity.attributes.some(a => a.contexts.includes(name)));
        const attributeHtml = attribute => {
            const everywhere = attribute.contexts.length === compared.length;
            const names = everywhere ? '' : attribute.contexts.map(name =>
                `<span class="sem-ent-chip">${escapeHtml(name)}</span>`).join('');
            return `<div class="sem-ent-attribute small">
                <div class="d-flex justify-content-between gap-2">
                    <strong>${escapeHtml(attribute.name)}</strong>
                    ${everywhere || compared.length < 2 ? '' : `<span class="text-muted text-nowrap">${attribute.contexts.length} of ${compared.length} contexts</span>`}
                </div>
                ${names ? `<div class="sem-ent-chips">${names}</div>` : ''}
            </div>`;
        };
        const attributeGroup = (title, found) => (found.length
            ? `<section class="sem-ent-group"><h6 class="mb-1">${title} (${found.length})</h6>${found.map(attributeHtml).join('')}</section>` : '');
        const attributes = compared.length < 2
            ? entity.attributes.map(attributeHtml).join('')
            : attributeGroup('In every context', entity.attributes.filter(a => a.contexts.length === compared.length))
                + attributeGroup('In several contexts', entity.attributes.filter(a => a.contexts.length > 1 && a.contexts.length < compared.length))
                + attributeGroup('In one context', entity.attributes.filter(a => a.contexts.length === 1));
        return `<ul class="nav nav-tabs ob-tabs ob-tabs--compact sem-ent-detail-tabs" id="semEntDetailTabs" role="tablist">
                <li class="nav-item" role="presentation">
                    <button class="nav-link active" id="sem-ent-tab-def" data-bs-toggle="tab" data-bs-target="#sem-ent-pane-def"
                            type="button" role="tab" aria-controls="sem-ent-pane-def" aria-selected="true">
                        <i class="bi bi-info-circle me-1"></i>Definition
                    </button>
                </li>
                <li class="nav-item" role="presentation">
                    <button class="nav-link" id="sem-ent-tab-ctx" data-bs-toggle="tab" data-bs-target="#sem-ent-pane-ctx"
                            type="button" role="tab" aria-controls="sem-ent-pane-ctx" aria-selected="false">
                        <i class="bi bi-boxes me-1"></i>Contexts (${entity.contexts.length})
                    </button>
                </li>
                <li class="nav-item" role="presentation">
                    <button class="nav-link" id="sem-ent-tab-attr" data-bs-toggle="tab" data-bs-target="#sem-ent-pane-attr"
                            type="button" role="tab" aria-controls="sem-ent-pane-attr" aria-selected="false">
                        <i class="bi bi-list-ul me-1"></i>Attributes (${entity.attributes.length})
                    </button>
                </li>
            </ul>
            <div class="tab-content">
                <div class="tab-pane fade show active" id="sem-ent-pane-def" role="tabpanel" aria-labelledby="sem-ent-tab-def">
                    <p class="small mb-2"><i class="bi ${kind.icon} me-1" aria-hidden="true"></i><strong>${kind.label}.</strong> ${kind.hint}</p>
                    ${entity.description ? `<p class="small text-muted mb-2">${escapeHtml(entity.description)}</p>` : ''}
                    ${this._definitionsHtml(entity)}
                </div>
                <div class="tab-pane fade" id="sem-ent-pane-ctx" role="tabpanel" aria-labelledby="sem-ent-tab-ctx">
                    ${occurrences}
                </div>
                <div class="tab-pane fade" id="sem-ent-pane-attr" role="tabpanel" aria-labelledby="sem-ent-tab-attr">
                    ${attributes || '<p class="small text-muted mb-0">No attribute</p>'}
                </div>
            </div>`;
    },

    /** Which contexts share a definition; nothing to add when they all do, or none does. */
    _definitionsHtml(entity) {
        if (entity.kind !== 'partial') return '';
        const tied = entity.definitions.filter(names => names.length > 1);
        return `<h6>Definitions (${entity.definitions.length})</h6>
            ${tied.map(names => `<div class="small"><i class="bi bi-share me-1" aria-hidden="true"></i>Same in ${escapeHtml(names.join(', '))}</div>`).join('')}
            <div class="small text-muted">${entity.definitions.length - tied.length} on their own</div>`;
    },

    contextHtml(name) {
        const context = this._data.contexts.find(c => c.name === name);
        const entities = this._data.entities.filter(e => e.contexts.includes(name));
        const group = kind => {
            const found = entities.filter(e => e.kind === kind);
            if (!found.length) return '';
            return `<h6><i class="bi ${this.KINDS[kind].icon} me-1" aria-hidden="true"></i>${this.KINDS[kind].label} (${found.length})</h6>${found.map(e =>
                `<div><button type="button" class="sem-ent-open small" data-entity="${escapeHtml(e.key)}">${escapeHtml(e.emoji)} ${escapeHtml(e.label)}</button></div>`).join('')}`;
        };
        const versionSummary = context.versions && context.versions.length > 1
            ? context.versions.map(v => `v${escapeHtml(v.version || '?')} ${escapeHtml(String(v.status || '').toLowerCase())}`).join(', ')
            : `v${escapeHtml(context.version || '?')} ${escapeHtml(String(context.status || '').toLowerCase())}`;
        return `<p class="small text-muted mb-0">${versionSummary}, ${context.entity_count} entities</p>
            ${['shared', 'partial', 'homonym', 'unique'].map(group).join('')}`;
    },

    /** Classify how one context uses an entity: virtual, copied, bridge, shared_iri, full_duplicate, simple_duplicate or one_context. */
    _usage(entity, occ) {
        if (!occ) return 'one_context';
        if (occ.role === 'linked') return 'virtual';
        if (occ.role === 'copied') return 'copied';
        if (occ.bridges && occ.bridges.length) return 'bridge';
        if (entity.contexts.length > 1) {
            const defs = entity.definitions || [];
            const tied = defs.some(group => group.length > 1 && group.includes(occ.context));
            if (tied) return 'shared_iri';
            const norm = value => String(value || '').trim().toLowerCase();
            const occName = norm(occ.name || entity.name);
            const sameName = entity.occurrences.filter(
                other => other !== occ && other.context !== occ.context && norm(other.name || entity.name) === occName
            );
            if (sameName.length) {
                const attrSig = attrs => [...new Set(attrs || [])].sort().join('\u0000');
                const ownSig = attrSig(occ.attributes);
                return sameName.some(other => attrSig(other.attributes) === ownSig)
                    ? 'full_duplicate'
                    : 'simple_duplicate';
            }
        }
        return 'one_context';
    },

    // ---- state ----------------------------------------------------------

    _visible() {
        return this._data.entities.filter(e => !this._kind || e.kind === this._kind);
    },

    /** Entities worth a dot: on a large registry, those used in one context stay with their context. */
    _drawn(entities) {
        return entities.length > this.DENSE_FROM ? entities.filter(e => e.contexts.length > 1) : entities;
    },

    /** Whether the search and the selection keep this entity in the light. */
    _isLit(entity) {
        const query = this._el('semEntSearch').value.trim().toLowerCase();
        if (query && !`${entity.label} ${entity.name}`.toLowerCase().includes(query)) return false;
        const selected = this._selected;
        if (!selected) return true;
        return selected.type === 'context' ? entity.contexts.includes(selected.id) : entity.key === selected.id;
    },

    /** Reflect the search and the selection on the map and in the details, without a new layout. */
    _paint() {
        const selected = this._selected;
        const lit = new Map(this._visible().map(e => [e.key, this._isLit(e)]));
        const entity = selected?.type === 'entity' ? this._data.entities.find(e => e.key === selected.id) : null;
        const map = this._el('semEntMap');
        map.querySelectorAll('.sem-ent-node').forEach(node => {
            const on = selected?.type === 'entity' && selected.id === node.dataset.entity;
            node.classList.toggle('is-dim', !lit.get(node.dataset.entity));
            node.classList.toggle('is-selected', on);
            node.setAttribute('aria-pressed', String(on));
        });
        map.querySelectorAll('.sem-ent-hub').forEach(hub => {
            const on = selected?.type === 'context' && selected.id === hub.dataset.context;
            hub.classList.toggle('is-dim', !!entity && !entity.contexts.includes(hub.dataset.context));
            hub.classList.toggle('is-selected', on);
            hub.setAttribute('aria-pressed', String(on));
        });
        map.querySelectorAll('.sem-ent-link').forEach(link => {
            const visible = lit.get(link.dataset.entity);
            const own = selected?.type !== 'context' || link.dataset.context === selected.id;
            const on = !!selected && visible && own;
            link.classList.toggle('is-on', on);
            link.classList.toggle('is-dim', !on);
        });

        let title = 'Select Item';
        let html = `<div class="text-center text-muted py-5"><i class="bi bi-cursor fs-1" aria-hidden="true"></i>
            <p class="small mt-2 mb-0">Click an entity to compare its definitions, or a context to see what it shares</p></div>`;
        if (entity) {
            title = `${escapeHtml(entity.emoji)} ${escapeHtml(entity.label)}`;
            html = this.entityHtml(entity);
        } else if (selected) {
            title = `<i class="bi bi-box me-1" aria-hidden="true"></i>${escapeHtml(selected.id)}`;
            html = this.contextHtml(selected.id);
        }
        this._el('semEntDetailTitle').innerHTML = title;
        this._el('semEntDetailBody').innerHTML = html;
    },

    _bind() {
        this._bound = true;
        this._el('semEntRefresh').addEventListener('click', () => this.load());
        this._el('semEntSearch').addEventListener('input', () => { if (this._data) this._paint(); });
        this._el('semEntKindMenu').addEventListener('click', event => {
            const item = event.target.closest('[data-value]');
            if (item) this._setKind(item);
        });
        const versionMenu = this._el('semEntVersionMenu');
        if (versionMenu) {
            versionMenu.addEventListener('click', event => {
                const item = event.target.closest('[data-value]');
                if (item) this._setVersion(item);
            });
        }
        const body = this._el('semEntBody');
        const activate = event => {
            const target = event.target.closest('.sem-ent-node, .sem-ent-hub, .sem-ent-open');
            if (!target) return false;
            if (target.dataset.entity) this.select('entity', target.dataset.entity);
            else this.select('context', target.dataset.context);
            return true;
        };
        body.addEventListener('click', activate);
        // SVG groups are not native buttons: give them the keys of one.
        this._el('semEntMap').addEventListener('keydown', event => {
            if ((event.key === 'Enter' || event.key === ' ') && activate(event)) event.preventDefault();
        });
        // The tabs share one scroller: start each tab at its top.
        this._el('semEntDetail').addEventListener('shown.bs.tab', () => { this._el('semEntDetailBody').scrollTop = 0; });
        this._setupResize();
    },

    _setupResize() {
        const handle = this._el('semEntResizeHandle');
        const panel = this._el('semEntDetail');
        const body = this._el('semEntBody');
        if (!handle || !panel || !body) return;
        let resizing = false;
        handle.addEventListener('mousedown', e => {
            resizing = true;
            handle.classList.add('active');
            document.body.style.cursor = 'col-resize';
            document.body.style.userSelect = 'none';
            e.preventDefault();
        });
        document.addEventListener('mousemove', e => {
            if (!resizing) return;
            const rect = body.getBoundingClientRect();
            const width = Math.max(200, Math.min(900, rect.right - e.clientX));
            panel.style.width = `${width}px`;
        });
        document.addEventListener('mouseup', () => {
            if (!resizing) return;
            resizing = false;
            handle.classList.remove('active');
            document.body.style.cursor = '';
            document.body.style.userSelect = '';
        });
    },

    _setKind(item) {
        this._kind = item.dataset.value;
        const button = this._el('semEntKind');
        button.classList.toggle('is-active', !!this._kind);
        button.querySelector('.ob-filter-value').textContent = this._kind ? `: ${this.KINDS[this._kind].label}` : '';
        this._el('semEntKindMenu').querySelectorAll('[data-value]').forEach(other =>
            other.classList.toggle('active', other === item));
        this._selected = null;
        if (this._data && this._data.entities.length) this.render();
    },

    _setVersion(item) {
        const next = item.dataset.value || 'published';
        if (next === this._version) return;
        this._version = next;
        const button = this._el('semEntVersion');
        button.querySelector('.ob-filter-value').textContent = `: ${this.VERSIONS[next] || next}`;
        this._el('semEntVersionMenu').querySelectorAll('[data-value]').forEach(other =>
            other.classList.toggle('active', other === item));
        this.load();
    },

    _show(state, text) {
        this._el('semEntLoading').hidden = state !== 'loading';
        this._el('semEntBody').hidden = state !== 'body';
        this._el('semEntEmpty').hidden = state !== 'empty';
        if (state !== 'body') this._el('semEntSummary').textContent = '';
        if (text) this._el('semEntEmptyText').textContent = text;
    },

    _short(text, max) {
        const chars = Array.from(String(text));
        return chars.length > max ? chars.slice(0, max - 1).join('') + '…' : chars.join('');
    },

    _el(id) {
        return document.getElementById(id);
    },
};
