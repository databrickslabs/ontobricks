/**
 * OntoBricks — semantic-entities.js
 * Semantic > Entities: the entities of every context.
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

    /** Positions for `contexts` and `entities`; the canvas grows with the number of entities. */
    layout(contexts, entities) {
        const scale = Math.max(1, Math.sqrt(entities.length / 50), contexts.length / 26);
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
        const hubWidth = Math.min(150, spacing * 0.85);
        const hubOf = new Map(hubs.map(hub => [hub.context.name, hub]));

        // Entities used by the same contexts start as one sunflower-shaped cluster.
        const clusters = new Map();
        const nodes = entities.map(entity => {
            const members = entity.contexts.map(name => hubOf.get(name)).filter(Boolean);
            const mean = axis => members.reduce((sum, hub) => sum + hub[axis], 0) / (members.length || 1);
            const pull = members.length > 1 ? 0.75 : 0.66;
            const signature = entity.contexts.join('\u0000');
            const rank = clusters.get(signature) || 0;
            clusters.set(signature, rank + 1);
            const spread = 26 * Math.sqrt(rank);
            return {
                entity,
                r: this.radius(entity),
                x: cx + (mean('x') - cx) * pull + spread * Math.cos(rank * this.GOLDEN_ANGLE),
                y: cy + (mean('y') - cy) * pull + spread * Math.sin(rank * this.GOLDEN_ANGLE),
            };
        });
        this._separate(nodes, cx, cy, rx - 70, ry - 40);
        return { width, height, cx, cy, rx, ry, hubWidth, hubs, nodes };
    },

    /** Push overlapping nodes apart and keep them inside the orbit of the contexts. */
    _separate(nodes, cx, cy, rx, ry) {
        const gap = 16;
        for (let pass = 0; pass < 80; pass++) {
            let moved = false;
            for (let i = 0; i < nodes.length; i++) {
                for (let j = i + 1; j < nodes.length; j++) {
                    const a = nodes[i];
                    const b = nodes[j];
                    let dx = b.x - a.x;
                    let dy = b.y - a.y;
                    const wanted = a.r + b.r + gap;
                    if (Math.abs(dx) >= wanted || Math.abs(dy) >= wanted) continue;
                    let distance = Math.hypot(dx, dy);
                    if (distance >= wanted) continue;
                    if (distance < 0.01) {
                        // Same spot: pick a direction that depends on the rank, so a reload looks the same.
                        dx = Math.cos(j * this.GOLDEN_ANGLE);
                        dy = Math.sin(j * this.GOLDEN_ANGLE);
                        distance = 1;
                    }
                    const push = (wanted - distance) / 2 / distance;
                    a.x -= dx * push;
                    a.y -= dy * push;
                    b.x += dx * push;
                    b.y += dy * push;
                    moved = true;
                }
            }
            nodes.forEach(node => {
                const reach = Math.hypot((node.x - cx) / rx, (node.y - cy) / ry);
                if (reach > 1) {
                    node.x = cx + (node.x - cx) / reach;
                    node.y = cy + (node.y - cy) / reach;
                }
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
    ROLES: {
        defined: { label: 'Defined', icon: 'bi-circle-fill' },
        copied: { label: 'Copied', icon: 'bi-copy' },
        linked: { label: 'Linked', icon: 'bi-link-45deg' },
    },
    DENSE_FROM: 60,

    _data: null,
    _bound: false,
    _kind: '',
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
            const resp = await fetch('/semantic/entities', { credentials: 'same-origin' });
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
        const links = map.nodes
            .filter(node => node.entity.contexts.length > 1)
            .flatMap(node => node.entity.contexts.map(name => {
                const hub = hubOf.get(name);
                return `<line class="sem-ent-link is-${node.entity.kind}" data-entity="${escapeHtml(node.entity.key)}" data-context="${escapeHtml(name)}"
                    x1="${at(node.x)}" y1="${at(node.y)}" x2="${at(hub.x)}" y2="${at(hub.y)}"></line>`;
            }));
        const alone = new Map();
        (this._data?.entities || []).filter(e => e.kind === 'unique').forEach(e =>
            alone.set(e.contexts[0], (alone.get(e.contexts[0]) || 0) + 1));
        const half = map.hubWidth / 2;
        const hubs = map.hubs.map(({ context, x, y }) => {
            const current = context.name === this._data?.current_context;
            return `<g class="sem-ent-hub${current ? ' is-current' : ''}" role="button" tabindex="0" data-context="${escapeHtml(context.name)}"
                aria-label="Context ${escapeHtml(context.name)}, ${context.entity_count} entities">
                <title>${escapeHtml(context.name)}: ${context.entity_count} entities, ${alone.get(context.name) || 0} only here</title>
                <rect x="${at(x - half)}" y="${at(y - 20)}" width="${at(map.hubWidth)}" height="40" rx="4"></rect>
                <text x="${at(x)}" y="${at(y - 2)}">${escapeHtml(this._short(context.name, Math.floor(map.hubWidth / 7.8)))}</text>
                <text class="sem-ent-hub-meta" x="${at(x)}" y="${at(y + 13)}">${alone.get(context.name) || 0} only here</text>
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
            const roles = entity.occurrences.filter(o => o.context === context.name).map(o => this.ROLES[o.role]);
            if (!roles.length) return '<td data-sort=""></td>';
            const label = roles.map(role => role.label).join(', ');
            return `<td data-sort="${label}" title="${label}">${roles.map(role => `<i class="bi ${role.icon}" aria-hidden="true"></i>`).join(' ')}<span class="visually-hidden">${label}</span></td>`;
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
        return `<table class="table table-hover align-middle ob-runs-table" data-ob-sortable>
            <thead><tr><th>Entity</th><th>Type</th><th>Contexts</th>${contexts.map(c => `<th>${escapeHtml(c.name)}</th>`).join('')}</tr></thead>
            <tbody>${rows.join('')}</tbody>
        </table>`;
    },

    entityHtml(entity) {
        const kind = this.KINDS[entity.kind];
        const contextOf = new Map(this._data.contexts.map(c => [c.name, c]));
        const occurrences = entity.occurrences.map(occ => {
            const role = this.ROLES[occ.role];
            const context = contextOf.get(occ.context) || {};
            const from = occ.origin
                ? ` from ${escapeHtml(occ.origin.context)}${occ.origin.version ? ` v${escapeHtml(occ.origin.version)}` : ''}`
                : (occ.role === 'defined' ? '' : ' from a context that is not available');
            const bridges = occ.bridges.map(b => `<div><i class="bi bi-signpost-split me-1" aria-hidden="true"></i>Bridge to ${escapeHtml(b.entity)} in ${escapeHtml(b.context)}</div>`).join('');
            const open = occ.context === this._data.current_context
                ? '<a href="/ontology/?section=semantic">Open in Ontology</a>' : '';
            return `<div class="sem-ent-occurrence small">
                <div class="d-flex justify-content-between gap-2">
                    <strong>${escapeHtml(occ.context)}</strong>
                    <span class="text-muted">v${escapeHtml(context.version || '?')} ${escapeHtml(String(context.status || '').toLowerCase())}</span>
                </div>
                <div><i class="bi ${role.icon} me-1" aria-hidden="true"></i>${role.label}${from}</div>
                ${occ.parent ? `<div class="text-muted">Inherits from ${escapeHtml(occ.parent)}</div>` : ''}
                ${bridges}
                <div class="text-muted sem-ent-uri">${escapeHtml(occ.uri)}</div>
                ${open}
            </div>`;
        }).join('');

        // A linked entity reads its attributes from its source, so it has none to compare.
        const compared = entity.contexts.filter(name =>
            entity.occurrences.some(o => o.context === name && o.role !== 'linked'));
        const attributes = entity.attributes.map(attribute => {
            const dots = compared.map(name => (attribute.contexts.includes(name) ? '●' : '○')).join('');
            const where = `In ${attribute.contexts.join(', ')}`;
            return `<div class="sem-ent-attribute small" title="${escapeHtml(where)}">
                <span>${escapeHtml(attribute.name)}</span>
                ${compared.length > 1 ? `<span class="sem-ent-dots" aria-hidden="true">${dots}</span><span class="visually-hidden">${escapeHtml(where)}</span>` : ''}
            </div>`;
        }).join('');
        return `<h5>${escapeHtml(entity.emoji)} ${escapeHtml(entity.label)}</h5>
            <p class="small mb-1"><i class="bi ${kind.icon} me-1" aria-hidden="true"></i><strong>${kind.label}.</strong> ${kind.hint}</p>
            ${entity.description ? `<p class="small text-muted mb-1">${escapeHtml(entity.description)}</p>` : ''}
            ${this._definitionsHtml(entity)}
            <h6>Contexts (${entity.contexts.length})</h6>${occurrences}
            <h6>Attributes (${entity.attributes.length})</h6>
            ${compared.length > 1 && attributes ? `<p class="small text-muted mb-1">One dot per context, in this order: ${escapeHtml(compared.join(', '))}. Filled when the context has the attribute.</p>` : ''}
            ${attributes || '<p class="small text-muted mb-0">No attribute</p>'}`;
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
        return `<h5><i class="bi bi-box me-1" aria-hidden="true"></i>${escapeHtml(name)}</h5>
            <p class="small text-muted mb-0">v${escapeHtml(context.version || '?')} ${escapeHtml(context.status.toLowerCase())}, ${context.entity_count} entities</p>
            ${['shared', 'partial', 'homonym', 'unique'].map(group).join('')}`;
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
            link.classList.toggle('is-dim', !visible);
            const own = selected?.type !== 'context' || link.dataset.context === selected.id;
            link.classList.toggle('is-on', !!selected && visible && own);
        });

        let html = `<div class="text-center text-muted py-5"><i class="bi bi-cursor fs-1" aria-hidden="true"></i>
            <p class="small mt-2 mb-0">Click an entity to compare its definitions, or a context to see what it shares</p></div>`;
        if (entity) html = this.entityHtml(entity);
        else if (selected) html = this.contextHtml(selected.id);
        this._el('semEntDetail').innerHTML = html;
    },

    _bind() {
        this._bound = true;
        this._el('semEntRefresh').addEventListener('click', () => this.load());
        this._el('semEntSearch').addEventListener('input', () => { if (this._data) this._paint(); });
        this._el('semEntKindMenu').addEventListener('click', event => {
            const item = event.target.closest('[data-value]');
            if (item) this._setKind(item);
        });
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
