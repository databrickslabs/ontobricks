/**
 * OntoBricks - ontology-entity-info.js
 * Shared visual layer for entity nodes in the D3 ontology graphs: the Studio
 * ontology map (ontology-map.js) and the Explorer ontology viewer
 * (query-ontology-viewer.js).
 *
 * - renderBadges(): small badges on a node. Top-left "↗" when the entity is a
 *   virtual entity (reference class from another context); bottom-right
 *   "play" icon with the number of behaviours (actions + IF-THEN rules).
 * - attachTooltip(): hover card with the virtual-entity origin (context and
 *   version), the attributes, and the behaviours of the entity.
 *
 * Every function receives the raw class object from the ontology config, so
 * both graphs can share the same rendering.
 */
const OntologyEntityInfo = (() => {
    const TOOLTIP_ID = 'obEntityInfoTooltip';
    const LIST_LIMIT = 10;
    const ATTR_LIMIT = 12;
    const BEHAVIOUR_GLYPH = '\uf4f3';   // bi-play-circle
    const VIRTUAL_GLYPH = '\u2197';     // ↗

    const BADGE_CLASSES = [
        'map-node-reference-badge-bg', 'map-node-reference-badge-icon',
        'map-node-behaviour-badge-bg', 'map-node-behaviour-badge-icon',
    ];

    function isVirtual(cls) {
        return !!(cls && cls.reference);
    }

    function behaviourCount(cls) {
        if (!cls) return 0;
        return (cls.actions || []).length + (cls.business_rules || []).length;
    }

    function _appendBadge(group, kind, x, y, glyph, label) {
        group.append('circle')
            .attr('class', `map-node-${kind}-badge-bg`)
            .attr('cx', x)
            .attr('cy', y)
            .attr('r', 9)
            .attr('role', 'img')
            .attr('aria-label', label);

        group.append('text')
            .attr('class', `map-node-${kind}-badge-icon`)
            .attr('x', x)
            .attr('y', y)
            .attr('aria-hidden', 'true')
            .text(glyph);
    }

    /**
     * Render the shared badges on each node of the selection.
     * Existing shared badges are removed first, so this is safe to call again
     * after the backing class changed.
     * @param {d3.Selection} selection - node group elements (g.map-node)
     * @param {function(Object): Object|null} getCls - returns the class config for a node datum
     */
    function renderBadges(selection, getCls) {
        selection.each(function (d) {
            const group = d3.select(this);
            group.selectAll(BADGE_CLASSES.map(c => `.${c}`).join(',')).remove();

            const cls = getCls(d);
            if (!cls) return;

            if (isVirtual(cls)) {
                _appendBadge(group, 'reference', -16, -16, VIRTUAL_GLYPH, 'Virtual entity from another context');
            } else {
                const count = behaviourCount(cls);
                if (count > 0) {
                    _appendBadge(group, 'behaviour', 16, 16, BEHAVIOUR_GLYPH,
                        `${count} behaviour${count === 1 ? '' : 's'}`);
                }
            }
        });
    }

    function _ensureTooltip() {
        let el = document.getElementById(TOOLTIP_ID);
        if (!el) {
            el = document.createElement('div');
            el.id = TOOLTIP_ID;
            el.className = 'ob-entity-info';
            el.setAttribute('role', 'tooltip');
            el.hidden = true;
            document.body.appendChild(el);
        }
        return el;
    }

    function _position(event) {
        const el = _ensureTooltip();
        const offset = 16;
        const rect = el.getBoundingClientRect();
        let x = event.clientX + offset;
        let y = event.clientY + offset;
        if (x + rect.width > window.innerWidth - 8) x = event.clientX - rect.width - offset;
        if (y + rect.height > window.innerHeight - 8) y = event.clientY - rect.height - offset;
        el.style.left = `${Math.max(8, x)}px`;
        el.style.top = `${Math.max(8, y)}px`;
    }

    function hideTooltip() {
        const el = document.getElementById(TOOLTIP_ID);
        if (el) el.hidden = true;
    }

    function _section(title, body) {
        return `<div class="ob-entity-info-section">
            <div class="ob-entity-info-heading">${title}</div>
            ${body}
        </div>`;
    }

    function _row(label, value) {
        return `<div class="ob-entity-info-row"><span class="ob-entity-info-label">${label}</span>
            <span class="ob-entity-info-value">${value}</span></div>`;
    }

    function _list(items, total) {
        const shown = items.slice(0, LIST_LIMIT).map(item => `<li>${item}</li>`).join('');
        const more = total > LIST_LIMIT
            ? `<li class="ob-entity-info-more">+${total - LIST_LIMIT} more</li>`
            : '';
        return `<ul class="ob-entity-info-list">${shown}${more}</ul>`;
    }

    function _chips(items, total) {
        const shown = items.slice(0, ATTR_LIMIT)
            .map(item => `<span class="ob-entity-info-chip" data-i18n-skip>${item}</span>`).join('');
        const more = total > ATTR_LIMIT
            ? `<span class="ob-entity-info-chip ob-entity-info-chip--more">+${total - ATTR_LIMIT} more</span>`
            : '';
        return `<div class="ob-entity-info-chips">${shown}${more}</div>`;
    }

    function _virtualSection(cls) {
        const origin = cls.importedFrom || {};
        const version = origin.version ? `v${escapeHtml(String(origin.version))}` : '<span class="text-muted">not recorded</span>';
        return _section('<i class="bi bi-link-45deg"></i> Target context',
            _row('Context', `<span data-i18n-skip>${escapeHtml(origin.domain || '—')}</span>`) + _row('Version', version));
    }

    function _attributesSection(cls) {
        const attrs = (cls.dataProperties || [])
            .map(dp => escapeHtml(dp.label || dp.name || dp.localName || ''))
            .filter(Boolean);
        const virtualCount = (cls.virtualAttributes || []).length;
        let body = attrs.length
            ? _chips(attrs, attrs.length)
            : '<div class="ob-entity-info-empty">No attributes</div>';
        if (virtualCount) body += _row('Virtual attributes', String(virtualCount));
        return _section(`<i class="bi bi-list-ul"></i> Attributes (${attrs.length})`, body);
    }

    function _behavioursSection(cls) {
        const actions = (cls.actions || []).map(a => {
            const name = a.job_name || a.function || a.fullName || 'action';
            return `<span class="ob-entity-info-tag">Action</span> <span data-i18n-skip>${escapeHtml(name)}</span>`;
        });
        const rules = (cls.business_rules || [])
            .filter(ref => ref && ref.name)
            .map(ref => `<span class="ob-entity-info-tag">Rule</span> <span data-i18n-skip>${escapeHtml(ref.name)}</span>`);
        const all = actions.concat(rules);
        const body = all.length
            ? _list(all, all.length)
            : '<div class="ob-entity-info-empty">No behaviours</div>';
        return _section(`<i class="bi bi-play-circle"></i> Behaviours (${all.length})`, body);
    }

    /**
     * Build the hover card markup for one class.
     * @param {Object} cls - class config from the ontology
     * @returns {string} HTML
     */
    function buildHtml(cls) {
        const label = cls.label || cls.name || '';
        const subtitle = cls.name && cls.name !== label
            ? `<div class="ob-entity-info-sub" data-i18n-skip>${escapeHtml(cls.name)}</div>` : '';
        const virtual = isVirtual(cls);
        return `<div class="ob-entity-info-header">
                <span class="ob-entity-info-emoji">${escapeHtml(cls.emoji || '📦')}</span>
                <div>
                    <div class="ob-entity-info-title" data-i18n-skip>${escapeHtml(label)}</div>
                    ${subtitle}
                </div>
            </div>
            ${virtual ? _virtualSection(cls) : ''}
            ${_attributesSection(cls)}
            ${virtual ? '' : _behavioursSection(cls)}`;
    }

    /**
     * Attach the hover card to each node of the selection.
     * Uses namespaced d3 listeners so it does not replace existing handlers
     * (drag, click, neighbourhood highlight).
     * @param {d3.Selection} selection - entity node group elements
     * @param {function(Object): Object|null} getCls - returns the class config for a node datum
     */
    let tooltipsHidden = false;

    function setTooltipsHidden(hidden) {
        tooltipsHidden = !!hidden;
        if (tooltipsHidden) hideTooltip();
    }

    function areTooltipsHidden() {
        return tooltipsHidden;
    }

    function attachTooltip(selection, getCls) {
        selection
            .on('mouseenter.entityinfo', function (event, d) {
                if (tooltipsHidden) return;
                const cls = getCls(d);
                if (!cls) return;
                const el = _ensureTooltip();
                el.innerHTML = buildHtml(cls);
                el.hidden = false;
                _position(event);
            })
            .on('mousemove.entityinfo', function (event) {
                if (tooltipsHidden) return;
                _position(event);
            })
            .on('mouseleave.entityinfo', hideTooltip);
    }

    return { isVirtual, behaviourCount, renderBadges, attachTooltip, buildHtml, hideTooltip, setTooltipsHidden, areTooltipsHidden };
})();

window.OntologyEntityInfo = OntologyEntityInfo;
