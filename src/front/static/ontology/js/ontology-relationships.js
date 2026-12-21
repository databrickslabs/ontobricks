/**
 * OntoBricks - ontology-relationships.js
 * Extracted from ontology templates per code_instructions.txt
 */

// RELATIONSHIPS SECTION - Property List
// =====================================================

/**
 * Resolve the context name for a relationship (local context or virtual source context).
 */
function getRelationshipContextName(prop, classMap) {
    const localContext = (typeof getSemanticLocalContextName === 'function')
        ? getSemanticLocalContextName()
        : ((OntologyState.config && (OntologyState.config.domainName || OntologyState.config.name)) || 'Current Context');
    if (prop && prop.importedFrom && prop.importedFrom.domain) {
        return prop.importedFrom.domain;
    }
    if (prop && prop.importedFrom && prop.importedFrom.vocabulary_label) {
        return prop.importedFrom.vocabulary_label;
    }
    if (prop && prop.domain && classMap && classMap.has(prop.domain)) {
        const cls = classMap.get(prop.domain);
        if (cls && cls.importedFrom && cls.importedFrom.domain) {
            return cls.importedFrom.domain;
        }
    }
    return localContext;
}

/**
 * Update properties list grouped by context (1st level)
 * Only shows ObjectProperties (relationships), not DatatypeProperties (attributes)
 */
function updatePropertiesList() {
    const list = document.getElementById('propertiesList');
    if (!list) return;
    
    const allProperties = OntologyState.config.properties || [];
    
    // Filter to only show ObjectProperties (relationships), not DatatypeProperties (attributes)
    const properties = allProperties.filter(prop => {
        // If type is specified, check if it's ObjectProperty
        if (prop.type) {
            return prop.type === 'ObjectProperty' || prop.type === 'owl:ObjectProperty';
        }
        // If no type specified, check if range looks like a class (not xsd: datatype)
        if (prop.range) {
            const range = prop.range.toLowerCase();
            // Exclude if range is an XSD datatype
            if (range.startsWith('xsd:') || range.includes('string') || range.includes('integer') || 
                range.includes('decimal') || range.includes('date') || range.includes('boolean') ||
                range.includes('float') || range.includes('double') || range.includes('time')) {
                return false;
            }
        }
        return true;
    });
    
    if (properties.length === 0) {
        list.innerHTML = '<div class="text-muted small">No relationships defined yet</div>';
        return;
    }
    
    // Mirrors ontology-entities.js — viewer-role and inactive-version
    // both must hide write affordances (delete, toggle direction, …).
    const canEdit = (window.OB && typeof window.OB.canEditOntology === 'function')
        ? window.OB.canEditOntology()
        : window.isActiveVersion !== false;

    const localContext = (typeof getSemanticLocalContextName === 'function')
        ? getSemanticLocalContextName()
        : ((OntologyState.config && (OntologyState.config.domainName || OntologyState.config.name)) || 'Current Context');
    const classMap = new Map();
    (OntologyState.config.classes || []).forEach(c => {
        if (c && c.name) classMap.set(c.name, c);
    });

    const groups = new Map();
    properties.forEach(prop => {
        const ctx = getRelationshipContextName(prop, classMap);
        if (!groups.has(ctx)) groups.set(ctx, []);
        groups.get(ctx).push(prop);
    });

    const sortedContexts = Array.from(groups.keys()).sort((a, b) => {
        if (a === localContext && b !== localContext) return -1;
        if (b === localContext && a !== localContext) return 1;
        return a.localeCompare(b);
    });

    const esc = (typeof escapeHtml === 'function')
        ? escapeHtml
        : (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

    let html = '<ul class="relationship-list root-level">';

    sortedContexts.forEach(ctx => {
        const ctxProps = groups.get(ctx).slice().sort((a, b) => (a.name || '').localeCompare(b.name || ''));
        const isExternal = ctx !== localContext;
        const ctxIcon = isExternal
            ? '<i class="bi bi-box-arrow-up-right text-success me-1"></i>'
            : '<i class="bi bi-folder2-open text-primary me-1"></i>';

        let itemsHtml = '<ul class="relationship-list">';
        ctxProps.forEach((prop) => {
            // Find the original index in allProperties for actions
            const idx = allProperties.findIndex(p => p.name === prop.name);
            let directionBadge = '';
            if (prop.domain && prop.range) {
                const dir = prop.direction || 'forward';
                if (dir === 'reverse') {
                    directionBadge = `<span class="badge bg-secondary badge-sm ms-2" title="Reverse direction">←</span>`;
                } else {
                    directionBadge = `<span class="badge bg-secondary badge-sm ms-2" title="Forward direction">→</span>`;
                }
            }
            
            let connectionDisplay = '';
            if (prop.domain && prop.range) {
                const dir = prop.direction || 'forward';
                if (dir === 'reverse') {
                    connectionDisplay = `<small class="text-muted ms-2">(${prop.range} → ${prop.domain})</small>`;
                } else {
                    connectionDisplay = `<small class="text-muted ms-2">(${prop.domain} → ${prop.range})</small>`;
                }
            }
            
            const toggleBtn = canEdit ? 
                `<button type="button" class="btn btn-sm btn-link text-secondary p-0 ms-2 tree-action-btn" 
                         onclick="event.stopPropagation(); togglePropertyDirection(${idx})" title="Toggle Direction">
                    <i class="bi bi-arrow-left-right"></i>
                </button>` : '';
            
            const deleteBtn = canEdit ? 
                `<button type="button" class="btn btn-sm btn-link text-danger p-0 ms-1 tree-action-btn" 
                         onclick="event.stopPropagation(); removePropertyByName('${prop.name}')" title="Delete ${prop.name}">
                    <i class="bi bi-trash"></i>
                </button>` : '';
            
            itemsHtml += `
                <li class="tree-node" data-property-name="${prop.name}">
                    <div class="tree-node-content">
                        <span class="tree-spacer"></span>
                        <span class="tree-node-label" onclick="editPropertyByName('${prop.name}')" title="Click to edit">
                            <i class="bi bi-arrow-left-right text-primary"></i>
                            <strong>${prop.name}</strong>
                            ${directionBadge}
                            ${connectionDisplay}
                        </span>
                        ${toggleBtn}
                        ${deleteBtn}
                    </div>
                </li>
            `;
        });
        itemsHtml += '</ul>';

        html += `
            <li class="tree-node has-children semantic-context-group" data-context-name="${esc(ctx)}">
                <div class="tree-node-content">
                    <button type="button" class="tree-toggle" data-expanded="true" title="Expand/Collapse">
                        <i class="bi bi-dash-square"></i>
                    </button>
                    <span class="tree-node-label fw-semibold" onclick="toggleTreeNode(this.previousElementSibling)">
                        ${ctxIcon}${esc(ctx)}
                        <span class="badge bg-secondary badge-sm ms-1">${ctxProps.length}</span>
                    </span>
                </div>
                <div class="tree-children">${itemsHtml}</div>
            </li>
        `;
    });
    
    html += '</ul>';
    list.innerHTML = html;

    list.querySelectorAll('.tree-toggle').forEach(btn => {
        btn.addEventListener('click', function(e) {
            e.stopPropagation();
            if (typeof toggleTreeNode === 'function') toggleTreeNode(this);
        });
    });
}

/**
 * Find property index by name
 */
function findPropertyIndexByName(propertyName) {
    return OntologyState.config.properties.findIndex(prop => prop.name === propertyName);
}

/**
 * Remove property by name
 *
 * Defense-in-depth: see ``removeClassByName``.
 */
async function removePropertyByName(propertyName) {
    if (window.OB && typeof window.OB.canEditOntology === 'function'
        && !window.OB.canEditOntology()) {
        return;
    }
    const idx = findPropertyIndexByName(propertyName);
    if (idx >= 0) {
        await removeProperty(idx);
    }
}

/**
 * Remove property by index
 */
async function removeProperty(idx) {
    const propertyName = OntologyState.config.properties[idx]?.name || 'this relationship';
    const confirmed = await showDeleteConfirm(propertyName, 'relationship');
    if (!confirmed) return;
    OntologyState.config.properties.splice(idx, 1);
    updatePropertiesList();
    
    await window.saveConfigToSession();
    await autoGenerateOwl();
    
    showNotification('Relationship deleted successfully', 'success', 2000);
}

/**
 * Toggle property direction
 */
async function togglePropertyDirection(idx) {
    const prop = OntologyState.config.properties[idx];
    if (!prop) return;
    
    prop.direction = (prop.direction === 'reverse') ? 'forward' : 'reverse';
    
    updatePropertiesList();
    
    await window.saveConfigToSession();
    await autoGenerateOwl();
}
