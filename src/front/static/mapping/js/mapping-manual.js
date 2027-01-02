/**
 * OntoBricks - Manual Mapping Module
 * Tree view for manual mapping management with bottom panel
 * Reuses the same panel content functions from mapping-design.js
 */

window.ManualModule = {
    initialized: false,
    currentItem: null, // { type: 'entity'|'relationship', uri: string, name: string }
    
    /**
     * Initialize the module
     */
    init: function() {
        // Always refresh if MappingState has ontology data
        // This handles the case where init was called before data was ready
        if (this.initialized && MappingState.loadedOntology) {
            this.refresh();
            return;
        }
        
        // Check if MappingState is ready
        if (!MappingState.initialized || !MappingState.loadedOntology) {
            console.log('ManualModule: Waiting for MappingState to be ready...');
            // Don't mark as initialized yet
            return;
        }
        
        this.initialized = true;
        this.refresh();
    },
    
    /**
     * Refresh the tree view
     */
    refresh: function() {
        const prev = this.currentItem
            || (typeof currentPanelType !== 'undefined' && currentPanelType && currentPanelUri
                ? { type: currentPanelType, uri: currentPanelUri, name: null }
                : null);
        this.buildTree();
        if (prev) {
            this.selectInTree(prev.type, prev.uri, prev.name);
        }
    },
    
    /**
     * Rebuild the tree while an Auto-Map streams results: keep collapsed
     * nodes and scroll positions, and pulse the rows that just changed.
     */
    refreshLive: function(changedUris) {
        const container = document.getElementById('manualAssignmentTree');
        if (!this.initialized || !container) return;
        const nodeKey = node => {
            const root = node.closest('.root-node');
            return `${root ? root.dataset.status : ''}/${node.dataset.category || node.dataset.status || ''}`;
        };
        const collapsed = new Set();
        container.querySelectorAll('.manual-tree-toggle[data-expanded="false"]').forEach(btn => {
            collapsed.add(nodeKey(btn.closest('.manual-tree-node')));
        });
        const scrolled = [];
        for (let el = container; el; el = el.parentElement) {
            if (el.scrollTop > 0) scrolled.push([el, el.scrollTop]);
        }

        this.refresh();

        container.querySelectorAll('.manual-tree-toggle').forEach(btn => {
            if (collapsed.has(nodeKey(btn.closest('.manual-tree-node')))) this.toggleNode(btn);
        });
        scrolled.forEach(([el, top]) => { el.scrollTop = top; });
        const changed = new Set(changedUris || []);
        if (typeof window.flashLiveMapped !== 'function') return;
        container.querySelectorAll('.manual-tree-node.item-node').forEach(li => {
            if (changed.has(li.dataset.uri)) window.flashLiveMapped(li);
        });
    },

    /**
     * Build and render the mapping tree
     */
    buildTree: function() {
        const container = document.getElementById('manualAssignmentTree');
        if (!container) return;
        
        const ontology = MappingState.loadedOntology || {};
        const classes = ontology.classes || [];
        const allProperties = ontology.properties || [];
        const entityMappings = MappingState.config?.entities || [];
        const relationshipMappings = MappingState.config?.relationships || [];
        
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
        
        if (classes.length === 0 && properties.length === 0) {
            container.innerHTML = '<div class="text-muted small">No ontology items found. Please ensure an ontology is loaded.</div>';
            return;
        }
        
        // Build set of excluded entity names for inherited relationship exclusion
        const excludedClassNames = new Set(
            classes.filter(c => c.excluded).map(c => c.name || c.localName || '')
        );

        // Categorize entities
        const assignedEntities = [];
        const notAssignedEntities = [];
        const excludedEntities = [];
        
        classes.forEach(cls => {
            const mapping = entityMappings.find(m => m.ontology_class === cls.uri);
            const item = {
                uri: cls.uri,
                name: cls.name || cls.localName || cls.uri.split('#').pop(),
                label: cls.label || cls.name,
                emoji: cls.emoji || '📦',
                mapped: !!mapping && !!mapping.sql_query,
                virtual: !!cls.reference
            };
            item.partial = item.mapped && typeof window.entityAttributeStatus === 'function'
                && window.entityAttributeStatus(cls, mapping) === 'partial';
            if (cls.excluded) {
                excludedEntities.push(item);
            } else if (item.mapped || item.virtual) {
                assignedEntities.push(item);
            } else {
                notAssignedEntities.push(item);
            }
        });
        
        // A relationship stores its endpoints as names, IRI local names or full
        // IRIs, depending on the importer, so index the class labels by each.
        const classLabels = new Map();
        classes.forEach(cls => {
            const label = cls.label || cls.name || cls.localName;
            [cls.uri, cls.name, cls.localName, extractLocalName(cls.uri)].forEach(key => {
                if (key && label && !classLabels.has(key)) classLabels.set(key, label);
            });
        });
        const endpointLabel = (ref, qualifiedRef) => {
            if (!ref) return '';
            const isFullIri = value => /^(https?:\/\/|urn:)/i.test(value);
            // An edited endpoint can leave a stale qualified IRI behind, so use
            // it only to complete a short reference that names the same term.
            const key = !isFullIri(ref) && qualifiedRef && this.isSameName(extractLocalName(qualifiedRef), extractLocalName(ref))
                ? qualifiedRef : ref;
            const localName = extractLocalName(key);
            // A full IRI must match exactly: another namespace is another term.
            return classLabels.get(key)
                || (!isFullIri(key) && classLabels.get(localName))
                || localName;
        };

        // Categorize relationships
        const assignedRelationships = [];
        const notAssignedRelationships = [];
        const excludedRelationships = [];
        
        properties.forEach(prop => {
            const mapping = relationshipMappings.find(m => m.property === prop.uri);
            const isExcluded = prop.excluded || excludedClassNames.has(prop.domain) || excludedClassNames.has(prop.range);
            const item = {
                uri: prop.uri,
                name: prop.name || prop.localName || prop.uri.split('#').pop(),
                label: prop.label || prop.name,
                domainLabel: endpointLabel(prop.domain, prop.domain_uri),
                rangeLabel: endpointLabel(prop.range, prop.range_uri),
                direction: prop.direction || 'forward',
                mapped: !!mapping && !!mapping.sql_query
            };
            if (isExcluded) {
                excludedRelationships.push(item);
            } else if (item.mapped) {
                assignedRelationships.push(item);
            } else {
                notAssignedRelationships.push(item);
            }
        });
        
        // Sort alphabetically by the text each row shows first
        const sortByLabel = (a, b) => (a.label || a.name).localeCompare(b.label || b.name);
        assignedEntities.sort(sortByLabel);
        notAssignedEntities.sort(sortByLabel);
        excludedEntities.sort(sortByLabel);
        assignedRelationships.sort(sortByLabel);
        notAssignedRelationships.sort(sortByLabel);
        excludedRelationships.sort(sortByLabel);
        
        // Targets for the bulk "Exclude unmapped" action on the Not Mapped
        // node, derived from the same filtered lists the tree renders so the
        // count the user confirms is the count that changes.
        this.excludeTargets = computeUnmappedExcludeTargets(
            classes, properties, entityMappings
        );

        // Build tree HTML
        let html = '<ul class="manual-tree-list">';
        
        // Assigned root node
        const assignedTotal = assignedEntities.length + assignedRelationships.length;
        html += this.renderRootNode('assigned', '✅ Mapped', assignedTotal, assignedEntities, assignedRelationships);
        
        // Not Assigned root node
        const notAssignedTotal = notAssignedEntities.length + notAssignedRelationships.length;
        html += this.renderRootNode('not-assigned', '❌ Not Mapped', notAssignedTotal, notAssignedEntities, notAssignedRelationships);

        // Excluded root node
        const excludedTotal = excludedEntities.length + excludedRelationships.length;
        html += this.renderRootNode('excluded', '🚫 Excluded', excludedTotal, excludedEntities, excludedRelationships);
        
        html += '</ul>';
        
        container.innerHTML = html;
        
        // Add event listeners
        this.attachEventListeners(container);
    },
    
    /**
     * Render a root node (Assigned or Not Assigned)
     */
    renderRootNode: function(status, label, totalCount, entities, relationships) {
        const targets = this.excludeTargets || { entityUris: [], relationshipUris: [] };
        const pending = targets.entityUris.length + targets.relationshipUris.length;
        const bulkAction = (status === 'not-assigned' && pending > 0) ? `
                    <button type="button" class="btn btn-sm btn-outline-secondary manual-tree-bulk-action"
                            id="manualExcludeUnmapped"
                            title="Exclude every class without a mapping SQL, plus the object properties that reference them">
                        <i class="bi bi-dash-circle me-1"></i> Exclude unmapped
                    </button>` : '';
        let html = `
            <li class="manual-tree-node root-node ${status}" data-status="${status}">
                <div class="manual-tree-node-content">
                    <button type="button" class="manual-tree-toggle" data-expanded="true">
                        <i class="bi bi-chevron-down"></i>
                    </button>
                    <span class="manual-tree-label">
                        <span class="item-name">${label}</span>
                        <span class="manual-count-badge">${totalCount}</span>
                    </span>${bulkAction}
                </div>
                <div class="manual-tree-children">
                    <ul class="manual-tree-list nested">
        `;
        
        // Entities category
        html += this.renderCategoryNode('entities', 'Entities', entities.length, entities, status);
        
        // Relationships category
        html += this.renderCategoryNode('relationships', 'Relationships', relationships.length, relationships, status);
        
        html += `
                    </ul>
                </div>
            </li>
        `;
        
        return html;
    },
    
    /**
     * Render a category node (Entities or Relationships)
     */
    renderCategoryNode: function(category, label, count, items, parentStatus) {
        const icon = category === 'entities' ? 'bi-box' : 'bi-arrow-left-right';
        
        let html = `
            <li class="manual-tree-node category-node" data-category="${category}">
                <div class="manual-tree-node-content">
                    <button type="button" class="manual-tree-toggle" data-expanded="true">
                        <i class="bi bi-chevron-down"></i>
                    </button>
                    <span class="manual-tree-label">
                        <i class="bi ${icon}"></i>
                        <span class="item-name">${label}</span>
                        <span class="manual-count-badge">${count}</span>
                    </span>
                </div>
                <div class="manual-tree-children">
                    <ul class="manual-tree-list nested">
        `;
        
        if (items.length === 0) {
            html += `<li class="manual-tree-node"><div class="manual-tree-node-content text-muted small ps-4">No items</div></li>`;
        } else {
            items.forEach(item => {
                html += this.renderItemNode(item, category, parentStatus);
            });
        }
        
        html += `
                    </ul>
                </div>
            </li>
        `;
        
        return html;
    },
    
    /**
     * Compare two names, ignoring the case and separators that the OWL importer
     * changes (``BFO_0000001`` becomes ``Bfo0000001``)
     */
    isSameName: function(a, b) {
        const normalize = name => String(name || '').replace(/[\s_-]+/g, '').toLowerCase();
        return normalize(a) === normalize(b);
    },

    /**
     * Render an item node (Entity or Relationship)
     */
    renderItemNode: function(item, category, parentStatus) {
        const type = category === 'entities' ? 'entity' : 'relationship';
        const icon = category === 'entities' ? 'bi-box' : 'bi-arrow-left-right';
        const emoji = item.emoji || '';
        let statusBadge;
        if (parentStatus === 'excluded') {
            statusBadge = '<span class="manual-status-badge excluded">Excluded</span>';
        } else if (item.virtual) {
            statusBadge = '<span class="manual-status-badge virtual" title="Mapped in another context">Virtual</span>';
        } else if (parentStatus === 'assigned' && item.partial) {
            statusBadge = '<span class="manual-status-badge partial" title="Some attributes have no column">Partial</span>';
        } else if (parentStatus === 'assigned') {
            statusBadge = '<span class="manual-status-badge assigned">Mapped</span>';
        } else {
            statusBadge = '<span class="manual-status-badge not-assigned">Not Mapped</span>';
        }
        
        // Label first; the IRI local name follows, muted, only when it adds
        // something. Importers may respell the local name in item.name.
        const label = item.label || item.name;
        const localName = extractLocalName(item.uri) || item.name;
        const hasOwnLabel = label !== item.name || !this.isSameName(label, localName);
        let displayName = escapeHtml(label);
        if (hasOwnLabel && label !== localName) {
            displayName += ` <small class="text-muted">${escapeHtml(localName)}</small>`;
        }
        if (type === 'relationship' && item.domainLabel && item.rangeLabel) {
            const [source, target] = item.direction === 'reverse'
                ? [item.rangeLabel, item.domainLabel]
                : [item.domainLabel, item.rangeLabel];
            displayName += ` <small class="text-muted">(${escapeHtml(source)} → ${escapeHtml(target)})</small>`;
        }
        
        return `
            <li class="manual-tree-node item-node ${type}-item" data-type="${type}" data-uri="${escapeAttr(item.uri)}" data-name="${escapeAttr(item.name)}" data-label="${escapeAttr(label)}">
                <div class="manual-tree-node-content">
                    <span class="manual-tree-spacer"></span>
                    <span class="manual-tree-label">
                        ${emoji ? `<span class="emoji-inline">${emoji}</span>` : `<i class="bi ${icon}"></i>`}
                        <span class="item-name" title="${escapeAttr(item.uri)}">${displayName}</span>
                        ${statusBadge}
                    </span>
                </div>
            </li>
        `;
    },
    
    /**
     * Attach event listeners to the tree
     */
    attachEventListeners: function(container) {
        // Toggle buttons
        container.querySelectorAll('.manual-tree-toggle').forEach(btn => {
            btn.addEventListener('click', (e) => {
                e.stopPropagation();
                this.toggleNode(btn);
            });
        });
        
        // Item clicks
        container.querySelectorAll('.manual-tree-node.item-node .manual-tree-node-content').forEach(content => {
            content.addEventListener('click', (e) => {
                e.stopPropagation();
                const node = content.closest('.manual-tree-node');
                const type = node.dataset.type;
                const uri = node.dataset.uri;
                const name = node.dataset.name;
                const label = node.dataset.label;
                this.selectItem(type, uri, name, label, content);
            });
        });

        // Bulk exclude on the Not Mapped root node
        const bulkBtn = container.querySelector('#manualExcludeUnmapped');
        if (bulkBtn) {
            bulkBtn.addEventListener('click', (e) => {
                e.stopPropagation();
                this.excludeUnmapped();
            });
        }
    },

    /**
     * Exclude every unmapped class plus the object properties that reference
     * it (issue #143), after confirming the count. Reversible through
     * Include excluded in Mapping Studio.
     */
    excludeUnmapped: async function() {
        const { entityUris, relationshipUris } = this.excludeTargets
            || { entityUris: [], relationshipUris: [] };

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
                + 'in Mapping Studio reverses this.',
            confirmText: 'Exclude',
            confirmClass: 'btn-danger',
            icon: 'dash-circle'
        });
        if (!confirmed) return;

        try {
            // Checks each response and stamps local state only on success.
            await postBulkExclude(entityUris, relationshipUris);

            const total = entityUris.length + relationshipUris.length;
            showNotification(`Excluded ${total} item(s)`, 'success', 2500);
            this.refresh();
            if (typeof updateMappingCompletionStatus === 'function') updateMappingCompletionStatus();
        } catch (error) {
            showNotification('Exclude unmapped failed: ' + error.message, 'error');
        }
    },
    
    /**
     * Toggle tree node expand/collapse
     */
    toggleNode: function(btn) {
        const isExpanded = btn.dataset.expanded === 'true';
        const node = btn.closest('.manual-tree-node');
        const children = node.querySelector('.manual-tree-children');
        
        if (isExpanded) {
            btn.dataset.expanded = 'false';
            btn.innerHTML = '<i class="bi bi-chevron-right"></i>';
            if (children) children.classList.add('collapsed');
        } else {
            btn.dataset.expanded = 'true';
            btn.innerHTML = '<i class="bi bi-chevron-down"></i>';
            if (children) children.classList.remove('collapsed');
        }
    },
    
    /**
     * Expand all nodes
     */
    expandAll: function() {
        const container = document.getElementById('manualAssignmentTree');
        if (!container) return;
        
        container.querySelectorAll('.manual-tree-toggle').forEach(btn => {
            btn.dataset.expanded = 'true';
            btn.innerHTML = '<i class="bi bi-chevron-down"></i>';
        });
        
        container.querySelectorAll('.manual-tree-children').forEach(el => {
            el.classList.remove('collapsed');
        });
    },
    
    /**
     * Collapse all nodes
     */
    collapseAll: function() {
        const container = document.getElementById('manualAssignmentTree');
        if (!container) return;
        
        container.querySelectorAll('.manual-tree-toggle').forEach(btn => {
            btn.dataset.expanded = 'false';
            btn.innerHTML = '<i class="bi bi-chevron-right"></i>';
        });
        
        container.querySelectorAll('.manual-tree-children').forEach(el => {
            el.classList.add('collapsed');
        });
    },
    
    /**
     * Highlight a tree row without opening the panel (used by Visual↔List sync).
     * Expands collapsed ancestors and scrolls the row into view when found.
     */
    selectInTree: function(type, uri, name) {
        const container = document.getElementById('manualAssignmentTree');
        if (!container) return false;

        container.querySelectorAll('.manual-tree-node-content.selected').forEach(el => {
            el.classList.remove('selected');
        });

        let node = null;
        if (uri) {
            try {
                node = container.querySelector(
                    `.manual-tree-node.item-node[data-type="${type}"][data-uri="${CSS.escape(uri)}"]`
                );
            } catch (_) {
                node = Array.from(container.querySelectorAll(`.manual-tree-node.item-node[data-type="${type}"]`))
                    .find(el => el.dataset.uri === uri) || null;
            }
        }
        if (!node && name) {
            node = Array.from(container.querySelectorAll(`.manual-tree-node.item-node[data-type="${type}"]`))
                .find(el => el.dataset.name === name) || null;
        }
        if (!node) return false;

        // Expand every collapsed ancestor so the row is visible.
        let ancestor = node.parentElement;
        while (ancestor && ancestor !== container) {
            if (ancestor.classList && ancestor.classList.contains('manual-tree-children')
                    && ancestor.classList.contains('collapsed')) {
                const parentNode = ancestor.closest('.manual-tree-node');
                const toggle = parentNode && parentNode.querySelector(':scope > .manual-tree-node-content .manual-tree-toggle');
                if (toggle) this.toggleNode(toggle);
            }
            ancestor = ancestor.parentElement;
        }

        const content = node.querySelector('.manual-tree-node-content');
        if (content) {
            content.classList.add('selected');
            try {
                content.scrollIntoView({ block: 'nearest', inline: 'nearest' });
            } catch (_) { /* noop */ }
        }

        this.currentItem = {
            type: type,
            uri: node.dataset.uri || uri || null,
            name: node.dataset.name || name || null,
            label: node.dataset.label || name || null
        };
        return true;
    },

    /**
     * Select an item and open the panel
     */
    selectItem: function(type, uri, name, label, contentElement) {
        // Clear previous selection
        document.querySelectorAll('#manualAssignmentTree .manual-tree-node-content.selected').forEach(el => {
            el.classList.remove('selected');
        });
        
        // Mark as selected
        contentElement.classList.add('selected');
        
        // Store current item
        this.currentItem = { type, uri, name, label };
        
        // Open panel with content (also syncs Visual selection via open*FromDesign)
        this.openPanel(type, uri, name, label);
    },
    
    /**
     * Open the shared Studio mapping pane (the Visual bottom panel).
     */
    openPanel: function(type, uri, name, label) {
        const item = { uri: uri, name: name, label: label };
        if (type === 'entity' && typeof openEntityMappingFromDesign === 'function') {
            openEntityMappingFromDesign(item);
            return;
        }
        if (type !== 'entity' && typeof openRelationshipMappingFromDesign === 'function') {
            openRelationshipMappingFromDesign(item);
        }
    },
    
    /**
     * Initialize Bootstrap tabs within the panel
     */
    initBootstrapTabs: function(panelBody) {
        // Give DOM time to update, then initialize Bootstrap tabs
        setTimeout(() => {
            // Initialize all tab buttons
            panelBody.querySelectorAll('[data-bs-toggle="tab"]').forEach(tabEl => {
                // Force Bootstrap to recognize the tab
                new bootstrap.Tab(tabEl);
            });
        }, 50);
    },
    
    /**
     * Setup save button to work with the panel content
     */
    setupSaveButton: function() {
        const saveBtn = document.getElementById('manualSavePanelBtn');
        if (!saveBtn) return;
        
        // Enable save button when SQL query changes in the panel (not in view mode)
        if (window.isActiveVersion !== false) {
            setTimeout(() => {
                const sqlInputs = document.querySelectorAll('#manualPanelBody textarea, #manualPanelBody input[type="text"]');
                sqlInputs.forEach(input => {
                    input.addEventListener('input', () => {
                        saveBtn.disabled = false;
                    });
                });
            }, 100);
        }
    },
    
    /**
     * Close the panel
     */
    closePanel: function() {
        document.querySelectorAll('#manualAssignmentTree .manual-tree-node-content.selected').forEach(el => {
            el.classList.remove('selected');
        });
        this.currentItem = null;
        if (typeof closeMappingPanel === 'function') {
            closeMappingPanel();
        }
    },
    
    /**
     * Reset the panel: remove the mapping entirely (unmap the entity/relationship)
     */
    resetPanel: function() {
        if (!this.currentItem) return;
        
        const { type, uri, name, label } = this.currentItem;
        const displayName = label || name;
        
        if (type === 'entity') {
            // Remove entity mapping from state
            if (unmapMappingEntry(MappingState.config.entities, 'ontology_class', uri, 'ontology_class_label')) {
                showNotification(`Mapping for "${displayName}" removed`, 'success', 2000);
                autoSaveMappings();
            } else {
                showNotification(`No mapping to remove for "${displayName}"`, 'info', 1500);
            }
        } else {
            // Remove relationship mapping from state
            if (unmapMappingEntry(MappingState.config.relationships, 'property', uri, 'property_label')) {
                showNotification(`Mapping for "${displayName}" removed`, 'success', 2000);
                autoSaveMappings();
            } else {
                showNotification(`No mapping to remove for "${displayName}"`, 'info', 1500);
            }
        }
        
        // Close panel and refresh the tree
        this.closePanel();
        this.refresh();
    },
    
    /**
     * Auto-Map: Launch the agent and return immediately. Result is saved in the background.
     */
    autoMap: async function() {
        if (!this.currentItem) {
            showNotification('Please select an item first', 'warning');
            return;
        }

        const targetUri = this.currentItem.uri;
        const targetType = this.currentItem.type;
        const item = (targetType === 'entity')
            ? _buildAgentEntityItem(targetUri)
            : _buildAgentRelItem(targetUri);
        if (!item) { showNotification('Item not found in ontology', 'warning'); return; }

        const btn = document.getElementById('manualAutoMapBtn');
        const spinner = btn?.querySelector('.spinner-border');
        spinner?.classList.remove('d-none');
        if (btn) btn.disabled = true;

        try {
            const taskId = await _startSingleAutoAssign(targetType, item);
            if (!taskId) return;
            showNotification(`Agent is working on "${item.name}"…`, 'info', 15000);
            _pollAndSaveResult(taskId, targetType, targetUri, item.name);
        } catch (error) {
            console.error('[Manual Auto-Map] Error:', error);
            showNotification('Auto-Map failed: ' + error.message, 'error');
        } finally {
            spinner?.classList.add('d-none');
            if (btn) btn.disabled = (window.isActiveVersion === false);
        }
    },
    
    /**
     * Save the current mapping - uses the correct API endpoints
     */
    saveMapping: async function() {
        if (!this.currentItem) return;
        
        const { type, uri, name, label } = this.currentItem;
        const saveBtn = document.getElementById('manualSavePanelBtn');
        const originalHtml = saveBtn.innerHTML;
        saveBtn.innerHTML = '<span class="spinner-border spinner-border-sm"></span>';
        saveBtn.disabled = true;
        
        try {
            if (type === 'entity') {
                const sqlQuery = document.getElementById('epSqlQuery')?.value?.trim();
                
                if (!sqlQuery) {
                    showNotification('Please enter a SQL query first', 'warning');
                    saveBtn.innerHTML = originalHtml;
                    saveBtn.disabled = false;
                    return;
                }
                if (!EntityPanelState.idColumn) {
                    showNotification('Please assign an ID column first', 'warning');
                    saveBtn.innerHTML = originalHtml;
                    saveBtn.disabled = false;
                    return;
                }

                const existingMapping = MappingState.config.entities.find(
                    m => m.ontology_class === uri
                );
                const excludedAttributes = EntityPanelState.excludedAttributes || [];
                const attributeMappings = Object.fromEntries(
                    Object.entries(EntityPanelState.attributeMappings || {})
                        .filter(([attr]) => !excludedAttributes.includes(attr))
                );
                
                const mapping = {
                    ...existingMapping,
                    ontology_class: uri,
                    ontology_class_label: label || name,
                    sql_query: sqlQuery,
                    id_column: EntityPanelState.idColumn,
                    label_column: EntityPanelState.labelColumn || '',
                    attribute_mappings: attributeMappings,
                    excluded_attributes: excludedAttributes
                };
                
                const response = await fetch('/mapping/entity/add', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(mapping),
                    credentials: 'same-origin'
                });
                
                const result = await response.json();
                if (!result.success) {
                    throw new Error(result.message || 'Failed to save');
                }
                
                // Update local state
                const existingIdx = MappingState.config.entities.findIndex(m => m.ontology_class === uri);
                if (existingIdx >= 0) {
                    MappingState.config.entities[existingIdx] = result.mapping || mapping;
                } else {
                    MappingState.config.entities.push(result.mapping || mapping);
                }
            } else {
                const sqlQuery = document.getElementById('rpSqlQuery')?.value?.trim();
                
                if (!sqlQuery) {
                    showNotification('Please enter a SQL query first', 'warning');
                    saveBtn.innerHTML = originalHtml;
                    saveBtn.disabled = false;
                    return;
                }
                if (!RelPanelState.sourceIdColumn || !RelPanelState.targetIdColumn) {
                    showNotification('Please assign source and target ID columns first', 'warning');
                    saveBtn.innerHTML = originalHtml;
                    saveBtn.disabled = false;
                    return;
                }

                const existingMapping = MappingState.config.relationships.find(
                    m => m.property === uri
                );
                const ontologyProperty = MappingState.loadedOntology?.properties?.find(
                    p => p.uri === uri
                );
                const excludedAttributes = RelPanelState.excludedAttributes || [];
                const attributeMappings = Object.fromEntries(
                    Object.entries(RelPanelState.attributeMappings || {})
                        .filter(([attr]) => !excludedAttributes.includes(attr))
                );
                
                const mapping = {
                    ...existingMapping,
                    property: uri,
                    property_label: label || name,
                    sql_query: sqlQuery,
                    source_id_column: RelPanelState.sourceIdColumn,
                    target_id_column: RelPanelState.targetIdColumn,
                    attribute_mappings: attributeMappings,
                    excluded_attributes: excludedAttributes,
                    direction: existingMapping?.direction || ontologyProperty?.direction || 'forward'
                };
                
                const response = await fetch('/mapping/relationship/add', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(PropertyPairs.toServer(mapping, MappingState.loadedOntology)),
                    credentials: 'same-origin'
                });
                
                const result = await response.json();
                if (!result.success) {
                    throw new Error(result.message || 'Failed to save');
                }
                
                // Update local state
                const saved = { ...(result.mapping || mapping), property: uri };
                const existingIdx = MappingState.config.relationships.findIndex(m => m.property === uri);
                if (existingIdx >= 0) {
                    MappingState.config.relationships[existingIdx] = saved;
                } else {
                    MappingState.config.relationships.push(saved);
                }
            }
            
            // Refresh the tree to reflect changes
            this.refresh();
            
            showNotification('Mapping applied', 'success', 2000);
        } catch (error) {
            showNotification('Error: ' + error.message, 'error');
        } finally {
            saveBtn.innerHTML = originalHtml;
            saveBtn.disabled = true;
        }
    }
};

// The List tab (Prepare → List) is initialised by MappingStudioTabs._onShown (mapping-design.js).

/**
 * Toolbar / panel controls: data-action delegation (no inline onclick in templates).
 */
(function initManualActionDelegation() {
    function bind() {
        const root = document.getElementById('mappingStudioListRoot')
            || document.getElementById('manual-section');
        if (!root || root.dataset.manualActionsBound === '1') return;
        root.dataset.manualActionsBound = '1';
        root.addEventListener('click', function (e) {
            const el = e.target.closest('[data-action]');
            if (!el || !root.contains(el)) return;
            const action = el.dataset.action;
            switch (action) {
                case 'manual-expand-all':
                    ManualModule.expandAll();
                    break;
                case 'manual-collapse-all':
                    ManualModule.collapseAll();
                    break;
                case 'manual-refresh':
                    ManualModule.refresh();
                    break;
                default:
                    break;
            }
        });
    }
    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', bind);
    } else {
        bind();
    }
})();
