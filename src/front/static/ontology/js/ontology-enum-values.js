/**
 * OntoBricks — ontology-enum-values.js
 * Allowed values of an enumeration attribute: panel buffer, storage and markup.
 *
 * Kept free of panel state so the same rules serve the editor, the read-only
 * views and the OWL import.
 */
window.EnumValues = {
    FIELDS: ['value', 'label', 'notation', 'definition'],

    _NON_TEXT: new Set(['integer', 'int', 'number', 'decimal', 'float', 'double', 'boolean',
        'bool', 'date', 'datetime', 'time', 'uri', 'url', 'anyuri']),

    /** Allowed values are text, so typed attributes do not offer them. */
    supported(attr) {
        const type = String(attr.range || attr.type || '').replace(/^xsd:/, '').toLowerCase();
        return !this._NON_TEXT.has(type);
    },

    /** Storable entries: blanks and repeated values are left out. */
    clean(rows) {
        const seen = new Set();
        return (Array.isArray(rows) ? rows : []).reduce((kept, row) => {
            const entry = typeof row === 'string' ? { value: row } : (row || {});
            const value = String(entry.value ?? '');
            if (!value.trim() || seen.has(value)) return kept;
            seen.add(value);
            const stored = { value };
            this.FIELDS.slice(1).forEach(field => {
                const text = String(entry[field] ?? '').trim();
                if (text) stored[field] = text;
            });
            kept.push(stored);
            return kept;
        }, []);
    },

    /** The first value entered twice, or null. */
    duplicate(rows) {
        const seen = new Set();
        for (const { value } of rows || []) {
            if (!value || !value.trim()) continue;
            if (seen.has(value)) return value;
            seen.add(value);
        }
        return null;
    },

    /** Editable copy of a stored attribute (a plain string in older ontologies). */
    toPanel(attr) {
        if (typeof attr === 'string') return { name: attr };
        const copy = JSON.parse(JSON.stringify(attr));
        copy.name = copy.name || copy.localName || '';
        if (copy.enumValues) copy.enumValues = this.clean(copy.enumValues);
        return copy;
    },

    /** Attribute to store: every known field, without the panel's own state. */
    toStored(attr) {
        const { inherited, inheritedFrom, enumOpen, enumValues, ...stored } = attr;
        stored.name = attr.name.trim();
        stored.localName = stored.name;
        const values = this.clean(enumValues);
        // A code list replaces the inline values: the server refuses both at once.
        if (values.length && !stored.codeListUri) stored.enumValues = values;
        return stored;
    },

    /** Code-list reference of an attribute, or {} when it uses its own values (#364). */
    refs(attr) {
        if (!attr || !attr.codeListUri) return {};
        return {
            codeListUri: attr.codeListUri,
            codeListValueField: attr.codeListValueField === 'label' ? 'label' : 'notation',
        };
    },

    /** Values of a code-list attribute, read through its chosen field. */
    codeListValues(attr) {
        if (!attr || !attr.codeListUri || typeof CodeLists === 'undefined') return [];
        return CodeLists.values(CodeLists.find(attr.codeListUri), attr.codeListValueField);
    },

    /** Rename in the buffer. The URI and label belonged to the old name. */
    rename(attr, name) {
        if (attr.name === name) return;
        attr.name = name;
        delete attr.uri;
        delete attr.label;
    },

    /** Fields an imported attribute must keep besides its name and range. */
    carried(attr) {
        const kept = { ...this.refs(attr) };
        const values = this.clean(attr.enumValues);
        if (!kept.codeListUri && values.length) kept.enumValues = values;
        if (attr.inherited) {
            kept.inherited = true;
            if (attr.inheritedFrom) kept.inheritedFrom = attr.inheritedFrom;
        }
        return kept;
    },

    /** Number of allowed values an attribute row shows: its list's, or its own. */
    _count(attr) {
        return attr.codeListUri ? this.codeListValues(attr).length : this.clean(attr.enumValues).length;
    },

    /** Button that opens the values of one attribute row. */
    toggleHtml(attr, kind, idx, readOnly) {
        const count = this._count(attr);
        if (!count && !attr.codeListUri && (readOnly || !this.supported(attr))) return '';
        const title = count ? `Allowed values (${count})` : 'Restrict to a list of allowed values';
        return `<button type="button" class="btn btn-sm btn-outline-secondary py-0 px-1 panel-enum-toggle" onclick="toggleSharedAttributeValues('${kind}', ${idx})" title="${title}" aria-label="${title}" aria-expanded="${!!attr.enumOpen}" data-panel-passive><i class="bi bi-list-check"></i>${count ? ` ${count}` : ''}</button>`;
    },

    /** Values block shown under an open attribute row. */
    bodyHtml(attr, idx, readOnly) {
        if (!attr.enumOpen) return '';
        if (attr.codeListUri) {
            return `<div class="panel-enum">${this._sourceHtml(attr, idx, readOnly)}${this._codeListHtml(attr, idx, readOnly)}</div>`;
        }
        const rows = attr.enumValues || [];
        return `<div class="panel-enum">${readOnly
            ? rows.map(row => this._readOnlyRow(row)).join('')
            : `${this._sourceHtml(attr, idx, readOnly)}<div class="panel-enum-hint">Only these values are valid. Upper and lower case matter.</div>
               ${rows.map((row, valueIdx) => this._editRow(row, idx, valueIdx)).join('')}
               <button type="button" class="btn btn-link btn-sm p-0" onclick="addSharedAttributeValue(${idx})"><i class="bi bi-plus"></i> Add a value</button>`}</div>`;
    },

    /** Switch between the attribute's own values and a shared code list (editable, text attributes). */
    _sourceHtml(attr, idx, readOnly) {
        if (readOnly || !(this.supported(attr) || attr.codeListUri)) return '';
        const isCode = !!attr.codeListUri;
        return `<div class="btn-group btn-group-sm panel-enum-source mb-2" role="group" aria-label="Source of allowed values">
            <button type="button" class="btn btn-outline-secondary${isCode ? '' : ' active'}" aria-pressed="${!isCode}" onclick="setSharedAttributeSource(${idx}, 'inline')">Own values</button>
            <button type="button" class="btn btn-outline-secondary${isCode ? ' active' : ''}" aria-pressed="${isCode}" onclick="setSharedAttributeSource(${idx}, 'codelist')">Code list</button>
        </div>`;
    },

    /** List picker, notation/label picker and preview of a code-list attribute. */
    _codeListHtml(attr, idx, readOnly) {
        const list = CodeLists.find(attr.codeListUri);
        const field = attr.codeListValueField === 'label' ? 'label' : 'notation';
        const values = this.codeListValues(attr);
        if (readOnly) {
            const name = list ? list.label : attr.codeListUri;
            return `<div class="panel-enum-view">Code list <strong>${escapeHtml(name)}</strong>, read as ${field}</div>${this._previewHtml(values, list)}`;
        }
        const options = CodeLists.cached().map(entry =>
            `<option value="${escapeHtml(entry.uri)}" ${entry.uri === attr.codeListUri ? 'selected' : ''}>${escapeHtml(entry.label || entry.uri)}</option>`);
        if (!list) {
            options.unshift(`<option value="${escapeHtml(attr.codeListUri)}" selected>Missing list: ${escapeHtml(attr.codeListUri)}</option>`);
        }
        return `<div class="panel-enum-codelist">
            <select class="form-select form-select-sm mb-1" aria-label="Code list" onchange="setSharedAttributeCodeList(${idx}, this.value)">${options.join('')}</select>
            <select class="form-select form-select-sm mb-2" aria-label="Value read from" onchange="setSharedAttributeCodeListField(${idx}, this.value)">
                <option value="notation" ${field === 'notation' ? 'selected' : ''}>Notation</option>
                <option value="label" ${field === 'label' ? 'selected' : ''}>Label</option>
            </select>
            ${this._previewHtml(values, list)}
        </div>`;
    },

    /** The values a code-list attribute accepts, as read-only chips. */
    _previewHtml(values, list) {
        if (!list) return '<div class="panel-enum-hint">This list is not defined in this context.</div>';
        if (!values.length) return '<div class="panel-enum-hint">This list has no values for the chosen field.</div>';
        return `<div class="panel-enum-hint">${values.length} allowed value(s):</div>
            <div class="panel-enum-view">${values.map(value => `<code>${escapeHtml(value)}</code>`).join(' ')}</div>`;
    },

    _readOnlyRow(row) {
        const meta = [row.label, row.notation, row.definition].filter(Boolean).join(' · ');
        return `<div class="panel-enum-view"><code>${escapeHtml(row.value)}</code>${meta ? ` <span class="panel-item-meta">${escapeHtml(meta)}</span>` : ''}</div>`;
    },

    _editRow(row, idx, valueIdx) {
        const meta = this.FIELDS.slice(1).map(f => (row[f] || '').trim()).filter(Boolean);
        const hasMeta = meta.length > 0;
        const isOpen = !!row._detailsOpen;
        const fieldRow = (field, label, placeholder) => `<label class="panel-enum-field">
            <span>${label}</span>
            <input type="text" class="form-control form-control-sm" value="${escapeHtml(row[field] || '')}" placeholder="${placeholder}" aria-label="${label}" onchange="updateSharedAttributeValue(${idx}, ${valueIdx}, '${field}', this.value)">
        </label>`;
        const summary = !isOpen && hasMeta
            ? `<div class="panel-enum-summary" title="${escapeHtml(meta.join(' · '))}">${escapeHtml(meta.join(' · '))}</div>`
            : '';
        const details = isOpen
            ? `<div class="panel-enum-details">
                ${fieldRow('label', 'Label', 'Human-readable label')}
                ${fieldRow('notation', 'Notation', 'Short code (e.g. ISO)')}
                ${fieldRow('definition', 'Definition', 'Meaning or business rule')}
            </div>`
            : '';
        return `<div class="panel-enum-row">
            <div class="panel-enum-main">
                <input type="text" class="form-control form-control-sm panel-enum-value-input" value="${escapeHtml(row.value || '')}" placeholder="Value (required)" aria-label="Value" onchange="updateSharedAttributeValue(${idx}, ${valueIdx}, 'value', this.value)">
                <button type="button" class="btn btn-sm btn-outline-secondary py-0 px-1 panel-enum-details-toggle${hasMeta ? ' has-meta' : ''}${isOpen ? ' active' : ''}" onclick="toggleSharedAttributeValueDetails(${idx}, ${valueIdx})" title="${isOpen ? 'Hide details' : 'Edit label, notation & definition'}" aria-label="Toggle value details" aria-expanded="${isOpen}" data-panel-passive><i class="bi bi-${isOpen ? 'chevron-up' : 'sliders'}"></i></button>
                <button type="button" class="btn btn-sm btn-outline-danger py-0 px-1" onclick="removeSharedAttributeValue(${idx}, ${valueIdx})" title="Remove value" aria-label="Remove value"><i class="bi bi-x"></i></button>
            </div>
            ${summary}${details}
        </div>`;
    },
};
