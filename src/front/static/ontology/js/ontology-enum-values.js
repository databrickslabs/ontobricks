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
        if (values.length) stored.enumValues = values;
        return stored;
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
        const kept = {};
        const values = this.clean(attr.enumValues);
        if (values.length) kept.enumValues = values;
        if (attr.inherited) {
            kept.inherited = true;
            if (attr.inheritedFrom) kept.inheritedFrom = attr.inheritedFrom;
        }
        return kept;
    },

    /** Button that opens the values of one attribute row. */
    toggleHtml(attr, kind, idx, readOnly) {
        const count = this.clean(attr.enumValues).length;
        if (!count && (readOnly || !this.supported(attr))) return '';
        const title = count ? `Allowed values (${count})` : 'Restrict to a list of allowed values';
        return `<button type="button" class="btn btn-sm btn-outline-secondary py-0 px-1 panel-enum-toggle" onclick="toggleSharedAttributeValues('${kind}', ${idx})" title="${title}" aria-label="${title}" aria-expanded="${!!attr.enumOpen}" data-panel-passive><i class="bi bi-list-check"></i>${count ? ` ${count}` : ''}</button>`;
    },

    /** Values block shown under an open attribute row. */
    bodyHtml(attr, idx, readOnly) {
        if (!attr.enumOpen) return '';
        const rows = attr.enumValues || [];
        return `<div class="panel-enum">${readOnly
            ? rows.map(row => this._readOnlyRow(row)).join('')
            : `<div class="panel-enum-hint">Only these values are valid. Upper and lower case matter.</div>
               ${rows.map((row, valueIdx) => this._editRow(row, idx, valueIdx)).join('')}
               <button type="button" class="btn btn-link btn-sm p-0" onclick="addSharedAttributeValue(${idx})"><i class="bi bi-plus"></i> Add a value</button>`}</div>`;
    },

    _readOnlyRow(row) {
        const meta = [row.label, row.notation, row.definition].filter(Boolean).join(' · ');
        return `<div class="panel-enum-view"><code>${escapeHtml(row.value)}</code>${meta ? ` <span class="panel-item-meta">${escapeHtml(meta)}</span>` : ''}</div>`;
    },

    _editRow(row, idx, valueIdx) {
        const input = (field, text) => `<input type="text" class="form-control form-control-sm" value="${escapeHtml(row[field] || '')}" placeholder="${text}" aria-label="${text}" onchange="updateSharedAttributeValue(${idx}, ${valueIdx}, '${field}', this.value)">`;
        return `<div class="panel-enum-row">
            ${input('value', 'Value')}${input('label', 'Label')}
            <button type="button" class="btn btn-sm btn-outline-danger py-0 px-1" onclick="removeSharedAttributeValue(${idx}, ${valueIdx})" title="Remove value" aria-label="Remove value"><i class="bi bi-x"></i></button>
            ${input('notation', 'Notation')}${input('definition', 'Definition')}
        </div>`;
    },
};
