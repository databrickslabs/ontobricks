/**
 * OntoBricks — ontology-code-lists.js
 * Reusable code lists (#364): the lookup used by the attribute picker and the
 * Studio section "Code lists".
 *
 * `CodeLists` is a cache of the context's lists with pure helpers (no DOM).
 * `CodeListsModule` drives the section: table, create/edit/delete, SKOS
 * import and export. Every write is refused server-side as well; the UI only
 * hides the controls for read-only users.
 */
window.CodeLists = {
    _cache: [],
    loaded: false,
    _pending: null,

    cached() {
        return this._cache;
    },

    find(uri) {
        return this._cache.find(entry => entry.uri === uri) || null;
    },

    /** Values of a list read through `field` ("notation" or "label"), as the server resolves them. */
    values(list, field) {
        if (!list) return [];
        const key = field === 'label' ? 'label' : 'notation';
        const seen = new Set();
        const out = [];
        (list.concepts || []).forEach(concept => {
            const value = String(concept[key] ?? '').trim();
            if (value && !seen.has(value)) {
                seen.add(value);
                out.push(value);
            }
        });
        return out;
    },

    /** Fetch the lists once; concurrent callers share the same request. */
    ensureLoaded() {
        if (this.loaded) return Promise.resolve(this._cache);
        if (!this._pending) {
            this._pending = this.load().finally(() => { this._pending = null; });
        }
        return this._pending;
    },

    async load() {
        const resp = await fetch('/ontology/code-lists/list', { credentials: 'same-origin' });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok || data.success === false) {
            throw new Error(data.message || 'Could not load code lists');
        }
        this._cache = Array.isArray(data.code_lists) ? data.code_lists : [];
        this.loaded = true;
        return this._cache;
    },

    /** Forget the cache after a write so the next read goes to the server. */
    invalidate() {
        this.loaded = false;
    },
};

window.CodeListsModule = {
    _bound: false,
    /** List being edited in the modal: a deep copy, saved on confirm. */
    draft: null,
    draftIsNew: false,
    /** Global default Base URI from Settings (`GET /settings/get-base-uri`). */
    _defaultBaseUri: '',
    _uriCustomized: false,

    init() {
        this._bindOnce();
        this.applyWriteGate();
        this._loadDefaultBaseUri();
        this.refresh();
    },

    async _loadDefaultBaseUri() {
        try {
            const resp = await fetch('/settings/get-base-uri', { credentials: 'same-origin' });
            const data = await resp.json().catch(() => ({}));
            if (resp.ok && data.success && data.base_uri) {
                this._defaultBaseUri = String(data.base_uri).trim();
                if (this.draft && this.draftIsNew && !this._uriCustomized) {
                    this._syncAutoUri();
                }
            }
        } catch (_) {
            // Non-blocking: server still mints from the global default when URI is left blank.
        }
    },

    _mintDefaultUri(label) {
        const base = (this._defaultBaseUri || '').trim();
        const slug = String(label || '').trim().replace(/[^A-Za-z0-9_-]+/g, '_').replace(/^_+|_+$/g, '');
        if (!base || !slug) return '';
        const ns = (base.endsWith('#') || base.endsWith('/')) ? base : `${base}#`;
        return `${ns}CodeList/${slug}`;
    },

    _syncAutoUri() {
        if (!this.draft || !this.draftIsNew || this._uriCustomized) return;
        const minted = this._mintDefaultUri(this.draft.label);
        this.draft.uri = minted;
        const input = document.getElementById('codeListUri');
        if (input) input.value = minted;
    },

    /** Same rule as the entity panels (`_canEditOntologyPanel`); the server checks it again. */
    _canEdit() {
        if (window.OB && typeof window.OB.canEditOntology === 'function') {
            return !!window.OB.canEditOntology();
        }
        return window.isActiveVersion !== false;
    },

    /** Write controls follow the same gate as the rest of the Studio. */
    applyWriteGate() {
        const editable = this._canEdit();
        ['codeListNewBtn', 'codeListImportBtn'].forEach(id => {
            const el = document.getElementById(id);
            if (el) el.disabled = !editable;
        });
        this.renderRows();
    },

    _bindOnce() {
        if (this._bound) return;
        this._bound = true;
        const rows = document.getElementById('codeListRows');
        if (rows) {
            rows.addEventListener('click', event => {
                const button = event.target.closest('[data-action]');
                if (!button || button.disabled) return;
                const uri = button.getAttribute('data-uri') || '';
                if (button.dataset.action === 'edit') this.openEdit(uri);
                if (button.dataset.action === 'delete') this.remove(uri);
            });
        }
        const concepts = document.getElementById('codeListConcepts');
        if (concepts) {
            concepts.addEventListener('input', event => {
                const field = event.target.getAttribute('data-field');
                const index = Number(event.target.closest('tr')?.getAttribute('data-index'));
                if (field && this.draft?.concepts?.[index]) {
                    this.draft.concepts[index][field] = event.target.value;
                }
            });
            concepts.addEventListener('click', event => {
                const button = event.target.closest('[data-action="remove-concept"]');
                if (!button) return;
                const index = Number(button.closest('tr')?.getAttribute('data-index'));
                this.draft.concepts.splice(index, 1);
                this.renderDraftConcepts();
            });
        }
        document.getElementById('codeListLabel')?.addEventListener('input', event => {
            if (!this.draft) return;
            this.draft.label = event.target.value;
            this._syncAutoUri();
        });
        document.getElementById('codeListDescription')?.addEventListener('input', event => {
            if (this.draft) this.draft.description = event.target.value;
        });
        document.getElementById('codeListUri')?.addEventListener('input', event => {
            if (!this.draft || !this.draftIsNew) return;
            this._uriCustomized = true;
            this.draft.uri = event.target.value;
        });
        document.getElementById('codeListAddConcept')?.addEventListener('click', () => {
            if (!this.draft) return;
            this.draft.concepts.push({ label: '', notation: '', definition: '' });
            this.renderDraftConcepts();
        });
        document.getElementById('codeListSave')?.addEventListener('click', () => this.save());
        document.getElementById('codeListImportRun')?.addEventListener('click', () => this.runImport());
    },

    async refresh() {
        try {
            await CodeLists.ensureLoaded();
        } catch (error) {
            const body = document.getElementById('codeListRows');
            if (body) body.innerHTML = `<tr><td colspan="4" class="text-danger small">${escapeHtml(error.message)}</td></tr>`;
            return;
        }
        this.renderRows();
    },

    renderRows() {
        const body = document.getElementById('codeListRows');
        if (!body) return;
        const lists = CodeLists.cached();
        const empty = document.getElementById('codeListEmpty');
        if (empty) empty.hidden = lists.length > 0;
        const editable = this._canEdit();
        body.innerHTML = lists.map(entry => {
            const users = entry.used_by || [];
            const usage = users.length
                ? users.map(name => `<code>${escapeHtml(name)}</code>`).join(' ')
                : '<span class="text-muted">Not used</span>';
            const uri = escapeHtml(entry.uri);
            const deleteTitle = users.length ? 'In use: detach the attributes first' : 'Delete list';
            return `<tr>
                <td><strong>${escapeHtml(entry.label || entry.uri)}</strong>
                    <div class="small text-muted text-break">${uri}</div></td>
                <td>${(entry.concepts || []).length}</td>
                <td>${usage}</td>
                <td class="text-end text-nowrap">
                    <button type="button" class="btn btn-sm btn-outline-secondary" data-action="edit" data-uri="${uri}"
                            ${editable ? '' : 'disabled'}>Edit</button>
                    <button type="button" class="btn btn-sm btn-outline-danger" data-action="delete" data-uri="${uri}"
                            title="${deleteTitle}" aria-label="${deleteTitle}"
                            ${editable && !users.length ? '' : 'disabled'}><i class="bi bi-trash"></i></button>
                </td>
            </tr>`;
        }).join('');
        this._applyFilter();
    },

    _applyFilter() {
        const search = document.getElementById('codeListSearch');
        if (search && search.value) search.dispatchEvent(new Event('input'));
    },

    /** Create a list: IRI defaults to the global Base URI + name, editable in the modal. */
    openNew() {
        if (!this._canEdit()) return;
        this.draft = { uri: '', label: '', description: '', concepts: [] };
        this.draftIsNew = true;
        this._uriCustomized = false;
        if (!this._defaultBaseUri) this._loadDefaultBaseUri();
        this._openModal('New code list');
    },

    openEdit(uri) {
        const entry = CodeLists.find(uri);
        if (!entry || !this._canEdit()) return;
        this.draft = JSON.parse(JSON.stringify(entry));
        this.draftIsNew = false;
        this._uriCustomized = true;
        this._openModal(`Edit ${entry.label || 'code list'}`);
    },

    _openModal(title) {
        document.getElementById('codeListModalTitle').textContent = title;
        document.getElementById('codeListLabel').value = this.draft.label || '';
        document.getElementById('codeListDescription').value = this.draft.description || '';
        const uriInput = document.getElementById('codeListUri');
        if (uriInput) {
            uriInput.value = this.draft.uri || '';
            uriInput.readOnly = !this.draftIsNew;
        }
        const uriHint = document.getElementById('codeListUriHint');
        if (uriHint) {
            uriHint.textContent = this.draftIsNew
                ? 'Defaults to the global Base URI (Settings) and the name; you can edit it before saving.'
                : 'IRI cannot be changed after creation so attribute references stay intact.';
        }
        this._showError('');
        this.renderDraftConcepts();
        bootstrap.Modal.getOrCreateInstance(document.getElementById('codeListModal')).show();
    },

    renderDraftConcepts() {
        const body = document.getElementById('codeListConcepts');
        if (!body || !this.draft) return;
        const cell = (field, text, placeholder) =>
            `<input type="text" class="form-control form-control-sm" data-field="${field}"
                    value="${escapeHtml(text || '')}" placeholder="${placeholder}" aria-label="${placeholder}">`;
        body.innerHTML = this.draft.concepts.map((concept, index) => `
            <tr data-index="${index}">
                <td>${cell('label', concept.label, 'Label')}</td>
                <td>${cell('notation', concept.notation, 'Notation')}</td>
                <td>${cell('definition', concept.definition, 'Definition')}</td>
                <td><button type="button" class="btn btn-sm btn-outline-danger py-0 px-1"
                            data-action="remove-concept" title="Remove concept" aria-label="Remove concept">
                        <i class="bi bi-x"></i></button></td>
            </tr>`).join('');
    },

    _showError(message) {
        const box = document.getElementById('codeListError');
        if (!box) return;
        box.textContent = message;
        box.hidden = !message;
    },

    async save() {
        if (!this.draft) return;
        const label = (this.draft.label || '').trim();
        if (!label) {
            this._showError('A code list needs a name.');
            return;
        }
        const payload = {
            label,
            description: (this.draft.description || '').trim(),
            concepts: this.draft.concepts,
        };
        const uri = (this.draft.uri || '').trim();
        if (uri) payload.uri = uri;
        const result = await this._post('/ontology/code-lists/save', {
            code_list: payload,
            create: this.draftIsNew,
        });
        if (!result.ok) {
            this._showError(result.message);
            return;
        }
        bootstrap.Modal.getOrCreateInstance(document.getElementById('codeListModal')).hide();
        CodeLists.invalidate();
        showNotification(`Code list "${label}" saved`, 'success');
        await this.refresh();
    },

    async remove(uri) {
        const entry = CodeLists.find(uri);
        if (!entry || !this._canEdit()) return;
        const confirmed = await showConfirmDialog({
            title: 'Delete code list',
            message: `Delete the code list "${entry.label || uri}"?`,
            confirmText: 'Delete',
            confirmClass: 'btn-danger',
            icon: 'trash',
        });
        if (!confirmed) return;
        const result = await this._post('/ontology/code-lists/delete', { uri });
        if (!result.ok) {
            showNotification(result.message, 'error');
            return;
        }
        CodeLists.invalidate();
        showNotification('Code list deleted', 'success');
        await this.refresh();
    },

    openImport() {
        if (!this._canEdit()) return;
        const file = document.getElementById('codeListFile');
        if (file) file.value = '';
        document.getElementById('codeListImportReport').hidden = true;
        bootstrap.Modal.getOrCreateInstance(document.getElementById('codeListImportModal')).show();
    },

    /** Read the chosen SKOS file and merge it into the context. */
    async runImport() {
        const file = document.getElementById('codeListFile')?.files?.[0];
        if (!file) {
            showNotification('Choose a SKOS file first', 'warning');
            return;
        }
        const format = this._formatFor(file.name);
        const content = await file.text();
        const result = await this._post('/ontology/code-lists/import', { content, format });
        const report = document.getElementById('codeListImportReport');
        if (!result.ok) {
            report.className = 'alert alert-danger small';
            report.textContent = result.message;
            report.hidden = false;
            return;
        }
        const r = result.data.report || {};
        report.className = 'alert alert-success small';
        report.textContent = `Imported ${r.code_lists || 0} code list(s) and ${r.concepts || 0} concept(s)`
            + (r.skipped_concepts ? `, ${r.skipped_concepts} concept(s) skipped (no label or notation)` : '') + '.';
        report.hidden = false;
        CodeLists.invalidate();
        await this.refresh();
    },

    _formatFor(name) {
        const lower = String(name || '').toLowerCase();
        if (lower.endsWith('.rdf') || lower.endsWith('.xml')) return 'xml';
        if (lower.endsWith('.jsonld') || lower.endsWith('.json')) return 'json-ld';
        if (lower.endsWith('.nt')) return 'nt';
        if (lower.endsWith('.n3')) return 'n3';
        return 'turtle';
    },

    /** Download every list as SKOS. The format comes from the section's select. */
    async exportLists() {
        const format = document.getElementById('codeListExportFormat')?.value || 'turtle';
        const resp = await fetch(`/ontology/code-lists/export?format=${encodeURIComponent(format)}`,
            { credentials: 'same-origin' });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok || data.success === false) {
            showNotification(data.message || 'Export failed', 'error');
            return;
        }
        const extension = { turtle: 'ttl', xml: 'rdf', 'json-ld': 'jsonld', nt: 'nt', n3: 'n3' }[format] || 'ttl';
        const url = URL.createObjectURL(new Blob([data.content], { type: 'text/plain' }));
        const link = document.createElement('a');
        link.href = url;
        link.download = `code-lists.${extension}`;
        document.body.appendChild(link);
        link.click();
        link.remove();
        URL.revokeObjectURL(url);
    },

    /** POST JSON; resolves to `{ok, message, data}` and never throws. */
    async _post(url, body) {
        try {
            const resp = await fetch(url, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify(body),
            });
            const data = await resp.json().catch(() => ({}));
            if (!resp.ok || data.success === false) {
                return { ok: false, message: data.message || `Request failed (${resp.status})`, data };
            }
            return { ok: true, message: data.message || '', data };
        } catch (error) {
            return { ok: false, message: error.message || 'Network error', data: {} };
        }
    },
};
