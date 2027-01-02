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
        ['codeListNewBtn'].forEach(id => {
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
        document.getElementById('codeListLoadFromUc')?.addEventListener('click', () => {
            if (window.CodeListUcWizard) window.CodeListUcWizard.open();
        });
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

/**
 * 4-step wizard to load distinct values from a Unity Catalog table into the
 * currently open code list draft (create or merge).
 */
window.CodeListUcWizard = {
    _bound: false,
    step: 1,
    columns: [],
    previewRows: [],
    exceeded: false,
    selected: new Set(),

    open() {
        if (!CodeListsModule._canEdit() || !CodeListsModule.draft) return;
        this._bindOnce();
        this.step = 1;
        this.columns = [];
        this.previewRows = [];
        this.exceeded = false;
        this.selected = new Set();
        this._showError('');
        this._renderStep();
        bootstrap.Modal.getOrCreateInstance(document.getElementById('codeListUcWizardModal')).show();
        this._loadCatalogs();
    },

    _bindOnce() {
        if (this._bound) return;
        this._bound = true;
        document.getElementById('ucWizCatalog')?.addEventListener('change', e => this._loadSchemas(e.target.value));
        document.getElementById('ucWizSchema')?.addEventListener('change', e => this._loadTables(e.target.value));
        document.getElementById('ucWizBack')?.addEventListener('click', () => this._goStep(this.step - 1));
        document.getElementById('ucWizNext')?.addEventListener('click', () => this._next());
        document.getElementById('ucWizApply')?.addEventListener('click', () => this._apply());
        document.getElementById('ucWizSelectAll')?.addEventListener('click', () => this._toggleAll(true));
        document.getElementById('ucWizSelectNone')?.addEventListener('click', () => this._toggleAll(false));
        document.getElementById('ucWizPreviewBody')?.addEventListener('change', e => {
            const cb = e.target.closest('input[type="checkbox"][data-idx]');
            if (!cb) return;
            const idx = Number(cb.dataset.idx);
            if (cb.checked) this.selected.add(idx);
            else this.selected.delete(idx);
            this._updatePreviewCount();
        });
    },

    _showError(msg) {
        const el = document.getElementById('ucWizError');
        if (!el) return;
        el.textContent = msg || '';
        el.hidden = !msg;
    },

    _goStep(n) {
        this.step = Math.max(1, Math.min(4, n));
        this._showError('');
        this._renderStep();
    },

    _renderStep() {
        for (let i = 1; i <= 4; i++) {
            const pane = document.getElementById(`ucWizPane${i}`);
            if (pane) pane.hidden = i !== this.step;
        }
        document.querySelectorAll('#ucWizStepper [data-uc-step]').forEach(li => {
            const idx = Number(li.dataset.ucStep);
            li.classList.toggle('active', idx === this.step);
            li.classList.toggle('completed', idx < this.step);
            if (idx === this.step) li.setAttribute('aria-current', 'step');
            else li.removeAttribute('aria-current');
        });
        const back = document.getElementById('ucWizBack');
        const next = document.getElementById('ucWizNext');
        const apply = document.getElementById('ucWizApply');
        if (back) back.hidden = this.step === 1;
        if (next) {
            next.hidden = this.step === 4;
            next.disabled = this.step === 3 && (this.exceeded || !this.previewRows.length);
        }
        if (apply) apply.hidden = this.step !== 4;
    },

    async _loadCatalogs() {
        const sel = document.getElementById('ucWizCatalog');
        const sch = document.getElementById('ucWizSchema');
        const tbl = document.getElementById('ucWizTable');
        if (!sel) return;
        sel.innerHTML = '<option value="">Loading…</option>';
        sel.disabled = true;
        if (sch) { sch.innerHTML = '<option value="">Select catalog first…</option>'; sch.disabled = true; }
        if (tbl) { tbl.innerHTML = '<option value="">Select schema first…</option>'; tbl.disabled = true; }
        try {
            const resp = await fetch('/settings/catalogs', { credentials: 'same-origin' });
            const data = await resp.json().catch(() => ({}));
            const catalogs = data.catalogs || [];
            sel.innerHTML = '<option value="">Select catalog…</option>' +
                catalogs.map(c => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('');
            sel.disabled = false;
        } catch (err) {
            this._showError(err.message || 'Could not load catalogs.');
            sel.innerHTML = '<option value="">Unavailable</option>';
        }
    },

    async _loadSchemas(catalog) {
        const sch = document.getElementById('ucWizSchema');
        const tbl = document.getElementById('ucWizTable');
        if (!sch) return;
        if (tbl) { tbl.innerHTML = '<option value="">Select schema first…</option>'; tbl.disabled = true; }
        if (!catalog) {
            sch.innerHTML = '<option value="">Select catalog first…</option>';
            sch.disabled = true;
            return;
        }
        sch.innerHTML = '<option value="">Loading…</option>';
        sch.disabled = true;
        try {
            const resp = await fetch(`/settings/schemas/${encodeURIComponent(catalog)}`, { credentials: 'same-origin' });
            const data = await resp.json().catch(() => ({}));
            const schemas = data.schemas || [];
            sch.innerHTML = '<option value="">Select schema…</option>' +
                schemas.map(s => `<option value="${escapeHtml(s)}">${escapeHtml(s)}</option>`).join('');
            sch.disabled = false;
        } catch (err) {
            this._showError(err.message || 'Could not load schemas.');
        }
    },

    async _loadTables(schema) {
        const catalog = document.getElementById('ucWizCatalog')?.value || '';
        const tbl = document.getElementById('ucWizTable');
        if (!tbl) return;
        if (!catalog || !schema) {
            tbl.innerHTML = '<option value="">Select schema first…</option>';
            tbl.disabled = true;
            return;
        }
        tbl.innerHTML = '<option value="">Loading…</option>';
        tbl.disabled = true;
        const res = await CodeListsModule._post('/mapping/tables', { catalog, schema });
        if (!res.ok) {
            this._showError(res.message);
            tbl.innerHTML = '<option value="">Unavailable</option>';
            return;
        }
        const tables = res.data.tables || [];
        tbl.innerHTML = '<option value="">Select table or view…</option>' +
            tables.map(t => `<option value="${escapeHtml(t)}">${escapeHtml(t)}</option>`).join('');
        tbl.disabled = false;
    },

    async _next() {
        this._showError('');
        if (this.step === 1) {
            const catalog = document.getElementById('ucWizCatalog')?.value || '';
            const schema = document.getElementById('ucWizSchema')?.value || '';
            const table = document.getElementById('ucWizTable')?.value || '';
            if (!catalog || !schema || !table) {
                this._showError('Select a catalog, schema, and table first.');
                return;
            }
            const res = await CodeListsModule._post('/mapping/table-columns', { catalog, schema, table });
            if (!res.ok) {
                this._showError(res.message);
                return;
            }
            this.columns = res.data.columns || [];
            if (!this.columns.length) {
                this._showError('No columns found for this table.');
                return;
            }
            const summary = document.getElementById('ucWizTableSummary');
            if (summary) summary.textContent = `Source: ${catalog}.${schema}.${table} (${this.columns.length} columns)`;
            const opts = this.columns.map(c => {
                const typeLabel = c.type ? ` (${c.type})` : '';
                return `<option value="${escapeHtml(c.name)}">${escapeHtml(c.name + typeLabel)}</option>`;
            }).join('');
            const valSel = document.getElementById('ucWizValCol');
            const lblSel = document.getElementById('ucWizLabelCol');
            const defSel = document.getElementById('ucWizDefCol');
            if (valSel) valSel.innerHTML = opts;
            if (lblSel) lblSel.innerHTML = '<option value="">— None (reuse value) —</option>' + opts;
            if (defSel) defSel.innerHTML = '<option value="">— None —</option>' + opts;
            this._goStep(2);
            return;
        }
        if (this.step === 2) {
            const valueCol = document.getElementById('ucWizValCol')?.value || '';
            const maxVal = Number(document.getElementById('ucWizMaxValues')?.value || 100);
            if (!valueCol) {
                this._showError('Select a Value column.');
                return;
            }
            if (!Number.isInteger(maxVal) || maxVal < 1 || maxVal > 5000) {
                this._showError('Max distinct values must be between 1 and 5000.');
                return;
            }
            this._goStep(3);
            await this._loadPreview();
            return;
        }
        if (this.step === 3) {
            if (this.exceeded || !this.selected.size) {
                this._showError(this.exceeded ? 'Column exceeds the distinct-value limit.' : 'Select at least one value.');
                return;
            }
            this._buildReview();
            this._goStep(4);
        }
    },

    async _loadPreview() {
        const loading = document.getElementById('ucWizPreviewLoading');
        const wrap = document.getElementById('ucWizPreviewWrap');
        const warn = document.getElementById('ucWizPreviewWarnings');
        if (loading) loading.hidden = false;
        if (wrap) wrap.hidden = true;
        if (warn) warn.hidden = true;

        const payload = {
            catalog: document.getElementById('ucWizCatalog')?.value || '',
            schema: document.getElementById('ucWizSchema')?.value || '',
            table: document.getElementById('ucWizTable')?.value || '',
            value_column: document.getElementById('ucWizValCol')?.value || '',
            label_column: document.getElementById('ucWizLabelCol')?.value || '',
            definition_column: document.getElementById('ucWizDefCol')?.value || '',
            max_values: Number(document.getElementById('ucWizMaxValues')?.value || 100),
            existing_concepts: CodeListsModule.draft?.concepts || [],
        };
        const res = await CodeListsModule._post('/ontology/code-lists/preview-from-table', payload);
        if (loading) loading.hidden = true;
        if (!res.ok) {
            this._showError(res.message);
            return;
        }
        this.previewRows = res.data.values || [];
        this.exceeded = !!res.data.exceeded;
        this.selected = new Set(this.previewRows.map((_, i) => i));

        const warnings = res.data.warnings || [];
        if (warn && warnings.length) {
            warn.innerHTML = warnings.map(w => `<div>${escapeHtml(w)}</div>`).join('');
            warn.hidden = false;
        }
        const body = document.getElementById('ucWizPreviewBody');
        if (body) {
            body.innerHTML = this.previewRows.map((row, idx) => `
                <tr>
                    <td><input type="checkbox" class="form-check-input" data-idx="${idx}" checked></td>
                    <td class="font-monospace">${escapeHtml(row.value)}</td>
                    <td>${escapeHtml(row.label || row.value)}</td>
                    <td class="text-muted small">${escapeHtml(row.definition || '')}</td>
                    <td class="text-end text-muted small">${row.count}</td>
                </tr>`).join('');
        }
        if (wrap) wrap.hidden = !this.previewRows.length;
        this._updatePreviewCount();
        this._renderStep();
    },

    _toggleAll(checked) {
        this.selected = checked ? new Set(this.previewRows.map((_, i) => i)) : new Set();
        document.querySelectorAll('#ucWizPreviewBody input[type="checkbox"][data-idx]').forEach(cb => {
            cb.checked = checked;
        });
        this._updatePreviewCount();
    },

    _updatePreviewCount() {
        const el = document.getElementById('ucWizPreviewCount');
        if (el) el.textContent = `${this.selected.size} of ${this.previewRows.length} distinct value(s) selected`;
        const next = document.getElementById('ucWizNext');
        if (next && this.step === 3) next.disabled = this.exceeded || !this.selected.size;
    },

    _computeMerge() {
        const existing = (CodeListsModule.draft?.concepts || []).map(c => ({ ...c }));
        const byKey = new Map();
        existing.forEach(c => {
            const k = String(c.notation || c.label || '').trim();
            if (k) byKey.set(k, c);
        });
        const matched = new Set();
        const added = [];
        let updated = 0;

        this.previewRows.forEach((row, idx) => {
            if (!this.selected.has(idx)) return;
            const val = String(row.value || '').trim();
            if (!val) return;
            const lbl = String(row.label || '').trim();
            const defn = String(row.definition || '').trim();
            if (byKey.has(val)) {
                matched.add(val);
                const target = byKey.get(val);
                let changed = false;
                if (lbl && lbl !== String(target.label || '').trim()) { target.label = lbl; changed = true; }
                if (defn && defn !== String(target.definition || '').trim()) { target.definition = defn; changed = true; }
                if (changed) updated++;
            } else {
                matched.add(val);
                added.push({ notation: val, label: lbl || val, definition: defn });
            }
        });

        const missing = existing
            .map(c => String(c.notation || c.label || '').trim())
            .filter(k => k && !matched.has(k));

        return {
            concepts: [...existing, ...added],
            addedCount: added.length,
            updatedCount: updated,
            keptCount: existing.length - missing.length,
            missing,
        };
    },

    _buildReview() {
        const merge = this._computeMerge();
        const summary = document.getElementById('ucWizReviewSummary');
        const warn = document.getElementById('ucWizMissingWarning');
        if (summary) {
            summary.innerHTML =
                `<strong>${merge.addedCount}</strong> new concept(s) will be added` +
                (merge.updatedCount ? `, <strong>${merge.updatedCount}</strong> updated` : '') +
                (merge.keptCount ? `, <strong>${merge.keptCount}</strong> unchanged` : '') +
                ` (<strong>${merge.concepts.length}</strong> total).`;
        }
        if (warn) {
            if (merge.missing.length) {
                const shown = merge.missing.slice(0, 8).map(v => `<code>${escapeHtml(v)}</code>`).join(', ');
                const extra = merge.missing.length > 8 ? ` and ${merge.missing.length - 8} more` : '';
                warn.innerHTML = `<strong>${merge.missing.length} existing concept(s) are missing from the table</strong> and will be kept: ${shown}${extra}.`;
                warn.hidden = false;
            } else {
                warn.hidden = true;
            }
        }
    },

    _apply() {
        if (!CodeListsModule.draft) return;
        const merge = this._computeMerge();
        CodeListsModule.draft.concepts = merge.concepts;
        if (CodeListsModule.draftIsNew && !(CodeListsModule.draft.label || '').trim()) {
            const table = document.getElementById('ucWizTable')?.value || '';
            const col = document.getElementById('ucWizValCol')?.value || '';
            const suggested = [table, col].filter(Boolean).join('_');
            if (suggested) {
                CodeListsModule.draft.label = suggested;
                const labelInput = document.getElementById('codeListLabel');
                if (labelInput) labelInput.value = suggested;
                CodeListsModule._syncAutoUri();
            }
        }
        CodeListsModule.renderDraftConcepts();
        bootstrap.Modal.getOrCreateInstance(document.getElementById('codeListUcWizardModal')).hide();
    },
};
