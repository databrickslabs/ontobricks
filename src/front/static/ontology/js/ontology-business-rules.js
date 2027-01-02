/**
 * OntoBricks — ontology-business-rules.js
 * Tabbed Business Rules manager: coordinates Simple (IF/THEN, delegated to
 * IfThenModule) and Complex (SPARQL CONSTRUCT) rules.
 */
window.BusinessRulesModule = {
    _initialized: false,
    _brStaticUiBound: false,
    _ontologyClasses: [],
    _ontologyProperties: [],

    // Rule data per tab
    sparqlRules: [],

    // ── Initialization ───────────────────────────────────────

    async init() {
        if (this._initialized) {
            this._refreshAllBadges();
            return;
        }
        this._initialized = true;

        this._bindBrStaticUiOnce();

        await this._loadOntologyItems();

        const loaders = [
            this._loadRules('sparql_rules'),
        ];
        if (typeof IfThenModule !== 'undefined') {
            IfThenModule.loadOntologyItems();
            loaders.push(IfThenModule.loadRules());
        }
        await Promise.all(loaders);
        this._refreshAllBadges();
    },

    // Standalone entry point for Graph / Simulation (see RuleEditorLoader).
    initStandalone() {
        return this.init();
    },

    _bindBrStaticUiOnce() {
        if (this._brStaticUiBound) return;
        const root = document.getElementById('if-then-section');
        if (!root) return;
        this._brStaticUiBound = true;

        root.addEventListener('click', (e) => {
            const t = e.target.closest('[data-br-action]');
            if (!t || !root.contains(t)) return;
            const act = t.getAttribute('data-br-action');
            if (act === 'add-rule') this.addRuleForActiveTab();
            else if (act === 'auto-generate') this.autoGenerate();
            else if (act === 'suggest-select-all') this.selectAllSuggestions(true);
            else if (act === 'suggest-select-none') this.selectAllSuggestions(false);
            else if (act === 'suggest-accept') this.acceptSuggestions();
            else if (act === 'import-rules') document.getElementById('brImportRulesFile')?.click();
            else if (act === 'sparql-validate') this.sparqlValidate();
            else if (act === 'sparql-save') this.sparqlSave();
            else if (act === 'sparql-preview') this.sparqlRemovalPreview();
            else if (act === 'cra-send') this.craSend();
        });

        // Enter-to-send in the assistant input (Shift+Enter = newline).
        const craInput = document.getElementById('craChatInput');
        if (craInput) {
            craInput.addEventListener('keydown', (e) => {
                if (e.key === 'Enter' && !e.shiftKey) {
                    e.preventDefault();
                    this.craSend();
                }
            });
        }

        // Manual edits to the rule invalidate a pending "Confirm & Save".
        ['sparqlName', 'sparqlDescription', 'sparqlQuery'].forEach((id) => {
            const el = document.getElementById(id);
            if (el) el.addEventListener('input', () => this._craResetSaveConfirm());
        });
        // The query decides the rule type: an edit updates the label and the
        // Preview box, and drops a preview that no longer matches the query.
        document.getElementById('sparqlQuery')?.addEventListener('input', () => this._sparqlQueryChanged());

        // Re-enable the form when the editor closes (it may have been read-only).
        const sparqlModal = document.getElementById('sparqlEditorModal');
        if (sparqlModal) {
            sparqlModal.addEventListener('hidden.bs.modal', () => this._setSparqlReadOnly(false));
        }

        const importFile = document.getElementById('brImportRulesFile');
        if (importFile) {
            importFile.addEventListener('change', (e) => this.importRulesFile(e.target));
        }
    },

    // ── Ontology items (classes / properties for dropdowns) ──

    async _loadOntologyItems() {
        try {
            const resp = await fetch('/ontology/get-loaded-ontology');
            const data = await resp.json();
            if (data.success && data.ontology) {
                this._ontologyClasses = data.ontology.classes || [];
                this._ontologyProperties = data.ontology.properties || [];
            }
        } catch (e) {
            console.error('BusinessRulesModule: failed to load ontology items', e);
        }
    },

    _populateClassSelect(selectId, selected) {
        const sel = document.getElementById(selectId);
        if (!sel) return;
        const first = sel.options[0];
        sel.innerHTML = '';
        sel.appendChild(first);
        for (const c of this._ontologyClasses) {
            const opt = document.createElement('option');
            opt.value = c.name || c.label || '';
            opt.textContent = c.name || c.label || '';
            sel.appendChild(opt);
        }
        if (selected) sel.value = selected;
    },

    _localName(uri) {
        if (!uri) return '';
        const i = Math.max(uri.lastIndexOf('#'), uri.lastIndexOf('/'));
        return i >= 0 ? uri.substring(i + 1) : uri;
    },

    _populatePropertySelect(selectId, selected, filterClassName) {
        const sel = document.getElementById(selectId);
        if (!sel) return;
        const first = sel.options[0];
        sel.innerHTML = '';
        sel.appendChild(first);

        const seen = new Set();
        const addProp = (name, type) => {
            const key = (name || '').toLowerCase();
            if (!key || seen.has(key)) return;
            seen.add(key);
            const opt = document.createElement('option');
            opt.value = name;
            opt.textContent = type ? `${name} (${type})` : name;
            sel.appendChild(opt);
        };

        if (filterClassName) {
            const clsLower = filterClassName.toLowerCase();

            const cls = this._ontologyClasses.find(c =>
                (c.name || '').toLowerCase() === clsLower ||
                this._localName(c.uri || '').toLowerCase() === clsLower
            );
            if (cls && cls.dataProperties) {
                cls.dataProperties.forEach(dp => {
                    addProp(dp.name || dp.localName || this._localName(dp.uri), dp.type || '');
                });
            }

            for (const p of PropertyPairs.expand(this._ontologyProperties)) {
                const dom = (p.domain || '').toLowerCase();
                const domLocal = this._localName(dom).toLowerCase();
                if (dom === clsLower || domLocal === clsLower) {
                    addProp(p.name || p.label || '', p.type || '');
                }
            }
        } else {
            for (const p of PropertyPairs.expand(this._ontologyProperties)) {
                addProp(p.name || p.label || '', p.type || '');
            }
        }

        if (selected) sel.value = selected;
    },

    _getPropertiesForClass(className) {
        if (!className) return this._ontologyProperties;
        const clsLower = className.toLowerCase();
        const seen = new Set();
        const result = [];
        const add = (p) => {
            const key = (p.name || p.label || '').toLowerCase();
            if (!key || seen.has(key)) return;
            seen.add(key);
            result.push(p);
        };

        const cls = this._ontologyClasses.find(c =>
            (c.name || '').toLowerCase() === clsLower ||
            this._localName(c.uri || '').toLowerCase() === clsLower
        );
        if (cls && cls.dataProperties) {
            cls.dataProperties.forEach(dp => {
                add({ name: dp.name || dp.localName || this._localName(dp.uri), type: dp.type || '' });
            });
        }

        for (const p of PropertyPairs.expand(this._ontologyProperties)) {
            const dom = (p.domain || '').toLowerCase();
            const domLocal = this._localName(dom).toLowerCase();
            if (dom === clsLower || domLocal === clsLower) {
                add(p);
            }
        }
        return result;
    },

    // ── Generic CRUD helpers ─────────────────────────────────

    async _loadRules(ruleType) {
        try {
            const resp = await fetch(`/ontology/rules/${ruleType}/list`);
            const data = await resp.json();
            if (!data.success) return;
            switch (ruleType) {
                case 'sparql_rules': this.sparqlRules = data.rules || []; this._renderSparqlList(); break;
            }
        } catch (e) {
            console.error(`BusinessRulesModule: failed to load ${ruleType}`, e);
        }
    },

    async _saveRule(ruleType, rule, index) {
        try {
            const resp = await fetch(`/ontology/rules/${ruleType}/save`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ rule, index }),
            });
            const data = await resp.json();
            if (data.success) {
                if (typeof showNotification === 'function') showNotification('Rule saved', 'success');
                await this._loadRules(ruleType);
                this._refreshAllBadges();
                document.dispatchEvent(new CustomEvent('ob:rules-saved', { detail: { key: ruleType } }));
            } else {
                if (typeof showNotification === 'function') showNotification(data.message || 'Save failed', 'error');
            }
            return data;
        } catch (e) {
            console.error(`BusinessRulesModule: save ${ruleType} failed`, e);
            if (typeof showNotification === 'function') showNotification('Save failed', 'error');
        }
    },

    async _deleteRule(ruleType, index) {
        const confirmed = await showConfirmDialog({
            title: 'Delete Rule',
            message: 'Are you sure you want to delete this rule?',
            confirmText: 'Delete',
            confirmClass: 'btn-danger',
            icon: 'trash',
        });
        if (!confirmed) return;
        try {
            const resp = await fetch(`/ontology/rules/${ruleType}/delete`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ index }),
            });
            const data = await resp.json();
            if (data.success) {
                if (typeof showNotification === 'function') showNotification('Rule deleted', 'success');
                await this._loadRules(ruleType);
                this._refreshAllBadges();
            }
        } catch (e) {
            console.error(`BusinessRulesModule: delete ${ruleType} failed`, e);
        }
    },

    async _toggleEnabled(ruleType, index) {
        let rules;
        switch (ruleType) {
            case 'sparql_rules': rules = this.sparqlRules; break;
        }
        if (!rules || !rules[index]) return;
        const rule = { ...rules[index], enabled: !rules[index].enabled };
        await this._saveRule(ruleType, rule, index);
    },

    // ── Tab routing ─────────────────────────────────────────

    _activeTab() {
        const active = document.querySelector('#brTabs .nav-link.active');
        if (!active) return 'if_then';
        const target = active.getAttribute('data-bs-target') || '';
        if (target.includes('sparql')) return 'sparql';
        return 'if_then';
    },

    addRuleForActiveTab() {
        switch (this._activeTab()) {
            case 'if_then': if (typeof IfThenModule !== 'undefined') IfThenModule.addRule(); break;
            case 'sparql': this.sparqlOpenEditor(-1); break;
        }
    },

    // ── Rules package (export / import) ─────────────────

    async importRulesFile(input) {
        const file = input.files && input.files[0];
        input.value = '';
        if (!file) return;

        let pkg;
        try {
            pkg = JSON.parse(await file.text());
        } catch (e) {
            if (typeof showNotification === 'function') showNotification('The file is not valid JSON', 'error');
            return;
        }
        if (!pkg || typeof pkg !== 'object' || Array.isArray(pkg)) {
            if (typeof showNotification === 'function') showNotification('This is not a rules file', 'error');
            return;
        }

        const simple = Array.isArray(pkg.if_then_rules) ? pkg.if_then_rules.length : 0;
        const complex = Array.isArray(pkg.sparql_rules) ? pkg.sparql_rules.length : 0;
        const confirmed = await showConfirmDialog({
            title: 'Import rules',
            message: `Import ${simple} Simple and ${complex} Complex rule(s) from ${file.name}? Rules with the same name are replaced.`,
            confirmText: 'Import',
            confirmClass: 'btn-primary',
            icon: 'upload',
        });
        if (!confirmed) return;

        try {
            const resp = await fetch('/ontology/rules/import', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(pkg),
            });
            const data = await resp.json();
            if (!resp.ok || !data.success) {
                if (typeof showNotification === 'function') showNotification(data.message || 'Import failed', 'error');
                return;
            }
            this._showImportSummary(data);
            await Promise.all([this._loadRules('sparql_rules'), IfThenModule.loadRules()]);
            this._refreshAllBadges();
        } catch (e) {
            console.error('BusinessRulesModule: import failed', e);
            if (typeof showNotification === 'function') showNotification('Import failed', 'error');
        }
    },

    _showImportSummary(result) {
        const list = (items) => items.length
            ? `<ul class="mb-0">${items.map((n) => `<li>${this._esc(n)}</li>`).join('')}</ul>`
            : '<span class="text-muted">None</span>';
        const rejected = (result.rejected || []).length
            ? `<ul class="mb-0">${result.rejected.map((r) =>
                `<li><strong>${this._esc(r.name || '(unnamed)')}</strong> (${this._esc(r.type)}): ${this._esc(r.reason)}</li>`).join('')}</ul>`
            : '<span class="text-muted">None</span>';

        document.getElementById('brImportSummaryModal')?.remove();
        document.body.insertAdjacentHTML('beforeend', `
            <div class="modal fade" id="brImportSummaryModal" tabindex="-1" aria-hidden="true">
                <div class="modal-dialog modal-dialog-centered modal-lg modal-dialog-scrollable">
                    <div class="modal-content">
                        <div class="modal-header py-2">
                            <h5 class="modal-title"><i class="bi bi-upload me-2"></i>Import summary</h5>
                            <button type="button" class="btn-close" data-bs-dismiss="modal" aria-label="Close"></button>
                        </div>
                        <div class="modal-body small">
                            <h6>Added</h6>${list(result.added || [])}
                            <h6 class="mt-3">Replaced</h6>${list(result.replaced || [])}
                            <h6 class="mt-3">Rejected</h6>${rejected}
                        </div>
                        <div class="modal-footer py-2">
                            <button type="button" class="btn btn-sm btn-primary" data-bs-dismiss="modal">Close</button>
                        </div>
                    </div>
                </div>
            </div>`);
        const el = document.getElementById('brImportSummaryModal');
        el.addEventListener('hidden.bs.modal', () => el.remove());
        bootstrap.Modal.getOrCreateInstance(el).show();
    },

    // ── Badge updates ───────────────────────────────────────

    _refreshAllBadges() {
        const ifThenCount = (typeof IfThenModule !== 'undefined' && IfThenModule.rules) ? IfThenModule.rules.length : 0;
        this._setBadge('brBadgeIfThen', ifThenCount);
        this._setBadge('brBadgeSparql', this.sparqlRules.length);
    },

    _setBadge(id, count) {
        const el = document.getElementById(id);
        if (el) el.textContent = count;
    },

    // ── Shared rendering helpers ────────────────────────────

    _esc(s) {
        if (!s) return '';
        const d = document.createElement('div');
        d.textContent = s;
        return d.innerHTML;
    },

    _renderRuleCard(container, { name, meta, enabled, badge, onEdit, onDelete, onToggle }) {
        const card = document.createElement('div');
        const isEnabled = enabled !== false;
        card.className = `ob-rule-card br-rule-card mb-2${onToggle && !isEnabled ? ' opacity-50' : ''}`;
        const badgeHtml = badge || (
            `<span class="badge bg-warning text-dark bg-opacity-75 small">` +
            `<i class="bi bi-braces me-1"></i>Complex</span>`
        );
        const metaHtml = meta
            ? `<div class="text-muted small mt-1"><code>${meta}</code></div>`
            : '';
        const toggleHtml = onToggle
            ? `<button class="btn btn-outline-secondary btn-sm" title="${isEnabled ? 'Disable' : 'Enable'}">` +
              `<i class="bi ${isEnabled ? 'bi-toggle-on text-success' : 'bi-toggle-off text-danger'}"></i>` +
              `</button>`
            : '';

        card.innerHTML =
            `<div class="d-flex align-items-start justify-content-between">` +
            `  <div class="flex-grow-1">` +
            `    <div class="d-flex align-items-center gap-2 mb-1">${badgeHtml}</div>` +
            `    <div class="small fw-medium">${this._esc(name)}</div>` +
            `    ${metaHtml}` +
            `  </div>` +
            `  <div class="btn-group btn-group-sm ms-2 flex-shrink-0">` +
            `    ${toggleHtml}` +
            `    <button class="btn btn-outline-secondary btn-sm" title="Edit"><i class="bi bi-pencil"></i></button>` +
            `    <button class="btn btn-outline-danger btn-sm" title="Delete"><i class="bi bi-trash"></i></button>` +
            `  </div>` +
            `</div>`;
        const btns = [...card.querySelectorAll('button')];
        let i = 0;
        if (onToggle) btns[i++].addEventListener('click', onToggle);
        if (onEdit) btns[i++].addEventListener('click', onEdit);
        if (onDelete) btns[i].addEventListener('click', onDelete);
        container.appendChild(card);
    },

    // ═══════════════════════════════════════════════════════════
    // SPARQL CONSTRUCT RULES  (UI label: "Complex")
    // ═══════════════════════════════════════════════════════════

    _renderSparqlList() {
        const container = document.getElementById('sparqlList');
        const empty = document.getElementById('sparqlEmpty');
        if (!container) return;
        container.querySelectorAll('.br-rule-card').forEach(c => c.remove());
        if (this.sparqlRules.length === 0) { if (empty) empty.classList.remove('d-none'); return; }
        if (empty) empty.classList.add('d-none');

        this.sparqlRules.forEach((r, i) => {
            const querySnip = (r.query || '').substring(0, 80).replace(/\n/g, ' ');
            this._renderRuleCard(container, {
                name: r.name || `Complex Rule ${i + 1}`,
                meta: this._esc(querySnip) + (r.query && r.query.length > 80 ? '…' : ''),
                enabled: r.enabled,
                badge: this._sparqlKindOf(r.query) === 'removal' ? this._removalBadgeHtml() : undefined,
                onEdit: () => this.sparqlOpenEditor(i),
                onDelete: () => this._deleteRule('sparql_rules', i),
            });
        });
    },

    sparqlOpenEditor(index, { readOnly = false } = {}) {
        const isNew = index < 0;
        const r = isNew ? {} : { ...this.sparqlRules[index] };
        document.getElementById('sparqlEditIndex').value = index;
        document.getElementById('sparqlName').value = r.name || '';
        document.getElementById('sparqlDescription').value = r.description || '';
        document.getElementById('sparqlQuery').value = r.query || '';
        document.getElementById('sparqlEditorTitle').innerHTML = `<i class="bi bi-braces me-2"></i>${isNew ? 'Add' : 'Edit'} Complex Rule`;
        const svm = document.getElementById('sparqlValidationMsg');
        if (svm) svm.classList.add('d-none');
        this._sparqlQueryChanged();
        this._setSparqlReadOnly(readOnly);
        new bootstrap.Modal(document.getElementById('sparqlEditorModal')).show();
        if (readOnly) {
            const log = document.getElementById('craChatLog');
            if (log) log.innerHTML = '';
            this._craAppendBubble('assistant', 'You can view this rule. Editing requires the Editor role.');
        } else {
            this._craKickoff(isNew);
        }
    },

    // ── Rule kind: read from the query (CONSTRUCT infers, DELETE removes) ──
    // Mirrors back/core/reasoning/rules/rule_kind.py: the first keyword after the
    // PREFIX / BASE prologue decides. Null when the query is neither form.
    _sparqlKindOf(query) {
        const head = (query || '').replace(/^\s*(?:(?:PREFIX\s+[^\s<]*\s*<[^>]*>|BASE\s*<[^>]*>)\s*)*/i, '');
        const m = /^(CONSTRUCT|DELETE)\b/i.exec(head);
        if (!m) return null;
        return m[1].toUpperCase() === 'CONSTRUCT' ? 'construct' : 'removal';
    },

    _sparqlKind() {
        return this._sparqlKindOf(document.getElementById('sparqlQuery')?.value);
    },

    _removalBadgeHtml() {
        return '<span class="br-kind-badge-removal small"><i class="bi bi-eraser me-1"></i>Removal</span>';
    },

    // Runs whenever the query text changes, typed or set by the editor or the
    // assistant: shows the rule type and the Preview box of a DELETE, and drops
    // anything (preview, save confirmation) that no longer matches the query.
    _sparqlQueryChanged() {
        const kind = this._sparqlKind();
        const labels = {
            construct: 'Infer triples (CONSTRUCT)',
            removal: 'Remove triples (DELETE)',
        };
        const label = document.getElementById('sparqlKindLabel');
        if (label) label.textContent = labels[kind] || 'Not a rule yet: start with CONSTRUCT or DELETE';
        document.getElementById('sparqlRemovalBox')?.classList.toggle('d-none', kind !== 'removal');
        this._sparqlRemovalReset();
        this._craResetSaveConfirm();
    },

    _sparqlRemovalReset() {
        this._sparqlRemovalPreview = null;
        const countEl = document.getElementById('sparqlRemovalCount');
        if (countEl) countEl.textContent = '';
        document.getElementById('sparqlRemovalConfirmWrap')?.classList.add('d-none');
        const confirmEl = document.getElementById('sparqlRemovalConfirm');
        if (confirmEl) confirmEl.checked = false;
    },

    // Count the triples the DELETE would hide, through the backend (nothing is written).
    async sparqlRemovalPreview() {
        const query = (document.getElementById('sparqlQuery').value || '').trim();
        const name = (document.getElementById('sparqlName').value || '').trim() || 'preview';
        this._sparqlRemovalReset();
        let data = {};
        try {
            const resp = await fetch('/ontology/rules/sparql_rules/removal-preview', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ rule: { name, query } }),
            });
            data = await resp.json();
        } catch (e) {
            data = { success: false, errors: ['Preview request failed'] };
        }
        if (!data.success) {
            this._craShowValidation({ valid: false, message: (data.errors || []).join('; ') || 'Preview failed' });
            return;
        }
        this._sparqlRemovalPreview = {
            query,
            count: data.count,
            requiresConfirmation: !!data.requires_confirmation,
        };
        const countEl = document.getElementById('sparqlRemovalCount');
        if (countEl) countEl.textContent = `${Number(data.count).toLocaleString()} triple(s) would be hidden.`;
        document.getElementById('sparqlRemovalConfirmWrap')?.classList.toggle('d-none', !data.requires_confirmation);
    },

    // A removal is saved only after a preview of the same query, and after the
    // confirmation box is ticked when the preview is large.
    _sparqlRemovalReady(query) {
        const pv = this._sparqlRemovalPreview;
        if (!pv || pv.query !== query) {
            this._craShowValidation({
                valid: false,
                message: 'Preview the removal first: it shows how many triples the rule would hide.',
            });
            return false;
        }
        if (pv.requiresConfirmation && !document.getElementById('sparqlRemovalConfirm')?.checked) {
            this._craShowValidation({
                valid: false,
                message: 'Tick the confirmation box: this removal hides a large number of triples.',
            });
            return false;
        }
        return true;
    },

    // Disable the form and the assistant while a read-only rule is shown.
    _setSparqlReadOnly(on) {
        ['sparqlName', 'sparqlDescription', 'sparqlQuery', 'craChatInput'].forEach((id) => {
            const el = document.getElementById(id);
            if (el) el.disabled = on;
        });
        ['craSendBtn', 'sparqlSaveBtn'].forEach((id) => {
            const el = document.getElementById(id);
            if (el) el.classList.toggle('d-none', on);
        });
        const modal = document.getElementById('sparqlEditorModal');
        if (modal) {
            modal.querySelectorAll('[data-br-action="sparql-validate"], [data-br-action="sparql-preview"]').forEach((el) => {
                el.disabled = on;
            });
        }
    },

    // ── Complex rule assistant (conversational SPARQL builder) ──

    _craHistory: [],
    _craBusy: false,

    _craCollectDraft() {
        return {
            name: (document.getElementById('sparqlName').value || '').trim(),
            description: (document.getElementById('sparqlDescription').value || '').trim(),
            query: document.getElementById('sparqlQuery').value || '',
        };
    },

    _craKickoff(isNew) {
        this._craHistory = [];
        this._craPendingOptions = null;
        const log = document.getElementById('craChatLog');
        if (log) log.innerHTML = '';
        const input = document.getElementById('craChatInput');
        if (input) input.value = '';
        const kickoff = isNew
            ? "Hi! I'll help you build a Complex rule: a SPARQL CONSTRUCT that infers triples, or a removal (DELETE) that hides them. In one sentence, what should this rule do?"
            : "Let's refine this existing Complex rule. Summarise what the current query does and ask me what I'd like to change.";
        this._craTurn(kickoff, { silentUser: true });
    },

    craSend() {
        const input = document.getElementById('craChatInput');
        if (!input) return;
        const text = input.value.trim();
        if (!text) return;
        input.value = '';
        this._craLockPendingOptions();
        this._craTurn(text, { silentUser: false });
    },

    async _craTurn(message, { silentUser }) {
        if (this._craBusy) return;
        this._craBusy = true;
        if (!silentUser) this._craAppendBubble('user', message);
        this._craSetThinking(true);
        try {
            const resp = await fetch('/ontology/business-rules/complex-assistant/chat', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({
                    message,
                    history: this._craHistory,
                    current_draft: this._craCollectDraft(),
                }),
            });
            const data = await resp.json();
            if (!resp.ok || !data.success) {
                this._craAppendBubble('assistant', data.message || data.detail || 'The assistant is unavailable right now.', true);
                return;
            }
            this._craHistory.push({ role: 'user', content: message });
            this._craHistory.push({ role: 'assistant', content: this._craReplyWithQuestion(data) });
            this._craApplyResponse(data);
        } catch (e) {
            console.error('[BusinessRules] complex assistant error:', e);
            this._craAppendBubble('assistant', 'Error contacting the assistant: ' + (e.message || e), true);
        } finally {
            this._craSetThinking(false);
            this._craBusy = false;
        }
    },

    // The question behind the offered answers must be visible (and kept in the
    // history) even when the model's reply text does not repeat it.
    _craReplyWithQuestion(data) {
        const reply = (data.reply || '').trim();
        const opts = data.options;
        const offered = opts && Array.isArray(opts.options) && opts.options.length;
        const question = offered ? String(opts.question || '').trim() : '';
        if (!question || reply.includes(question)) return reply;
        return reply ? reply + '\n\n' + question : question;
    },

    _craApplyResponse(data) {
        const text = this._craReplyWithQuestion(data);
        if (text) this._craAppendBubble('assistant', text);
        if (data.draft) {
            if (typeof data.draft.name === 'string' && data.draft.name) {
                document.getElementById('sparqlName').value = data.draft.name;
            }
            if (typeof data.draft.description === 'string') {
                document.getElementById('sparqlDescription').value = data.draft.description;
            }
            if (typeof data.draft.query === 'string') {
                document.getElementById('sparqlQuery').value = data.draft.query;
            }
            // The rule changed — the query decides its kind, and a fresh validate + review is needed.
            this._sparqlQueryChanged();
        }
        if (data.options && Array.isArray(data.options.options) && data.options.options.length) {
            this._craRenderOptions(data.options);
        }
    },

    // Render agent-offered answers as clickable controls under the last bubble.
    // single-select → pills (click sends immediately); multi → checkboxes + Send.
    _craRenderOptions(opts) {
        const log = document.getElementById('craChatLog');
        if (!log) return;
        this._craLockPendingOptions();           // only one live group at a time
        const group = document.createElement('div');
        group.className = 'cra-options' + (opts.multi ? ' cra-options-multi' : '');
        (opts.options || []).forEach((label) => {
            if (opts.multi) {
                const wrap = document.createElement('label');
                wrap.className = 'cra-opt-check';
                const cb = document.createElement('input');
                cb.type = 'checkbox';
                cb.value = label;
                const span = document.createElement('span');
                span.textContent = label;
                wrap.appendChild(cb);
                wrap.appendChild(span);
                group.appendChild(wrap);
            } else {
                const pill = document.createElement('button');
                pill.type = 'button';
                pill.className = 'cra-opt-pill';
                pill.textContent = label;
                pill.addEventListener('click', () => this._craChooseOption(group, [label]));
                group.appendChild(pill);
            }
        });
        // Free-text escape hatch: focuses the chat box instead of sending text.
        const other = document.createElement('button');
        other.type = 'button';
        other.className = 'cra-opt-pill cra-opt-other';
        other.textContent = 'Something else…';
        other.addEventListener('click', () => {
            const input = document.getElementById('craChatInput');
            if (input) input.focus();
        });
        group.appendChild(other);
        if (opts.multi) {
            const send = document.createElement('button');
            send.type = 'button';
            send.className = 'cra-opt-send';
            send.textContent = 'Send';
            send.addEventListener('click', () => {
                const picked = Array.from(
                    group.querySelectorAll('input[type=checkbox]:checked')
                ).map((c) => c.value);
                if (picked.length) this._craChooseOption(group, picked);
            });
            group.appendChild(send);
        }
        log.appendChild(group);
        log.scrollTop = log.scrollHeight;
        this._craPendingOptions = group;
    },

    _craChooseOption(group, labels) {
        if (!group || group.classList.contains('cra-options-locked')) return;
        group.classList.add('cra-options-locked');
        const chosen = new Set(labels);
        group.querySelectorAll('.cra-opt-pill').forEach((p) => {
            if (chosen.has(p.textContent)) p.classList.add('is-chosen');
            p.disabled = true;
        });
        group.querySelectorAll('.cra-opt-check').forEach((l) => {
            const cb = l.querySelector('input[type=checkbox]');
            if (cb && chosen.has(cb.value)) l.classList.add('is-chosen');
            if (cb) cb.disabled = true;
        });
        const send = group.querySelector('.cra-opt-send');
        if (send) send.remove();
        if (this._craPendingOptions === group) this._craPendingOptions = null;
        this._craTurn(labels.join(', '), { silentUser: false });
    },

    // Lock the pending option group without choosing anything (user typed instead).
    _craLockPendingOptions() {
        const group = this._craPendingOptions;
        if (!group || group.classList.contains('cra-options-locked')) return;
        group.classList.add('cra-options-locked');
        group.querySelectorAll('.cra-opt-pill').forEach((p) => { p.disabled = true; });
        group.querySelectorAll('.cra-opt-check input').forEach((cb) => { cb.disabled = true; });
        const send = group.querySelector('.cra-opt-send');
        if (send) send.remove();
        this._craPendingOptions = null;
    },

    // OntoBricks mark — same avatar glyph the Graph chat uses for bot bubbles.
    _OB_ICON_SVG:
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32" fill="none" width="16" height="16">' +
        '<g stroke="#fff" stroke-width="1.5"><line x1="16" y1="5" x2="24" y2="9"/>' +
        '<line x1="24" y1="9" x2="26" y2="16"/><line x1="26" y1="16" x2="24" y2="23"/>' +
        '<line x1="24" y1="23" x2="16" y2="27"/><line x1="16" y1="27" x2="8" y2="23"/>' +
        '<line x1="8" y1="23" x2="6" y2="16"/><line x1="6" y1="16" x2="8" y2="9"/>' +
        '<line x1="8" y1="9" x2="16" y2="5"/></g>' +
        '<circle cx="16" cy="5" r="2.5" fill="#FF3621"/><circle cx="24" cy="9" r="2.5" fill="#6366F1"/>' +
        '<circle cx="26" cy="16" r="2.5" fill="#4ECDC4"/><circle cx="24" cy="23" r="2.5" fill="#F59E0B"/>' +
        '<circle cx="16" cy="27" r="2.5" fill="#FF3621"/><circle cx="8" cy="23" r="2.5" fill="#6366F1"/>' +
        '<circle cx="6" cy="16" r="2.5" fill="#4ECDC4"/><circle cx="8" cy="9" r="2.5" fill="#F59E0B"/>' +
        '<g transform="translate(16,16)"><path d="M0-5 L4-2.5 L0 0 L-4-2.5Z" fill="#FF3621"/>' +
        '<path d="M0-2 L4 .5 L0 3 L-4 .5Z" fill="#FF3621" opacity=".85"/>' +
        '<path d="M0 1 L4 3.5 L0 6 L-4 3.5Z" fill="#FF3621" opacity=".7"/></g></svg>',

    _craAppendBubble(role, text, isError) {
        const log = document.getElementById('craChatLog');
        if (!log) return;
        const isUser = role === 'user';
        const div = document.createElement('div');
        div.className = `assistant-msg ${isUser ? 'user-msg' : 'bot-msg'}${isError ? ' error-msg' : ''}`;

        const avatar = document.createElement('div');
        avatar.className = 'assistant-msg-avatar';
        if (isError) {
            avatar.innerHTML = '<i class="bi bi-exclamation-triangle-fill"></i>';
            avatar.style.background = 'var(--bs-danger, #dc3545)';
        } else {
            avatar.innerHTML = isUser ? '<i class="bi bi-person-fill"></i>' : this._OB_ICON_SVG;
        }

        const body = document.createElement('div');
        body.className = 'assistant-msg-body';
        if (!isUser && typeof renderMarkdown === 'function') {
            body.innerHTML = renderMarkdown(text || '');
        } else {
            body.textContent = text || '';
        }

        div.appendChild(avatar);
        div.appendChild(body);
        log.appendChild(div);
        log.scrollTop = log.scrollHeight;
    },

    _craSetThinking(on) {
        const log = document.getElementById('craChatLog');
        const existing = document.getElementById('craThinking');
        if (!on) {
            if (existing) existing.remove();
        } else if (log && !existing) {
            const div = document.createElement('div');
            div.className = 'assistant-thinking';
            div.id = 'craThinking';
            div.innerHTML =
                '<div class="assistant-thinking-dots"><span></span><span></span><span></span></div>' +
                '<span>Thinking&hellip;</span>';
            log.appendChild(div);
            log.scrollTop = log.scrollHeight;
        }
        const btn = document.getElementById('craSendBtn');
        if (btn) btn.disabled = on;
    },

    // Validate the current query via the backend; shared by the manual
    // Validate button and the pre-save gate.
    async _craValidate() {
        const name = document.getElementById('sparqlName').value.trim();
        const query = document.getElementById('sparqlQuery').value.trim();
        try {
            const resp = await fetch('/ontology/rules/sparql_rules/validate', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ rule: { name, query } }),
            });
            const data = await resp.json();
            return { valid: !!data.valid, message: data.message || '' };
        } catch (e) {
            return { valid: false, message: 'Validation request failed' };
        }
    },

    _craShowValidation(check) {
        const msgEl = document.getElementById('sparqlValidationMsg');
        if (!msgEl) return;
        msgEl.classList.remove('d-none');
        if (check.valid) {
            msgEl.className = 'alert alert-success small py-2';
            msgEl.textContent = 'Query is valid and compiles to SQL.';
        } else {
            msgEl.className = 'alert alert-danger small py-2';
            msgEl.textContent = check.message || 'Validation failed';
        }
    },

    async sparqlValidate() {
        this._craShowValidation(await this._craValidate());
    },

    _craSaveConfirmed: false,

    _craSetSaveConfirmUI(on) {
        const btn = document.getElementById('sparqlSaveBtn');
        if (!btn) return;
        btn.classList.toggle('cra-save-ready', !!on);
        btn.innerHTML = on
            ? '<i class="bi bi-check-lg me-1"></i>Confirm & Save'
            : '<i class="bi bi-check-lg me-1"></i>Save';
    },

    _craResetSaveConfirm() {
        this._craSaveConfirmed = false;
        this._craSetSaveConfirmUI(false);
    },

    // Two-step save: 1st click validates + asks to review Name/Description;
    // 2nd click (Confirm & Save) performs the save.
    async sparqlSave() {
        const query = (document.getElementById('sparqlQuery').value || '').trim();
        if (!query) {
            this._craAppendBubble('assistant', "There's no query to save yet — let's build the CONSTRUCT first.");
            return;
        }
        if (this._sparqlKind() === 'removal' && !this._sparqlRemovalReady(query)) return;
        const check = await this._craValidate();
        this._craShowValidation(check);
        if (!check.valid) {
            this._craAppendBubble(
                'assistant',
                "I can't save this yet — the query doesn't compile:\n\n> " +
                (check.message || 'the CONSTRUCT is not valid') +
                "\n\nTell me what it should do and I'll fix it.",
                true,
            );
            this._craResetSaveConfirm();
            return;
        }
        this._craAppendBubble('assistant', 'The query is valid and compiles to SQL.');
        if (!this._craSaveConfirmed) {
            this._craSaveConfirmed = true;
            this._craSetSaveConfirmUI(true);
            this._craAppendBubble(
                'assistant',
                'Please review the **Name** and **Description** on the right and rename them if needed, then click **Confirm & Save**.',
            );
            return;
        }
        await this._craDoSave();
    },

    async _craDoSave() {
        const index = parseInt(document.getElementById('sparqlEditIndex').value, 10);
        const rule = {
            name: document.getElementById('sparqlName').value.trim(),
            description: document.getElementById('sparqlDescription').value.trim(),
            query: document.getElementById('sparqlQuery').value,
            enabled: true,
        };
        if (index >= 0 && this.sparqlRules[index]) rule.enabled = this.sparqlRules[index].enabled;

        const result = await this._saveRule('sparql_rules', rule, index);
        if (result && result.success) bootstrap.Modal.getInstance(document.getElementById('sparqlEditorModal'))?.hide();
    },

    // ═══════════════════════════════════════════════════════════
    // AUTO-GENERATE (agent) — suggest + review + accept
    // ═══════════════════════════════════════════════════════════

    _suggestions: { if_then_rules: [], sparql_rules: [] },
    _genTaskActive: false,

    SUGGEST_SECTIONS: [
        { key: 'if_then_rules', label: 'Simple', icon: 'bi-code-square', badge: 'bg-primary' },
        { key: 'sparql_rules', label: 'Complex', icon: 'bi-braces', badge: 'bg-warning text-dark' },
    ],

    async autoGenerate() {
        if (this._genTaskActive) return;

        const loadingEl = document.getElementById('brSuggestLoading');
        const errorEl = document.getElementById('brSuggestError');
        const emptyEl = document.getElementById('brSuggestEmpty');
        const listEl = document.getElementById('brSuggestList');
        const acceptBtn = document.getElementById('brSuggestAcceptBtn');
        const progressEl = document.getElementById('brSuggestProgress');

        if (loadingEl) loadingEl.style.display = '';
        if (errorEl) errorEl.style.display = 'none';
        if (emptyEl) emptyEl.style.display = 'none';
        if (listEl) listEl.style.display = 'none';
        if (acceptBtn) acceptBtn.classList.add('d-none');
        if (progressEl) progressEl.textContent = 'Generating business rules…';

        this._suggestions = { if_then_rules: [], sparql_rules: [] };
        new bootstrap.Modal(document.getElementById('brSuggestModal')).show();

        this._genTaskActive = true;
        try {
            const resp = await fetch('/ontology/business-rules/generate-async', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ options: {}, guidelines: '', documents: [] }),
            });
            const data = await resp.json();
            if (!data.success || !data.task_id) {
                this._showSuggestError(data.message || 'Could not start generation');
                return;
            }
            const result = await this._pollGenTask(data.task_id, progressEl);
            if (result === null) return;
            this._suggestions = {
                if_then_rules: result.if_then_rules || [],
                sparql_rules: result.sparql_rules || [],
            };
            this._renderSuggestions();
        } catch (e) {
            console.error('[BusinessRules] Auto-generate error:', e);
            this._showSuggestError('Error generating rules: ' + (e.message || e));
        } finally {
            this._genTaskActive = false;
        }
    },

    async _pollGenTask(taskId, progressEl) {
        const sleep = (ms) => new Promise(r => setTimeout(r, ms));
        for (let i = 0; i < 150; i++) {
            await sleep(2000);
            let task;
            try {
                const resp = await fetch(`/tasks/${taskId}`, { credentials: 'same-origin' });
                const data = await resp.json();
                if (!data.success) { this._showSuggestError('Task not found'); return null; }
                task = data.task;
            } catch (e) {
                continue;
            }
            if (progressEl && task.message) progressEl.textContent = task.message;
            if (task.status === 'completed') return task.result || {};
            if (task.status === 'failed') {
                this._showSuggestError(task.error || 'Generation failed');
                return null;
            }
        }
        this._showSuggestError('Generation timed out');
        return null;
    },

    _showSuggestError(msg) {
        const loadingEl = document.getElementById('brSuggestLoading');
        const errorEl = document.getElementById('brSuggestError');
        if (loadingEl) loadingEl.style.display = 'none';
        if (errorEl) { errorEl.style.display = ''; errorEl.textContent = msg; }
    },

    _suggestMeta(key, rule) {
        switch (key) {
            case 'if_then_rules':
                return `${this._esc(rule.antecedent || '')} → ${this._esc(rule.consequent || '')}`;
            case 'sparql_rules': {
                const snip = (rule.query || '').substring(0, 90).replace(/\n/g, ' ');
                return this._esc(snip) + ((rule.query || '').length > 90 ? '…' : '');
            }
            default:
                return '';
        }
    },

    _renderSuggestions() {
        const loadingEl = document.getElementById('brSuggestLoading');
        const emptyEl = document.getElementById('brSuggestEmpty');
        const listEl = document.getElementById('brSuggestList');
        const acceptBtn = document.getElementById('brSuggestAcceptBtn');
        const itemsEl = document.getElementById('brSuggestItems');
        const countEl = document.getElementById('brSuggestCount');
        if (loadingEl) loadingEl.style.display = 'none';

        const total = this.SUGGEST_SECTIONS.reduce((n, s) => n + (this._suggestions[s.key] || []).length, 0);
        if (total === 0) {
            if (emptyEl) emptyEl.style.display = '';
            return;
        }
        if (listEl) listEl.style.display = '';
        if (acceptBtn) acceptBtn.classList.remove('d-none');
        if (countEl) countEl.textContent = `${total} rule(s) proposed`;

        let html = '';
        for (const sec of this.SUGGEST_SECTIONS) {
            const rules = this._suggestions[sec.key] || [];
            if (rules.length === 0) continue;
            html += `<div class="br-suggest-section mb-3">` +
                `<div class="br-suggest-section-title small fw-semibold text-muted mb-2">` +
                `<span class="badge ${sec.badge} bg-opacity-75 me-1"><i class="bi ${sec.icon} me-1"></i>${sec.label}</span>` +
                `${rules.length} rule(s)</div>`;
            rules.forEach((rule, i) => {
                html += `<label for="brSug_${sec.key}_${i}" class="d-flex align-items-start gap-3 border rounded px-3 py-2 mb-2 br-suggest-item" style="cursor:pointer">` +
                    `<input class="form-check-input flex-shrink-0 mt-1" type="checkbox" id="brSug_${sec.key}_${i}" data-br-sug-key="${sec.key}" data-br-sug-idx="${i}" checked>` +
                    `<div class="flex-grow-1 min-w-0">` +
                    `<div class="small fw-medium text-body">${this._esc(rule.name || '(unnamed)')}</div>` +
                    (rule.description ? `<div class="text-muted small">${this._esc(rule.description)}</div>` : '') +
                    `<div class="text-muted small mt-1"><code class="text-secondary">${this._suggestMeta(sec.key, rule)}</code></div>` +
                    `</div></label>`;
            });
            html += `</div>`;
        }
        if (itemsEl) itemsEl.innerHTML = html;
    },

    selectAllSuggestions(checked) {
        document.querySelectorAll('#brSuggestItems [data-br-sug-idx]').forEach(el => { el.checked = checked; });
    },

    async acceptSuggestions() {
        const payload = { if_then_rules: [], sparql_rules: [] };
        let selectedCount = 0;
        document.querySelectorAll('#brSuggestItems [data-br-sug-idx]').forEach(el => {
            if (!el.checked) return;
            const key = el.getAttribute('data-br-sug-key');
            const idx = parseInt(el.getAttribute('data-br-sug-idx'), 10);
            const rule = (this._suggestions[key] || [])[idx];
            if (rule) { payload[key].push(rule); selectedCount++; }
        });

        if (selectedCount === 0) {
            if (typeof showNotification === 'function') showNotification('No rules selected', 'warning');
            return;
        }

        try {
            const resp = await fetch('/ontology/business-rules/accept-suggestions', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify(payload),
            });
            const data = await resp.json();
            if (!data.success) {
                if (typeof showNotification === 'function') showNotification(data.message || 'Accept failed', 'error');
                return;
            }
            await this._loadRules('sparql_rules');
            if (typeof IfThenModule !== 'undefined') await IfThenModule.loadRules();
            this._refreshAllBadges();
            bootstrap.Modal.getInstance(document.getElementById('brSuggestModal'))?.hide();

            const added = data.added_total || 0;
            const rejected = (data.rejected || []).length;
            const duplicates = data.duplicates_total || (data.duplicates || []).length || 0;
            let msg = `Added ${added} rule(s)`;
            if (duplicates) msg += ` · ${duplicates} skipped (duplicate)`;
            if (rejected) msg += ` · ${rejected} skipped (invalid)`;
            if (typeof showNotification === 'function') {
                showNotification(msg, (rejected || duplicates) ? 'warning' : 'success');
            }
        } catch (e) {
            console.error('[BusinessRules] Accept error:', e);
            if (typeof showNotification === 'function') showNotification('Error accepting rules: ' + (e.message || e), 'error');
        }
    },

};
