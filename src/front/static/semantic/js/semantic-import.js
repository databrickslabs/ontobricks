/**
 * OntoBricks — semantic-import.js
 * Semantic > SKOS import page: merges SKOS concept schemes into the context's
 * code lists. The endpoint is shared with the code lists section
 * (`POST /ontology/code-lists/import`); the server refuses writes for read-only users.
 */
window.SkosImportPage = {
    _bound: false,

    init() {
        this._bindOnce();
        this.applyWriteGate();
        this._hideReport();
    },

    _canEdit() {
        if (typeof CodeListsModule !== 'undefined') return CodeListsModule._canEdit();
        return window.isActiveVersion !== false;
    },

    /** Same write gate as the code lists section. */
    applyWriteGate() {
        const editable = this._canEdit();
        const run = document.getElementById('skosImportRun');
        if (run) run.disabled = !editable;
        const file = document.getElementById('skosImportFile');
        if (file) file.disabled = !editable;
    },

    _bindOnce() {
        if (this._bound) return;
        this._bound = true;
        document.getElementById('skosImportRun')?.addEventListener('click', () => this.run());
    },

    _hideReport() {
        const report = document.getElementById('skosImportReport');
        if (report) report.hidden = true;
    },

    _showReport(kind, message) {
        const report = document.getElementById('skosImportReport');
        if (!report) return;
        report.className = `alert alert-${kind} small mt-3 mb-0`;
        report.textContent = message;
        report.hidden = false;
    },

    /** Format expected by the server, from the file extension. Unknown extensions are read as Turtle. */
    formatFor(name) {
        const lower = String(name || '').toLowerCase();
        if (lower.endsWith('.rdf') || lower.endsWith('.xml')) return 'xml';
        if (lower.endsWith('.jsonld') || lower.endsWith('.json')) return 'json-ld';
        if (lower.endsWith('.nt')) return 'nt';
        if (lower.endsWith('.n3')) return 'n3';
        return 'turtle';
    },

    /** Read the chosen SKOS file and merge it into the context. */
    async run() {
        if (!this._canEdit()) return;
        const file = document.getElementById('skosImportFile')?.files?.[0];
        if (!file) {
            showNotification('Choose a SKOS file first', 'warning');
            return;
        }
        const content = await file.text();
        const result = await CodeListsModule._post('/ontology/code-lists/import', {
            content,
            format: this.formatFor(file.name),
        });
        if (!result.ok) {
            this._showReport('danger', result.message);
            return;
        }
        const r = result.data.report || {};
        this._showReport(
            'success',
            `Imported ${r.code_lists || 0} code list(s) and ${r.concepts || 0} concept(s)`
                + (r.skipped_concepts ? `, ${r.skipped_concepts} concept(s) skipped (no label or notation)` : '') + '.',
        );
        CodeLists.invalidate();
        if (typeof CodeListsModule !== 'undefined') await CodeListsModule.refresh();
    },
};
