/**
 * OntoBricks — ontology-evolve.js
 * Ontology → Evaluate: question → coverage → proposed fix (→ evaluation).
 * Every call names the loaded context folder and parent version explicitly.
 */
window.EvolveModule = {
    _ctx: null,
    _run: null,
    _caps: null,
    _suggestion: null,
    _bound: false,
    _selecting: false,
    _restoreCancel: null,

    STATE_CLASSES: {
        RESOLVED: 'bg-success',
        AMBIGUOUS: 'bg-warning text-dark',
        MISSING_SEMANTICS: 'bg-danger',
        INACCESSIBLE: 'bg-secondary',
        STALE: 'bg-secondary',
        UNVERIFIED: 'bg-warning text-dark',
        UNSUPPORTED: 'bg-dark',
        SOURCE_UNAVAILABLE: 'bg-secondary',
    },

    REASONS: {
        mapping_checked: 'Mapping checked on the current data.',
        value_checked: 'Filter value checked on the current data.',
        relationship_not_in_ontology: 'The data has a join, but the ontology has no relationship for it.',
        several_joins: 'More than one join is valid in the data. Ask the assistant to rank them, then choose one.',
        several_paths: 'More than one path connects these entities. Choose one.',
        several_classes: 'This phrase could mean more than one entity.',
        value_matches_several_entities: 'More than one entity has this name.',
        mapping_dangling: 'The mapping points at rows that do not exist.',
        relationship_not_mapped: 'The relationship exists but has no mapping.',
        identity_not_unique: 'The entity id is not unique in its table.',
        access_denied: 'You cannot read this source.',
        unavailable: 'The source could not be found or inspected.',
        aggregation_not_supported_v1: 'Totals and other aggregates are not supported yet.',
        filter_op_not_supported_v1: 'Only "equals" filters are supported yet.',
        path_exceeds_budget: 'The entities are too far apart for this check.',
        class_not_in_ontology: 'The ontology has no such entity. Evaluate cannot add entities yet.',
        no_join_evidence: 'No join in the data supports a link.',
        shared_reference_path: 'These entities are connected only because both point at the same third entity (for example the same country). That is rarely what the question means; confirm the path with path_hint.',
        computed_entity_id: 'The entity id is computed in its mapping SQL. Evaluate needs a key column on the table.',
        output_class_ambiguous: 'The question\'s words fit more than one entity and nothing decides between them, so the assistant\'s pick was removed. Name the entity in the question or choose it in the intent.',
        path_hint_dropped_without_citation: 'The assistant named a path without a page to back it; the path was removed so coverage chooses it.',
        unmodelled_direct_link: 'A path exists, but the catalog declares a shorter link the ontology does not model. The existing path may not mean what the question asks; keep it with path_hint.',
        class_not_mapped: 'This entity has no usable data mapping in this version.',
        no_output_class: 'The intent does not say which entity the answer should list.',
        attribute_not_in_ontology: 'The ontology has no such attribute on this entity.',
        attribute_not_mapped: 'The attribute exists but is not mapped to a column.',
        several_class_pairs: 'The data links more than one pair of entities on the way. Name the path with path_hint.',
    },

    // Longer explanation shown in a tooltip next to the short reason: what it
    // means and what to check. Reasons without an entry fall back to REASONS.
    REASON_HELP: {
        class_not_mapped: 'The entity exists in the ontology, but the version being checked has no usable mapping for it. ' +
            'Evaluate needs an entity mapping that is not excluded, with a Unity Catalog table (catalog, schema and table) and an id column. ' +
            'A mapping defined only by a custom SQL query has no table and fails this check. ' +
            'Check Mapping for this entity, and that Evaluate is reading the version that holds the mapping (the parent version of this run).',
        no_output_class: 'Evaluate needs to know which entity the answer lists. Set "output_class" in the intent to that entity ' +
            '(for example the entity you want returned), or name it in the question and use Suggest intent.',
        attribute_not_in_ontology: 'The filter or selected attribute is not defined on this entity in the ontology. ' +
            'Check the attribute name in the intent (names are case-sensitive) or add the attribute in Entities.',
        attribute_not_mapped: 'The attribute is defined in the ontology but no source column is mapped to it, so the filter cannot be checked on the data. ' +
            'Map the attribute to a column in Mapping.',
        class_not_in_ontology: 'The intent names an entity the ontology does not define. Evaluate can add relationships and mappings, not entities. ' +
            'Check the spelling in the intent or add the entity in Entities first.',
        relationship_not_mapped: 'The relationship is defined in the ontology but has no mapping to data, so no rows can be linked. ' +
            'Map it in Mapping, or let Evaluate propose a mapping from the joins it finds in the data.',
        relationship_not_in_ontology: 'The data contains a join between these entities, but the ontology has no relationship for it. ' +
            'Evaluate can propose the missing relationship and its mapping.',
        no_join_evidence: 'Evaluate found no declared key or matching values that link these two entities, so it cannot propose a fix. ' +
            'The link may need a table that is not mapped yet.',
        identity_not_unique: 'The id column of the entity mapping has duplicate values in its table, so rows cannot be told apart. ' +
            'Pick a unique key column in Mapping.',
        computed_entity_id: 'The entity id is built in the mapping SQL, not read from a column. Evaluate needs an id column that exists on the table.',
        mapping_dangling: 'The mapping links rows whose ids do not exist on the other side. Check that both entity mappings use the same key.',
        access_denied: 'Your Unity Catalog grants do not let you read this table. Ask the owner for SELECT access, then check again.',
        unavailable: 'The table could not be found or inspected (renamed, dropped, or the warehouse is unreachable).',
        several_joins: 'More than one join is valid in the data. Use Ask the assistant to rank them, then choose one with Use this join.',
        several_paths: 'More than one path connects these entities. Choose the one you mean with path_hint in the intent.',
        several_classes: 'The phrase fits more than one entity. Name the one you mean in the intent.',
        value_matches_several_entities: 'The filter value is found on more than one entity, so the filter could apply to either.',
        aggregation_not_supported_v1: 'Evaluate checks whether a question can be answered, not totals or other aggregates. Remove the aggregate from the intent.',
        filter_op_not_supported_v1: 'Only "equals" filters are checked for now.',
        path_exceeds_budget: 'The entities are further apart than the number of relationships Evaluate will follow (max_edges in the intent, 3 by default).',
        several_class_pairs: 'The data links the two entities through more than one pair of intermediate entities, so Evaluate cannot tell which route you mean. ' +
            'Name the route with path_hint in the intent.',
        shared_reference_path: 'The two entities are only connected because both point at the same third entity (for example the same country). ' +
            'That is rarely what the question means. Confirm the route with path_hint in the intent.',
        unmodelled_direct_link: 'A route exists in the ontology, but the data declares a shorter link that the ontology does not model. ' +
            'The existing route may not mean what the question asks. Keep it with path_hint, or let Evaluate propose the direct relationship.',
    },

    // What each state means, shown as a tooltip on the state badge.
    STATE_HELP: {
        RESOLVED: 'Met: the ontology, the mapping and the data satisfy this requirement.',
        AMBIGUOUS: 'More than one reading fits. A choice is needed before this can be resolved.',
        MISSING_SEMANTICS: 'Something the question needs is not in the ontology or its mappings.',
        INACCESSIBLE: 'You are not allowed to read the source this requirement depends on.',
        STALE: 'The result no longer matches the current version or data. Check again.',
        UNVERIFIED: 'The data could not confirm this requirement (for example a key that is not unique).',
        UNSUPPORTED: 'Evaluate does not check this kind of requirement yet.',
        SOURCE_UNAVAILABLE: 'The source could not be found or inspected.',
    },

    // What each kind of requirement is, shown as a tooltip on its name.
    KIND_HELP: {
        entity: 'An entity (class) the answer lists.',
        class: 'An entity (class) that must exist in the ontology.',
        mapping: 'The mapping of an entity or relationship to Unity Catalog tables and columns.',
        relationship: 'A link between two entities.',
        filter: 'A filter value that must be found in the mapped column.',
        property: 'An attribute that must exist in the ontology.',
        source: 'A source table that must be readable.',
        metric: 'A total or other aggregate.',
    },

    DEFAULT_INTENT: {
        output_class: 'Order',
        mentions: ['orders', 'products', 'Acme'],
        filters: [{ class: 'Supplier', attribute: 'supplierName', op: 'eq', value: 'Acme' }],
    },

    async init() {
        if (!this._bound) {
            document.getElementById('evoCheckBtn').addEventListener('click', () => this.check());
            document.getElementById('evoProposeBtn').addEventListener('click', () => this.propose('rule'));
            document.getElementById('evoProposeAgentBtn').addEventListener('click', () => this.propose('agent'));
            document.getElementById('evoSuggestBtn').addEventListener('click', () => this.suggest());
            document.getElementById('evoAlternatives').addEventListener('change', (e) => {
                if (e.target && e.target.name === 'evoAlt') this.select(Number(e.target.value));
            });
            document.getElementById('evoEvaluateBtn').addEventListener('click', () => this.evaluate());
            document.getElementById('evoAcceptBtn').addEventListener('click', () => this.accept());
            document.getElementById('evoCancelBtn').addEventListener('click', () => this.cancel());
            document.getElementById('evoCleanupBtn').addEventListener('click', () => this.cleanup());
            document.getElementById('evoDeleteBtn').addEventListener('click', () => this.deleteRun());
            this._bound = true;
        }
        const intentBox = document.getElementById('evoIntent');
        if (!intentBox.value) intentBox.value = JSON.stringify(this.DEFAULT_INTENT, null, 2);
        const caps = await this._get('/evolution/capabilities');
        this._caps = caps;
        const disabled = document.getElementById('evoDisabled');
        if (!caps || !caps.enabled) {
            disabled.textContent = 'Evaluate is turned off. An admin can turn it on in Settings → Global → Experimental features.';
            disabled.classList.remove('d-none');
            document.getElementById('evoBody').classList.add('d-none');
            return;
        }
        const note = document.getElementById('evoBackendNote');
        if (!caps.execution_supported) {
            note.innerHTML = this._backendNoteHtml(caps.graph_backend);
            note.classList.remove('d-none');
        } else {
            note.classList.add('d-none');
        }
        document.getElementById('evoSuggestBtn').classList.toggle('d-none', !caps.assistant);
        this._ctx = await this._get('/domain/version-status');
    },

    async suggest() {
        const question = document.getElementById('evoQuestion').value.trim();
        if (!question) {
            showNotification('Type the question first', 'warning');
            return;
        }
        if (!this._folder()) {
            showNotification('Save the context to the registry before using Evaluate', 'warning');
            return;
        }
        const done = this._busy(document.getElementById('evoSuggestBtn'), ' Asking the assistant…');
        try {
            const out = await this._post('/evolution/intent/suggest', {
                parent_version: String(this._ctx.version || ''),
                question: question,
            });
            this._suggestion = out.suggestion;
            document.getElementById('evoIntent').value = JSON.stringify(out.suggestion.intent, null, 2);
            this._renderSuggestion(out.suggestion);
        } catch (err) {
            showNotification('The assistant could not suggest an intent: ' + err.message, 'danger');
        } finally {
            done();
        }
    },

    _citationsHtml(citations) {
        if (!citations || !citations.length) return '';
        return '<div class="small fw-semibold mt-1">From the Genie Pages</div>' + citations.map((c) =>
            '<blockquote class="evo-quote mb-1">' + escapeHtml(this._plainQuote(c.quote)) +
            '<footer class="text-muted">' + escapeHtml(c.title || c.page) + '</footer></blockquote>').join('');
    },

    _plainQuote(text) {
        // Page bodies are markdown; show the quoted words, not the table and emphasis marks.
        return String(text || '').replace(/\*\*|`/g, '').replace(/^\s*\|\s*|\s*\|\s*$/g, '')
            .replace(/\s*\|\s*/g, ': ');
    },

    _skippedPagesHtml(skipped) {
        if (!skipped || !skipped.length) return '';
        const denied = skipped.filter((p) => p && p.reason === 'access_denied').length;
        const other = skipped.filter((p) => !p || p.reason !== 'access_denied');
        const parts = [];
        if (denied) {
            parts.push(
                Number(denied) +
                ' selected Genie Page(s) skipped (access denied — in Databricks Apps the user OAuth scope is currently limited to SQL; locally, check your page permissions).'
            );
        }
        if (other.length) {
            const reasons = Array.from(new Set(other.map((p) => (p && p.reason) || 'unavailable'))).join(', ');
            parts.push(
                Number(other.length) +
                ' selected Genie Page(s) could not be read (' + escapeHtml(reasons) + ').'
            );
        }
        return '<div class="text-warning-emphasis mt-1">' + parts.join('<br>') + '</div>';
    },

    _renderSuggestion(s) {
        const agent = s.agent || {};
        const pages = ((agent.context_pages || {}).pages || []).length;
        const skipped = (agent.context_pages || {}).skipped || [];
        const dropped = Number(agent.dropped_citations) || 0;
        const pageSummary = pages
            ? ' and ' + Number(pages) + ' Genie Page' + (pages > 1 ? 's' : '')
            : (skipped.length ? ' (Genie Pages skipped)' : ' (no Genie Pages selected)');
        const lines = [
            'Suggested by ' + escapeHtml(agent.model || 'the assistant') + ' from the ontology' +
                pageSummary + '. Check it before running coverage.',
        ];
        if (dropped) lines.push(dropped + ' quote(s) were not found in the pages and were dropped.');
        (s.ambiguities || []).forEach((a) => lines.push('Unclear: ' + escapeHtml(a)));
        (s.notes || []).forEach((n) => lines.push(escapeHtml(this.REASONS[n.split(':')[0]] || n) +
            ' (' + escapeHtml(n.split(':').slice(1).join(':')) + ')'));
        document.getElementById('evoSuggestInfo').innerHTML =
            '<div class="alert alert-light border small mb-0">' + lines.join('<br>') +
            this._skippedPagesHtml(skipped) + this._citationsHtml(s.citations) + '</div>';
    },

    /**
     * Disable *btn* and show an inline spinner with *label* while a request
     * runs. Returns a function that restores the button (call it in `finally`).
     */
    _busy(btn, label) {
        const original = btn.innerHTML;
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>' + label;
        return () => {
            btn.innerHTML = original;
            btn.disabled = false;
        };
    },

    async _get(url) {
        try {
            const resp = await fetch(url, { credentials: 'same-origin' });
            return resp.ok ? await resp.json() : null;
        } catch (_) {
            return null;
        }
    },

    async _post(url, body) {
        const resp = await fetch(url, {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(Object.assign({ domain: this._folder() }, body)),
        });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            const msg = (data && (data.message || data.detail || data.error)) || 'Request failed';
            throw new Error(typeof msg === 'string' ? msg : JSON.stringify(msg));
        }
        return data;
    },

    async _delete(url) {
        const resp = await fetch(url + '?domain=' + encodeURIComponent(this._folder()), {
            method: 'DELETE',
            credentials: 'same-origin',
        });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            const msg = (data && (data.message || data.detail || data.error)) || 'Request failed';
            throw new Error(typeof msg === 'string' ? msg : JSON.stringify(msg));
        }
        return data;
    },

    _folder() {
        return (this._ctx && this._ctx.domain_folder) || '';
    },

    async check() {
        let intent;
        try {
            intent = JSON.parse(document.getElementById('evoIntent').value);
        } catch (_) {
            showNotification('The intent is not valid JSON', 'warning');
            return;
        }
        if (!this._folder()) {
            showNotification('Save the context to the registry before using Evaluate', 'warning');
            return;
        }
        const done = this._busy(document.getElementById('evoCheckBtn'), ' Checking coverage…');
        try {
            const created = await this._post('/evolution/runs', {
                parent_version: String(this._ctx.version || ''),
                question: document.getElementById('evoQuestion').value,
                intent: intent,
                suggestion: this._suggestion,
                idempotency_key: (crypto.randomUUID && crypto.randomUUID()) || String(Date.now()),
            });
            const run = created.run;
            const assessed = await this._post('/evolution/runs/' + encodeURIComponent(run.id) + '/assess',
                { revision: run.revision });
            this._run = assessed.run;
            this._renderCoverage(this._run.coverage);
            document.getElementById('evoProposalCard').classList.add('d-none');
            document.getElementById('evoEvaluationCard').classList.add('d-none');
        } catch (err) {
            showNotification('Coverage check failed: ' + err.message, 'danger');
        } finally {
            done();
        }
    },

    async select(index) {
        if (!this._run || this._selecting) return;
        this._selecting = true;
        const confirmBtn = document.getElementById('evoConfirmChoiceBtn');
        const radios = Array.from(document.querySelectorAll('input[name="evoAlt"]'));
        radios.forEach((r) => { r.disabled = true; });
        const done = confirmBtn ? this._busy(confirmBtn, ' Applying…') : () => {};
        try {
            const out = await this._post('/evolution/runs/' + encodeURIComponent(this._run.id) + '/proposal',
                { revision: this._run.revision, selected: index });
            this._run = out.run;
            this._renderProposal(this._run.proposal);
        } catch (err) {
            showNotification('Could not switch to that fix: ' + err.message, 'danger');
        } finally {
            done();
            radios.forEach((r) => { r.disabled = false; });
            this._selecting = false;
        }
    },

    async propose(source) {
        if (!this._run) return;
        const done = this._busy(
            document.getElementById(source === 'agent' ? 'evoProposeAgentBtn' : 'evoProposeBtn'),
            source === 'agent' ? ' Asking the assistant…' : ' Proposing…'
        );
        try {
            const out = await this._post('/evolution/runs/' + encodeURIComponent(this._run.id) + '/proposal',
                { revision: this._run.revision, source: source });
            this._run = out.run;
            this._renderProposal(this._run.proposal);
        } catch (err) {
            showNotification('Could not build a proposal: ' + err.message, 'danger');
        } finally {
            done();
        }
    },

    _renderCoverage(cov) {
        document.getElementById('evoCoverageCard').classList.remove('d-none');
        document.getElementById('evoRunInfo').textContent =
            'Run ' + this._run.id + ' on version ' + this._run.parent_version;
        this._syncRunActions();
        const badge = document.getElementById('evoReadyBadge');
        badge.className = 'badge ' + (cov.ready ? 'bg-success' : 'bg-secondary');
        badge.textContent = cov.ready ? 'Supported as is' : 'Not supported yet';

        const rows = (cov.obligations || []).map((o) => {
            const cls = this.STATE_CLASSES[o.state] || 'bg-secondary';
            return '<tr><td><code title="' + escapeHtml(this.KIND_HELP[o.kind] || '') + '">' +
                escapeHtml(o.key) + '</code></td>' +
                '<td><span class="badge ' + cls + '" title="' + escapeHtml(this.STATE_HELP[o.state] || '') + '">' +
                escapeHtml(o.state) + '</span></td>' +
                '<td class="small">' + this._whyHtml(o.reason) + '</td></tr>';
        });
        document.getElementById('evoObligations').innerHTML = rows.join('');

        const gap = cov.gap;
        document.getElementById('evoGap').innerHTML = !gap ? '' :
            '<div class="alert alert-light border small mb-2"><strong>Gap:</strong> ' + escapeHtml(this._gapText(gap)) + '</div>';

        const join = cov.join || {};
        const cands = join.candidates || [];
        document.getElementById('evoJoins').innerHTML = !cands.length ? '' :
            '<h6 class="small fw-semibold">Joins found in the data</h6><ul class="small evo-joins">' +
            cands.map((c) => '<li' + (join.chosen && join.chosen.source_column === c.source_column &&
                join.chosen.target_column === c.target_column ? ' class="evo-chosen"' : '') + '><code>' +
                escapeHtml(c.source_table.split('.').pop() + '.' + c.source_column + ' = ' +
                    c.target_table.split('.').pop() + '.' + c.target_column) + '</code> — ' +
                escapeHtml(c.evidence.join(', ').replace(/_/g, ' ')) +
                (c.data_valid ? '' : ' <span class="text-danger">(' + escapeHtml(c.reasons.join(', ')) + ')</span>') +
                '</li>').join('') + '</ul>';

        document.getElementById('evoProposeBtn').classList.toggle('d-none', cov.decision_hint !== 'PROPOSE');
        document.getElementById('evoProposeAgentBtn').classList.toggle('d-none',
            !(cov.decision_hint === 'PROPOSE' || cov.choice_needed) || !(this._caps && this._caps.assistant));
    },

    /** Why evaluation is unavailable on this graph backend, and what still works. */
    _backendNoteHtml(backend) {
        const name = backend ? 'the ' + escapeHtml(backend) + ' graph backend' : 'this graph backend';
        return '<i class="bi bi-info-circle me-1"></i><strong>Evaluation is not available on ' + name + '.</strong> ' +
            'You can still check coverage and propose a fix here. Evaluating a fix builds two temporary copies of ' +
            'the graph from the same source data, the current version and the candidate, and compares their answers. ' +
            'That is only implemented for the Lakehouse (Delta) graph backend. To evaluate, use the Lakehouse (Delta) ' +
            'backend for this context and build it again. See <em>How it works</em> for the full process.';
    },

    /** Short reason plus an info icon whose tooltip explains it and what to check. */
    _whyHtml(reason) {
        if (!reason) return '';
        const short = this.REASONS[reason] || reason;
        const help = this.REASON_HELP[reason];
        const tip = (help ? help + '\n\n' : '') + 'Code: ' + reason;
        return escapeHtml(short) +
            ' <i class="bi bi-info-circle text-muted ms-1 evo-why-help" tabindex="0" role="img"' +
            ' title="' + escapeHtml(tip) + '" aria-label="' + escapeHtml(tip) + '"></i>';
    },

    _gapText(gap) {
        if (gap.kind === 'relationship') return 'no relationship from ' + gap.source + ' to ' + gap.target + '.';
        if (gap.kind === 'mapping') return 'the mapping of ' + gap.property + ' does not match the data.';
        if (gap.kind === 'class') return 'the ontology has no entity "' + gap.name + '".';
        return JSON.stringify(gap);
    },

    _renderProposal(proposal) {
        document.getElementById('evoProposalCard').classList.remove('d-none');
        const alt = proposal.alternatives[proposal.selected || 0];
        const val = proposal.validation || { checks: [], passed: false };
        const fact = (label, ok, pending) => '<span class="badge ' +
            (pending ? 'bg-light text-dark border' : (ok ? 'bg-success' : 'bg-danger')) + ' me-1">' +
            escapeHtml(label) + '</span>';
        const alts = proposal.alternatives || [];
        const mustChoose = proposal.needs_choice && !proposal.choice_confirmed;
        document.getElementById('evoAlternatives').innerHTML = (alts.length < 2 && !proposal.needs_choice) ? '' :
            (mustChoose ? '<div class="alert alert-warning small mb-2">More than one join is valid in the data. ' +
                'The assistant ranked them; pick the one the business means. Evaluation waits for your choice.</div>' : '') +
            '<div class="small fw-semibold mb-1">Fixes the assistant suggests</div>' + alts.map((a, i) =>
                '<div class="form-check small"><input class="form-check-input" type="radio" name="evoAlt" id="evoAlt' + i +
                '" value="' + i + '"' + (i === (proposal.selected || 0) ? ' checked' : '') + '><label class="form-check-label" for="evoAlt' + i +
                '"><code>' + escapeHtml((a.operations[0].target || {}).name || '') + '</code> on <code>' +
                escapeHtml(a.join || '') + '</code></label></div>').join('') +
            (mustChoose ? '<button type="button" class="btn btn-sm btn-outline-primary mt-1" id="evoConfirmChoiceBtn">' +
                'Use this join</button>' : '');
        const confirmBtn = document.getElementById('evoConfirmChoiceBtn');
        if (confirmBtn) {
            confirmBtn.addEventListener('click', () => {
                const picked = document.querySelector('input[name="evoAlt"]:checked');
                this.select(Number(picked ? picked.value : 0));
            });
        }
        const skippedPages = ((proposal.agent || {}).context_pages || {}).skipped || [];
        document.getElementById('evoCitations').innerHTML =
            this._skippedPagesHtml(skippedPages) + this._citationsHtml(alt.citations);
        document.getElementById('evoFacts').innerHTML =
            (proposal.source === 'agent' ? fact('Suggested by the assistant', false, true) : '') +
            fact('Join found in the data', true) +
            fact(val.passed ? 'Mapping validated on current data' : 'Mapping failed validation', val.passed) +
            fact('Business meaning: needs review', false, true) +
            fact('Result verified: pending evaluation', false, true);
        document.getElementById('evoOps').innerHTML = alt.operations.map((op) => {
            const p = op.params || {};
            if (op.op === 'add_relationship') {
                return '<div class="evo-op"><strong>Add relationship</strong> <code>' + escapeHtml(op.target.name) +
                    '</code>: ' + escapeHtml(p.domain + ' → ' + p.range) + '<div class="small text-muted">' +
                    escapeHtml(p.description || '') + '</div></div>';
            }
            return '<div class="evo-op"><strong>Set mapping</strong> of <code>' + escapeHtml(op.target.name) +
                '</code><pre class="evo-sql">' + escapeHtml(p.sql_query) + '</pre><div class="small">ids: ' +
                escapeHtml(p.source_id_column + ' → ' + p.target_id_column) + '</div></div>';
        }).join('') + '<p class="small text-muted mt-2">' + escapeHtml(alt.rationale || '') + '</p>';
        document.getElementById('evoChecks').innerHTML = (val.checks || []).map((c) =>
            '<li><i class="bi ' + (c.status === 'pass' ? 'bi-check-circle text-success' :
                c.status === 'fail' ? 'bi-x-circle text-danger' : 'bi-person-check text-secondary') +
            ' me-1"></i>' + escapeHtml(c.name.replace(/_/g, ' ')) +
            (c.reason ? ' — ' + escapeHtml(c.reason.replace(/_/g, ' ')) : '') + '</li>').join('');
        document.getElementById('evoEvaluationCard').classList.toggle('d-none', !val.passed || mustChoose);
    },

    OUTCOMES: {
        fixed: ['bg-success', 'Fixed'],
        unchanged: ['bg-light text-dark border', 'Unchanged'],
        already_correct: ['bg-light text-dark border', 'Already correct'],
        new_answer: ['bg-info text-dark', 'Newly answerable'],
        still_broken: ['bg-danger', 'Still wrong'],
        regressed: ['bg-danger', 'Regressed'],
        inconclusive: ['bg-secondary', 'Inconclusive'],
    },

    DECISIONS: {
        PASS: 'bg-success',
        FAIL: 'bg-danger',
        NO_CHANGE: 'bg-secondary',
        INCONCLUSIVE: 'bg-warning text-dark',
        CANCELLED: 'bg-secondary',
    },

    _evaluationBody() {
        const body = { revision: this._run.revision };
        const expected = document.getElementById('evoExpected').value.trim();
        const table = document.getElementById('evoGoldTable').value.trim();
        const qid = document.getElementById('evoGoldQuestion').value.trim();
        if (expected) body.expected_ids = expected.split(',').map((s) => s.trim()).filter(Boolean);
        if (table) body.gold_table = table;
        if (qid) body.target_question_id = qid;
        const checks = document.getElementById('evoChecksInput').value.trim();
        if (checks) body.checks = JSON.parse(checks);
        return body;
    },

    async evaluate() {
        if (!this._run) return;
        let body;
        try {
            body = this._evaluationBody();
        } catch (_) {
            showNotification('The protected questions are not valid JSON', 'warning');
            return;
        }
        const done = this._busy(document.getElementById('evoEvaluateBtn'), ' Evaluating…');
        document.getElementById('evoAcceptBox').classList.add('d-none');
        try {
            const out = await this._post('/evolution/runs/' + encodeURIComponent(this._run.id) + '/evaluate', body);
            this._run = out.run;
            await this._poll();
        } catch (err) {
            showNotification('Evaluation failed: ' + err.message, 'danger');
        } finally {
            done();
        }
    },

    async _poll() {
        const status = document.getElementById('evoEvalStatus');
        const cancelBtn = document.getElementById('evoCancelBtn');
        const started = Date.now();
        while (this._run.status === 'RUNNING') {
            cancelBtn.classList.remove('d-none');
            this._syncRunActions();
            const secs = Math.round((Date.now() - started) / 1000);
            status.textContent = 'Building both graphs and comparing… ' + secs + 's';
            await new Promise((r) => setTimeout(r, 3000));
            const data = await this._get('/evolution/runs/' + encodeURIComponent(this._run.id) +
                '?domain=' + encodeURIComponent(this._folder()));
            if (data && data.run) this._run = data.run;
        }
        status.textContent = '';
        cancelBtn.classList.add('d-none');
        if (this._restoreCancel) {
            this._restoreCancel();
            this._restoreCancel = null;
        }
        this._syncRunActions();
        this._renderEvaluation(this._run.evaluation || {});
    },

    _ids(arm) {
        if (!arm) return '';
        if (arm.status === 'unresolved') return '<span class="text-muted">cannot be answered</span>';
        if (arm.status === 'error') return '<span class="text-danger">error</span>';
        return escapeHtml((arm.ids || []).join(', ') || '(none)') + (arm.truncated ? ' …' : '');
    },

    _renderEvaluation(ev) {
        const badge = document.getElementById('evoDecisionBadge');
        badge.className = 'badge ' + (this.DECISIONS[ev.decision] || 'bg-secondary');
        badge.textContent = ev.decision || '';
        const rows = (ev.questions || []).map((q) => {
            const out = this.OUTCOMES[q.outcome] || ['bg-secondary', q.outcome];
            return '<tr><td><code>' + escapeHtml(q.question_id) + '</code>' +
                (q.role === 'target' ? ' <span class="badge bg-light text-dark border">question</span>' : '') +
                '</td><td>' + this._ids(q.parent) + '</td><td>' + this._ids(q.candidate) + '</td><td>' +
                escapeHtml(q.expected_ids ? q.expected_ids.join(', ') : '—') + '</td><td><span class="badge ' +
                out[0] + '">' + escapeHtml(out[1]) + '</span></td></tr>';
        });
        const reasons = (ev.reasons || []).map((r) => r.replace(/_/g, ' ')).join('; ');
        const unpinned = (ev.unpinned_sources || []).map((t) => t.split('.').pop()).join(', ');
        document.getElementById('evoEvaluation').innerHTML =
            (rows.length ? '<table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap evo-answers"><thead><tr><th>Question</th>' +
                '<th>Parent</th><th>Candidate</th><th>Expected</th><th>Result</th></tr></thead><tbody>' +
                rows.join('') + '</tbody></table>' : '') +
            (reasons ? '<p class="small text-muted mb-1">' + escapeHtml(reasons) + '</p>' : '') +
            (unpinned ? '<p class="small text-warning-emphasis mb-1">Views have no Delta version, so a change during the run cannot be ruled out: ' +
                escapeHtml(unpinned) + '</p>' : '') +
            (ev.error ? '<p class="small text-danger mb-1">' + escapeHtml(ev.error) + '</p>' : '');
        document.getElementById('evoAcceptBox').classList.toggle('d-none', ev.decision !== 'PASS');
    },

    /** Show Clean up / Delete run for the current run, as its state allows. */
    _syncRunActions() {
        const run = this._run;
        const box = document.getElementById('evoRunActions');
        const err = document.getElementById('evoRunError');
        if (!run) {
            box.classList.add('d-none');
            err.classList.add('d-none');
            return;
        }
        const manifest = run.manifest || {};
        const hasRelations = (manifest.builds || []).length > 0 || (manifest.relations_left || []).length > 0;
        const running = run.status === 'RUNNING';
        box.classList.remove('d-none');
        const cleanupBtn = document.getElementById('evoCleanupBtn');
        cleanupBtn.classList.toggle('d-none', !hasRelations);
        cleanupBtn.disabled = running;
        const deleteBtn = document.getElementById('evoDeleteBtn');
        // An accepted run is the evidence behind the new version's review link.
        deleteBtn.classList.toggle('d-none', run.status === 'ACCEPTED');
        deleteBtn.disabled = running;
        const failed = run.status === 'CLEANUP_FAILED' || run.stage === 'cleanup_failed';
        err.textContent = failed
            ? 'Cleanup failed: ' + (run.error || 'some temporary graphs could not be dropped') + ' Retry Clean up or Delete run.'
            : '';
        err.classList.toggle('d-none', !failed);
    },

    async cancel() {
        if (!this._run || this._run.status !== 'RUNNING') return;
        const done = this._busy(document.getElementById('evoCancelBtn'), ' Cancelling…');
        try {
            // The worker may have moved the revision since the last poll.
            const fresh = await this._get('/evolution/runs/' + encodeURIComponent(this._run.id) +
                '?domain=' + encodeURIComponent(this._folder()));
            if (fresh && fresh.run) this._run = fresh.run;
            const out = await this._post('/evolution/runs/' + encodeURIComponent(this._run.id) + '/cancel',
                { revision: this._run.revision });
            this._run = out.run;
            this._restoreCancel = done;
            showNotification('Cancel requested. The evaluation stops at the next step.', 'info');
        } catch (err) {
            showNotification('Could not cancel the evaluation: ' + err.message, 'danger');
            done();
        }
        // On success the button stays disabled with its spinner until the poll
        // sees the run stop and hides it.
    },

    async cleanup() {
        if (!this._run) return;
        const ok = await showConfirmDialog({
            title: 'Clean up this run?',
            message: 'This drops the temporary graphs the run built from the source data. The run and its results are kept.',
            confirmText: 'Clean up',
            confirmClass: 'btn-primary',
        });
        if (!ok) return;
        const done = this._busy(document.getElementById('evoCleanupBtn'), ' Cleaning up…');
        try {
            const out = await this._post('/evolution/runs/' + encodeURIComponent(this._run.id) + '/cleanup', {});
            const left = (out.relations_left || []).length;
            showNotification(left
                ? left + ' temporary graph(s) could not be dropped. Try again later.'
                : 'Temporary graphs dropped (' + (out.dropped || []).length + ').', left ? 'warning' : 'success');
            const fresh = await this._get('/evolution/runs/' + encodeURIComponent(this._run.id) +
                '?domain=' + encodeURIComponent(this._folder()));
            if (fresh && fresh.run) this._run = fresh.run;
        } catch (err) {
            showNotification('Clean up failed: ' + err.message, 'danger');
        } finally {
            done();
            this._syncRunActions();
        }
    },

    async deleteRun() {
        if (!this._run) return;
        const ok = await showDeleteConfirm('run ' + this._run.id, 'Evaluate');
        if (!ok) return;
        const done = this._busy(document.getElementById('evoDeleteBtn'), ' Deleting…');
        try {
            const out = await this._delete('/evolution/runs/' + encodeURIComponent(this._run.id));
            if (out.deleted) {
                showNotification('Run deleted.', 'success');
                this._resetRun();
                return;
            }
            showNotification('The run was kept: ' + (out.relations_left || []).length +
                ' temporary graph(s) could not be dropped. Delete again to retry.', 'warning');
            if (out.run) this._run = out.run;
        } catch (err) {
            showNotification('Delete failed: ' + err.message, 'danger');
        } finally {
            done();
            this._syncRunActions();
        }
    },

    /** Forget the current run and hide everything that depends on it. */
    _resetRun() {
        this._run = null;
        ['evoCoverageCard', 'evoProposalCard', 'evoEvaluationCard'].forEach((id) =>
            document.getElementById(id).classList.add('d-none'));
        document.getElementById('evoRunInfo').textContent = '';
        document.getElementById('evoEvalStatus').textContent = '';
        document.getElementById('evoAcceptBox').classList.add('d-none');
    },

    async accept() {
        if (!this._run) return;
        const ok = await showConfirmDialog({
            title: 'Accept as a new draft version?',
            message: 'This creates the next DRAFT version of the context from the candidate. The parent version is not changed.',
            confirmText: 'Accept',
            confirmClass: 'btn-success',
        });
        if (!ok) return;
        const done = this._busy(document.getElementById('evoAcceptBtn'), ' Creating the draft…');
        try {
            const out = await this._post('/evolution/runs/' + encodeURIComponent(this._run.id) + '/accept',
                { revision: this._run.revision });
            this._run = out.run;
            this._syncRunActions();
            showNotification('Version ' + out.version + ' created as DRAFT. Submit it for review from the registry.', 'success');
            document.getElementById('evoAcceptBox').classList.add('d-none');
        } catch (err) {
            showNotification('Accept failed: ' + err.message, 'danger');
        } finally {
            done();
        }
    },
};
