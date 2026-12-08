/**
 * Context → Audit trail
 *
 * Ontology and mapping change feeds (plus status, publication and GitHub tabs)
 * from GET /domain/audit-trail. GitHub mirror pushes are change events with
 * ``source === 'github'``. Change events show the asset and, for updates,
 * the previous field values from ``meta.before``.
 *
 * Prepare entries reuse the run-details popup from domain-runs.js
 * (window.showRunDetailsObj) so the full run breakdown stays in one place.
 */
(function () {
    'use strict';

    const ACTION_META = {
        submitted: { icon: 'eye', cls: 'text-info', label: 'Submitted for review' },
        approved: { icon: 'hand-thumbs-up', cls: 'text-success', label: 'Approved' },
        changes_requested: { icon: 'arrow-counterclockwise', cls: 'text-danger', label: 'Changes requested' },
        published: { icon: 'broadcast', cls: 'text-success', label: 'Published' },
        reopened: { icon: 'unlock', cls: 'text-secondary', label: 'Reopened' },
        commented: { icon: 'chat-left-text', cls: 'text-muted', label: 'Comment' },
    };

    // Change-event action -> { icon, cls, label }. Falls back to a generic
    // label built from the action string for any action not listed here.
    const CHANGE_META = {
        class_added: { icon: 'plus-circle', cls: 'text-success', label: 'Entity added' },
        class_updated: { icon: 'pencil', cls: 'text-primary', label: 'Entity updated' },
        class_removed: { icon: 'trash', cls: 'text-danger', label: 'Entity removed' },
        property_added: { icon: 'plus-circle', cls: 'text-success', label: 'Property added' },
        property_updated: { icon: 'pencil', cls: 'text-primary', label: 'Property updated' },
        property_removed: { icon: 'trash', cls: 'text-danger', label: 'Property removed' },
        mapping_entity_added: { icon: 'plus-circle', cls: 'text-success', label: 'Entity mapping added' },
        mapping_entity_updated: { icon: 'pencil', cls: 'text-primary', label: 'Entity mapping updated' },
        mapping_entity_removed: { icon: 'trash', cls: 'text-danger', label: 'Entity mapping removed' },
        mapping_relationship_added: { icon: 'plus-circle', cls: 'text-success', label: 'Relationship mapping added' },
        mapping_relationship_updated: { icon: 'pencil', cls: 'text-primary', label: 'Relationship mapping updated' },
        mapping_relationship_removed: { icon: 'trash', cls: 'text-danger', label: 'Relationship mapping removed' },
        mapping_excluded: { icon: 'eye-slash', cls: 'text-secondary', label: 'Mappings excluded' },
        mapping_included: { icon: 'eye', cls: 'text-secondary', label: 'Mappings included' },
        shacl_added: { icon: 'plus-circle', cls: 'text-success', label: 'SHACL shape added' },
        shacl_updated: { icon: 'pencil', cls: 'text-primary', label: 'SHACL shape updated' },
        shacl_removed: { icon: 'trash', cls: 'text-danger', label: 'SHACL shape removed' },
        if_then_added: { icon: 'plus-circle', cls: 'text-success', label: 'IF-THEN rule added' },
        if_then_updated: { icon: 'pencil', cls: 'text-primary', label: 'IF-THEN rule updated' },
        if_then_removed: { icon: 'trash', cls: 'text-danger', label: 'IF-THEN rule removed' },
        group_added: { icon: 'plus-circle', cls: 'text-success', label: 'Group added' },
        group_updated: { icon: 'pencil', cls: 'text-primary', label: 'Group updated' },
        group_removed: { icon: 'trash', cls: 'text-danger', label: 'Group removed' },
        axiom_added: { icon: 'plus-circle', cls: 'text-success', label: 'Axiom added' },
        axiom_updated: { icon: 'pencil', cls: 'text-primary', label: 'Axiom updated' },
        axiom_removed: { icon: 'trash', cls: 'text-danger', label: 'Axiom removed' },
        expression_added: { icon: 'plus-circle', cls: 'text-success', label: 'Expression added' },
        expression_updated: { icon: 'pencil', cls: 'text-primary', label: 'Expression updated' },
        expression_removed: { icon: 'trash', cls: 'text-danger', label: 'Expression removed' },
        ontology_generated: { icon: 'magic', cls: 'text-info', label: 'Ontology generated' },
        ontology_reset: { icon: 'arrow-counterclockwise', cls: 'text-warning', label: 'Ontology reset' },
        mapping_reset: { icon: 'trash', cls: 'text-danger', label: 'Mappings reset' },
        agent_auto_map_run: { icon: 'robot', cls: 'text-info', label: 'Auto-mapping agent run' },
        metadata_table_removed: { icon: 'trash', cls: 'text-danger', label: 'Data asset removed' },
    };

    const GITHUB_META = {
        github_pushed: { icon: 'cloud-arrow-up', cls: 'text-success', label: 'Pushed to GitHub' },
        github_synced: { icon: 'cloud-check', cls: 'text-success', label: 'Synced to GitHub' },
        github_version_deleted: { icon: 'cloud-minus', cls: 'text-secondary', label: 'Removed from GitHub' },
        github_push_failed: { icon: 'cloud-slash', cls: 'text-danger', label: 'GitHub push failed' },
    };

    // Terminal statuses of an agent run -> chip styling.
    const RUN_STATUS_CLS = {
        completed: 'bg-success-subtle text-success-emphasis',
        failed: 'bg-danger-subtle text-danger-emphasis',
        cancelled: 'bg-warning-subtle text-warning-emphasis',
    };

    let _cache = { events: [], runs: [], changes: [], versions: [], current: '' };
    let _version = '';  // '' = all versions

    window.loadDomainAudit = loadAudit;

    document.addEventListener('DOMContentLoaded', () => {
        document.getElementById('btnReloadAudit')?.addEventListener('click', loadAudit);
        document.getElementById('auditVersionFilter')?.addEventListener('change', (e) => {
            _version = e.target.value;
            renderTimeline();
        });
    });

    function populateVersions(versions, current) {
        const sel = document.getElementById('auditVersionFilter');
        if (!sel) return;
        // Default the dropdown to the current version (if any), else "All".
        _version = (current && versions.indexOf(current) !== -1) ? current : '';
        sel.innerHTML = '<option value="">All versions</option>' +
            versions.map((v) => '<option value="' + esc(v) + '"' +
                (v === _version ? ' selected' : '') + '>v' + esc(v) +
                (v === current ? ' (current)' : '') + '</option>').join('');
        sel.value = _version;
    }

    function esc(s) {
        if (typeof window.escapeHtml === 'function') return window.escapeHtml(s == null ? '' : String(s));
        const div = document.createElement('div');
        div.textContent = String(s == null ? '' : s);
        return div.innerHTML;
    }

    function fmtTime(iso) {
        if (!iso) return '';
        return esc(formatDateTime(iso));
    }

    function tsVal(iso) {
        const d = new Date(iso);
        return isNaN(d.getTime()) ? 0 : d.getTime();
    }

    function fmtDuration(secs) {
        const s = Number(secs) || 0;
        if (s <= 0) return '';
        if (s < 60) return s.toFixed(1) + 's';
        return Math.floor(s / 60) + 'm ' + Math.round(s % 60) + 's';
    }

    async function loadAudit() {
        const bodies = [
            document.getElementById('auditOntologyBody'),
            document.getElementById('auditMappingBody'),
            document.getElementById('auditReviewBody'),
            document.getElementById('auditPublicationBody'),
            document.getElementById('auditGithubBody'),
        ].filter(Boolean);
        if (!bodies.length) return;
        const loading = '<div class="text-center text-muted small py-5">' +
            '<span class="spinner-border spinner-border-sm me-1"></span> Loading audit trail&hellip;</div>';
        bodies.forEach((el) => { el.innerHTML = loading; });
        try {
            const resp = await fetch('/domain/audit-trail', { credentials: 'same-origin' });
            const data = await resp.json();
            if (!resp.ok || !data.success) {
                const err = '<div class="alert alert-warning small mb-0">' +
                    '<i class="bi bi-exclamation-triangle me-1"></i>' +
                    esc(data.message || 'Failed to load audit trail') + '</div>';
                bodies.forEach((el) => { el.innerHTML = err; });
                return;
            }
            _cache = {
                events: data.events || [],
                runs: data.runs || [],
                changes: data.changes || [],
                versions: data.versions || [],
                current: data.current_version || '',
            };
            populateVersions(_cache.versions, _cache.current);
            renderTimeline();
        } catch (err) {
            const fail = '<div class="alert alert-danger small mb-0">Network error: ' +
                esc(String(err)) + '</div>';
            bodies.forEach((el) => { el.innerHTML = fail; });
        }
    }

    function matchesVersion(v) {
        return _version === '' || String(v == null ? '' : v) === _version;
    }

    function isMappingChange(c) {
        const action = String(c.action || '');
        const entityType = String(c.entity_type || '');
        return action.indexOf('mapping_') === 0
            || entityType.indexOf('mapping') === 0
            || action === 'agent_auto_map_run'
            || action === 'metadata_table_removed';
    }

    function emptyState() {
        return '<div class="text-center text-muted py-4">' +
            '<i class="bi bi-clock-history d-block mb-2"></i>' +
            'No activity recorded yet.</div>';
    }

    function fillPane(id, html) {
        const el = document.getElementById(id);
        if (el) el.innerHTML = html;
    }

    function changeItems(mapping) {
        const items = [];
        _cache.changes.forEach((c) => {
            if (!matchesVersion(c.version)) return;
            if (c.source === 'github') return;
            if (isMappingChange(c) !== mapping) return;
            items.push({ ts: c.occurred_at || c.created_at, raw: c });
        });
        items.sort((a, b) => tsVal(b.ts) - tsVal(a.ts));
        return collapseChanges(items);
    }

    function collapseChanges(items) {
        const seen = {};
        const out = [];
        items.forEach((it) => {
            const c = it.raw || {};
            const before = JSON.stringify((c.meta || {}).before || {});
            const after = JSON.stringify((c.meta || {}).after || {});
            const key = [c.action, c.entity_ref, c.version, before, after].join('\0');
            if (seen[key]) return;
            seen[key] = true;
            out.push(it);
        });
        return out;
    }

    function isPublicationEvent(e) {
        if (!e) return false;
        const action = String(e.action || '');
        if (action === 'published') return true;
        const meta = asMeta(e.meta);
        if (action === 'reopened' && meta.source === 'superseded') return true;
        if (action === 'commented' && (
            meta.serve
            || /^Serve (to .+ failed:|refreshed)/i.test(String(e.comment || ''))
        )) {
            return true;
        }
        return false;
    }

    function reviewItems() {
        const items = [];
        _cache.events.forEach((e) => {
            if (matchesVersion(e.version) && !isPublicationEvent(e)) {
                items.push({ ts: e.created_at, raw: e });
            }
        });
        items.sort((a, b) => tsVal(b.ts) - tsVal(a.ts));
        return items;
    }

    function publicationItems() {
        const items = [];
        _cache.runs.forEach((r, i) => {
            if (matchesVersion(r.version)) {
                items.push({ kind: 'prepare', ts: r.started_at || r.finished_at, raw: r, idx: i });
            }
        });
        _cache.events.forEach((e) => {
            if (matchesVersion(e.version) && isPublicationEvent(e)) {
                items.push({ kind: 'event', ts: e.created_at, raw: e });
            }
        });
        items.sort((a, b) => tsVal(b.ts) - tsVal(a.ts));
        return items;
    }

    function githubItems() {
        const items = [];
        _cache.changes.forEach((c) => {
            if (c.source === 'github' && matchesVersion(c.version)) {
                items.push({ ts: c.occurred_at || c.created_at, raw: c });
            }
        });
        items.sort((a, b) => tsVal(b.ts) - tsVal(a.ts));
        return items;
    }

    function renderTimeline() {
        const onto = changeItems(false);
        const maps = changeItems(true);
        const reviews = reviewItems();
        const publications = publicationItems();
        const pushes = githubItems();
        fillPane('auditGithubBody', pushes.length
            ? '<div class="audit-timeline">' + pushes.map((it) => githubItem(it.raw)).join('') + '</div>'
            : emptyState());
        fillPane('auditOntologyBody', onto.length
            ? '<div class="audit-timeline">' + onto.map((it) => changeItem(it.raw)).join('') + '</div>'
            : emptyState());
        fillPane('auditMappingBody', maps.length
            ? '<div class="audit-timeline">' + maps.map((it) => changeItem(it.raw)).join('') + '</div>'
            : emptyState());
        fillPane('auditReviewBody', reviews.length
            ? '<div class="audit-timeline">' + reviews.map((it) => reviewItem(it.raw)).join('') + '</div>'
            : emptyState());
        const pubEvents = [];
        fillPane('auditPublicationBody', publications.length
            ? '<div class="audit-timeline">' + publications.map((it) => {
                if (it.kind === 'prepare') return prepareItem(it.raw, it.idx);
                const pubIdx = pubEvents.length;
                pubEvents.push(it.raw);
                return publicationEventItem(it.raw, pubIdx);
            }).join('') + '</div>'
            : emptyState());
        document.getElementById('auditPublicationBody')?.querySelectorAll('button[data-run-idx]').forEach((btn) => {
            btn.addEventListener('click', () => {
                const run = _cache.runs[Number(btn.dataset.runIdx)];
                if (typeof window.showRunDetailsObj === 'function') {
                    window.showRunDetailsObj(run);
                }
            });
        });
        document.getElementById('auditPublicationBody')?.querySelectorAll('button[data-pub-idx]').forEach((btn) => {
            btn.addEventListener('click', () => {
                const ev = pubEvents[Number(btn.dataset.pubIdx)];
                if (ev && typeof window.showServeDetailsObj === 'function') {
                    window.showServeDetailsObj(ev);
                }
            });
        });
    }

    function node(markerCls, icon, inner, label) {
        const aria = label
            ? ' title="' + esc(label) + '" aria-label="' + esc(label) + '"'
            : '';
        return '<div class="audit-item">' +
            '<div class="audit-marker ' + markerCls + '"' + aria + '>' +
            '<i class="bi bi-' + icon + '" aria-hidden="true"></i></div>' +
            '<div class="audit-content">' + inner + '</div></div>';
    }

    function publicationEventItem(e, pubIdx) {
        const m = asMeta(e.meta);
        const serve = (m.serve && typeof m.serve === 'object') ? m.serve : null;
        if (!serve) return reviewItem(e);

        const isRefresh = e.action !== 'published';
        const label = isRefresh ? 'Serve refreshed' : 'Published';
        const icon = isRefresh ? 'arrow-repeat' : 'broadcast';
        const cls = isRefresh ? 'text-info' : 'text-success';
        const transition = (e.from_status && e.to_status)
            ? '<span class="audit-chip">' + esc(e.from_status) + ' &rarr; ' + esc(e.to_status) + '</span>'
            : '';
        const ver = e.version ? '<span class="badge bg-secondary ms-1">v' + esc(e.version) + '</span>' : '';

        const bits = [];
        const backend = serve.backend || m.serve_backend || '';
        if (backend) bits.push(esc(backend + (serve.mode ? ' (' + serve.mode + ')' : '')));
        if (typeof serve.triple_count === 'number') {
            bits.push(esc(Number(serve.triple_count).toLocaleString()) + ' triples');
        }
        const rules = (serve.rules && typeof serve.rules === 'object') ? serve.rules : null;
        if (rules && Number(rules.rules_selected || 0) > 0) {
            bits.push(
                esc(rules.rules_selected) + ' rule(s): +' +
                esc(Number(rules.inferred_count || 0).toLocaleString()) + ' inferred, -' +
                esc(Number(rules.removed_count || 0).toLocaleString()) + ' removed'
            );
        }
        const dur = fmtDuration(serve.duration_s);
        if (dur) bits.push(dur);
        if (e.actor) bits.push(esc(e.actor));
        const metaLine = bits.length ? '<div class="audit-meta">' + bits.join(' &middot; ') + '</div>' : '';

        const comment = e.comment
            ? '<div class="audit-comment oc-md">' + renderMarkdown(e.comment) + '</div>'
            : '';
        const detailsBtn = '<button type="button" class="btn btn-sm btn-outline-primary audit-details" ' +
            'data-pub-idx="' + pubIdx + '" title="View publication details">' +
            '<i class="bi bi-eye"></i></button>';
        const head = '<div class="audit-head">' +
            '<span class="audit-title ' + cls + '">' + esc(label) + '</span>' +
            ver + transition +
            '<span class="audit-time">' + fmtTime(e.created_at) + '</span>' +
            detailsBtn + '</div>';
        return node('audit-marker-review', icon, head + metaLine + comment, label);
    }

    function reviewItem(e) {
        const meta = ACTION_META[e.action] || { icon: 'dot', cls: 'text-muted', label: e.action };
        const transition = (e.from_status && e.to_status)
            ? '<span class="audit-chip">' + esc(e.from_status) + ' &rarr; ' + esc(e.to_status) + '</span>'
            : '';
        const ver = e.version ? '<span class="badge bg-secondary ms-1">v' + esc(e.version) + '</span>' : '';
        const comment = e.comment
            ? '<div class="audit-comment oc-md" data-i18n-skip>' + renderMarkdown(e.comment) + '</div>'
            : '';
        const head = '<div class="audit-head">' +
            '<span class="audit-title ' + meta.cls + '">' + esc(meta.label) + '</span>' +
            ver + transition +
            '<span class="audit-time">' + fmtTime(e.created_at) + '</span></div>';
        const who = '<div class="audit-meta" data-i18n-skip>' + esc(e.actor || 'unknown') + '</div>';
        return node('audit-marker-review', meta.icon, head + comment + who, meta.label);
    }

    function isRemoveAction(action) {
        const name = String(action || '');
        return name.indexOf('_removed') !== -1 || name.indexOf('_reset') !== -1;
    }

    function prettyAction(action) {
        return String(action || '')
            .replace(/_/g, ' ')
            .replace(/^\w/, (c) => c.toUpperCase());
    }

    /**
     * Full execution report of one auto-mapping agent run: status chip,
     * counters, and the ordered step log the overlay showed live.
     * Every value is escaped — step content is model output.
     * @param {object} m — the event's `meta` payload
     * @param {string} summary — the event summary (carries the error detail on a failed run)
     * @returns {string}
     */
    function agentRunReport(m, summary) {
        const status = String(m.status || '');
        const chipCls = RUN_STATUS_CLS[status] || 'bg-secondary-subtle text-secondary-emphasis';
        const chip = status
            ? '<span class="badge ' + chipCls + ' me-2">' + esc(status) + '</span>'
            : '';

        const stats = m.stats || {};
        const bits = [];
        if (Number(stats.entities)) bits.push(esc(stats.entities) + ' entities');
        if (Number(stats.relationships)) bits.push(esc(stats.relationships) + ' relationships');
        if (Number(stats.failed)) bits.push(esc(stats.failed) + ' unmapped');
        const errs = stats.chunk_errors || [];
        if (errs.length) bits.push(esc(errs.length) + ' chunk error(s)');
        if (Number(m.duration_ms)) bits.push(fmtDuration(Number(m.duration_ms) / 1000));

        const summaryLine = '<div class="audit-comment">' + chip +
            (bits.length ? '<span class="small text-muted">' + bits.join(' &middot; ') + '</span>' : '') +
            (summary ? '<div class="small mt-1" data-i18n-skip>' + esc(summary) + '</div>' : '') +
            '</div>';

        const steps = Array.isArray(m.steps) ? m.steps : [];
        if (!steps.length) return summaryLine;

        const rows = steps.map((s) => {
            const type = String(s.type || '');
            const label = type === 'tool_call'
                ? '<strong>' + esc(s.tool) + '</strong>(' + esc(s.content || '') + ')'
                : type === 'tool_result'
                    ? '<span class="text-muted">' + esc(s.tool) + ' &rarr; ' + esc(s.content || '') + '</span>'
                    : '<em>' + esc(s.content || 'Output produced') + '</em>';
            const dur = Number(s.ms) ? '<span class="text-muted ms-2">' + esc(s.ms) + 'ms</span>' : '';
            return '<div class="audit-agent-step">' +
                '<span class="audit-agent-type">' + esc(type) + '</span>' +
                '<span class="flex-grow-1">' + label + '</span>' + dur + '</div>';
        });

        return summaryLine +
            '<details class="mt-1">' +
            '<summary class="small text-muted">' +
            'Agent execution report (' + esc(steps.length) + ' steps)</summary>' +
            '<div class="border rounded p-2 mt-1 audit-agent-log" data-i18n-skip>' +
            rows.join('') + '</div></details>';
    }

    function localName(value) {
        const text = String(value || '');
        const hash = text.lastIndexOf('#');
        if (hash >= 0 && hash < text.length - 1) return text.slice(hash + 1);
        const slash = text.lastIndexOf('/');
        if (slash >= 0 && slash < text.length - 1) return text.slice(slash + 1);
        return text;
    }

    const FIELD_LABELS = {
        name: 'name',
        label: 'label',
        description: 'description',
        comment: 'comment',
        parent: 'parent',
        emoji: 'icon',
        table: 'table',
        catalog: 'catalog',
        schema: 'schema',
        sql_query: 'sql',
        id_column: 'id column',
        label_column: 'label column',
        dataProperties: 'attributes',
        properties: 'relationships',
        attribute_mappings: 'attributes',
        virtualAttributes: 'virtual attributes',
        source_table: 'source table',
        target_table: 'target table',
        source_id_column: 'source id',
        target_id_column: 'target id',
        domain: 'domain',
        range: 'range',
        type: 'type',
        antecedent: 'if',
        consequent: 'then',
        members: 'members',
        target_class: 'target',
        property_path: 'path',
        shacl_type: 'constraint',
        message: 'message',
    };

    function prettyField(key) {
        if (FIELD_LABELS[key]) return FIELD_LABELS[key];
        return String(key || '')
            .replace(/_/g, ' ')
            .replace(/([A-Z])/g, ' $1')
            .replace(/\s+/g, ' ')
            .trim()
            .toLowerCase();
    }

    function fmtValue(value) {
        if (value == null || value === '') return 'empty';
        if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
            return String(value);
        }
        if (Array.isArray(value)) {
            if (!value.length) return 'empty';
            if (value.every((item) => typeof item === 'string')) return value.join(', ');
            return value.length + ' items';
        }
        if (typeof value === 'object') {
            const keys = Object.keys(value);
            return keys.length ? keys.length + ' fields' : 'empty';
        }
        return String(value);
    }

    function missingVal(value) {
        return value == null || value === '' || value === '—';
    }

    function isEmptyVal(value) {
        if (value == null || value === '' || value === '—') return true;
        if (Array.isArray(value)) return value.length === 0;
        if (typeof value === 'object') return Object.keys(value).length === 0;
        return false;
    }

    function sortedDiffKeys(before, after) {
        const preferred = ['name', 'label', 'dataProperties', 'table', 'sql_query', 'description', 'comment', 'parent'];
        const keys = Object.keys(Object.assign({}, before, after)).filter((k) => {
            const b = Object.prototype.hasOwnProperty.call(before, k) ? before[k] : undefined;
            const a = Object.prototype.hasOwnProperty.call(after, k) ? after[k] : undefined;
            if (isEmptyVal(b) && isEmptyVal(a)) return false;
            if (JSON.stringify(b) === JSON.stringify(a)) return false;
            return true;
        });
        keys.sort((a, b) => {
            const ia = preferred.indexOf(a);
            const ib = preferred.indexOf(b);
            return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
        });
        return keys;
    }

    function asMeta(raw) {
        if (!raw) return {};
        if (typeof raw === 'string') {
            try { return JSON.parse(raw) || {}; } catch (e) { return {}; }
        }
        return raw;
    }

    function actionKind(action) {
        const name = String(action || '');
        if (name.indexOf('_removed') !== -1 || name.indexOf('_reset') !== -1) return 'remove';
        if (name.indexOf('_added') !== -1) return 'add';
        return 'update';
    }

    function itemKey(item) {
        if (item == null) return '';
        if (typeof item === 'string' || typeof item === 'number') return String(item);
        if (typeof item === 'object') {
            return String(item.name || item.localName || item.label || localName(item.uri) || '');
        }
        return '';
    }

    function diffNamedArray(beforeVal, afterVal) {
        if (!Array.isArray(beforeVal) && !Array.isArray(afterVal)) return null;
        const bList = Array.isArray(beforeVal) ? beforeVal : [];
        const aList = Array.isArray(afterVal) ? afterVal : [];
        if (!bList.length && !aList.length) return null;
        const allObjects = bList.concat(aList).every((x) => x && typeof x === 'object' && itemKey(x));
        if (!allObjects) return null;

        const bMap = new Map();
        bList.forEach((x) => bMap.set(itemKey(x), x));
        const aMap = new Map();
        aList.forEach((x) => aMap.set(itemKey(x), x));

        const added = [];
        const removed = [];
        const modified = [];
        aMap.forEach((val, key) => {
            if (!bMap.has(key)) added.push(key);
            else if (JSON.stringify(bMap.get(key)) !== JSON.stringify(val)) modified.push(key);
        });
        bMap.forEach((_val, key) => {
            if (!aMap.has(key)) removed.push(key);
        });
        if (!added.length && !removed.length && !modified.length) return null;
        return { added, removed, modified };
    }

    function diffRowHtml(asset, field, beforeVal, afterVal, showAsset) {
        const arrDiff = diffNamedArray(beforeVal, afterVal);
        if (arrDiff) {
            const bits = [];
            if (showAsset && asset) bits.push('<span class="audit-asset">' + esc(asset) + '</span>');
            if (field) bits.push('<span class="audit-field">' + esc(field) + '</span>');
            const summaryParts = [];
            if (arrDiff.removed.length) {
                const txt = '− ' + arrDiff.removed.join(', ');
                bits.push('<span class="audit-old">' + esc(txt) + '</span>');
                summaryParts.push(txt);
            }
            if (arrDiff.removed.length && arrDiff.added.length) {
                bits.push('<span class="audit-arrow" aria-hidden="true">→</span>');
            }
            if (arrDiff.added.length) {
                const txt = '+ ' + arrDiff.added.join(', ');
                bits.push('<span class="audit-new">' + esc(txt) + '</span>');
                summaryParts.push(txt);
            }
            if (arrDiff.modified.length) {
                const txt = 'updated: ' + arrDiff.modified.join(', ');
                bits.push('<span class="audit-new">' + esc(txt) + '</span>');
                summaryParts.push(txt);
            }
            const title = [showAsset ? asset : '', field, summaryParts.join(' · ')].filter(Boolean).join(' ');
            return '<div class="audit-diff-row" data-i18n-skip title="' + esc(title) + '">' + bits.join(' ') + '</div>';
        }
        const oldText = isEmptyVal(beforeVal) ? 'empty' : fmtValue(beforeVal);
        const newText = isEmptyVal(afterVal) ? 'empty' : fmtValue(afterVal);
        const bits = [];
        if (showAsset && asset) {
            bits.push('<span class="audit-asset" data-i18n-skip>' + esc(asset) + '</span>');
        }
        if (field) bits.push('<span class="audit-field">' + esc(field) + '</span>');
        bits.push('<span class="audit-old" data-i18n-skip>' + esc(oldText) + '</span>');
        bits.push('<span class="audit-arrow" aria-hidden="true">→</span>');
        bits.push('<span class="audit-new" data-i18n-skip>' + esc(newText) + '</span>');
        const title = [showAsset ? asset : '', field, oldText, '→', newText]
            .filter(Boolean).join(' ');
        return '<div class="audit-diff-row" data-i18n-skip title="' + esc(title) + '">' +
            bits.join(' ') + '</div>';
    }

    function changeDetail(c) {
        const asset = localName(c.summary || c.entity_ref) || '—';
        const kind = actionKind(c.action);
        if (kind === 'remove' || kind === 'add') {
            return '<div class="audit-diffs"><div class="audit-diff-row" title="' + esc(asset) + '">' +
                '<span class="audit-asset">' + esc(asset) + '</span></div></div>';
        }
        const attr = attributeOnlyChange(c);
        if (attr) {
            const names = attr.names.join(', ');
            return '<div class="audit-diffs"><div class="audit-diff-row" title="' + esc(asset + ' ' + names) + '">' +
                '<span class="audit-asset">' + esc(asset) + '</span> ' +
                '<span class="audit-field">' + esc(names) + '</span></div></div>';
        }
        const meta = asMeta(c.meta);
        const before = Object.assign({}, meta.before || {});
        const after = Object.assign({}, meta.after || {});
        if (!Object.keys(after).length && before.name !== undefined && asset) {
            after.name = asset;
        }
        const keys = sortedDiffKeys(before, after);
        if (!keys.length) {
            // No field-level diff was recorded: show the asset name only, never a guessed field.
            return '<div class="audit-diffs"><div class="audit-diff-row" title="' + esc(asset) + '">' +
                '<span class="audit-asset">' + esc(asset) + '</span></div></div>';
        }
        return '<div class="audit-diffs">' +
            keys.slice(0, 4).map((key, i) => diffRowHtml(
                asset,
                prettyField(key),
                Object.prototype.hasOwnProperty.call(before, key) ? before[key] : undefined,
                Object.prototype.hasOwnProperty.call(after, key) ? after[key] : undefined,
                i === 0
            )).join('') +
            '</div>';
    }

    function attributeOnlyChange(c) {
        if (c.action !== 'class_updated') return null;
        const m = asMeta(c.meta);
        const before = m.before || {};
        const after = m.after || {};
        const keys = sortedDiffKeys(before, after);
        if (keys.length !== 1 || keys[0] !== 'dataProperties') return null;
        const d = diffNamedArray(before.dataProperties, after.dataProperties);
        if (!d || d.modified.length) return null;
        if (d.added.length && !d.removed.length) return { verb: 'added', names: d.added };
        if (d.removed.length && !d.added.length) return { verb: 'removed', names: d.removed };
        return null;
    }

    function changeActionLabel(c, meta) {
        const attr = attributeOnlyChange(c);
        if (attr) return 'Attribute ' + attr.verb;
        return meta.label;
    }

    function changeItem(c) {
        const meta = CHANGE_META[c.action] ||
            { icon: isRemoveAction(c.action) ? 'trash' : 'pencil-square',
              cls: 'text-primary', label: prettyAction(c.action) };
        const actionLabel = changeActionLabel(c, meta);
        const actionChip = '<span class="audit-action ' + esc(meta.cls) + '">' + esc(actionLabel) + '</span>';
        const agent = (c.source === 'agent')
            ? '<span class="badge bg-info-subtle text-info-emphasis" title="Change made by the AI assistant">' +
              '<i class="bi bi-robot me-1"></i>AI</span>'
            : '';
        const time = '<span class="audit-time">' + fmtTime(c.occurred_at || c.created_at) + '</span>';
        const who = '<div class="audit-meta" data-i18n-skip>' + esc(c.actor || 'unknown') + '</div>';
        const marker = isRemoveAction(c.action) ? 'audit-marker-remove' : 'audit-marker-change';
        if (c.action === 'agent_auto_map_run') {
            const head = '<div class="audit-head">' +
                '<span class="audit-asset">Auto-map</span>' + agent + time + '</div>';
            return node(
                marker,
                meta.icon,
                head + agentRunReport(c.meta || {}, c.summary || '') + who,
                actionLabel
            );
        }
        const head = '<div class="audit-head">' + actionChip + changeDetail(c) + agent + time + '</div>';
        return node(marker, meta.icon, head + who, actionLabel);
    }

    function prepareItem(run, idx) {
        const st = (run.status || '').toLowerCase();
        const map = {
            success: ['text-success', 'check-circle', 'Initialize succeeded'],
            error: ['text-danger', 'x-circle', 'Initialize failed'],
            cancelled: ['text-warning', 'slash-circle', 'Initialize cancelled'],
        };
        const cfg = map[st] || ['text-secondary', 'hdd-stack', 'Initialize'];
        const ver = run.version ? '<span class="badge bg-secondary ms-1">v' + esc(run.version) + '</span>' : '';
        const dur = fmtDuration(run.duration_s);
        const bits = [];
        if (Number(run.triple_count)) bits.push(esc(Number(run.triple_count).toLocaleString()) + ' triples');
        if (dur) bits.push(dur);
        if (run.graph_engine) bits.push(esc(run.graph_engine));
        const metaLine = bits.length ? '<div class="audit-meta">' + bits.join(' &middot; ') + '</div>' : '';
        const msg = run.error
            ? '<div class="audit-comment text-danger" data-i18n-skip>' + esc(run.error) + '</div>'
            : (run.message ? '<div class="audit-comment oc-md" data-i18n-skip>' + renderMarkdown(run.message) + '</div>' : '');
        const detailsBtn = '<button type="button" class="btn btn-sm btn-outline-primary audit-details" ' +
            'data-run-idx="' + idx + '" title="View initialize run details">' +
            '<i class="bi bi-eye"></i></button>';
        const head = '<div class="audit-head">' +
            '<span class="audit-title ' + cfg[0] + '">' + esc(cfg[2]) + '</span>' +
            ver +
            '<span class="audit-time">' + fmtTime(run.started_at || run.finished_at) + '</span>' +
            detailsBtn + '</div>';
        return node('audit-marker-build', cfg[1], head + metaLine + msg, cfg[2]);
    }

    function githubItem(c) {
        const meta = GITHUB_META[c.action] || { icon: 'github', cls: 'text-secondary', label: prettyAction(c.action) };
        const m = c.meta || {};
        const ver = c.version ? '<span class="badge bg-secondary ms-1">v' + esc(c.version) + '</span>' : '';
        const sha = m.commit_sha
            ? (m.commit_url
                ? '<a class="audit-chip" href="' + esc(m.commit_url) + '" target="_blank" rel="noopener" ' +
                  'title="Open the commit on GitHub"><i class="bi bi-git me-1"></i>' + esc(m.commit_sha.slice(0, 7)) + '</a>'
                : '<span class="audit-chip">' + esc(m.commit_sha.slice(0, 7)) + '</span>')
            : '';
        const tag = m.tag ? '<span class="audit-chip"><i class="bi bi-tag me-1"></i>' + esc(m.tag) + '</span>' : '';
        const head = '<div class="audit-head">' +
            '<span class="audit-title ' + meta.cls + '">' + esc(meta.label) + '</span>' +
            ver + sha + tag +
            '<span class="audit-time">' + fmtTime(c.occurred_at || c.created_at) + '</span></div>';
        const lines = [];
        if (m.message) lines.push('<div class="text-danger">' + esc(m.message) + '</div>');
        (m.errors || []).forEach((e) => lines.push('<div class="text-warning">' + esc(e) + '</div>'));
        const detail = lines.length ? '<div class="audit-comment" data-i18n-skip>' + lines.join('') + '</div>' : '';
        const who = '<div class="audit-meta" data-i18n-skip>' + esc(c.actor || 'OntoBricks') +
            (m.repository ? ' &middot; ' + esc(m.repository) : '') + '</div>';
        return node('audit-marker-github', meta.icon, head + detail + who, meta.label);
    }
})();
