/**
 * Mapping Diagnostics – calls GET /mapping/diagnostics and renders results.
 */
(function () {
    'use strict';

    var _STATUS_ICON = {
        ok:      '<i class="bi bi-check-circle-fill text-success"></i>',
        warning: '<i class="bi bi-exclamation-triangle-fill text-warning"></i>',
        error:   '<i class="bi bi-x-circle-fill text-danger"></i>'
    };

    function _icon(status) {
        return _STATUS_ICON[status] || _STATUS_ICON.ok;
    }

    function _escapeHtml(str) {
        if (!str) return '';
        var div = document.createElement('div');
        div.appendChild(document.createTextNode(str));
        return div.innerHTML;
    }

    /**
     * Button that opens the item on the Mapping canvas. It sits next to the
     * collapsible header, not in it, so clicking it never toggles the details.
     */
    function _jumpButton(type, uri, label) {
        if (!uri) return '';
        return '<button type="button" class="btn btn-sm btn-outline-primary diag-jump-btn"' +
            ' data-jump-type="' + type + '"' +
            ' data-jump-uri="' + escapeAttr(uri) + '"' +
            ' data-jump-label="' + escapeAttr(label || uri) + '"' +
            ' aria-label="Open ' + escapeAttr(label || uri) + ' in Studio"' +
            ' title="Show this item on the Mapping canvas">' +
            '<i class="bi bi-crosshair me-1"></i>Open in Studio</button>';
    }

    /** The canvas URI of this row: a reused relationship has one per pair. */
    function _pairUri(rel) {
        var ontology = (window.MappingState || {}).loadedOntology || {};
        var isClass = function (name, shown) {
            var cls = (ontology.classes || []).find(function (c) { return c.name === name; }) || {};
            return [name, cls.label, cls.uri].includes(shown);
        };
        var row = (ontology.properties || []).find(function (p) {
            return p.reused && PropertyPairs.plainUri(p.uri) === rel.property
                && isClass(p.domain, rel.source_class) && isClass(p.range, rel.target_class);
        });
        return row ? row.uri : rel.property;
    }

    /** Close the dialog, then show the item once it is gone. */
    function _jumpToItem(btn) {
        var modalEl = document.getElementById('mappingDiagnosticsModal');
        modalEl.addEventListener('hidden.bs.modal', function () {
            window.focusMappingItem(btn.dataset.jumpType, btn.dataset.jumpUri, btn.dataset.jumpLabel);
        }, { once: true });
        bootstrap.Modal.getOrCreateInstance(modalEl).hide();
    }

    function _safeId(prefix, value) {
        return prefix + (value || '' + Math.random()).replace(/[^a-zA-Z0-9_-]/g, '_');
    }

    function _countBadge(rowCount) {
        if (rowCount === null || rowCount === undefined) return '';
        var n = Number(rowCount);
        var label = n.toLocaleString() + (n === 1 ? ' row' : ' rows');
        var cls = n > 0 ? 'diag-count-badge' : 'diag-count-badge diag-count-empty';
        return '<span class="' + cls + '" title="Rows returned by the source query">' +
            '<i class="bi bi-table"></i> ' + _escapeHtml(label) + '</span>';
    }

    function _isDrift(check) {
        return (check.check || '').indexOf('schema_drift:') === 0;
    }

    /**
     * Header badge counting bound columns that vanished from the source table.
     * Distinct from a plain warning: the mapping is fine, the upstream moved.
     */
    function _driftBadge(checks) {
        var n = (checks || []).filter(_isDrift).length;
        if (!n) return '';
        return '<span class="badge bg-warning text-dark ms-2" ' +
            'title="Bound column(s) no longer exist in the source table">' +
            '<i class="bi bi-database-exclamation"></i> ' + n + ' drifted</span>';
    }

    function _issueChecks(checks) {
        return (checks || []).filter(function (c) {
            return c.status && c.status !== 'ok';
        });
    }

    function _hasIssues(item) {
        return item.status === 'error' || item.status === 'warning' ||
            _issueChecks(item.checks).length > 0;
    }

    function _renderChecks(checks) {
        var issues = _issueChecks(checks);
        if (!issues.length) return '';
        var rows = issues.map(function (c) {
            var drift = _isDrift(c);
            var icon = drift
                ? '<i class="bi bi-database-exclamation text-warning"></i>'
                : _icon(c.status);
            var name = drift
                ? c.check.replace('schema_drift:', '') + ' (schema drift)'
                : (c.check || '').replace(/^enum_values:/, 'Allowed values: ');
            return '<tr class="diag-check-row diag-check-' + c.status +
                    (drift ? ' diag-check-drift' : '') + '">' +
                '<td class="diag-check-icon">' + icon + '</td>' +
                '<td class="diag-check-name">' + _escapeHtml(name) + '</td>' +
                '<td class="diag-check-detail">' + _escapeHtml(c.detail) + '</td>' +
                '</tr>';
        });
        return '<table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap diag-checks-table">' +
            '<tbody>' + rows.join('') + '</tbody></table>';
    }

    function _renderEntityRow(ent) {
        var id = _safeId('diag-ent-', ent.ontology_class);
        var colsStr = ent.available_columns ? ent.available_columns.join(', ') : '—';
        var sourceDisplay = ent.source || '—';
        if (sourceDisplay.length > 120) sourceDisplay = sourceDisplay.substring(0, 120) + '…';

        return '<div class="diag-item diag-item-' + ent.status + '">' +
            '<div class="diag-item-row">' +
            '<div class="diag-item-header" data-bs-toggle="collapse" data-bs-target="#' + id + '">' +
                '<span class="diag-item-status">' + _icon(ent.status) + '</span>' +
                '<span class="diag-item-label">' + _escapeHtml(ent.label) + '</span>' +
                '<span class="diag-item-meta text-muted small ms-3">' + _escapeHtml(sourceDisplay) + '</span>' +
                _driftBadge(ent.checks) +
                _countBadge(ent.row_count) +
                '<i class="bi bi-chevron-down diag-chevron ms-auto"></i>' +
            '</div>' +
            _jumpButton('entity', ent.ontology_class, ent.label) +
            '</div>' +
            '<div id="' + id + '" class="collapse diag-item-body">' +
                '<div class="diag-detail-row"><strong>Entity URI:</strong> ' + _escapeHtml(ent.ontology_class) + '</div>' +
                '<div class="diag-detail-row"><strong>Source:</strong> <code>' + _escapeHtml(ent.source) + '</code></div>' +
                '<div class="diag-detail-row"><strong>Available columns:</strong> ' + _escapeHtml(colsStr) + '</div>' +
                _renderChecks(ent.checks) +
            '</div>' +
        '</div>';
    }

    function _renderPermissionRow(perm) {
        // The backend returns a flat list, one row per distinct
        // catalog.schema.table.  We use the same collapsible card shape
        // as entities/relationships so the visual style stays uniform,
        // even though there's only ever one inner check (`select`).
        var id = _safeId('diag-perm-', perm.table || perm.check);
        var refs = (perm.referenced_by || []).join(', ');
        var refsDisplay = refs.length > 160 ? refs.substring(0, 160) + '…' : refs;
        var label = perm.table || perm.check || 'Permission check';

        var inner = '<table class="table table-hover align-middle ob-runs-table ob-runs-table--wrap diag-checks-table">' +
            '<tbody><tr class="diag-check-row diag-check-' + perm.status + '">' +
                '<td class="diag-check-icon">' + _icon(perm.status) + '</td>' +
                '<td class="diag-check-name">' + _escapeHtml(perm.check || 'select') + '</td>' +
                '<td class="diag-check-detail">' + _escapeHtml(perm.detail) + '</td>' +
            '</tr></tbody></table>';

        return '<div class="diag-item diag-item-' + perm.status + '">' +
            '<div class="diag-item-header" data-bs-toggle="collapse" data-bs-target="#' + id + '">' +
                '<span class="diag-item-status">' + _icon(perm.status) + '</span>' +
                '<span class="diag-item-label"><code>' + _escapeHtml(label) + '</code></span>' +
                '<span class="diag-item-meta text-muted small ms-3">' + _escapeHtml(refsDisplay) + '</span>' +
                '<i class="bi bi-chevron-down diag-chevron ms-auto"></i>' +
            '</div>' +
            '<div id="' + id + '" class="collapse diag-item-body">' +
                (perm.table
                    ? '<div class="diag-detail-row"><strong>Table:</strong> <code>' + _escapeHtml(perm.table) + '</code></div>'
                    : '') +
                (refs
                    ? '<div class="diag-detail-row"><strong>Referenced by:</strong> ' + _escapeHtml(refs) + '</div>'
                    : '') +
                inner +
            '</div>' +
        '</div>';
    }

    function _renderRelRow(rel) {
        var id = _safeId('diag-rel-', [rel.property, rel.source_class, rel.target_class].join('-'));

        return '<div class="diag-item diag-item-' + rel.status + '">' +
            '<div class="diag-item-row">' +
            '<div class="diag-item-header" data-bs-toggle="collapse" data-bs-target="#' + id + '">' +
                '<span class="diag-item-status">' + _icon(rel.status) + '</span>' +
                '<span class="diag-item-label">' + _escapeHtml(rel.label) + '</span>' +
                '<span class="diag-item-meta text-muted small ms-3">' +
                    _escapeHtml(rel.source_class || '') + ' → ' + _escapeHtml(rel.target_class || '') +
                '</span>' +
                _driftBadge(rel.checks) +
                _countBadge(rel.row_count) +
                '<i class="bi bi-chevron-down diag-chevron ms-auto"></i>' +
            '</div>' +
            _jumpButton('relationship', _pairUri(rel), rel.label) +
            '</div>' +
            '<div id="' + id + '" class="collapse diag-item-body">' +
                '<div class="diag-detail-row"><strong>Property URI:</strong> ' + _escapeHtml(rel.property) + '</div>' +
                '<div class="diag-detail-row"><strong>Source:</strong> ' + _escapeHtml(rel.source_class) +
                    ' &rarr; <strong>Target:</strong> ' + _escapeHtml(rel.target_class) + '</div>' +
                _renderChecks(rel.checks) +
            '</div>' +
        '</div>';
    }

    function _updateBadge(badgeId, items) {
        var el = document.getElementById(badgeId);
        if (!el) return;
        var errors = items.filter(function (i) { return i.status === 'error'; }).length;
        var warnings = items.filter(function (i) { return i.status === 'warning'; }).length;
        el.textContent = items.length;
        el.className = 'badge ms-2 ' + (
            errors > 0 ? 'bg-danger' : warnings > 0 ? 'bg-warning text-dark' : 'bg-success'
        );
    }

    function _showSection(id, visible) {
        var el = document.getElementById(id);
        if (el) el.classList.toggle('d-none', !visible);
    }

    /** True when the backend found no entity, relationship or source table to check. */
    function _isNothingMapped(data) {
        var summary = data.summary || {};
        return !(summary.total || 0)
            && !(data.entities || []).length
            && !(data.relationships || []).length
            && !(data.permissions || []).length;
    }

    /**
     * Nothing is mapped yet: "No ... issues" under green zero badges would read
     * as a clean bill of health, so show a dedicated state that points at the fix.
     */
    function _showNothingMapped() {
        var canEdit = !(window.OB && typeof window.OB.canEditOntology === 'function'
            && !window.OB.canEditOntology());
        var btn = document.getElementById('diagNothingMappedAutoMapBtn');
        if (btn) btn.classList.toggle('d-none', !canEdit || typeof window.AutoAssignModule === 'undefined');
        _showSection('diagNothingMapped', true);
    }

    async function runDiagnostics() {
        _showSection('diagEmptyState', false);
        _showSection('diagNothingMapped', false);
        _showSection('diagResults', false);
        _showSection('diagKpiTiles', false);
        _showSection('diagLoading', true);

        try {
            var resp = await fetch('/mapping/diagnostics');
            if (!resp.ok) throw new Error('HTTP ' + resp.status);
            var data = await resp.json();

            if (!data.success) throw new Error(data.message || 'Diagnostics failed');

            if (_isNothingMapped(data)) {
                _showNothingMapped();
                return;
            }

            var summary = data.summary || {};
            document.getElementById('diagTotalCount').textContent = summary.total || 0;
            document.getElementById('diagOkCount').textContent = summary.ok || 0;
            document.getElementById('diagWarningCount').textContent = summary.warnings || 0;
            document.getElementById('diagErrorCount').textContent = summary.errors || 0;

            var entities = (data.entities || []).filter(_hasIssues);
            var rels = (data.relationships || []).filter(_hasIssues);
            var perms = (data.permissions || []).filter(_hasIssues);

            document.getElementById('diagEntitiesBody').innerHTML =
                entities.map(_renderEntityRow).join('') || '<p class="text-muted p-3">No entity mapping issues.</p>';
            _updateBadge('diagEntityBadge', entities);

            document.getElementById('diagRelationshipsBody').innerHTML =
                rels.map(_renderRelRow).join('') || '<p class="text-muted p-3">No relationship mapping issues.</p>';
            _updateBadge('diagRelBadge', rels);

            document.getElementById('diagPermissionsBody').innerHTML =
                perms.map(_renderPermissionRow).join('') ||
                '<p class="text-muted p-3">No source table permission issues.</p>';
            _updateBadge('diagPermBadge', perms);

            _showSection('diagKpiTiles', true);
            _showSection('diagResults', true);

        } catch (err) {
            console.error('Diagnostics error:', err);
            document.getElementById('diagEntitiesBody').innerHTML =
                '<div class="alert alert-danger m-3">' + _escapeHtml(err.message) + '</div>';
            _showSection('diagResults', true);
        } finally {
            _showSection('diagLoading', false);
        }
    }

    function openDiagnosticsModal() {
        var modalEl = document.getElementById('mappingDiagnosticsModal');
        if (!modalEl || typeof bootstrap === 'undefined' || !bootstrap.Modal) {
            if (typeof showNotification === 'function') {
                showNotification('Diagnostics dialog is not available.', 'warning');
            }
            return;
        }
        bootstrap.Modal.getOrCreateInstance(modalEl).show();
        runDiagnostics();
    }

    window.MappingDiagnostics = {
        open: openDiagnosticsModal,
        run: runDiagnostics
    };

    document.addEventListener('DOMContentLoaded', function () {
        var btn = document.getElementById('runDiagnosticsBtn');
        if (btn) btn.addEventListener('click', runDiagnostics);

        var results = document.getElementById('diagResults');
        if (results) {
            results.addEventListener('click', function (e) {
                var jumpBtn = e.target.closest('.diag-jump-btn');
                if (jumpBtn) _jumpToItem(jumpBtn);
            });
        }

        // Run Auto-Map once this popup is fully closed, so the page (not a stacked
        // modal) shows the busy state.
        var autoMapBtn = document.getElementById('diagNothingMappedAutoMapBtn');
        var diagModalEl = document.getElementById('mappingDiagnosticsModal');
        if (autoMapBtn && diagModalEl) {
            autoMapBtn.addEventListener('click', function () {
                diagModalEl.addEventListener('hidden.bs.modal', function () {
                    if (typeof AutoAssignModule !== 'undefined') AutoAssignModule.runFromPage();
                }, { once: true });
                bootstrap.Modal.getOrCreateInstance(diagModalEl).hide();
            });
        }

        var params = new URLSearchParams(window.location.search);
        var autoOpen = params.get('open') === 'diagnostics'
            || window.__OB_OPEN_MAPPING_DIAGNOSTICS === true
            || window.location.hash === '#diagnostics'
            || params.get('section') === 'diagnostics';
        window.__OB_OPEN_MAPPING_DIAGNOSTICS = false;
        if (autoOpen) {
            setTimeout(openDiagnosticsModal, 300);
        }
    });
})();
