/**
 * OntoBricks - domain-validation.js
 * Populates the Project Validation dashboard.
 *
 * Context → General loads in three parallel slices (overview / documents /
 * graph) so ontology and mapping paint immediately while the slower UC and
 * Lakebase checks keep their own section spinners.
 */

var _validationState = {};

function _toggleBoxLoading(spinnerId, contentId, badgeId, isLoading) {
    const sp = document.getElementById(spinnerId);
    const ct = document.getElementById(contentId);
    const bg = document.getElementById(badgeId);
    if (sp) sp.classList.toggle('d-none', !isLoading);
    if (ct) ct.classList.toggle('d-none', isLoading);
    if (bg && isLoading) {
        bg.className = 'badge bg-secondary';
        bg.innerHTML = '<span class="spinner-border spinner-border-sm" style="width:.7rem;height:.7rem;" role="status" aria-hidden="true"></span>';
    }
}

function showValidationSectionSpinners() {
    const banner = document.getElementById('domainHealthBanner');
    if (banner) {
        banner.className = 'validation-health-banner mb-4 health-loading';
        banner.innerHTML =
            '<span id="domainHealthBannerSpinner" class="spinner-border spinner-border-sm text-secondary" role="status" aria-hidden="true"></span>' +
            '<div>Checking context health…</div>';
    }

    // Top tiles: inline spinner inside each tile's status container
    [
        'metadataTileStatus',
        'documentsTileStatus',
        'versionsTileStatus',
        'currentVersionTileStatus',
        'activeVersionTileStatus'
    ].forEach(function (id) {
        const el = document.getElementById(id);
        if (el) {
            el.innerHTML = '<span class="spinner-border spinner-border-sm text-secondary" role="status" aria-hidden="true"></span>';
        }
    });

    // Middle detail cards: spinner inside each card body + badge
    _toggleBoxLoading('ontologyEntitiesSpinner', 'ontologyEntitiesContent', 'ontologyValidationBadge', true);
    _toggleBoxLoading('ontologyRelSpinner', 'ontologyRelContent', 'ontologyRelValidationBadge', true);
    _toggleBoxLoading('mappingEntitiesSpinner', 'mappingEntitiesContent', 'mappingValidationBadge', true);
    _toggleBoxLoading('mappingRelSpinner', 'mappingRelContent', 'mappingRelValidationBadge', true);
    _toggleBoxLoading('mappingCompletionSpinner', 'mappingCompletionContent', 'mappingCompletionBadge', true);

    // Knowledge Graph card: spinner inside card body + badge
    _toggleBoxLoading('dtwinValidationSpinner', 'dtwinValidationContent', 'dtwinValidationBadge', true);
}

async function fetchValidationPart(part) {
    const response = await fetch(
        '/validate/detailed?parts=' + encodeURIComponent(part),
        { credentials: 'same-origin' }
    );
    const data = await response.json();
    if (!response.ok || data.success === false) {
        throw new Error((data && (data.detail || data.error || data.message)) || ('HTTP ' + response.status));
    }
    return data;
}

function applyValidationOverview(data) {
    Object.assign(_validationState, data);

    // Reveal card contents before drawing gauges so dimensions are valid
    _toggleBoxLoading('ontologyEntitiesSpinner', 'ontologyEntitiesContent', null, false);
    _toggleBoxLoading('ontologyRelSpinner', 'ontologyRelContent', null, false);
    _toggleBoxLoading('mappingEntitiesSpinner', 'mappingEntitiesContent', null, false);
    _toggleBoxLoading('mappingRelSpinner', 'mappingRelContent', null, false);
    _toggleBoxLoading('mappingCompletionSpinner', 'mappingCompletionContent', null, false);

    updateWarehouseTile(data);
    updateOntologyTile(data);
    updateMappingTile(data);
    updateMetadataTile(data);
    updateVersionTiles(data);
    updateOntologyCard(data);
    updateMappingCard(data);
    updateMissingItems(data);

    // Health still waits for the graph slice when present; otherwise paint now.
    if (_validationState.dtwin) {
        updateHealthBanner(_validationState);
    }
}

function applyValidationDocuments(data) {
    Object.assign(_validationState, data);
    updateDocumentsTile(data);
}

function applyValidationGraph(data) {
    Object.assign(_validationState, data);
    _toggleBoxLoading('dtwinValidationSpinner', 'dtwinValidationContent', null, false);
    updateDtwinTile(data);
    updateDtwinCard(data);
    if (_validationState.ontology_valid !== undefined) {
        updateHealthBanner(_validationState);
    }
}

async function loadValidationDetails() {
    _validationState = {};
    showValidationSectionSpinners();
    const tasks = [
        fetchValidationPart('overview')
            .then(applyValidationOverview)
            .catch(function (error) {
                console.error('Error loading validation overview:', error);
                _toggleBoxLoading('ontologyEntitiesSpinner', 'ontologyEntitiesContent', null, false);
                _toggleBoxLoading('ontologyRelSpinner', 'ontologyRelContent', null, false);
                _toggleBoxLoading('mappingEntitiesSpinner', 'mappingEntitiesContent', null, false);
                _toggleBoxLoading('mappingRelSpinner', 'mappingRelContent', null, false);
                _toggleBoxLoading('mappingCompletionSpinner', 'mappingCompletionContent', null, false);
                const banner = document.getElementById('domainHealthBanner');
                if (banner) {
                    banner.className = 'validation-health-banner health-error mb-4';
                    banner.innerHTML =
                        '<i class="bi bi-exclamation-triangle health-icon"></i>' +
                        '<div>Error loading validation status: ' + error.message + '</div>';
                }
            }),
        fetchValidationPart('documents')
            .then(applyValidationDocuments)
            .catch(function (error) {
                console.error('Error loading documents tile:', error);
                setTile('documentsTile', 'muted', 'Unavailable');
            }),
        fetchValidationPart('graph')
            .then(applyValidationGraph)
            .catch(function (error) {
                console.error('Error loading graph validation:', error);
                _toggleBoxLoading('dtwinValidationSpinner', 'dtwinValidationContent', null, false);
                setTile('dtwinTile', 'danger', 'Unavailable');
                const badge = document.getElementById('dtwinValidationBadge');
                if (badge) {
                    badge.className = 'badge bg-danger';
                    badge.textContent = 'Error';
                }
                if (_validationState.ontology_valid !== undefined) {
                    updateHealthBanner(_validationState);
                }
            }),
    ];
    await Promise.all(tasks);
    loadGraphMetricsSummary();
    loadMaterializedInferenceCount();
}

async function loadMaterializedInferenceCount() {
    const target = document.getElementById('psDtMaterializedInferenceCount');
    if (!target) return;
    try {
        const response = await fetch('/dtwin/reasoning/inferred', {
            credentials: 'same-origin'
        });
        const data = await response.json();
        if (!response.ok || !data.success || !data.purge_supported) {
            target.textContent = 'N/A';
            return;
        }
        const count = Number(data.materialized_inference_count || 0);
        target.textContent = count.toLocaleString();
    } catch (error) {
        target.textContent = 'N/A';
    }
}

/* ── Graph structure metrics summary ─────────── */
async function loadGraphMetricsSummary() {
    const spinner = document.getElementById('graphStructureSpinner');
    const content = document.getElementById('graphStructureContent');
    const errorEl = document.getElementById('graphStructureError');
    const emptyEl = document.getElementById('graphStructureEmpty');
    const badge = document.getElementById('graphStructureBadge');
    try {
        const resp = await fetch('/dtwin/metrics/summary', { credentials: 'same-origin' });
        const data = await resp.json();
        // No analysis has been run yet for this version: the metrics are now
        // computed asynchronously on the KG Analytics page and cached, so show
        // a prompt instead of recomputing here.
        if (data.success && data.has_result === false) {
            if (spinner) spinner.classList.add('d-none');
            if (emptyEl) emptyEl.classList.remove('d-none');
            if (badge) { badge.textContent = 'Not computed'; badge.className = 'badge bg-secondary'; }
            return;
        }
        if (!data.success || !data.stats) {
            if (spinner) spinner.classList.add('d-none');
            if (errorEl) errorEl.classList.remove('d-none');
            if (badge) { badge.textContent = 'Unavailable'; badge.className = 'badge bg-secondary'; }
            return;
        }
        const s = data.stats;
        const setText = (id, val) => { const el = document.getElementById(id); if (el) el.textContent = val; };
        setText('gsNodeCount', s.node_count != null ? s.node_count.toLocaleString() : '—');
        setText('gsEdgeCount', s.edge_count != null ? s.edge_count.toLocaleString() : '—');
        setText('gsComponents', s.connected_components != null ? s.connected_components : '—');
        setText('gsAvgDegree', s.avg_degree != null ? s.avg_degree.toFixed(2) : '—');
        setText('gsDensity', s.density != null ? s.density.toFixed(6) : '—');

        const topEl = document.getElementById('gsTopPagerank');
        if (topEl && data.top_pagerank && data.top_pagerank.length > 0) {
            const items = data.top_pagerank.slice(0, 5).map(function (uri) {
                const local = uri.split(/[/#]/).pop() || uri;
                return '<span class="badge bg-light text-dark border me-1 mb-1" title="' + uri + '">' + local + '</span>';
            });
            topEl.innerHTML = items.join('');
        }

        if (spinner) spinner.classList.add('d-none');
        if (content) content.classList.remove('d-none');
        if (badge) { badge.textContent = s.node_count + ' nodes'; badge.className = 'badge bg-success'; }
    } catch (e) {
        if (spinner) spinner.classList.add('d-none');
        if (errorEl) errorEl.classList.remove('d-none');
        if (badge) { badge.textContent = 'Error'; badge.className = 'badge bg-danger'; }
        console.warn('[GraphStructure] Could not load metrics summary:', e);
    }
}

/* ── Health banner ────────────────────────────── */
function updateHealthBanner(data) {
    const banner = document.getElementById('domainHealthBanner');
    if (!banner) return;
    banner.style.display = '';

    const ready = data.ontology_valid && data.mapping_valid;
    const dtwin = data.dtwin || {};
    const warehouse = data.warehouse || {};
    const hasWarehouse = !!warehouse.warehouse_id;

    if (ready && dtwin.indicator === 'green' && hasWarehouse) {
        banner.className = 'validation-health-banner health-ready mb-4';
        banner.innerHTML = '<i class="bi bi-check-circle-fill health-icon"></i>' +
            '<div><strong>Context fully operational</strong> — Ontology, Mapping, Warehouse and Knowledge Graph are all healthy.</div>';
        return;
    }

    const issues = [];
    if (!hasWarehouse) issues.push('SQL Warehouse not configured');
    if (!data.ontology_valid) issues.push('Ontology invalid');
    if (!data.mapping_valid) issues.push('Mapping incomplete');
    if (dtwin.indicator === 'red') issues.push('Knowledge Graph not prepared');
    else if (dtwin.indicator === 'orange') issues.push('Knowledge Graph partially ready');

    if (!data.ontology_valid || !data.mapping_valid || !hasWarehouse) {
        banner.className = 'validation-health-banner health-error mb-4';
        banner.innerHTML = '<i class="bi bi-exclamation-triangle-fill health-icon"></i>' +
            '<div><strong>Action needed</strong> — ' + issues.join(' · ') + '</div>';
    } else {
        banner.className = 'validation-health-banner health-warning mb-4';
        banner.innerHTML = '<i class="bi bi-exclamation-circle health-icon"></i>' +
            '<div><strong>Almost ready</strong> — ' + issues.join(' · ') + '</div>';
    }
}

/* ── Tile helpers ─────────────────────────────── */
function setTile(id, state, status) {
    const tile = document.getElementById(id);
    if (!tile) return;
    tile.className = 'validation-tile tile-' + state;
    const statusEl = tile.querySelector('.validation-tile-status');
    if (statusEl) statusEl.textContent = status;
}

function updateWarehouseTile(data) {
    const wh = data.warehouse || {};
    if (wh.warehouse_id) {
        setTile('warehouseTile', 'success', 'Connected');
    } else {
        setTile('warehouseTile', 'danger', 'Not configured');
    }
}

function updateOntologyTile(data) {
    if (data.ontology_valid) {
        const cls = (data.ontology_stats || {}).classes || 0;
        setTile('ontologyTile', 'success', cls + ' entities — Valid');
    } else {
        const issues = data.ontology_issues || [];
        setTile('ontologyTile', 'danger', issues[0] || 'Invalid');
    }
}

function updateMappingTile(data) {
    if (data.mapping_valid) {
        setTile('mappingTile', 'success', 'Complete');
    } else {
        const stats = data.mapping_stats || {};
        const total = (stats.total_classes || 0) + (stats.total_properties || 0);
        const mapped = (stats.entities || 0) + (stats.relationships || 0);
        if (total > 0) {
            const pct = Math.round((mapped / total) * 100);
            setTile('mappingTile', pct >= 50 ? 'warning' : 'danger', pct + '% complete');
        } else {
            setTile('mappingTile', 'muted', 'No items to map');
        }
    }
}

function updateDtwinTile(data) {
    const dt = data.dtwin || {};
    if (dt.indicator === 'green') {
        const tripleLabel = dt.count ? dt.count.toLocaleString() + ' triples' : 'Active';
        setTile('dtwinTile', 'success', tripleLabel);
    } else if (dt.indicator === 'orange') {
        setTile('dtwinTile', 'warning', 'Partially ready');
    } else {
        setTile('dtwinTile', 'danger', 'Not prepared');
    }
}

function updateMetadataTile(data) {
    var count = data.metadata_table_count;
    if (count > 0) {
        setTile('metadataTile', 'success', count + ' table' + (count !== 1 ? 's' : '') + ' imported');
    } else {
        setTile('metadataTile', 'muted', 'No tables imported');
    }
}

function updateDocumentsTile(data) {
    var count = data.document_count;
    if (count === null || count === undefined) {
        setTile('documentsTile', 'muted', 'Not checked yet');
    } else if (count > 0) {
        setTile('documentsTile', 'success', count + ' document' + (count !== 1 ? 's' : ''));
    } else {
        setTile('documentsTile', 'muted', 'No documents');
    }
}

/* ── Version tiles ────────────────────────────── */
function updateVersionTiles(data) {
    var version = data.domain_version || '1';
    setTile('currentVersionTile', 'success', 'v' + version);

    fetch('/domain/version-status', { credentials: 'same-origin' })
        .then(function(r) { return r.json(); })
        .then(function(vs) {
            if (vs.success && vs.available_versions) {
                var count = vs.available_versions.length;
                setTile('versionsTile', 'success', count + ' version' + (count !== 1 ? 's' : ''));
                if (vs.active_version) {
                    var loadedIsActive = vs.version === vs.active_version;
                    setTile('activeVersionTile', loadedIsActive ? 'success' : 'warning',
                        'v' + vs.active_version + (loadedIsActive ? '' : ' (not loaded)'));
                } else {
                    setTile('activeVersionTile', 'muted', 'None');
                }
            } else {
                setTile('versionsTile', 'muted', '1 version');
                setTile('activeVersionTile', 'muted', 'None');
            }
        })
        .catch(function() {
            setTile('versionsTile', 'muted', '1 version');
            setTile('activeVersionTile', 'muted', '—');
        });
}

/* ── Ontology detail cards (split: entities + relationships) ── */
function updateOntologyCard(data) {
    const wrapper = document.getElementById('ontologyValidationCard');
    const card = wrapper ? wrapper.querySelector('.card') || wrapper : wrapper;
    const badge = document.getElementById('ontologyValidationBadge');
    const issuesDiv = document.getElementById('ontologyIssues');
    const warningsDiv = document.getElementById('ontologyWarnings');

    const relCard = document.getElementById('ontologyRelCard');
    const relBadge = document.getElementById('ontologyRelValidationBadge');

    document.getElementById('ontologyClassCount').textContent = (data.ontology_stats || {}).classes || 0;
    document.getElementById('ontologyPropertyCount').textContent = (data.ontology_stats || {}).properties || 0;

    var validClass = data.ontology_valid ? 'validation-card-valid' : 'validation-card-invalid';
    var badgeClass = data.ontology_valid ? 'badge bg-success' : 'badge bg-danger';
    var badgeText = data.ontology_valid ? 'Valid' : 'Invalid';

    if (card) card.className = 'card validation-detail-card h-100 ' + validClass;
    if (badge) { badge.className = badgeClass; badge.textContent = badgeText; }
    if (relCard) relCard.className = 'card validation-detail-card h-100 ' + validClass;
    if (relBadge) { relBadge.className = badgeClass; relBadge.textContent = badgeText; }

    const issues = data.ontology_issues || [];
    issuesDiv.innerHTML = issues.length > 0
        ? '<div class="alert alert-danger py-2 mb-2 small"><strong><i class="bi bi-exclamation-circle me-1"></i>Issues:</strong><ul class="mb-0 ps-3 mt-1">' + issues.map(function(i) { return '<li>' + i + '</li>'; }).join('') + '</ul></div>'
        : '';

    const warnings = data.ontology_warnings || [];
    warningsDiv.innerHTML = warnings.length > 0
        ? '<div class="alert alert-warning py-2 mb-0 small"><strong><i class="bi bi-exclamation-triangle me-1"></i>Warnings:</strong><ul class="mb-0 ps-3 mt-1">' + warnings.map(function(w) { return '<li>' + w + '</li>'; }).join('') + '</ul></div>'
        : '';
}

/* ── Cockpit gauge helper ─────────────────────── */
var _cockpitGauges = {};

function _drawCockpitGauge(canvasId, score) {
    if (_cockpitGauges[canvasId]) {
        _cockpitGauges[canvasId].destroy();
        delete _cockpitGauges[canvasId];
    }
    var canvas = document.getElementById(canvasId);
    if (!canvas) return;
    var ctx = canvas.getContext('2d');

    if (score == null) {
        ctx.clearRect(0, 0, canvas.width, canvas.height);
        canvas.parentElement.style.opacity = '0.3';
        return;
    }
    canvas.parentElement.style.opacity = '1';

    var val = Math.max(0, Math.min(100, Math.round(score)));
    var color = val === 100 ? '#198754' : val >= 80 ? '#ffc107' : '#dc3545';
    var remaining = 100 - val;

    _cockpitGauges[canvasId] = new Chart(ctx, {
        type: 'doughnut',
        data: {
            datasets: [{
                data: [val, remaining],
                backgroundColor: [color, '#e9ecef'],
                borderWidth: 0,
                circumference: 180,
                rotation: 270,
            }]
        },
        options: {
            responsive: false,
            cutout: '70%',
            plugins: { legend: { display: false }, tooltip: { enabled: false } },
            layout: { padding: 0 },
        },
        plugins: [{
            id: 'cockpitGaugeLabel',
            afterDraw: function(chart) {
                var c = chart.ctx, w = chart.width, h = chart.height;
                var cx = w / 2, cy = h - 4;
                c.save();
                c.textAlign = 'center';
                c.textBaseline = 'bottom';
                c.font = 'bold 14px system-ui, sans-serif';
                c.fillStyle = color;
                c.fillText(val + '%', cx, cy);
                c.restore();
            }
        }],
    });
}

/* ── Mapping detail cards (split: entities, relationships, completion) ── */
function updateMappingCard(data) {
    var wrapper = document.getElementById('mappingValidationCard');
    var card = wrapper ? wrapper.querySelector('.card') || wrapper : wrapper;
    var badge = document.getElementById('mappingValidationBadge');
    var relCard = document.getElementById('mappingRelCard');
    var relBadge = document.getElementById('mappingRelValidationBadge');
    var compCard = document.getElementById('mappingCompletionCard');
    var compBadge = document.getElementById('mappingCompletionBadge');
    var issuesDiv = document.getElementById('mappingIssues');
    var warningsDiv = document.getElementById('mappingWarnings');

    var stats = data.mapping_stats || {};
    var entityMappings = stats.entities || 0;
    var totalClasses = stats.total_classes || 0;
    var relMappings = stats.relationships || 0;
    var totalProperties = stats.total_properties || 0;
    var ignoredEntities = stats.ignored_entities || 0;
    var ignoredRelationships = stats.ignored_relationships || 0;

    document.getElementById('mappedEntitiesCount').textContent = entityMappings;
    document.getElementById('totalEntitiesCount').textContent = totalClasses;
    document.getElementById('mappedRelationshipsCount').textContent = relMappings;
    document.getElementById('totalRelationshipsCount').textContent = totalProperties;

    var ignoredEntitiesEl = document.getElementById('ignoredEntitiesLabel');
    if (ignoredEntitiesEl) {
        if (ignoredEntities > 0) {
            ignoredEntitiesEl.innerHTML = '<i class="bi bi-eye-slash me-1"></i>' + ignoredEntities + ' ignored';
            ignoredEntitiesEl.style.display = '';
        } else {
            ignoredEntitiesEl.style.display = 'none';
        }
    }
    var ignoredRelsEl = document.getElementById('ignoredRelationshipsLabel');
    if (ignoredRelsEl) {
        if (ignoredRelationships > 0) {
            ignoredRelsEl.innerHTML = '<i class="bi bi-eye-slash me-1"></i>' + ignoredRelationships + ' ignored';
            ignoredRelsEl.style.display = '';
        } else {
            ignoredRelsEl.style.display = 'none';
        }
    }

    var entityPct = totalClasses > 0 ? (entityMappings / totalClasses) * 100 : null;
    var relPct = totalProperties > 0 ? (relMappings / totalProperties) * 100 : null;
    var totalItems = totalClasses + totalProperties;
    var overallPct = totalItems > 0 ? ((entityMappings + relMappings) / totalItems) * 100 : null;

    _drawCockpitGauge('gaugeMappingEntities', entityPct);
    _drawCockpitGauge('gaugeMappingRels', relPct);
    _drawCockpitGauge('gaugeMappingCompletion', overallPct);

    if (compBadge) {
        var pctText = overallPct != null ? Math.round(overallPct) + '%' : '—';
        compBadge.textContent = pctText;
    }

    var validClass = data.mapping_valid ? 'validation-card-valid' : 'validation-card-invalid';
    var badgeClass = data.mapping_valid ? 'badge bg-success' : 'badge bg-danger';
    var badgeText = data.mapping_valid ? 'Complete' : 'Incomplete';

    if (card) card.className = 'card validation-detail-card h-100 ' + validClass;
    if (badge) { badge.className = badgeClass; badge.textContent = badgeText; }
    if (relCard) relCard.className = 'card validation-detail-card h-100 ' + validClass;
    if (relBadge) { relBadge.className = badgeClass; relBadge.textContent = badgeText; }
    if (compCard) compCard.className = 'card validation-detail-card h-100 ' + validClass;

    var issues = data.mapping_issues || [];
    issuesDiv.innerHTML = issues.length > 0
        ? '<div class="alert alert-danger py-2 mb-2 small"><strong><i class="bi bi-exclamation-circle me-1"></i>Issues:</strong><ul class="mb-0 ps-3 mt-1">' + issues.map(function(i) { return '<li>' + i + '</li>'; }).join('') + '</ul></div>'
        : '';

    var warnings = data.mapping_warnings || [];
    warningsDiv.innerHTML = warnings.length > 0
        ? '<div class="alert alert-warning py-2 mb-0 small"><strong><i class="bi bi-exclamation-triangle me-1"></i>Warnings:</strong><ul class="mb-0 ps-3 mt-1">' + warnings.map(function(w) { return '<li>' + w + '</li>'; }).join('') + '</ul></div>'
        : '';
}

/* ── Knowledge Graph detail card ─────────────────── */

/** Reusable existence badge (same pattern as query-sync.js _badge) */
function _dtBadge(flag, okText, failText, unknownText) {
    var s = 'style="font-size:.65rem;"';
    if (flag === true)
        return '<span class="badge bg-success-subtle text-success-emphasis border border-success-subtle" ' + s + '><i class="bi bi-check-circle-fill text-success me-1"></i>' + okText + '</span>';
    if (flag === false)
        return '<span class="badge bg-secondary-subtle text-secondary-emphasis border" ' + s + '><i class="bi bi-dash-circle me-1"></i>' + failText + '</span>';
    return '<span class="badge bg-secondary-subtle text-secondary-emphasis border" ' + s + '><i class="bi bi-dash-circle me-1"></i>' + (unknownText || 'N/A') + '</span>';
}

function _formatTimestamp(iso) {
    if (!iso) return null;
    return formatDateTime(iso);
}

function updateDtwinCard(data) {
    var card = document.getElementById('dtwinValidationCard');
    var badge = document.getElementById('dtwinValidationBadge');
    var dt = data.dtwin || {};

    // Card border + badge
    if (dt.indicator === 'green') {
        card.className = 'card validation-detail-card mb-4 validation-card-valid';
        badge.className = 'badge bg-success';
        badge.textContent = 'Active';
    } else if (dt.indicator === 'orange') {
        card.className = 'card validation-detail-card mb-4 validation-card-warning';
        badge.className = 'badge bg-warning text-dark';
        badge.textContent = 'Partial';
    } else {
        card.className = 'card validation-detail-card mb-4 validation-card-invalid';
        badge.className = 'badge bg-danger';
        badge.textContent = 'Not Prepared';
    }

    // Rebuild warning
    var warning = document.getElementById('psDtRebuildWarning');
    if (warning) {
        if (dt.needs_rebuild) {
            warning.classList.remove('d-none');
            warning.classList.add('d-flex');
        } else {
            warning.classList.remove('d-flex');
            warning.classList.add('d-none');
        }
    }

    // Timestamps
    var lastBuiltEl = document.getElementById('psDtLastBuilt');
    if (lastBuiltEl) {
        var fmtBuilt = _formatTimestamp(dt.last_built);
        if (fmtBuilt) {
            lastBuiltEl.innerHTML = '<i class="bi bi-check-circle-fill text-success me-1"></i>' + fmtBuilt;
        } else {
            lastBuiltEl.innerHTML = '<span class="text-muted">Never built</span>';
        }
    }
    var lastUpdateEl = document.getElementById('psDtLastUpdate');
    if (lastUpdateEl) {
        var fmtUpdate = _formatTimestamp(dt.last_update);
        if (fmtUpdate) {
            lastUpdateEl.innerHTML = '<i class="bi bi-info-circle-fill text-info me-1"></i>' + fmtUpdate;
        } else {
            lastUpdateEl.innerHTML = '<span class="text-muted">No changes yet</span>';
        }
    }

    var viewEl = document.getElementById('psDtExistView');
    if (viewEl) {
        viewEl.innerHTML = _dtBadge(dt.view_exists, 'Exists', 'Not found', 'Not configured');
        if (dt.view_check_error) viewEl.title = dt.view_check_error;
        else if (dt.view_table) viewEl.title = 'Queried: ' + dt.view_table;
        else viewEl.title = '';
    }

    var zcCard = document.getElementById('psDtZeroCopyCard');
    if (zcCard) {
        zcCard.classList.remove('border-success', 'border-danger');
        if (dt.view_exists === true) zcCard.classList.add('border-success');
        else if (dt.view_exists === false) zcCard.classList.add('border-danger');
    }

    var viewNameEl = document.getElementById('psDtViewName');
    if (viewNameEl) viewNameEl.textContent = dt.view_table || 'Not configured';

    var viewReasonEl = document.getElementById('psDtViewReason');
    if (viewReasonEl) {
        if (dt.view_check_error) {
            viewReasonEl.textContent = dt.view_check_error;
            viewReasonEl.style.display = '';
        } else {
            viewReasonEl.textContent = '';
            viewReasonEl.style.display = 'none';
        }
    }

    // Graph DB card — render engine-aware title and architecture.
    //
    // `dt.graph_engine` is the engine recorded on the domain at build time and
    // can be stale relative to the active global engine. Reconcile unconditionally
    // against `/settings/graph-engine`.
    var eng = dt.graph_engine || 'lakebase';
    var engineLabels = {
        'lakebase': 'Graph DB (Lakebase)',
        'databricks': 'Graph DB (Lakehouse)',
        'delta':     'Graph DB (Lakehouse)',
        'neo4j':    'Graph DB (Neo4j)'
    };

    function _psSetBackendBrandIcon(element, backend) {
        if (!element) return;
        var key = String(backend || 'lakebase').toLowerCase();
        var iconClass = 'ob-icon-postgresql';
        if (key === 'databricks' || key === 'delta' || key === 'lakehouse') {
            iconClass = 'ob-icon-lakehouse';
        } else if (key === 'neo4j') {
            iconClass = 'ob-icon-neo4j';
        }
        element.classList.remove(
            'ob-icon-postgresql',
            'ob-icon-lakehouse',
            'ob-icon-databricks',
            'ob-icon-neo4j',
            'd-none'
        );
        element.classList.add(iconClass);
    }

    function _psRenderEngineUi(activeEng) {
        var container = document.getElementById('psDtLakebaseDetails');
        var titleEl   = document.getElementById('psDtGraphBackendTitle');
        var graphIcon = document.getElementById('psDtGraphBackendIcon');
        var syncRow   = document.getElementById('psDtLakebaseSyncedUcRow');
        var boltRow   = document.getElementById('psDtNeo4jBoltCard');
        var graphFn   = document.getElementById('psDtLakebaseFullName');
        if (container) container.classList.remove('d-none');
        if (titleEl)   titleEl.textContent = engineLabels[activeEng] || ('Graph DB (' + activeEng + ')');
        _psSetBackendBrandIcon(graphIcon, activeEng);
        if (activeEng === 'neo4j') {
            if (syncRow) syncRow.classList.add('d-none');
            if (boltRow) boltRow.classList.remove('d-none');
            if (graphFn) graphFn.textContent = (dt.graph_name || 'Knowledge Graph');
        } else {
            if (syncRow) syncRow.classList.remove('d-none');
            if (boltRow) boltRow.classList.add('d-none');
        }
    }
    _psRenderEngineUi(eng);
    fetch('/settings/graph-engine', { credentials: 'same-origin' })
        .then(function (r) { return r.ok ? r.json() : null; })
        .then(function (data) {
            var globalEng = data && data.graph_engine;
            if (!globalEng || globalEng === eng) return;
            _psRenderEngineUi(globalEng);
        })
        .catch(function () { /* leave fallback in place */ });

    var graphCard = document.getElementById('psDtGraphCard');
    if (graphCard) {
        graphCard.classList.remove('border-success', 'border-danger');
        if (dt.lakebase_table_exists === true) graphCard.classList.add('border-success');
        else if (dt.lakebase_table_exists === false) graphCard.classList.add('border-danger');
    }

    if (eng === 'lakebase') {
        var psDb  = document.getElementById('psDtLakebaseDatabase');
        var psSch = document.getElementById('psDtLakebaseSchema');
        var psTbl = document.getElementById('psDtLakebaseTable');
        var psUcRow = document.getElementById('psDtLakebaseSyncedUcRow');
        var psUc    = document.getElementById('psDtLakebaseSyncedUc');
        if (psDb)  psDb.textContent  = dt.lakebase_database || '—';
        if (psSch) psSch.textContent = dt.lakebase_schema   || '—';
        if (psTbl) psTbl.textContent = dt.lakebase_table    || '—';
        var psFullName = document.getElementById('psDtLakebaseFullName');
        if (psFullName) {
            var db = dt.lakebase_database || '', sch = dt.lakebase_schema || '', tbl = dt.lakebase_table || '';
            psFullName.textContent = (db && sch && tbl) ? db + '.' + sch + '.' + tbl : (db || sch || tbl || '—');
        }
        var hasUcName = !!(dt.lakebase_synced_uc);
        if (psUc) psUc.textContent = dt.lakebase_synced_uc || '—';

        // existence badges
        var psTblExistsEl = document.getElementById('psDtLakebaseTableExists');
        if (psTblExistsEl) {
            if (dt.lakebase_table_exists === true) {
                psTblExistsEl.innerHTML = '<span class="badge bg-success-subtle text-success-emphasis border border-success-subtle" style="font-size:.65rem;"><i class="bi bi-check-circle-fill text-success me-1"></i>Exists</span>';
            } else if (dt.lakebase_table_exists === false) {
                psTblExistsEl.innerHTML = '<span class="badge bg-secondary-subtle text-secondary-emphasis border" style="font-size:.65rem;"><i class="bi bi-dash-circle me-1"></i>Not found</span>';
            } else {
                // null/undefined → live probe could not reach Lakebase
                psTblExistsEl.innerHTML = '<span class="badge bg-warning-subtle text-warning-emphasis border border-warning-subtle" style="font-size:.65rem;"><i class="bi bi-question-circle me-1"></i>Unable to check</span>';
                var psSp = psTblExistsEl.querySelector('span');
                if (psSp) psSp.title = dt.lakebase_check_error
                    ? String(dt.lakebase_check_error)
                    : 'Could not reach Lakebase Postgres to verify the triple table.';
            }
        }
        var psUcExistsEl = document.getElementById('psDtLakebaseSyncedUcExists');
        if (psUcExistsEl) {
            if (dt.lakebase_synced_uc_exists === true) {
                psUcExistsEl.innerHTML = '<span class="badge bg-success-subtle text-success-emphasis border border-success-subtle" style="font-size:.65rem;"><i class="bi bi-check-circle-fill text-success me-1"></i>Exists</span>';
            } else if (dt.lakebase_synced_uc_exists === false) {
                psUcExistsEl.innerHTML = '<span class="badge bg-secondary-subtle text-secondary-emphasis border" style="font-size:.65rem;"><i class="bi bi-dash-circle me-1"></i>Not found</span>';
            } else if (hasUcName) {
                // name is configured but existence probe didn't return yet / failed
                psUcExistsEl.innerHTML = '<span class="badge bg-warning-subtle text-warning-emphasis border border-warning-subtle" style="font-size:.65rem;" title="Could not verify whether the UC sync table exists."><i class="bi bi-question-circle me-1"></i>Unable to check</span>';
            } else {
                psUcExistsEl.innerHTML = '<span class="badge bg-secondary-subtle text-secondary-emphasis border" style="font-size:.65rem;"><i class="bi bi-dash-circle me-1"></i>Not found</span>';
            }
        }
    }

    // Triple count
    var tripleArea = document.getElementById('psDtTripleArea');
    var tripleVal = document.getElementById('psDtTripleValue');
    if (tripleArea) {
        var count = dt.triple_count || dt.count || 0;
        if (count > 0) {
            tripleArea.style.display = '';
            if (tripleVal) tripleVal.textContent = count.toLocaleString();
        } else {
            tripleArea.style.display = 'none';
        }
    }
}

/* ── Missing items ────────────────────────────── */
function updateMissingItems(data) {
    const card = document.getElementById('missingItemsCard');
    const entitiesList = document.getElementById('unmappedEntitiesList');
    const relationshipsList = document.getElementById('unmappedRelationshipsList');

    const unmappedEntities = data.unmapped_entities || [];
    const unmappedRelationships = data.unmapped_relationships || [];

    if (unmappedEntities.length === 0 && unmappedRelationships.length === 0) {
        card.style.display = 'none';
        return;
    }

    card.style.display = 'block';

    entitiesList.innerHTML = unmappedEntities.length > 0
        ? unmappedEntities.map(function(e) {
            return '<li class="list-group-item d-flex justify-content-between align-items-center py-1"><span><i class="bi bi-box text-muted me-1"></i> ' + (e.label || e.name) + '</span><a href="/dtwin/?section=sync&tab=visual" class="btn btn-outline-primary btn-sm py-0">Assign</a></li>';
        }).join('')
        : '<li class="list-group-item text-success py-1"><i class="bi bi-check me-1"></i> All entities assigned</li>';

    relationshipsList.innerHTML = unmappedRelationships.length > 0
        ? unmappedRelationships.map(function(r) {
            return '<li class="list-group-item d-flex justify-content-between align-items-center py-1"><span><i class="bi bi-arrow-left-right text-muted me-1"></i> ' + (r.label || r.name) + '</span><a href="/dtwin/?section=sync&tab=visual" class="btn btn-outline-primary btn-sm py-0">Assign</a></li>';
        }).join('')
        : '<li class="list-group-item text-success py-1"><i class="bi bi-check me-1"></i> All relationships assigned</li>';
}

/* ── Bootstrap on section activation ──────────── */
document.addEventListener('DOMContentLoaded', function() {
    var refreshBtn = document.getElementById('validationRefreshBtn');
    if (refreshBtn) {
        refreshBtn.addEventListener('click', function() { loadValidationDetails(); });
    }
    var urlParams = new URLSearchParams(window.location.search);
    if (urlParams.get('section') === 'validation') {
        loadValidationDetails();
    }
});
