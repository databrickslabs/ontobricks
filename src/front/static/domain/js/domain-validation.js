/**
 * OntoBricks - domain-validation.js
 * Populates the Project Validation dashboard.
 *
 * Context → General loads in three parallel slices (overview / documents /
 * graph) so ontology and mapping paint immediately while the slower UC and
 * Lakebase checks keep their own section spinners.
 */

var _validationState = {};

function _subtleBadgeClass(tone) {
    if (tone === 'success') return 'badge border bg-success-subtle text-dark border-success';
    if (tone === 'danger') return 'badge border bg-danger-subtle text-dark border-danger';
    if (tone === 'warning') return 'badge border bg-warning-subtle text-dark border-warning';
    if (tone === 'info') return 'badge border bg-info-subtle text-dark border-info';
    return 'badge border bg-secondary-subtle text-dark border-secondary';
}

function _stageStateBadgeIcon(tone) {
    if (tone === 'success') return 'bi-check-circle';
    if (tone === 'danger') return 'bi-x-octagon';
    if (tone === 'warning') return 'bi-exclamation-circle';
    if (tone === 'info') return 'bi-info-circle';
    return 'bi-dash-circle';
}

function _renderStageStateBadge(tone, text) {
    return '<span class="' + _subtleBadgeClass(tone) + '">' +
        '<i class="bi ' + _stageStateBadgeIcon(tone) + ' me-1" aria-hidden="true"></i>' +
        _stageEsc(text) +
        '</span>';
}

function _toggleBoxLoading(spinnerId, contentId, badgeId, isLoading) {
    const sp = document.getElementById(spinnerId);
    const ct = document.getElementById(contentId);
    const bg = document.getElementById(badgeId);
    if (sp) sp.classList.toggle('d-none', !isLoading);
    if (ct) ct.classList.toggle('d-none', isLoading);
    if (bg && isLoading) {
        bg.className = 'badge bg-transparent text-secondary';
        bg.innerHTML = '<span class="spinner-border spinner-border-sm validation-badge-spinner" role="status" aria-hidden="true"></span>';
    }
}

function showValidationSectionSpinners() {
    const banner = document.getElementById('domainHealthBanner');
    if (banner) {
        banner.className = 'validation-health-banner mb-3 health-loading';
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

    // Context Stage panels: per-panel spinners + header badge
    _toggleBoxLoading('stageVersionsSpinner', 'stageVersionsContent', 'stageVersionsCount', true);
    _toggleBoxLoading('stagePrepareSpinner', 'stagePrepareContent', 'stagePrepareBadge', true);
    _toggleBoxLoading('stagePublishedSpinner', 'stagePublishedContent', 'stagePublishedBadge', true);
    _toggleBoxLoading(null, null, 'contextStageBadge', true);
    _setStageStepLoading('stageStepDesign', 'stageStepDesignState');
    _setStageStepLoading('stageStepPrepare', 'stageStepPrepareState');
    _setStageStepLoading('stageStepPublication', null);
    _setStageStepLoading('stageStepServed', 'stageStepServedState');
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
    _updateStageDesignStep(data);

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
    updateDtwinTile(data);
    _refreshStagePrepareGraphMeta(data);
    if (_validationState.ontology_valid !== undefined) {
        updateHealthBanner(_validationState);
    }
}

async function loadValidationDetails() {
    _validationState = {};
    _stageState = { design: null, prepare: null, publication: null, served: null };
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
                setTile('dtwinTile', 'danger', 'Unavailable');
                if (_validationState.ontology_valid !== undefined) {
                    updateHealthBanner(_validationState);
                }
            }),
        loadContextStage(),
    ];
    await Promise.all(tasks);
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
        banner.className = 'validation-health-banner health-ready mb-3';
        banner.innerHTML = '<i class="bi bi-check-circle-fill health-icon"></i>' +
            '<div><strong>Context fully operational</strong> — Ontology, Mapping, Warehouse and Knowledge Graph are all healthy.</div>';
        return;
    }

    const issues = [];
    if (!hasWarehouse) issues.push('SQL Warehouse not configured');
    if (!data.ontology_valid) issues.push('Ontology invalid');
    if (!data.mapping_valid) issues.push('Mapping incomplete');
    if (dtwin.indicator === 'red') issues.push('Knowledge Graph not instantiated');
    else if (dtwin.indicator === 'orange') issues.push('Knowledge Graph partially ready');

    if (!data.ontology_valid || !data.mapping_valid || !hasWarehouse) {
        banner.className = 'validation-health-banner health-error mb-3';
        banner.innerHTML = '<i class="bi bi-exclamation-triangle-fill health-icon"></i>' +
            '<div><strong>Action needed</strong> — ' + issues.join(' · ') + '</div>';
    } else {
        banner.className = 'validation-health-banner health-warning mb-3';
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
        setTile('dtwinTile', 'danger', 'Not instantiated');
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

    var badgeClass = _subtleBadgeClass(data.ontology_valid ? 'success' : 'danger');
    var badgeText = data.ontology_valid ? 'Valid' : 'Invalid';

    if (card) card.className = 'card review-card validation-detail-card h-100';
    if (badge) { badge.className = badgeClass; badge.textContent = badgeText; }
    if (relCard) relCard.className = 'card review-card validation-detail-card h-100';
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
            ignoredEntitiesEl.classList.remove('d-none');
        } else {
            ignoredEntitiesEl.classList.add('d-none');
        }
    }
    var ignoredRelsEl = document.getElementById('ignoredRelationshipsLabel');
    if (ignoredRelsEl) {
        if (ignoredRelationships > 0) {
            ignoredRelsEl.innerHTML = '<i class="bi bi-eye-slash me-1"></i>' + ignoredRelationships + ' ignored';
            ignoredRelsEl.classList.remove('d-none');
        } else {
            ignoredRelsEl.classList.add('d-none');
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
        compBadge.className = _subtleBadgeClass(data.mapping_valid ? 'success' : 'secondary');
        compBadge.textContent = pctText;
    }

    var badgeClass = _subtleBadgeClass(data.mapping_valid ? 'success' : 'danger');
    var badgeText = data.mapping_valid ? 'Complete' : 'Incomplete';

    if (card) card.className = 'card review-card validation-detail-card h-100';
    if (badge) { badge.className = badgeClass; badge.textContent = badgeText; }
    if (relCard) relCard.className = 'card review-card validation-detail-card h-100';
    if (relBadge) { relBadge.className = badgeClass; relBadge.textContent = badgeText; }
    if (compCard) compCard.className = 'card review-card validation-detail-card h-100';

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

/* ── Context Stage section ───────────────────── */
var _stageState = { design: null, prepare: null, publication: null, served: null };
var _stageStepMeta = {
    stageStepDesign: { tone: 'muted', text: '' },
    stageStepPrepare: { tone: 'muted', text: '' },
    stageStepPublication: { tone: 'muted', text: '' },
    stageStepServed: { tone: 'muted', text: '' }
};

function _stageEsc(v) {
    if (typeof escapeHtml === 'function') return escapeHtml(String(v == null ? '' : v));
    return String(v == null ? '' : v)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
}

function _mapStageTone(tone, fallback) {
    if (tone === 'success') return 'published';
    if (tone === 'danger') return 'danger';
    if (tone === 'info') return 'inreview';
    if (tone === 'warning') return 'draft';
    return fallback || 'draft';
}

function _renderContextStageFlow() {
    var s = _stageState;
    var designDone = s.design === 'ready';
    var prepareDone = s.prepare === 'ready';
    var pubDone = s.publication === 'PUBLISHED';

    var curIdx = -1;
    if (s.design !== null && !designDone) curIdx = 0;
    else if (designDone && s.prepare !== null && !prepareDone) curIdx = 1;
    else if (designDone && prepareDone && s.publication !== null && !pubDone) curIdx = 2;
    else if (designDone && prepareDone && pubDone && s.served !== null) curIdx = 3;

    var steps = [
        { id: 'stageStepDesign', badgeId: 'stageStepDesignBadge', nowId: 'stageStepDesignNow', fallbackTone: 'draft', loaded: s.design !== null, done: designDone },
        { id: 'stageStepPrepare', badgeId: 'stageStepPrepareBadge', nowId: 'stageStepPrepareNow', fallbackTone: 'draft', loaded: s.prepare !== null, done: prepareDone },
        { id: 'stageStepPublication', badgeId: 'stageStepPublicationBadge', nowId: 'stageStepPublicationNow', fallbackTone: 'inreview', loaded: s.publication !== null, done: pubDone },
        { id: 'stageStepServed', badgeId: 'stageStepServedBadge', nowId: 'stageStepServedNow', fallbackTone: 'published', loaded: s.served !== null, done: s.served === 'ready' || s.served === 'none' }
    ];

    steps.forEach(function (cfg, idx) {
        var stepEl = document.getElementById(cfg.id);
        var badgeEl = document.getElementById(cfg.badgeId);
        var nowEl = document.getElementById(cfg.nowId);
        var meta = _stageStepMeta[cfg.id] || { tone: 'muted' };
        var toneClass = _mapStageTone(meta.tone, cfg.fallbackTone);

        var stageState = 'todo';
        if (!cfg.loaded) {
            stageState = 'todo';
        } else if (idx === curIdx) {
            stageState = 'current';
        } else if (cfg.done || (curIdx !== -1 && idx < curIdx)) {
            stageState = 'done';
        }

        if (stepEl) {
            stepEl.className = 'review-stage is-' + stageState + ' tone-' + toneClass;
        }
        if (badgeEl) {
            if (stageState === 'done') {
                badgeEl.innerHTML = '<i class="bi bi-check-lg"></i>';
            } else if (stageState === 'current') {
                badgeEl.innerHTML = toneClass === 'danger'
                    ? '<i class="bi bi-exclamation-lg"></i>'
                    : '<i class="bi bi-record-fill"></i>';
            } else {
                badgeEl.innerHTML = '';
            }
        }
        if (nowEl) {
            nowEl.classList.toggle('d-none', stageState !== 'current');
        }
    });

    var arrows = [
        { id: 'stageArrowPrepare', active: designDone },
        { id: 'stageArrowPublish', active: designDone && prepareDone },
        { id: 'stageArrowServe', active: designDone && prepareDone && pubDone }
    ];
    arrows.forEach(function (a) {
        var el = document.getElementById(a.id);
        if (el) el.classList.toggle('is-active', !!a.active);
    });
}

function _updatePubMiniStages(status) {
    var st = String(status || '').toUpperCase().replace(/_/g, '-').replace(/\s+/g, '-');
    var curIdx = -1;
    if (st === 'DRAFT') curIdx = 0;
    else if (st === 'IN-REVIEW') curIdx = 1;
    else if (st === 'PUBLISHED') curIdx = 2;

    var items = [
        { id: 'stagePubMiniDraft', tone: 'draft' },
        { id: 'stagePubMiniInReview', tone: 'inreview' },
        { id: 'stagePubMiniPublished', tone: 'published' }
    ];
    items.forEach(function (cfg, idx) {
        var el = document.getElementById(cfg.id);
        if (!el) return;
        var stClass = curIdx === -1
            ? 'todo'
            : (idx < curIdx ? 'done' : (idx === curIdx ? 'current' : 'todo'));
        el.className = 'pub-mini-stage is-' + stClass + ' tone-' + cfg.tone;
    });

    var arrowReview = document.getElementById('stagePubMiniArrowReview');
    if (arrowReview) arrowReview.classList.toggle('is-active', curIdx >= 1);
    var arrowPublish = document.getElementById('stagePubMiniArrowPublish');
    if (arrowPublish) arrowPublish.classList.toggle('is-active', curIdx >= 2);
}

function _setStageStepLoading(stepId, stateId) {
    _stageStepMeta[stepId] = { tone: 'muted', text: '' };
    var step = document.getElementById(stepId);
    var stateEl = document.getElementById(stateId);
    var badgeEl = document.getElementById(stepId + 'Badge');
    var nowEl = document.getElementById(stepId + 'Now');
    if (step) {
        step.className = 'review-stage is-todo tone-draft';
    }
    if (badgeEl) badgeEl.innerHTML = '';
    if (nowEl) nowEl.classList.add('d-none');
    if (stateEl) {
        stateEl.innerHTML = '<span class="spinner-border spinner-border-sm text-secondary" role="status" aria-hidden="true"></span>';
    }
    if (stepId === 'stageStepPublication') {
        _updatePubMiniStages(null);
    }
    ['stageArrowPrepare', 'stageArrowPublish', 'stageArrowServe'].forEach(function (id) {
        var el = document.getElementById(id);
        if (el) el.classList.remove('is-active');
    });
}

function _setStageStep(stepId, stateId, tone, text) {
    _stageStepMeta[stepId] = { tone: tone || 'muted', text: text || '' };
    var stateEl = document.getElementById(stateId);
    if (stateEl) {
        stateEl.innerHTML = _renderStageStateBadge(tone, text);
    }
    _renderContextStageFlow();
}

function _psSetBackendBrandIcon(element, backend) {
    if (!element) return;
    var key = String(backend || 'lakebase').toLowerCase();
    element.classList.remove(
        'ob-icon-postgresql',
        'ob-icon-lakehouse',
        'ob-icon-databricks',
        'ob-icon-neo4j',
        'bi',
        'bi-slash-circle',
        'd-none'
    );
    if (key === 'none') {
        element.classList.remove('ob-brand-icon');
        element.classList.add('bi', 'bi-slash-circle', 'text-muted');
        return;
    }
    element.classList.add('ob-brand-icon');
    var iconClass = 'ob-icon-postgresql';
    if (key === 'databricks' || key === 'delta' || key === 'lakehouse') {
        iconClass = 'ob-icon-lakehouse';
    } else if (key === 'neo4j') {
        iconClass = 'ob-icon-neo4j';
    }
    element.classList.add(iconClass);
}

function _stageBackendLabel(backend) {
    var key = String(backend || '').toLowerCase();
    if (key === 'lakebase') return 'Lakebase (Postgres)';
    if (key === 'databricks' || key === 'delta' || key === 'lakehouse') return 'Lakehouse';
    if (key === 'neo4j') return 'Neo4j';
    if (key === 'none') return 'No Backend (ontology only)';
    return backend || 'Not configured';
}

function _stageLifecycleBadge(status) {
    var st = String(status || 'DRAFT').toUpperCase();
    if (st === 'PUBLISHED') {
        return '<span class="badge bg-success-subtle text-success-emphasis border border-success-subtle">Published</span>';
    }
    if (st === 'IN_REVIEW' || st === 'IN REVIEW') {
        return '<span class="badge bg-warning-subtle text-warning-emphasis border border-warning-subtle">In Review</span>';
    }
    return '<span class="badge bg-secondary-subtle text-secondary-emphasis border">Draft</span>';
}

function _updateOverallStageBadge() {
    var badge = document.getElementById('contextStageBadge');
    if (!badge) return;
    var s = _stageState;
    if (s.served === 'ready') {
        badge.className = _subtleBadgeClass('success');
        badge.textContent = 'Published & Served';
    } else if (s.served === 'serving') {
        badge.className = _subtleBadgeClass('info');
        badge.textContent = 'Serving…';
    } else if (s.served === 'failed') {
        badge.className = _subtleBadgeClass('danger');
        badge.textContent = 'Serve Failed';
    } else if (s.publication === 'PUBLISHED') {
        badge.className = _subtleBadgeClass('success');
        badge.textContent = 'Published';
    } else if (s.publication === 'IN_REVIEW') {
        badge.className = _subtleBadgeClass('warning');
        badge.textContent = 'In Review';
    } else if (s.prepare === 'ready') {
        badge.className = _subtleBadgeClass('info');
        badge.textContent = 'Instantiated (Draft)';
    } else if (s.design === 'ready') {
        badge.className = _subtleBadgeClass('info');
        badge.textContent = 'Ready to Instantiate';
    } else if (s.design === 'incomplete') {
        badge.className = _subtleBadgeClass('warning');
        badge.textContent = 'In Design';
    } else {
        badge.className = _subtleBadgeClass('secondary');
        badge.textContent = 'Draft';
    }
}

function _updateStageDesignStep(data) {
    if (data.ontology_valid && data.mapping_valid) {
        _stageState.design = 'ready';
        _setStageStep('stageStepDesign', 'stageStepDesignState', 'success', 'Ready');
    } else if (data.ontology_valid) {
        _stageState.design = 'incomplete';
        _setStageStep('stageStepDesign', 'stageStepDesignState', 'warning', 'Mapping incomplete');
    } else {
        _stageState.design = 'incomplete';
        _setStageStep('stageStepDesign', 'stageStepDesignState', 'danger', 'Ontology incomplete');
    }
    _updateOverallStageBadge();
}

function _refreshStagePrepareGraphMeta(data) {
    var dt = (data && data.dtwin) || {};
    var warning = document.getElementById('stagePrepareRebuildWarning');
    if (warning) {
        warning.classList.toggle('d-none', !dt.needs_rebuild);
        warning.classList.toggle('d-flex', !!dt.needs_rebuild);
    }
    var meta = document.getElementById('stagePrepareMeta');
    if (meta) {
        var fmtBuilt = _formatTimestamp(dt.last_built);
        meta.innerHTML = fmtBuilt
            ? '<i class="bi bi-clock-history me-1"></i>Last instantiated: <strong>' + _stageEsc(fmtBuilt) + '</strong>'
            : '<i class="bi bi-clock-history me-1"></i>Not instantiated yet';
    }
}

async function loadStageVersions() {
    var content = document.getElementById('stageVersionsContent');
    var countBadge = document.getElementById('stageVersionsCount');
    try {
        var resp = await fetch('/domain/versions-list', { credentials: 'same-origin' });
        var data = await resp.json();
        if (!resp.ok || !data.success) {
            throw new Error((data && data.message) || 'Unavailable');
        }
        var versions = Array.isArray(data.versions) ? data.versions : [];
        if (countBadge) {
            countBadge.className = _subtleBadgeClass('secondary') + ' stage-acc-badge';
            countBadge.textContent = String(versions.length);
        }
        if (!versions.length) {
            if (content) {
                content.innerHTML = '<div class="small text-muted py-2">No saved versions yet. Save the context to create V1.</div>';
            }
            _stageState.publication = 'DRAFT';
            _updatePubMiniStages(null);
            _setStageStep('stageStepPublication', null, 'muted', 'Unsaved');
        } else {
            var currentVer = versions.find(function (v) { return v.is_current; }) || versions[0];
            var curStatus = String((currentVer && currentVer.status) || 'DRAFT').toUpperCase();
            _stageState.publication = curStatus;
            _updatePubMiniStages(curStatus);
            if (curStatus === 'PUBLISHED') {
                _setStageStep('stageStepPublication', null, 'success', 'Published');
            } else if (curStatus === 'IN_REVIEW' || curStatus === 'IN REVIEW') {
                _setStageStep('stageStepPublication', null, 'warning', 'In Review');
            } else {
                _setStageStep('stageStepPublication', null, 'info', 'Draft');
            }

            if (content) {
                var rows = versions.map(function (v) {
                    var tags = [];
                    if (v.is_current) tags.push('<span class="badge bg-primary-subtle text-primary-emphasis border border-primary-subtle" style="font-size:.65rem;">Loaded</span>');
                    if (v.is_active) tags.push('<span class="badge bg-success-subtle text-success-emphasis border border-success-subtle" style="font-size:.65rem;">Active</span>');
                    var updated = _formatTimestamp(v.last_update);
                    return '<div class="stage-version-row">'
                        + '<div class="min-w-0">'
                        + '<div class="d-flex align-items-center gap-1 flex-wrap">'
                        + '<span class="fw-semibold">V' + _stageEsc(v.version) + '</span>'
                        + tags.join('')
                        + '</div>'
                        + (updated ? '<div class="text-muted" style="font-size:.7rem;">Updated ' + _stageEsc(updated) + '</div>' : '')
                        + '</div>'
                        + '<div class="flex-shrink-0">' + _stageLifecycleBadge(v.status) + '</div>'
                        + '</div>';
                }).join('');
                content.innerHTML = '<div class="stage-version-list">' + rows + '</div>';
            }
        }
    } catch (e) {
        if (countBadge) {
            countBadge.className = _subtleBadgeClass('secondary') + ' stage-acc-badge';
            countBadge.textContent = '—';
        }
        if (content) {
            content.innerHTML = '<div class="small text-muted py-2">Versions unavailable (save context to registry first).</div>';
        }
        _updatePubMiniStages(null);
        _setStageStep('stageStepPublication', null, 'muted', 'Unavailable');
    } finally {
        _toggleBoxLoading('stageVersionsSpinner', 'stageVersionsContent', null, false);
        _updateOverallStageBadge();
    }
}

function _buildExistingObjectSet(objectsData) {
    var set = {};
    if (!objectsData || !Array.isArray(objectsData.groups)) return set;
    objectsData.groups.forEach(function (g) {
        (g.items || []).forEach(function (it) {
            if (it && it.name) {
                set[String(it.name).toLowerCase()] = it;
            }
        });
    });
    return set;
}

function _renderStageObjectRow(label, fqn, badgeHtml, extraNote) {
    return '<li class="stage-obj-item">'
        + '<div class="stage-obj-main">'
        + '<div class="stage-obj-label">' + _stageEsc(label) + '</div>'
        + '<code class="stage-obj-fqn">' + _stageEsc(fqn || 'Not configured') + '</code>'
        + (extraNote ? '<div class="text-muted" style="font-size:.7rem;">' + extraNote + '</div>' : '')
        + '</div>'
        + '<div class="stage-obj-status">' + badgeHtml + '</div>'
        + '</li>';
}

async function loadStagePrepare(objectsPromise) {
    var listEl = document.getElementById('stagePrepareObjects');
    var badge = document.getElementById('stagePrepareBadge');
    try {
        var results = await Promise.all([
            fetch('/dtwin/databricks-build/info', { credentials: 'same-origin' }).then(function (r) { return r.json(); }),
            objectsPromise.catch(function () { return null; }),
        ]);
        var info = results[0] || {};
        var objectsData = results[1];
        var existingMap = _buildExistingObjectSet(objectsData);

        if (_validationState.dtwin) {
            _refreshStagePrepareGraphMeta(_validationState);
        }

        var mat = String(info.materialization || 'view').toLowerCase();
        var isTable = mat === 'table';
        var ts = info.triplestore_status || {};
        var dataExists = ts.exists === true;
        var hasData = ts.has_data;
        var count = typeof ts.count === 'number' ? ts.count : null;

        var viewTable = info.view_table || '';
        var dataTable = info.data_table || '';
        var overridesTable = info.overrides_table || '';

        var viewItem = viewTable ? existingMap[viewTable.toLowerCase()] : null;
        var viewExists = viewItem ? true : (_validationState.dtwin ? _validationState.dtwin.view_exists : null);
        var overridesExists = overridesTable ? !!existingMap[overridesTable.toLowerCase()] : false;

        var rows = [];
        rows.push(_renderStageObjectRow(
            'R2RML Gateway view',
            viewTable,
            _dtBadge(viewExists, 'Exists', 'Not found', 'Not checked')
        ));

        var dataNote = '';
        if (dataExists) {
            if (count !== null && count > 0) {
                dataNote = count.toLocaleString() + ' triples';
            } else if (hasData === true) {
                dataNote = 'Data loaded';
            } else if (hasData === false) {
                dataNote = 'No data yet';
            }
        }
        rows.push(_renderStageObjectRow(
            isTable ? 'Target Delta table' : 'Target view',
            dataTable,
            _dtBadge(dataExists, 'Exists', 'Not found', 'Not configured'),
            dataNote
        ));

        rows.push(_renderStageObjectRow(
            'Overrides / Inferred table',
            overridesTable,
            _dtBadge(overridesExists, 'Exists', 'Not created', 'Not created')
        ));

        // Append any extra prepared Lakehouse cache / companion objects found.
        if (objectsData && Array.isArray(objectsData.groups)) {
            var known = {};
            [viewTable, dataTable, overridesTable].forEach(function (n) {
                if (n) known[n.toLowerCase()] = true;
            });
            objectsData.groups.forEach(function (g) {
                if (g.id !== 'uc' && g.id !== 'delta' && g.id !== 'lakehouse') return;
                (g.items || []).forEach(function (it) {
                    if (!it || !it.name || known[it.name.toLowerCase()]) return;
                    if (it.usage === 'cache') {
                        rows.push(_renderStageObjectRow(
                            'Search cache (' + (it.kind || 'table') + ')',
                            it.name,
                            _dtBadge(true, 'Exists', 'Missing')
                        ));
                    }
                });
            });
        }

        if (listEl) listEl.innerHTML = rows.join('');

        if (dataExists && viewExists !== false) {
            _stageState.prepare = 'ready';
            if (badge) { badge.className = _subtleBadgeClass('success') + ' stage-acc-badge'; badge.textContent = 'Ready'; }
            _setStageStep('stageStepPrepare', 'stageStepPrepareState', 'success', isTable ? 'Delta ready' : 'View ready');
        } else if (viewExists === true || dataExists) {
            _stageState.prepare = 'partial';
            if (badge) { badge.className = _subtleBadgeClass('warning') + ' stage-acc-badge'; badge.textContent = 'Partial'; }
            _setStageStep('stageStepPrepare', 'stageStepPrepareState', 'warning', 'Partial');
        } else {
            _stageState.prepare = 'missing';
            if (badge) { badge.className = _subtleBadgeClass('secondary') + ' stage-acc-badge'; badge.textContent = 'Not Instantiated'; }
            _setStageStep('stageStepPrepare', 'stageStepPrepareState', 'muted', 'Not instantiated');
        }
    } catch (e) {
        if (listEl) {
            listEl.innerHTML = '<li class="small text-muted py-2">Could not check instantiated objects.</li>';
        }
        if (badge) { badge.className = _subtleBadgeClass('secondary') + ' stage-acc-badge'; badge.textContent = 'Unavailable'; }
        _setStageStep('stageStepPrepare', 'stageStepPrepareState', 'muted', 'Unavailable');
    } finally {
        _toggleBoxLoading('stagePrepareSpinner', 'stagePrepareContent', null, false);
        _updateOverallStageBadge();
    }
}

async function loadStagePublished(objectsPromise) {
    var content = document.getElementById('stagePublishedContent');
    var badge = document.getElementById('stagePublishedBadge');
    var iconEl = document.getElementById('stagePublishedBackendIcon');
    var stepIconEl = document.getElementById('stageStepServedIcon');
    try {
        var results = await Promise.all([
            fetch('/domain/version-status', { credentials: 'same-origin' }).then(function (r) { return r.json(); }),
            fetch('/dtwin/serve/plan', { credentials: 'same-origin' }).then(function (r) { return r.json(); }).catch(function () { return null; }),
            objectsPromise.catch(function () { return null; }),
        ]);
        var vs = results[0] || {};
        var plan = results[1] || {};
        var objectsData = results[2];
        var existingMap = _buildExistingObjectSet(objectsData);

        var detail = null;
        if (vs.domain_folder && vs.version && vs.has_registry) {
            try {
                var r = await fetch(
                    '/review/' + encodeURIComponent(vs.domain_folder) + '/' + encodeURIComponent(vs.version),
                    { credentials: 'same-origin' }
                );
                var d = await r.json();
                if (d && d.success) detail = d;
            } catch (_) { /* optional */ }
        }

        var serve = (detail && detail.serve) || {};
        var backend = plan.backend || serve.backend || (detail && detail.build_mode === 'none' ? 'none' : '') || 'lakebase';
        var graphless = backend === 'none' || (detail && detail.build_mode === 'none');
        _psSetBackendBrandIcon(iconEl, backend);
        _psSetBackendBrandIcon(stepIconEl, backend);

        var serveStatus = String(serve.status || '').toLowerCase();
        var badgeClass = _subtleBadgeClass('secondary') + ' stage-acc-badge';
        var badgeText = 'Not served';
        var stepTone = 'muted';
        var stepText = 'Not served';

        if (graphless) {
            badgeClass = _subtleBadgeClass('secondary') + ' stage-acc-badge';
            badgeText = 'Ontology only';
            stepTone = 'muted';
            stepText = 'No backend';
            _stageState.served = 'none';
        } else if (serveStatus === 'online' || serveStatus === 'ready') {
            badgeClass = _subtleBadgeClass('success') + ' stage-acc-badge';
            badgeText = 'Online';
            stepTone = 'success';
            stepText = _stageBackendLabel(backend);
            _stageState.served = 'ready';
        } else if (serveStatus === 'serving') {
            badgeClass = _subtleBadgeClass('info') + ' stage-acc-badge';
            badgeText = 'Serving…';
            stepTone = 'info';
            stepText = 'Serving…';
            _stageState.served = 'serving';
        } else if (serveStatus === 'failed') {
            badgeClass = _subtleBadgeClass('danger') + ' stage-acc-badge';
            badgeText = 'Failed';
            stepTone = 'danger';
            stepText = 'Serve failed';
            _stageState.served = 'failed';
        } else {
            _stageState.served = 'not_served';
            stepText = 'Not served (' + _stageBackendLabel(backend).split(' ')[0] + ')';
        }

        if (badge) {
            badge.className = badgeClass;
            badge.textContent = badgeText;
        }
        _setStageStep('stageStepServed', 'stageStepServedState', stepTone, stepText);

        var html = [];
        html.push(
            '<div class="d-flex justify-content-between align-items-center small mb-2">'
            + '<span class="text-muted">Backend</span>'
            + '<strong class="text-end">' + _stageEsc(_stageBackendLabel(backend)) + '</strong>'
            + '</div>'
        );

        if (serve.last_served) {
            var fmtServed = _formatTimestamp(serve.last_served) || serve.last_served;
            html.push(
                '<div class="d-flex justify-content-between align-items-center small mb-2">'
                + '<span class="text-muted">Last served</span>'
                + '<span class="text-end">' + _stageEsc(fmtServed) + '</span>'
                + '</div>'
            );
        } else if (!graphless) {
            html.push('<div class="small text-muted mb-2">Not served yet &mdash; served automatically when published.</div>');
        }

        if (serve.error) {
            html.push(
                '<div class="alert alert-danger py-1 px-2 small mb-2">'
                + '<i class="bi bi-exclamation-triangle me-1"></i>' + _stageEsc(serve.error)
                + '</div>'
            );
        }
        if (serve.stale) {
            html.push(
                '<div class="alert alert-warning py-1 px-2 small mb-2">'
                + 'Serve was interrupted. Refresh serve from Context Backend.'
                + '</div>'
            );
        }

        // Target serve objects from /dtwin/serve/plan cross-referenced with /dtwin/build/objects.
        var planGroups = Array.isArray(plan.groups) ? plan.groups : [];
        if (planGroups.length) {
            var objRows = [];
            planGroups.forEach(function (g) {
                (g.items || []).forEach(function (it) {
                    var exists = !!(it && it.name && existingMap[String(it.name).toLowerCase()]);
                    objRows.push(_renderStageObjectRow(
                        (it.role || it.kind || 'Target'),
                        it.name,
                        _dtBadge(exists, 'Exists', 'Pending')
                    ));
                });
            });
            html.push('<div class="small fw-semibold text-muted mt-2 mb-1">Target objects</div>');
            html.push('<ul class="list-unstyled stage-obj-list mb-0">' + objRows.join('') + '</ul>');
        } else if (plan.message) {
            html.push('<div class="small text-muted mt-1">' + _stageEsc(plan.message) + '</div>');
        }

        if (content) content.innerHTML = html.join('');
    } catch (e) {
        if (badge) { badge.className = _subtleBadgeClass('secondary') + ' stage-acc-badge'; badge.textContent = 'Unavailable'; }
        if (content) {
            content.innerHTML = '<div class="small text-muted py-2">Could not check published graph status.</div>';
        }
        _setStageStep('stageStepServed', 'stageStepServedState', 'muted', 'Unavailable');
    } finally {
        _toggleBoxLoading('stagePublishedSpinner', 'stagePublishedContent', null, false);
        _updateOverallStageBadge();
    }
}

async function loadContextStage() {
    var objectsPromise = fetch('/dtwin/build/objects', { credentials: 'same-origin' })
        .then(function (r) { return r.ok ? r.json() : null; })
        .catch(function () { return null; });
    await Promise.all([
        loadStageVersions(),
        loadStagePrepare(objectsPromise),
        loadStagePublished(objectsPromise),
    ]);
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
    var stageAccordion = document.getElementById('contextStageAccordion');
    if (stageAccordion) {
        stageAccordion.addEventListener('click', function(e) {
            if (e.target.closest('a.stage-link-btn')) {
                e.stopPropagation();
            }
        });
    }
    var urlParams = new URLSearchParams(window.location.search);
    if (urlParams.get('section') === 'validation') {
        loadValidationDetails();
    }
});
