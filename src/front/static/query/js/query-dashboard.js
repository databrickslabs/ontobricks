/**
 * OntoBricks - query-dashboard.js
 * Dashboard embed modal + external dataset row preview modal.
 * Dashboard modal: URL building with parameters and iframe embedding.
 * Extracted from query.js per code_instructions.txt
 */

// =====================================================
// DASHBOARD MODAL FUNCTIONS
// =====================================================

/**
 * Build dashboard URL with parameters
 * 
 * For Databricks dashboards, use the EMBED URL from the Share dialog:
 * https://xxx.cloud.databricks.com/embed/dashboardsv3/{dashboardId}?o={workspaceId}
 * 
 * Parameters are passed based on the mappings configured in the ontology.
 * 
 * @param {string} baseUrl - The base dashboard URL
 * @param {string} entityId - The entity ID (fallback if no specific mapping)
 * @param {Object} paramValues - Mapped parameter values { paramName: value }
 */
function buildDashboardUrl(baseUrl, entityId, paramValues = {}) {
    if (!baseUrl) return baseUrl;
    
    try {
        let url = new URL(baseUrl);
        
        // If URL already has embed format, use it as-is
        // The user should save the complete embed URL from Databricks Share dialog
        if (url.pathname.includes('/embed/')) {
            console.log('[Dashboard] Using embed URL as-is');
        } else {
            // For non-embed URLs, try to convert to embed format
            // Note: This may not work without the workspace ID (o= parameter)
            let pathname = url.pathname;
            
            if (pathname.includes('/sql/dashboards/')) {
                pathname = pathname.replace('/sql/dashboards/', '/embed/dashboardsv3/');
                console.log('[Dashboard] Converted SQL dashboard to embed format');
            } else if (pathname.match(/\/dashboards\/[a-f0-9]+/)) {
                pathname = pathname.replace(/\/dashboards\//, '/embed/dashboardsv3/');
                console.log('[Dashboard] Converted dashboard to embed format');
            }
            
            url.pathname = pathname;
        }
        
        // Add mapped parameter values
        // Databricks AI/BI embedded dashboard format: f_{pageId}~{widgetId}=value
        if (Object.keys(paramValues).length > 0) {
            console.log('[Dashboard] Adding mapped parameters:', paramValues);
            for (const [paramKeyword, paramInfo] of Object.entries(paramValues)) {
                // Handle both old format (just value) and new format (object with IDs)
                let value, pageId, widgetId;
                if (typeof paramInfo === 'object' && paramInfo !== null) {
                    value = paramInfo.value;
                    pageId = paramInfo.pageId;
                    widgetId = paramInfo.widgetId;
                } else {
                    value = paramInfo;
                    pageId = '';
                    widgetId = '';
                }
                
                if (value) {
                    if (pageId && widgetId) {
                        // Databricks embed format: f_{pageId}~{widgetId}=value
                        const filterParamName = `f_${pageId}~${widgetId}`;
                        url.searchParams.set(filterParamName, value);
                        console.log(`[Dashboard] Added Databricks param: ${filterParamName}=${value}`);
                    } else {
                        // Fallback to simple format
                        url.searchParams.set(paramKeyword, value);
                        console.log(`[Dashboard] Added simple param: ${paramKeyword}=${value}`);
                    }
                }
            }
        } else if (entityId) {
            // Fallback: add ID as a generic parameter if no specific mappings
            url.searchParams.set('ID', entityId);
            console.log('[Dashboard] Added fallback ID parameter:', entityId);
        }
        
        console.log('[Dashboard] Final URL:', url.toString());
        return url.toString();
    } catch (e) {
        console.error('[Dashboard] URL parsing error:', e);
        // If URL parsing fails, try simple append
        const params = [];
        for (const [paramKeyword, paramInfo] of Object.entries(paramValues)) {
            const value = typeof paramInfo === 'object' ? paramInfo.value : paramInfo;
            const pageId = typeof paramInfo === 'object' ? paramInfo.pageId : '';
            const widgetId = typeof paramInfo === 'object' ? paramInfo.widgetId : '';
            if (value) {
                if (pageId && widgetId) {
                    params.push(`f_${pageId}~${widgetId}=${encodeURIComponent(value)}`);
                } else {
                    params.push(`${paramKeyword}=${encodeURIComponent(value)}`);
                }
            }
        }
        if (params.length === 0 && entityId) {
            params.push(`ID=${encodeURIComponent(entityId)}`);
        }
        if (params.length > 0) {
            const separator = baseUrl.includes('?') ? '&' : '?';
            return `${baseUrl}${separator}${params.join('&')}`;
        }
        return baseUrl;
    }
}

/**
 * Open dashboard in a modal popup with embedded iframe
 * Note: Requires Databricks workspace to have embedding enabled (see workspace admin settings)
 */
function openDashboardModal(dashboardUrl, entityType, entityId) {
    // Remove existing modal if any
    const existingModal = document.getElementById('dashboardModal');
    if (existingModal) {
        existingModal.remove();
    }
    
    // Create modal HTML - 90% width and height, centered
    const modalHtml = `
        <div class="modal fade" id="dashboardModal" tabindex="-1" aria-labelledby="dashboardModalLabel" aria-hidden="true">
            <div class="modal-dialog modal-dialog-centered" style="max-width: 90vw; width: 90vw;">
                <div class="modal-content" style="height: 90vh;">
                    <div class="modal-header bg-dark text-white py-2">
                        <h5 class="modal-title" id="dashboardModalLabel">
                            <i class="bi bi-speedometer2 me-2"></i>
                            ${escapeHtml(entityType)} Dashboard
                            ${entityId ? `<span class="badge bg-info ms-2">${escapeHtml(entityId)}</span>` : ''}
                        </h5>
                        <div class="d-flex align-items-center gap-2">
                            <a href="${escapeHtml(dashboardUrl)}" target="_blank" class="btn btn-sm btn-outline-light" title="Open in new tab">
                                <i class="bi bi-box-arrow-up-right"></i>
                            </a>
                            <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close"></button>
                        </div>
                    </div>
                    <div class="modal-body p-0" style="height: calc(90vh - 56px); overflow: hidden; background: #1a1a2e;">
                        <iframe id="dashboardIframe" 
                                src="${escapeHtml(dashboardUrl)}" 
                                style="width: 100%; height: 100%; border: none;"
                                sandbox="allow-scripts allow-same-origin allow-popups allow-forms allow-popups-to-escape-sandbox"
                                allow="fullscreen"
                                referrerpolicy="no-referrer">
                        </iframe>
                    </div>
                </div>
            </div>
        </div>
    `;
    
    // Append modal to body
    document.body.insertAdjacentHTML('beforeend', modalHtml);
    
    // Initialize and show Bootstrap modal
    const modalElement = document.getElementById('dashboardModal');
    const modal = new bootstrap.Modal(modalElement, {
        backdrop: 'static',
        keyboard: true
    });
    
    // Clean up when modal is hidden
    modalElement.addEventListener('hidden.bs.modal', function () {
        modalElement.remove();
    });
    
    modal.show();
}

/**
 * Open a modal that previews up to 10 UC rows for the entity's linked dataset.
 * Uses GET /api/v1/digitaltwin/nodes/context with fetch_dataset_rows=true.
 *
 * @param {string} entityUri - Full entity URI
 * @param {string} entityType - Ontology class / type label
 * @param {string} [entityId] - Local entity id (badge only)
 */
function openDatasetPreviewModal(entityUri, entityType, entityId) {
    const existingModal = document.getElementById('datasetPreviewModal');
    if (existingModal) {
        existingModal.remove();
    }

    const safeType = escapeHtml(entityType || 'Entity');
    const safeId = entityId ? escapeHtml(String(entityId)) : '';
    const modalHtml = `
        <div class="modal fade" id="datasetPreviewModal" tabindex="-1" aria-labelledby="datasetPreviewModalLabel" aria-hidden="true">
            <div class="modal-dialog modal-dialog-centered modal-lg modal-dialog-scrollable">
                <div class="modal-content">
                    <div class="modal-header bg-dark text-white py-2">
                        <h5 class="modal-title" id="datasetPreviewModalLabel">
                            <i class="bi bi-table me-2"></i>
                            ${safeType} Dataset
                            ${safeId ? `<span class="badge bg-info ms-2">${safeId}</span>` : ''}
                        </h5>
                        <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close"></button>
                    </div>
                    <div class="modal-body" id="datasetPreviewModalBody">
                        <div class="text-center text-muted py-4">
                            <div class="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></div>
                            Loading dataset rows…
                        </div>
                    </div>
                    <div class="modal-footer py-2">
                        <small class="text-muted me-auto">Showing up to 10 rows</small>
                        <button type="button" class="btn btn-sm btn-secondary" data-bs-dismiss="modal">Close</button>
                    </div>
                </div>
            </div>
        </div>
    `;

    document.body.insertAdjacentHTML('beforeend', modalHtml);
    const modalElement = document.getElementById('datasetPreviewModal');
    const modal = new bootstrap.Modal(modalElement, {
        backdrop: true,
        keyboard: true
    });
    modalElement.addEventListener('hidden.bs.modal', function () {
        modalElement.remove();
    });
    modal.show();

    _loadDatasetPreviewRows(entityUri).then(function (html) {
        const body = document.getElementById('datasetPreviewModalBody');
        if (body) body.innerHTML = html;
    });
}

/**
 * Render rows (objects keyed by column) as a sortable work-list grid.
 * Columns are the union of the row keys, in first-seen order. Pass
 * opts.tableId + opts.countId to add a filter bar above the grid.
 */
function _resultGridHtml(rows, opts) {
    const columns = [];
    const seen = new Set();
    rows.forEach(function (row) {
        Object.keys(row || {}).forEach(function (col) {
            if (!seen.has(col)) {
                seen.add(col);
                columns.push(col);
            }
        });
    });
    let bar = '';
    if (opts && opts.tableId) {
        bar = '<div class="ob-filter-bar" role="search" aria-label="Filter result rows">' +
            '<div class="ob-filter-search"><i class="bi bi-search" aria-hidden="true"></i>' +
            '<input type="search" class="form-control form-control-sm" placeholder="Filter rows"' +
            ' aria-label="Filter result rows"' +
            ` data-ob-filter="#${opts.tableId}" data-ob-count="#${opts.countId}" data-ob-noun="row">` +
            '</div>' +
            `<span class="ob-runs-count ms-auto" id="${opts.countId}" aria-live="polite"></span>` +
            '</div>';
    }
    let table = `<div class="table-responsive"${opts && opts.tableId ? ` id="${opts.tableId}"` : ''}>` +
        '<table class="table table-hover align-middle ob-runs-table" data-ob-sortable>' +
        '<thead><tr>' +
        columns.map(function (c) { return `<th>${escapeHtml(c)}</th>`; }).join('') +
        '</tr></thead><tbody>';
    rows.forEach(function (row) {
        table += '<tr>' + columns.map(function (c) {
            const val = row[c];
            const text = (val === null || val === undefined) ? '' : String(val);
            return `<td>${escapeHtml(text)}</td>`;
        }).join('') + '</tr>';
    });
    table += '</tbody></table></div>';
    return bar + table;
}

async function _loadDatasetPreviewRows(entityUri) {
    if (!entityUri) {
        return '<div class="alert alert-warning mb-0">Missing entity URI.</div>';
    }
    try {
        const params = new URLSearchParams({
            entity_uri: entityUri,
            fetch_dataset_rows: 'true',
            dataset_row_limit: '10',
        });
        const resp = await fetch(
            `/api/v1/digitaltwin/nodes/context?${params.toString()}`,
            { credentials: 'same-origin' }
        );
        if (!resp.ok) {
            return `<div class="alert alert-danger mb-0">Failed to load dataset preview (${resp.status}).</div>`;
        }
        const data = await resp.json();
        if (!data.success) {
            return `<div class="alert alert-warning mb-0">${escapeHtml(data.message || 'Could not retrieve dataset context.')}</div>`;
        }
        const datasets = Array.isArray(data.datasets) && data.datasets.length
            ? data.datasets
            : (data.dataset ? [data.dataset] : []);
        if (!datasets.length) {
            if (!data.class_name) {
                return '<div class="alert alert-warning mb-0">Could not resolve the ontology class for this entity URI.</div>';
            }
            return '<div class="alert alert-info mb-0">No linked dataset for this entity type.</div>';
        }

        function renderOneDataset(dataset) {
            const kind = String(dataset.type || '').toUpperCase();
            const kindLabel = kind === 'METRIC_VIEW' ? 'Metric View'
                : (kind === 'VIEW' ? 'View' : 'Table');
            if (dataset.key_column_missing) {
                return `<div class="alert alert-warning mb-2">Key column is not configured on `
                    + `<code>${escapeHtml(dataset.fullName || '')}</code> — row preview is unavailable.</div>`;
            }
            const metaParts = [];
            if (dataset.fullName) {
                metaParts.push(`<div class="mb-1"><span class="text-muted">${kindLabel}</span> <code>${escapeHtml(dataset.fullName)}</code></div>`);
            }
            if (dataset.key_column) {
                metaParts.push(`<div class="mb-1"><span class="text-muted">Key</span> <code>${escapeHtml(dataset.key_column)}</code></div>`);
            }
            if (dataset.description) {
                metaParts.push(`<div class="mb-2"><span class="text-muted">Description</span> ${escapeHtml(dataset.description)}</div>`);
            }
            const rows = Array.isArray(dataset.rows) ? dataset.rows : [];
            if (rows.length === 0) {
                return metaParts.join('') +
                    '<div class="alert alert-info mb-2">No matching rows for this entity.</div>';
            }
            return metaParts.join('') + '<div class="mb-3">' + _resultGridHtml(rows) + '</div>';
        }

        let html = datasets.map(renderOneDataset).join('');
        if (data.message) {
            html += `<div class="alert alert-warning mb-0">Partial fetch: ${escapeHtml(data.message)}</div>`;
        }
        return html;
    } catch (err) {
        console.error('[Dataset] Preview failed:', err);
        return '<div class="alert alert-danger mb-0">Failed to load dataset preview.</div>';
    }
}

/**
 * Open a modal that runs a Unity Catalog function action on the entity.
 * Uses POST /api/v1/digitaltwin/nodes/action; the function receives the
 * entity ID as its single argument.
 *
 * @param {string} entityUri - Full entity URI
 * @param {string} actionFullName - Fully qualified UC function name
 * @param {string} [label] - Display label for the action
 * @param {string} [description] - Optional function description from the class config
 */
function _entityActionIsJob(actionOrName) {
    if (actionOrName && typeof actionOrName === 'object') {
        return actionOrName.kind === 'job'
            || (actionOrName.job_id != null && actionOrName.kind !== 'uc_function');
    }
    return String(actionOrName || '').indexOf('job:') === 0;
}

/**
 * Insert and show the shared action modal. Returns the modal element; it is
 * removed from the DOM once hidden.
 */
function _showEntityActionModal(icon, label, fullName, bodyHtml) {
    const existingModal = document.getElementById('entityActionResultModal');
    if (existingModal) {
        existingModal.remove();
    }
    const modalHtml = `
        <div class="modal fade" id="entityActionResultModal" tabindex="-1" aria-labelledby="entityActionResultModalLabel" aria-hidden="true">
            <div class="modal-dialog modal-dialog-centered modal-lg modal-dialog-scrollable">
                <div class="modal-content">
                    <div class="modal-header bg-dark text-white py-2">
                        <h5 class="modal-title" id="entityActionResultModalLabel">
                            <i class="bi ${icon} me-2"></i><span data-i18n-skip>${escapeHtml(label)}</span>
                        </h5>
                        <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close"></button>
                    </div>
                    <div class="modal-body" id="entityActionResultModalBody">${bodyHtml}</div>
                    <div class="modal-footer py-2">
                        <small class="text-muted me-auto"><code>${escapeHtml(fullName)}</code></small>
                        <button type="button" class="btn btn-sm btn-secondary" data-bs-dismiss="modal">Close</button>
                    </div>
                </div>
            </div>
        </div>
    `;
    document.body.insertAdjacentHTML('beforeend', modalHtml);
    const modalElement = document.getElementById('entityActionResultModal');
    modalElement.addEventListener('hidden.bs.modal', function () {
        modalElement.remove();
    });
    bootstrap.Modal.getOrCreateInstance(modalElement, { backdrop: true, keyboard: true }).show();
    return modalElement;
}

function _actionSpinner(text) {
    return `<div class="text-center text-muted py-4">
                <div class="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></div>
                ${escapeHtml(text)}
            </div>`;
}

function openEntityActionModal(entityUri, actionFullName, label, description) {
    const safeDescription = (description || '').trim()
        ? escapeHtml(String(description).trim())
        : '';
    const descriptionBlock = safeDescription
        ? `<p class="text-muted small mb-3" data-i18n-skip>${safeDescription}</p>`
        : '';
    if (_entityActionIsJob(actionFullName)) {
        _openJobActionModal(entityUri, actionFullName, label, descriptionBlock);
        return;
    }
    _showEntityActionModal('bi-lightning-charge', label || actionFullName || 'Action',
        actionFullName || '', descriptionBlock + _actionSpinner('Running action…'));

    _runEntityAction(entityUri, actionFullName).then(function (html) {
        const body = document.getElementById('entityActionResultModalBody');
        if (body) body.innerHTML = descriptionBlock + html;
    });
}

/**
 * Map a Background Task status + Databricks life-cycle state to what the
 * Job popup shows. Every state carries an icon and a label.
 */
function _jobRunStatus(taskStatus, lifeCycle) {
    if (taskStatus === 'completed') {
        return { icon: 'bi-check-circle-fill', tone: 'text-success', label: 'Succeeded', terminal: true };
    }
    if (taskStatus === 'failed') {
        return { icon: 'bi-x-circle-fill', tone: 'text-danger', label: 'Failed', terminal: true };
    }
    if (taskStatus === 'cancelled') {
        return { icon: 'bi-slash-circle', tone: 'text-warning', label: 'Cancelled', terminal: true };
    }
    if (lifeCycle === 'RUNNING') {
        return { icon: 'bi-play-circle-fill', tone: 'text-primary', label: 'Running', terminal: false };
    }
    if (['PENDING', 'QUEUED', 'BLOCKED', 'WAITING_FOR_RETRY'].indexOf(lifeCycle) !== -1) {
        return { icon: 'bi-hourglass-split', tone: 'text-secondary', label: 'Queued', terminal: false };
    }
    if (lifeCycle === 'TERMINATING') {
        return { icon: 'bi-arrow-repeat', tone: 'text-primary', label: 'Finishing', terminal: false };
    }
    return { icon: 'bi-clock', tone: 'text-secondary', label: 'Starting', terminal: false };
}

function _jobStatusHtml(status, detail) {
    return `<div class="d-flex align-items-center gap-2 fs-5">
                <i class="bi ${status.icon} ${status.tone}" aria-hidden="true"></i>
                <span class="fw-semibold">${escapeHtml(status.label)}</span>
            </div>
            ${detail ? `<div class="text-muted small mt-1">${escapeHtml(detail)}</div>` : ''}`;
}

/**
 * Trigger a class Job: open the popup at once, report the verified run
 * state, then follow its Background Task while the popup stays open.
 */
function _openJobActionModal(entityUri, actionFullName, label, descriptionBlock) {
    const jobLabel = label || actionFullName || 'Job';
    const modalElement = _showEntityActionModal('bi-play-circle', jobLabel, actionFullName || '',
        descriptionBlock + _actionSpinner('Starting job…'));
    let followTimer = null;
    modalElement.addEventListener('hidden.bs.modal', function () {
        if (followTimer) clearTimeout(followTimer);
        followTimer = null;
    });
    const body = modalElement.querySelector('#entityActionResultModalBody');

    _triggerEntityJob(entityUri, actionFullName).then(function (data) {
        if (!document.body.contains(modalElement)) return;
        if (!data.success) {
            body.innerHTML = descriptionBlock + `<div class="alert alert-danger mb-0">${escapeHtml(data.message)}</div>`;
            if (typeof showNotification === 'function') showNotification(data.message, 'error', 5000);
            return;
        }
        if (typeof showNotification === 'function') {
            showNotification(data.message || (jobLabel + ' was started'), 'success', 5000);
        }
        if (typeof refreshTasks === 'function') refreshTasks();

        const runUrl = /^https?:\/\//i.test(data.run_page_url || '') ? data.run_page_url : '';
        body.innerHTML = descriptionBlock + `
            <div id="entityJobStatus">${_jobStatusHtml(_jobRunStatus('running', data.run_state), data.message)}</div>
            <dl class="row small mt-3 mb-0">
                <dt class="col-sm-3 text-muted">Run ID</dt>
                <dd class="col-sm-9 font-monospace">${escapeHtml(String(data.run_id || '—'))}</dd>
            </dl>
            <div class="d-flex flex-wrap align-items-center gap-2 mt-3">
                ${runUrl ? `<a class="btn btn-sm btn-outline-primary" href="${escapeAttr(runUrl)}" target="_blank" rel="noopener"><i class="bi bi-box-arrow-up-right me-1"></i>Open run in Databricks</a>` : ''}
                <button type="button" class="btn btn-sm btn-outline-secondary" data-entity-job-tasks><i class="bi bi-list-task me-1"></i>Show Background Tasks</button>
                <small class="text-muted"><i class="bi bi-info-circle me-1"></i>Tracked in Background Tasks — you can close this window.</small>
            </div>`;
        const tasksBtn = body.querySelector('[data-entity-job-tasks]');
        if (tasksBtn && typeof toggleTaskDropdown === 'function') {
            tasksBtn.addEventListener('click', function (event) {
                bootstrap.Modal.getOrCreateInstance(modalElement).hide();
                toggleTaskDropdown(event);
            });
        }
        if (!data.task_id) return;

        const follow = async function () {
            followTimer = null;
            try {
                const resp = await fetch('/tasks/' + encodeURIComponent(data.task_id), { credentials: 'same-origin' });
                const payload = resp.ok ? await resp.json() : null;
                const task = payload && payload.task;
                const target = document.getElementById('entityJobStatus');
                if (!task || !target || !document.body.contains(modalElement)) return;
                const lifeCycle = (task.result && task.result.life_cycle_state) || data.run_state;
                const status = _jobRunStatus(task.status, lifeCycle);
                target.innerHTML = _jobStatusHtml(status, task.error || task.message);
                if (!status.terminal) followTimer = setTimeout(follow, 3000);
            } catch (err) {
                console.warn('[Action] Could not follow the job task:', err);
            }
        };
        followTimer = setTimeout(follow, 3000);
    });
}

async function _triggerEntityJob(entityUri, actionFullName) {
    try {
        const resp = await fetch('/api/v1/digitaltwin/nodes/action', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ entity_uri: entityUri, action_full_name: actionFullName }),
        });
        const data = await resp.json().catch(function () { return {}; });
        if (!resp.ok || !data.success) {
            const detail = data.message || data.detail || data.error;
            return { success: false, message: (typeof detail === 'string' && detail) || `The job could not be started (${resp.status}).` };
        }
        return data;
    } catch (err) {
        console.error('[Action] Job trigger failed:', err);
        return { success: false, message: 'The job could not be started.' };
    }
}

async function _runEntityAction(entityUri, actionFullName) {
    if (!entityUri || !actionFullName) {
        return '<div class="alert alert-warning mb-0">Missing entity URI or action name.</div>';
    }
    try {
        const resp = await fetch('/api/v1/digitaltwin/nodes/action', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ entity_uri: entityUri, action_full_name: actionFullName }),
        });
        if (!resp.ok) {
            return `<div class="alert alert-danger mb-0">Action failed (${resp.status}).</div>`;
        }
        const data = await resp.json();
        if (!data.success) {
            const failMsg = data.message || 'The action could not be executed.';
            return `<div class="alert alert-danger mb-0">${escapeHtml(failMsg)}</div>`;
        }

        const rows = Array.isArray(data.rows) ? data.rows : [];
        const header = '<div class="alert alert-success py-2 mb-3"><i class="bi bi-check-circle me-1"></i>Action completed.</div>';
        if (rows.length === 0) {
            return header + '<div class="alert alert-info mb-0">No result returned.</div>';
        }

        // Scalar functions come back as a single {result: ...} row.
        if (rows.length === 1 && Object.keys(rows[0] || {}).length === 1) {
            const only = Object.values(rows[0])[0];
            const text = (only === null || only === undefined) ? '' : String(only);
            return header + `<div class="p-3 border rounded bg-light"><code>${escapeHtml(text)}</code></div>`;
        }

        return header + _resultGridHtml(rows, {
            tableId: 'entityActionResultTable',
            countId: 'entityActionResultCount',
        });
    } catch (err) {
        console.error('[Action] Invocation failed:', err);
        return '<div class="alert alert-danger mb-0">Failed to run the action.</div>';
    }
}

function findAttributeValue(attributesMap, columnName) {
    if (!attributesMap || !columnName) return null;
    
    const colLower = columnName.toLowerCase();
    // Normalize: remove underscores and hyphens for fuzzy matching
    const colNormalized = colLower.replace(/[_-]/g, '');
    
    // Try exact match first
    for (const [key, value] of attributesMap.entries()) {
        if (key.toLowerCase() === colLower) {
            return value;
        }
    }
    
    // Try partial match (column name might be in predicate URI)
    for (const [key, value] of attributesMap.entries()) {
        const keyLower = key.toLowerCase();
        if (keyLower.includes(colLower) || keyLower.endsWith(colLower)) {
            return value;
        }
    }
    
    // Try normalized match (ignore underscores/hyphens: first_name matches FirstName)
    for (const [key, value] of attributesMap.entries()) {
        const keyNormalized = key.toLowerCase().replace(/[_-]/g, '');
        if (keyNormalized === colNormalized || keyNormalized.includes(colNormalized) || colNormalized.includes(keyNormalized)) {
            return value;
        }
    }
    
    return null;
}
