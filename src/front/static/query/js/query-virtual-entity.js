/**
 * Attributes of a virtual entity in the Graph Explorer node detail panel.
 *
 * A virtual (reference) entity is mapped in another context, so the loaded
 * context holds no triples for it. Selecting the node retrieves its attributes
 * automatically (read-only, from the source context's graph, never stored
 * here); the button stays to refresh them or to retry after a failure.
 *
 * Retrieved values are cached per entity for the lifetime of the page, so
 * revisiting a node shows what was already retrieved. A failed automatic
 * retrieval is not retried by itself: the panel would otherwise loop.
 */

// { "<entityUri>": { attributes: {...}, message: "" } }
const _veCache = {};
// Entities being retrieved, and those whose automatic retrieval failed.
const _veInFlight = new Set();
const _veFailed = new Set();

function _veEsc(value) {
    return (typeof escapeHtml === 'function') ? escapeHtml(value) : String(value == null ? '' : value);
}

function _veQuote(value) {
    return _veEsc(value).replace(/'/g, "\\'");
}

/**
 * HTML for the Attributes section body of a virtual entity.
 *
 * @param {string} entityUri Instance IRI of the node (in the source namespace).
 * @param {string} sourceDomain Context that maps the entity.
 */
function renderVirtualEntityAttributes(entityUri, sourceDomain) {
    // The block is inserted by the caller right after this returns; start the
    // retrieval once it is in the DOM so the spinner can be patched in.
    if (!_veCache[entityUri] && !_veInFlight.has(entityUri) && !_veFailed.has(entityUri)) {
        setTimeout(function () {
            retrieveVirtualEntityAttributes(entityUri, sourceDomain);
        }, 0);
    }
    return '<div class="ve-attributes" data-ve-entity="' + _veEsc(entityUri) + '">' +
        _veBodyHtml(entityUri, sourceDomain) + '</div>';
}

function _veBodyHtml(entityUri, sourceDomain) {
    const cached = _veCache[entityUri] || null;
    let html = '';

    if (cached) {
        const names = Object.keys(cached.attributes || {});
        if (names.length) {
            names.forEach(function (name) {
                html += '<div class="entity-detail-item">' +
                    '<span class="detail-key"><i class="bi bi-card-text text-secondary"></i> ' + _veEsc(name) + '</span>' +
                    '<span class="detail-value">' + _veEsc(cached.attributes[name]) + '</span></div>';
            });
        } else {
            html += '<p class="small text-muted mb-2">' +
                _veEsc(cached.message || 'No attributes found for this entity.') + '</p>';
        }
    } else {
        html += '<p class="small text-muted mb-2">' +
            (_veInFlight.has(entityUri) ? 'Retrieving the attributes from <strong>' : 'Attributes are stored in <strong>') +
            _veEsc(sourceDomain) + '</strong>' + (_veInFlight.has(entityUri) ? '…' : '.') + '</p>';
    }

    html += '<button type="button" class="btn btn-sm btn-outline-primary w-100 ve-retrieve-btn" ' +
        'onclick="retrieveVirtualEntityAttributes(\'' + _veQuote(entityUri) + '\', \'' + _veQuote(sourceDomain) + '\')" ' +
        'title="Read the attribute values from ' + _veEsc(sourceDomain) + '">' +
        '<i class="bi bi-cloud-download me-1"></i>' +
        (cached ? 'Refresh from ' : 'Retrieve from ') + _veEsc(sourceDomain) + '</button>' +
        '<div class="small mt-1 ve-status"></div>';
    return html;
}

/**
 * Read the attributes from the source context and patch them into the panel.
 *
 * @param {string} entityUri Instance IRI of the node.
 * @param {string} sourceDomain Context that maps the entity (button label).
 */
async function retrieveVirtualEntityAttributes(entityUri, sourceDomain) {
    if (!entityUri || _veInFlight.has(entityUri)) return;
    _veInFlight.add(entityUri);
    const block = _veFindBlock(entityUri);
    const btn = block ? block.querySelector('.ve-retrieve-btn') : null;
    const status = block ? block.querySelector('.ve-status') : null;
    const label = btn ? btn.innerHTML : '';
    if (btn) {
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>Retrieving…';
    }
    if (status) status.innerHTML = '';

    try {
        const resp = await fetch(
            '/dtwin/nodes/virtual-entity-attributes?entity_uri=' + encodeURIComponent(entityUri),
            { credentials: 'same-origin' }
        );
        const data = await resp.json();
        if (!resp.ok || !data.success) {
            throw new Error(data.message || data.detail || ('HTTP ' + resp.status));
        }
        _veCache[entityUri] = { attributes: data.attributes || {}, message: data.message || '' };
        _veFailed.delete(entityUri);
        // The panel may have moved to another node while the request ran.
        const current = _veFindBlock(entityUri);
        if (current) current.innerHTML = _veBodyHtml(entityUri, data.domain || sourceDomain);
    } catch (err) {
        console.error('[VirtualEntity] Retrieval failed:', err);
        _veFailed.add(entityUri);
        if (btn) {
            btn.disabled = false;
            btn.innerHTML = label;
        }
        if (status) {
            status.innerHTML = '<span class="text-danger"><i class="bi bi-exclamation-triangle me-1"></i>' +
                _veEsc(err.message) + '</span>';
        }
        if (typeof showNotification === 'function') {
            showNotification('Could not retrieve attributes: ' + err.message, 'error', 5000);
        }
    } finally {
        _veInFlight.delete(entityUri);
    }
}

function _veFindBlock(entityUri) {
    const blocks = document.querySelectorAll('.ve-attributes');
    for (let i = 0; i < blocks.length; i++) {
        if (blocks[i].getAttribute('data-ve-entity') === entityUri) return blocks[i];
    }
    return null;
}

window.renderVirtualEntityAttributes = renderVirtualEntityAttributes;
window.retrieveVirtualEntityAttributes = retrieveVirtualEntityAttributes;
