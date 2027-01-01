/**
 * OntoBricks Utility Functions
 * Common JavaScript utilities for the application
 */

// ========== NOTIFICATION CENTER ==========

const NotificationCenter = {
    messages: [],
    unreadCount: 0,
    MAX_MESSAGES: parseInt(document.documentElement.dataset.maxNotifications, 10) || 10,

    TYPE_CONFIG: {
        'success': { icon: 'bi-check-circle-fill', color: '#198754', label: 'Success' },
        'error':   { icon: 'bi-exclamation-triangle-fill', color: '#dc3545', label: 'Error' },
        'warning': { icon: 'bi-exclamation-circle-fill', color: '#ffc107', label: 'Warning' },
        'info':    { icon: 'bi-info-circle-fill', color: '#0d6efd', label: 'Info' }
    },

    /**
     * @param {string} message - Plain text, escaped on render
     * @param {string} type - 'success', 'error', 'warning', 'info'
     * @param {boolean} isHtml - Trusted markup whose dynamic parts the caller escaped
     */
    add(message, type, isHtml = false) {
        const cfg = this.TYPE_CONFIG[type] || this.TYPE_CONFIG.info;
        this.messages.unshift({
            id: Date.now() + Math.random(),
            html: isHtml ? String(message) : escapeHtml(message),
            type,
            icon: cfg.icon,
            color: cfg.color,
            time: new Date()
        });
        if (this.messages.length > this.MAX_MESSAGES) this.messages.pop();

        this.unreadCount++;
        this._updateBadge();
        this._renderList();
        this._flashIcon();
    },

    markAllRead() {
        this.unreadCount = 0;
        this._updateBadge();
    },

    clearAll() {
        this.messages = [];
        this.unreadCount = 0;
        this._updateBadge();
        this._renderList();
    },

    toggle(event) {
        if (window.ActivityCenter) {
            ActivityCenter.toggle(event);
            return;
        }
    },

    _updateBadge() {
        if (window.ActivityCenter) ActivityCenter.updateBadge();
    },

    _flashIcon() {
        const icon = document.getElementById('activityCenterIcon');
        if (!icon) return;
        icon.classList.add('notif-flash');
        setTimeout(() => icon.classList.remove('notif-flash'), 600);
    },

    _timeAgo(date) {
        const secs = Math.floor((Date.now() - date.getTime()) / 1000);
        if (secs < 5) return 'just now';
        if (secs < 60) return secs + 's ago';
        const mins = Math.floor(secs / 60);
        if (mins < 60) return mins + 'm ago';
        const hrs = Math.floor(mins / 60);
        if (hrs < 24) return hrs + 'h ago';
        return formatDateTime(date);
    },

    _renderList() {
        const list = document.getElementById('notifCenterList');
        if (!list) return;

        if (this.messages.length === 0) {
            list.innerHTML =
                '<div class="text-center text-muted py-4">' +
                '<i class="bi bi-bell-slash fs-3 d-block mb-2"></i>' +
                '<small>No notifications</small></div>';
            return;
        }

        list.innerHTML = this.messages.map(m =>
            '<div class="notif-item d-flex align-items-start px-3 py-2 border-bottom">' +
            '<i class="bi ' + m.icon + ' me-2 mt-1" style="color:' + m.color + ';"></i>' +
            '<div class="flex-grow-1 small" style="word-break:break-word;">' + m.html +
            '<div class="text-muted" style="font-size:0.7rem;">' + this._timeAgo(m.time) + '</div>' +
            '</div></div>'
        ).join('');
    }
};

/**
 * Show a notification message (pushes into the Notification Center).
 * Errors also display a temporary floating toast so they are immediately visible.
 * @param {string} message - Plain text to display (HTML-escaped)
 * @param {string} type - 'success', 'error', 'warning', 'info'
 * @param {number} duration - For errors: toast display time in ms (default 6000)
 */
function showNotification(message, type = 'info', duration) {
    // Bootstrap/legacy callers pass 'danger'; treat it as 'error' so the
    // floating toast and Notification Center both use the error styling
    // instead of silently falling through to info (no toast).
    if (type === 'danger') type = 'error';

    var isProgress = typeof message === 'string' && /\.\.\.\s*$/.test(message);
    if (!isProgress) {
        NotificationCenter.add(message, type);
    }

    var TOAST_CONF = {
        error:   { css: 'error-toast-popup',   icon: 'bi-exclamation-triangle-fill', closeWhite: true,  defDur: 6000 },
        warning: { css: 'warning-toast-popup',  icon: 'bi-exclamation-circle-fill',   closeWhite: false, defDur: 4000 },
        success: { css: 'success-toast-popup',  icon: 'bi-check-circle-fill',         closeWhite: true,  defDur: 3000 },
    };
    var conf = TOAST_CONF[type];
    if (conf) {
        _showToast(message, conf.css, conf.icon, conf.closeWhite, duration || conf.defDur);
    }
}

function _showToast(message, cssClass, iconClass, closeWhite, duration) {
    var container = document.getElementById('errorToastContainer');
    if (!container) {
        container = document.createElement('div');
        container.id = 'errorToastContainer';
        document.body.appendChild(container);
    }
    var toast = document.createElement('div');
    toast.className = cssClass + ' fade show d-flex align-items-start';
    toast.innerHTML =
        '<i class="bi ' + iconClass + ' me-2"></i>' +
        '<div class="flex-grow-1">' + escapeHtml(message) + '</div>' +
        '<button type="button" class="btn-close' + (closeWhite ? ' btn-close-white' : '') + ' ms-2" aria-label="Close"></button>';
    toast.querySelector('.btn-close').addEventListener('click', function() {
        toast.classList.remove('show');
        setTimeout(function() { toast.remove(); }, 150);
    });
    container.appendChild(toast);
    setTimeout(function() {
        toast.classList.remove('show');
        setTimeout(function() { toast.remove(); }, 150);
    }, duration);
}

const ActivityCenter = {
    toggle(event) {
        if (event) { event.preventDefault(); event.stopPropagation(); }
        const dropdown = document.getElementById('activityCenterDropdown');
        const toggle = document.getElementById('activityCenterToggle');
        if (!dropdown) return;
        const isOpen = dropdown.classList.contains('show');

        document.querySelectorAll('.dropdown-menu.show').forEach((menu) => {
            if (menu !== dropdown) menu.classList.remove('show');
        });

        if (isOpen) {
            dropdown.classList.remove('show');
            return;
        }
        if (toggle) {
            const rect = toggle.getBoundingClientRect();
            dropdown.style.position = 'fixed';
            dropdown.style.top = (rect.bottom + 6) + 'px';
            dropdown.style.right = (window.innerWidth - rect.right) + 'px';
            dropdown.style.left = 'auto';
        }
        dropdown.classList.add('show');
        NotificationCenter.markAllRead();
        if (typeof window.refreshTasks === 'function') window.refreshTasks();
    },

    updateBadge() {
        const badge = document.getElementById('activityCenterBadge');
        if (!badge) return;
        const tasks = typeof window.getActiveTaskCount === 'function'
            ? window.getActiveTaskCount() : 0;
        const unread = NotificationCenter.unreadCount || 0;
        const total = tasks + unread;
        if (total > 0) {
            badge.textContent = total > 99 ? '99+' : String(total);
            badge.style.display = 'inline-flex';
            const running = typeof window.hasRunningTask === 'function' && window.hasRunningTask();
            badge.classList.toggle('pulse-animation', !!running);
        } else {
            badge.style.display = 'none';
            badge.classList.remove('pulse-animation');
        }
    }
};

document.addEventListener('click', function(e) {
    const dropdown = document.getElementById('activityCenterDropdown');
    const toggle = document.getElementById('activityCenterToggle');
    if (dropdown && dropdown.classList.contains('show') &&
        !dropdown.contains(e.target) && toggle && !toggle.contains(e.target)) {
        dropdown.classList.remove('show');
    }
});


// ========== CSRF UTILITY ==========

function _getCSRFToken() {
    const m = document.cookie.match(/(?:^|;\s*)csrf_token=([^;]+)/);
    return m ? m[1] : '';
}

// ========== API UTILITIES ==========

/**
 * Make an API request with error handling
 * @param {string} url - API endpoint URL
 * @param {Object} options - Fetch options
 * @returns {Promise<Object>} Response data
 */
async function apiRequest(url, options = {}) {
    try {
        const csrfToken = _getCSRFToken();
        const defaultOptions = {
            headers: {
                'Content-Type': 'application/json'
            },
            credentials: 'same-origin'
        };
        if (csrfToken) {
            defaultOptions.headers['X-CSRF-Token'] = csrfToken;
        }
        
        const mergedOptions = {
            ...defaultOptions,
            ...options,
            headers: {
                ...defaultOptions.headers,
                ...options.headers
            },
            credentials: options.credentials || 'same-origin'
        };
        
        const response = await fetch(url, mergedOptions);
        const data = await response.json();
        
        if (!response.ok) {
            throw new Error(data.message || data.error || `HTTP ${response.status}`);
        }
        
        return data;
    } catch (error) {
        console.error(`API Error (${url}):`, error);
        throw error;
    }
}


// ========== FORM UTILITIES ==========

/**
 * Populate a select element with options
 * @param {HTMLSelectElement} select - The select element
 * @param {Array} options - Array of options (strings or {value, label} objects)
 * @param {string} placeholder - Placeholder text
 */
function populateSelect(select, options, placeholder = 'Select...') {
    select.innerHTML = `<option value="">${placeholder}</option>`;
    
    options.forEach(option => {
        const opt = document.createElement('option');
        if (typeof option === 'string') {
            opt.value = option;
            opt.textContent = option;
        } else {
            opt.value = option.value;
            opt.textContent = option.label || option.value;
        }
        select.appendChild(opt);
    });
    
    select.disabled = false;
}


// ========== DATABRICKS UTILITIES ==========

/**
 * Load catalogs from Databricks
 * @returns {Promise<Array>} List of catalog names
 */
async function loadCatalogs() {
    try {
        const data = await apiRequest('/settings/catalogs');
        return data.catalogs || [];
    } catch (error) {
        console.error('Error loading catalogs:', error);
        return [];
    }
}


/**
 * Load schemas for a catalog
 * @param {string} catalog - Catalog name
 * @returns {Promise<Array>} List of schema names
 */
async function loadSchemas(catalog) {
    try {
        const data = await apiRequest(`/settings/schemas/${catalog}`);
        return data.schemas || [];
    } catch (error) {
        console.error('Error loading schemas:', error);
        return [];
    }
}


// ========== HTML UTILITIES ==========

const _HTML_ESCAPES = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };

/**
 * Escape HTML special characters to prevent XSS.
 * Canonical implementation — all modules should use this instead of local copies.
 * Safe for both text content and quoted attribute values.
 * @param {*} text - Text to escape
 * @returns {string} Escaped HTML string
 */
function escapeHtml(text) {
    if (text === null || text === undefined) return '';
    return String(text).replace(/[&<>"']/g, ch => _HTML_ESCAPES[ch]);
}

/**
 * Escape a value for a quoted HTML attribute (alias of escapeHtml).
 * @param {*} text - Text to escape
 * @returns {string} Escaped attribute string
 */
function escapeAttr(text) {
    return escapeHtml(text);
}

/**
 * Read a Server-Sent Events response and call ``onEvent(payload)`` for every
 * ``data:`` frame. Comment frames (``: keep-alive``) are ignored. ``onEvent``
 * may return ``true`` to stop reading early; it may also throw to abort.
 * @param {Response} response - fetch() response whose body is an SSE stream
 * @param {(event: object) => boolean|void} onEvent - per-event callback
 * @returns {Promise<boolean>} true when ``onEvent`` stopped the stream early
 */
async function readSseStream(response, onEvent) {
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    try {
        while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true });

            // SSE frames are delimited by a blank line
            const parts = buffer.split('\n\n');
            buffer = parts.pop();

            for (const part of parts) {
                const line = part.trim();
                if (!line.startsWith('data:')) continue;
                let event;
                try {
                    event = JSON.parse(line.slice(5).trim());
                } catch (_) { continue; }
                if (onEvent(event) === true) return true;
            }
        }
    } finally {
        reader.releaseLock();
    }
    return false;
}

/**
 * Render untrusted Markdown to sanitised HTML.
 * Uses the global `marked` + `DOMPurify` (loaded in base.html); without
 * either of them it falls back to escaped plain text with <br> line breaks.
 * @param {*} text - Markdown source
 * @returns {string} HTML safe to assign to innerHTML
 */
function renderMarkdown(text) {
    const src = text === null || text === undefined ? '' : String(text);
    if (window.marked && typeof window.marked.parse === 'function'
            && window.DOMPurify && typeof window.DOMPurify.sanitize === 'function') {
        try {
            return window.DOMPurify.sanitize(window.marked.parse(src, { breaks: true, gfm: true }));
        } catch (e) { /* fall through to plain text */ }
    }
    return escapeHtml(src).replace(/\n/g, '<br>');
}


// ========== DATE / TIME FORMATTING ==========

const _DATE_ONLY_RE = /^\d{4}-\d{2}-\d{2}$/;
const _NAIVE_ISO_RE = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2})?(\.\d+)?$/;

function _pad2(n) {
    return String(n).padStart(2, '0');
}

/**
 * Parse a timestamp (ISO-8601 string, Date or epoch ms) into a Date.
 * Naive ISO strings (no offset) are read as UTC, the convention used by every
 * backend timestamp. Returns null when the value cannot be parsed.
 */
function _parseTimestamp(value) {
    let d;
    if (value instanceof Date) {
        d = value;
    } else if (typeof value === 'number') {
        d = new Date(value);
    } else if (typeof value === 'string') {
        // Python isoformat() emits microseconds; keep milliseconds (Safari rejects more digits).
        let s = value.trim().replace(/(\.\d{3})\d+/, '$1');
        if (_NAIVE_ISO_RE.test(s)) s = s.replace(' ', 'T') + 'Z';
        d = new Date(s);
    } else {
        return null;
    }
    return Number.isNaN(d.getTime()) ? null : d;
}

/**
 * Display a timestamp as "YYYY/MM/DD HH:MM:SS" in the browser's local time zone.
 * A bare date ("YYYY-MM-DD") is shown as "YYYY/MM/DD". Returns '' for empty
 * input and the raw value when it cannot be parsed.
 * @param {*} value - ISO-8601 string, Date or epoch ms
 * @returns {string}
 */
function formatDateTime(value) {
    if (value === null || value === undefined || value === '') return '';
    if (typeof value === 'string' && _DATE_ONLY_RE.test(value.trim())) {
        return value.trim().replace(/-/g, '/');
    }
    const d = _parseTimestamp(value);
    if (!d) return String(value);
    return formatDateOnly(d) + ' ' + _pad2(d.getHours()) + ':' + _pad2(d.getMinutes()) + ':' + _pad2(d.getSeconds());
}

/**
 * Display a date as "YYYY/MM/DD" (no time), in the browser's local time zone.
 * @param {*} value - ISO-8601 string, Date or epoch ms
 * @returns {string}
 */
function formatDateOnly(value) {
    if (value === null || value === undefined || value === '') return '';
    if (typeof value === 'string' && _DATE_ONLY_RE.test(value.trim())) {
        return value.trim().replace(/-/g, '/');
    }
    const d = _parseTimestamp(value);
    if (!d) return String(value);
    return d.getFullYear() + '/' + _pad2(d.getMonth() + 1) + '/' + _pad2(d.getDate());
}

// ========== STRING UTILITIES ==========

/**
 * Truncate a string to a maximum length
 * @param {string} str - The string to truncate
 * @param {number} maxLength - Maximum length
 * @returns {string} Truncated string
 */
function truncate(str, maxLength = 50) {
    if (!str) return '';
    if (str.length <= maxLength) return str;
    return str.substring(0, maxLength - 3) + '...';
}


/**
 * Extract local name from a URI
 * @param {string} uri - The URI
 * @returns {string} Local name
 */
function extractLocalName(uri) {
    if (!uri) return '';
    if (uri.includes('#')) {
        return uri.split('#').pop();
    }
    return uri.split('/').pop();
}


// ========== CONFIRMATION DIALOG ==========

/**
 * Show a Bootstrap modal above the currently visible modal, if any.
 * @param {HTMLElement} modalEl - Child modal element to display
 * @returns {bootstrap.Modal} Bootstrap modal instance
 */
function showStackedModal(modalEl) {
    const openModals = Array.from(document.querySelectorAll('.modal.show'))
        .filter((el) => el !== modalEl);
    const parentModal = openModals.length
        ? openModals[openModals.length - 1]
        : null;
    let stackApplied = false;

    const applyStack = () => {
        if (!parentModal || stackApplied) return;
        parentModal.classList.add('ob-modal-underlying');
        modalEl.classList.add('ob-modal-stacked');
        const backdrops = document.querySelectorAll('.modal-backdrop');
        const topBackdrop = backdrops.length
            ? backdrops[backdrops.length - 1]
            : null;
        topBackdrop?.classList.add('ob-modal-stacked-backdrop');
        stackApplied = true;
    };

    const clearStack = () => {
        if (!stackApplied) return;
        parentModal?.classList.remove('ob-modal-underlying');
        modalEl.classList.remove('ob-modal-stacked');
        document.querySelectorAll('.modal-backdrop.ob-modal-stacked-backdrop')
            .forEach((el) => el.classList.remove('ob-modal-stacked-backdrop'));
        stackApplied = false;
    };

    modalEl.addEventListener('shown.bs.modal', applyStack, { once: true });
    modalEl.addEventListener('hidden.bs.modal', clearStack, { once: true });

    const modal = bootstrap.Modal.getOrCreateInstance(modalEl);
    modal.show();
    applyStack();
    return modal;
}

/**
 * Show a confirmation dialog (replaces native confirm())
 * @param {Object} options - Dialog options
 * @param {string} options.title - Dialog title (default: 'Confirm')
 * @param {string} options.message - Plain-text message (HTML-escaped)
 * @param {string} options.messageHtml - Trusted markup used instead of `message`;
 *   the caller must escape every dynamic value with escapeHtml()
 * @param {string} options.confirmText - Confirm button text (default: 'Yes')
 * @param {string} options.cancelText - Cancel button text (default: 'Cancel')
 * @param {string} options.confirmClass - Bootstrap button class for confirm (default: 'btn-primary')
 * @param {string} options.icon - Bootstrap icon name (default: 'question-circle')
 * @param {string} options.detailHtml - Optional HTML rendered below the message in a
 *   scrollable bordered panel (for listing affected items, diffs, etc.)
 * @param {string} options.size - Optional Bootstrap modal size class, e.g. 'modal-lg'
 * @param {string} options.headerClass - Optional Bootstrap class for the header, e.g. 'bg-danger text-white'
 * @param {string} options.checkboxLabel - Optional checkbox shown under the message
 * @param {boolean} options.checkboxChecked - Initial checkbox state; updated on confirm
 * @param {Function} options.onConfirm - Optional async callback executed while the modal stays open and frozen with a spinner
 * @param {string} options.confirmLoadingText - Optional confirm button label while `onConfirm` is running (default: 'Working…')
 * @returns {Promise<boolean>} Resolves to true if confirmed, false if cancelled
 */
function showConfirmDialog(options = {}) {
    return new Promise((resolve, reject) => {
        const {
            title = 'Confirm',
            message = 'Are you sure?',
            messageHtml = '',
            confirmText = 'Yes',
            cancelText = 'Cancel',
            confirmClass = 'btn-primary',
            icon = 'question-circle',
            detailHtml = '',
            size = '',
            headerClass = '',
            checkboxLabel = '',
            checkboxChecked = false,
            checkboxes = [],
            hideCancel = false,
            onConfirm = null,
            confirmLoadingText = 'Working…'
        } = options;

        const modalId = 'confirmDialog_' + Date.now();
        const closeClass = headerClass.includes('text-white') ? 'btn-close-white' : '';
        const detailBlock = detailHtml
            ? `<div class="border rounded p-3 bg-light mt-3" style="max-height: 320px; overflow-y: auto;">${detailHtml}</div>`
            : '';
        const checkboxBlock = checkboxLabel
            ? `<div class="form-check mt-3">
                    <input class="form-check-input ob-confirm-check" type="checkbox" id="${modalId}_check"${checkboxChecked ? ' checked' : ''}>
                    <label class="form-check-label" for="${modalId}_check">${checkboxLabel}</label>
               </div>`
            : '';
        const extraCheckboxesBlock = Array.isArray(checkboxes) && checkboxes.length > 0
            ? checkboxes.map((cb, idx) => `
                <div class="form-check mt-2">
                    <input class="form-check-input ob-confirm-extra-check" type="checkbox" id="${modalId}_cb_${idx}" data-cb-idx="${idx}"${cb.checked ? ' checked' : ''}>
                    <label class="form-check-label" for="${modalId}_cb_${idx}">${cb.label}</label>
                </div>`).join('')
            : '';

        const modalHtml = `
            <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
                <div class="modal-dialog modal-dialog-centered ${size}">
                    <div class="modal-content">
                        <div class="modal-header ${headerClass}">
                            <h5 class="modal-title">
                                <i class="bi bi-${icon} me-2"></i>${title}
                            </h5>
                            <button type="button" class="btn-close ${closeClass}" data-bs-dismiss="modal"></button>
                        </div>
                        <div class="modal-body">
                            <p class="mb-0">${messageHtml || escapeHtml(message)}</p>
                            ${checkboxBlock}
                            ${extraCheckboxesBlock}
                            ${detailBlock}
                        </div>
                        <div class="modal-footer">
                            ${hideCancel ? '' : `<button type="button" class="btn btn-secondary" data-bs-dismiss="modal" id="${modalId}_cancel">
                                ${cancelText}
                            </button>`}
                            <button type="button" class="btn ${confirmClass}" id="${modalId}_confirm">
                                ${confirmText}
                            </button>
                        </div>
                    </div>
                </div>
            </div>
        `;

        const existing = document.getElementById(modalId);
        if (existing) existing.remove();

        document.body.insertAdjacentHTML('beforeend', modalHtml);

        const modalEl = document.getElementById(modalId);
        const confirmBtn = document.getElementById(`${modalId}_confirm`);
        const cancelBtn = document.getElementById(`${modalId}_cancel`);
        const closeBtn = modalEl.querySelector('.btn-close');

        let resolved = false;
        let busy = false;

        modalEl.addEventListener('hide.bs.modal', (e) => {
            if (busy) {
                e.preventDefault();
            }
        });

        confirmBtn.addEventListener('click', async () => {
            if (busy) return;
            const box = document.getElementById(`${modalId}_check`);
            if (box) options.checkboxChecked = box.checked;
            if (Array.isArray(options.checkboxes)) {
                options.checkboxes.forEach((cb, idx) => {
                    const el = document.getElementById(`${modalId}_cb_${idx}`);
                    if (el) cb.checked = el.checked;
                });
            }

            if (typeof onConfirm === 'function') {
                busy = true;
                confirmBtn.disabled = true;
                if (cancelBtn) cancelBtn.disabled = true;
                if (closeBtn) closeBtn.disabled = true;
                modalEl.querySelectorAll('input, select, textarea').forEach(el => {
                    el.disabled = true;
                });
                confirmBtn.innerHTML =
                    `<span class="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>${escapeHtml(confirmLoadingText)}`;
                try {
                    await onConfirm(options);
                    resolved = true;
                    busy = false;
                    modal.hide();
                    resolve(true);
                } catch (err) {
                    resolved = true;
                    busy = false;
                    modal.hide();
                    reject(err);
                }
                return;
            }

            resolved = true;
            modal.hide();
            resolve(true);
        });

        modalEl.addEventListener('hidden.bs.modal', () => {
            if (!resolved) {
                resolve(false);
            }
            setTimeout(() => modalEl.remove(), 100);
        });

        const modal = showStackedModal(modalEl);
    });
}

/**
 * Show a simple informational modal with a single dismiss button.
 * @param {object} options - { title, message, okText, okClass, icon }
 * @returns {Promise<void>} resolves once the dialog is dismissed
 */
function showInfoDialog(options = {}) {
    return new Promise((resolve) => {
        const {
            title = 'Information',
            message = '',
            okText = 'OK',
            okClass = 'btn-primary',
            icon = 'info-circle'
        } = options;

        const modalId = 'infoDialog_' + Date.now();
        const modalHtml = `
            <div class="modal fade" id="${modalId}" tabindex="-1">
                <div class="modal-dialog modal-dialog-centered">
                    <div class="modal-content">
                        <div class="modal-header">
                            <h5 class="modal-title">
                                <i class="bi bi-${icon} me-2"></i>${title}
                            </h5>
                            <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                        </div>
                        <div class="modal-body">
                            <p class="mb-0">${escapeHtml(message)}</p>
                        </div>
                        <div class="modal-footer">
                            <button type="button" class="btn ${okClass}" id="${modalId}_ok">
                                ${okText}
                            </button>
                        </div>
                    </div>
                </div>
            </div>
        `;

        document.body.insertAdjacentHTML('beforeend', modalHtml);
        const modalEl = document.getElementById(modalId);
        const modal = new bootstrap.Modal(modalEl);

        document.getElementById(`${modalId}_ok`).addEventListener('click', () => modal.hide());
        modalEl.addEventListener('hidden.bs.modal', () => {
            setTimeout(() => modalEl.remove(), 100);
            resolve();
        });

        modal.show();
    });
}

/**
 * Show a delete confirmation dialog (red themed)
 * @param {string} itemName - Name of item being deleted
 * @param {string} itemType - Type of item (e.g., 'entity', 'relationship')
 * @returns {Promise<boolean>}
 */
function showDeleteConfirm(itemName, itemType = 'item') {
    return showConfirmDialog({
        title: 'Confirm Delete',
        messageHtml: `Are you sure you want to delete ${escapeHtml(itemType)} "<strong>${escapeHtml(itemName)}</strong>"? This action cannot be undone.`,
        confirmText: 'Delete',
        cancelText: 'Cancel',
        confirmClass: 'btn-danger',
        icon: 'trash'
    });
}

// ========== DOCUMENT PREVIEW ==========

const DocumentPreview = {
    _modalId: 'docPreviewModal',

    _ensureModal() {
        let el = document.getElementById(this._modalId);
        if (el) return el;
        el = document.createElement('div');
        el.id = this._modalId;
        el.className = 'modal fade';
        el.tabIndex = -1;
        el.innerHTML = `
            <div class="modal-dialog modal-xl modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header py-2">
                        <h6 class="modal-title" id="docPreviewTitle">
                            <i class="bi bi-eye me-2"></i>Document Preview
                        </h6>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body p-0" id="docPreviewBody"
                         style="min-height:400px; max-height:80vh; overflow:auto;">
                    </div>
                </div>
            </div>`;
        document.body.appendChild(el);
        return el;
    },

    open(filename) {
        const modalEl = this._ensureModal();
        const title = document.getElementById('docPreviewTitle');
        const body = document.getElementById('docPreviewBody');

        title.innerHTML = `<i class="bi bi-eye me-2"></i>${escapeHtml(filename)}`;
        body.innerHTML = `<div class="d-flex justify-content-center align-items-center" style="min-height:300px;">
            <div class="spinner-border spinner-border-sm text-secondary" role="status"></div>
        </div>`;

        const modal = bootstrap.Modal.getOrCreateInstance(modalEl);
        modal.show();

        // The original binary is never retained — preview always serves the
        // parsed text extracted from the Knowledge Store.
        const url = `/domain/documents/preview/${encodeURIComponent(filename)}`;
        fetch(url, { credentials: 'same-origin' })
            .then(r => r.json())
            .then(data => {
                if (!data.success) {
                    body.innerHTML = `<div class="p-4 text-center text-muted">
                        <i class="bi bi-file-earmark-x fs-1 d-block mb-2"></i>
                        ${escapeHtml(data.error || data.message || 'Parsed content not available yet')}
                    </div>`;
                    return;
                }
                const looksMarkdown = /^\s*#{1,6}\s|\*\*|^- /m.test(data.content || '');
                if (looksMarkdown) {
                    body.innerHTML = `<div class="doc-preview-md p-4">${this._renderMarkdown(data.content)}</div>`;
                } else {
                    body.innerHTML = `<pre class="doc-preview-text p-3 m-0">${escapeHtml(data.content)}</pre>`;
                }
            })
            .catch(err => {
                body.innerHTML = `<div class="p-4 text-center text-danger">
                    <i class="bi bi-exclamation-triangle fs-1 d-block mb-2"></i>
                    Error loading parsed content: ${escapeHtml(err.message)}
                </div>`;
            });
    },

    _renderMarkdown(text) {
        let html = escapeHtml(text);
        html = html.replace(/^### (.+)$/gm, '<h5>$1</h5>');
        html = html.replace(/^## (.+)$/gm, '<h4>$1</h4>');
        html = html.replace(/^# (.+)$/gm, '<h3>$1</h3>');
        html = html.replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>');
        html = html.replace(/\*(.+?)\*/g, '<em>$1</em>');
        html = html.replace(/`([^`]+)`/g, '<code>$1</code>');
        html = html.replace(/^- (.+)$/gm, '<li>$1</li>');
        html = html.replace(/(<li>.*<\/li>)/s, '<ul>$1</ul>');
        html = html.replace(/\n{2,}/g, '</p><p>');
        html = '<p>' + html + '</p>';
        html = html.replace(/<p>\s*<h([345])>/g, '<h$1>');
        html = html.replace(/<\/h([345])>\s*<\/p>/g, '</h$1>');
        html = html.replace(/<p>\s*<ul>/g, '<ul>');
        html = html.replace(/<\/ul>\s*<\/p>/g, '</ul>');
        return html;
    },
};

// ========== FETCH DEDUPLICATION ==========

const _fetchOnceCache = {};

/**
 * Fetch a URL at most once per page load.  Concurrent callers share the same
 * in-flight promise so the server only sees a single request.
 */
function fetchOnce(url, opts) {
    if (!_fetchOnceCache[url]) {
        _fetchOnceCache[url] = fetch(url, { credentials: 'same-origin', ...opts })
            .then(r => r.json());
    }
    return _fetchOnceCache[url];
}

/**
 * Invalidate the fetchOnce cache for a URL (e.g. after a mutation).
 */
function fetchOnceInvalidate(url) {
    delete _fetchOnceCache[url];
}

// ========== FETCH WITH TTL CACHE ==========

const _fetchCachedInflight = {};

/**
 * Fetch with a TTL-based cache backed by sessionStorage.
 * Survives page navigations within the same browser tab, so repeated
 * loads (e.g. navbar init on every page) are served instantly from
 * cache until the TTL expires.
 *
 * Also deduplicates concurrent in-flight requests to the same URL.
 *
 * @param {string}  url     The URL to fetch (GET, same-origin credentials).
 * @param {number}  ttlMs   Cache lifetime in milliseconds (default 15 000).
 * @returns {Promise<any>}  Parsed JSON response.
 */
function fetchCached(url, ttlMs = 15000) {
    const cacheKey = '__fc__' + url;
    try {
        const raw = sessionStorage.getItem(cacheKey);
        if (raw) {
            const entry = JSON.parse(raw);
            if (Date.now() - entry.ts < ttlMs) {
                return Promise.resolve(entry.data);
            }
            sessionStorage.removeItem(cacheKey);
        }
    } catch (_) { /* sessionStorage unavailable or quota exceeded */ }

    if (_fetchCachedInflight[url]) {
        return _fetchCachedInflight[url];
    }

    _fetchCachedInflight[url] = fetch(url, { credentials: 'same-origin' })
        .then(r => r.json())
        .then(data => {
            try {
                sessionStorage.setItem(cacheKey, JSON.stringify({ ts: Date.now(), data }));
            } catch (_) { /* quota exceeded – stale entry already removed */ }
            return data;
        })
        .finally(() => {
            delete _fetchCachedInflight[url];
        });

    return _fetchCachedInflight[url];
}

/**
 * Invalidate the TTL cache for a URL (e.g. after a mutation).
 * Also clears the per-page-load fetchOnce cache for the same URL.
 */
function fetchCachedInvalidate(url) {
    try { sessionStorage.removeItem('__fc__' + url); } catch (_) {}
    delete _fetchCachedInflight[url];
    fetchOnceInvalidate(url);
}


// Automatically attach CSRF token to state-changing fetch requests
const _origFetch = window.fetch;

function _rewriteDevLoopUrlForDeployedApp(input) {
    // Guardrail: when running on deployed app hosts, never call local dev
    // servers like localhost:8000. If a stale script/request still points
    // there, rewrite it back to same-origin path.
    try {
        const currentHost = (window.location && window.location.hostname) ? window.location.hostname : '';
        if (!currentHost || currentHost === 'localhost' || currentHost === '127.0.0.1') {
            return input;
        }

        const isDevLoopHost = function (host) {
            const h = (host || '').toLowerCase();
            return h === 'localhost' || h === '127.0.0.1' || h === '0.0.0.0';
        };

        if (typeof input === 'string') {
            const parsed = new URL(input, window.location.origin);
            if (isDevLoopHost(parsed.hostname)) {
                return parsed.pathname + parsed.search + parsed.hash;
            }
            return input;
        }

        if (input instanceof Request) {
            const parsed = new URL(input.url, window.location.origin);
            if (isDevLoopHost(parsed.hostname)) {
                const rewritten = parsed.pathname + parsed.search + parsed.hash;
                return new Request(rewritten, input);
            }
        }
    } catch (_) {
        // Best-effort rewrite only; fall back to original input.
    }
    return input;
}

window.fetch = function(input, init) {
    input = _rewriteDevLoopUrlForDeployedApp(input);
    init = init || {};
    const method = (init.method || 'GET').toUpperCase();
    if (method !== 'GET' && method !== 'HEAD' && method !== 'OPTIONS') {
        const token = _getCSRFToken();
        if (token) {
            init.headers = init.headers instanceof Headers
                ? init.headers
                : new Headers(init.headers || {});
            if (!init.headers.has('X-CSRF-Token')) {
                init.headers.set('X-CSRF-Token', token);
            }
        }
    }
    return _origFetch.call(this, input, init);
};

/**
 * Strip non-alphanumeric chars and force CamelCase on a domain name.
 * Each "word" (sequence of letters/digits after a non-alnum char or at the
 * start) gets its first letter uppercased.
 */
function enforceDomainNameCamelCase(value) {
    const stripped = String(value || '').replace(/[^a-zA-Z0-9]/g, ' ');
    return stripped
        .split(/\s+/)
        .filter(Boolean)
        .map(w => w.charAt(0).toUpperCase() + w.slice(1))
        .join('');
}

/**
 * Context names must be CamelCase alphanumeric (no spaces or special characters).
 */
function isValidDomainName(name) {
    return /^[A-Z][a-zA-Z0-9]*$/.test(String(name || '').trim());
}

/**
 * Show a modal that collects a new domain name, description, and LLM target.
 * Resolves with endpoint name and kind, or null if cancelled.
 */
function showNewDomainDialog() {
    return new Promise((resolve) => {
        const modalId = 'newDomainDialog_' + Date.now();
        const modalHtml = `
            <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
                <div class="modal-dialog modal-dialog-centered">
                    <div class="modal-content">
                        <div class="modal-header">
                            <h5 class="modal-title">
                                <i class="bi bi-file-earmark-plus me-2"></i>New Context
                            </h5>
                            <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                        </div>
                        <div class="modal-body">
                            <p class="text-muted small mb-3">Enter a name for your new domain. You can add more details later.</p>
                            <div class="mb-3">
                                <label for="${modalId}_name" class="form-label fw-semibold">Context name <span class="text-danger">*</span></label>
                                <input type="text" class="form-control new-domain-field" id="${modalId}_name"
                                       placeholder="e.g. PatientCare, SupplyChain…" autocomplete="off" maxlength="64"
                                       pattern="[A-Z][A-Za-z0-9]*" inputmode="text" spellcheck="false">
                                <div class="form-text">CamelCase alphanumeric only — no spaces or special characters.</div>
                                <div class="invalid-feedback" id="${modalId}_name_err">Please enter a CamelCase alphanumeric name (e.g. MyOntologyDomain).</div>
                            </div>
                            <div class="mb-3">
                                <label for="${modalId}_desc" class="form-label fw-semibold">Description <span class="text-muted fw-normal">(optional)</span></label>
                                <textarea class="form-control new-domain-field" id="${modalId}_desc" rows="2"
                                          placeholder="Short description of this context…" maxlength="256"></textarea>
                            </div>
                            <div class="alert alert-light border small py-2 mb-3">
                                <i class="bi bi-hdd-network me-1"></i>
                                This domain uses the <strong>Lakehouse</strong> graph backend by default. You can
                                change it anytime in <strong>Configuration</strong>:
                                <ul class="mb-0 mt-1 ps-3">
                                    <li><strong>Lakehouse</strong> — graph stored as Delta tables in Unity Catalog (default).</li>
                                    <li><strong>Lakebase</strong> — graph stored in a managed Postgres instance.</li>
                                    <li><strong>Neo4j</strong> — external native graph database (requires a connection).</li>
                                    <li><strong>No Backend</strong> — ontology only, no knowledge graph.</li>
                                </ul>
                            </div>
                            <div class="mb-1">
                                <label for="${modalId}_llm_display" class="form-label fw-semibold">
                                    <i class="bi bi-robot me-1"></i>LLM Endpoint <span class="text-muted fw-normal">(optional — for OntoBricks Agents)</span>
                                </label>
                                <div class="input-group">
                                    <input type="hidden" id="${modalId}_llm" value="">
                                    <input type="hidden" id="${modalId}_llm_kind" value="">
                                    <input type="text" class="form-control new-domain-field"
                                           id="${modalId}_llm_display" readonly placeholder="No LLM selected">
                                    <button type="button" class="btn btn-outline-secondary"
                                            id="${modalId}_llm_browse">
                                        <i class="bi bi-search me-1"></i>Browse
                                    </button>
                                </div>
                                <small class="text-muted">AI Gateway model service or legacy Model Serving endpoint.</small>
                            </div>
                        </div>
                        <div class="modal-footer">
                            <button type="button" class="btn btn-secondary" data-bs-dismiss="modal" id="${modalId}_cancel">Cancel</button>
                            <button type="button" class="btn btn-primary" id="${modalId}_confirm">
                                <i class="bi bi-check2 me-1"></i>Create Context
                            </button>
                        </div>
                    </div>
                </div>
            </div>`;

        document.body.insertAdjacentHTML('beforeend', modalHtml);
        const modalEl   = document.getElementById(modalId);
        const nameInput = document.getElementById(`${modalId}_name`);
        const llmInput = document.getElementById(`${modalId}_llm`);
        const llmKindInput = document.getElementById(`${modalId}_llm_kind`);
        const llmDisplay = document.getElementById(`${modalId}_llm_display`);
        const modal     = new bootstrap.Modal(modalEl);
        let resolved    = false;

        document.getElementById(`${modalId}_llm_browse`).addEventListener('click', async () => {
            if (typeof openLlmEndpointPicker !== 'function') return;
            const selected = await openLlmEndpointPicker({
                name: llmInput.value,
                kind: llmKindInput.value
            });
            if (!selected) return;
            llmInput.value = selected.name;
            llmKindInput.value = selected.kind;
            llmDisplay.value = selected.name;
        });

        document.getElementById(`${modalId}_confirm`).addEventListener('click', () => {
            const name = enforceDomainNameCamelCase(nameInput.value).trim();
            nameInput.value = name;
            if (!isValidDomainName(name)) {
                nameInput.classList.add('is-invalid');
                nameInput.focus();
                return;
            }
            const desc = (document.getElementById(`${modalId}_desc`).value || '').trim();
            const llm = llmInput.value || '';
            const llmKind = llmKindInput.value || '';
            resolved = true;
            modal.hide();
            resolve({
                name,
                description: desc,
                llm_endpoint: llm,
                llm_endpoint_kind: llmKind,
                graph_backend: 'databricks'
            });
        });

        nameInput.addEventListener('input', () => {
            const pos = nameInput.selectionStart;
            const cleaned = enforceDomainNameCamelCase(nameInput.value);
            if (cleaned !== nameInput.value) {
                nameInput.value = cleaned;
                nameInput.setSelectionRange(
                    Math.min(pos, cleaned.length),
                    Math.min(pos, cleaned.length)
                );
            }
            nameInput.classList.remove('is-invalid');
        });
        nameInput.addEventListener('keydown', (e) => {
            if (e.key === 'Enter') document.getElementById(`${modalId}_confirm`).click();
        });

        modalEl.addEventListener('hidden.bs.modal', () => {
            if (!resolved) resolve(null);
            setTimeout(() => modalEl.remove(), 100);
        });

        modal.show();
        setTimeout(() => nameInput.focus(), 300);
    });
}

// Make all utility functions globally available
window.showNotification = showNotification;
window.NotificationCenter = NotificationCenter;
window.ActivityCenter = ActivityCenter;
window.DocumentPreview = DocumentPreview;
window.showConfirmDialog = showConfirmDialog;
window.showInfoDialog = showInfoDialog;
window.showDeleteConfirm = showDeleteConfirm;
window.apiRequest = apiRequest;
window.escapeHtml = escapeHtml;
window.escapeAttr = escapeAttr;
window.renderMarkdown = renderMarkdown;
window.enforceDomainNameCamelCase = enforceDomainNameCamelCase;
window.isValidDomainName = isValidDomainName;
window.showNewDomainDialog = showNewDomainDialog;
window.fetchOnce = fetchOnce;
window.fetchOnceInvalidate = fetchOnceInvalidate;
window.fetchCached = fetchCached;
window.fetchCachedInvalidate = fetchCachedInvalidate;
window.formatDateTime = formatDateTime;
window.formatDateOnly = formatDateOnly;
