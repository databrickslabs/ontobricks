/**
 * Registry → Browse: clone a context.
 *
 * ``cloneRegistryDomain(domain)`` opens a modal (new name, source version,
 * Base URI) and calls ``POST /settings/registry/domains/{name}/clone``. The
 * clone is a new context with a single version (V1, DRAFT); the graph is not
 * copied. Admin only (the trigger button carries ``data-requires-app="admin"``).
 */

function _cloneSortedVersions(versions) {
    const rows = (versions || []).map(v => (typeof v === 'object' && v !== null)
        ? { version: String(v.version), status: (v.status || 'DRAFT').toUpperCase() }
        : { version: String(v), status: '' });
    const key = s => String(s).split('.').map(n => parseInt(n, 10) || 0);
    rows.sort((a, b) => {
        const ka = key(a.version);
        const kb = key(b.version);
        for (let i = 0; i < Math.max(ka.length, kb.length); i++) {
            const d = (kb[i] || 0) - (ka[i] || 0);
            if (d) return d;
        }
        return 0;
    });
    return rows;
}

function _cloneAutoBaseUri(defaultBase, name) {
    const base = String(defaultBase || '').trim().replace(/[/#]+$/, '');
    const safe = String(name || '').trim().replace(/[^a-zA-Z0-9_-]/g, '_').replace(/^_+|_+$/g, '') || 'MyDomain';
    return base + '/' + safe + '#';
}

async function _cloneFetchDefaultBaseUri() {
    try {
        const resp = await fetch('/settings/get-base-uri', { credentials: 'same-origin' });
        const data = await resp.json();
        return (data && data.success && data.base_uri) ? String(data.base_uri) : '';
    } catch (e) {
        return '';
    }
}

/**
 * Show the clone dialog. Resolves with ``{new_name, version, base_uri,
 * base_uri_auto}`` or ``null`` when cancelled. ``submit`` is awaited while the
 * dialog stays open; it returns ``{ok: true}`` to close or ``{ok: false,
 * message}`` to show the error inline.
 */
function showCloneContextDialog(domain, defaultBase, submit) {
    return new Promise((resolve) => {
        const modalId = 'cloneContextDialog_' + Date.now();
        const versions = _cloneSortedVersions(domain.versions);
        const versionOptions = versions.map((v, i) =>
            '<option value="' + escapeAttr(v.version) + '"' + (i === 0 ? ' selected' : '') + '>v' +
            escapeHtml(v.version) + (v.status ? ' — ' + escapeHtml(v.status) : '') +
            (i === 0 ? ' (latest)' : '') + '</option>'
        ).join('');

        document.body.insertAdjacentHTML('beforeend', `
            <div class="modal fade" id="${modalId}" tabindex="-1" data-bs-backdrop="static">
                <div class="modal-dialog modal-dialog-centered">
                    <div class="modal-content">
                        <div class="modal-header">
                            <h5 class="modal-title"><i class="bi bi-files me-2"></i>Clone Context</h5>
                            <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                        </div>
                        <div class="modal-body">
                            <p class="text-muted small mb-3">
                                Create a new context from <strong>${escapeHtml(domain.name)}</strong>.
                                The ontology, mapping, settings and documents are copied; the built graph is not.
                            </p>
                            <div id="${modalId}_error" class="alert alert-danger small py-2 d-none"></div>
                            <div class="mb-3">
                                <label for="${modalId}_name" class="form-label fw-semibold">New context name <span class="text-danger">*</span></label>
                                <input type="text" class="form-control" id="${modalId}_name" maxlength="64"
                                       placeholder="e.g. ${escapeAttr(domain.name)}Copy" autocomplete="off"
                                       pattern="[A-Z][A-Za-z0-9]*" spellcheck="false">
                                <div class="form-text">CamelCase alphanumeric only — no spaces or special characters.</div>
                                <div class="invalid-feedback" id="${modalId}_name_err">Please enter a CamelCase alphanumeric name.</div>
                            </div>
                            <div class="mb-3">
                                <label for="${modalId}_version" class="form-label fw-semibold">Source version</label>
                                <select class="form-select" id="${modalId}_version">${versionOptions}</select>
                                <div class="form-text">The chosen version becomes <strong>v1</strong> (DRAFT) of the new context.</div>
                            </div>
                            <div class="mb-1">
                                <label for="${modalId}_uri" class="form-label fw-semibold">Base URI</label>
                                <input type="text" class="form-control font-monospace" id="${modalId}_uri"
                                       autocomplete="off" spellcheck="false">
                                <div class="form-text">Follows the name until you edit it. Must differ from the source's Base URI.</div>
                                <div class="invalid-feedback" id="${modalId}_uri_err">Enter an absolute URI (e.g. https://example.org/MyContext#).</div>
                            </div>
                        </div>
                        <div class="modal-footer">
                            <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancel</button>
                            <button type="button" class="btn btn-primary" id="${modalId}_confirm">
                                <i class="bi bi-files me-1"></i>Clone Context
                            </button>
                        </div>
                    </div>
                </div>
            </div>`);

        const modalEl = document.getElementById(modalId);
        const nameInput = document.getElementById(modalId + '_name');
        const versionSel = document.getElementById(modalId + '_version');
        const uriInput = document.getElementById(modalId + '_uri');
        const errorBox = document.getElementById(modalId + '_error');
        const confirmBtn = document.getElementById(modalId + '_confirm');
        const modal = new bootstrap.Modal(modalEl);
        let uriAuto = true;
        let busy = false;
        let resolved = false;

        const syncUri = () => { if (uriAuto) uriInput.value = _cloneAutoBaseUri(defaultBase, nameInput.value); };
        syncUri();

        nameInput.addEventListener('input', () => {
            const pos = nameInput.selectionStart;
            const cleaned = enforceDomainNameCamelCase(nameInput.value);
            if (cleaned !== nameInput.value) {
                nameInput.value = cleaned;
                nameInput.setSelectionRange(Math.min(pos, cleaned.length), Math.min(pos, cleaned.length));
            }
            nameInput.classList.remove('is-invalid');
            syncUri();
        });
        uriInput.addEventListener('input', () => {
            uriAuto = false;
            uriInput.classList.remove('is-invalid');
        });
        nameInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') confirmBtn.click(); });

        confirmBtn.addEventListener('click', async () => {
            if (busy) return;
            const name = enforceDomainNameCamelCase(nameInput.value).trim();
            nameInput.value = name;
            if (!isValidDomainName(name)) {
                nameInput.classList.add('is-invalid');
                nameInput.focus();
                return;
            }
            const uri = uriInput.value.trim();
            if (!/^[A-Za-z][A-Za-z0-9+.\-]*:\S+$/.test(uri)) {
                uriInput.classList.add('is-invalid');
                uriInput.focus();
                return;
            }
            const payload = {
                new_name: name,
                version: versionSel.value,
                base_uri: uri,
                base_uri_auto: uriAuto,
            };
            busy = true;
            confirmBtn.disabled = true;
            confirmBtn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>Cloning…';
            errorBox.classList.add('d-none');
            const outcome = await submit(payload);
            busy = false;
            if (outcome && outcome.ok) {
                resolved = true;
                modal.hide();
                resolve(payload);
                return;
            }
            errorBox.textContent = (outcome && outcome.message) || 'Clone failed';
            errorBox.classList.remove('d-none');
            confirmBtn.disabled = false;
            confirmBtn.innerHTML = '<i class="bi bi-files me-1"></i>Clone Context';
        });

        modalEl.addEventListener('hidden.bs.modal', () => {
            if (!resolved) resolve(null);
            setTimeout(() => modalEl.remove(), 100);
        });

        modal.show();
        setTimeout(() => nameInput.focus(), 300);
    });
}

async function cloneRegistryDomain(domain) {
    if (!domain || !domain.name) return;
    const defaultBase = await _cloneFetchDefaultBaseUri();

    const submit = async (payload) => {
        try {
            const resp = await fetch(
                '/settings/registry/domains/' + encodeURIComponent(domain.name) + '/clone',
                {
                    method: 'POST',
                    credentials: 'same-origin',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload),
                }
            );
            const data = await resp.json().catch(() => ({}));
            if (resp.ok && data.success) {
                showNotification(data.message || 'Context cloned', 'success');
                (data.warnings || []).forEach(w => showNotification('Clone warning: ' + w, 'warning'));
                if (typeof invalidateRegistryBridges === 'function') invalidateRegistryBridges();
                if (typeof loadRegistryDomains === 'function') loadRegistryDomains(true);
                return { ok: true };
            }
            return { ok: false, message: data.message || data.detail || ('HTTP ' + resp.status) };
        } catch (e) {
            return { ok: false, message: 'Error cloning context: ' + e.message };
        }
    };

    await showCloneContextDialog(domain, defaultBase, submit);
}

window.cloneRegistryDomain = cloneRegistryDomain;
window.showCloneContextDialog = showCloneContextDialog;
