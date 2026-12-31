/**
 * OntoBricks - mapping-r2rml.js
 * R2RML preview tab (Prepare → R2RML: Copy, Download, Regenerate) and
 * toolbar export button ("Export"). Import lives in mapping-import.js.
 */

// Force regenerate R2RML from the current mappings and return the Turtle text.
async function forceRegenerateR2RML() {
    try {
        const response = await fetch('/mapping/generate', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            credentials: 'same-origin'
        });

        const result = await response.json();

        if (result.success && result.r2rml) {
            if (typeof MappingState !== 'undefined') {
                MappingState.r2rmlContent = result.r2rml;
            }
            const preview = document.getElementById('r2rmlPreview');
            if (preview) preview.value = result.r2rml;
            return result.r2rml;
        }
    } catch (error) {
        console.error('Error generating R2RML:', error);
    }
    return '';
}

// Expose for global use
window.forceRegenerateR2RML = forceRegenerateR2RML;

async function _exportR2RMLText(r2rmlText) {
    if (!r2rmlText) {
        showNotification('No R2RML content to download', 'warning');
        return;
    }

    let domainName = 'mapping';
    try {
        const response = await fetch('/domain/info', { credentials: 'same-origin' });
        const data = await response.json();
        if (data.success && data.info?.name) {
            domainName = data.info.name;
        }
    } catch (e) {}

    const filename = domainName.replace(/\s+/g, '_') + '_r2rml.ttl';
    const blob = new Blob([r2rmlText], { type: 'text/turtle' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
    showNotification('R2RML file downloaded: ' + filename, 'success', 3000);
}

function _setR2RMLStatus(message) {
    const box = document.getElementById('r2rmlStatusMessage');
    const text = document.getElementById('r2rmlStatusText');
    if (!box || !text) return;
    if (message) {
        text.textContent = message;
        box.classList.remove('d-none');
    } else {
        box.classList.add('d-none');
    }
}

async function _refreshR2RMLPreview({ force = false } = {}) {
    const preview = document.getElementById('r2rmlPreview');
    if (!preview) return '';
    const cached = (typeof MappingState !== 'undefined' && MappingState.r2rmlContent) || '';
    if (!force && cached) {
        preview.value = cached;
        _setR2RMLStatus('');
        return cached;
    }
    _setR2RMLStatus('Generating R2RML from current mappings...');
    const generated = await forceRegenerateR2RML();
    if (generated) {
        preview.value = generated;
        _setR2RMLStatus('');
    } else {
        preview.value = '';
        _setR2RMLStatus('No mapped entities yet. Add entity mappings to generate R2RML.');
    }
    return generated;
}

// Studio toolbar: regenerate then export
function _initR2RMLExportButton() {
    document.getElementById('mappingExportR2RMLBtn')?.addEventListener('click', async function() {
        const btn = this;
        btn.disabled = true;
        const original = btn.innerHTML;
        btn.innerHTML = '<i class="bi bi-hourglass-split me-1"></i> Exporting...';
        try {
            const generated = await forceRegenerateR2RML();
            await _exportR2RMLText(generated || MappingState.r2rmlContent || '');
        } catch (error) {
            showNotification('Error exporting R2RML: ' + error.message, 'error');
        } finally {
            btn.disabled = false;
            btn.innerHTML = original;
        }
    });
}

// Prepare → R2RML tab: preview, Copy, Download, Regenerate
function _initR2RMLTab() {
    const tabBtn = document.getElementById('buildTabR2rmlBtn');
    tabBtn?.addEventListener('shown.bs.tab', function() {
        _refreshR2RMLPreview({ force: false });
    });

    document.getElementById('copyR2rml')?.addEventListener('click', async function() {
        const preview = document.getElementById('r2rmlPreview');
        const content = preview?.value || MappingState.r2rmlContent || '';
        if (!content) {
            showNotification('No R2RML content to copy', 'warning');
            return;
        }
        try {
            await navigator.clipboard.writeText(content);
            showNotification('R2RML copied to clipboard', 'success', 2000);
        } catch (err) {
            if (preview) {
                preview.select();
                document.execCommand('copy');
                showNotification('R2RML copied to clipboard', 'success', 2000);
            } else {
                showNotification('Failed to copy R2RML', 'error');
            }
        }
    });

    document.getElementById('downloadR2rml')?.addEventListener('click', async function() {
        const preview = document.getElementById('r2rmlPreview');
        let content = preview?.value || MappingState.r2rmlContent || '';
        if (!content) {
            content = await _refreshR2RMLPreview({ force: true });
        }
        await _exportR2RMLText(content);
    });

    document.getElementById('regenerateR2rml')?.addEventListener('click', async function() {
        const btn = this;
        btn.disabled = true;
        const original = btn.innerHTML;
        btn.innerHTML = '<i class="bi bi-hourglass-split me-1"></i> Regenerating...';
        try {
            const generated = await _refreshR2RMLPreview({ force: true });
            if (generated) {
                showNotification('R2RML regenerated from current mappings', 'success', 2500);
            }
        } catch (error) {
            showNotification('Error regenerating R2RML: ' + error.message, 'error');
        } finally {
            btn.disabled = false;
            btn.innerHTML = original;
        }
    });
}

function _initR2RML() {
    _initR2RMLExportButton();
    _initR2RMLTab();
}

if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', _initR2RML);
} else {
    _initR2RML();
}
