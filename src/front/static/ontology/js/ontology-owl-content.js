/**
 * OntoBricks - ontology-owl-content.js
 * Extracted from ontology templates per code_instructions.txt
 */

// OWL CONTENT SECTION - Regenerate, Copy & Download
// =====================================================
//
// The preview (#owlPreview) shows the serialization picked in #owlDownloadFormat:
// Turtle (what autoGenerateOwl() renders) or JSON-LD (fetched from
// /ontology/export-owl once the session is synced). Copy and Download use what
// is displayed.

// Preview formats offered by #owlDownloadFormat (value -> file extension / MIME)
const OWL_FORMATS = {
    'turtle': { ext: '.ttl', mime: 'text/turtle' },
    'json-ld': { ext: '.jsonld', mime: 'application/ld+json' },
};

function _owlPreviewEl() {
    return document.getElementById('owlPreview');
}

function _owlSelectedFormat() {
    const value = document.getElementById('owlDownloadFormat')?.value;
    return OWL_FORMATS[value] ? value : 'turtle';
}

function _owlPreviewHasError() {
    return !!_owlPreviewEl()?.classList.contains('owl-error');
}

/**
 * Turtle text of the current ontology, whatever the preview is showing.
 * Used by the Export menu (local file / Unity Catalog), which is Turtle-only.
 */
function getOwlTurtleContent() {
    const preview = _owlPreviewEl();
    if (!preview) return '';
    if (preview.dataset.owlFormat === 'json-ld' && !_owlPreviewHasError()) {
        return preview.dataset.owlTurtle || '';
    }
    return preview.value;
}

/**
 * Re-render the preview in the selected format. autoGenerateOwl() always
 * renders Turtle and calls this hook once the session is synced, so JSON-LD is
 * fetched from an up-to-date server-side ontology.
 */
async function applyOwlPreviewFormat() {
    const preview = _owlPreviewEl();
    const select = document.getElementById('owlDownloadFormat');
    if (!preview) return;

    if (_owlSelectedFormat() !== 'json-ld' || _owlPreviewHasError()) {
        delete preview.dataset.owlFormat;
        delete preview.dataset.owlTurtle;
        return;
    }

    const turtle = preview.value;
    const controls = ['owlDownloadFormat', 'copyOwl', 'downloadOwl']
        .map(id => document.getElementById(id))
        .filter(Boolean);
    controls.forEach(el => { el.disabled = true; });
    try {
        const response = await fetch('/ontology/export-owl?format=json-ld', { credentials: 'same-origin' });
        let result;
        try {
            result = await response.json();
        } catch (parseError) {
            throw new Error(`HTTP ${response.status}`);
        }
        if (!result.success || !result.owl_content) {
            throw new Error(result.message || result.error || 'empty response');
        }
        preview.dataset.owlTurtle = turtle;
        preview.dataset.owlFormat = 'json-ld';
        preview.value = result.owl_content;
    } catch (error) {
        // Keep Turtle on screen and reflect it in the picker.
        delete preview.dataset.owlFormat;
        delete preview.dataset.owlTurtle;
        if (select) select.value = 'turtle';
        showNotification('JSON-LD export failed: ' + error.message, 'error');
    } finally {
        controls.forEach(el => { el.disabled = false; });
    }
}
window.applyOwlPreviewFormat = applyOwlPreviewFormat;

// Opening the OWL tab (General section) refreshes the preview from the current ontology
document.getElementById('general-tab-owl')?.addEventListener('shown.bs.tab', function() {
    if (typeof autoGenerateOwl === 'function') {
        autoGenerateOwl();
    }
});

// Switching format re-runs the generation: it syncs the session, then re-renders
// the preview in the selected format (see the hook above).
document.getElementById('owlDownloadFormat')?.addEventListener('change', function() {
    if (typeof autoGenerateOwl === 'function') {
        autoGenerateOwl();
    }
});

// Regenerate OWL (manual trigger)
document.getElementById('regenerateOwl')?.addEventListener('click', async function() {
    const btn = this;
    btn.disabled = true;
    btn.innerHTML = '<i class="bi bi-hourglass-split"></i> Generating...';
    
    try {
        await autoGenerateOwl();
        showNotification('OWL regenerated successfully', 'success', 3000);
    } catch (error) {
        showNotification('Error regenerating OWL: ' + error.message, 'error');
    } finally {
        btn.disabled = false;
        btn.innerHTML = '<i class="bi bi-arrow-clockwise"></i> Regenerate';
    }
});

// Displayed OWL text, or '' (with a warning) when there is nothing valid to use.
function _validOwlPreviewText(action) {
    const owlText = _owlPreviewEl()?.value;
    if (!owlText || owlText.startsWith('<!-- OWL GENERATION ERROR -->') || _owlPreviewHasError()) {
        showNotification(`No valid OWL content to ${action}`, 'warning');
        return '';
    }
    return owlText;
}

// Copy OWL to clipboard
document.getElementById('copyOwl')?.addEventListener('click', function() {
    const owlText = _validOwlPreviewText('copy');
    if (!owlText) return;
    navigator.clipboard.writeText(owlText).then(() => {
        showNotification('OWL copied to clipboard', 'success', 3000);
    });
});

// Download OWL as file, in the format currently displayed
document.getElementById('downloadOwl')?.addEventListener('click', function() {
    const owlText = _validOwlPreviewText('download');
    if (!owlText) return;

    const fmt = OWL_FORMATS[_owlSelectedFormat()];
    const filename = (OntologyState.config.name || 'ontology').replace(/\s+/g, '_') + fmt.ext;
    const blob = new Blob([owlText], { type: fmt.mime });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
    showNotification('OWL file downloaded: ' + filename, 'success', 3000);
});
