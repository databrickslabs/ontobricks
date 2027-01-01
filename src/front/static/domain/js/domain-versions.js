/**
 * OntoBricks - domain-versions.js
 * Version list management for the Context > Versions submenu.
 */

var versionsGithubEnabled = false;

function githubDomainDeleteExtras(enabled) {
    return enabled
        ? { checkboxLabel: 'Also delete this context from GitHub', checkboxChecked: false }
        : {};
}

function deleteGithubQuery(options) {
    const params = [];
    if (options && options.checkboxChecked) params.push('delete_github=1');
    if (options && Array.isArray(options.checkboxes)) {
        const graphCb = options.checkboxes.find(cb => cb.id === 'delete_graph_objects');
        if (graphCb && graphCb.checked) params.push('delete_graph_objects=1');
    }
    return params.length ? '?' + params.join('&') : '';
}

async function fetchVersionGraphObjects(domainFolder, version = '') {
    try {
        const q = version ? '?version=' + encodeURIComponent(version) : '';
        const resp = await fetch(
            '/settings/registry/domains/' + encodeURIComponent(domainFolder) + '/graph-objects' + q,
            { credentials: 'same-origin' }
        );
        if (!resp.ok) return [];
        const data = await resp.json();
        return Array.isArray(data.objects) ? data.objects : [];
    } catch (_e) {
        return [];
    }
}

function buildVersionGraphObjectExtras(graphObjects) {
    if (!Array.isArray(graphObjects) || graphObjects.length === 0) {
        return {};
    }
    const itemsHtml = graphObjects
        .map(o => '<div class="small font-monospace">' + escapeHtml(o.full_name || o.name) + '</div>')
        .join('');
    return {
        checkboxes: [{
            id: 'delete_graph_objects',
            label: 'Also permanently delete ' + graphObjects.length
                + ' Unity Catalog graph object(s) (cannot be undone)',
            checked: false
        }],
        detailHtml: '<div class="small fw-semibold mb-1">Unity Catalog graph objects (kept unless checked above):</div>' + itemsHtml
    };
}

const VERSION_STATUS_MAP = {
    'DRAFT': {
        cls: 'bg-warning-subtle text-dark border-warning',
        icon: 'pencil',
        label: 'Draft'
    },
    'IN-REVIEW': {
        cls: 'bg-info-subtle text-dark border-info',
        icon: 'eye',
        label: 'In Review'
    },
    'PUBLISHED': {
        cls: 'bg-success-subtle text-dark border-success',
        icon: 'broadcast',
        label: 'Published'
    }
};

function setVersionsState(visibleState) {
    const loading = document.getElementById('versionsLoading');
    const empty = document.getElementById('versionsEmpty');
    const error = document.getElementById('versionsError');
    const list = document.getElementById('versionsCardList');

    [
        ['loading', loading],
        ['empty', empty],
        ['error', error],
        ['list', list]
    ].forEach(function (entry) {
        if (entry[1]) entry[1].classList.toggle('ob-hidden', entry[0] !== visibleState);
    });
}

async function loadVersionsList() {
    const list = document.getElementById('versionsCardList');
    const errorMessage = document.getElementById('versionsErrorMessage');
    if (!list || !errorMessage) return;

    setVersionsState('loading');

    try {
        const response = await fetch('/domain/versions-list', { credentials: 'same-origin' });
        const data = await response.json();

        if (!response.ok || !data.success) {
            throw new Error(data.message || 'Failed to load versions');
        }

        versionsGithubEnabled = !!data.github_enabled;
        if (!data.versions || data.versions.length === 0) {
            list.replaceChildren();
            setVersionsState('empty');
            return;
        }

        const cards = data.versions.map(function (version) {
            return renderVersionCard(version, data.domain_folder || '');
        });
        list.replaceChildren(...cards);
        setVersionsState('list');
    } catch (err) {
        errorMessage.textContent = err.message || 'Failed to load versions';
        setVersionsState('error');
        showNotification(errorMessage.textContent, 'error');
    }
}

function createVersionElement(tagName, className = '', text = null) {
    const element = document.createElement(tagName);
    if (className) element.className = className;
    if (text !== null) element.textContent = String(text);
    return element;
}

function prependVersionIcon(element, iconName) {
    const icon = createVersionElement('i', 'bi bi-' + iconName + ' me-1');
    icon.setAttribute('aria-hidden', 'true');
    element.prepend(icon);
}

function createVersionActionButton(options) {
    const button = createVersionElement(
        'button',
        'btn btn-sm ' + options.buttonClass,
        options.label
    );
    button.type = 'button';
    button.dataset.action = options.action;
    button.dataset.version = String(options.version);
    if (options.domain !== undefined) {
        button.dataset.domain = String(options.domain);
    }
    if (options.targetStatus !== undefined) {
        button.dataset.targetStatus = String(options.targetStatus);
    }
    if (options.deletesDomain) {
        button.dataset.deletesDomain = '1';
    }
    button.disabled = Boolean(options.disabled);
    if (options.icon) prependVersionIcon(button, options.icon);
    return button;
}

function wrapDisabledVersionAction(button, reason) {
    if (!button.disabled) return button;

    const wrapper = createVersionElement('span', 'dm-version-action-blocked');
    wrapper.setAttribute('tabindex', '0');
    wrapper.setAttribute('title', String(reason || 'This action is unavailable.'));
    wrapper.append(button);
    return wrapper;
}

let versionHeadingSequence = 0;

function renderVersionCard(version, domainFolder) {
    const statusKey = String(version.status || 'DRAFT').toUpperCase();
    const status = VERSION_STATUS_MAP[statusKey] || VERSION_STATUS_MAP.DRAFT;
    const versionValue = String(version.version || '');
    const statusSlug = (VERSION_STATUS_MAP[statusKey] ? statusKey : 'DRAFT').toLowerCase();

    const article = createVersionElement(
        'article',
        'ob-rule-card dm-version-card mb-2' + (version.is_current ? ' is-loaded' : '')
    );
    article.setAttribute('role', 'listitem');

    // Big colored badge with the version covering all the left part
    const badgeWrapper = createVersionElement(
        'div',
        'dm-version-badge status-' + statusSlug
    );
    const heading = createVersionElement('h5', 'dm-version-heading mb-0', 'v' + versionValue);
    heading.id = 'dmVersionHeading' + (++versionHeadingSequence);
    article.setAttribute('aria-labelledby', heading.id);
    badgeWrapper.append(heading);

    // Main content area matching Intelligence/Patterns list items
    const content = createVersionElement(
        'div',
        'dm-version-card-content flex-grow-1 min-w-0 d-flex align-items-start justify-content-between'
    );

    const info = createVersionElement('div', 'flex-grow-1 min-w-0');

    // Badges row: Status badge + Loaded + Latest
    const header = createVersionElement('div', 'dm-version-card-header d-flex align-items-center gap-2 mb-1 flex-wrap');
    const statusBadge = createVersionElement(
        'span',
        'badge border ' + status.cls,
        status.label
    );
    prependVersionIcon(statusBadge, status.icon);
    header.append(statusBadge);
    if (version.is_current) {
        header.append(createVersionElement('span', 'badge bg-primary', 'Loaded'));
    }
    if (version.is_active) {
        header.append(createVersionElement('span', 'badge bg-secondary', 'Latest'));
    }

    // Description / label
    const description = createVersionElement(
        'div',
        'small fw-medium dm-version-card-description text-break mb-1',
        version.description || 'No description'
    );

    // Metadata line
    const metadata = createVersionElement(
        'div',
        'dm-version-card-meta text-muted small mt-1 d-flex align-items-center gap-3 flex-wrap'
    );
    [
        ['person', version.author || 'Unknown author'],
        ['clock', formatDateTime(version.last_update) || 'No update date'],
        ['hammer', formatDateTime(version.last_build) || 'Not built']
    ].forEach(function (item) {
        const value = createVersionElement('span', '', item[1]);
        prependVersionIcon(value, item[0]);
        metadata.append(value);
    });

    info.append(header, description, metadata);

    // Actions on the right
    const actions = createVersionElement(
        'div',
        'dm-version-card-actions d-flex align-items-center gap-2 ms-2 flex-shrink-0 flex-wrap justify-content-end'
    );

    const transitionGroup = createVersionElement('div', 'dm-version-action-group btn-group btn-group-sm');
    (version.transitions || []).forEach(function (transition) {
        const button = createVersionActionButton({
            action: 'transition',
            version: versionValue,
            domain: domainFolder,
            targetStatus: transition.target_status,
            label: transition.label,
            buttonClass: 'btn-outline-primary',
            disabled: !transition.enabled
        });
        transitionGroup.append(
            wrapDisabledVersionAction(button, transition.blocked_reason)
        );
    });

    const directActions = createVersionElement('div', 'dm-version-action-group btn-group btn-group-sm');
    if (!version.is_current) {
        directActions.append(createVersionActionButton({
            action: 'load',
            version: versionValue,
            label: 'Load',
            icon: 'box-arrow-in-down',
            buttonClass: 'btn-outline-primary',
            disabled: false
        }));
    }

    if (version.delete_control_visible) {
        const title = String(
            version.delete_block_reason || ('Delete version v' + version.version)
        );
        const deleteWrapper = createVersionElement('span');
        const deleteButton = createVersionActionButton({
            action: 'delete',
            version: versionValue,
            domain: domainFolder,
            label: 'Delete',
            icon: 'trash',
            buttonClass: 'btn-outline-danger',
            disabled: !version.can_delete,
            deletesDomain: Boolean(version.deletes_domain)
        });
        if (deleteButton.disabled) {
            deleteWrapper.className = 'dm-version-action-blocked';
            deleteWrapper.setAttribute('tabindex', '0');
            deleteWrapper.setAttribute('title', title);
        } else {
            deleteButton.setAttribute('title', title);
        }
        deleteWrapper.append(deleteButton);
        directActions.append(deleteWrapper);
    }

    actions.append(transitionGroup, directActions);
    content.append(info, actions);
    article.append(badgeWrapper, content);
    return article;
}

function restoreVersionActionFocus(triggerButton) {
    if (triggerButton
        && triggerButton.isConnected
        && !triggerButton.disabled
        && typeof triggerButton.focus === 'function') {
        triggerButton.focus();
    }
}

async function transitionVersion(
    domainFolder,
    version,
    targetStatus,
    triggerButton = null,
    isLoaded = false
) {
    const confirmed = await showConfirmDialog({
        title: 'Update Lifecycle Status',
        message: 'Change version v' + version + ' to ' + targetStatus + '?',
        confirmText: 'Update Status',
        confirmClass: 'btn-primary',
        icon: 'arrow-repeat'
    });
    if (!confirmed) {
        restoreVersionActionFocus(triggerButton);
        return;
    }

    const response = await fetch('/domain/set-version-status', {
        method: 'POST',
        credentials: 'same-origin',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            domain_name: domainFolder,
            version: version,
            status: targetStatus
        })
    });
    const data = await response.json();
    if (!response.ok || !data.success) {
        throw new Error(data.message || 'Version status update failed');
    }
    showNotification(data.message || 'Version status updated', 'success');
    await loadVersionsList();
    if (typeof refreshNavbarIndicators === 'function') {
        await refreshNavbarIndicators();
    }
    if (isLoaded && typeof refreshVersionStatusState === 'function') {
        await refreshVersionStatusState();
    }
}

async function deleteVersionFromList(domainFolder, version, triggerButton = null, deletesDomain = false) {
    const graphObjects = await fetchVersionGraphObjects(domainFolder, deletesDomain ? '' : version);
    const options = {
        title: deletesDomain ? 'Delete last version and context' : 'Delete Version',
        message: deletesDomain
            ? 'Version v' + escapeHtml(version)
                + ' is the only version of "' + escapeHtml(domainFolder)
                + '". Deleting it will also delete the context and all Knowledge '
                + 'Store content. This cannot be undone. '
                + 'Unity Catalog graph tables and views are kept unless you select them for deletion.'
            : 'Permanently delete version v' + escapeHtml(version)
                + ' from context "' + escapeHtml(domainFolder)
                + '"? This permanently removes its Documents content '
                + 'and cannot be undone. '
                + 'Unity Catalog graph tables and views are kept unless you select them for deletion.',
        confirmText: 'Delete Version',
        confirmClass: 'btn-danger',
        icon: 'trash',
        ...githubDomainDeleteExtras(deletesDomain && versionsGithubEnabled),
        ...buildVersionGraphObjectExtras(graphObjects)
    };
    let ran = false;
    const runDelete = async () => {
        ran = true;
        const response = await fetch(
            '/domain/versions/' + encodeURIComponent(version) + deleteGithubQuery(options),
            { method: 'DELETE', credentials: 'same-origin' }
        );
        const data = await response.json();
        if (!response.ok || !data.success) {
            if (response.status === 409) await loadVersionsList();
            throw new Error(data.message || 'Version deletion failed');
        }
        showNotification(data.message, 'success');
        if (data.domain_deleted) {
            window.location.href = '/';
            return;
        }
        await loadVersionsList();
    };
    options.confirmLoadingText = 'Deleting…';
    options.onConfirm = runDelete;

    const confirmed = await showConfirmDialog(options);
    if (!confirmed) {
        restoreVersionActionFocus(triggerButton);
        return;
    }
    if (!ran) await runDelete();
}

async function loadVersionFromList(version, triggerButton = null) {
    const confirmed = await showConfirmDialog({
        title: 'Load Version',
        message: 'Load version ' + version + '? Unsaved changes will be lost.',
        confirmText: 'Load Version',
        confirmClass: 'btn-primary',
        icon: 'box-arrow-in-down'
    });
    if (!confirmed) {
        restoreVersionActionFocus(triggerButton);
        return;
    }

    try {
        if (typeof showDomainLoading === 'function') {
            showDomainLoading('Loading version ' + version + '…');
        }
        showNotification('Loading version ' + version + '…', 'info', 3000);

        const statusData = await fetch('/domain/version-status', { credentials: 'same-origin' }).then(r => r.json());
        const domainFolder = (statusData && (statusData.domain_folder || statusData.project_folder)) || '';
        if (!domainFolder) {
            if (typeof hideDomainLoading === 'function') hideDomainLoading();
            showNotification('Cannot determine context folder', 'error');
            return;
        }

        const response = await fetch('/domain/load-from-uc', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ domain: domainFolder, version: version }),
            credentials: 'same-origin'
        });
        const data = await response.json();

        if (data.success) {
            showNotification(data.message || 'Version loaded!', 'success');
            if (typeof invalidateDomainCaches === 'function') invalidateDomainCaches();
            if (typeof rememberLoadedDomainOrClear === 'function') {
                rememberLoadedDomainOrClear(data);
            } else if (typeof clearRememberedDomainInfo === 'function') {
                clearRememberedDomainInfo();
            }
            // Stay on the current page (refreshed) after switching version.
            window.location.reload();
        } else {
            if (typeof hideDomainLoading === 'function') hideDomainLoading();
            showNotification('Error: ' + data.message, 'error');
        }
    } catch (err) {
        if (typeof hideDomainLoading === 'function') hideDomainLoading();
        showNotification('Error: ' + err.message, 'error');
    }
}

async function addNewVersionFromList() {
    return window.createNewDomainVersion();
}

async function reloadLastSavedVersion() {
    const confirmed = await showConfirmDialog({
        title: 'Reload Saved Version',
        message: 'This will reload the current version from Unity Catalog and discard ALL unsaved changes. Are you sure?',
        confirmText: 'Reload',
        confirmClass: 'btn-warning',
        icon: 'arrow-counterclockwise'
    });
    if (!confirmed) return;

    try {
        if (typeof showDomainLoading === 'function') {
            showDomainLoading('Reloading saved version…');
        }
        showNotification('Reloading saved version…', 'info', 3000);

        const statusData = await fetch('/domain/version-status', { credentials: 'same-origin' }).then(r => r.json());
        const domainFolder = (statusData && (statusData.domain_folder || statusData.project_folder)) || '';
        const currentVersion = (statusData && statusData.version) || '1';

        if (!domainFolder) {
            if (typeof hideDomainLoading === 'function') hideDomainLoading();
            showNotification('Context must be saved to the registry first', 'warning');
            return;
        }

        const response = await fetch('/domain/load-from-uc', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ domain: domainFolder, version: currentVersion }),
            credentials: 'same-origin'
        });
        const data = await response.json();

        if (data.success) {
            showNotification(data.message || ('Version ' + currentVersion + ' reloaded!'), 'success');
            if (typeof invalidateDomainCaches === 'function') invalidateDomainCaches();
            if (typeof rememberLoadedDomainOrClear === 'function') {
                rememberLoadedDomainOrClear(data);
            } else if (typeof clearRememberedDomainInfo === 'function') {
                clearRememberedDomainInfo();
            }
            window.location.reload();
        } else {
            if (typeof hideDomainLoading === 'function') hideDomainLoading();
            showNotification('Error: ' + data.message, 'error');
        }
    } catch (err) {
        if (typeof hideDomainLoading === 'function') hideDomainLoading();
        showNotification('Error: ' + err.message, 'error');
    }
}

document.addEventListener('DOMContentLoaded', function () {
    const versionsCardList = document.getElementById('versionsCardList');
    const reloadButton = document.getElementById('btnReloadVersion');
    const addButton = document.getElementById('btnAddVersion');
    const retryButton = document.getElementById('versionsRetryBtn');

    if (versionsCardList) {
        versionsCardList.addEventListener('click', async function (event) {
            const actionButton = event.target.closest('button[data-action]');
            if (!actionButton || actionButton.disabled) return;

            try {
                if (actionButton.dataset.action === 'load') {
                    await loadVersionFromList(
                        actionButton.dataset.version,
                        actionButton
                    );
                } else if (actionButton.dataset.action === 'transition') {
                    await transitionVersion(
                        actionButton.dataset.domain,
                        actionButton.dataset.version,
                        actionButton.dataset.targetStatus,
                        actionButton,
                        Boolean(actionButton.closest('.dm-version-card.is-loaded'))
                    );
                } else if (actionButton.dataset.action === 'delete') {
                    await deleteVersionFromList(
                        actionButton.dataset.domain,
                        actionButton.dataset.version,
                        actionButton,
                        actionButton.dataset.deletesDomain === '1'
                    );
                }
            } catch (err) {
                showNotification(err.message || 'Version action failed', 'error');
            }
        });
    }
    if (reloadButton) reloadButton.addEventListener('click', reloadLastSavedVersion);
    if (addButton) addButton.addEventListener('click', addNewVersionFromList);
    if (retryButton) {
        retryButton.addEventListener('click', function () {
            loadVersionsList();
        });
    }
});
