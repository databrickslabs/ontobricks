/**
 * OntoBricks - Navbar JavaScript
 * Shared navigation bar functionality for all pages
 */

const DOMAIN_LOADING_KEY = 'ob_domain_loading';

function _readPendingDomainLoading() {
    try {
        const raw = sessionStorage.getItem(DOMAIN_LOADING_KEY);
        if (!raw) return null;
        const data = JSON.parse(raw);
        if (!data || !data.t) return null;
        if (Date.now() - data.t > 90000) {
            sessionStorage.removeItem(DOMAIN_LOADING_KEY);
            return null;
        }
        return data;
    } catch (e) {
        return null;
    }
}

function showDomainLoading(label) {
    const text = label || 'Loading context...';
    try {
        sessionStorage.setItem(
            DOMAIN_LOADING_KEY,
            JSON.stringify({ label: text, t: Date.now() })
        );
    } catch (e) { /* private mode */ }
    const el = document.getElementById('domainLoadingOverlay');
    if (!el) return;
    const lbl = document.getElementById('domainLoadingLabel');
    if (lbl) lbl.textContent = text;
    el.classList.remove('d-none');
    el.setAttribute('aria-busy', 'true');
}

function hideDomainLoading() {
    try { sessionStorage.removeItem(DOMAIN_LOADING_KEY); } catch (e) {}
    try { sessionStorage.removeItem('ob_creating_new_domain'); } catch (e) {}
    const el = document.getElementById('domainLoadingOverlay');
    if (!el) return;
    el.classList.add('d-none');
    el.removeAttribute('aria-busy');
}

// Initialize navbar when DOM is ready
document.addEventListener('DOMContentLoaded', function() {
    initNavbar();
});

/**
 * Initialize all navbar components.
 *
 * Uses the consolidated /navbar/state endpoint so a single HTTP
 * round-trip (with a 15 s sessionStorage TTL cache) replaces four
 * separate requests. Admin-only nav items are now gated declaratively
 * via ``[data-requires-app="admin"]`` in ``permissions.css`` so no
 * extra fetch or JS pass is needed.
 *
 * Cross-domain ``/resolve`` bridges switch the session server-side and
 * land with ``?domain_switched=1``. Bust the navbar cache *before* the
 * first fetch so the Context name/version update immediately.
 */
function initNavbar() {
    const params = new URLSearchParams(window.location.search);
    if (params.get('domain_switched') === '1') {
        invalidateDomainCaches();
        params.delete('domain_switched');
        const qs = params.toString();
        const clean = window.location.pathname + (qs ? '?' + qs : '') + window.location.hash;
        try { history.replaceState(null, '', clean); } catch (_) { /* ignore */ }
    }
    restoreLastConfirmedDomainInfo();
    loadNavbarState();
    initSubnavActiveState();
    bindWorkspaceMapTrigger();
}

/**
 * Bind the L2 domain identity/context trigger to the workspace map modal.
 */
function bindWorkspaceMapTrigger() {
    const triggerIds = ['domainContextTrigger', 'settingsDomainReturnLink'];
    triggerIds.forEach((id) => {
        const link = document.getElementById(id);
        if (!link || link.dataset.workspaceMapBound === 'true') return;
        link.dataset.workspaceMapBound = 'true';
        link.addEventListener('click', openWorkspaceMap);
    });
}

function openWorkspaceMap(event) {
    if (event) event.preventDefault();
    const modalElement = document.getElementById('workspaceMapModal');
    if (!modalElement || typeof bootstrap === 'undefined' || !bootstrap.Modal) return;
    syncWorkspaceMapTitle();
    highlightWorkspaceMapCurrent();
    bindWorkspaceMapVersionActions();
    initWorkspaceMapVersions();
    bootstrap.Modal.getOrCreateInstance(modalElement).show();
}

function syncWorkspaceMapTitle() {
    const source = document.getElementById('currentDomainName');
    const target = document.getElementById('workspaceMapDomainLabel');
    if (source && target) {
        target.toggleAttribute('data-i18n-skip', source.hasAttribute('data-i18n-skip'));
        target.textContent = source.textContent;
    }
}

function highlightWorkspaceMapCurrent() {
    const path = window.location.pathname;
    const section = new URLSearchParams(window.location.search).get('section')
        || (window.location.hash || '').replace(/^#/, '');

    document.querySelectorAll('[data-workspace-map-item]').forEach((anchor) => {
        anchor.classList.remove('is-current');
        anchor.removeAttribute('aria-current');

        let target;
        try {
            target = new URL(anchor.getAttribute('href') || '', window.location.origin);
        } catch (_) {
            return;
        }
        if (!path.startsWith(target.pathname)) return;

        const targetSection = target.searchParams.get('section') || '';
        const matchesSection = targetSection && section === targetSection;
        const matchesDefault = !section
            && anchor.getAttribute('data-workspace-map-default') === 'true';
        if (matchesSection || matchesDefault) {
            anchor.classList.add('is-current');
            anchor.setAttribute('aria-current', 'page');
        }
    });
}

window.openWorkspaceMap = openWorkspaceMap;

/**
 * Mark the correct Level-2 subnav link as active based on the current URL
 * path prefix. Runs once on page load — no polling needed.
 */
function initSubnavActiveState() {
    // Workspace dropdowns are gone from L2; the app switcher owns current-route state.
    initAppSwitcherActiveState(window.location.pathname);
}

/**
 * Mark the current workspace row in the Databricks-style L2 app switcher.
 */
function initAppSwitcherActiveState(path) {
    let currentPath = path || window.location.pathname;
    if (currentPath.startsWith('/dtwin')
        && new URLSearchParams(window.location.search).get('section') === 'sync') {
        currentPath = '/domain/';
    } else if (currentPath.startsWith('/intelligence')) {
        currentPath = '/dtwin/';
    }
    document.querySelectorAll('.ob-app-switcher-item[data-subnav-route]').forEach((item) => {
        const route = item.getAttribute('data-subnav-route');
        const isCurrent = !!(route && currentPath.startsWith(route));
        item.classList.toggle('is-current', isCurrent);
        if (isCurrent) {
            item.setAttribute('aria-current', 'page');
        } else {
            item.removeAttribute('aria-current');
        }
    });
}

/**
 * Load the consolidated navbar state in a single round-trip and
 * apply domain info and warehouse icon to the DOM.
 * Validation indicators have moved to the Context Validation page.
 */
const DOMAIN_INFO_STORAGE_KEY = 'ontobricks:last-confirmed-domain-info';

function rememberDomainInfo(data) {
    try {
        sessionStorage.setItem(DOMAIN_INFO_STORAGE_KEY, JSON.stringify(data));
    } catch (_) { /* sessionStorage unavailable or quota exceeded */ }
}

function clearRememberedDomainInfo() {
    try {
        sessionStorage.removeItem(DOMAIN_INFO_STORAGE_KEY);
    } catch (_) { /* sessionStorage unavailable */ }
}

/**
 * After a successful load-from-uc, stash the returned domain payload so the
 * next page can paint Context chrome immediately via restoreLastConfirmedDomainInfo
 * (instead of waiting for /navbar/state). Falls back to clearing the stale badge.
 */
function rememberLoadedDomainOrClear(payload) {
    const domain = payload && payload.domain;
    if (domain && domainIsLoaded(domain)) {
        rememberDomainInfo(domain);
        return;
    }
    clearRememberedDomainInfo();
}

function restoreLastConfirmedDomainInfo() {
    try {
        const raw = sessionStorage.getItem(DOMAIN_INFO_STORAGE_KEY);
        if (!raw) return false;
        const data = JSON.parse(raw);
        if (!domainIsLoaded(data)) {
            clearRememberedDomainInfo();
            return false;
        }
        applyDomainInfo(data);
        return true;
    } catch (_) {
        clearRememberedDomainInfo();
        return false;
    }
}

/**
 * Drop the domain-loading overlay left by an open/create/validate/close flow.
 * Only called once the page's navbar state is settled (fresh /navbar/state, or
 * the fallback restore on error). Loads land on Context → Home.
 */
function _settlePendingDomainLoading() {
    if (_readPendingDomainLoading()) hideDomainLoading();
}

async function loadNavbarState() {
    try {
        const state = await fetchCached('/navbar/state', 15000);
        applyDomainInfo(state.domain || {});
        applyBrandLogo(state.branding || {});
    } catch (error) {
        console.error('Error loading navbar state:', error);
        restoreLastConfirmedDomainInfo();
        window.OB?.updateLlmAvailability(false);
    } finally {
        _settlePendingDomainLoading();
    }
}

/**
 * Swap the navbar brand image to the admin-configured custom logo when one
 * is set in Settings → Global. The default favicon is rendered server-side
 * via base.html, so this only mutates the DOM when a custom logo exists —
 * keeping initial paint flicker-free for the default-branding case.
 */
function applyBrandLogo(branding) {
    const img = document.getElementById('brandLogoImg');
    if (!img) return;
    if (branding && branding.logo_url) {
        img.src = branding.logo_url;
    }
    if (branding && branding.app_title) {
        img.alt = branding.app_title;
    }
    const brandText = document.getElementById('brandTitleText');
    if (brandText && branding && branding.app_title) {
        brandText.textContent = branding.app_title;
    }
}

window.applyBrandLogo = applyBrandLogo;


/**
 * Refresh workflow indicators (Ontology / Mapping readiness / Knowledge Graph)
 * in the top navbar. Call this single function after any change that could
 * affect one or more of these statuses.
 *
 * Invalidates the sessionStorage cache so the next call hits the server.
 */
async function refreshNavbarIndicators() {
    invalidateDomainCaches();
    await loadNavbarState();
}

/**
 * Invalidate every browser cache that stores domain identity (name /
 * version / folder). Call this *before* any ``window.location.reload()``
 * or ``window.location.href = …`` that follows a mutation on the
 * server-side domain (clear, load-from-uc, save-to-uc, create-version,
 * import, /domain/info POST, …). The 15 s ``sessionStorage`` TTL on
 * ``/navbar/state`` survives reloads, so without this invalidation the
 * navbar shows the *previous* domain name/version on the next page.
 */
function invalidateDomainCaches() {
    if (typeof fetchCachedInvalidate === 'function') {
        fetchCachedInvalidate('/navbar/state');
    }
    if (typeof fetchOnceInvalidate === 'function') {
        fetchOnceInvalidate('/domain/info');
    }
}

const DOMAIN_HOME_HREF = '/domain/?section=home';
/** @deprecated Alias kept for older call sites; prefer navigateToDomainHome. */
const DOMAIN_GENERAL_HREF = DOMAIN_HOME_HREF;

/**
 * After a domain is loaded (navbar, home, registry, import), land on
 * Context → Home. Reloading the current page would keep the user on the
 * Registry Home with only the top menus updated.
 */
function navigateToDomainHome() {
    const path = (window.location.pathname || '').replace(/\/+$/, '') || '/';
    const section = new URLSearchParams(window.location.search).get('section') || 'home';
    if (path === '/domain' && section === 'home') {
        window.location.reload();
        return;
    }
    window.location.href = DOMAIN_HOME_HREF;
}

function navigateToDomainGeneral() {
    navigateToDomainHome();
}

function reloadOrNavigateToDomainHome() {
    const path = (window.location.pathname || '').replace(/\/+$/, '') || '/';
    if (path === '/') {
        window.location.href = DOMAIN_HOME_HREF;
        return;
    }
    window.location.reload();
}

window.refreshNavbarIndicators = refreshNavbarIndicators;
window.invalidateDomainCaches = invalidateDomainCaches;
window.reloadOrNavigateToDomainHome = reloadOrNavigateToDomainHome;

// Lifecycle status → Bootstrap badge classes + label.
const DOMAIN_STATUS_BADGE = {
    'DRAFT': { cls: 'bg-warning-subtle text-dark border-warning', label: 'Draft' },
    'IN-REVIEW': { cls: 'bg-info-subtle text-dark border-info', label: 'In Review' },
    'PUBLISHED': { cls: 'bg-success-subtle text-dark border-success', label: 'Published' }
};

/**
 * Render (or remove) a lifecycle-status badge as a sibling of *el*.
 * Status values are a controlled enum so no escaping is required.
 */
function applyDomainStatusBadge(el, status) {
    if (!el || !el.parentNode) return;
    let badge = el.parentNode.querySelector('.domain-status-badge');
    if (!status) {
        if (badge) badge.remove();
        return;
    }
    const cfg = DOMAIN_STATUS_BADGE[String(status).toUpperCase()]
        || DOMAIN_STATUS_BADGE['DRAFT'];
    if (!badge) {
        badge = document.createElement('span');
        badge.className = 'domain-status-badge badge border ms-2';
        badge.style.fontSize = '0.6rem';
        el.parentNode.insertBefore(badge, el.nextSibling);
    }
    badge.className = 'domain-status-badge badge border ms-2 ' + cfg.cls;
    badge.textContent = cfg.label;
}

/**
 * Apply domain name and menu visibility from pre-fetched data.
 */
function domainIsLoaded(data) {
    const stats = data.stats || {};
    const hasContent = (stats.entities > 0) || (stats.entity_mappings > 0);
    const name = data.info && data.info.name;
    const hasCustomName = name && name !== 'NewProject' && name !== 'NewDomain';
    return Boolean(hasCustomName || hasContent);
}

async function hasLoadedDomain() {
    const state = await fetchCached('/navbar/state', 15000);
    return domainIsLoaded(state.domain || {});
}

function applyDomainInfo(data) {
    const currentDomainNameEl = document.getElementById('currentDomainName');
    const domainContextVersion = document.getElementById('domainContextVersion');
    const hasDomain = domainIsLoaded(data);
    // The navbar-state source of truth is domain.info.llm_endpoint.
    window.OB?.updateLlmAvailability(Boolean(data.info?.llm_endpoint?.trim()));

    const domainName = (data.info && data.info.name) ? data.info.name : 'NewDomain';
    const version = (data.info && data.info.version) || '1';
    const status = (data.info && data.info.status) || 'DRAFT';

    if (hasDomain) {
        rememberDomainInfo(data);
    } else {
        clearRememberedDomainInfo();
    }

    if (currentDomainNameEl) {
        // The domain name is user content; the "Domain" placeholder stays translatable.
        currentDomainNameEl.toggleAttribute('data-i18n-skip', hasDomain);
        if (hasDomain) {
            currentDomainNameEl.textContent = domainName;
            applyDomainStatusBadge(currentDomainNameEl, status);
        } else {
            currentDomainNameEl.textContent = 'Context';
            applyDomainStatusBadge(currentDomainNameEl, null);
        }
    }
    if (domainContextVersion) {
        if (hasDomain) {
            domainContextVersion.textContent = `V${version}`;
            domainContextVersion.classList.remove('d-none');
        } else {
            domainContextVersion.textContent = '';
            domainContextVersion.classList.add('d-none');
        }
    }

    const mapLabel = document.getElementById('workspaceMapDomainLabel');
    if (mapLabel) {
        mapLabel.textContent = hasDomain ? `${domainName} V${version}` : 'Context';
        applyDomainStatusBadge(mapLabel, hasDomain ? status : null);
        mapLabel.toggleAttribute('data-i18n-skip', hasDomain);
    }
    const contextTrigger = document.getElementById('domainContextTrigger');
    if (contextTrigger) {
        if (hasDomain) {
            contextTrigger.setAttribute(
                'aria-label',
                `Open workspace map for ${domainName}, version ${version}, ${statusLabel(status)}`
            );
        } else {
            contextTrigger.setAttribute('aria-label', 'Open workspace map for Context');
        }
    }
    const settingsReturnLink = document.getElementById('settingsDomainReturnLink');
    const settingsReturnLabel = document.getElementById('settingsDomainReturnLabel');
    if (settingsReturnLink) {
        if (hasDomain) {
            const label = `Back to context for ${domainName}, opens context navigation via the workspace map`;
            settingsReturnLink.setAttribute('aria-label', label);
            settingsReturnLink.setAttribute('title', label);
        } else {
            settingsReturnLink.setAttribute('aria-label', 'Back to context');
            settingsReturnLink.setAttribute('title', 'Back to context');
        }
    }
    if (settingsReturnLabel) {
        settingsReturnLabel.textContent = hasDomain
            ? `Back to ${domainName} V${version}`
            : 'Back to context';
    }

    updateDomainMenuVisibility(hasDomain);

    // Sub-pages unlock as soon as a domain is open in session.
    // UC-save is no longer required for basic navigation.
    updateMenusForDomainStatus(hasDomain);

    // Ontology-only ("No Backend") domains have no graph, so Graph (incl. Mapping) and
    // Knowledge Graph / Playground are disabled when graphless or unprepared.
    const isPrepared = hasDomain ? Boolean(data.info && data.info.is_prepared) : false;
    updateMenusForGraphBackend(
        hasDomain ? (data.info && data.info.graph_backend) : null,
        isPrepared
    );
}

let _lastGraphBackend = null;

/**
 * Disable Playground navigation for "No Backend" (ontology-only) contexts
 * or when the context has not been prepared yet.
 * @param {string|null} backend - The per-domain graph backend, or null.
 * @param {boolean} [isPrepared=true] - Whether the context has been prepared.
 */
function updateMenusForGraphBackend(backend, isPrepared = true) {
    _lastGraphBackend = backend;
    const graphless = backend === 'none';
    const unprepared = !graphless && !isPrepared;
    const disabled = graphless || unprepared;
    const title = graphless
        ? 'Not available for a No Backend (ontology-only) context'
        : 'Initialize the context first to access Playground features';
    document.querySelectorAll('.nav-requires-graph').forEach(link => {
        if (disabled) {
            link.classList.add('nav-disabled');
            link.setAttribute('aria-disabled', 'true');
            link.style.pointerEvents = 'none';
            link.setAttribute('title', title);
        } else {
            link.classList.remove('nav-disabled');
            link.removeAttribute('aria-disabled');
            link.style.pointerEvents = '';
            link.removeAttribute('title');
        }
    });
    document.querySelectorAll('.sidebar-requires-graph').forEach(link => {
        if (disabled) {
            link.classList.add('sidebar-disabled', 'disabled');
            link.setAttribute('aria-disabled', 'true');
            link.style.pointerEvents = 'none';
            link.setAttribute('title', title);
        } else {
            link.classList.remove('sidebar-disabled', 'disabled');
            link.removeAttribute('aria-disabled');
            link.style.pointerEvents = '';
            link.removeAttribute('title');
        }
    });
}

window.updateMenusForPreparedStatus = function (isPrepared) {
    updateMenusForGraphBackend(_lastGraphBackend, Boolean(isPrepared));
};

/**
 * Legacy helper: load domain name by fetching the consolidated state.
 * Kept for callers outside navbar.js (e.g. after domain save).
 */
async function loadDomainName() {
    fetchCachedInvalidate('/navbar/state');
    fetchOnceInvalidate('/domain/info');
    await loadNavbarState();
}

/**
 * Enable/disable navigation menus based on whether the domain is saved to UC
 * @param {boolean} isSaved - Whether the domain is saved to Unity Catalog
 */
function updateMenusForDomainStatus(isSaved) {
    // Top navbar links that require a saved domain
    const navLinks = document.querySelectorAll('.nav-requires-domain');
    navLinks.forEach(link => {
        if (isSaved) {
            link.classList.remove('nav-disabled');
            link.removeAttribute('title');
        } else {
            link.classList.add('nav-disabled');
            link.setAttribute('title', 'Save context to Unity Catalog first');
        }
    });
    
    // Dropdown menu items that require a saved domain
    const dropdownItems = document.querySelectorAll('.dropdown-requires-domain');
    dropdownItems.forEach(item => {
        if (isSaved) {
            item.classList.remove('disabled');
            item.style.pointerEvents = '';
            item.style.opacity = '';
            item.removeAttribute('title');
        } else {
            item.classList.add('disabled');
            item.style.pointerEvents = 'none';
            item.style.opacity = '0.5';
            item.setAttribute('title', 'Save context to Unity Catalog first');
        }
    });
    
    // Sidebar links that require a saved domain
    const sidebarLinks = document.querySelectorAll('.sidebar-requires-domain');
    sidebarLinks.forEach(link => {
        if (isSaved) {
            link.classList.remove('sidebar-disabled');
            link.removeAttribute('title');
        } else {
            link.classList.add('sidebar-disabled');
            link.setAttribute('title', 'Save context to Unity Catalog first');
        }
    });
    
    // Buttons that require a saved domain (e.g., New Version button)
    const buttons = document.querySelectorAll('.btn-requires-domain');
    buttons.forEach(btn => {
        if (isSaved) {
            btn.disabled = false;
            btn.classList.remove('disabled');
            btn.removeAttribute('title');
        } else {
            btn.disabled = true;
            btn.classList.add('disabled');
            btn.setAttribute('title', 'Save context to Unity Catalog first');
        }
    });
    
    // Show/hide new domain message if applicable
    updateNewDomainMessage(!isSaved);
}

/**
 * Show a message for new domains
 */
function updateNewDomainMessage(showMessage) {
    // Check if we're on the domain information section
    const domainSettingsSection = document.getElementById('information-section');
    if (!domainSettingsSection) return;
    
    // Remove existing message if any
    const existingMsg = document.getElementById('newDomainMessage');
    if (existingMsg) existingMsg.remove();
    
    if (showMessage) {
        // Add message after the section header
        const sectionHeader = domainSettingsSection.querySelector('.section-header');
        if (sectionHeader) {
            const msgHtml = `
                <div id="newDomainMessage" class="alert alert-info d-flex align-items-center mt-3" role="alert">
                    <i class="bi bi-info-circle-fill me-2 fs-5"></i>
                    <div>
                        <strong>New Context</strong> - Please fill in the <strong>Context Name</strong> and <strong>Base URI</strong>, 
                        then click <strong>Save Context to Unity Catalog</strong> to enable all features.
                    </div>
                </div>
            `;
            sectionHeader.insertAdjacentHTML('afterend', msgHtml);
        }
    }
}

/**
 * Called after the domain is saved to UC to enable menus
 */
function enableMenusAfterSave() {
    updateMenusForDomainStatus(true);
}

/**
 * Update domain chrome inside the single app bar based on domain state.
 *
 * The bar (#obSubnav) is always visible. Domain chrome (Context + Open/Save +
 * app switcher) shows on workspace pages with a loaded domain. The
 * "Back to context" return control shows on Settings and Home when a domain
 * is open in session.
 */
function updateDomainMenuVisibility(hasDomain) {
    const page = document.body.dataset.page;
    const isContextReturnPage = page === 'settings' || page === 'home';
    const showSettingsReturn = isContextReturnPage && hasDomain;
    const showWorkspaceRail = !isContextReturnPage && hasDomain;

    const subnav = document.getElementById('obSubnav');
    if (subnav && typeof window.OBBreadcrumb !== 'undefined'
            && typeof window.OBBreadcrumb._updateChromeHeight === 'function') {
        window.OBBreadcrumb._updateChromeHeight();
    }
    const settingsDomainReturnNav = document.getElementById('settingsDomainReturnNav');
    if (settingsDomainReturnNav) {
        settingsDomainReturnNav.classList.toggle('d-none', !showSettingsReturn);
    }
    document.querySelectorAll('[data-subnav-domain-chrome]').forEach((el) => {
        el.classList.toggle('d-none', !showWorkspaceRail);
    });
}


// Legacy aliases kept for callers in other modules
window.refreshOntologyStatus = refreshNavbarIndicators;
window.refreshDigitalTwinStatus = refreshNavbarIndicators;

// showNotification is provided by utils.js via NotificationCenter


// ==========================================
// Context lifecycle (navbar)
// ==========================================

/**
 * Start a new domain — closes any currently loaded domain (with the shared
 * save/discard/cancel flow), then collects the new details and registers it.
 */
async function domainNew() {
    const closed = await closeCurrentDomain({ navigate: false });
    if (!closed) return;

    const input = await showNewDomainDialog();
    if (!input) return;

    showDomainLoading('Creating new context…');
    try {
        // Persist name, description, and LLM endpoint to session.
        const payload = { name: input.name };
        if (input.description) payload.description = input.description;
        if (input.llm_endpoint) payload.llm_endpoint = input.llm_endpoint;
        if (input.llm_endpoint_kind) {
            payload.llm_endpoint_kind = input.llm_endpoint_kind;
        }
        if (input.graph_backend) payload.graph_backend = input.graph_backend;
        await fetch('/domain/info', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
            credentials: 'same-origin'
        });

        invalidateDomainCaches();

        // Sync any stale Context → General form on the current page with the NEW
        // domain values. When "New Context" is triggered from another domain's
        // General page, #domainName still holds the previously-loaded
        // domain's name. doDomainSave()'s pre-save duplicate-name guard reads
        // that field, so without this it would validate (and reject) the OLD
        // name — e.g. "A domain named \"cust360auto\" already exists" — instead
        // of the new one.
        try {
            const nameEl = document.getElementById('domainName');
            if (nameEl) {
                nameEl.value = input.name;
                nameEl.classList.remove('is-invalid');
            }
            const dupHint = document.getElementById('domainNameDuplicateHint');
            if (dupHint) dupHint.remove();
            const descEl = document.getElementById('domainDescription');
            if (descEl) descEl.value = input.description || '';
            const llmEl = document.getElementById('domainLlmEndpoint');
            if (llmEl && input.llm_endpoint) llmEl.value = input.llm_endpoint;
            const llmKindEl = document.getElementById('domainLlmEndpointKind');
            if (llmKindEl && input.llm_endpoint_kind) {
                llmKindEl.value = input.llm_endpoint_kind;
            }
            const llmDisplayEl = document.getElementById('domainLlmEndpointDisplay');
            if (llmDisplayEl && input.llm_endpoint) {
                llmDisplayEl.value = input.llm_endpoint;
            }
            const backendEl = document.getElementById('domainGraphBackend');
            if (backendEl && input.graph_backend) {
                backendEl.value = input.graph_backend;
                if (typeof applyGraphlessConstraints === 'function') applyGraphlessConstraints();
            }
            if (typeof updateAutoBaseUri === 'function') updateAutoBaseUri();
        } catch (e) { /* General form not on this page — nothing to sync */ }

        // Register the new domain in the registry directly (no Save popup)
        // and open it on success.
        const ok = await doDomainSave({ afterSave: '/domain/?section=information' });
        if (!ok) {
            hideDomainLoading();
            return;
        }
    } catch (error) {
        hideDomainLoading();
        console.error('Error creating new context:', error);
        showNotification('Failed to create new context: ' + error.message, 'error');
    }
}

/**
 * Save domain to the registry.
 * Persists domain info / design layout first, then saves without a confirmation popup.
 */
let _domainSaving = false;

// ── Save dirty indicator ──────────────────────────────────────
// Modules report whether they hold registry writes that are not saved yet.
// The Save button shows a dot while any source is dirty. Sources are tracked
// separately so clearing one (e.g. ontology auto-save) does not hide another
// (e.g. mapping).
const _domainDirtySources = new Set();

function _applySaveDirtyState() {
    const dirty = _domainDirtySources.size > 0;
    document.querySelectorAll('.ob-subnav-save-btn').forEach((btn) => {
        btn.classList.toggle('is-dirty', dirty);
    });
}

/** Mark a source (e.g. 'ontology', 'mapping') as having unsaved registry writes. */
function setDomainDirty(source, dirty) {
    if (dirty) {
        _domainDirtySources.add(source);
    } else {
        _domainDirtySources.delete(source);
    }
    _applySaveDirtyState();
}

/** Clear every dirty source — called after a successful registry save. */
function clearAllDomainDirty() {
    _domainDirtySources.clear();
    _applySaveDirtyState();
}

/** Show the platform-appropriate shortcut on the Save button. */
function _labelSaveShortcut() {
    const platform = (typeof navigator !== 'undefined' && navigator.platform) || '';
    const mac = platform.indexOf('Mac') > -1;
    document.querySelectorAll('[data-os-shortcut]').forEach((el) => {
        el.textContent = mac ? '⌘S' : 'Ctrl+S';
    });
}

window.setDomainDirty = setDomainDirty;
window.clearAllDomainDirty = clearAllDomainDirty;
if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', _labelSaveShortcut);
} else {
    _labelSaveShortcut();
}

/** Swap the navbar Save icon for a spinner (and block re-clicks) while saving. */
function setDomainSaveBusy(busy) {
    document.querySelectorAll('.ob-subnav-save-btn').forEach((btn) => {
        btn.classList.toggle('is-saving', busy);
        btn.setAttribute('aria-busy', busy ? 'true' : 'false');
        btn.querySelector('i.bi')?.classList.toggle('d-none', busy);
        btn.querySelector('.ob-save-spinner')?.remove();
        if (busy) {
            btn.insertAdjacentHTML('afterbegin',
                '<span class="spinner-border ob-save-spinner" role="status" aria-hidden="true"></span>');
        }
    });
}

async function domainSave() {
    if (_domainSaving || !validateDomainInfoForm()) return;
    _domainSaving = true;
    setDomainSaveBusy(true);
    try {
        // First, save domain info from form if on the domain page
        await saveDomainInfoBeforeSave();
        
        // Persist Studio map positions before the registry save.
        if (typeof flushStudioLayoutBeforeSave === 'function') {
            try {
                await flushStudioLayoutBeforeSave();
            } catch (e) {
                console.log('No Studio layout to flush before save');
            }
        }
        
        await doDomainSave();
    } catch (error) {
        console.error('Error preparing save:', error);
        showNotification('Failed to prepare save: ' + error.message, 'error');
    } finally {
        _domainSaving = false;
        setDomainSaveBusy(false);
    }
}

/**
 * Read the MCP tab into the persisted policy shape.
 *
 * Returns undefined when the tab is absent so a partial form cannot wipe a
 * stored policy. Only non-default entries are emitted, mirroring the
 * server-side coercion in back/core/mcp_tools.py.
 */
function buildMcpPolicy() {
    const toolEls = document.querySelectorAll('.js-mcp-tool');
    const contextEls = document.querySelectorAll('.js-mcp-context');
    if (!toolEls.length && !contextEls.length) return undefined;

    const policy = {};
    const disabled = Array.from(toolEls)
        .filter(el => !el.checked)
        .map(el => el.dataset.toolName);
    if (disabled.length) policy.disabled_tools = disabled;

    const context = {};
    contextEls.forEach(el => {
        if (el.value && el.value !== 'normal') context[el.dataset.featureName] = el.value;
    });
    if (Object.keys(context).length) policy.context = context;
    return policy;
}

/**
 * Build the ``/domain/info`` payload from the Context → General form.
 *
 * Single source of truth for both save entry points (the General form's
 * own Save and the auto-save that runs before a UC save) so the two cannot
 * drift and silently drop a field.
 */
function buildDomainInfoPayload() {
    const nameEl = document.getElementById('domainName');
    const descEl = document.getElementById('domainDescription');
    const authorEl = document.getElementById('domainAuthor');
    const quorumEl = document.getElementById('domainReviewQuorum');
    const baseUriEl = document.getElementById('domainBaseUri');
    const llmEndpointEl = document.getElementById('domainLlmEndpoint');
    const llmEndpointKindEl = document.getElementById('domainLlmEndpointKind');
    const graphBackendEl = document.getElementById('domainGraphBackend');
    const neo4jConnEl = document.getElementById('domainNeo4jDatabase');
    const materializationEl = document.getElementById('domainLakehouseMaterialization');
    const versionEl = document.getElementById('domainVersionSelect');

    const payload = {
        name: nameEl ? nameEl.value.trim() : undefined,
        description: descEl ? descEl.value.trim() : undefined,
        author: authorEl ? authorEl.value.trim() : undefined,
        base_uri: baseUriEl ? baseUriEl.value.trim() : undefined,
        base_uri_auto: (typeof _baseUriAutoMode !== 'undefined') ? _baseUriAutoMode : undefined,
        llm_endpoint: llmEndpointEl ? llmEndpointEl.value : undefined,
        llm_endpoint_kind: llmEndpointKindEl ? llmEndpointKindEl.value : undefined,
        review_quorum: quorumEl ? Math.max(1, parseInt(quorumEl.value, 10) || 1) : undefined,
        graph_backend: graphBackendEl ? graphBackendEl.value : undefined,
        // Only meaningful for Neo4j; cleared for other backends so a stale
        // connection name cannot linger on the domain.
        neo4j_connection: graphBackendEl
            ? (graphBackendEl.value === 'neo4j' && neo4jConnEl ? neo4jConnEl.value : '')
            : undefined,
        // Preparing is always virtual; the Lakehouse serving mode (virtual or
        // Delta copy) only applies when the Lakehouse is the serve backend.
        lakehouse_materialization: graphBackendEl
            ? (graphBackendEl.value === 'databricks' && materializationEl
                ? materializationEl.value : 'view')
            : undefined,
        build_mode: graphBackendEl
            ? (graphBackendEl.value === 'none' ? 'none' : 'view')
            : undefined,
        graph_cache_enabled: (function () {
            const backend = graphBackendEl ? graphBackendEl.value : '';
            const cacheEl = document.getElementById('domainGraphCacheEnabled');
            if (backend !== 'databricks' && backend !== 'lakebase') return undefined;
            return cacheEl ? cacheEl.checked : true;
        })(),
        identity_scope: (document.getElementById('domainIdentityScope') || {}).value || undefined,
        version: versionEl ? versionEl.value : undefined,
        mcp_policy: buildMcpPolicy(),
    };

    // Drop absent fields so a page without the full form cannot clobber
    // values already stored on the domain.
    Object.keys(payload).forEach(key => {
        if (payload[key] === undefined) delete payload[key];
    });
    return payload;
}

window.buildDomainInfoPayload = buildDomainInfoPayload;

/**
 * True when the Context → General form can be persisted.
 *
 * A Neo4j domain must name a connection — the server rejects a blank one, so
 * catch it here with a message that names the fix.
 */
function validateDomainInfoForm() {
    const graphBackendEl = document.getElementById('domainGraphBackend');
    if (!graphBackendEl || graphBackendEl.value !== 'neo4j') return true;
    const neo4jConnEl = document.getElementById('domainNeo4jDatabase');
    if (neo4jConnEl && neo4jConnEl.value) return true;
    if (typeof showNotification === 'function') {
        showNotification(
            'Select a Neo4j connection (managed in Settings → Neo4j) before saving.',
            'warning'
        );
    }
    return false;
}

window.validateDomainInfoForm = validateDomainInfoForm;

/**
 * Save domain info from form fields before saving to UC
 */
async function saveDomainInfoBeforeSave() {
    // Check if we're on a page with domain info form fields
    const nameEl = document.getElementById('domainName');
    const descEl = document.getElementById('domainDescription');
    const authorEl = document.getElementById('domainAuthor');
    const baseUriEl = document.getElementById('domainBaseUri');
    const llmEndpointEl = document.getElementById('domainLlmEndpoint');
    const graphBackendEl = document.getElementById('domainGraphBackend');

    // If any form fields exist, save the domain info
    if (nameEl || descEl || authorEl || baseUriEl || llmEndpointEl || graphBackendEl) {
        const domainInfoPayload = buildDomainInfoPayload();

        // Only save if we have something to save
        if (Object.keys(domainInfoPayload).length > 0) {
            console.log('[Context] Auto-saving context info before UC save:', domainInfoPayload);
            try {
                const response = await fetch('/domain/info', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(domainInfoPayload),
                    credentials: 'same-origin'
                });
                const data = await response.json();
                if (!response.ok || data.success !== true) {
                    throw new Error(data.message || 'Context info save failed');
                }
                window.OB?.updateLlmAvailability(
                    Boolean((data.info?.llm_endpoint || '').trim())
                );
                invalidateDomainCaches();
            } catch (e) {
                console.warn('Could not auto-save context info:', e);
            }
        }
    }
}

/**
 * Persist the domain to the registry (no confirmation popup).
 * Kept as a named export for callers that previously opened the save dialog.
 * @param {Object} [opts]
 * @param {string} [opts.afterSave] - URL to navigate to after a successful save.
 */
async function showDomainSaveDialog(opts = {}) {
    return doDomainSave({ afterSave: opts.afterSave });
}

async function doDomainSave(opts = {}) {
    try {
        // Belt-and-suspenders duplicate-name guard: domain.js already
        // checks ``/domain/check-name`` (debounced 500 ms on every
        // ``input`` event of ``#domainName``) and toggles the
        // ``is-invalid`` class plus an ``invalid-feedback`` hint. Re-
        // run that check synchronously here in case the user clicked
        // Save inside the debounce window or before any input event
        // fired (e.g. a pre-filled form), then refuse to POST when
        // the input is still flagged invalid.
        const _nameEl = document.getElementById('domainName');
        if (_nameEl && typeof checkDomainNameAvailability === 'function') {
            await checkDomainNameAvailability(_nameEl);
        }
        if (_nameEl && _nameEl.classList.contains('is-invalid')) {
            const _hint = document.getElementById('domainNameDuplicateHint');
            const _msg = (_hint && _hint.textContent.trim())
                || 'A context with this name already exists in the registry. Please choose a different name.';
            showNotification(_msg, 'error');
            try { _nameEl.focus(); } catch (e) {}
            return false;
        }
        showNotification('Saving context to registry...', 'info', 5000);
        const response = await fetch('/domain/save-to-uc', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({}),
            credentials: 'same-origin'
        });
        const data = await response.json();
        if (data.success) {
            if (typeof clearRegistryDirty === 'function') clearRegistryDirty();
            clearAllDomainDirty();
            showNotification(data.message || 'Context saved successfully!', 'success');
            enableMenusAfterSave();
            await refreshNavbarIndicators();
            loadDomainName();
            if (opts.afterSave) {
                showDomainLoading('Opening context…');
                window.location.href = opts.afterSave;
            }
            return true;
        } else {
            if (opts.afterSave) hideDomainLoading();
            showNotification('Error: ' + data.message, 'error');
            return false;
        }
    } catch (error) {
        if (opts.afterSave) hideDomainLoading();
        showNotification('Error: ' + error.message, 'error');
        return false;
    }
}

// ==========================================
// Context close (release edit lock + return home)
// ==========================================

/**
 * Close the currently open domain.
 *
 * Single-editor concurrency is release-based: the domain stays locked for
 * every other user until the holder closes it here (or an admin takes
 * over). Closing asks whether to save first, then releases the edit lock,
 * resets the session and returns to the Home page.
 */
function canSaveBeforeClose() {
    if (window.OB && typeof window.OB.canEditOntology === 'function') {
        return window.OB.canEditOntology();
    }
    return isSwitchSaveAllowed() && window.editLockMode !== 'view';
}

async function closeCurrentDomain(options = {}) {
    const { navigate = false } = options;
    let loaded;
    try {
        loaded = await hasLoadedDomain();
    } catch (error) {
        showNotification('Could not determine whether a context is open.', 'error');
        return false;
    }
    if (!loaded) return true;

    const allowSave = canSaveBeforeClose();
    const choice = await showCloseDomainDialog({ allowSave });
    if (!choice || choice === 'cancel') return false;

    if (choice === 'save' && allowSave) {
        await saveDomainInfoBeforeSave();
        const saved = await doDomainSave({ afterSave: null });
        if (!saved) return false;
    }

    return closeDomainSession({ navigate });
}

async function domainClose() {
    await closeCurrentDomain({ navigate: true });
}

/**
 * Top-bar "Open": show the shared Contexts / My tasks popup on the current page
 * (no redirect). No save/discard prompt and no edit-lock release; the loaded
 * context stays in the session.
 */
async function domainOpen() {
    try {
        await window.openRegistryModal('domains');
    } catch (error) {
        showNotification('Could not open contexts: ' + error.message, 'error');
    }
}

/**
 * Release the edit lock, reset the session and optionally navigate to Home.
 */
async function closeDomainSession(options = {}) {
    const { navigate = true } = options;
    showDomainLoading('Closing context...');
    try {
        const response = await fetch('/domain/close', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            credentials: 'same-origin'
        });
        const data = await response.json();
        if (!response.ok || data.success === false) {
            throw new Error(data.message || 'Could not close context');
        }
        invalidateDomainCaches();
        clearRememberedDomainInfo();
        if (navigate) {
            // Land on Home with the Contexts popup open (no My tasks tab) so
            // the user can pick the next context right away.
            window.location.href = '/?section=domains&from=close';
        } else {
            applyDomainInfo({});
            hideDomainLoading();
        }
        return true;
    } catch (error) {
        hideDomainLoading();
        showNotification('Failed to close context: ' + error.message, 'error');
        return false;
    }
}

/**
 * Ask the user whether to save before closing.
 * Resolves to 'save' | 'discard' | 'cancel'.
 */
function showCloseDomainDialog(options = {}) {
    const { allowSave = true } = options;
    return new Promise((resolve) => {
        const existing = document.getElementById('domainCloseModal');
        if (existing) existing.remove();

        const closeHint = allowSave
            ? 'Do you want to save your changes before closing?'
            : 'This context is open in read-only mode and cannot be saved from this session.';
        const saveAction = allowSave ? `<button type="button" class="btn btn-primary" id="closeSaveBtn">
                   <i class="bi bi-cloud-upload"></i> Save &amp; Close
               </button>`
            : '';
        const modalHtml = `
            <div class="modal fade" id="domainCloseModal" tabindex="-1">
                <div class="modal-dialog modal-dialog-centered">
                    <div class="modal-content">
                        <div class="modal-header">
                            <h5 class="modal-title"><i class="bi bi-x-circle me-2"></i>Close Context</h5>
                            <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                        </div>
                        <div class="modal-body">
                            <p class="mb-2">Closing releases the edit lock so another user can edit this domain.</p>
                            <p class="text-muted mb-0">${closeHint}</p>
                        </div>
                        <div class="modal-footer">
                            <button type="button" class="btn btn-secondary" id="closeCancelBtn">Cancel</button>
                            <button type="button" class="btn btn-outline-danger" id="closeDiscardBtn">
                                <i class="bi bi-x-lg"></i> Close without saving
                            </button>
                            ${saveAction}
                        </div>
                    </div>
                </div>
            </div>
        `;
        document.body.insertAdjacentHTML('beforeend', modalHtml);
        const modalEl = document.getElementById('domainCloseModal');
        const modal = bootstrap.Modal.getOrCreateInstance(modalEl);

        let outcome = 'cancel';
        const finish = (choice) => { outcome = choice; modal.hide(); };

        document.getElementById('closeCancelBtn').addEventListener('click', () => finish('cancel'));
        document.getElementById('closeDiscardBtn').addEventListener('click', () => finish('discard'));
        const saveBtn = document.getElementById('closeSaveBtn');
        if (saveBtn) {
            saveBtn.addEventListener('click', () => finish('save'));
        }

        modalEl.addEventListener('hidden.bs.modal', () => {
            modalEl.remove();
            resolve(outcome);
        });

        modal.show();
    });
}

// ==========================================
// Context switch (reload current / load another version)
// ==========================================

/**
 * Create a new version from the current domain state.
 *
 * This global action is shared by the workspace map Switch strip and
 * Context → Versions. Branching remains available for read-only or incomplete
 * domain versions.
 */
async function createNewDomainVersion(options = {}) {
    const confirmed = await showConfirmDialog({
        title: 'Create New Version',
        message: 'This will copy the current version and increment the version number. Continue?',
        confirmText: 'Create Version',
        confirmClass: 'btn-primary',
        icon: 'plus-circle'
    });
    if (!confirmed) return;

    if (typeof options.closeSourceModal === 'function') {
        options.closeSourceModal();
    }
    showDomainLoading('Creating and loading new version…');

    try {
        showNotification('Creating new version…', 'info', 2000);

        const response = await fetch('/domain/create-version', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            credentials: 'same-origin'
        });
        const data = await response.json();

        if (data.success) {
            showNotification('Version ' + data.new_version + ' created!', 'success');
            if (typeof invalidateDomainCaches === 'function') invalidateDomainCaches();
            window.location.reload();
        } else {
            hideDomainLoading();
            if (typeof options.restoreSourceModal === 'function') {
                options.restoreSourceModal();
            }
            showNotification('Error: ' + data.message, 'error');
        }
    } catch (err) {
        hideDomainLoading();
        if (typeof options.restoreSourceModal === 'function') {
            options.restoreSourceModal();
        }
        showNotification('Error: ' + err.message, 'error');
    }
}

/**
 * Switch the open domain to another version — or reload the current one.
 *
 * Switch Version lives inside the workspace map modal (opened from the L2
 * context name). ``domainSwitch`` remains the programmatic entry point used by
 * ``data-navbar-action`` and Domain → Versions.
 */
async function domainSwitch() {
    openWorkspaceMap();
}

/**
 * True when the loaded domain version allows persisting design edits (DRAFT).
 * Mirrors ``window.OB.canEditOntology`` / ``version-check.js`` signals without
 * requiring the permissions module.
 */
function isSwitchSaveAllowed() {
    if (window.isActiveVersion === false) return false;
    if (window.versionStatus && window.versionStatus !== 'DRAFT') return false;
    return true;
}

/**
 * Hide the workspace map modal if it is open.
 */
function hideWorkspaceMapModal() {
    const modalEl = document.getElementById('workspaceMapModal');
    if (!modalEl || typeof bootstrap === 'undefined' || !bootstrap.Modal) return;
    const instance = bootstrap.Modal.getInstance(modalEl);
    if (instance) instance.hide();
}

/**
 * Bind Switch / New Version actions once on the workspace map controls.
 */
function bindWorkspaceMapVersionActions() {
    const createBtn = document.getElementById('btnCreateVersionFromSwitch');
    const confirmBtn = document.getElementById('btnConfirmSwitch');
    if (!createBtn || !confirmBtn) return;
    if (createBtn.dataset.bound === 'true') return;
    createBtn.dataset.bound = 'true';
    confirmBtn.dataset.bound = 'true';

    createBtn.addEventListener('click', () => createNewDomainVersion({
        closeSourceModal: () => hideWorkspaceMapModal(),
        restoreSourceModal: () => openWorkspaceMap()
    }));

    confirmBtn.addEventListener('click', async () => {
        const select = document.getElementById('switchVersionSelect');
        const version = select && select.value;
        if (!version) {
            showNotification('Please select a version', 'warning');
            return;
        }

        let info;
        try {
            const resp = await fetch('/domain/info', { credentials: 'same-origin' });
            info = await resp.json();
        } catch (e) {
            showNotification('Could not read the current context', 'error');
            return;
        }

        const domainSlug = (info && info.domain_folder) || '';
        if (!domainSlug) {
            showNotification(
                'Save the context to the registry first before switching versions',
                'warning'
            );
            return;
        }

        const saveCheckbox = document.getElementById('switchSaveFirst');
        const saveFirst = saveCheckbox && saveCheckbox.checked && !saveCheckbox.disabled
            && isSwitchSaveAllowed();
        hideWorkspaceMapModal();

        if (saveFirst) {
            if (typeof saveDomainInfoBeforeSave === 'function') await saveDomainInfoBeforeSave();
            const ok = await doDomainSave({ afterSave: null });
            if (!ok) return;
        }

        await doDomainLoad(domainSlug, version);
    });
}

/**
 * Refresh the Switch Version strip when the workspace map opens.
 */
async function initWorkspaceMapVersions() {
    const select = document.getElementById('switchVersionSelect');
    const confirmBtn = document.getElementById('btnConfirmSwitch');
    if (!select) return;

    select.disabled = true;
    select.innerHTML = '<option value="">Loading versions…</option>';
    if (confirmBtn) confirmBtn.disabled = true;

    configureSwitchSaveOption();

    let currentVersion = '';
    try {
        const resp = await fetch('/domain/info', { credentials: 'same-origin' });
        const info = await resp.json();
        currentVersion = String(
            (info && info.info && info.info.version) || (info && info.version) || ''
        );
        const domainSlug = (info && info.domain_folder) || '';
        if (!domainSlug) {
            select.innerHTML = '<option value="">Save context to list versions</option>';
            return;
        }
    } catch (e) {
        select.innerHTML = '<option value="">Could not read context</option>';
        return;
    }

    await populateSwitchVersions(currentVersion);
}

/**
 * Enable or disable the "save before switching" option based on lifecycle
 * status. Non-DRAFT versions are read-only — switching is navigation only.
 */
function configureSwitchSaveOption() {
    const saveCheckbox = document.getElementById('switchSaveFirst');
    const saveHint = document.getElementById('switchSaveFirstHint');
    if (!saveCheckbox) return;

    const editable = isSwitchSaveAllowed();
    if (editable) {
        saveCheckbox.checked = true;
        saveCheckbox.disabled = false;
        return;
    }

    saveCheckbox.checked = false;
    saveCheckbox.disabled = true;
    if (saveHint) {
        saveHint.classList.remove('text-warning-emphasis');
        saveHint.classList.add('text-muted');
        saveHint.innerHTML =
            '<i class="bi bi-lock me-1"></i>This version is read-only; switching will not save changes.';
    }
}

/**
 * Fill the Switch popup version dropdown from ``/domain/versions-list``.
 * The currently loaded version is flagged and pre-selected.
 */
async function populateSwitchVersions(currentVersion) {
    const select = document.getElementById('switchVersionSelect');
    const confirmBtn = document.getElementById('btnConfirmSwitch');
    try {
        const resp = await fetch('/domain/versions-list', { credentials: 'same-origin' });
        const data = await resp.json();

        if (!data.success || !data.versions || data.versions.length === 0) {
            select.innerHTML = '<option value="">No versions found</option>';
            return;
        }

        select.innerHTML = '';
        data.versions.forEach((v) => {
            const ver = String(v.version);
            const isCurrent = v.is_current || ver === String(currentVersion);
            const label = `v${ver} — ${statusLabel(v.status)}` + (isCurrent ? ' (current — reload)' : '');
            const opt = document.createElement('option');
            opt.value = ver;
            opt.textContent = label;
            if (isCurrent) opt.selected = true;
            select.appendChild(opt);
        });
        select.disabled = false;
        confirmBtn.disabled = false;
    } catch (e) {
        select.innerHTML = '<option value="">Error loading versions</option>';
    }
}

/**
 * Load domain from Unity Catalog Volume
 */
async function domainLoad() {
    // Check if warehouse is selected first
    try {
        const configResponse = await fetch('/settings/current', { credentials: 'same-origin' });
        const configData = await configResponse.json();
        
        if (!configData.warehouse_id) {
            showWarehouseRequiredDialog();
            return;
        }
    } catch (error) {
        console.error('Error checking warehouse:', error);
    }
    
    showDomainLoadDialog();
}

/**
 * Show dialog asking user to select a SQL Warehouse first
 */
function showWarehouseRequiredDialog() {
    const modalHtml = `
        <div class="modal fade" id="warehouseRequiredModal" tabindex="-1">
            <div class="modal-dialog">
                <div class="modal-content">
                    <div class="modal-header bg-warning">
                        <h5 class="modal-title"><i class="bi bi-exclamation-triangle"></i> SQL Warehouse Required</h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <p>To load a domain from Unity Catalog, you need to select a SQL Warehouse first.</p>
                        <p class="text-muted mb-0">Go to <strong>Settings</strong> to select an available SQL Warehouse.</p>
                    </div>
                    <div class="modal-footer">
                        <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Close</button>
                        <a href="/settings" class="btn btn-primary">
                            <i class="bi bi-gear"></i> Go to Settings
                        </a>
                    </div>
                </div>
            </div>
        </div>
    `;
    
    // Remove existing modal if present
    const existingModal = document.getElementById('warehouseRequiredModal');
    if (existingModal) {
        existingModal.remove();
    }
    
    // Add modal to document
    document.body.insertAdjacentHTML('beforeend', modalHtml);
    
    // Show the modal
    const modal = new bootstrap.Modal(document.getElementById('warehouseRequiredModal'));
    modal.show();
}


/**
 * Show dialog to pick a domain and version from the registry.
 */
function showDomainLoadDialog() {
    const modalHtml = `
        <div class="modal fade" id="domainLoadModal" tabindex="-1">
            <div class="modal-dialog">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title"><i class="bi bi-cloud-download"></i> Load Context from Registry</h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <div id="loadRegistryInfo" class="mb-3">
                            <span class="spinner-border spinner-border-sm me-1"></span> Checking registry...
                        </div>
                        <div class="mb-3">
                            <label class="form-label">Context</label>
                            <select class="form-select" id="loadDomainSelect" disabled>
                                <option value="">Loading domains...</option>
                            </select>
                        </div>
                        <div class="mb-3">
                            <label class="form-label">Version</label>
                            <select class="form-select" id="loadVersionSelect" disabled>
                                <option value="">Select domain first</option>
                            </select>
                        </div>
                    </div>
                    <div class="modal-footer">
                        <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancel</button>
                        <button type="button" class="btn btn-success" id="btnConfirmLoad" disabled>
                            <i class="bi bi-cloud-download"></i> Load
                        </button>
                    </div>
                </div>
            </div>
        </div>
    `;

    const existingModal = document.getElementById('domainLoadModal');
    if (existingModal) existingModal.remove();
    document.body.insertAdjacentHTML('beforeend', modalHtml);
    const modal = new bootstrap.Modal(document.getElementById('domainLoadModal'));
    modal.show();

    loadDomainsFromRegistry();

    document.getElementById('btnConfirmLoad').addEventListener('click', async () => {
        const domainSlug = document.getElementById('loadDomainSelect').value;
        const version = document.getElementById('loadVersionSelect').value;
        if (!domainSlug || !version) {
            showNotification('Please select a context and version', 'warning');
            return;
        }
        modal.hide();
        await doDomainLoad(domainSlug, version);
    });
}

async function loadDomainsFromRegistry() {
    const infoDiv = document.getElementById('loadRegistryInfo');
    const domainSelect = document.getElementById('loadDomainSelect');
    const versionSelect = document.getElementById('loadVersionSelect');
    try {
        const regResp = await fetch('/settings/registry', { credentials: 'same-origin' });
        const reg = await regResp.json();
        if (!reg.configured) {
            infoDiv.innerHTML = '<div class="alert alert-warning small mb-0"><i class="bi bi-exclamation-triangle me-1"></i> Registry not configured. <a href="/settings">Go to Settings</a></div>';
            return;
        }
        infoDiv.innerHTML = '<div class="alert alert-success small mb-0"><i class="bi bi-check-circle-fill text-success me-1"></i> Registry</div>';

        domainSelect.innerHTML = '<option value="">Loading contexts...</option>';
        const domainListResp = await fetch('/domain/list-projects', { credentials: 'same-origin' });
        const domainListData = await domainListResp.json();

        domainSelect.innerHTML = '<option value="">Select context...</option>';
        domainSelect.disabled = false;

        const _domainList = domainListData.domains || domainListData.projects || [];
        if (domainListData.success && _domainList.length > 0) {
            _domainList.forEach(d => {
                domainSelect.innerHTML += `<option value="${d}">${d}</option>`;
            });
        } else {
            domainSelect.innerHTML = '<option value="">No contexts found</option>';
        }

        domainSelect.onchange = () => loadVersionsForDomainFromRegistry(domainSelect.value);
    } catch (e) {
        infoDiv.innerHTML = '<div class="alert alert-danger small mb-0">Error loading registry</div>';
    }
}

async function loadVersionsForDomainFromRegistry(domainName) {
    const versionSelect = document.getElementById('loadVersionSelect');
    document.getElementById('btnConfirmLoad').disabled = true;

    if (!domainName) {
        versionSelect.disabled = true;
        versionSelect.innerHTML = '<option value="">Select context first</option>';
        return;
    }

    try {
        versionSelect.innerHTML = '<option value="">Loading versions...</option>';
        const resp = await fetch(`/domain/list-versions?domain_name=${encodeURIComponent(domainName)}`, { credentials: 'same-origin' });
        const data = await resp.json();

        versionSelect.innerHTML = '<option value="">Select version...</option>';
        versionSelect.disabled = false;

        if (data.success && data.versions && data.versions.length > 0) {
            const statuses = data.version_status || {};
            const sorted = data.versions.sort((a, b) => b.localeCompare(a, undefined, { numeric: true }));
            versionSelect.innerHTML = '';
            sorted.forEach((ver) => {
                const label = `v${ver} — ${statusLabel(statuses[ver])}`;
                versionSelect.innerHTML += `<option value="${ver}">${label}</option>`;
            });
            versionSelect.value = sorted[0];
            document.getElementById('btnConfirmLoad').disabled = false;
        } else {
            versionSelect.innerHTML = '<option value="">No versions found</option>';
        }

        versionSelect.onchange = () => {
            document.getElementById('btnConfirmLoad').disabled = !versionSelect.value;
        };
    } catch (e) {
        versionSelect.innerHTML = '<option value="">Error loading versions</option>';
    }
}

function statusLabel(status) {
    switch ((status || 'DRAFT').toUpperCase()) {
        case 'PUBLISHED': return 'Published';
        case 'IN-REVIEW': return 'In Review';
        default: return 'Draft';
    }
}

async function doDomainLoad(domainSlug, version) {
    showDomainLoading(`Loading ${domainSlug}...`);
    try {
        const response = await fetch('/domain/load-from-uc', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ domain: domainSlug, version }),
            credentials: 'same-origin'
        });
        const data = await response.json();
        if (data.success) {
            showNotification(data.message || 'Context loaded successfully!', 'success');
            // Session already points at the new domain. Remember the payload so
            // the next page paints Save/Close immediately; keep the overlay
            // until restore/applyDomainInfo runs.
            invalidateDomainCaches();
            rememberLoadedDomainOrClear(data);
            showDomainLoading(`Loading ${domainSlug}...`);
            reloadOrNavigateToDomainHome();
        } else {
            hideDomainLoading();
            showNotification('Error: ' + data.message, 'error');
        }
    } catch (error) {
        hideDomainLoading();
        showNotification('Error: ' + error.message, 'error');
    }
}

/**
 * Show version selection dialog
 */
function showVersionSelectionDialog(versions, importedDomain, onSelect) {
    // Create modal if it doesn't exist
    let modal = document.getElementById('versionSelectModal');
    if (!modal) {
        modal = document.createElement('div');
        modal.id = 'versionSelectModal';
        modal.className = 'modal fade';
        modal.tabIndex = -1;
        modal.innerHTML = `
            <div class="modal-dialog modal-dialog-centered">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title"><i class="bi bi-clock-history me-2"></i>Select Version</h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        <p class="text-muted mb-3">This domain contains multiple versions. Select the version to load:</p>
                        <div id="versionSelectList" class="list-group"></div>
                    </div>
                    <div class="modal-footer">
                        <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancel</button>
                    </div>
                </div>
            </div>
        `;
        document.body.appendChild(modal);
    }
    
    // Populate version list
    const listEl = document.getElementById('versionSelectList');
    listEl.innerHTML = '';
    
    versions.forEach((version, index) => {
        const versionData = importedDomain.versions[version];
        const classCount = versionData.ontology?.classes?.length || 0;
        const propCount = versionData.ontology?.properties?.length || 0;
        const mappingCount = versionData.assignment?.entities?.length || 0;
        
        const item = document.createElement('a');
        item.href = '#';
        item.className = 'list-group-item list-group-item-action d-flex justify-content-between align-items-center';
        if (index === 0) item.classList.add('active');
        
        item.innerHTML = `
            <div>
                <strong>Version ${version}</strong>
                <small class="text-muted d-block">${classCount} entities, ${propCount} relationships, ${mappingCount} assignments</small>
            </div>
            <i class="bi bi-chevron-right"></i>
        `;
        
        item.onclick = (e) => {
            e.preventDefault();
            bootstrap.Modal.getInstance(modal).hide();
            onSelect(version);
        };
        
        listEl.appendChild(item);
    });
    
    // Show modal
    const bsModal = new bootstrap.Modal(modal);
    bsModal.show();
}

/**
 * Import domain export with a specific version
 */
async function importDomainWithVersion(importedDomain, version) {
    showDomainLoading(`Loading version ${version}...`);
    try {
        const response = await fetch('/domain/import', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ domain: importedDomain, version: version }),
            credentials: 'same-origin'
        });
        
        const data = await response.json();
        handleImportResponse(data);
    } catch (error) {
        hideDomainLoading();
        console.error('Error importing context:', error);
        showNotification('Failed to import context: ' + error.message, 'error');
    }
}

/**
 * Import domain export directly (legacy format)
 */
async function importDomainDirect(importedDomain) {
    showDomainLoading('Loading context...');
    try {
        const response = await fetch('/domain/import', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ domain: importedDomain }),
            credentials: 'same-origin'
        });
        
        const data = await response.json();
        handleImportResponse(data);
    } catch (error) {
        hideDomainLoading();
        console.error('Error importing context:', error);
        showNotification('Failed to import context: ' + error.message, 'error');
    }
}

/**
 * Handle import response
 */
function handleImportResponse(data) {
    if (data.success) {
        let msg = 'Context loaded';
        if (data.version) msg += ` (v${data.version})`;
        msg += '! ' + data.stats.entities + ' entities, ' + 
               data.stats.relationships + ' relationships, ' + 
               data.stats.mappings + ' assignments';
        if (data.generated) {
            const genParts = [];
            if (data.generated.owl) genParts.push('OWL');
            if (data.generated.r2rml) genParts.push('R2RML');
            if (genParts.length > 0) {
                msg += ' (' + genParts.join(' & ') + ' generated)';
            }
        }
        showNotification(msg, 'success');
        invalidateDomainCaches();
        rememberLoadedDomainOrClear(data);
        showDomainLoading('Opening context…');
        navigateToDomainGeneral();
    } else {
        hideDomainLoading();
        showNotification('Error loading context: ' + data.message, 'error');
    }
}

// Expose domain actions globally
window.domainNew = domainNew;
window.domainSave = domainSave;
window.domainClose = domainClose;
window.domainOpen = domainOpen;
window.domainSwitch = domainSwitch;
window.createNewDomainVersion = createNewDomainVersion;
window.domainLoad = domainLoad;
window.showDomainSaveDialog = showDomainSaveDialog;
window.showDomainLoadDialog = showDomainLoadDialog;
window.doDomainSave = doDomainSave;
window.doDomainLoad = doDomainLoad;
window.navigateToDomainHome = navigateToDomainHome;
window.navigateToDomainGeneral = navigateToDomainGeneral;
window.checkDomainSavedStatus = loadDomainName;
window.enableMenusAfterSave = enableMenusAfterSave;
window.updateMenusForDomainStatus = updateMenusForDomainStatus;
window.showDomainLoading = showDomainLoading;
window.hideDomainLoading = hideDomainLoading;
window.rememberLoadedDomainOrClear = rememberLoadedDomainOrClear;
window.rememberDomainInfo = rememberDomainInfo;
window.clearRememberedDomainInfo = clearRememberedDomainInfo;
