/**
 * OntoBricks - registry-modal.js
 *
 * The Contexts / My tasks popup (``#homeRegistryModal``), shared by Home and by
 * the top-bar Open action. The markup is one partial
 * (``partials/registry/_registry_modal.html``): Home renders it, other pages
 * fetch it once from ``GET /registry/modal`` and insert it in place.
 *
 * Global API:
 *   - ``openRegistryModal(section)``: show the popup on ``domains`` (Contexts)
 *     or ``tasks`` (My tasks). Returns a Promise resolving to the popup element.
 *
 * Section changes dispatch ``registryModalSectionChanged`` (detail: section,
 * null when closed). Home uses it for its tiles and URL. Workspace pages do not
 * get ``sidebarSectionChanged`` from here: their sidebar listeners would switch
 * sections.
 */
(function () {
    'use strict';

    const SECTIONS = ['domains', 'tasks'];
    const DEFAULT_SECTION = 'domains';
    const SECTION_TITLES = { domains: 'Contexts', tasks: 'My tasks' };
    const PANE_IDS = { domains: 'home-pane-domains', tasks: 'home-pane-tasks' };
    const MODAL_ID = 'homeRegistryModal';

    let modal = null;

    function modalElement() {
        return document.getElementById(MODAL_ID);
    }

    /** Bind the popup's own controls once per element. */
    function bindModal(modalEl) {
        if (modalEl.dataset.obBound === '1') return;
        modalEl.dataset.obBound = '1';
        modal = bootstrap.Modal.getOrCreateInstance(modalEl);

        modalEl.querySelectorAll('.home-registry-switcher [data-home-section]').forEach((btn) => {
            btn.addEventListener('click', () => showSection(btn.dataset.homeSection));
        });
        document.getElementById('btnHomeNewDomain')?.addEventListener('click', () => {
            if (typeof window.domainNew === 'function') window.domainNew();
        });
        modalEl.addEventListener('hidden.bs.modal', () => {
            document.dispatchEvent(new CustomEvent('registryModalSectionChanged', {
                detail: { section: null },
            }));
        });
    }

    /** Activate a pane, set the title and the switcher, and load its data. */
    function showSection(section, options = {}) {
        if (!SECTIONS.includes(section)) section = DEFAULT_SECTION;
        Object.keys(PANE_IDS).forEach((key) => {
            const pane = document.getElementById(PANE_IDS[key]);
            if (!pane) return;
            const on = key === section;
            pane.classList.toggle('show', on);
            pane.classList.toggle('active', on);
        });
        const title = document.getElementById('homeRegistryModalTitle');
        if (title) title.textContent = SECTION_TITLES[section];
        modalElement()?.querySelectorAll('.home-registry-switcher [data-home-section]').forEach((btn) => {
            const on = btn.dataset.homeSection === section;
            btn.classList.toggle('active', on);
            btn.setAttribute('aria-pressed', on ? 'true' : 'false');
        });
        document.dispatchEvent(new CustomEvent('registryModalSectionChanged', {
            detail: { section: section },
        }));
        if (section === 'domains' && typeof window.loadRegistryDomains === 'function') {
            // A freshly inserted popup has an empty list: force the first load.
            window.loadRegistryDomains(Boolean(options.forceList));
        }
        if (section === 'tasks' && typeof window.loadHomeTasks === 'function') {
            window.loadHomeTasks();
        }
    }

    /** Return the popup element, inserting the shared markup on first use. */
    async function ensureModal() {
        const existing = modalElement();
        if (existing) return existing;
        const resp = await fetch('/registry/modal', { credentials: 'same-origin' });
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        document.body.insertAdjacentHTML('beforeend', await resp.text());
        const inserted = modalElement();
        if (inserted && typeof window.initRegistryModal === 'function') {
            window.initRegistryModal();
        }
        return inserted;
    }

    window.openRegistryModal = async function (section) {
        const wasInserted = !modalElement();
        const modalEl = await ensureModal();
        if (!modalEl) throw new Error('Contexts popup is unavailable');
        bindModal(modalEl);
        showSection(section, { forceList: wasInserted });
        modal.show();
        return modalEl;
    };

    document.addEventListener('DOMContentLoaded', () => {
        const modalEl = modalElement();
        if (modalEl && typeof bootstrap !== 'undefined') bindModal(modalEl);
    });
})();
