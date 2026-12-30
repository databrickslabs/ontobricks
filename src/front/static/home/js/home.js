/**
 * OntoBricks - home.js
 *
 * Home page = Registry landing:
 *   - Two launch tiles open the shared Contexts / My tasks popup
 *     (``#homeRegistryModal``, see global/js/registry-modal.js) on the matching
 *     section.
 *   - The Bridges canvas (``#homeBridges``) sits under the tiles, not in the
 *     popup; it is loaded and rendered by registry.js.
 *   - Section state mirrored to ``?section=domains|tasks``.
 *   - ``?from=close`` (after closing a context) opens the Contexts popup with
 *     the My tasks switcher hidden; it is restored when the popup closes.
 */
(function () {
    'use strict';

    const SECTIONS = ['domains', 'tasks'];
    const DEFAULT_SECTION = 'domains';

    document.addEventListener('DOMContentLoaded', init);

    function init() {
        const tiles = document.getElementById('homeTabs');
        const modalEl = document.getElementById('homeRegistryModal');
        if (!tiles || !modalEl || typeof window.openRegistryModal !== 'function') return;

        bindHelpResource();

        tiles.querySelectorAll('[data-home-section]').forEach((btn) => {
            btn.addEventListener('click', () => openSection(btn.dataset.homeSection));
        });

        modalEl.addEventListener('hidden.bs.modal', () => {
            clearSectionFromUrl();
            setContextsOnly(false);
        });

        document.addEventListener('registryModalSectionChanged', (e) => {
            const section = e.detail?.section || null;
            syncTileActive(section);
            if (section) writeSectionToUrl(section);
        });

        const params = new URLSearchParams(window.location.search);
        if (params.get('from') === 'close') {
            // Arrived after closing a context: offer the Contexts picker only.
            setContextsOnly(true);
            openSection('domains');
            return;
        }
        const requested = params.get('section');
        if (SECTIONS.includes(requested)) {
            openSection(requested);
        }
    }

    /** Hide the Contexts / My tasks switcher (Contexts-only picker mode). */
    function setContextsOnly(on) {
        document.querySelectorAll('#homeRegistryModal .home-registry-switcher')
            .forEach((el) => el.classList.toggle('d-none', on));
    }

    function openSection(section) {
        if (!SECTIONS.includes(section)) section = DEFAULT_SECTION;
        window.openRegistryModal(section).catch((err) => {
            console.error('Could not open the registry popup:', err);
        });
    }

    function syncTileActive(section) {
        document.querySelectorAll('#homeTabs [data-home-section]').forEach((btn) => {
            const on = section && btn.dataset.homeSection === section;
            btn.classList.toggle('active', on);
            btn.setAttribute('aria-selected', on ? 'true' : 'false');
        });
    }

    /** Open the in-app Help Center from the Home resources strip. */
    function bindHelpResource() {
        const btn = document.getElementById('homeOpenHelp');
        if (!btn) return;
        btn.addEventListener('click', () => {
            if (window.HelpCenter && typeof window.HelpCenter.open === 'function') {
                window.HelpCenter.open('welcome');
                return;
            }
            document.getElementById('helpCenterToggle')?.click();
        });
    }

    function writeSectionToUrl(section) {
        const url = new URL(window.location.href);
        url.searchParams.set('section', section);
        window.history.replaceState({}, '', url.href);
    }

    function clearSectionFromUrl() {
        const url = new URL(window.location.href);
        url.searchParams.delete('section');
        url.searchParams.delete('from');
        window.history.replaceState({}, '', url.href);
    }
})();
