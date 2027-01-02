/**
 * OntoBricks — semantic-init.js
 * Initializes the Semantic workspace sidebar and its sections (Home, SKOS import, Entity usage, Code lists).
 */
window.SIDEBAR_NAV_MANUAL_INIT = true;

(function () {
    function initSection(section) {
        if (section === 'codelists' && typeof CodeListsModule !== 'undefined') {
            CodeListsModule.init();
        }
        if (section === 'import' && typeof SkosImportPage !== 'undefined') {
            SkosImportPage.init();
        }
        if (section === 'entities') SemanticEntities.init();
    }

    document.addEventListener('DOMContentLoaded', function () {
        const params = new URLSearchParams(window.location.search);
        const initialSection = params.get('section') || 'home';

        if (typeof SidebarNav !== 'undefined' && typeof SidebarNav.init === 'function') {
            SidebarNav.init({
                defaultSection: 'home',
                onSectionChange: function (section) {
                    initSection(section);
                },
            });
        }

        if (initialSection && initialSection !== 'home') {
            const link = document.querySelector(`[data-section="${initialSection}"]`);
            if (link) {
                link.click();
            } else {
                initSection(initialSection);
            }
        }
    });
})();
