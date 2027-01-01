/**
 * OntoBricks - ontology-init.js
 * Ontology page initialization - extracted from ontology.html per code_instructions.txt
 */

// =====================================================
// ONTOLOGY PAGE - Sidebar Navigation & Initialization
// =====================================================

// Enable full-width layout for this page
document.body.classList.add('full-width-layout');

var _MAP_RETRY_MAX = 20;
var _MAP_RETRY_INTERVAL = 100;

function _tryInitMap(retries) {
    if (retries === undefined) retries = 0;
    var container = document.getElementById('ontology-map-container');
    var isVisible = container && container.offsetParent !== null;

    if (isVisible && OntologyState.loaded) {
        if (typeof initOntologyMap === 'function') initOntologyMap();
    } else if (retries < _MAP_RETRY_MAX) {
        setTimeout(function () { _tryInitMap(retries + 1); }, _MAP_RETRY_INTERVAL);
    } else {
        console.warn('Ontology Studio: Force initializing after timeout');
        if (typeof initOntologyMap === 'function') initOntologyMap();
    }
}

function getActiveSemanticTab() {
    const relPane = document.getElementById('semantic-pane-relationships');
    return (relPane && relPane.classList.contains('active')) ? 'relationships' : 'entities';
}

function _syncSemanticHeaderActions(tabName) {
    const actions = document.getElementById('semanticEntitiesActions');
    if (actions) {
        actions.classList.toggle('d-none', tabName !== 'entities');
    }
}

function activateSemanticTab(tabName) {
    const target = (tabName === 'relationships') ? 'relationships' : 'entities';
    const btnId = target === 'relationships' ? 'semantic-relationships-tab' : 'semantic-entities-tab';
    const btn = document.getElementById(btnId);
    if (btn) {
        if (typeof bootstrap !== 'undefined' && bootstrap.Tab) {
            bootstrap.Tab.getOrCreateInstance(btn).show();
        } else {
            btn.click();
        }
    }
    _syncSemanticHeaderActions(target);
    if (target === 'entities' && typeof updateClassesList === 'function') {
        updateClassesList();
    } else if (target === 'relationships' && typeof updatePropertiesList === 'function') {
        updatePropertiesList();
    }
}

function semanticAddForActiveTab() {
    if (getActiveSemanticTab() === 'relationships') {
        if (typeof openRelationshipPanel === 'function') openRelationshipPanel();
    } else {
        if (typeof openEntityPanel === 'function') openEntityPanel();
    }
}

function _initSectionByName(section) {
    // Legacy bookmarks used section=design for Business Views; Studio owns views now.
    if (section === 'design') section = 'map';
    if (section === 'entities' || section === 'relationships') section = 'semantic';

    if (section === 'wizard' && typeof initOntologyWizard === 'function') {
        initOntologyWizard();
    } else if (section === 'map') {
        if (typeof showOntologyMapLoading === 'function') {
            showOntologyMapLoading(true);
        }
        setTimeout(function () { _tryInitMap(0); }, 50);
    } else if (section === 'semantic') {
        _syncSemanticHeaderActions(getActiveSemanticTab());
        if (typeof updateClassesList === 'function') updateClassesList();
        if (typeof updatePropertiesList === 'function') updatePropertiesList();
    } else if (section === 'if-then' && typeof BusinessRulesModule !== 'undefined') {
        BusinessRulesModule.init();
    } else if (section === 'dataquality' && typeof DataQualityModule !== 'undefined') {
        DataQualityModule.init();
    } else if (section === 'designchecks' && typeof DesignChecksModule !== 'undefined') {
        DesignChecksModule.init();
    } else if (section === 'evolve' && typeof EvolveModule !== 'undefined') {
        EvolveModule.init();
    } else if (section === 'axioms' && typeof AxiomsModule !== 'undefined') {
        AxiomsModule.init();
    } else if (section === 'codelists' && typeof CodeListsModule !== 'undefined') {
        CodeListsModule.init();
    }
}

// Configure sidebar navigation
window.SIDEBAR_NAV_MANUAL_INIT = true;
document.addEventListener('DOMContentLoaded', function() {
    const urlParams = new URLSearchParams(window.location.search);
    let initialSection = urlParams.get('section');
    let initialSemanticTab = urlParams.get('tab');
    if (initialSection === 'design') initialSection = 'map';
    if (initialSection === 'entities') {
        initialSection = 'semantic';
        initialSemanticTab = 'entities';
    } else if (initialSection === 'relationships') {
        initialSection = 'semantic';
        initialSemanticTab = 'relationships';
    }

    // Wire Semantic sub-tabs (Entities / Relationships)
    const semanticTabButtons = document.querySelectorAll('#semanticTabs button[data-bs-toggle="tab"]');
    semanticTabButtons.forEach(function(btn) {
        btn.addEventListener('shown.bs.tab', function(event) {
            const tabName = event.target.id === 'semantic-relationships-tab' ? 'relationships' : 'entities';
            _syncSemanticHeaderActions(tabName);
            if (tabName === 'entities' && typeof updateClassesList === 'function') {
                updateClassesList();
            } else if (tabName === 'relationships' && typeof updatePropertiesList === 'function') {
                updatePropertiesList();
            }
        });
    });

    SidebarNav.init({
        onBeforeSectionChange: async function(section) {
            if (typeof checkDirtyBeforeSwitch === 'function') {
                await checkDirtyBeforeSwitch();
            }
            const currentSection = SidebarNav.getActiveSection();
            if (currentSection === 'map' && typeof autoSaveToRegistry === 'function') {
                await autoSaveToRegistry();
            }
            return true;
        },
        onSectionChange: function(section) {
            _initSectionByName(section);
            // Re-assert the discuss button: some sections (re)render their
            // header on init, which can drop the injected button. The helper
            // is idempotent, so repeated passes never duplicate it.
            injectOntologyDiscussButtons();
            setTimeout(injectOntologyDiscussButtons, 250);
            setTimeout(injectOntologyDiscussButtons, 700);
        }
    });
    
    initializeDefaultSection();
    injectOntologyDiscussButtons();

    if (initialSection) {
        const link = document.querySelector(`[data-section="${initialSection}"]`);
        if (link) {
            setTimeout(() => {
                link.click();
                if (initialSection === 'semantic' && initialSemanticTab) {
                    activateSemanticTab(initialSemanticTab);
                }
            }, 200);
        }
    }

    const selectItem = urlParams.get('select');
    if (selectItem) {
        const waitForReady = (retries = 0) => {
            if (!OntologyState.loaded && retries < 40) {
                setTimeout(() => waitForReady(retries + 1), 150);
                return;
            }
            if (initialSection === 'semantic') {
                const targetTab = initialSemanticTab === 'relationships' ? 'relationships' : 'entities';
                activateSemanticTab(targetTab);
                if (targetTab === 'entities' && typeof editClassByName === 'function') {
                    editClassByName(selectItem);
                } else if (targetTab === 'relationships' && typeof editPropertyByName === 'function') {
                    editPropertyByName(selectItem);
                }
            }
        };
        setTimeout(() => waitForReady(0), 400);
    }
});

/**
 * Add a "Discuss" button to every ontology section header (except Import)
 * so the ontology discussion can be opened from anywhere. The Studio
 * section already carries its own toolbar button, so it is skipped.
 */
function injectOntologyDiscussButtons() {
    const headers = document.querySelectorAll('.sidebar-content .section-header');
    headers.forEach(function (header) {
        if (header.closest('#import-section')) return;
        if (header.querySelector('.onto-discuss-btn') ||
            header.querySelector('#mapDiscuss')) return;

        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'btn btn-sm btn-outline-primary onto-discuss-btn';
        btn.title = 'Open the ontology discussion';
        btn.innerHTML = '<i class="bi bi-chat-dots"></i>';
        btn.addEventListener('click', function () {
            if (typeof openOntologyDiscussion === 'function') openOntologyDiscussion();
        });

        // Consistent placement across every section: push the title left
        // with me-auto and append the discuss button as the last (rightmost)
        // element, after any existing actions group.
        const first = header.firstElementChild;
        if (first) {
            first.classList.add('me-auto');
            btn.classList.add('ms-2');
        }
        header.appendChild(btn);
    });
}

/**
 * Initialize the default active section after ensuring data is loaded.
 */
async function initializeDefaultSection() {
    if (typeof window.waitForOntologyLoaded === 'function') {
        await window.waitForOntologyLoaded();
    }
    
    const activeSection = SidebarNav.getActiveSection();

    if (activeSection === 'wizard') {
        setTimeout(function () { _initSectionByName(activeSection); }, 150);
    } else {
        _initSectionByName(activeSection);
    }
}
