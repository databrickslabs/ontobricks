import subprocess
import textwrap
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
HTML = ROOT / "src/front/templates/partials/domain/_domain_versions.html"
PAGE = ROOT / "src/front/templates/domain.html"
CSS = ROOT / "src/front/static/domain/css/domain-versions.css"
JS = ROOT / "src/front/static/domain/js/domain-versions.js"
REGISTRY_JS = ROOT / "src/front/static/registry/js/registry.js"
UTILS_JS = ROOT / "src/front/static/global/js/utils.js"


def _run_renderer_assertions(assertions: str, script: Path = JS) -> None:
    runner = """
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

class TestElement {
    constructor(tagName) {
        this.tagName = tagName.toUpperCase();
        this.children = [];
        this.parentElement = null;
        this.attributes = {};
        this.dataset = {};
        this.className = '';
        this.textContent = '';
        this.disabled = false;
        this.tabIndex = -1;
        this.title = '';
    }

    append(...children) {
        children.forEach((child) => this.appendChild(child));
    }

    prepend(child) {
        child.parentElement = this;
        this.children.unshift(child);
    }

    appendChild(child) {
        child.parentElement = this;
        this.children.push(child);
        return child;
    }

    setAttribute(name, value) {
        const text = String(value);
        this.attributes[name] = text;
        if (name === 'tabindex') this.tabIndex = Number(text);
        if (name === 'title') this.title = text;
    }
}

const document = {
    createElement: (tagName) => new TestElement(tagName),
    addEventListener: () => {},
    getElementById: () => null
};
const context = vm.createContext({document, window: {}, console});
// utils.js is a global script in the app: load its date/time formatter block first.
const utilsSrc = fs.readFileSync(process.argv[2], 'utf8');
vm.runInContext(
    utilsSrc.slice(utilsSrc.indexOf('// ========== DATE / TIME FORMATTING'),
                   utilsSrc.indexOf('// ========== STRING UTILITIES')),
    context
);
vm.runInContext(fs.readFileSync(process.argv[1], 'utf8'), context);

function allElements(root) {
    return [root].concat(root.children.flatMap(allElements));
}

""" + textwrap.dedent(assertions)
    result = subprocess.run(
        ["node", "-e", runner, str(script), str(UTILS_JS)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_versions_use_semantic_card_list_not_table():
    html = HTML.read_text(encoding="utf-8")
    assert 'id="versionsCardList"' in html
    assert 'role="list"' in html
    assert "<table" not in html
    assert "onclick=" not in html
    assert "style=" not in html


def test_versions_stylesheet_is_wired():
    assert "domain/css/domain-versions.css" in PAGE.read_text(encoding="utf-8")
    assert CSS.exists()


def test_card_css_owns_full_height_scroll_and_mobile_reset():
    css = CSS.read_text(encoding="utf-8")
    assert "#versionsCardList" in css
    assert "overflow-y: auto" in css
    mobile = css[css.index("@media (max-width: 768px)") :]
    assert "#versions-section .dm-versions-workspace" in mobile
    assert "#versionsCardList" in mobile
    assert "overflow: visible" in mobile
    assert "height: auto" in mobile


def test_versions_workspace_has_no_border():
    css = CSS.read_text(encoding="utf-8")
    workspace_rule = css.split(".dm-versions-workspace {")[1].split("}")[0]
    assert "border: none" in workspace_rule
    assert "background: transparent" in workspace_rule


def test_disabled_action_wrapper_has_visible_keyboard_focus():
    css = CSS.read_text(encoding="utf-8")
    assert ".dm-version-action-blocked:focus-visible" in css
    assert "var(--db-focus-ring)" in css


def test_js_renders_server_capabilities_and_new_endpoints():
    js = JS.read_text(encoding="utf-8")
    assert "version.transitions" in js
    assert "version.can_delete" in js
    assert "version.delete_control_visible" in js
    assert "/domain/set-version-status" in js
    assert "/domain/versions/" in js
    assert "deletes_domain" in js
    assert "Delete last version and context" in js
    assert "STATUS_MAP" in js
    assert "is_latest" not in js
    assert "status === 'DRAFT'" not in js


def test_renderer_keeps_malicious_values_as_text_and_dom_properties():
    _run_renderer_assertions(
        r"""
        const attack = '1"><img src=x onerror=alert(1)>';
        const domain = 'acme" data-owned="yes"><script>alert(2)</script>';
        const reason = 'blocked"><img src=x onerror=alert(3)>';
        const version = {
            version: attack,
            status: 'DRAFT',
            description: '<img src=x onerror=alert(4)>',
            author: '"><script>alert(5)</script>',
            last_update: '" onmouseover="alert(6)',
            last_build: '<svg onload=alert(7)>',
            is_current: false,
            is_active: false,
            transitions: [{
                enabled: false,
                blocked_reason: reason,
                target_status: 'IN-REVIEW" data-owned="yes',
                label: '<img src=x onerror=alert(8)>'
            }],
            delete_control_visible: true,
            can_delete: false,
            delete_block_reason: reason
        };
        const card = context.renderVersionCard(version, domain);
        const elements = allElements(card);
        assert.equal(elements.some((item) => ['IMG', 'SCRIPT', 'SVG'].includes(item.tagName)), false);
        assert.equal(elements.find((item) => item.tagName === 'H5').textContent, 'v' + attack);
        assert.equal(
            elements.find(
                (item) => item.className.includes('dm-version-card-description')
            ).textContent,
            version.description
        );
        const transition = elements.find(
            (item) => item.tagName === 'BUTTON' && item.dataset.action === 'transition'
        );
        assert.equal(transition.dataset.version, attack);
        assert.equal(transition.dataset.domain, domain);
        assert.equal(transition.dataset.targetStatus, version.transitions[0].target_status);
        assert.equal(transition.textContent, version.transitions[0].label);
        assert.equal(transition.parentElement.title, reason);
        """
    )


def test_card_accessible_name_references_visible_heading():
    _run_renderer_assertions(
        r"""
        const card = context.renderVersionCard({
            version: '11',
            status: 'DRAFT',
            transitions: [],
            delete_control_visible: false
        }, 'acme');
        const heading = allElements(card).find((item) => item.tagName === 'H5');
        assert.equal(card.attributes['aria-label'], undefined);
        assert.equal(card.attributes['aria-labelledby'], heading.id);
        assert.ok(heading.id);
        """
    )


def test_disabled_action_reasons_have_one_keyboard_reachable_wrapper():
    _run_renderer_assertions(
        r"""
        function render(canDelete) {
            return context.renderVersionCard({
                version: '2',
                status: 'DRAFT',
                transitions: [
                    {enabled: true, target_status: 'IN-REVIEW', label: 'Submit'},
                    {
                        enabled: false,
                        blocked_reason: 'Build required',
                        target_status: 'PUBLISHED',
                        label: 'Publish'
                    }
                ],
                delete_control_visible: true,
                can_delete: canDelete,
                delete_block_reason: canDelete ? '' : 'Latest version'
            }, 'acme');
        }

        const enabledDeleteCard = render(true);
        const enabledElements = allElements(enabledDeleteCard);
        const transitions = enabledElements.filter(
            (item) => item.tagName === 'BUTTON' && item.dataset.action === 'transition'
        );
        assert.equal(transitions[0].disabled, false);
        assert.equal(transitions[0].parentElement.tagName, 'DIV');
        assert.equal(transitions[1].disabled, true);
        assert.equal(transitions[1].parentElement.tagName, 'SPAN');
        assert.equal(transitions[1].parentElement.tabIndex, 0);
        assert.equal(transitions[1].parentElement.title, 'Build required');

        const enabledDelete = enabledElements.find(
            (item) => item.tagName === 'BUTTON' && item.dataset.action === 'delete'
        );
        assert.equal(enabledDelete.disabled, false);
        assert.equal(enabledDelete.parentElement.tabIndex, -1);

        const disabledElements = allElements(render(false));
        const disabledDelete = disabledElements.find(
            (item) => item.tagName === 'BUTTON' && item.dataset.action === 'delete'
        );
        assert.equal(disabledDelete.disabled, true);
        assert.equal(disabledDelete.parentElement.tabIndex, 0);
        assert.equal(disabledDelete.parentElement.title, 'Latest version');
        """
    )


def test_cancelled_domain_delete_restores_focus_to_trigger():
    _run_renderer_assertions(
        r"""
        (async () => {
            let fetchCalled = false;
            const trigger = {
                disabled: false,
                isConnected: true,
                focusCalls: 0,
                focus() {
                    this.focusCalls += 1;
                }
            };
            context.escapeHtml = (value) => String(value);
            context.showConfirmDialog = async () => false;
            context.fetch = async (url, options) => {
                if (options.method !== 'DELETE') {
                    return {ok: true, json: async () => ({objects: []})};
                }
                fetchCalled = true;
                throw new Error('Delete must not run after cancellation');
            };

            await context.deleteVersionFromList('acme', '11', trigger);

            assert.equal(trigger.focusCalls, 1);
            assert.equal(fetchCalled, false);
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """
    )


def test_domain_delete_confirmation_names_domain_version_and_knowledge_store():
    _run_renderer_assertions(
        r"""
        (async () => {
            let confirmation;
            const domain = 'acme"><script data-owned="domain"></script>';
            const version = '1"><img data-owned="version" src=x>';
            context.escapeHtml = (value) => String(value)
                .replaceAll('&', '&amp;')
                .replaceAll('<', '&lt;')
                .replaceAll('>', '&gt;')
                .replaceAll('"', '&quot;')
                .replaceAll("'", '&#039;');
            context.showConfirmDialog = async (options) => {
                confirmation = options;
                return false;
            };

            await context.deleteVersionFromList(domain, version);

            assert.equal(confirmation.message.includes('<script'), false);
            assert.equal(confirmation.message.includes('<img'), false);
            assert.equal(confirmation.message.includes('&lt;script'), true);
            assert.equal(confirmation.message.includes('&lt;img'), true);
            assert.equal(confirmation.message.includes('Documents'), true);
            assert.equal(confirmation.message.includes('permanently'), true);
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """
    )


@pytest.mark.parametrize(
    ("function_name", "args"),
    [
        ("transitionVersion", "'acme', '11', 'IN-REVIEW'"),
        ("loadVersionFromList", "'11'"),
    ],
)
def test_cancelled_version_confirmations_restore_focus(function_name, args):
    _run_renderer_assertions(
        rf"""
        (async () => {{
            let fetchCalled = false;
            const trigger = {{
                disabled: false,
                isConnected: true,
                focusCalls: 0,
                focus() {{ this.focusCalls += 1; }}
            }};
            context.escapeHtml = (value) => String(value);
            context.showConfirmDialog = async () => false;
            context.fetch = async () => {{
                fetchCalled = true;
                throw new Error('Fetch must not run after cancellation');
            }};

            await context.{function_name}({args}, trigger);

            assert.equal(trigger.focusCalls, 1);
            assert.equal(fetchCalled, false);
        }})().catch((error) => {{
            console.error(error);
            process.exitCode = 1;
        }});
        """
    )


def test_loaded_transition_refreshes_global_lifecycle_state():
    _run_renderer_assertions(
        r"""
        (async () => {
            const calls = [];
            context.escapeHtml = (value) => String(value);
            context.showConfirmDialog = async () => true;
            context.showNotification = () => {};
            context.fetch = async () => ({
                ok: true,
                json: async () => ({success: true, status: 'IN-REVIEW'})
            });
            context.loadVersionsList = async () => { calls.push('cards'); };
            context.refreshNavbarIndicators = async () => { calls.push('navbar'); };
            context.refreshVersionStatusState = async () => { calls.push('version'); };

            await context.transitionVersion('acme', '11', 'IN-REVIEW', null, true);

            assert.deepEqual(calls, ['cards', 'navbar', 'version']);
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """
    )


def test_registry_uses_server_delete_capability():
    js = REGISTRY_JS.read_text(encoding="utf-8")
    assert "v.delete_control_visible" in js
    assert "v.can_delete" in js
    assert "v.delete_block_reason" in js
    assert "deletesDomain" in js
    assert "Delete last version and context" in js
    delete_section = js[
        js.index("function createRegistryVersionDeleteControl") :
        js.index("document.addEventListener")
    ]
    assert "isLoaded" not in delete_section


def test_registry_delete_control_keeps_untrusted_values_in_dom_properties():
    _run_renderer_assertions(
        r"""
        const domain = 'acme" data-owned="yes"><script>alert(1)</script>';
        const version = '1"><img src=x onerror=alert(2)>';
        const reason = 'blocked"><svg onload=alert(3)>';
        const wrapper = context.createRegistryVersionDeleteControl({
            version,
            delete_control_visible: true,
            can_delete: false,
            delete_block_reason: reason
        }, domain);
        const elements = allElements(wrapper);
        assert.equal(elements.some((item) => ['IMG', 'SCRIPT', 'SVG'].includes(item.tagName)), false);
        const button = elements.find((item) => item.tagName === 'BUTTON');
        assert.equal(button.dataset.domain, domain);
        assert.equal(button.dataset.version, version);
        assert.equal(wrapper.title, reason);
        """,
        REGISTRY_JS,
    )


def test_registry_enabled_delete_confirmation_passes_untrusted_values_as_text():
    _run_renderer_assertions(
        r"""
        (async () => {
            const domain = 'acme"><script data-owned="domain"></script>';
            const version = '1"><img data-owned="version" src=x>';
            const control = context.createRegistryVersionDeleteControl({
                version,
                delete_control_visible: true,
                can_delete: true,
                delete_block_reason: ''
            }, domain);
            const button = allElements(control).find((item) => item.tagName === 'BUTTON');
            let confirmation;
            context.escapeHtml = (value) => String(value)
                .replaceAll('&', '&amp;')
                .replaceAll('<', '&lt;')
                .replaceAll('>', '&gt;')
                .replaceAll('"', '&quot;')
                .replaceAll("'", '&#039;');
            context.showConfirmDialog = async (options) => {
                confirmation = options;
                return false;
            };

            await context.deleteRegistryVersion(
                button.dataset.domain,
                button.dataset.version
            );

            // showConfirmDialog escapes `message`; only `messageHtml` is raw.
            assert.equal(confirmation.title, 'Delete Version');
            assert.equal(confirmation.messageHtml, undefined);
            assert.equal(confirmation.message.includes(domain), true);
            assert.equal(confirmation.message.includes(version), true);
            assert.equal(confirmation.message.includes('&lt;'), false);
            assert.equal(confirmation.message.includes('Documents'), true);
            assert.equal(confirmation.message.includes('permanently'), true);
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """,
        REGISTRY_JS,
    )


def test_registry_domain_delete_confirmation_uses_plain_text_and_names_documents():
    js = REGISTRY_JS.read_text(encoding="utf-8")
    delete_domain = js[
        js.index("async function deleteRegistryDomain") :
        js.index("document.addEventListener")
    ]
    assert "message: 'Permanently delete context \"' + domainName" in delete_domain
    assert "messageHtml" not in delete_domain
    assert "Documents" in delete_domain
    assert "githubDomainDeleteExtras(registryGithubEnabled)" in delete_domain
    assert "deleteGithubQuery" in delete_domain


def test_registry_domain_delete_asks_github_when_mirror_enabled():
    _run_renderer_assertions(
        r"""
        (async () => {
            let confirmation;
            let request;
            context.escapeHtml = (value) => String(value);
            context.registryGithubEnabled = true;
            context.showConfirmDialog = async (options) => {
                confirmation = options;
                options.checkboxChecked = true;
                return true;
            };
            context.showNotification = () => {};
            context.fetch = async (url, options) => {
                request = {url, options};
                return { json: async () => ({success: true, message: 'ok'}) };
            };
            context.invalidateRegistryBridges = () => {};
            context.loadRegistryDomains = () => {};

            await context.deleteRegistryDomain('acme');

            assert.equal(confirmation.title, 'Delete Context');
            assert.equal(confirmation.checkboxLabel, 'Also delete this context from GitHub');
            assert.equal(request.url, '/settings/registry/domains/acme?delete_github=1');
            assert.equal(request.options.method, 'DELETE');
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """,
        REGISTRY_JS,
    )


def test_registry_domain_delete_omits_github_checkbox_when_mirror_off():
    _run_renderer_assertions(
        r"""
        (async () => {
            let confirmation;
            context.escapeHtml = (value) => String(value);
            context.registryGithubEnabled = false;
            context.showConfirmDialog = async (options) => {
                confirmation = options;
                return false;
            };

            await context.deleteRegistryDomain('acme');

            assert.equal(confirmation.checkboxLabel || '', '');
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """,
        REGISTRY_JS,
    )


def test_last_version_delete_asks_github_when_mirror_enabled():
    _run_renderer_assertions(
        r"""
        (async () => {
            let confirmation;
            let request;
            context.escapeHtml = (value) => String(value);
            context.window.location = { href: '' };
            context.versionsGithubEnabled = true;
            context.showConfirmDialog = async (options) => {
                confirmation = options;
                options.checkboxChecked = true;
                return true;
            };
            context.showNotification = () => {};
            context.fetch = async (url, options) => {
                request = {url, options};
                return {
                    ok: true,
                    json: async () => ({success: true, message: 'ok', domain_deleted: true})
                };
            };

            await context.deleteVersionFromList('acme', '1', null, true);

            assert.equal(confirmation.title, 'Delete last version and context');
            assert.equal(confirmation.checkboxLabel, 'Also delete this context from GitHub');
            assert.equal(request.url, '/domain/versions/1?delete_github=1');
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """
    )


def test_registry_last_version_delete_sends_github_query():
    _run_renderer_assertions(
        r"""
        (async () => {
            let confirmation;
            let request;
            context.escapeHtml = (value) => String(value);
            context.registryGithubEnabled = true;
            context.showConfirmDialog = async (options) => {
                confirmation = options;
                options.checkboxChecked = true;
                return true;
            };
            context.showNotification = () => {};
            context.fetch = async (url, options) => {
                request = {url, options};
                return {
                    status: 200,
                    json: async () => ({success: true, message: 'ok'})
                };
            };

            await context.deleteRegistryVersion('acme', '1', () => {}, () => {}, true);

            assert.equal(confirmation.checkboxLabel, 'Also delete this context from GitHub');
            assert.equal(
                request.url,
                '/settings/registry/domains/acme/versions/1?delete_github=1'
            );
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """,
        REGISTRY_JS,
    )


def test_registry_delete_conflict_shows_server_message_and_refreshes():
    _run_renderer_assertions(
        r"""
        (async () => {
            const calls = {notifications: [], refreshes: [], invalidations: 0};
            context.escapeHtml = (value) => String(value);
            context.showConfirmDialog = async () => true;
            context.showNotification = (...args) => calls.notifications.push(args);
            context.fetch = async (url, options) => {
                calls.request = {url, options};
                return {
                    status: 409,
                    json: async () => ({
                        success: false,
                        message: 'Deletion blocked by current server state'
                    })
                };
            };

            await context.deleteRegistryVersion(
                'domain/name',
                '1',
                (force) => calls.refreshes.push(force),
                () => { calls.invalidations += 1; }
            );

            assert.equal(
                calls.request.url,
                '/settings/registry/domains/domain%2Fname/versions/1'
            );
            assert.equal(calls.request.options.method, 'DELETE');
            assert.deepEqual(
                calls.notifications,
                [['Deletion blocked by current server state', 'error']]
            );
            assert.deepEqual(calls.refreshes, [true]);
            assert.equal(calls.invalidations, 0);
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """,
        REGISTRY_JS,
    )


def test_registry_delete_control_has_exactly_one_reachable_tab_stop():
    _run_renderer_assertions(
        r"""
        function render(canDelete) {
            return context.createRegistryVersionDeleteControl({
                version: '2',
                delete_control_visible: true,
                can_delete: canDelete,
                delete_block_reason: canDelete ? '' : 'Latest version'
            }, 'acme');
        }

        const enabledWrapper = render(true);
        const enabledButton = allElements(enabledWrapper).find(
            (item) => item.tagName === 'BUTTON'
        );
        assert.equal(enabledWrapper.tabIndex, -1);
        assert.equal(enabledButton.disabled, false);
        assert.equal(enabledButton.tabIndex, 0);

        const disabledWrapper = render(false);
        const disabledButton = allElements(disabledWrapper).find(
            (item) => item.tagName === 'BUTTON'
        );
        assert.equal(disabledWrapper.tabIndex, 0);
        assert.equal(disabledWrapper.title, 'Latest version');
        assert.equal(disabledButton.disabled, true);
        """,
        REGISTRY_JS,
    )


def test_version_cards_use_patterns_list_style_and_status_colored_left_badge():
    """Version cards must use Intelligence/Patterns ob-rule-card style with a big left status badge."""
    _run_renderer_assertions(
        r"""
        ['DRAFT', 'IN-REVIEW', 'PUBLISHED'].forEach((status) => {
            const card = context.renderVersionCard({
                version: '4',
                status: status,
                description: 'Release 4',
                transitions: [],
                delete_control_visible: false
            }, 'acme');

            assert.ok(card.className.includes('ob-rule-card'), 'card must use ob-rule-card style');
            assert.ok(card.className.includes('dm-version-card'), 'card must retain dm-version-card class');

            // Left badge covering all the left part
            const badge = card.children.find((c) => c.className.includes('dm-version-badge'));
            assert.ok(badge, 'card must have a .dm-version-badge element covering the left part');
            assert.equal(card.children[0], badge, 'the badge must be the first child on the left');

            const expectedClass = 'status-' + status.toLowerCase();
            assert.ok(
                badge.className.includes(expectedClass),
                `badge class should include ${expectedClass}, got: ${badge.className}`
            );

            // Version heading is inside the badge
            const heading = badge.children.find((c) => c.tagName === 'H5');
            assert.ok(heading, 'heading must be inside the left badge');
            assert.equal(heading.textContent, 'v4');
            assert.equal(card.attributes['aria-labelledby'], heading.id);
        });
        """
    )


def test_css_defines_big_colored_left_badge_and_patterns_card_style():
    """CSS must define .dm-version-badge stretching full height with status-dependent background colors."""
    css = CSS.read_text(encoding="utf-8")
    assert ".dm-version-badge" in css
    assert "align-self: stretch" in css
    assert ".status-draft" in css
    assert ".status-in-review" in css
    assert ".status-published" in css
    assert "var(--db-status-warning" in css or "--db-status-warning" in css
    assert "var(--db-status-info" in css or "--db-status-info" in css
    assert "var(--db-status-success" in css or "--db-status-success" in css



def test_version_delete_lists_graph_objects_and_only_drops_them_when_ticked():
    """#394: the graph cleanup is off by default and sent only when ticked."""
    _run_renderer_assertions(
        r"""
        (async () => {
            context.escapeHtml = (value) => String(value);
            context.showNotification = () => {};
            context.loadVersionsList = async () => {};
            for (const tick of [false, true]) {
                let deleteUrl = '';
                context.fetch = async (url, options) => {
                    if (options.method === 'DELETE') {
                        deleteUrl = url;
                        return {ok: true, json: async () => ({success: true, message: 'ok'})};
                    }
                    assert.ok(url.endsWith('/acme/graph-objects?version=2'));
                    return {ok: true, json: async () => ({
                        objects: [{full_name: 'c.s.triplestore_acme_V2'}]
                    })};
                };
                context.showConfirmDialog = async (options) => {
                    assert.equal(options.checkboxes[0].checked, false);
                    assert.ok(options.detailHtml.includes('c.s.triplestore_acme_V2'));
                    options.checkboxes[0].checked = tick;
                    return true;
                };
                await context.deleteVersionFromList('acme', '2');
                assert.equal(deleteUrl.includes('delete_graph_objects=1'), tick);
            }
        })().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
        """
    )
