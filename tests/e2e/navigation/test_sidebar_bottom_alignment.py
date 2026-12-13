"""Rendered contracts for desktop alignment and mobile natural flow."""

import os

import pytest


DESKTOP_VIEWPORT = {"width": 1600, "height": 1000}
MOBILE_VIEWPORT = {"width": 390, "height": 844}

# Representative primary panes from every sidebar page family. Keeping the
# route, SidebarNav section key, and rendered pane selector together makes
# selector drift fail as a readable contract rather than as an auth-dependent
# traversal of every sidebar item.
SIDEBAR_PRIMARY_PANES = [
    pytest.param("/ontology", "map", "#map-section", True, id="ontology-designer"),
    pytest.param("/ontology", "semantic", "#semantic-section", False, id="ontology-semantic"),
    pytest.param(
        "/ontology?section=dataquality",
        "dataquality",
        "#dataquality-section > .content-section",
        True,
        id="ontology-data-quality",
    ),
    pytest.param("/mapping", "sync", "#sync-section", True, id="prepare-mapping"),
    pytest.param("/dtwin/", "sigmagraph", "#sigmagraph-section", True, id="kg-explorer"),
    pytest.param(
        "/dtwin/",
        "graphql",
        "#graphql-section > .query-card-fill",
        True,
        id="kg-query",
    ),
    pytest.param("/dtwin/?section=chat", "chat", "#chat-section", True, id="kg-chat"),
    pytest.param(
        "/dtwin/?section=dataquality",
        "dataquality",
        "#dataquality-section > .dq-card-fill",
        True,
        id="kg-data-quality",
    ),
    pytest.param("/domain", "information", "#information-section", False, id="domain-information"),
    pytest.param("/settings", "ui", "#ui-section", False, id="settings-ui"),
    pytest.param(
        "/settings?section=logs",
        "logs",
        "#logs-section > .content-section",
        True,
        id="settings-logs",
    ),
]


@pytest.mark.needs_domain
@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/domain", id="domain"),
        pytest.param("/ontology", id="ontology"),
        pytest.param("/mapping", id="mapping"),
        pytest.param("/dtwin/", id="knowledge-graph"),
    ],
)
def test_desktop_chrome_uses_equal_vertical_gutters(page, live_server, path):
    page.set_viewport_size(DESKTOP_VIEWPORT)
    page.goto(f"{live_server}{path}")
    page.wait_for_load_state("domcontentloaded")
    if os.environ.get("ONTOBRICKS_LIVE_BASE"):
        # Live page fixture seeds ZzE2eLive; wait for navbar state before
        # treating a still-hidden L2 rail as "no domain".
        page.wait_for_function(
            "() => { const el = document.getElementById('obSubnav');"
            " return Boolean(el) && !el.classList.contains('d-none'); }"
        )
    page.locator("#obSubnav").wait_for(state="visible")

    geometry = page.evaluate(
        """() => {
            const chrome = document.querySelector('#obSubnav');
            const rail = document.querySelector('#obSubnav .ob-subnav-nav');
            const sidebar = document.querySelector('.sidebar-nav');
            const chromeRect = chrome.getBoundingClientRect();
            const railRect = rail.getBoundingClientRect();
            const sidebarRect = sidebar.getBoundingClientRect();
            return {
                chromeToContent: sidebarRect.top - chromeRect.bottom,
                railBottomToContent: sidebarRect.top - railRect.bottom,
            };
        }"""
    )

    expected_gutter = 4 if os.environ.get("ONTOBRICKS_LIVE_BASE") else 2.4
    assert geometry["chromeToContent"] == pytest.approx(expected_gutter, abs=1)
    assert geometry["railBottomToContent"] == pytest.approx(
        geometry["chromeToContent"],
        abs=1,
    )


@pytest.mark.needs_domain
@pytest.mark.parametrize(
    "path,section",
    [
        pytest.param("/domain", "information", id="domain-information"),
        pytest.param("/ontology", "information", id="ontology-information"),
        pytest.param("/settings", "ui", id="settings-ui"),
    ],
)
def test_desktop_page_title_box_aligns_with_sidebar_top(
    page,
    live_server,
    path,
    section,
):
    page.set_viewport_size(DESKTOP_VIEWPORT)
    page.goto(f"{live_server}{path}")
    page.wait_for_load_state("domcontentloaded")
    page.wait_for_function("typeof SidebarNav !== 'undefined'")
    page.evaluate("(sectionName) => SidebarNav.switchTo(sectionName)", section)

    header = page.locator(".sidebar-section.active .section-header").first
    header.wait_for(state="visible")
    geometry = page.evaluate(
        """() => {
            const sidebar = document.querySelector('.sidebar-nav');
            const section = document.querySelector('.sidebar-section.active');
            const header = section.querySelector('.section-header');
            const title = header.querySelector('h4');
            const sectionStyle = getComputedStyle(section);
            const insetTop = parseFloat(sectionStyle.paddingTop)
                + parseFloat(sectionStyle.borderTopWidth);
            return {
                sidebarTop: sidebar.getBoundingClientRect().top,
                sectionTop: section.getBoundingClientRect().top,
                headerTop: header.getBoundingClientRect().top,
                titleTop: title.getBoundingClientRect().top,
                insetTop,
            };
        }"""
    )

    assert geometry["sectionTop"] == pytest.approx(geometry["sidebarTop"], abs=1)
    assert geometry["headerTop"] == pytest.approx(
        geometry["sectionTop"] + geometry["insetTop"],
        abs=1,
    )
    # Information headers include a subtitle under ``h4``, so the title box
    # sits a few pixels below the sidebar top. The header strip itself must
    # still flush with the sidebar.
    assert geometry["headerTop"] <= geometry["titleTop"] <= geometry["headerTop"] + 16


@pytest.mark.needs_domain
@pytest.mark.parametrize(
    "section,content_selector",
    [
        pytest.param("map", "#map-section > .card", id="ontology-studio"),
    ],
)
def test_desktop_title_to_content_gap_matches_designer_reference(
    page,
    live_server,
    section,
    content_selector,
):
    page.set_viewport_size(DESKTOP_VIEWPORT)
    page.goto(f"{live_server}/ontology")
    page.wait_for_load_state("domcontentloaded")
    page.wait_for_function("typeof SidebarNav !== 'undefined'")
    page.evaluate("(sectionName) => SidebarNav.switchTo(sectionName)", section)

    content = page.locator(content_selector)
    content.wait_for(state="visible")
    gap = page.evaluate(
        """(selector) => {
            const subtitle = document.querySelector(
                '.sidebar-section.active .section-header p'
            );
            const content = document.querySelector(selector);
            return content.getBoundingClientRect().top
                - subtitle.getBoundingClientRect().bottom;
        }""",
        content_selector,
    )

    assert gap == pytest.approx(8, abs=1)


@pytest.mark.needs_domain
@pytest.mark.parametrize(
    "path,section,pane_selector,fixed_height",
    SIDEBAR_PRIMARY_PANES,
)
def test_sidebar_and_primary_pane_bottoms_align(
    page,
    live_server,
    path,
    section,
    pane_selector,
    fixed_height,
):
    page.set_viewport_size(DESKTOP_VIEWPORT)
    page.goto(f"{live_server}{path}")
    page.wait_for_load_state("domcontentloaded")
    page.wait_for_function("typeof SidebarNav !== 'undefined'")
    page.evaluate("(section) => SidebarNav.switchTo(section)", section)

    pane = page.locator(pane_selector)
    pane.wait_for(state="visible")

    geometry = page.evaluate(
        """(selector) => {
            const sidebar = document.querySelector('.sidebar-nav');
            const section = document.querySelector('.sidebar-section.active');
            const pane = document.querySelector(selector);
            const sidebarRect = sidebar.getBoundingClientRect();
            const sectionRect = section.getBoundingClientRect();
            const paneRect = pane.getBoundingClientRect();
            const sectionStyle = getComputedStyle(section);
            const insetBottom = pane === section
                ? 0
                : parseFloat(sectionStyle.paddingBottom)
                    + parseFloat(sectionStyle.borderBottomWidth);
            return {
                sidebarBottom: sidebarRect.bottom,
                sectionBottom: sectionRect.bottom,
                paneBottom: paneRect.bottom,
                insetBottom,
                viewportHeight: window.innerHeight,
                documentHeight: document.documentElement.scrollHeight,
            };
        }""",
        pane_selector,
    )

    section_delta = abs(geometry["sidebarBottom"] - geometry["sectionBottom"])
    assert section_delta <= 1, (
        f"{path} section {section}: sidebar bottom "
        f"{geometry['sidebarBottom']:.2f}px != section bottom "
        f"{geometry['sectionBottom']:.2f}px (delta {section_delta:.2f}px)"
    )
    expected_pane_bottom = geometry["sectionBottom"] - geometry["insetBottom"]
    delta = abs(expected_pane_bottom - geometry["paneBottom"])
    assert delta <= 1, (
        f"{path} section {section}: expected pane bottom "
        f"{expected_pane_bottom:.2f}px != pane bottom "
        f"{geometry['paneBottom']:.2f}px (delta {delta:.2f}px)"
    )
    if fixed_height:
        assert geometry["documentHeight"] <= geometry["viewportHeight"] + 1, (
            f"{path} section {section}: fixed-height pane overflows the viewport "
            f"({geometry['documentHeight']}px > {geometry['viewportHeight']}px)"
        )
    if section == "chat":
        assert page.locator("#chatMessages").evaluate(
            "(messages) => getComputedStyle(messages).overflowY"
        ) == "auto"


@pytest.mark.needs_domain
@pytest.mark.parametrize(
    "path,section,pane_selector",
    [
        pytest.param(
            "/dtwin/?section=chat",
            "chat",
            "#chat-section.active",
            id="kg-chat",
        ),
        pytest.param(
            "/dtwin/?section=dataquality",
            "dataquality",
            "#dataquality-section.active",
            id="kg-data-quality",
        ),
        pytest.param(
            "/settings?section=logs",
            "logs",
            "#logs-section.active",
            id="settings-logs",
        ),
    ],
)
def test_mobile_sidebar_pages_use_window_natural_flow(
    page,
    live_server,
    path,
    section,
    pane_selector,
):
    page.set_viewport_size(MOBILE_VIEWPORT)
    page.goto(f"{live_server}{path}")
    page.wait_for_load_state("domcontentloaded")
    page.wait_for_function("typeof SidebarNav !== 'undefined'")
    page.evaluate("(section) => SidebarNav.switchTo(section)", section)
    page.locator(pane_selector).wait_for(state="visible")

    flow = page.evaluate(
        """(selector) => {
            const pane = document.querySelector(selector);
            const content = document.querySelector('.sidebar-content');
            return {
                paneOverflowY: getComputedStyle(pane).overflowY,
                contentOverflowY: getComputedStyle(content).overflowY,
                horizontalOverflow:
                    document.documentElement.scrollWidth - window.innerWidth,
                documentHeight: document.documentElement.scrollHeight,
                viewportHeight: window.innerHeight,
            };
        }""",
        pane_selector,
    )
    assert flow["paneOverflowY"] == "visible"
    assert flow["contentOverflowY"] == "visible"
    assert flow["horizontalOverflow"] <= 1
    assert flow["documentHeight"] > flow["viewportHeight"]

    page.evaluate("window.scrollTo(0, 0)")
    page.mouse.move(5, MOBILE_VIEWPORT["height"] // 2)
    page.mouse.wheel(0, 600)
    page.wait_for_function("window.scrollY > 0")
    assert page.evaluate("window.scrollY") > 0
