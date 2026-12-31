"""E2E — Ontology › Sanity Checks Auto-fix survives the editor autosave.

After an Auto-fix the page regenerates the OWL and posts its own copy of the
ontology back to the session. These tests read the ontology back from the
server once that save is done: the badge alone can look right while a stale
copy has reverted the fix.
"""

from __future__ import annotations

import json

import pytest

pytestmark = pytest.mark.needs_domain

BASE = "http://e2eautofix.test/onto#"
GHOST = "Contactcenterentity"
NAMES = [
    "Address",
    "Claim",
    "ContactChannel",
    "Contract",
    "CustomerJourney",
    "Interaction",
    "Resolution",
]


def _cls(name: str, uri: str = "", parent: str = "") -> dict:
    return {
        "name": name,
        "localName": name,
        "label": name,
        "uri": uri or BASE + name,
        "parent": parent,
        "dataProperties": [],
    }


def _open_checks(page, live_server: str, classes: list) -> None:
    headers = {"Content-Type": "application/json"}
    cookies = {c["name"]: c["value"] for c in page.context.cookies()}
    if token := cookies.get("csrf_token"):
        headers["X-CSRF-Token"] = token
    resp = page.context.request.post(
        f"{live_server}/ontology/save",
        headers=headers,
        data=json.dumps(
            {
                "name": "ZzE2eLive",
                "base_uri": BASE,
                "classes": classes,
                "properties": [],
                "groups": [],
            }
        ),
    )
    assert resp.status == 200, resp.text()
    page.goto(f"{live_server}/ontology?section=designchecks")
    page.wait_for_load_state("networkidle")


def _classes(page, live_server: str) -> list:
    resp = page.request.get(f"{live_server}/ontology/load")
    return json.loads(resp.body())["config"]["classes"]


def _confirm(page) -> None:
    page.locator("#dcAutofixModal.show #dcAutofixModal_confirm").wait_for()
    with page.expect_response("**/ontology/save"):
        page.locator("#dcAutofixModal_confirm").click()
    page.locator("#dcAutofixUndoBtn").wait_for()
    page.wait_for_load_state("networkidle")
    page.locator("#dcAutofixModal").wait_for(state="hidden")


def _undo(page) -> None:
    with page.expect_response("**/ontology/save"):
        page.locator("#dcAutofixUndoBtn").click()
    page.locator("#dcAutofixUndoBanner").wait_for(state="detached")
    page.wait_for_load_state("networkidle")


def test_single_broken_parent_fix_persists(page, live_server):
    _open_checks(page, live_server, [_cls(n, parent=GHOST) for n in NAMES])
    page.locator('[data-dc-autofix][data-dc-name-af="Address"]').click()
    _confirm(page)

    parents = {c["name"]: c.get("parent") or "" for c in _classes(page, live_server)}
    assert parents.pop("Address") == ""
    assert set(parents.values()) == {GHOST}


def test_fix_all_broken_parents_persists_then_undo(page, live_server):
    _open_checks(page, live_server, [_cls(n, parent=GHOST) for n in NAMES])
    page.locator('[data-dc-fix-all="DC-E01"]').click()
    _confirm(page)
    assert not any(c.get("parent") for c in _classes(page, live_server))

    _undo(page)
    assert {c.get("parent") for c in _classes(page, live_server)} == {GHOST}


def test_duplicate_uri_rename_persists_then_undo(page, live_server):
    shared = BASE + "Customer"
    _open_checks(page, live_server, [_cls("Customer", shared), _cls("Client", shared)])
    page.locator('[data-dc-autofix][data-dc-rule="DC-E06"]').click()
    _confirm(page)
    assert [(c["name"], c["uri"]) for c in _classes(page, live_server)] == [
        ("Customer", shared),
        ("Client_2", BASE + "Client_2"),
    ]

    _undo(page)
    assert [(c["name"], c["uri"]) for c in _classes(page, live_server)] == [
        ("Customer", shared),
        ("Client", shared),
    ]
