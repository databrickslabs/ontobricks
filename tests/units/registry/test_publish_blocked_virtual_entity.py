"""Guardrail: publishing is blocked when any virtual entity references an unpublished context version."""

from __future__ import annotations

import importlib
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import ConflictError
from back.objects.registry.collab.ReviewService import (
    ROLE_ADMIN,
    ReviewService,
    STATUS_DRAFT,
    STATUS_IN_REVIEW,
    STATUS_PUBLISHED,
)
from back.objects.registry.collab.shared_entity_guard import (
    assert_publish_virtual_entities_allowed,
    find_virtual_entity_dependencies,
    publish_blocked_virtual_reason,
)

_review_mod = importlib.import_module("back.objects.registry.collab.ReviewService")

REVIEW_HTML = (
    Path(__file__).resolve().parents[3]
    / "src/front/templates/partials/domain/_domain_review.html"
)
REVIEW_JS = (
    Path(__file__).resolve().parents[3]
    / "src/front/static/domain/js/domain-review.js"
)


class _FakeSvc:
    def __init__(self, classes, version_statuses=None, published_versions=None):
        self.cfg = MagicMock(is_configured=True)
        self.store = MagicMock()
        self.store.get_domain_quorum.return_value = 1
        self._classes = list(classes)
        self._version_statuses = dict(version_statuses or {})
        self._published_versions = dict(published_versions or {})

    def list_versions_sorted(self, folder):
        return ["1"]

    def read_version(self, folder, version):
        return True, {
            "info": {"status": STATUS_IN_REVIEW, "last_build": "2026-12-12T00:00:00Z"},
            "ontology": {"classes": self._classes},
        }, ""

    def list_review_events(self, folder, version):
        return [{"action": "approved", "actor": "reviewer@acme.com"}]

    def get_version_status(self, folder, version):
        return self._version_statuses.get((folder, version))

    def find_published_version(self, folder):
        return self._published_versions.get(folder)

    def list_all_bridges(self, published_only=False):
        return True, [], ""


def _request(email="admin@acme.com"):
    req = MagicMock()
    req.state.user_email = email
    req.headers = {}
    return req


class TestFindVirtualEntityDependencies:
    def test_detects_published_and_unpublished_external_contexts(self):
        svc = _FakeSvc(
            classes=[
                {"name": "LocalOrder"},
                {
                    "name": "Customer",
                    "reference": True,
                    "importedFrom": {"domain": "crm", "version": "1"},
                },
                {
                    "name": "Invoice",
                    "reference": True,
                    "importedFrom": {"domain": "billing", "version": "2"},
                },
                {
                    "name": "IgnoredEntity",
                    "reference": True,
                    "excluded": True,
                    "importedFrom": {"domain": "legacy", "version": "1"},
                },
            ],
            version_statuses={
                ("crm", "1"): STATUS_PUBLISHED,
                ("billing", "2"): STATUS_DRAFT,
            },
        )
        ok, data, _ = svc.read_version("sales", "1")
        assert ok
        deps = find_virtual_entity_dependencies(svc, data, "1")
        assert deps == [
            {
                "entity": "Customer",
                "source_domain": "crm",
                "source_version": "1",
                "status": "PUBLISHED",
                "is_published": True,
            },
            {
                "entity": "Invoice",
                "source_domain": "billing",
                "source_version": "2",
                "status": "DRAFT",
                "is_published": False,
            },
        ]

    def test_unpinned_virtual_entity_checks_find_published_version(self):
        svc = _FakeSvc(
            classes=[
                {
                    "name": "Product",
                    "reference": True,
                    "importedFrom": {"domain": "catalog", "version": ""},
                }
            ],
            published_versions={"catalog": "3"},
        )
        deps = find_virtual_entity_dependencies(svc, {"ontology": {"classes": svc._classes}}, "1")
        assert deps[0]["is_published"] is True
        assert deps[0]["status"] == "PUBLISHED"

    def test_missing_external_version_is_marked_not_found(self):
        svc = _FakeSvc(
            classes=[
                {
                    "name": "Ghost",
                    "reference": True,
                    "importedFrom": {"domain": "ghost_ctx", "version": "9"},
                }
            ],
            version_statuses={},
        )
        deps = find_virtual_entity_dependencies(svc, {"ontology": {"classes": svc._classes}}, "1")
        assert deps[0]["is_published"] is False
        assert deps[0]["status"] == "NOT FOUND"
        reason = publish_blocked_virtual_reason(deps)
        assert "ghost_ctx v9 (NOT FOUND)" in reason
        with pytest.raises(ConflictError, match="ghost_ctx v9"):
            assert_publish_virtual_entities_allowed(svc, {"ontology": {"classes": svc._classes}}, "1")


class TestReviewServiceVirtualEntityPublishGate:
    def test_review_detail_blocks_publish_when_external_context_unpublished(self):
        svc = _FakeSvc(
            classes=[
                {
                    "name": "Customer",
                    "reference": True,
                    "importedFrom": {"domain": "crm", "version": "1"},
                }
            ],
            version_statuses={("crm", "1"): STATUS_DRAFT},
        )
        with (
            patch.object(_review_mod.RegistryService, "from_context", return_value=svc),
            patch.object(_review_mod, "get_domain", return_value=MagicMock()),
        ):
            detail = ReviewService.review_detail(
                _request(),
                MagicMock(),
                MagicMock(),
                "sales",
                "1",
                user_role=ROLE_ADMIN,
                user_domain_role=ROLE_ADMIN,
            )

        assert detail["actions"]["can_publish"] is False
        assert "crm v1 (DRAFT)" in detail["actions"]["publish_blocked_reason"]
        assert len(detail["virtual_entity_dependencies"]) == 1
        assert detail["virtual_entity_dependencies"][0]["is_published"] is False

    def test_review_detail_allows_publish_when_all_external_contexts_published(self):
        svc = _FakeSvc(
            classes=[
                {
                    "name": "Customer",
                    "reference": True,
                    "importedFrom": {"domain": "crm", "version": "1"},
                }
            ],
            version_statuses={("crm", "1"): STATUS_PUBLISHED},
        )
        with (
            patch.object(_review_mod.RegistryService, "from_context", return_value=svc),
            patch.object(_review_mod, "get_domain", return_value=MagicMock()),
        ):
            detail = ReviewService.review_detail(
                _request(),
                MagicMock(),
                MagicMock(),
                "sales",
                "1",
                user_role=ROLE_ADMIN,
                user_domain_role=ROLE_ADMIN,
            )

        assert detail["actions"]["can_publish"] is True
        assert detail["actions"]["publish_blocked_reason"] == ""
        assert detail["virtual_entity_dependencies"][0]["is_published"] is True

    def test_publish_raises_conflict_when_external_context_unpublished(self):
        svc = _FakeSvc(
            classes=[
                {
                    "name": "Customer",
                    "reference": True,
                    "importedFrom": {"domain": "crm", "version": "1"},
                }
            ],
            version_statuses={("crm", "1"): STATUS_IN_REVIEW},
        )
        with (
            patch.object(_review_mod.RegistryService, "from_context", return_value=svc),
            patch.object(_review_mod, "get_domain", return_value=MagicMock()),
        ):
            with pytest.raises(ConflictError, match="crm v1"):
                ReviewService.publish(
                    _request(),
                    MagicMock(),
                    MagicMock(),
                    "sales",
                    "1",
                    comment="",
                    user_role=ROLE_ADMIN,
                    user_domain_role=ROLE_ADMIN,
                )


class TestReviewWorkflowExternalContextsContract:
    def test_template_and_js_expose_external_contexts_and_blocked_note(self):
        html = REVIEW_HTML.read_text(encoding="utf-8")
        js = REVIEW_JS.read_text(encoding="utf-8")
        assert 'id="reviewExternalContextsSlot"' in html
        assert "renderExternalContexts" in js
        assert "virtual_entity_dependencies" in js
        assert "reviewPublishBlockedNote" in js
        assert "publish_blocked_reason" in js
