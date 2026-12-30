"""Guardrail: a context sharing an entity as a virtual entity cannot go Back to Draft."""

from __future__ import annotations

import importlib
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import ConflictError
from back.objects.domain.settings.SettingsService import SettingsService
from back.objects.registry.collab.ReviewService import (
    ROLE_ADMIN,
    ReviewService,
    STATUS_DRAFT,
    STATUS_PUBLISHED,
)
from back.objects.registry.collab.shared_entity_guard import (
    find_virtual_entity_consumers,
)

_review_mod = importlib.import_module("back.objects.registry.collab.ReviewService")
_ss_mod = importlib.import_module("back.objects.domain.settings.SettingsService")

REVIEW_JS = (
    Path(__file__).resolve().parents[3]
    / "src/front/static/domain/js/domain-review.js"
)


class _FakeSvc:
    def __init__(self, status: str = STATUS_PUBLISHED, consumers=None):
        self.cfg = MagicMock(is_configured=True)
        self.store = MagicMock()
        self.store.get_domain_quorum.return_value = 1
        self._status = status
        self._consumers = list(consumers or [])
        self.events = []

    def list_versions_sorted(self, folder):
        return ["1"]

    def read_version(self, folder, version):
        return True, {
            "info": {"status": self._status, "last_build": "2026-12-12T00:00:00Z"},
            "ontology": {"classes": [{"name": "Customer"}]},
        }, ""

    def list_review_events(self, folder, version):
        return list(self.events)

    def read_domain_settings(self, folder):
        return {"review_quorum": 1}

    def set_version_status(self, folder, version, status):
        self._status = status
        return True, ""

    def record_review_event(self, *args, **kwargs):
        self.events.append((args, kwargs))

    def list_all_bridges(self, published_only=False):
        domains = [
            {
                "name": c["consumer_domain"],
                "version": c["consumer_version"],
                "virtual_links": [
                    {
                        "class": c["entity"],
                        "source_domain": "crm",
                        "source_version": c.get("source_version", ""),
                        "source_class_name": c["entity"],
                    }
                ],
            }
            for c in self._consumers
        ]
        return True, domains, ""


def _request(email="admin@acme.com"):
    req = MagicMock()
    req.state.user_email = email
    req.headers = {}
    return req


class TestFindVirtualEntityConsumers:
    def _svc_with_bridges(self, domains):
        svc = MagicMock()
        svc.list_all_bridges = MagicMock(return_value=(True, domains, ""))
        return svc

    def test_matches_pinned_and_unpinned_consumers_and_ignores_other_versions(self):
        svc = self._svc_with_bridges([
            {
                "name": "sales",
                "version": "1",
                "virtual_links": [
                    {
                        "class": "Customer",
                        "source_domain": "crm",
                        "source_version": "1",
                        "source_class_name": "Customer",
                    }
                ],
            },
            {
                "name": "billing",
                "version": "2",
                "virtual_links": [
                    {
                        "class": "Account",
                        "source_domain": "crm",
                        "source_version": "",
                        "source_class_name": "Account",
                    }
                ],
            },
            {
                "name": "support",
                "version": "1",
                "virtual_links": [
                    {
                        "class": "Ticket",
                        "source_domain": "crm",
                        "source_version": "2",
                        "source_class_name": "Ticket",
                    }
                ],
            },
            {
                "name": "crm",
                "version": "1",
                "virtual_links": [
                    {
                        "class": "SelfRef",
                        "source_domain": "crm",
                        "source_version": "1",
                        "source_class_name": "SelfRef",
                    }
                ],
            },
        ])

        consumers = find_virtual_entity_consumers(svc, "crm", "1")
        assert [(c["entity"], c["consumer_domain"], c["consumer_version"]) for c in consumers] == [
            ("Customer", "sales", "1"),
            ("Account", "billing", "2"),
        ]


class TestReviewServiceBlocksReopen:
    def test_review_detail_disables_can_reopen_for_admin_and_explains_remediation(self):
        consumers = [
            {
                "entity": "Customer",
                "consumer_domain": "sales",
                "consumer_version": "1",
                "source_version": "1",
            }
        ]
        svc = _FakeSvc(status=STATUS_PUBLISHED, consumers=consumers)
        with (
            patch.object(_review_mod, "get_domain", return_value=MagicMock()),
            patch.object(_review_mod.RegistryService, "from_context", return_value=svc),
        ):
            detail = ReviewService.review_detail(
                _request(),
                MagicMock(),
                MagicMock(),
                "crm",
                "1",
                user_role=ROLE_ADMIN,
                user_domain_role="admin",
            )

        assert detail["actions"]["can_reopen"] is False
        assert "virtual entity" in detail["actions"]["reopen_blocked_reason"]
        assert "unlink" in detail["actions"]["reopen_blocked_reason"].lower()
        assert detail["shared_entity_consumers"] == consumers

    def test_reopen_raises_conflict_even_for_admin(self):
        consumers = [
            {
                "entity": "Customer",
                "consumer_domain": "sales",
                "consumer_version": "1",
                "source_version": "1",
            }
        ]
        svc = _FakeSvc(status=STATUS_PUBLISHED, consumers=consumers)
        with (
            patch.object(_review_mod, "get_domain", return_value=MagicMock()),
            patch.object(_review_mod.RegistryService, "from_context", return_value=svc),
        ):
            with pytest.raises(ConflictError, match="virtual entity"):
                ReviewService.reopen(
                    _request(),
                    MagicMock(),
                    MagicMock(),
                    "crm",
                    "1",
                    comment="trying anyway",
                    user_role=ROLE_ADMIN,
                    user_domain_role="admin",
                )
        assert svc._status == STATUS_PUBLISHED

    def test_set_registry_version_status_to_draft_is_also_blocked(self):
        consumers = [
            {
                "entity": "Customer",
                "consumer_domain": "sales",
                "consumer_version": "1",
                "source_version": "1",
            }
        ]
        svc = _FakeSvc(status=STATUS_PUBLISHED, consumers=consumers)
        with (
            patch.object(_ss_mod, "get_domain", return_value=MagicMock()),
            patch.object(_ss_mod.RegistryService, "from_context", return_value=svc),
        ):
            with pytest.raises(ConflictError, match="virtual entity"):
                SettingsService.set_registry_version_status_result(
                    "crm",
                    "1",
                    STATUS_DRAFT,
                    user_role=ROLE_ADMIN,
                    user_domain_role="admin",
                    actor_email="admin@acme.com",
                    session_mgr=MagicMock(),
                    settings=MagicMock(),
                )
        assert svc._status == STATUS_PUBLISHED


def test_publication_page_renders_reopen_blocked_message():
    js = REVIEW_JS.read_text(encoding="utf-8")
    assert "reopen_blocked_reason" in js
    assert "shared_entity_consumers" in js
    assert "reviewReopenBlockedNote" in js
