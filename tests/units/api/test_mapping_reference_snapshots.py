"""Diagnostics: stale snapshots of virtual entities are loaded once per source context."""

from unittest.mock import MagicMock, patch

import pytest

from api.routers.internal.mapping import _append_snapshot_rows, _reference_snapshot_rows
from back.objects.registry.RegistryService import RegistryService

pytestmark = pytest.mark.unit

SRC = "http://src.org/onto#"


def _source():
    return {
        "base_uri": SRC,
        "classes": [
            {"name": "Customer", "uri": f"{SRC}Customer", "label": "Customer", "parent": "",
             "dataProperties": []},
        ],
        "properties": [],
    }


def _domain(*, base="http://old.org/onto/"):
    domain = MagicMock()
    domain.ontology = {"classes": [
        {"name": "Client", "uri": "http://tgt.org/onto#Client", "label": "Client",
         "reference": True,
         "importedFrom": {"domain": "Sales", "version": "3", "uri": f"{SRC}Customer",
                          "instance_base": base, "segment": "Customer"}},
        {"name": "Order", "uri": "http://tgt.org/onto#Order", "label": "Order"},
    ]}
    return domain


class TestReferenceSnapshotRows:
    async def test_moved_source_base_yields_one_warning_row(self):
        svc = MagicMock()
        svc.load_latest_domain_data.return_value = (True, {}, "3", "")
        svc._extract_latest_ontology.return_value = _source()
        with patch.object(RegistryService, "from_context", return_value=svc):
            rows = await _reference_snapshot_rows(_domain(), settings=MagicMock())
        assert len(rows) == 1
        assert rows[0]["checks"][0]["check"] == "reference_snapshot"
        svc.load_latest_domain_data.assert_called_once_with("Sales")

    async def test_no_virtual_entities_means_no_registry_read(self):
        domain = MagicMock()
        domain.ontology = {"classes": [{"name": "Order", "uri": "u", "label": "Order"}]}
        with patch.object(RegistryService, "from_context") as from_context:
            rows = await _reference_snapshot_rows(domain, settings=MagicMock())
        assert rows == []
        from_context.assert_not_called()

    async def test_unreadable_source_is_reported(self):
        svc = MagicMock()
        svc.load_latest_domain_data.return_value = (False, None, None, "boom")
        with patch.object(RegistryService, "from_context", return_value=svc):
            rows = await _reference_snapshot_rows(_domain(), settings=MagicMock())
        assert len(rows) == 1
        assert "Could not read context 'Sales'" in rows[0]["checks"][0]["detail"]


class TestAppendSnapshotRows:
    def test_rows_join_the_entity_list_and_the_summary(self):
        diagnostics = {
            "success": True,
            "entities": [{"label": "Order", "status": "ok"}],
            "relationships": [],
            "permissions": [],
            "summary": {"total": 1, "ok": 1, "warnings": 0, "errors": 0},
        }
        row = {"label": "Client", "status": "warning", "checks": []}

        result = _append_snapshot_rows(diagnostics, [row])

        assert result["entities"][-1] is row
        assert result["summary"] == {"total": 2, "ok": 1, "warnings": 1, "errors": 0}

    def test_no_rows_leaves_the_payload_unchanged(self):
        diagnostics = {
            "entities": [],
            "relationships": [],
            "permissions": [],
            "summary": {"total": 0, "ok": 0, "warnings": 0, "errors": 0},
        }

        result = _append_snapshot_rows(diagnostics, [])

        assert result["entities"] == []
        assert result["summary"]["total"] == 0
