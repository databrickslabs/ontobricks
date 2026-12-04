"""Unit tests for :class:`TwinSyncRefreshPlan` (build dialog hints)."""

from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, Dict
from unittest.mock import MagicMock, patch

import pytest

from back.core.graphdb.lakebase import LakeflowSyncSource
from back.objects.digitaltwin import TwinSyncRefreshPlan

MODULE = "back.objects.digitaltwin.build.TwinSyncRefreshPlan"
LAST = {"first_load": False, "mapping_changed": False, "last": None}


def _domain(r2rml: str = "<r2rml>", base_uri: str = "http://b/") -> Any:
    return SimpleNamespace(
        ensure_generated_content=MagicMock(),
        get_r2rml=lambda: r2rml,
        ontology={"base_uri": base_uri},
    )


@contextmanager
def _engine(engine: str = "lakebase", **lakebase: Any):
    cfg = {"lakebase": {"sync_mode": "managed_synced", **lakebase}}
    summary = MagicMock(return_value=dict(LAST))
    with (
        patch(f"{MODULE}.GraphDBFactory._resolve_graph_engine", return_value=engine),
        patch(
            f"{MODULE}.GraphDBFactory._resolve_graph_engine_config", return_value=cfg
        ),
        patch(f"{MODULE}.DatabricksClient") as client,
        patch.object(LakeflowSyncSource, "last_build_summary", summary),
    ):
        yield client, summary


def _plan(domain: Any = None) -> Dict[str, Any]:
    return TwinSyncRefreshPlan.for_domain(
        domain or _domain(),
        "settings",
        view_table_fn=lambda _d: "cat.graph.triplestore_dom_v1",
        get_credentials=lambda _d, _s: ("h", "t", "wh"),
    )


@pytest.mark.unit
class TestApplicability:
    def test_snapshot_sync_skips_the_dialog(self):
        with _engine(sync_table_mode="snapshot") as (_, summary):
            assert _plan() == {"applicable": False}
        summary.assert_not_called()

    def test_other_engines_skip_the_dialog(self):
        with _engine(engine="delta", sync_table_mode="triggered") as (client, _):
            assert _plan() == {"applicable": False}
        client.assert_not_called()

    def test_app_managed_lakebase_skips_the_dialog(self):
        with _engine(sync_table_mode="triggered", sync_mode="app_managed"):
            assert _plan() == {"applicable": False}


@pytest.mark.unit
class TestIncrementalSync:
    def test_payload_offers_the_choices_with_auto_recommended(self):
        with _engine(sync_table_mode="triggered"):
            plan = _plan()
        assert plan["applicable"] is True
        assert plan["choices"] == ["auto", "incremental", "full"]
        assert plan["recommended"] == "auto"
        assert plan["auto_full_ratio"] == 0.5
        assert plan["mapping_changed"] is False

    def test_current_mapping_fingerprint_is_compared(self):
        seen = {}

        def _summary(source: LakeflowSyncSource) -> Dict[str, Any]:
            seen["fingerprint"] = source.fingerprint
            return dict(LAST)

        with _engine(sync_table_mode="triggered"):
            with patch.object(LakeflowSyncSource, "last_build_summary", _summary):
                _plan(_domain("<r2rml>", "http://b/"))
        assert seen["fingerprint"] == LakeflowSyncSource.fingerprint_of(
            "<r2rml>", "http://b/"
        )

    def test_unreadable_mapping_leaves_the_fingerprint_empty(self):
        domain = _domain()
        domain.ensure_generated_content.side_effect = RuntimeError("no ontology")
        assert TwinSyncRefreshPlan._current_fingerprint(MagicMock(), domain) == ""
