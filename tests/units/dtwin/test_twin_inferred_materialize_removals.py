"""Materialise applies a removal-only run and reports how many triples it hid."""

import importlib
from types import SimpleNamespace
from unittest.mock import MagicMock

mod = importlib.import_module("back.objects.digitaltwin.build.TwinInferredMaterialize")

T = {"subject": "http://e/m1", "predicate": "http://e/owns", "object": "http://e/X"}


def test_graph_materialise_of_a_removal_only_run_reports_hidden_triples(monkeypatch):
    calls = {}

    class _Svc:
        def __init__(self, domain, store):
            calls["store"] = store

        def materialize_result(self, result):
            calls["removed"] = list(result.removed_triples)
            return 0, 1

    monkeypatch.setattr(mod, "ReasoningService", _Svc)
    monkeypatch.setattr(mod, "DomainSnapshot", lambda d: d)
    domain = MagicMock()
    task = SimpleNamespace(result={"inferred_triples": [], "removed_triples": [T]})

    out = mod.TwinInferredMaterialize.run(
        domain,
        None,
        task_id="t1",
        do_delta=False,
        do_graph=True,
        mat_table="",
        get_task=lambda _id: task,
        get_store=lambda *_a, **_k: object(),
        get_client=lambda *_a, **_k: None,
    )

    assert calls["removed"] == [T]
    assert out["materialize_graph_count"] == 0
    assert out["materialize_graph_removed_count"] == 1
    assert out["success"] is True
