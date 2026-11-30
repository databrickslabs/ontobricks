"""``ReasoningService.materialize_inferred`` applies removal rules after the inserts."""

from unittest.mock import MagicMock

from back.core.graphdb.overrides import ORIGIN_REASONING
from back.core.reasoning.ReasoningService import ReasoningService
from back.core.reasoning.results.InferredTriple import InferredTriple
from back.core.reasoning.results.ReasoningResult import ReasoningResult

T = {"subject": "http://e/m1", "predicate": "http://e/p", "object": "http://e/X"}


def _service(store):
    svc = ReasoningService.__new__(ReasoningService)
    svc._store = store
    svc._get_graph_name = lambda: "graph"
    svc._domain = None
    return svc


def test_removals_are_applied_with_reasoning_origin():
    store = MagicMock()
    store.insert_triples.return_value = 0
    result = ReasoningResult()
    result.removed_triples.append(T)
    _service(store).materialize_inferred(result)
    store.delete_triples.assert_called_once()
    args, kwargs = store.delete_triples.call_args
    assert kwargs["origin"] == ORIGIN_REASONING
    assert args[1] == [T]


def test_removals_run_even_without_inferred_triples():
    store = MagicMock()
    result = ReasoningResult()
    result.removed_triples.append(T)
    _service(store).materialize_inferred(result)
    store.insert_triples.assert_not_called()
    store.delete_triples.assert_called_once()


def test_removals_run_after_inserts():
    calls = []
    store = MagicMock()
    store.insert_triples.side_effect = lambda *a, **k: calls.append("insert") or 1
    store.delete_triples.side_effect = lambda *a, **k: calls.append("delete") or 1
    result = ReasoningResult()
    result.inferred_triples.append(
        InferredTriple(T["subject"], T["predicate"], T["object"], "test")
    )
    result.removed_triples.append(T)
    _service(store).materialize_inferred(result)
    assert calls == ["insert", "delete"]


def test_duplicate_removals_are_collapsed():
    store = MagicMock()
    result = ReasoningResult()
    result.removed_triples.extend([T, dict(T)])
    _service(store).materialize_inferred(result)
    args, _ = store.delete_triples.call_args
    assert len(args[1]) == 1


def test_insert_count_is_returned_not_the_removal_count():
    store = MagicMock()
    store.insert_triples.return_value = 3
    store.delete_triples.return_value = 7
    result = ReasoningResult()
    result.inferred_triples.append(InferredTriple("s", "p", "o", "test"))
    result.removed_triples.append(T)
    assert _service(store).materialize_inferred(result) == 3


def test_no_store_is_a_no_op():
    result = ReasoningResult()
    result.removed_triples.append(T)
    assert _service(None).materialize_inferred(result) == 0


T2 = {"subject": "http://e/m2", "predicate": "http://e/p", "object": "http://e/X"}


def test_materialize_result_reports_inserted_and_hidden_counts():
    store = MagicMock()
    store.insert_triples.return_value = 1
    store.delete_triples.return_value = 2
    result = ReasoningResult(
        inferred_triples=[InferredTriple(subject="http://e/a", predicate="http://e/p", object="http://e/b", provenance="sparql:r")],
        removed_triples=[T, T2],
    )
    assert _service(store).materialize_result(result) == (1, 2)


def test_materialize_result_without_a_store_is_a_no_op():
    result = ReasoningResult(removed_triples=[T])
    assert _service(None).materialize_result(result) == (0, 0)


def test_full_reasoning_reports_the_triples_a_removal_rule_hides():
    """A removal-only run must not read as "no findings" (removed_count is surfaced)."""
    svc = _service(MagicMock())
    svc.run_sparql_rules = lambda rule_names=None: ReasoningResult(removed_triples=[T, T2, T])
    result = svc.run_full_reasoning(
        {"tbox": False, "if_then": False, "graph": False, "sparql_rules": True}
    )
    assert result.stats["sparql_rules_removed_count"] == 3
    assert result.stats["total_removed"] == 2  # distinct triples
    assert result.stats["total_inferred"] == 0



def _cache_calls(monkeypatch, *, ready=True):
    from back.core.graphdb.SearchCachePolicy import SearchCachePolicy

    calls = []
    monkeypatch.setattr(SearchCachePolicy, "graph_cache_is_ready", staticmethod(lambda d: ready))
    monkeypatch.setattr(
        SearchCachePolicy,
        "refresh_graph_cache_for_triples",
        staticmethod(lambda store, table, domain, triples, *, was_ready: calls.append((table, triples, was_ready))),
    )
    return calls


def _store_writing(inserted=0, hidden=0):
    store = MagicMock()
    store.insert_triples.return_value = inserted
    store.delete_triples.return_value = hidden
    return store


def test_hidden_triples_refresh_the_cache_for_those_triples_only(monkeypatch):
    """Explorer reads the cache: a hide updates the rows of the hidden triples."""
    calls = _cache_calls(monkeypatch)
    _service(_store_writing(hidden=1)).materialize_result(ReasoningResult(removed_triples=[T]))
    assert calls == [("graph", [T], True)]


def test_insert_and_hide_refresh_the_cache_once_with_both(monkeypatch):
    calls = _cache_calls(monkeypatch)
    inferred = InferredTriple("http://e/a", "http://e/p", "http://e/b", "sparql:r")
    result = ReasoningResult(inferred_triples=[inferred], removed_triples=[T])
    _service(_store_writing(inserted=1, hidden=1)).materialize_result(result)
    assert len(calls) == 1
    assert calls[0][1] == [
        {"subject": "http://e/a", "predicate": "http://e/p", "object": "http://e/b"},
        T,
    ]


def test_cache_state_is_read_before_the_write(monkeypatch):
    """A hide marks the cache pending; the pre-write state decides scoped vs full."""
    calls = _cache_calls(monkeypatch, ready=False)
    _service(_store_writing(hidden=1)).materialize_result(ReasoningResult(removed_triples=[T]))
    assert calls[0][2] is False


def test_nothing_written_leaves_the_cache_alone(monkeypatch):
    calls = _cache_calls(monkeypatch)
    _service(_store_writing()).materialize_result(ReasoningResult(removed_triples=[T]))
    assert calls == []
