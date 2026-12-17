"""GlobalConfigService must not pin the empty template after a failed read.

The Lakebase store raises on a read error (it no longer returns ``{}``). A
failed read must never be cached as "no config", and a save must never merge
its updates into the cache or the empty template when the stored config could
not be read: that overwrites the saved settings (issue #319).
"""

import sys
from unittest.mock import MagicMock, patch

import pytest

from back.objects.session.GlobalConfigService import GlobalConfigService

# The package re-exports the class under the module's name, so fetch the module.
gcs_module = sys.modules[GlobalConfigService.__module__]

pytestmark = pytest.mark.unit

CFG = {"catalog": "c", "schema": "s", "volume": "v"}
GOOD = {"version": 1, "graph_engine_config": {"lakebase": {"schema": "graph_sc"}}}
DOWN = RuntimeError("compute waking from scale-to-zero")


def _store(*payloads):
    """Store double: each payload is returned, or raised when it is an exception."""
    store = MagicMock()
    store.backend = "lakebase"
    store.load_global_config.side_effect = list(payloads)
    store.save_global_config.return_value = (True, "ok")
    return store


def _load(svc, store, **kw):
    with patch.object(svc, "_store_for", return_value=store):
        return svc.load("h", "t", CFG, **kw)


def _save(svc, store, updates):
    with patch.object(svc, "_store_for", return_value=store):
        return svc._save("h", "t", CFG, updates)


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(gcs_module.time, "time", lambda: now[0])
    return now


@pytest.fixture
def sleeps(monkeypatch):
    calls: list[float] = []
    monkeypatch.setattr(gcs_module.time, "sleep", lambda s: calls.append(s))
    return calls


@pytest.fixture
def cold_start_pauses(monkeypatch):
    """Re-enable the cold-start pauses (the autouse conftest fixture disables them)."""
    monkeypatch.setattr(gcs_module, "_COLD_START_RETRY_DELAYS_S", (1.0, 2.0))


def test_failed_read_is_not_cached_for_the_full_ttl(clock):
    svc = GlobalConfigService()
    store = _store(DOWN, GOOD)

    assert _load(svc, store)["graph_engine_config"] == {}

    # Past the short retry window (far below the 300 s TTL) the store is re-read.
    clock[0] += gcs_module._EMPTY_RETRY_S + 1
    assert _load(svc, store)["graph_engine_config"] == GOOD["graph_engine_config"]


def test_failed_read_is_not_retried_on_every_call(clock):
    svc = GlobalConfigService()
    store = _store(DOWN, GOOD)

    _load(svc, store)
    clock[0] += 1
    _load(svc, store)

    assert store.load_global_config.call_count == 1


def test_stale_config_is_served_when_the_store_fails(clock):
    svc = GlobalConfigService()
    store = _store(GOOD, DOWN)

    assert _load(svc, store) == GOOD
    clock[0] += gcs_module._CACHE_TTL + 1

    assert _load(svc, store) == GOOD


def test_force_bypasses_the_retry_window(clock):
    svc = GlobalConfigService()
    store = _store(DOWN, GOOD)

    _load(svc, store)

    assert _load(svc, store, force=True) == GOOD


def test_cold_start_retries_the_first_read(clock, sleeps, cold_start_pauses):
    svc = GlobalConfigService()
    store = _store(DOWN, DOWN, GOOD)

    assert _load(svc, store) == GOOD
    assert sleeps == [1.0, 2.0]


def test_cold_start_gives_up_then_fails_fast(clock, sleeps, cold_start_pauses):
    svc = GlobalConfigService()
    store = _store(DOWN, DOWN, DOWN)

    assert _load(svc, store)["graph_engine_config"] == {}
    assert sleeps == [1.0, 2.0]
    assert store.load_global_config.call_count == 3

    # Inside the retry window the store is not hit again, and no pause is taken.
    clock[0] += 1
    _load(svc, store)
    assert store.load_global_config.call_count == 3
    assert sleeps == [1.0, 2.0]


def test_warm_failure_does_not_pause(clock, sleeps, cold_start_pauses):
    svc = GlobalConfigService()
    store = _store(GOOD, DOWN)

    assert _load(svc, store) == GOOD
    clock[0] += gcs_module._CACHE_TTL + 1

    assert _load(svc, store) == GOOD
    assert sleeps == []


def test_save_refuses_when_the_stored_config_cannot_be_read(clock):
    svc = GlobalConfigService()
    store = _store(DOWN)

    ok, msg = _save(svc, store, {"warehouse_id": "w"})

    assert ok is False
    assert msg == gcs_module._UNREADABLE_MSG
    store.save_global_config.assert_not_called()


def test_save_refuses_to_merge_into_a_stale_cache(clock):
    svc = GlobalConfigService()
    store = _store(GOOD, DOWN)
    assert _load(svc, store) == GOOD
    clock[0] += gcs_module._CACHE_TTL + 1

    ok, _ = _save(svc, store, {"warehouse_id": "w"})

    assert ok is False
    store.save_global_config.assert_not_called()


def test_save_merges_into_the_freshly_read_config(clock):
    svc = GlobalConfigService()
    store = _store(GOOD)

    ok, _ = _save(svc, store, {"warehouse_id": "w"})

    assert ok is True
    saved = store.save_global_config.call_args.args[0]
    assert saved["graph_engine_config"] == GOOD["graph_engine_config"]
    assert saved["warehouse_id"] == "w"
