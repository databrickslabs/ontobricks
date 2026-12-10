"""GlobalConfigService must not pin the empty template after a failed read.

The Lakebase store swallows a connection error and returns ``{}``. Caching that
for the whole TTL made every consumer see an empty ``graph_engine_config``
(wrong Lakebase graph schema -> "Graph <name> does not exist" in the Explorer).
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


def _store(*payloads):
    store = MagicMock()
    store.backend = "lakebase"
    store.load_global_config.side_effect = list(payloads)
    return store


def _load(svc, store, **kw):
    with patch.object(svc, "_store_for", return_value=store):
        return svc.load("h", "t", CFG, **kw)


def test_failed_read_is_not_cached_for_the_full_ttl(monkeypatch):
    svc = GlobalConfigService()
    store = _store({}, GOOD)
    clock = [1000.0]
    monkeypatch.setattr(gcs_module.time, "time", lambda: clock[0])

    assert _load(svc, store)["graph_engine_config"] == {}

    # Past the short retry window (far below the 300 s TTL) the store is re-read.
    clock[0] += gcs_module._EMPTY_RETRY_S + 1
    assert _load(svc, store)["graph_engine_config"] == GOOD["graph_engine_config"]


def test_failed_read_is_not_retried_on_every_call(monkeypatch):
    svc = GlobalConfigService()
    store = _store({}, GOOD)
    clock = [1000.0]
    monkeypatch.setattr(gcs_module.time, "time", lambda: clock[0])

    _load(svc, store)
    clock[0] += 1
    _load(svc, store)

    assert store.load_global_config.call_count == 1


def test_stale_config_is_served_when_the_store_returns_nothing(monkeypatch):
    svc = GlobalConfigService()
    store = _store(GOOD, {})
    clock = [1000.0]
    monkeypatch.setattr(gcs_module.time, "time", lambda: clock[0])

    assert _load(svc, store) == GOOD
    clock[0] += gcs_module._CACHE_TTL + 1

    assert _load(svc, store) == GOOD


def test_force_bypasses_the_retry_window(monkeypatch):
    svc = GlobalConfigService()
    store = _store({}, GOOD)
    monkeypatch.setattr(gcs_module.time, "time", lambda: 1000.0)

    _load(svc, store)

    assert _load(svc, store, force=True) == GOOD
