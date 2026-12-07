"""RegistryService PUBLISHED-resolution tests.

Exercises the lifecycle-aware resolvers introduced with the domain
status lifecycle: ``find_published_version``, ``load_published_domain_data``
and ``set_version_status``, using the in-memory fake store.
"""

from back.objects.registry import RegistryCfg, RegistryService
from back.objects.registry.PublishExclusivity import PublishExclusivity
from back.objects.registry.read_version_selection import load_read_domain_data

from tests.units.registry.test_registry_store import _InMemoryStore


def _svc():
    cfg = RegistryCfg(catalog="c", schema="s", volume="v")
    return RegistryService(cfg, uc=None, store=_InMemoryStore())


def _write(svc, folder, version, status):
    svc._store.write_version(
        folder, version, {"info": {"name": folder, "status": status}}
    )


def test_find_published_returns_latest_published():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "DRAFT")
    _write(svc, "demo", "3", "PUBLISHED")

    ver, data = svc.find_published_version("demo")
    assert ver == "3"
    assert data["info"]["status"] == "PUBLISHED"


def test_find_published_none_when_no_published():
    svc = _svc()
    _write(svc, "demo", "1", "DRAFT")
    _write(svc, "demo", "2", "IN-REVIEW")

    ver, data = svc.find_published_version("demo")
    assert ver is None
    assert data == {}


def test_load_published_domain_data_no_fallback():
    svc = _svc()
    _write(svc, "demo", "1", "DRAFT")

    ok, data, ver, err = svc.load_published_domain_data("demo")
    assert ok is False
    assert ver == ""
    assert "PUBLISHED" in err


def test_load_published_domain_data_returns_published():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "DRAFT")

    ok, data, ver, err = svc.load_published_domain_data("demo")
    assert ok is True
    assert ver == "1"
    assert err == ""


def test_read_domain_data_prefers_the_highest_published_over_a_newer_draft():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "PUBLISHED")
    _write(svc, "demo", "3", "DRAFT")

    ok, data, ver, err = load_read_domain_data(svc, "demo")
    assert (ok, ver, err) == (True, "2", "")
    assert data["info"]["status"] == "PUBLISHED"


def test_read_domain_data_falls_back_to_the_latest_draft():
    svc = _svc()
    _write(svc, "demo", "1", "DRAFT")
    _write(svc, "demo", "2", "IN-REVIEW")
    _write(svc, "demo", "3", "DRAFT")

    ok, data, ver, err = load_read_domain_data(svc, "demo")
    assert (ok, ver, err) == (True, "3", "")
    assert data["info"]["status"] == "DRAFT"


def test_read_domain_data_without_versions_is_an_error():
    ok, data, ver, err = load_read_domain_data(_svc(), "missing")
    assert ok is False
    assert data == {}
    assert "No versions" in err


def test_read_domain_data_reads_only_the_chosen_document():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "DRAFT")
    reads = []
    original = svc.read_version

    def spy(folder, version, include_simulations=True):
        reads.append(version)
        return original(folder, version, include_simulations=include_simulations)

    svc.read_version = spy
    ok, _, ver, _ = load_read_domain_data(svc, "demo")
    assert (ok, ver) == (True, "1")
    assert reads == ["1"]


def test_find_mcp_version_is_published_alias():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    assert svc.find_mcp_version("demo") == svc.find_published_version("demo")


def test_set_version_status_delegates_to_store():
    svc = _svc()
    _write(svc, "demo", "1", "DRAFT")
    ok, msg = svc.set_version_status("demo", "1", "IN-REVIEW")
    assert ok, msg
    _, data, _ = svc.read_version("demo", "1")
    assert data["info"]["status"] == "IN-REVIEW"


def test_load_published_domain_data_cached_serves_from_cache():
    from back.objects.registry.registry_cache import invalidate_registry_cache

    invalidate_registry_cache()
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")

    ok, _data, ver, err = svc.load_published_domain_data_cached("demo")
    assert ok and ver == "1" and err == ""

    # Directly mutate the store without going through the service (so no
    # cache invalidation) — the cached result must still be served.
    svc._store.write_version(
        "demo", "2", {"info": {"name": "demo", "status": "PUBLISHED"}}
    )
    ok2, _d2, ver2, _e2 = svc.load_published_domain_data_cached("demo")
    assert ver2 == "1"  # cache hit, not the new v2

    # A version write *through the service* invalidates the cache.
    svc.write_version("demo", "3", {"info": {"name": "demo", "status": "PUBLISHED"}})
    ok3, _d3, ver3, _e3 = svc.load_published_domain_data_cached("demo")
    assert ver3 == "3"
    invalidate_registry_cache()


def test_list_mcp_domains_includes_draft_only_domains():
    from back.objects.registry.registry_cache import invalidate_registry_cache

    invalidate_registry_cache()
    svc = _svc()
    _write(svc, "pub", "1", "PUBLISHED")
    _write(svc, "draft_only", "1", "DRAFT")

    ok, items, _ = svc.list_mcp_domains()
    assert ok
    names = {d["name"] for d in items}
    assert names == {"pub", "draft_only"}
    invalidate_registry_cache()


def test_list_mcp_domains_reports_latest_published_graph_backend():
    svc = _svc()
    svc.list_domain_details_cached = lambda: (
        True,
        [
            {
                "name": "ontology_only",
                "description": "Ontology without a graph",
                "versions": [
                    {
                        "version": "2",
                        "status": "PUBLISHED",
                        "graph_backend": "none",
                        "last_build": "",
                    },
                    {
                        "version": "1",
                        "status": "PUBLISHED",
                        "graph_backend": "lakebase",
                        "last_build": "2026-08-01T00:00:00Z",
                    },
                ],
            }
        ],
        "",
    )

    ok, items, _ = svc.list_mcp_domains()

    assert ok
    assert items[0]["graph_backend"] == "none"
    assert items[0]["has_graph"] is False


# ---------------------------------------------------------------------------
# Exclusive publish: a context has at most one PUBLISHED version
# ---------------------------------------------------------------------------


def _statuses(svc, folder="demo"):
    return {v: svc.get_version_status(folder, v) for v in svc.list_versions_sorted(folder)}


def test_publishing_demotes_the_previous_published_version_to_draft():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "IN-REVIEW")
    _write(svc, "demo", "3", "DRAFT")

    ok, msg = svc.set_version_status("demo", "2", "PUBLISHED")

    assert ok, msg
    assert _statuses(svc) == {"1": "DRAFT", "2": "PUBLISHED", "3": "DRAFT"}
    assert svc.find_published_version("demo")[0] == "2"


def test_publishing_heals_legacy_contexts_holding_several_published_versions():
    svc = _svc()
    for v in ("1", "2", "3"):
        _write(svc, "demo", v, "PUBLISHED")
    _write(svc, "demo", "4", "IN-REVIEW")

    ok, _ = svc.set_version_status("demo", "4", "PUBLISHED")

    assert ok
    assert _statuses(svc) == {
        "1": "DRAFT", "2": "DRAFT", "3": "DRAFT", "4": "PUBLISHED",
    }


def test_publishing_leaves_other_contexts_untouched():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "other", "1", "PUBLISHED")
    _write(svc, "demo", "2", "IN-REVIEW")

    svc.set_version_status("demo", "2", "PUBLISHED")

    assert _statuses(svc, "other") == {"1": "PUBLISHED"}


def test_superseded_version_is_audited_and_its_serve_state_reset():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "IN-REVIEW")
    stamps = []
    svc._store.stamp_serve_state = lambda folder, version, **kw: (
        stamps.append((folder, version, kw)) or (True, "")
    )

    svc.set_version_status("demo", "2", "PUBLISHED")

    assert stamps == [("demo", "1", {"serve_status": "not_served", "serve_error": ""})]
    (event,) = [e for e in svc._store._review_events if e["version"] == "1"]
    assert (event["action"], event["from_status"], event["to_status"]) == (
        "reopened", "PUBLISHED", "DRAFT",
    )
    assert "version 2" in event["comment"]
    assert event["meta"] == {"source": "superseded", "superseded_by": "2"}


def test_a_failed_audit_or_stamp_never_fails_the_publish():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "IN-REVIEW")

    def boom(*_a, **_kw):
        raise RuntimeError("down")

    svc._store.stamp_serve_state = boom

    ok, _ = svc.set_version_status("demo", "2", "PUBLISHED")

    assert ok
    assert _statuses(svc) == {"1": "DRAFT", "2": "PUBLISHED"}


def test_others_excludes_the_given_version():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "PUBLISHED")
    _write(svc, "demo", "3", "DRAFT")

    assert PublishExclusivity.others(svc, "demo", "2") == ["1"]
    assert sorted(PublishExclusivity.others(svc, "demo", "3")) == ["1", "2"]


def test_non_published_status_changes_do_not_touch_other_versions():
    svc = _svc()
    _write(svc, "demo", "1", "PUBLISHED")
    _write(svc, "demo", "2", "DRAFT")

    svc.set_version_status("demo", "2", "IN-REVIEW")

    assert _statuses(svc) == {"1": "PUBLISHED", "2": "IN-REVIEW"}
