"""Tests for back.objects.registry.RegistryService — RegistryCfg and RegistryService.

Lakebase is the only registry backend since v0.4.0 — the tests cover
config resolution, path builders (UC Volume side, for binary artefacts
only), domain/version CRUD wiring, and the scheduler's bootstrap-time
``RegistryCfg`` serialisation.
"""

import json
from unittest.mock import MagicMock, call, patch

import pytest

from back.core.errors import ConflictError, InfrastructureError
from back.objects.registry.RegistryCfg import RegistryCfg, _DEFAULT_VOLUME
from back.objects.registry.RegistryService import (
    RegistryService,
    _DOMAINS_FOLDER,
    _LEGACY_DOMAINS_FOLDER,
)


# ------------------------------------------------------------------ helpers


def _make_domain(registry=None, host="", token=""):
    domain = MagicMock()
    domain.settings = {"registry": registry or {}}
    domain.databricks = {"host": host, "token": token}
    return domain


def _make_settings(**overrides):
    defaults = {
        "registry_catalog": "env_cat",
        "registry_schema": "env_sch",
        "registry_volume": "",
        "registry_volume_path": "",
        "lakebase_schema": "ontobricks_registry",
        "lakebase_database": "",
        "databricks_host": "https://host.databricks.com",
        "databricks_token": "tok-123",
    }
    defaults.update(overrides)
    s = MagicMock()
    for k, v in defaults.items():
        setattr(s, k, v)
    return s


def _make_uc():
    return MagicMock()


def _make_svc(cfg=None, uc=None, store=None):
    """Build a RegistryService with a mocked store + domains folder pre-resolved.

    Avoids touching Lakebase from RegistryService construction.
    """
    svc = RegistryService(cfg or CFG, uc or _make_uc(), store=store or MagicMock())
    svc._resolved_domains_folder = _DOMAINS_FOLDER
    return svc


CFG = RegistryCfg(catalog="cat", schema="sch", volume="vol")


# ==================================================================
# RegistryCfg
# ==================================================================


class TestRegistryCfgConstruction:
    def test_direct(self):
        c = RegistryCfg(catalog="a", schema="b", volume="c")
        assert c.catalog == "a"
        assert c.schema == "b"
        assert c.volume == "c"

    def test_is_frozen(self):
        c = RegistryCfg(catalog="a", schema="b", volume="c")
        with pytest.raises(AttributeError):
            c.catalog = "x"

    def test_from_dict_full(self):
        c = RegistryCfg.from_dict({"catalog": "x", "schema": "y", "volume": "z"})
        assert c == RegistryCfg("x", "y", "z")

    def test_from_dict_defaults_volume(self):
        c = RegistryCfg.from_dict({"catalog": "x", "schema": "y"})
        assert c.volume == _DEFAULT_VOLUME

    def test_from_dict_empty_volume_gets_default(self):
        c = RegistryCfg.from_dict({"catalog": "x", "schema": "y", "volume": ""})
        assert c.volume == _DEFAULT_VOLUME

    def test_from_dict_empty(self):
        c = RegistryCfg.from_dict({})
        assert c.catalog == ""
        assert c.schema == ""
        assert c.volume == _DEFAULT_VOLUME


class TestRegistryCfgFromDomain:
    """Resolution order for ``RegistryCfg.from_domain``.

    Each test patches ``fetch_lakebase_registry_triplet`` so the unit
    suite stays hermetic — the live Lakebase round-trip is covered by
    the integration suite.
    """

    @staticmethod
    def _patch_no_lakebase_row(monkeypatch):
        from back.objects.registry.store.lakebase import store as _lb_store

        monkeypatch.setattr(
            _lb_store,
            "fetch_lakebase_registry_triplet",
            lambda schema, database="": None,
        )

    def test_uses_session_registry(self, monkeypatch):
        self._patch_no_lakebase_row(monkeypatch)
        domain = _make_domain(
            registry={"catalog": "s_cat", "schema": "s_sch", "volume": "s_vol"}
        )
        settings = _make_settings(
            registry_catalog="", registry_schema="", registry_volume=""
        )
        c = RegistryCfg.from_domain(domain, settings)
        assert c.catalog == "s_cat"
        assert c.schema == "s_sch"
        assert c.volume == "s_vol"

    def test_settings_override_legacy_session_registry(self, monkeypatch):
        """Configured env must beat the seeded session ``OntoBricksRegistry``."""
        self._patch_no_lakebase_row(monkeypatch)
        domain = _make_domain(
            registry={
                "catalog": "",
                "schema": "",
                "volume": "OntoBricksRegistry",
            }
        )
        settings = _make_settings(
            registry_catalog="wl_internal",
            registry_schema="ontobricks_registry",
            registry_volume="ontology",
        )
        c = RegistryCfg.from_domain(
            domain, settings, prefer_volume_binding=True
        )
        assert c.catalog == "wl_internal"
        assert c.schema == "ontobricks_registry"
        assert c.volume == "ontology"

    def test_custom_session_volume_survives_default_settings_volume(
        self, monkeypatch
    ):
        """Pydantic default ``OntoBricksRegistry`` must not hide a UI volume."""
        self._patch_no_lakebase_row(monkeypatch)
        domain = _make_domain(
            registry={"catalog": "s_cat", "schema": "s_sch", "volume": "s_vol"}
        )
        settings = _make_settings(
            registry_catalog="",
            registry_schema="",
            registry_volume=_DEFAULT_VOLUME,
        )
        c = RegistryCfg.from_domain(domain, settings)
        assert c.catalog == "s_cat"
        assert c.schema == "s_sch"
        assert c.volume == "s_vol"

    def test_falls_back_to_settings(self, monkeypatch):
        self._patch_no_lakebase_row(monkeypatch)
        domain = _make_domain(registry={})
        settings = _make_settings(
            registry_catalog="env_c", registry_schema="env_s", registry_volume="env_v"
        )
        c = RegistryCfg.from_domain(domain, settings)
        assert c.catalog == "env_c"
        assert c.schema == "env_s"
        assert c.volume == "env_v"

    def test_empty_volume_defaults(self, monkeypatch):
        self._patch_no_lakebase_row(monkeypatch)
        domain = _make_domain(registry={})
        settings = _make_settings(registry_volume="")
        c = RegistryCfg.from_domain(domain, settings)
        assert c.volume == _DEFAULT_VOLUME

    def test_registry_volume_path_overrides_session(self, monkeypatch):
        self._patch_no_lakebase_row(monkeypatch)
        domain = _make_domain(
            registry={"catalog": "wrong", "schema": "wrong", "volume": "wrong_vol"},
        )
        settings = _make_settings(
            registry_volume_path="/Volumes/benoit_cayla/ontobricks_deployed/registry",
        )
        c = RegistryCfg.from_domain(domain, settings)
        assert c.catalog == "benoit_cayla"
        assert c.schema == "ontobricks_deployed"
        assert c.volume == "registry"

    def test_lakebase_overrides_survive_volume_binding(self, monkeypatch):
        """Lakebase schema/database saved in the Settings UI must
        survive on a Databricks Apps deployment with a bound Volume."""
        self._patch_no_lakebase_row(monkeypatch)
        domain = _make_domain(
            registry={
                "lakebase_schema": "custom_schema",
                "lakebase_database": "custom_db",
            },
        )
        settings = _make_settings(
            registry_volume_path="/Volumes/benoit_cayla/ontobricks_deployed/registry",
            lakebase_schema="env_schema",
            lakebase_database="env_db",
        )
        c = RegistryCfg.from_domain(domain, settings)
        assert c.lakebase_schema == "custom_schema"
        assert c.lakebase_database == "custom_db"


class TestRegistryCfgFromDomainLakebaseRow:
    """``RegistryCfg.from_domain`` reads the catalog/schema/volume
    triplet from the Lakebase ``registries`` row when no Apps Volume
    path is injected; when both are present, the Volume binding wins.
    """

    def test_volume_binding_overrides_lakebase_row_triplet(self, monkeypatch):
        from back.objects.registry.store.lakebase import store as _lb_store

        monkeypatch.setattr(
            _lb_store,
            "fetch_lakebase_registry_triplet",
            lambda schema, database="": ("benoit_cayla", "ontobricks", "OntoBricksRegistry"),
        )
        domain = _make_domain(registry={})
        settings = _make_settings(
            registry_volume_path="/Volumes/benoit_cayla/ontobricks_deployed/registry",
        )
        c = RegistryCfg.from_domain(domain, settings)
        assert c.catalog == "benoit_cayla"
        assert c.schema == "ontobricks_deployed"
        assert c.volume == "registry"

    def test_lakebase_unreachable_falls_back_to_volume_binding(self, monkeypatch):
        from back.objects.registry.store.lakebase import store as _lb_store

        monkeypatch.setattr(
            _lb_store,
            "fetch_lakebase_registry_triplet",
            lambda schema, database="": None,
        )
        domain = _make_domain(registry={})
        settings = _make_settings(
            registry_volume_path="/Volumes/benoit_cayla/ontobricks_deployed/registry",
        )
        c = RegistryCfg.from_domain(domain, settings)
        assert c.catalog == "benoit_cayla"
        assert c.schema == "ontobricks_deployed"
        assert c.volume == "registry"

    def test_prefer_volume_binding_skips_lakebase_row(self, monkeypatch):
        """Initialize path: ``prefer_volume_binding=True`` must bypass
        the cached ``registries`` row so a re-bind + re-init cycle
        propagates the new triplet into Lakebase.
        """
        from back.objects.registry.store.lakebase import store as _lb_store

        called = {"yes": False}

        def _spy(schema, database=""):
            called["yes"] = True
            return ("benoit_cayla", "ontobricks", "OntoBricksRegistry")

        monkeypatch.setattr(_lb_store, "fetch_lakebase_registry_triplet", _spy)
        domain = _make_domain(registry={})
        settings = _make_settings(
            registry_volume_path=(
                "/Volumes/benoit_cayla/ontobricks_deployed_test/registry_test"
            ),
        )
        c = RegistryCfg.from_domain(
            domain, settings, prefer_volume_binding=True
        )
        assert called["yes"] is False
        assert c.catalog == "benoit_cayla"
        assert c.schema == "ontobricks_deployed_test"
        assert c.volume == "registry_test"

    def test_lakebase_database_override_passed_to_triplet_probe(self, monkeypatch):
        from back.objects.registry.store.lakebase import store as _lb_store

        captured = {}

        def _spy(schema, database=""):
            captured["schema"] = schema
            captured["database"] = database
            return ("c1", "s1", "v1")

        monkeypatch.setattr(_lb_store, "fetch_lakebase_registry_triplet", _spy)
        domain = _make_domain(
            registry={
                "lakebase_schema": "custom_schema",
                "lakebase_database": "custom_db",
            }
        )
        settings = _make_settings(
            registry_volume_path="/Volumes/benoit_cayla/ontobricks_deployed/registry",
        )
        RegistryCfg.from_domain(domain, settings)
        assert captured == {"schema": "custom_schema", "database": "custom_db"}


class TestRegistryCfgHelpers:
    def test_is_configured_true(self):
        assert RegistryCfg("a", "b", "c").is_configured is True

    def test_is_configured_missing_catalog(self):
        assert RegistryCfg("", "b", "c").is_configured is False

    def test_is_configured_missing_schema(self):
        assert RegistryCfg("a", "", "c").is_configured is False

    def test_is_configured_missing_volume(self):
        assert RegistryCfg("a", "b", "").is_configured is False

    def test_as_dict(self):
        c = RegistryCfg("x", "y", "z")
        assert c.as_dict() == {
            "catalog": "x",
            "schema": "y",
            "volume": "z",
            "lakebase_schema": "ontobricks_registry",
            "lakebase_database": "",
        }

    def test_as_dict_roundtrip(self):
        c = RegistryCfg("a", "b", "c")
        assert RegistryCfg.from_dict(c.as_dict()) == c


# ==================================================================
# RegistryService — path builders (UC Volume side, for binary artefacts)
# ==================================================================


class TestPathBuilders:
    def _svc(self, cfg=CFG):
        return _make_svc(cfg)

    def test_volume_root(self):
        assert self._svc().volume_root() == "/Volumes/cat/sch/vol"

    def test_domains_path(self):
        assert self._svc().domains_path() == "/Volumes/cat/sch/vol/domains"

    def test_domain_path(self):
        assert (
            self._svc().domain_path("my_proj") == "/Volumes/cat/sch/vol/domains/my_proj"
        )

    def test_version_path(self):
        assert self._svc().version_path("p", "3") == "/Volumes/cat/sch/vol/domains/p/V3"


class TestResolveDomainsFolderFallback:
    """Backward-compatible folder resolution (domains/ vs legacy projects/)
    for the UC Volume side that still holds binary artefacts.
    """

    def test_prefers_domains_folder(self):
        uc = _make_uc()
        uc.list_directory.return_value = (True, [], "")
        svc = RegistryService(CFG, uc, store=MagicMock())
        assert svc.domains_path().endswith("/domains")

    def test_falls_back_to_projects_folder(self):
        uc = _make_uc()
        uc.list_directory.side_effect = [
            (False, [], "not found"),
            (True, [], ""),
        ]
        svc = RegistryService(CFG, uc, store=MagicMock())
        assert svc.domains_path().endswith("/projects")

    def test_defaults_to_domains_when_neither_exists(self):
        uc = _make_uc()
        uc.list_directory.side_effect = [
            (False, [], "not found"),
            (False, [], "not found"),
        ]
        svc = RegistryService(CFG, uc, store=MagicMock())
        assert svc.domains_path().endswith("/domains")

    def test_resolution_is_cached(self):
        uc = _make_uc()
        uc.list_directory.return_value = (True, [], "")
        svc = RegistryService(CFG, uc, store=MagicMock())
        svc.domains_path()
        svc.domains_path()
        assert uc.list_directory.call_count == 1


# ==================================================================
# RegistryService — lifecycle (initialize / is_initialized)
# ==================================================================


class TestIsInitialized:
    def test_delegates_to_store(self):
        store = MagicMock()
        store.is_initialized.return_value = True
        svc = _make_svc(store=store)
        assert svc.is_initialized() is True
        store.is_initialized.assert_called_once()


class TestInitialize:
    """``initialize`` ensures the binary UC Volume exists *and*
    forwards to the Lakebase store's ``initialize``.
    """

    @staticmethod
    def _cfg():
        return RegistryCfg(
            catalog="benoit_cayla",
            schema="ontobricks_deployed_test",
            volume="registry_test",
            lakebase_schema="ontobricks_registry",
        )

    def test_creates_volume_when_missing_and_initialises_store(self):
        store = MagicMock()
        store.initialize.return_value = (
            True,
            "Lakebase registry initialized at host/db (schema=ontobricks_registry)",
        )
        client = MagicMock()
        client.list_volumes.return_value = []
        client.create_volume.return_value = True

        svc = RegistryService(self._cfg(), _make_uc(), store=store)
        ok, msg = svc.initialize(client)

        assert ok is True
        client.list_volumes.assert_called_once_with(
            "benoit_cayla", "ontobricks_deployed_test"
        )
        client.create_volume.assert_called_once_with(
            "benoit_cayla", "ontobricks_deployed_test", "registry_test"
        )
        store.initialize.assert_called_once_with()
        assert "Lakebase registry initialized" in msg
        assert (
            "Created binary volume "
            "benoit_cayla.ontobricks_deployed_test.registry_test"
        ) in msg

    def test_skips_creation_when_volume_already_exists(self):
        store = MagicMock()
        store.initialize.return_value = (True, "Lakebase registry initialized")
        client = MagicMock()
        client.list_volumes.return_value = ["registry_test"]

        svc = RegistryService(self._cfg(), _make_uc(), store=store)
        ok, msg = svc.initialize(client)

        assert ok is True
        client.create_volume.assert_not_called()
        assert "already exists" in msg

    def test_volume_creation_failure_warns_but_still_initialises_schema(self):
        store = MagicMock()
        store.initialize.return_value = (True, "Lakebase registry initialized")
        client = MagicMock()
        client.list_volumes.return_value = []
        client.create_volume.return_value = False

        svc = RegistryService(self._cfg(), _make_uc(), store=store)
        ok, msg = svc.initialize(client)

        assert ok is True
        store.initialize.assert_called_once_with()
        assert "WARNING" in msg
        assert "CREATE VOLUME" in msg
        assert "registry_test" in msg

    def test_volume_probe_exception_is_reported_not_swallowed(self):
        store = MagicMock()
        store.initialize.return_value = (True, "Lakebase registry initialized")
        client = MagicMock()
        client.list_volumes.side_effect = RuntimeError("uc 503")

        svc = RegistryService(self._cfg(), _make_uc(), store=store)
        ok, msg = svc.initialize(client)

        assert ok is True
        store.initialize.assert_called_once_with()
        assert "WARNING" in msg
        assert "uc 503" in msg


# ==================================================================
# RegistryService — domain CRUD (delegates to store)
# ==================================================================


class TestListDomains:
    def test_delegates_to_store(self):
        store = MagicMock()
        store.list_domain_folders.return_value = (True, ["a", "b"], "")
        svc = _make_svc(store=store)

        ok, names, _ = svc.list_domains()
        assert ok is True
        assert names == ["a", "b"]
        store.list_domain_folders.assert_called_once()


def _latest_ontologies(classes_by_domain):
    """``store.list_latest_ontologies`` rows for ``{domain: classes}``."""
    return [
        {"name": name, "ontology": {"base_uri": f"http://x/{name}", "classes": classes}}
        for name, classes in classes_by_domain.items()
    ]


class TestListAllBridges:
    """``list_all_bridges`` reads every latest ontology in one store call: no
    per-domain version listing, document read, or UC Volume listing."""

    def test_reads_all_domains_in_one_store_call(self):
        uc = _make_uc()
        uc.list_directory.side_effect = AssertionError(
            "list_all_bridges must not enumerate domains via _uc"
        )
        store = MagicMock()
        bridge = {
            "target_domain": "other",
            "target_class_name": "T",
            "target_class_uri": "http://x/other#T",
            "label": "rel",
        }
        store.list_latest_ontologies.return_value = (True, _latest_ontologies({
            "proj_a": [{"name": "C", "uri": "http://x/proj_a#C", "bridges": [bridge]}],
            "proj_b": [{"name": "C", "uri": "http://x/proj_b#C", "bridges": [bridge]}],
        }), "")
        svc = _make_svc(uc=uc, store=store)

        ok, result, _ = svc.list_all_bridges()

        assert ok is True
        assert [d["name"] for d in result] == ["proj_a", "proj_b"]
        assert [d["base_uri"] for d in result] == ["http://x/proj_a", "http://x/proj_b"]
        assert all(d["bridges"] for d in result)
        store.list_latest_ontologies.assert_called_once_with(folders=None)
        store.list_versions.assert_not_called()
        store.read_version.assert_not_called()

    def test_domains_filter_is_forwarded_to_the_store(self):
        store = MagicMock()
        store.list_latest_ontologies.return_value = (True, [], "")

        _make_svc(store=store).list_all_bridges(["proj_a"])

        store.list_latest_ontologies.assert_called_once_with(folders=["proj_a"])

    def test_store_failure_is_reported(self):
        store = MagicMock()
        store.list_latest_ontologies.return_value = (False, [], "down")

        assert _make_svc(store=store).list_all_bridges() == (False, [], "down")

    def test_skips_hidden_folder_names(self):
        store = MagicMock()
        store.list_latest_ontologies.return_value = (
            True, _latest_ontologies({".system": [], "real": []}), ""
        )
        ok, result, _ = _make_svc(store=store).list_all_bridges()
        assert ok is True
        assert [d["name"] for d in result] == ["real"]


class TestListAllBridgesGraphBackend:
    """Each context reports its graph backend, for the ecosystem badge."""

    @staticmethod
    def _rows(rows):
        store = MagicMock()
        store.list_latest_ontologies.return_value = (True, rows, "")
        return _make_svc(store=store).list_all_bridges()[1]

    def test_backend_is_carried_per_context(self):
        result = self._rows([
            {"name": "a", "graph_backend": "neo4j", "ontology": {"base_uri": "", "classes": []}},
            {"name": "b", "graph_backend": "none", "ontology": {"base_uri": "", "classes": []}},
        ])
        assert [(d["name"], d["graph_backend"]) for d in result] == [("a", "neo4j"), ("b", "none")]

    def test_missing_or_unknown_backend_defaults_to_lakebase(self):
        result = self._rows([
            {"name": "a", "ontology": {"base_uri": "", "classes": []}},
            {"name": "b", "graph_backend": "bogus", "ontology": {"base_uri": "", "classes": []}},
        ])
        assert [d["graph_backend"] for d in result] == ["lakebase", "lakebase"]


class TestListAllBridgesVirtualLinks:
    """Each context also reports its virtual (reference) classes: the links to
    the context that owns the entity, for the Home "Context ecosystem" canvas."""

    @staticmethod
    def _svc(classes_by_domain):
        store = MagicMock()
        store.list_latest_ontologies.return_value = (
            True, _latest_ontologies(classes_by_domain), ""
        )
        return _make_svc(store=store)

    def test_reference_class_becomes_a_virtual_link_to_its_source_context(self):
        svc = self._svc({
            "sales": [{"name": "Client", "uri": "http://x/sales#Client"}],
            "billing": [{
                "name": "Client", "uri": "http://x/billing#Client", "emoji": "🧑",
                "reference": True,
                "importedFrom": {"domain": "sales", "uri": "http://x/sales#Client"},
            }],
        })
        ok, result, _ = svc.list_all_bridges()
        assert ok is True
        by_name = {d["name"]: d for d in result}
        assert by_name["billing"]["virtual_links"] == [{
            "class": "Client",
            "class_uri": "http://x/billing#Client",
            "emoji": "🧑",
            "source_domain": "sales",
            "source_version": "",
            "source_class_name": "Client",
            "source_class_uri": "http://x/sales#Client",
        }]

    def test_every_context_reports_a_virtual_links_list(self):
        svc = self._svc({"sales": [{"name": "Client", "uri": "http://x/sales#Client"}]})
        _, result, _ = svc.list_all_bridges()
        assert result[0]["virtual_links"] == []

    def test_sorted_order_and_unreadable_ontology_is_skipped(self):
        names = [f"ctx{i:02d}" for i in range(12)]
        classes = {n: [] for n in reversed(names)}
        classes["ctx03"] = [None]
        classes[".hidden"] = []
        ok, result, _ = self._svc(classes).list_all_bridges()
        assert ok is True
        assert [d["name"] for d in result] == [n for n in names if n != "ctx03"]

    def test_unlinked_class_and_reference_without_source_are_not_links(self):
        svc = self._svc({"billing": [
            # Unlinked: provenance kept, reference flag cleared.
            {"name": "Client", "uri": "u1", "importedFrom": {"domain": "sales", "uri": "x"}},
            # Reference with no source context recorded.
            {"name": "Order", "uri": "u2", "reference": True, "importedFrom": {}},
            {"name": "Invoice", "uri": "u3", "reference": True},
        ]})
        _, result, _ = svc.list_all_bridges()
        assert result[0]["virtual_links"] == []

    def test_bridges_are_unchanged_next_to_virtual_links(self):
        svc = self._svc({"billing": [{
            "name": "Client", "uri": "u", "reference": True,
            "importedFrom": {"domain": "sales", "uri": "x"},
            "bridges": [{"target_domain": "crm", "target_class_name": "Contact",
                         "target_class_uri": "c", "label": "same person"}],
        }]})
        _, result, _ = svc.list_all_bridges()
        assert [b["target_domain"] for b in result[0]["bridges"]] == ["crm"]
        assert [v["source_domain"] for v in result[0]["virtual_links"]] == ["sales"]

    def test_published_only_keeps_links_only_between_published_contexts(self):
        store = MagicMock()
        store.list_latest_ontologies.return_value = (True, [
            {
                "name": "sales",
                "status": "PUBLISHED",
                "ontology": {"base_uri": "http://sales#", "classes": [
                    {
                        "name": "Order", "uri": "u1",
                        "bridges": [
                            {"target_domain": "billing", "target_class_name": "Invoice", "target_class_uri": "u2", "label": "billed"},
                            {"target_domain": "sandbox", "target_class_name": "Draft", "target_class_uri": "u3", "label": "draft"},
                        ],
                    },
                    {
                        "name": "Client", "uri": "u4", "reference": True,
                        "importedFrom": {"domain": "billing", "uri": "u5"},
                    },
                    {
                        "name": "Tmp", "uri": "u6", "reference": True,
                        "importedFrom": {"domain": "sandbox", "uri": "u7"},
                    },
                ]},
            },
            {
                "name": "billing",
                "status": "PUBLISHED",
                "ontology": {"base_uri": "http://billing#", "classes": []},
            },
            {
                "name": "sandbox",
                "status": "DRAFT",
                "ontology": {"base_uri": "http://sandbox#", "classes": [
                    {
                        "name": "Draft", "uri": "u3", "reference": True,
                        "importedFrom": {"domain": "sales", "uri": "u1"},
                        "bridges": [{"target_domain": "sales", "target_class_name": "Order", "target_class_uri": "u1", "label": "from draft"}],
                    },
                ]},
            },
        ], "")
        ok, result, _ = _make_svc(store=store).list_all_bridges(published_only=True)
        assert ok is True
        by_name = {d["name"]: d for d in result}
        assert set(by_name) == {"sales", "billing", "sandbox"}
        assert [b["target_domain"] for b in by_name["sales"]["bridges"]] == ["billing"]
        assert [v["source_domain"] for v in by_name["sales"]["virtual_links"]] == ["billing"]
        assert by_name["sandbox"]["bridges"] == []
        assert by_name["sandbox"]["virtual_links"] == []


class TestDeleteDomain:
    def test_delegates_to_store_and_volume(self):
        uc = _make_uc()
        uc.list_directory.return_value = (True, [], "")
        uc.delete_directory.return_value = (True, "ok")
        store = MagicMock()
        store.delete_domain.return_value = []
        svc = _make_svc(uc=uc, store=store)

        errors = svc.delete_domain("my_proj")

        assert errors == []
        store.delete_domain.assert_called_once_with("my_proj")
        # Binary side (documents/ uploads) wiped via recursive_delete
        # against the UC Volume.
        assert uc.list_directory.call_args_list == [
            call("/Volumes/cat/sch/vol/domains/my_proj")
        ]


# ==================================================================
# RegistryService — version management (delegates to store)
# ==================================================================


class TestVersionDelegation:
    def test_list_versions_delegates(self):
        store = MagicMock()
        store.list_versions.return_value = (True, ["2", "1"], "")
        svc = _make_svc(store=store)
        ok, versions, _ = svc.list_versions("proj")
        assert ok and versions == ["2", "1"]

    def test_read_version_delegates(self):
        store = MagicMock()
        data = {"info": {"name": "test"}}
        store.read_version.return_value = (True, data, "")
        svc = _make_svc(store=store)
        ok, result, _ = svc.read_version("proj", "2")
        assert ok is True
        assert result == data
        store.read_version.assert_called_once_with("proj", "2", include_simulations=True)

    def test_write_version_parses_json_string(self):
        store = MagicMock()
        store.write_version.return_value = (True, "ok")
        svc = _make_svc(store=store)
        ok, _ = svc.write_version("proj", "5", '{"data": true}')
        assert ok is True
        store.write_version.assert_called_once()
        folder, version, payload = store.write_version.call_args.args
        assert folder == "proj"
        assert version == "5"
        assert payload == {"data": True}

    def test_write_version_rejects_invalid_json(self):
        store = MagicMock()
        svc = _make_svc(store=store)
        ok, msg = svc.write_version("proj", "5", "not-json{")
        assert ok is False
        assert "Invalid JSON" in msg
        store.write_version.assert_not_called()

    def test_delete_version_delegates(self):
        store = MagicMock()
        store.delete_version.return_value = (True, "ok")
        store.list_documents.return_value = []
        svc = _make_svc(store=store)
        ok, _ = svc.delete_version("proj", "3")
        assert ok is True
        store.delete_version.assert_called_once_with("proj", "3")
        store.list_documents.assert_called_once_with("proj", "3", strict=True)
        store.delete_documents.assert_not_called()

    def test_guard_conflict_does_not_purge_knowledge_store(self):
        store = MagicMock()
        store.delete_version.side_effect = ConflictError(
            "Version 3 is no longer Draft"
        )
        svc = _make_svc(store=store)

        with pytest.raises(ConflictError):
            svc.delete_version("proj", "3")

        store.list_documents.assert_not_called()
        store.delete_documents.assert_not_called()

    def test_returned_knowledge_store_cleanup_errors_fail_deletion(self):
        store = MagicMock()
        store.delete_version.return_value = (True, "")
        store.list_documents.return_value = [{"filename": "guide.pdf"}]
        store.delete_documents.return_value = ["guide.pdf: delete failed"]
        svc = _make_svc(store=store)
        svc.recursive_delete = MagicMock()

        with pytest.raises(
            InfrastructureError,
            match="Knowledge Store cleanup failed",
        ) as exc_info:
            svc.delete_version("proj", "3")

        assert "guide.pdf: delete failed" in (exc_info.value.detail or "")
        store.delete_version.assert_called_once_with("proj", "3")
        store.list_documents.assert_called_once_with("proj", "3", strict=True)
        store.delete_documents.assert_called_once_with(
            "proj", "3", ["guide.pdf"]
        )
        svc.recursive_delete.assert_not_called()

    def test_raised_knowledge_store_cleanup_error_fails_deletion(self):
        store = MagicMock()
        store.delete_version.return_value = (True, "")
        store.list_documents.side_effect = RuntimeError("lakebase unavailable")
        svc = _make_svc(store=store)
        svc.recursive_delete = MagicMock()

        with pytest.raises(
            InfrastructureError,
            match="Knowledge Store cleanup failed",
        ) as exc_info:
            svc.delete_version("proj", "3")

        assert exc_info.value.detail == "lakebase unavailable"
        store.list_documents.assert_called_once_with("proj", "3", strict=True)
        store.delete_documents.assert_not_called()
        svc.recursive_delete.assert_not_called()


# ==================================================================
# RegistryService — recursive_delete (UC Volume binary side)
# ==================================================================


class TestRecursiveDelete:
    def test_deletes_files_then_directory(self):
        uc = _make_uc()
        uc.list_directory.return_value = (
            True,
            [
                {
                    "name": "V1.json",
                    "path": "/Volumes/cat/sch/vol/domains/p/V1/V1.json",
                    "is_directory": False,
                },
            ],
            "",
        )
        uc.delete_file.return_value = (True, "ok")
        uc.delete_directory.return_value = (True, "ok")

        svc = _make_svc(uc=uc)
        errors = svc.recursive_delete("/Volumes/cat/sch/vol/domains/p")

        assert errors == []
        uc.delete_file.assert_called_once()
        uc.delete_directory.assert_called_once()

    def test_reports_errors(self):
        uc = _make_uc()
        uc.list_directory.return_value = (
            True,
            [{"name": "f.json", "path": "/p/f.json", "is_directory": False}],
            "",
        )
        uc.delete_file.return_value = (False, "Permission denied")
        uc.delete_directory.return_value = (True, "ok")

        svc = _make_svc(uc=uc)
        errors = svc.recursive_delete("/p")

        assert len(errors) == 1
        assert "Permission denied" in errors[0]

    def test_listing_failure(self):
        uc = _make_uc()
        uc.list_directory.return_value = (False, [], "Cannot list")

        svc = _make_svc(uc=uc)
        errors = svc.recursive_delete("/gone")

        assert len(errors) == 1
        assert "Cannot list" in errors[0]


# ==================================================================
# RegistryService.from_context
# ==================================================================


class TestFromContext:
    @patch("back.core.helpers.get_databricks_host_and_token")
    def test_factory(self, mock_creds, monkeypatch):
        from back.objects.registry.store.lakebase import store as _lb_store

        monkeypatch.setattr(
            _lb_store,
            "fetch_lakebase_registry_triplet",
            lambda schema, database="": None,
        )
        mock_creds.return_value = ("https://host", "tok")
        domain = _make_domain(registry={"catalog": "c", "schema": "s", "volume": "v"})
        settings = _make_settings(
            registry_catalog="", registry_schema="", registry_volume=""
        )

        with patch.object(
            RegistryService, "_build_store", return_value=MagicMock()
        ):
            svc = RegistryService.from_context(domain, settings)

        assert svc.cfg == RegistryCfg("c", "s", "v")
        assert svc.uc is not None


# ==================================================================
# BuildScheduler._resolve_creds — Lakebase fields plumbed at startup
# ==================================================================


@pytest.mark.skipif(
    not __import__("importlib.util", fromlist=["find_spec"]).find_spec("apscheduler"),
    reason="apscheduler not installed",
)
class TestSchedulerResolveCredsLakebase:
    """At startup the scheduler restores jobs *before* the global
    config has been read, so the ``RegistryCfg`` it builds from
    *Settings* must already carry ``lakebase_schema`` /
    ``lakebase_database``.
    """

    def test_defaults_from_settings(self):
        from back.objects.registry.schedule.BuildScheduler import BuildScheduler

        settings = _make_settings()
        host, token, cfg = BuildScheduler._resolve_creds(settings)
        assert host == "https://host.databricks.com"
        assert token == "tok-123"
        assert cfg["lakebase_schema"] == "ontobricks_registry"
        assert cfg["lakebase_database"] == ""

    def test_lakebase_with_database_override(self):
        from back.objects.registry.schedule.BuildScheduler import BuildScheduler

        settings = _make_settings(
            lakebase_schema="ontobricks_registry",
            lakebase_database="ontobricks_other",
        )
        _h, _t, cfg = BuildScheduler._resolve_creds(settings)
        assert cfg["lakebase_schema"] == "ontobricks_registry"
        assert cfg["lakebase_database"] == "ontobricks_other"

    def test_registry_volume_is_sentinel_default(self):
        """The registry UC Volume was removed in v0.9.0 — the scheduler
        always emits the sentinel volume name (documents live in Lakebase)."""
        from back.objects.registry.schedule.BuildScheduler import BuildScheduler

        settings = _make_settings(
            registry_catalog="env_c",
            registry_schema="env_s",
        )
        _h, _t, cfg = BuildScheduler._resolve_creds(settings)
        assert cfg["catalog"] == "env_c"
        assert cfg["schema"] == "env_s"
        assert cfg["volume"] == "OntoBricksRegistry"


