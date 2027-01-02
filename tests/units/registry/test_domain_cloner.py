"""DomainCloner: clone one version of a context into a new V1 DRAFT context."""

from __future__ import annotations

import copy
import importlib
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import (
    ConflictError,
    InfrastructureError,
    NotFoundError,
    ValidationError,
)
from back.objects.domain.settings.RegistryDomainSettings import RegistryDomainSettings
from back.objects.registry.DomainCloner import DomainCloner
from back.objects.registry.DomainRename import DomainRename

pytestmark = pytest.mark.unit

OLD = "https://old.example.org/Claims#"
NEW = "https://new.example.org/ClaimsCopy#"


def _doc():
    return {
        "info": {
            "name": "Claims",
            "description": "desc",
            "status": "PUBLISHED",
            "mcp_enabled": True,
            "last_build": "2026-01-01",
            "graph_cache_state": "ready",
            "graph_cache_refreshed_at": "2026-01-02",
        },
        "versions": {
            "3": {
                "ontology": {
                    "name": "claims",
                    "base_uri": OLD,
                    "base_uri_auto": True,
                    "classes": [{"name": "Claim", "uri": OLD + "Claim"}],
                },
                "assignment": {"entities": [{"ontology_class": OLD + "Claim"}]},
                "metadata": {"catalog": "c", "schema": "s", "tables": []},
            }
        },
    }


def _registry(*, exists=None, doc=None, read_ok=True, write=(True, ""), copy_res=(2, [])):
    exists = exists if exists is not None else {"claims"}
    reg = MagicMock()
    reg.domain_exists.side_effect = lambda f: f in exists
    reg.read_version.return_value = (
        (True, copy.deepcopy(doc if doc is not None else _doc()), "")
        if read_ok
        else (False, {}, "missing")
    )
    reg.write_version.return_value = write
    counts = iter([0, copy_res[0]])
    reg.store.count_documents.side_effect = lambda *_a: next(counts)
    reg.store.copy_documents_to_domain.return_value = (
        (False, copy_res[1][0]) if copy_res[1] else (True, "")
    )
    return reg


def test_clone_rewrites_identity_and_writes_v1_draft():
    reg = _registry()

    out = DomainCloner(reg).clone("claims", "3", "ClaimsCopy", NEW, base_uri_auto=False)

    assert out == {
        "folder": "claimscopy",
        "name": "ClaimsCopy",
        "version": "1",
        "documents_copied": 2,
        "iris_aligned": 0,
        "warnings": [],
    }
    reg.read_version.assert_called_once_with("claims", "3", include_simulations=False)
    folder, version, doc = reg.write_version.call_args.args
    assert (folder, version) == ("claimscopy", "1")
    assert list(doc["versions"]) == ["1"]
    body = doc["versions"]["1"]
    assert body["ontology"]["base_uri"] == NEW
    assert body["ontology"]["base_uri_auto"] is False
    assert body["ontology"]["name"] == "ClaimsCopy"
    assert body["ontology"]["classes"][0]["uri"] == NEW + "Claim"
    assert body["assignment"]["entities"][0]["ontology_class"] == NEW + "Claim"
    assert body["metadata"]["catalog"] == "c", "UC source metadata is kept"
    info = doc["info"]
    assert info["name"] == "ClaimsCopy"
    assert info["status"] == "DRAFT"
    assert info["last_build"] == ""
    assert info["mcp_enabled"] is True
    assert "graph_cache_state" not in info
    assert "graph_cache_refreshed_at" not in info
    assert info["last_update"]
    reg.store.copy_documents_to_domain.assert_called_once_with(
        "claims", "3", "claimscopy", "1"
    )


def test_clone_auto_flag_is_forwarded():
    reg = _registry()
    DomainCloner(reg).clone("claims", "3", "ClaimsCopy", NEW, base_uri_auto=True)
    doc = reg.write_version.call_args.args[2]
    assert doc["versions"]["1"]["ontology"]["base_uri_auto"] is True


@pytest.mark.parametrize("bad", ["", "claims", "1Claims", "Claims Copy", "A" * 65])
def test_clone_rejects_non_camelcase_name(bad):
    reg = _registry()
    with pytest.raises(ValidationError):
        DomainCloner(reg).clone("claims", "3", bad, NEW)
    reg.write_version.assert_not_called()


@pytest.mark.parametrize("bad", ["", "no scheme", "claims/Copy#", "http://has space"])
def test_clone_rejects_invalid_base_uri(bad):
    with pytest.raises(ValidationError):
        DomainCloner(_registry()).clone("claims", "3", "ClaimsCopy", bad)


def test_clone_rejects_existing_target_case_insensitively():
    reg = _registry(exists={"claims", "claimscopy"})
    with pytest.raises(ConflictError):
        DomainCloner(reg).clone("claims", "3", "ClaimsCopy", NEW)
    reg.write_version.assert_not_called()


def test_clone_rejects_unknown_source_or_version():
    with pytest.raises(NotFoundError):
        DomainCloner(_registry(exists=set())).clone("claims", "3", "ClaimsCopy", NEW)
    with pytest.raises(NotFoundError):
        DomainCloner(_registry(read_ok=False)).clone("claims", "9", "ClaimsCopy", NEW)


def test_clone_rejects_same_base_uri_as_source():
    reg = _registry()
    with pytest.raises(ValidationError, match="differ"):
        DomainCloner(reg).clone("claims", "3", "ClaimsCopy", OLD.rstrip("#") + "/")
    reg.write_version.assert_not_called()


def test_clone_write_failure_creates_nothing_and_skips_documents():
    reg = _registry(write=(False, "boom"))
    with pytest.raises(InfrastructureError):
        DomainCloner(reg).clone("claims", "3", "ClaimsCopy", NEW)
    reg.store.copy_documents_to_domain.assert_not_called()


def test_clone_document_copy_failure_is_a_warning_not_an_error():
    reg = _registry(copy_res=(0, ["copy failed"]))
    out = DomainCloner(reg).clone("claims", "3", "ClaimsCopy", NEW)
    assert out["documents_copied"] == 0
    assert out["warnings"] == ["copy failed"]
    reg.write_version.assert_called_once()


def test_domain_rename_is_shared_with_obx_settings():
    from back.objects.domain.settings.ObxSettings import ObxSettings

    doc = _doc()
    assert ObxSettings._prepare_renamed_version_doc(
        doc, "3", "X", NEW
    ) == DomainRename.prepare_renamed_version_doc(doc, "3", "X", NEW)


# -- service wrapper ------------------------------------------------------

_ss = importlib.import_module("back.objects.domain.settings.SettingsService")


def _call_service(reg, **over):
    args = dict(
        domain_name="claims",
        version="",
        new_name="ClaimsCopy",
        base_uri="",
        base_uri_auto=True,
        session_mgr=MagicMock(),
        settings=MagicMock(),
    )
    args.update(over)
    reg.cfg.is_configured = True
    reg.get_latest_version.return_value = "3"
    with patch.object(_ss, "RegistryService") as rs, patch.object(
        _ss, "get_domain"
    ), patch.object(_ss, "resolve_default_base_uri", return_value="https://d.org"):
        rs.from_context.return_value = reg
        return RegistryDomainSettings.clone_registry_domain_result(**args)


def test_service_defaults_to_latest_version_and_auto_uri():
    reg = _registry()
    out = _call_service(reg)
    assert out["success"] is True
    assert out["folder"] == "claimscopy"
    reg.read_version.assert_called_once_with("claims", "3", include_simulations=False)
    doc = reg.write_version.call_args.args[2]
    assert doc["versions"]["1"]["ontology"]["base_uri"] == "https://d.org/ClaimsCopy#"
    assert doc["versions"]["1"]["ontology"]["base_uri_auto"] is True


def test_service_requires_a_configured_registry():
    reg = _registry()
    reg.cfg.is_configured = False
    with patch.object(_ss, "RegistryService") as rs, patch.object(_ss, "get_domain"):
        rs.from_context.return_value = reg
        with pytest.raises(ValidationError):
            RegistryDomainSettings.clone_registry_domain_result(
                "claims", "", "ClaimsCopy", "", True, MagicMock(), MagicMock()
            )


def test_clone_re_homes_iris_minted_outside_the_source_base():
    """Legacy / previous-base namespaces move under the clone's Base URI; externals stay."""
    legacy = "https://ontobricks.com/ontology#"
    fibo = "https://spec.edmcouncil.org/fibo/Party"
    doc = _doc()
    body = doc["versions"]["3"]
    body["ontology"]["classes"] += [
        {"name": "Payment", "uri": legacy + "Payment"},
        {"name": "Party", "uri": fibo},
    ]
    body["ontology"]["properties"] = [
        {"name": "amount", "uri": legacy + "amount", "type": "DatatypeProperty"}
    ]
    body["assignment"]["entities"].append({"ontology_class": legacy + "Payment"})
    reg = _registry(doc=doc)
    out = DomainCloner(reg).clone("claims", "3", "ClaimsCopy", NEW)

    written = reg.write_version.call_args[0][2]["versions"]["1"]
    classes = {c["name"]: c["uri"] for c in written["ontology"]["classes"]}
    assert classes["Claim"] == NEW + "Claim"
    assert classes["Payment"] == NEW + "Payment"
    assert classes["Party"] == fibo
    assert written["ontology"]["properties"][0]["uri"] == NEW + "amount"
    assert [e["ontology_class"] for e in written["assignment"]["entities"]] == [
        NEW + "Claim", NEW + "Payment",
    ]
    assert out["iris_aligned"] == 2


@pytest.mark.parametrize("source_base", [OLD, "https://ontobricks.com/ontology#"])
def test_clone_keeps_code_lists_bound_to_their_attributes(source_base):
    """Lists under the source base, or an older one, follow the clone with their values."""
    old = source_base + "CodeList/Status"
    external = "https://example.org/iso/countries"
    doc = _doc()
    ontology = doc["versions"]["3"]["ontology"]
    ontology["code_lists"] = [
        {"uri": old, "label": "Status",
         "concepts": [{"uri": old + "/O", "label": "Open", "notation": "O"}]},
        {"uri": external, "label": "Countries",
         "concepts": [{"uri": external + "/FR", "label": "France", "notation": "FR"}]},
    ]
    ontology["classes"][0]["dataProperties"] = [
        {"name": "status", "codeListUri": old},
        {"name": "country", "codeListUri": external},
    ]
    reg = _registry(doc=doc)
    DomainCloner(reg).clone("claims", "3", "ClaimsCopy", NEW)

    written = reg.write_version.call_args.args[2]["versions"]["1"]["ontology"]
    status, countries = written["code_lists"]
    assert status["uri"] == NEW + "CodeList/Status"
    assert status["concepts"][0]["uri"] == NEW + "CodeList/Status/O"
    assert countries == ontology["code_lists"][1]
    assert [a["codeListUri"] for a in written["classes"][0]["dataProperties"]] == [
        NEW + "CodeList/Status", external,
    ]
