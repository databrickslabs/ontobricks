"""RegistryService orders versions numerically and tolerates malformed keys."""

import pytest

from back.objects.registry import RegistryCfg, RegistryService
from tests.units.registry.test_registry_store import _InMemoryStore

pytestmark = pytest.mark.unit


def _svc():
    cfg = RegistryCfg(catalog="c", schema="s", volume="v")
    return RegistryService(cfg, uc=None, store=_InMemoryStore())


def _write(svc, folder, version):
    svc._store.write_version(folder, version, {"info": {"name": folder}})


def test_latest_version_is_numeric_not_lexicographic():
    svc = _svc()
    for v in ("2", "9", "10"):
        _write(svc, "demo", v)

    assert svc.get_latest_version("demo") == "10"


def test_malformed_version_does_not_break_the_listing():
    svc = _svc()
    for v in ("1", "draft", "2"):
        _write(svc, "demo", v)

    assert svc.list_versions_sorted("demo") == ["2", "1", "draft"]


def test_extract_latest_ontology_picks_the_highest_numeric_version():
    doc = {
        "versions": {
            "9": {"ontology": {"name": "nine"}},
            "10": {"ontology": {"name": "ten"}},
        }
    }

    assert RegistryService._extract_latest_ontology(doc) == {"name": "ten"}
