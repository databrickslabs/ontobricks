"""Cross-context reads serve exactly the pinned version, never the latest one."""

from unittest.mock import MagicMock

import pytest

from back.objects.registry.RegistryService import RegistryService
from back.objects.registry.read_version_selection import load_pinned_ontology

pytestmark = pytest.mark.unit


def _svc(read):
    svc = MagicMock()
    svc.read_version.side_effect = read
    svc._extract_latest_ontology = RegistryService._extract_latest_ontology
    return svc


def _doc(version, ontology):
    return {"info": {}, "versions": {version: {"ontology": ontology}}}


def test_reads_the_requested_version_only():
    svc = _svc(lambda folder, version, include_simulations=True: (
        True, _doc(version, {"classes": [{"name": f"v{version}"}]}), ""
    ))
    ok, ontology, msg = load_pinned_ontology(svc, "Sales", "2")
    assert (ok, msg) == (True, "")
    assert ontology == {"classes": [{"name": "v2"}]}
    svc.read_version.assert_called_once_with("Sales", "2", include_simulations=False)


def test_a_missing_version_is_an_error_not_a_fallback():
    svc = _svc(lambda folder, version, include_simulations=True: (
        False, {}, f"Version {version} not found for domain {folder}"
    ))
    ok, ontology, msg = load_pinned_ontology(svc, "Sales", "2")
    assert ok is False
    assert ontology == {}
    assert "Version 2 not found" in msg
    assert [c.args[1] for c in svc.read_version.call_args_list] == ["2"]


def test_no_pinned_version_reads_nothing():
    svc = _svc(lambda *args, **kwargs: (True, {}, ""))
    ok, ontology, msg = load_pinned_ontology(svc, "Sales", "")
    assert ok is False
    assert "No version pinned" in msg
    svc.read_version.assert_not_called()
