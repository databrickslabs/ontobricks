"""Cross-context reads must not switch the context loaded in the user's session.

Regression: retrieving the attributes of a virtual entity (Explorer) loaded the
source context through ``resolve_domain``, which replaces the session's domain.
The user was then silently moved to the other context.
"""

from unittest.mock import MagicMock, patch

import pytest

from back.objects.digitaltwin import DigitalTwin
from back.objects.digitaltwin.TwinResolve import TwinResolve, _DetachedSession
from back.objects.session.DomainSession import DomainSession

pytestmark = pytest.mark.unit


class _SessionMgr:
    """Dict-backed session manager (no ``request``, so ``get_domain`` is not cached)."""

    def __init__(self, data=None):
        self.values = {}
        if data is not None:
            self.values[DomainSession.SESSION_KEY] = data

    def get(self, key, default=None):
        return self.values.get(key, default)

    def set(self, key, value):
        self.values[key] = value


def _context_payload(name):
    return {
        "info": {"name": name},
        "versions": {"3": {"ontology": {}, "mapping": {}, "design_layout": {}}},
    }


def _session_with(name):
    session = DomainSession(_SessionMgr())
    session.info["name"] = name
    session.domain_folder = name
    session.save()
    return session._session_mgr


@pytest.fixture
def registry(monkeypatch):
    """Registry stub serving any context name; no Databricks access."""
    svc = MagicMock()
    svc.list_versions_sorted.return_value = ["3", "2", "1"]
    svc.get_version_status.return_value = "DRAFT"
    svc.load_latest_domain_data.side_effect = lambda name: (
        True,
        _context_payload(name),
        "3",
        "",
    )
    svc.read_version.side_effect = lambda name, version: (
        True,
        _context_payload(name),
        "",
    )
    registry_cls = MagicMock(return_value=svc)
    cfg_cls = MagicMock()
    cfg_cls.from_dict.return_value = MagicMock(is_configured=True)

    import back.objects.registry as registry_pkg

    monkeypatch.setattr(registry_pkg, "RegistryService", registry_cls)
    monkeypatch.setattr(registry_pkg, "RegistryCfg", cfg_cls)
    monkeypatch.setattr(
        DigitalTwin, "resolve_registry", staticmethod(lambda *a, **k: {})
    )
    monkeypatch.setattr(DigitalTwin, "uc_from_domain", staticmethod(lambda *a, **k: None))
    return svc


def _active_context_name(session_mgr):
    return DomainSession(session_mgr).info.get("name")


class TestLoadDetachedDomain:
    def test_session_keeps_its_context(self, registry):
        session_mgr = _session_with("Cust360")
        before = dict(session_mgr.values)

        detached = DigitalTwin.load_detached_domain("ContactCenter", session_mgr, MagicMock())

        assert detached.domain_folder == "ContactCenter"
        assert _active_context_name(session_mgr) == "Cust360"
        assert session_mgr.values == before

    def test_returns_a_domain_separate_from_the_session(self, registry):
        session_mgr = _session_with("Cust360")

        detached = DigitalTwin.load_detached_domain("ContactCenter", session_mgr, MagicMock())

        assert isinstance(detached, DomainSession)
        assert detached._session_mgr is not session_mgr
        assert isinstance(detached._session_mgr, _DetachedSession)

    def test_loads_the_requested_version(self, registry):
        session_mgr = _session_with("Cust360")

        DigitalTwin.load_detached_domain(
            "ContactCenter", session_mgr, MagicMock(), domain_version="5"
        )

        registry.read_version.assert_called_once_with("ContactCenter", "5")
        registry.load_latest_domain_data.assert_not_called()

    def test_reads_the_highest_published_version_not_the_newer_draft(self, registry):
        registry.get_version_status.side_effect = (
            lambda _folder, ver: "PUBLISHED" if ver == "2" else "DRAFT"
        )
        session_mgr = _session_with("Cust360")

        detached = DigitalTwin.load_detached_domain("ContactCenter", session_mgr, MagicMock())

        registry.read_version.assert_called_once_with("ContactCenter", "2")
        registry.load_latest_domain_data.assert_not_called()
        assert detached.domain_folder == "ContactCenter"

    def test_falls_back_to_the_latest_draft_when_nothing_is_published(self, registry):
        session_mgr = _session_with("Cust360")

        DigitalTwin.load_detached_domain("ContactCenter", session_mgr, MagicMock())

        registry.read_version.assert_called_once_with("ContactCenter", "3")

    def test_never_saves_to_the_session(self, registry):
        session_mgr = _session_with("Cust360")
        with patch.object(DomainSession, "save") as save:
            DigitalTwin.load_detached_domain("ContactCenter", session_mgr, MagicMock())
        save.assert_not_called()

    def test_resolve_domain_still_switches_the_session(self, registry):
        """Context-loading endpoints keep their session-switching behaviour."""
        session_mgr = _session_with("Cust360")

        with patch("back.objects.digitaltwin.TwinResolve.time"):
            loaded = TwinResolve.resolve_domain(
                "ContactCenter", session_mgr, MagicMock(), read_only=True
            )

        assert loaded.domain_folder == "ContactCenter"
        assert _active_context_name(session_mgr) == "ContactCenter"
