"""VocabularyStore (#287): uploaded and fetched vocabulary files of a session."""

import dataclasses
import hashlib
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests

from back.core.errors import InfrastructureError, NotFoundError, ValidationError
from back.objects.ontology import VocabularyCatalogService, VocabularyStore
from tests.fixtures.vocabularies import SKOS_TTL

pytestmark = pytest.mark.unit


@pytest.fixture
def session_mgr():
    data = {}
    return SimpleNamespace(data=data, get=data.get, set=data.__setitem__)


def _serve(monkeypatch, content, status=200):
    response = requests.Response()
    response.status_code = status
    response._content = content
    get = MagicMock(return_value=response)
    monkeypatch.setattr(requests, "get", get)
    return get


def _expect_checksum_of(monkeypatch, content):
    skos, *others = VocabularyCatalogService.VOCABULARIES
    pinned = dataclasses.replace(skos, sha256=hashlib.sha256(content).hexdigest())
    monkeypatch.setattr(VocabularyCatalogService, "VOCABULARIES", (pinned, *others))


def test_upload_keeps_the_text_under_its_own_session_key(session_mgr):
    VocabularyStore(session_mgr).upload("skos", SKOS_TTL.encode())
    assert VocabularyStore(session_mgr).content("skos") == SKOS_TTL
    assert set(session_mgr.data) == {VocabularyStore.SESSION_KEY}


@pytest.mark.parametrize(
    "data,message",
    [
        (b"\xff\xfe\x00", "UTF-8"),
        (b"<html><body>Not found</body></html>", "SKOS"),
        (b"x" * (VocabularyStore.MAX_UPLOAD_BYTES + 1), "2 MB upload limit"),
    ],
)
def test_a_refused_upload_keeps_the_previous_file(session_mgr, data, message):
    store = VocabularyStore(session_mgr)
    store.upload("skos", SKOS_TTL.encode())
    with pytest.raises(ValidationError, match=message):
        store.upload("skos", data)
    assert store.content("skos") == SKOS_TTL


def test_content_of_a_vocabulary_that_is_not_loaded_is_refused(session_mgr):
    with pytest.raises(ValidationError, match="not loaded"):
        VocabularyStore(session_mgr).content("provo")


def test_xsd_is_not_a_vocabulary(session_mgr):
    with pytest.raises(NotFoundError):
        VocabularyStore(session_mgr).upload("xsd", SKOS_TTL.encode())


def test_fetch_uses_the_official_url_and_verifies_the_checksum(session_mgr, monkeypatch):
    _expect_checksum_of(monkeypatch, SKOS_TTL.encode())
    get = _serve(monkeypatch, SKOS_TTL.encode())
    source = VocabularyStore(session_mgr).fetch("skos")
    assert get.call_args.args == ("https://www.w3.org/2009/08/skos-reference/skos.rdf",)
    assert (source["verified"], source["version"]) == (True, "2009-08-18")


def test_fetch_refuses_a_file_with_another_checksum(session_mgr, monkeypatch):
    _serve(monkeypatch, SKOS_TTL.encode())
    with pytest.raises(InfrastructureError, match="SHA-256"):
        VocabularyStore(session_mgr).fetch("skos")
    assert VocabularyStore(session_mgr).loaded() == {}


def test_fetch_reports_an_http_error_and_suggests_the_upload(session_mgr, monkeypatch):
    _serve(monkeypatch, b"", status=503)
    with pytest.raises(InfrastructureError, match="upload it instead"):
        VocabularyStore(session_mgr).fetch("skos")
