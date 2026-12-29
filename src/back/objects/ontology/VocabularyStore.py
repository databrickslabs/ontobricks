"""Keep the official vocabulary files a user loaded, in their session (issue #287).

OntoBricks does not redistribute the files: the user uploads one (works without
internet access) or lets the server fetch it from its official URL. The texts live
under their own session key, outside the domain data, so they are never exported or
saved to the registry; the terms copied from them are.
"""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Any

import requests

from back.core.errors import InfrastructureError, ValidationError
from back.core.logging import get_logger
from back.objects.ontology.VocabularyCatalogService import VocabularyCatalogService
from shared.config.constants import HTTP_USER_AGENT

if TYPE_CHECKING:
    from back.objects.session.SessionManager import SessionManager

logger = get_logger(__name__)


class VocabularyStore:
    """The vocabulary files loaded in one user session."""

    SESSION_KEY = "vocabulary_files"
    MAX_UPLOAD_BYTES = 2 * 1024 * 1024  # the largest official file is under 100 KB
    _FETCH_TIMEOUT = 20

    def __init__(self, session_mgr: SessionManager) -> None:
        self._session = session_mgr

    def loaded(self) -> dict[str, str]:
        """Text of every loaded file, by vocabulary id."""
        return dict(self._session.get(self.SESSION_KEY) or {})

    def content(self, vocabulary_id: str) -> str:
        """Text of the loaded file of a vocabulary; ``ValidationError`` when there is none."""
        vocabulary = VocabularyCatalogService.get(vocabulary_id)
        content = self.loaded().get(vocabulary.id)
        if not content:
            raise ValidationError(
                f"{vocabulary.label} is not loaded: upload its official file or fetch it first"
            )
        return content

    def upload(self, vocabulary_id: str, data: bytes) -> dict[str, Any]:
        """Keep an uploaded Turtle or RDF/XML file that defines the vocabulary; returns its metadata."""
        vocabulary = VocabularyCatalogService.get(vocabulary_id)
        if len(data) > self.MAX_UPLOAD_BYTES:
            raise ValidationError(
                f"File exceeds the {self.MAX_UPLOAD_BYTES // (1024 * 1024)} MB upload limit"
            )
        try:
            content = data.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            raise ValidationError("The vocabulary file must be UTF-8 text") from exc
        VocabularyCatalogService.ontology(vocabulary.id, content)
        self._session.set(self.SESSION_KEY, {**self.loaded(), vocabulary.id: content})
        logger.info("Loaded vocabulary file %s (%d bytes)", vocabulary.label, len(data))
        return VocabularyCatalogService.source_meta(vocabulary, content)

    def fetch(self, vocabulary_id: str) -> dict[str, Any]:
        """Download the official file; it is kept only when its SHA-256 is the expected one."""
        vocabulary = VocabularyCatalogService.get(vocabulary_id)
        try:
            response = requests.get(
                vocabulary.source_url,
                timeout=self._FETCH_TIMEOUT,
                headers={"User-Agent": HTTP_USER_AGENT, "Accept": "*/*"},
            )
            response.raise_for_status()
        except requests.RequestException as exc:
            raise InfrastructureError(
                f"{vocabulary.label} could not be fetched from {vocabulary.source_url}. "
                "Download the file yourself and upload it instead.",
                detail=str(exc),
            ) from exc
        digest = hashlib.sha256(response.content).hexdigest()
        if digest != vocabulary.sha256:
            raise InfrastructureError(
                f"The {vocabulary.label} file at {vocabulary.source_url} does not match its "
                "expected SHA-256 checksum, so it was not used.",
                detail=f"expected {vocabulary.sha256}, got {digest}",
            )
        return self.upload(vocabulary.id, response.content)
