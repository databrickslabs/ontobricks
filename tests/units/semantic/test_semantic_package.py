"""The semantic package stands alone and its page is protected like the other workspaces."""

import re
from pathlib import Path

import pytest

from shared.fastapi import main

pytestmark = pytest.mark.unit

PACKAGE = Path(__file__).resolve().parents[3] / "src/back/objects/semantic"


def test_package_exports_its_domain_classes():
    from back.objects import ontology, semantic

    assert set(semantic.__all__) == {
        "CodeList", "CodeListService", "CodeListTableLoader", "EntityAtlas", "Glossary",
    }
    assert "CodeList" not in ontology.__all__
    assert "CodeListService" not in ontology.__all__


def test_semantic_never_imports_another_domain_package():
    """Ontology depends on semantic; the reverse would create a cycle."""
    for path in PACKAGE.rglob("*.py"):
        imported = re.findall(r"back\.objects\.(\w+)", path.read_text(encoding="utf-8"))
        assert set(imported) <= {"semantic"}, path.name


def test_semantic_page_is_admin_only_like_settings():
    assert "/semantic" in main._PERM_ADMIN_ONLY_PREFIXES
    assert "/semantic/" not in main._DOMAIN_SCOPED_PREFIXES
