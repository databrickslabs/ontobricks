"""Code lists (#364): survive session export/import, GitSync split/merge and renaming."""

import json

from back.objects.ontology.CodeList import CodeList
from back.objects.registry.DomainRename import DomainRename
from back.objects.registry.gitsync import DomainRepoLayout
from back.objects.session.DomainSession import DomainSession, get_empty_domain

OLD = "http://old.test/ontology#"
NEW = "http://new.test/ontology#"


def _code_lists(base=OLD):
    return [
        CodeList.normalize(
            {
                "label": "Order status",
                "concepts": [{"label": "Open", "notation": "O"}],
            },
            base_uri=base,
        )
    ]


def _doc(code_lists):
    ontology = {
        "name": "Sales",
        "base_uri": OLD,
        "classes": [],
        "properties": [],
        "constraints": [],
        "axioms": [],
        "expressions": [],
        "groups": [],
        "code_lists": code_lists,
    }
    return {
        "info": {"name": "Sales", "description": ""},
        "versions": {
            "1": {
                "ontology": ontology,
                "assignment": {"entities": [], "relationships": []},
                "design_layout": {},
                "metadata": {},
            }
        },
    }


class TestSessionDefaults:
    def test_empty_domain_has_no_code_lists(self):
        assert get_empty_domain()["ontology"]["code_lists"] == []

    def test_property_defaults_to_empty_and_round_trips(self, mock_session_mgr):
        session = DomainSession(mock_session_mgr)
        assert session.code_lists == []
        session.code_lists = _code_lists()
        session.save()
        assert DomainSession(mock_session_mgr).code_lists == _code_lists()


class TestSessionExportImport:
    def test_export_carries_code_lists_in_the_ontology_block(self, mock_session_mgr):
        session = DomainSession(mock_session_mgr)
        session.code_lists = _code_lists()
        exported = session.export_for_save()
        version = next(iter(exported["versions"]))
        assert exported["versions"][version]["ontology"]["code_lists"] == _code_lists()

    def test_import_restores_code_lists(self, mock_session_mgr):
        source = DomainSession(mock_session_mgr)
        source.code_lists = _code_lists()
        exported = json.loads(json.dumps(source.export_for_save()))

        target_mgr = type(mock_session_mgr)()
        target = DomainSession(target_mgr)
        target.import_from_file(exported)
        assert target.code_lists == _code_lists()


class TestGitSyncLayout:
    def test_code_lists_are_written_to_their_own_file(self):
        files = DomainRepoLayout.split_source(_doc(_code_lists()), "1")
        assert "ontology/code_lists.json" in files
        ontology = json.loads(files["ontology/ontology.json"])
        assert "code_lists" not in ontology
        assert json.loads(files["ontology/code_lists.json"]) == _code_lists()

    def test_merge_restores_code_lists(self):
        files = DomainRepoLayout.split_source(_doc(_code_lists()), "1")
        merged = DomainRepoLayout.merge_version(files, "1")
        assert merged["versions"]["1"]["ontology"]["code_lists"] == _code_lists()

    def test_repository_without_the_file_merges_without_code_lists(self):
        files = DomainRepoLayout.split_source(_doc([]), "1")
        files.pop("ontology/code_lists.json", None)
        merged = DomainRepoLayout.merge_version(files, "1")
        assert "code_lists" not in merged["versions"]["1"]["ontology"]


class TestRenaming:
    def test_renamed_base_uri_rewrites_code_list_uris(self):
        doc = _doc(_code_lists())
        prepared = DomainRename.prepare_renamed_version_doc(
            doc, "1", "Sales copy", NEW, base_uri_auto=False
        )
        nested = prepared["versions"]["1"]["ontology"]["code_lists"]
        assert nested[0]["uri"] == NEW + "CodeList/Order_status"
        assert nested[0]["concepts"][0]["uri"] == NEW + "CodeList/Order_status/O"
