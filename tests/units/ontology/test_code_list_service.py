"""Code lists (#364): service behaviour — save, delete refusal, import, export."""

import pytest

from back.core.errors import ConflictError, NotFoundError, ValidationError
from back.objects.ontology.CodeList import CodeList
from back.objects.ontology.CodeListService import CodeListService
from back.objects.session.DomainSession import DomainSession

BASE = "http://test.org/ontology#"
STATUS = BASE + "CodeList/Order_status"

SKOS = """
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
<http://x.org/colours> a skos:ConceptScheme ; skos:prefLabel "Colours" .
<http://x.org/colours/r> a skos:Concept ; skos:inScheme <http://x.org/colours> ;
    skos:prefLabel "Red" ; skos:notation "R" .
"""


@pytest.fixture
def domain(mock_session_mgr):
    session = DomainSession(mock_session_mgr)
    session.ontology.update(
        {
            "name": "Sales",
            "base_uri": BASE,
            "classes": [
                {
                    "name": "Order",
                    "uri": BASE + "Order",
                    "dataProperties": [
                        {"name": "status", "uri": BASE + "status", "codeListUri": STATUS}
                    ],
                }
            ],
            "properties": [],
        }
    )
    session.code_lists = [
        CodeList.normalize(
            {"uri": STATUS, "label": "Order status", "concepts": [{"label": "Open", "notation": "O"}]},
            base_uri=BASE,
        )
    ]
    session.save()
    return session


def _service(domain):
    return CodeListService(domain)


class TestList:
    def test_each_list_reports_the_attributes_using_it(self, domain):
        (entry,) = _service(domain).list()
        assert entry["uri"] == STATUS
        assert entry["used_by"] == ["Order.status"]

    def test_unused_list_reports_no_users(self, domain):
        _service(domain).save({"label": "Colours"})
        colours = next(e for e in _service(domain).list() if e["label"] == "Colours")
        assert colours["used_by"] == []


class TestSave:
    def test_creating_mints_the_uri_from_the_label_and_persists(self, domain, mock_session_mgr):
        entry = _service(domain).save(
            {"label": "Colours", "concepts": [{"label": "Red", "notation": "R"}]}
        )
        assert entry["uri"] == BASE + "CodeList/Colours"
        reloaded = DomainSession(mock_session_mgr)
        assert [e["label"] for e in reloaded.code_lists] == ["Order status", "Colours"]

    def test_a_base_without_separator_mints_the_same_namespace_as_the_classes(self, domain, mock_session_mgr):
        # Reported on #364: base https://e2e.test/Cust360Auto gave ".../Cust360Auto/CodeList/..."
        domain.ontology.update({"base_uri": "https://e2e.test/Cust360Auto"})
        entry = _service(domain).save({"label": "Contract Status", "concepts": [{"label": "Active", "notation": "A"}]})
        assert entry["uri"] == "https://e2e.test/Cust360Auto#CodeList/Contract_Status"
        assert entry["concepts"][0]["uri"] == "https://e2e.test/Cust360Auto#CodeList/Contract_Status/A"

    def test_creating_a_list_that_already_exists_is_refused(self, domain):
        with pytest.raises(ConflictError):
            _service(domain).save({"label": "Order status"})
        assert len(domain.code_lists) == 1

    def test_updating_keeps_the_uri_and_renames_the_list(self, domain):
        _service(domain).save({"uri": STATUS, "label": "Statuses"})
        assert [e["label"] for e in domain.code_lists] == ["Statuses"]
        assert domain.code_lists[0]["uri"] == STATUS

    def test_update_changes_what_the_attribute_checks(self, domain):
        _service(domain).save(
            {
                "uri": STATUS,
                "label": "Order status",
                "concepts": [{"label": "Open", "notation": "O"}, {"label": "Hold", "notation": "H"}],
            }
        )
        assert CodeList.values(domain.code_lists, STATUS, "notation") == ["O", "H"]

    def test_invalid_list_is_rejected_and_nothing_is_saved(self, domain):
        with pytest.raises(ValidationError):
            _service(domain).save({"uri": STATUS, "label": "", "concepts": []})
        assert domain.code_lists[0]["label"] == "Order status"


class TestDelete:
    def test_unused_list_is_removed(self, domain):
        _service(domain).save({"label": "Colours"})
        uri = BASE + "CodeList/Colours"
        remaining = _service(domain).delete(uri)
        assert uri not in {e["uri"] for e in remaining}

    def test_list_in_use_is_refused_and_names_the_users(self, domain):
        with pytest.raises(ConflictError, match="Order.status"):
            _service(domain).delete(STATUS)
        assert CodeList.find(domain.code_lists, STATUS) is not None

    def test_unknown_list_is_not_found(self, domain):
        with pytest.raises(NotFoundError):
            _service(domain).delete(BASE + "CodeList/missing")


class TestImport:
    def test_merges_by_uri_and_keeps_other_lists(self, domain):
        report = _service(domain).import_skos(SKOS)
        assert report["code_lists"] == 1
        uris = {e["uri"] for e in domain.code_lists}
        assert uris == {STATUS, "http://x.org/colours"}

    def test_same_uri_is_replaced(self, domain):
        turtle = f"""
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
<{STATUS}> a skos:ConceptScheme ; skos:prefLabel "Order status" .
<{STATUS}/r> a skos:Concept ; skos:inScheme <{STATUS}> ; skos:notation "R" .
"""
        _service(domain).import_skos(turtle)
        (entry,) = [e for e in domain.code_lists if e["uri"] == STATUS]
        assert [c["notation"] for c in entry["concepts"]] == ["R"]

    def test_file_without_a_scheme_is_refused(self, domain):
        with pytest.raises(ValidationError, match="No SKOS concept scheme"):
            _service(domain).import_skos("@prefix skos: <http://www.w3.org/2004/02/skos/core#> .")

    def test_malformed_file_is_refused(self, domain):
        with pytest.raises(ValidationError, match="Invalid SKOS"):
            _service(domain).import_skos("<<< not rdf")

    def test_oversized_file_is_refused(self, domain):
        import importlib

        # The package exports the class under the module's name, so import the module explicitly.
        module = importlib.import_module("back.objects.ontology.CodeListService")
        original = module.MAX_IMPORT_CHARS
        module.MAX_IMPORT_CHARS = 10
        try:
            with pytest.raises(ValidationError, match="larger than 5 MB"):
                _service(domain).import_skos(SKOS)
        finally:
            module.MAX_IMPORT_CHARS = original


class TestExport:
    def test_export_then_import_into_an_empty_context_restores_the_lists(
        self, domain, mock_session_mgr
    ):
        text = _service(domain).export_skos("turtle")
        target = DomainSession(type(mock_session_mgr)())
        target.ontology.update({"base_uri": BASE})
        _service(target).import_skos(text)
        assert [e["uri"] for e in target.code_lists] == [STATUS]
        assert target.code_lists[0]["concepts"][0]["notation"] == "O"

    def test_unknown_format_is_refused(self, domain):
        with pytest.raises(ValidationError):
            _service(domain).export_skos("csv")
