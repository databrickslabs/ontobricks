"""IriAlignment: re-home the IRIs minted by OntoBricks under the context Base URI."""

import pytest

from back.core.errors import ValidationError
from back.core.w3c.rdf_utils import replace_exact_uris
from back.objects.ontology.IriAlignment import IriAlignment

pytestmark = pytest.mark.unit

BASE = "https://ontology.databricks.com/Finance#"
LEGACY = "https://ontobricks.com/ontology#"
OLD_CTX = "https://databricks-ontology.com/Cust360Auto#"
FIBO = "https://spec.edmcouncil.org/fibo/ontology/FND/Parties/Parties/"


def _ontology():
    return {
        "base_uri": BASE,
        "classes": [
            {"name": "Payment", "uri": f"{LEGACY}Payment"},
            {"name": "Customerjourneyevent", "uri": f"{OLD_CTX}Customerjourneyevent"},
            {"name": "Invoice", "uri": f"{BASE}Invoice"},
            {"name": "Party", "uri": f"{FIBO}Party"},
            {"name": "Virtual", "uri": f"{OLD_CTX}Virtual", "reference": True,
             "importedFrom": {"domain": "Other", "uri": "https://ontology.databricks.com/Other#Virtual"}},
            {"name": "Copied", "uri": f"{OLD_CTX}Copied",
             "importedFrom": {"domain": "Other", "uri": "https://ontology.databricks.com/Other#Copied"}},
        ],
        "properties": [
            {"name": "haspayment", "uri": f"{LEGACY}haspayment", "type": "ObjectProperty",
             "domain": "Invoice", "range": "Payment"},
            {"name": "amount", "uri": f"{LEGACY}amount", "type": "DatatypeProperty",
             "domain": "Payment", "range": "decimal"},
            {"name": "holds", "uri": f"{FIBO}holds", "type": "ObjectProperty",
             "domain": "Party", "range": "Invoice"},
            {"name": "owns", "uri": "https://ontology.databricks.com/Other#owns",
             "type": "ObjectProperty", "domain": "Invoice", "range": "Payment"},
        ],
    }


class TestPlan:
    def test_minted_namespaces_move_under_the_base_keeping_the_local_name(self):
        renames = IriAlignment.plan(_ontology(), BASE)
        assert renames[f"{LEGACY}Payment"] == f"{BASE}Payment"
        assert renames[f"{OLD_CTX}Customerjourneyevent"] == f"{BASE}Customerjourneyevent"
        assert renames[f"{LEGACY}haspayment"] == f"{BASE}haspayment"
        assert renames[f"{LEGACY}amount"] == f"{BASE}amount"

    def test_already_aligned_external_virtual_and_copied_items_are_kept(self):
        renames = IriAlignment.plan(_ontology(), BASE)
        assert f"{BASE}Invoice" not in renames
        assert f"{FIBO}Party" not in renames
        assert f"{FIBO}holds" not in renames
        assert f"{OLD_CTX}Copied" not in renames

    def test_virtual_entity_takes_back_the_iri_of_its_source_class(self):
        renames = IriAlignment.plan(_ontology(), BASE)
        assert renames[f"{OLD_CTX}Virtual"] == "https://ontology.databricks.com/Other#Virtual"

    def test_virtual_entity_keeps_its_iri_when_the_source_one_is_taken(self):
        onto = _ontology()
        onto["classes"].append({"name": "Squatter", "uri": "https://ontology.databricks.com/Other#Virtual"})
        assert f"{OLD_CTX}Virtual" not in IriAlignment.plan(onto, BASE)

    def test_relationship_in_an_imported_source_namespace_is_kept(self):
        renames = IriAlignment.plan(_ontology(), BASE)
        assert "https://ontology.databricks.com/Other#owns" not in renames

    def test_base_without_separator_gets_a_hash(self):
        renames = IriAlignment.plan(_ontology(), "https://ontology.databricks.com/Finance")
        assert renames[f"{LEGACY}Payment"] == "https://ontology.databricks.com/Finance#Payment"

    def test_new_iri_already_held_by_another_item_is_not_taken(self):
        onto = _ontology()
        onto["classes"].append({"name": "Other", "uri": f"{BASE}Payment"})
        assert f"{LEGACY}Payment" not in IriAlignment.plan(onto, BASE)

    def test_two_items_cannot_claim_the_same_new_iri(self):
        onto = _ontology()
        onto["classes"].append({"name": "PaymentTwin", "uri": f"{OLD_CTX}Payment"})
        renames = IriAlignment.plan(onto, BASE)
        assert [u for u in (f"{LEGACY}Payment", f"{OLD_CTX}Payment") if u in renames] == [
            f"{LEGACY}Payment"
        ]

    def test_extra_host_of_the_previous_base_is_owned(self):
        onto = _ontology()
        onto["classes"].append({"name": "Local", "uri": "https://old.example.org/Claims#Local"})
        assert "https://old.example.org/Claims#Local" not in IriAlignment.plan(onto, BASE)
        renames = IriAlignment.plan(onto, BASE, extra_hosts=["https://old.example.org/Claims#"])
        assert renames["https://old.example.org/Claims#Local"] == f"{BASE}Local"

    def test_nothing_to_do_returns_empty(self):
        assert IriAlignment.plan({"classes": [], "properties": []}, BASE) == {}


def _code_list(scheme, *codes, broader=()):
    return {"uri": scheme, "label": "Status", "description": "", "concepts": [
        {"uri": f"{scheme}/{c}", "label": c, "notation": c, "altLabels": [],
         "definition": "", "broader": list(broader)} for c in codes
    ]}


class TestCodeLists:
    """Lists minted as ``{base}CodeList/{slug}`` move with their concepts (#364)."""

    def _plan(self, *lists, base=BASE, **kwargs):
        return IriAlignment.plan({"code_lists": list(lists)}, base, **kwargs)

    def test_minted_list_moves_with_its_concepts(self):
        assert self._plan(_code_list(f"{OLD_CTX}CodeList/Status", "O", "C")) == {
            f"{OLD_CTX}CodeList/Status": f"{BASE}CodeList/Status",
            f"{OLD_CTX}CodeList/Status/O": f"{BASE}CodeList/Status/O",
            f"{OLD_CTX}CodeList/Status/C": f"{BASE}CodeList/Status/C",
        }

    def test_slash_form_of_the_same_base_moves_to_the_hash_namespace(self):
        old = "https://ontology.databricks.com/Finance/CodeList/Status"
        assert self._plan(_code_list(old))[old] == f"{BASE}CodeList/Status"

    def test_aligned_external_and_hand_written_lists_are_kept(self):
        assert self._plan(
            _code_list(f"{BASE}CodeList/Status", "O"),
            _code_list("https://example.org/CodeList/Status", "O"),
            _code_list("https://ontology.databricks.com/shared/countries", "FR"),
        ) == {}

    def test_list_of_an_imported_source_namespace_is_kept(self):
        onto = _ontology()
        uri = "https://ontology.databricks.com/Other#CodeList/Status"
        onto["code_lists"] = [_code_list(uri, "O")]
        assert uri not in IriAlignment.plan(onto, BASE)

    def test_list_stays_whole_when_the_new_iri_is_taken(self):
        assert self._plan(
            _code_list(f"{BASE}CodeList/Status", "O"),
            _code_list(f"{OLD_CTX}CodeList/Status", "C"),
        ) == {}

    def test_external_concepts_of_a_minted_list_are_kept(self):
        entry = _code_list(f"{OLD_CTX}CodeList/Status")
        entry["concepts"] = [{"uri": "https://example.org/iso/FR", "label": "France"}]
        assert self._plan(entry) == {
            f"{OLD_CTX}CodeList/Status": f"{BASE}CodeList/Status"
        }


class TestReplaceExactUris:
    def test_only_whole_values_match_and_provenance_is_kept(self):
        node = {"a": "x", "b": ["x", "SELECT 'x'"], "importedFrom": {"uri": "x"}}
        assert replace_exact_uris(node, {"x": "y"}) == {
            "a": "y", "b": ["y", "SELECT 'x'"], "importedFrom": {"uri": "x"},
        }


class TestSessionAlign:
    @pytest.fixture
    def session(self, domain_session):
        domain_session.ontology.update(_ontology())
        domain_session.ontology["constraints"] = [{"className": f"{LEGACY}Payment"}]
        domain_session.assignment["entities"] = [
            {"ontology_class": f"{LEGACY}Payment", "sql_query": "SELECT 1"},
            {"ontology_class": f"{BASE}Invoice", "sql_query": "SELECT 2"},
        ]
        domain_session.assignment["relationships"] = [
            {"property": f"{LEGACY}haspayment", "source_class": f"{BASE}Invoice",
             "target_class": f"{LEGACY}Payment"},
        ]
        return domain_session

    def test_dry_run_reports_without_changing_anything(self, session, monkeypatch):
        monkeypatch.setattr(session, "save", lambda: pytest.fail("dry run must not save"))
        result = IriAlignment(session).align(dry_run=True)
        assert result["dry_run"] is True
        assert result["classes"] == 3 and result["properties"] == 2
        assert session.ontology["classes"][0]["uri"] == f"{LEGACY}Payment"

    def test_align_rewrites_ontology_mappings_and_records_the_change(self, session, monkeypatch):
        saved, events = [], []
        monkeypatch.setattr(session, "save", lambda: saved.append(1))
        monkeypatch.setattr(session, "record_change", lambda *a, **k: events.append((a, k)))
        result = IriAlignment(session).align()
        assert result["success"] is True and result["renamed"] == 5
        assert session.ontology["classes"][0]["uri"] == f"{BASE}Payment"
        assert session.ontology["properties"][0]["uri"] == f"{BASE}haspayment"
        assert session.ontology["constraints"][0]["className"] == f"{BASE}Payment"
        assert [e["ontology_class"] for e in session.assignment["entities"]] == [
            f"{BASE}Payment", f"{BASE}Invoice",
        ]
        rel = session.assignment["relationships"][0]
        assert (rel["property"], rel["target_class"]) == (f"{BASE}haspayment", f"{BASE}Payment")
        assert saved == [1]
        assert events[0][0][0] == "iris_aligned"
        assert events[0][1]["meta"]["renamed"] == 5

    def test_attributes_follow_their_code_list(self, session, monkeypatch):
        monkeypatch.setattr(session, "save", lambda: None)
        old = f"{OLD_CTX}CodeList/Status"
        session.ontology["code_lists"] = [_code_list(old, "O", broader=[f"{old}/O"])]
        session.ontology["classes"][0]["dataProperties"] = [
            {"name": "status", "codeListUri": old}
        ]
        result = IriAlignment(session).align()
        new = f"{BASE}CodeList/Status"
        assert result["code_lists"] == 1
        entry = session.ontology["code_lists"][0]
        assert entry["uri"] == new
        assert entry["concepts"][0]["uri"] == f"{new}/O"
        assert entry["concepts"][0]["broader"] == [f"{new}/O"]
        assert session.ontology["classes"][0]["dataProperties"][0]["codeListUri"] == new
        assert IriAlignment(session).align()["renamed"] == 0

    def test_second_run_is_a_no_op(self, session, monkeypatch):
        monkeypatch.setattr(session, "save", lambda: None)
        IriAlignment(session).align()
        assert IriAlignment(session).align()["renamed"] == 0

    def test_missing_base_uri_is_rejected(self, session):
        session.ontology["base_uri"] = ""
        with pytest.raises(ValidationError):
            IriAlignment(session).align()


class TestVersionDoc:
    def test_clone_document_is_re_homed_everywhere(self):
        doc = {
            "info": {"name": "Finance"},
            "versions": {"5": {
                "ontology": _ontology(),
                "assignment": {"entities": [{"ontology_class": f"{LEGACY}Payment"}]},
            }},
        }
        renames = IriAlignment.align_version_doc(doc, "5", BASE, old_base=OLD_CTX)
        body = doc["versions"]["5"]
        assert renames[f"{LEGACY}Payment"] == f"{BASE}Payment"
        assert body["ontology"]["classes"][0]["uri"] == f"{BASE}Payment"
        assert body["assignment"]["entities"][0]["ontology_class"] == f"{BASE}Payment"
        # Previous base host is owned, so the old-context class moves too.
        assert body["ontology"]["classes"][1]["uri"] == f"{BASE}Customerjourneyevent"

    def test_document_without_ontology_is_left_alone(self):
        doc = {"info": {}, "versions": {"1": {}}}
        assert IriAlignment.align_version_doc(doc, "1", BASE) == {}
