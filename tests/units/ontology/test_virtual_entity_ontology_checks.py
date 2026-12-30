"""Ontology-side checks for virtual (reference) entities.

Covers the corners the main suites leave out: re-linking, hierarchy-scope
snapshots, the change log, edit/delete guards, the design checks and the OWL
export of a context that holds virtual entities.
"""

import pytest
from rdflib import Graph, URIRef
from rdflib.namespace import OWL, RDF, RDFS

from back.core.errors import NotFoundError, ValidationError
from back.objects.ontology.DesignChecks import DesignChecks
from back.objects.ontology.Editor import Editor
from back.objects.ontology.EntityImport import EntityImport, _normalized, _snapshot
from back.objects.ontology.Owl import Owl

pytestmark = pytest.mark.unit

SRC = "http://src.org/onto#"
TGT = "http://tgt.org/onto#"


def _source(scope=None, base=SRC):
    ontology = {
        "base_uri": base,
        "classes": [
            {"name": "Person", "uri": f"{base}Person", "label": "Person", "parent": "",
             "dataProperties": [{"name": "fullName", "uri": f"{base}fullName"}]},
            {"name": "Customer", "uri": f"{base}Customer", "label": "Customer",
             "parent": "Person", "dataProperties": []},
            {"name": "Order", "uri": f"{base}Order", "label": "Order", "parent": "",
             "dataProperties": []},
            {"name": "Address", "uri": f"{base}Address", "label": "Address", "parent": "",
             "dataProperties": []},
        ],
        "properties": [
            {"name": "places", "uri": f"{base}places", "type": "ObjectProperty",
             "domain": "Customer", "range": "Order"},
        ],
    }
    if scope:
        ontology["identity_scope"] = scope
    return ontology


def _local(name, **extra):
    return {"name": name, "uri": f"{TGT}{name}", "label": name, "parent": "",
            "dataProperties": [], **extra}


@pytest.fixture
def target(domain_session):
    domain_session.ontology["base_uri"] = TGT
    domain_session.ontology["classes"] = [_local("Address")]
    domain_session.ontology["properties"] = []
    return domain_session


def _import(session, source=None, *, names=(), links=(), renames=None):
    return EntityImport(session).import_entities(
        source or _source(), list(names), renames or {},
        source_domain="Sales", source_version="3", links=list(links),
    )


def _cls(session, name):
    return next(c for c in session.ontology["classes"] if c["name"] == name)


class TestLinkEdgeCases:
    def test_repeated_names_are_linked_once(self, target):
        result = _import(target, links=["Order", "Order"])
        assert result["linked"] == ["Order"]
        assert [c["name"] for c in target.ontology["classes"]].count("Order") == 1

    def test_no_relationship_between_two_converted_local_classes(self, target):
        """Both ends already exist here: nothing new to relate (as for copied entities)."""
        target.ontology["classes"] += [_local("Customer"), _local("Order")]
        result = _import(target, links=["Customer", "Order"])
        assert result["linked"] == ["Customer", "Order"]
        assert result["relationships"] == []
        assert target.ontology["properties"] == []

    def test_conversion_leaves_label_and_description_untouched(self, target):
        target.ontology["classes"].append(
            _local("Customer", label="Client", description="Our buyers")
        )
        _import(target, links=["Customer"])
        customer = _cls(target, "Customer")
        assert customer["reference"] is True
        assert (customer["label"], customer["description"]) == ("Client", "Our buyers")

    def test_parent_is_kept_when_the_parent_is_virtual_too(self, target):
        _import(target, links=["Customer", "Person"])
        assert _cls(target, "Customer")["parent"] == "Person"
        assert _cls(target, "Person")["reference"] is True

    def test_absent_entity_under_hierarchy_scope_snapshots_the_root_segment(self, target):
        _import(target, _source("hierarchy"), links=["Customer"])
        customer = _cls(target, "Customer")
        assert customer["importedFrom"]["segment"] == "Person"
        assert customer["importedFrom"]["instance_base"] == "http://src.org/onto/"
        assert customer["parent"] == ""

    def test_relinking_refreshes_the_snapshot_when_the_source_moves(self, target):
        target.ontology["classes"].append(_local("Customer"))
        _import(target, links=["Customer"])
        _import(target, _source(base="http://new.org/onto#"), links=["Customer"])
        customer = _cls(target, "Customer")
        assert customer["reference"] is True
        assert customer["importedFrom"]["instance_base"] == "http://new.org/onto/"
        assert customer["importedFrom"]["uri"] == "http://new.org/onto#Customer"
        assert [c["name"] for c in target.ontology["classes"]].count("Customer") == 1

    def test_link_unlink_relink_round_trip(self, target):
        _import(target, links=["Address"])
        first = dict(_cls(target, "Address")["importedFrom"])
        EntityImport(target).unlink_reference("Address")
        assert "reference" not in _cls(target, "Address")
        _import(target, links=["Address"])
        again = _cls(target, "Address")
        assert again["reference"] is True
        assert again["importedFrom"] == first


class TestChangeLog:
    def test_import_records_the_links_in_the_change_log(self, target, monkeypatch):
        events = []
        monkeypatch.setattr(target, "record_change", lambda *a, **k: events.append((a, k)))
        _import(target, names=["Person"], links=["Order"])
        (args, kwargs), = events
        assert args == ("entities_imported",)
        assert kwargs["entity_ref"] == "Sales"
        assert kwargs["meta"]["linked"] == ["Order"]
        assert kwargs["meta"]["entities"] == ["Person"]
        assert "1 links" in kwargs["summary"]

    def test_unlink_records_saves_and_clears_generated_content(self, target, monkeypatch):
        _import(target, links=["Address"])
        events, saves, cleared = [], [], []
        monkeypatch.setattr(target, "record_change", lambda *a, **k: events.append((a, k)))
        monkeypatch.setattr(target, "save", lambda: saves.append(1))
        monkeypatch.setattr(target, "clear_generated_content", lambda: cleared.append(1))
        EntityImport(target).unlink_reference("Address")
        assert [a[0] for a, _ in events] == ["entity_unlinked"]
        assert "Sales" in events[0][1]["summary"]
        assert saves == [1] and cleared == [1]


class TestEditAndDeleteGuards:
    def test_unlinked_class_can_be_edited_again(self, target):
        uri = f"{SRC}Address"  # a converted class takes the source IRI
        _import(target, links=["Address"])
        with pytest.raises(ValidationError):
            Editor(target).update_class({"uri": uri, "name": "Address", "label": "Delivery"})
        EntityImport(target).unlink_reference("Address")
        Editor(target).update_class({"uri": uri, "name": "Address", "label": "Delivery"})
        address = _cls(target, "Address")
        assert address["label"] == "Delivery"
        assert "reference" not in address
        assert address["importedFrom"]["domain"] == "Sales"

    def test_payload_cannot_unlink_a_virtual_class(self, target):
        _import(target, links=["Address"])
        with pytest.raises(ValidationError, match="Sales"):
            Editor(target).update_class(
                {"uri": f"{SRC}Address", "name": "Address", "label": "X", "reference": False}
            )
        assert _cls(target, "Address")["reference"] is True

    def test_deleting_a_virtual_class_drops_its_leftover_entity_mapping(self, target):
        target.assignment["entities"] = [
            {"ontology_class": f"{TGT}Address", "sql_query": "SELECT 1", "id_column": "id"}
        ]
        _import(target, links=["Address"])
        assert target.assignment["entities"][0]["ontology_class"] == f"{SRC}Address"
        result = Editor(target).delete_class_by_uri(f"{SRC}Address")
        assert result["mapping_removed"] is True
        assert target.get_entity_mappings() == []

    def test_catalog_still_flags_a_linked_entity_as_existing(self, target):
        _import(target, links=["Address"])
        catalog = EntityImport.build_catalog(
            {"base_uri": SRC, "classes": [{"name": "Address", "uri": f"{SRC}Address"}],
             "properties": []},
            target.ontology,
            {"entities": [{"ontology_class": f"{SRC}Address"}]},
        )
        (address,) = catalog["entities"]
        assert address["exists"] is True
        assert address["existing_mapped"] is True


class TestDesignChecksWithVirtualEntities:
    @staticmethod
    def _rules(result, uri):
        return {f["rule"] for f in result["findings"] if f["uri"] == uri}

    @staticmethod
    def _virtual(**extra):
        return _local("Client", reference=True, importedFrom={"domain": "Sales"}, **extra)

    def test_virtual_end_of_a_relationship_is_a_valid_endpoint(self):
        order = _local("Order")
        relationship = {"name": "placedBy", "uri": f"{TGT}placedBy", "label": "placedBy",
                        "type": "ObjectProperty", "domain": "Order", "range": "Client"}
        result = DesignChecks.run([order, self._virtual()], [relationship], [])
        assert self._rules(result, f"{TGT}Client") & {"DC-E01", "DC-E02", "DC-E03", "DC-W01"} == set()
        assert result["summary"]["error"] == 0

    def test_isolated_virtual_entity_is_an_orphan_warning(self):
        result = DesignChecks.run([self._virtual()], [], [])
        assert "DC-W01" in self._rules(result, f"{TGT}Client")

    def test_missing_parent_of_a_virtual_entity_is_a_broken_parent(self):
        result = DesignChecks.run([self._virtual(parent="Ghost")], [], [])
        assert "DC-E01" in self._rules(result, f"{TGT}Client")

    def test_relationship_to_a_deleted_virtual_entity_has_a_broken_range(self, target):
        target.ontology["classes"] = [_local("Order")]
        _import(target, links=["Customer"])
        target.ontology["properties"].append(
            {"name": "ownedBy", "uri": f"{TGT}ownedBy", "label": "ownedBy",
             "type": "ObjectProperty", "domain": "Order", "range": "Customer"}
        )
        Editor(target).delete_class_by_uri(f"{SRC}Customer")
        result = DesignChecks.run(target.get_classes(), target.get_properties(), [])
        assert "DC-E03" in self._rules(result, f"{TGT}ownedBy")


class TestOwlExport:
    def test_virtual_class_is_exported_as_a_plain_class_without_provenance(self):
        client = _local("Client", reference=True, importedFrom={
            "domain": "Sales", "uri": f"{SRC}Client",
            "instance_base": "http://src.org/onto/", "segment": "Client"})
        ontology = {
            "name": "t", "base_uri": TGT,
            "classes": [client, _local("Order")],
            "properties": [{"name": "placedBy", "uri": f"{TGT}placedBy", "label": "placedBy",
                            "type": "ObjectProperty", "domain": "Order", "range": "Client"}],
        }
        turtle = Owl.generate_owl(ontology)
        graph = Graph().parse(data=turtle, format="turtle")
        assert (URIRef(f"{TGT}Client"), RDF.type, OWL.Class) in graph
        assert (URIRef(f"{TGT}placedBy"), RDFS.range, URIRef(f"{TGT}Client")) in graph
        assert "importedFrom" not in turtle and "Sales" not in turtle
        assert "src.org" not in turtle


class TestSnapshotDrift:
    @staticmethod
    def _virtual(name="Customer", uri=f"{SRC}Customer", domain="Sales", source=None):
        source = _normalized(source or _source())
        src_cls = next(c for c in source["classes"] if c["uri"] == uri)
        snap = {"domain": domain, "version": "3", "uri": uri, **_snapshot(source, src_cls)}
        return {"name": name, "uri": f"{TGT}{name}", "label": name, "reference": True,
                "importedFrom": snap}

    def test_switching_the_source_to_hierarchy_scope_is_reported(self):
        ontology = {"classes": [self._virtual()]}
        rows = EntityImport.snapshot_warnings(ontology, {("Sales", "3"): _source("hierarchy")})
        assert len(rows) == 1
        detail = rows[0]["checks"][0]["detail"]
        assert "http://src.org/onto/Person/" in detail
        assert "http://src.org/onto/Customer/" in detail

    def test_renamed_source_entity_with_the_same_iri_is_still_fresh(self):
        renamed = _source()
        next(c for c in renamed["classes"] if c["name"] == "Customer")["name"] = "Client"
        ontology = {"classes": [self._virtual()]}
        assert EntityImport.snapshot_warnings(ontology, {("Sales", "3"): renamed}) == []

    def test_each_stale_entity_gets_its_own_row_in_class_order(self):
        customer = self._virtual("Customer")
        customer["importedFrom"]["instance_base"] = "http://old.org/onto/"
        order = self._virtual("Order", f"{SRC}Order")
        order["importedFrom"]["segment"] = "Purchase"
        fresh = self._virtual("Person", f"{SRC}Person")
        rows = EntityImport.snapshot_warnings(
            {"classes": [customer, fresh, order]}, {("Sales", "3"): _source()}
        )
        assert [r["label"] for r in rows] == ["Customer", "Order"]

    def test_reference_without_a_source_context_is_not_checked(self):
        orphan = {"name": "Order", "uri": f"{TGT}Order", "label": "Order",
                  "reference": True, "importedFrom": {}}
        assert EntityImport.snapshot_warnings({"classes": [orphan]}, {}) == []

    def test_only_the_missing_source_is_reported_unreadable(self):
        ops = self._virtual("Order", f"{SRC}Order", domain="Ops")
        ontology = {"classes": [self._virtual(), ops]}
        rows = EntityImport.snapshot_warnings(ontology, {("Sales", "3"): _source()})
        assert [r["source"] for r in rows] == ["Virtual: Ops"]
        assert "Could not read context 'Ops'" in rows[0]["checks"][0]["detail"]


class TestSourceView:
    """The read-only view of a virtual entity comes from its source, nothing is stored."""

    @staticmethod
    def _rich_source():
        src = _source()
        src["classes"][1]["dataProperties"] = [{"name": "email", "uri": f"{SRC}email"}]
        src["classes"][1]["virtualAttributes"] = [{"name": "score", "function": "f"}]
        src["classes"][1]["actions"] = [{"name": "notify"}]
        src["classes"][1]["bridges"] = [{"domain": "Ops", "class": "Client"}]
        src["classes"][1]["datasets"] = [{"table": "main.crm.customers"}]
        src["constraints"] = [
            {"className": "Customer", "type": "disjointWith", "disjointClasses": ["Order"]},
            {"className": "Order", "type": "disjointWith", "disjointClasses": ["Customer"]},
        ]
        return src

    @staticmethod
    def _reference(**extra):
        return {"name": "Customer", "uri": f"{TGT}Customer", "reference": True,
                "importedFrom": {"domain": "Sales", "uri": f"{SRC}Customer"}, **extra}

    def test_returns_the_source_model_behaviour_links_and_attributes(self):
        view = EntityImport.source_view(self._rich_source(), self._reference())
        entity = view["entity"]
        assert [a["name"] for a in entity["dataProperties"]] == ["email"]
        assert entity["virtualAttributes"][0]["name"] == "score"
        assert entity["actions"] == [{"name": "notify"}]
        assert entity["bridges"] == [{"domain": "Ops", "class": "Client"}]
        assert entity["datasets"] == [{"table": "main.crm.customers"}]
        assert entity["parent"] == "Person"

    def test_only_the_source_class_constraints_are_returned(self):
        view = EntityImport.source_view(self._rich_source(), self._reference())
        assert view["constraints"] == [
            {"className": "Customer", "type": "disjointWith", "disjointClasses": ["Order"]}
        ]

    def test_missing_source_fields_come_back_as_none(self):
        view = EntityImport.source_view(self._rich_source(), self._reference())
        assert view["entity"]["dashboard"] is None
        assert view["entity"]["dashboardParams"] is None

    def test_matches_by_name_when_the_iri_moved(self):
        ref = self._reference(importedFrom={"domain": "Sales", "uri": "http://gone#Customer"})
        view = EntityImport.source_view(self._rich_source(), ref)
        assert [a["name"] for a in view["entity"]["dataProperties"]] == ["email"]

    def test_the_source_entity_must_still_exist(self):
        ref = self._reference(name="Ghost", importedFrom={"domain": "Sales", "uri": "http://gone#Ghost"})
        with pytest.raises(NotFoundError, match="no longer exists in context 'Sales'"):
            EntityImport.source_view(self._rich_source(), ref)

    def test_the_local_copy_is_not_read(self):
        ref = self._reference(dataProperties=[{"name": "stale"}])
        view = EntityImport.source_view(self._rich_source(), ref)
        assert [a["name"] for a in view["entity"]["dataProperties"]] == ["email"]
