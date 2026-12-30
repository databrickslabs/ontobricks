"""Rules for copying entities from another registry domain (Studio Add Entity)."""

import copy

import pytest

from back.core.errors import NotFoundError, ValidationError
from back.objects.ontology.EntityImport import EntityImport
from back.objects.ontology.Owl import Owl

pytestmark = pytest.mark.unit

SRC = "http://src.org/onto#"


def _source():
    return {
        "base_uri": SRC,
        "classes": [
            {"name": "Person", "uri": f"{SRC}Person", "label": "Person", "emoji": "👤",
             "parent": "", "dataProperties": [{"name": "fullName", "uri": f"{SRC}fullName"}]},
            {"name": "Customer", "uri": f"{SRC}Customer", "label": "Customer", "parent": "Person",
             "dataProperties": [{"name": "email", "uri": f"{SRC}email"}],
             "dataset": {"fullName": "main.crm.customers"}, "bridges": [{"x": 1}],
             "actions": [{"y": 1}], "dashboard": "d", "dashboardParams": {"a": 1}},
            {"name": "Order", "uri": f"{SRC}Order", "label": "Order", "parent": "", "dataProperties": []},
            {"name": "Address", "uri": f"{SRC}Address", "label": "Address", "parent": "", "dataProperties": []},
        ],
        "properties": [
            {"name": "places", "uri": f"{SRC}places", "type": "ObjectProperty",
             "domain": "Customer", "range": "Order"},
            {"name": "livesAt", "uri": f"{SRC}livesAt", "type": "ObjectProperty",
             "domain": "Person", "range": "Address"},
            {"name": "amount", "uri": f"{SRC}amount", "type": "DatatypeProperty",
             "domain": "Order", "range": "decimal"},
        ],
    }


@pytest.fixture
def target(domain_session):
    domain_session.ontology["base_uri"] = "http://tgt.org/onto#"
    domain_session.ontology["classes"] = [
        {"name": "Address", "uri": "http://tgt.org/onto#Address", "label": "Address", "parent": ""},
    ]
    domain_session.ontology["properties"] = []
    return domain_session


def _run(session, names, renames=None):
    return EntityImport(session).import_entities(
        _source(), names, renames or {}, source_domain="Sales", source_version="3"
    )


def _cls(session, name):
    return next(c for c in session.ontology["classes"] if c["name"] == name)


class TestCatalog:
    def test_lists_entities_with_exists_flag_and_relationships_only(self, target):
        cat = EntityImport.build_catalog(_source(), target.ontology)
        by_name = {e["name"]: e for e in cat["entities"]}
        assert set(by_name) == {"Person", "Customer", "Order", "Address"}
        assert by_name["Address"]["exists"] is True
        assert by_name["Customer"]["exists"] is False
        assert by_name["Customer"]["parent"] == "Person"
        assert by_name["Person"]["attributes"] == 1
        assert {r["name"] for r in cat["relationships"]} == {"places", "livesAt"}


class TestClassCopy:
    def test_copies_with_source_uris_and_provenance(self, target):
        result = _run(target, ["Order"])
        assert result["imported"] == ["Order"]
        order = _cls(target, "Order")
        assert order["uri"] == f"{SRC}Order"
        assert order["importedFrom"] == {"domain": "Sales", "version": "3", "uri": f"{SRC}Order"}

    def test_generated_owl_keeps_source_iri(self, target):
        _run(target, ["Order"])
        turtle = Owl.generate_owl(target.ontology)
        assert f"{SRC}Order" in turtle

    def test_attribute_uris_kept_and_mapping_fields_dropped(self, target):
        _run(target, ["Customer"])
        customer = _cls(target, "Customer")
        assert customer["dataProperties"][0]["uri"] == f"{SRC}email"
        for field in ("dataset", "bridges", "actions", "dashboard", "dashboardParams"):
            assert field not in customer

    def test_top_level_datatype_properties_become_attributes(self, target):
        source = _source()
        source["properties"].append(
            {"name": "status", "uri": f"{SRC}status", "type": "DatatypeProperty",
             "domain": "Address", "range": "string"}
        )
        cat = EntityImport.build_catalog(source, {"classes": []})
        assert next(e for e in cat["entities"] if e["name"] == "Order")["attributes"] == 1
        EntityImport(target).import_entities(
            source, ["Order"], {}, source_domain="Sales", source_version="3"
        )
        attrs = _cls(target, "Order")["dataProperties"]
        assert [(a["name"], a["uri"]) for a in attrs] == [("amount", f"{SRC}amount")]

    def test_empty_source_uri_falls_back_to_target_base(self, target):
        source = _source()
        order = next(c for c in source["classes"] if c["name"] == "Order")
        order["uri"] = ""
        EntityImport(target).import_entities(
            source, ["Order"], {}, source_domain="Sales", source_version="3"
        )
        assert _cls(target, "Order")["uri"] == "http://tgt.org/onto#Order"

    def test_parent_kept_when_imported(self, target):
        _run(target, ["Customer", "Person"])
        assert _cls(target, "Customer")["parent"] == "Person"

    def test_parent_cleared_when_not_resolvable(self, target):
        _run(target, ["Customer"])
        assert _cls(target, "Customer")["parent"] == ""


class TestRelationships:
    def test_between_two_imported_entities(self, target):
        result = _run(target, ["Customer", "Order"])
        assert result["relationships"] == ["places"]
        rel = next(p for p in target.ontology["properties"] if p["name"] == "places")
        assert (rel["domain"], rel["range"]) == ("Customer", "Order")
        assert rel["uri"] == f"{SRC}places"

    def test_to_existing_same_name_class_not_selected_is_not_imported(self, target):
        # Address exists locally with the same name but is not part of the import:
        # livesAt must not be pulled in.
        result = _run(target, ["Person"])
        assert result["relationships"] == []
        assert target.ontology["properties"] == []

    def test_skipped_when_endpoint_unresolved(self, target):
        result = _run(target, ["Customer"])
        assert result["relationships"] == []

    def test_none_when_both_endpoints_already_exist(self, target):
        target.ontology["classes"].append({"name": "Person", "uri": "http://tgt.org/onto#Person"})
        result = _run(target, ["Person", "Address"])
        assert result["imported"] == []
        assert result["relationships"] == []

    def test_skipped_when_name_already_used(self, target):
        target.ontology["properties"] = [
            {"name": "places", "uri": "http://tgt.org/onto#places", "domain": "Address", "range": "Address"},
        ]
        result = _run(target, ["Customer", "Order"])
        assert result["skipped_relationships"] == [{"name": "places", "reason": "name_exists"}]


class TestConflicts:
    def test_existing_entity_is_skipped_and_reused(self, target):
        result = _run(target, ["Address", "Person"])
        assert result["skipped"] == [{"name": "Address", "reason": "exists"}]
        assert result["imported"] == ["Person"]
        assert result["relationships"] == ["livesAt"]
        assert [c["name"] for c in target.ontology["classes"]].count("Address") == 1

    def test_rename_imports_under_new_name_and_remaps_relationships(self, target):
        result = _run(target, ["Address", "Person"], {"Address": "SalesAddress"})
        assert set(result["imported"]) == {"SalesAddress", "Person"}
        sales = _cls(target, "SalesAddress")
        assert sales["uri"] == f"{SRC}SalesAddress"
        assert sales["importedFrom"]["uri"] == f"{SRC}Address"
        rel = next(p for p in target.ontology["properties"] if p["name"] == "livesAt")
        assert rel["range"] == "SalesAddress"

    @pytest.mark.parametrize("bad", ["", "has space", "1abc", "address"])
    def test_invalid_rename_rejected(self, target, bad):
        with pytest.raises(ValidationError):
            _run(target, ["Address"], {"Address": bad})

    def test_unknown_entity_rejected(self, target):
        with pytest.raises(ValidationError):
            _run(target, ["Ghost"])

    def test_nothing_saved_when_nothing_imported(self, target, monkeypatch):
        calls = []
        monkeypatch.setattr(target, "save", lambda: calls.append(1))
        _run(target, ["Address"])
        assert calls == []


def _link(session, names=(), links=(), renames=None, source=None):
    return EntityImport(session).import_entities(
        source or _source(), list(names), renames or {},
        source_domain="Sales", source_version="3", links=list(links),
    )


@pytest.fixture
def target_with_customer(target):
    target.ontology["classes"].append(
        {"name": "Customer", "uri": "http://tgt.org/onto#Customer", "label": "Customer",
         "parent": "", "dataProperties": []}
    )
    return target


class TestLinkToSource:
    def test_link_marks_existing_class_as_reference_with_snapshot(self, target):
        result = _link(target, links=["Address"])
        assert result["linked"] == ["Address"]
        addr = _cls(target, "Address")
        assert addr["reference"] is True
        assert addr["uri"] == f"{SRC}Address"
        assert addr["importedFrom"] == {
            "domain": "Sales", "version": "3", "uri": f"{SRC}Address",
            "instance_base": "http://src.org/onto/", "segment": "Address",
        }

    def test_link_does_not_copy_attributes_or_parent(self, target_with_customer):
        _link(target_with_customer, links=["Customer"])
        customer = _cls(target_with_customer, "Customer")
        assert customer["dataProperties"] == []
        assert customer["parent"] == ""
        assert "dataset" not in customer

    def test_link_snapshot_uses_hierarchy_root_segment(self, target_with_customer):
        source = _source()
        source["identity_scope"] = "hierarchy"
        _link(target_with_customer, links=["Customer"], source=source)
        assert _cls(target_with_customer, "Customer")["importedFrom"]["segment"] == "Person"

    def test_link_alone_is_saved(self, target, monkeypatch):
        calls = []
        monkeypatch.setattr(target, "save", lambda: calls.append(1))
        result = _link(target, links=["Address"])
        assert result["imported"] == []
        assert calls == [1]

    def test_relationship_to_linked_class_is_created(self, target):
        result = _link(target, names=["Person"], links=["Address"])
        assert result["relationships"] == ["livesAt"]
        rel = next(p for p in target.ontology["properties"] if p["name"] == "livesAt")
        assert (rel["domain"], rel["range"]) == ("Person", "Address")

    def test_link_requires_name_in_source(self, target):
        with pytest.raises(ValidationError):
            _link(target, links=["Ghost"])

    def test_link_and_rename_for_same_entity_rejected(self, target):
        with pytest.raises(ValidationError):
            _link(target, links=["Address"], renames={"Address": "SalesAddress"})

    def test_link_and_copy_for_same_entity_rejected(self, target):
        with pytest.raises(ValidationError):
            _link(target, names=["Address"], links=["Address"])

    def test_nothing_saved_when_link_is_rejected(self, target, monkeypatch):
        calls = []
        monkeypatch.setattr(target, "save", lambda: calls.append(1))
        with pytest.raises(ValidationError):
            _link(target, links=["Ghost"])
        assert calls == []


class TestLinkReplacesClassUri:
    """A same-named local class converted to virtual takes the source class IRI."""

    OLD = "http://tgt.org/onto#Customer"

    def _populate(self, session):
        session.ontology["constraints"] = [
            {"type": "valueCheck", "className": self.OLD, "attributeName": "email"},
            {"type": "valueCheck", "className": "http://tgt.org/onto#Address"},
        ]
        session.ontology["shacl_shapes"] = [
            {"id": "s1", "target": {"class": self.OLD}, "nested": [self.OLD, "keep"]},
        ]
        session.ontology["cohort_rules"] = [{"name": "r", "classUri": self.OLD}]
        session.assignment["entities"] = [
            {"ontology_class": self.OLD, "sql_query": "SELECT 1"},
            {"ontology_class": "http://tgt.org/onto#Address", "sql_query": "SELECT 2"},
        ]
        session.assignment["relationships"] = [
            {"property": "http://tgt.org/onto#places", "source_class": self.OLD,
             "target_class": "http://tgt.org/onto#Address", "sql_query": f"SELECT '{self.OLD}'"},
        ]

    def test_converted_class_takes_source_uri_and_reports_the_rename(self, target_with_customer):
        result = _link(target_with_customer, links=["Customer"])
        assert _cls(target_with_customer, "Customer")["uri"] == f"{SRC}Customer"
        assert result["uri_renames"] == {self.OLD: f"{SRC}Customer"}

    def test_references_are_rewritten_everywhere(self, target_with_customer):
        self._populate(target_with_customer)
        _link(target_with_customer, links=["Customer"])
        new = f"{SRC}Customer"
        onto = target_with_customer.ontology
        assert onto["constraints"][0]["className"] == new
        assert onto["constraints"][1]["className"] == "http://tgt.org/onto#Address"
        assert onto["shacl_shapes"][0]["target"]["class"] == new
        assert onto["shacl_shapes"][0]["nested"] == [new, "keep"]
        assert onto["cohort_rules"][0]["classUri"] == new
        entities = target_with_customer.assignment["entities"]
        assert [e["ontology_class"] for e in entities] == [new, "http://tgt.org/onto#Address"]
        rel = target_with_customer.assignment["relationships"][0]
        assert (rel["source_class"], rel["target_class"]) == (new, "http://tgt.org/onto#Address")
        assert rel["sql_query"] == f"SELECT '{self.OLD}'"  # only whole-value matches are rewritten

    def test_import_provenance_is_never_rewritten(self, target_with_customer):
        _cls(target_with_customer, "Customer")["importedFrom"] = {"domain": "Old", "uri": self.OLD}
        _link(target_with_customer, links=["Customer"])
        assert _cls(target_with_customer, "Customer")["importedFrom"]["domain"] == "Sales"
        other = {"name": "Twin", "uri": "http://tgt.org/onto#Twin",
                 "importedFrom": {"domain": "Old", "uri": self.OLD}}
        target_with_customer.ontology["classes"].append(other)
        _link(target_with_customer, links=["Customer"])
        assert other["importedFrom"]["uri"] == self.OLD

    def test_uri_is_kept_when_another_class_already_owns_the_source_uri(self, target_with_customer):
        target_with_customer.ontology["classes"].append(
            {"name": "Twin", "uri": f"{SRC}Customer", "label": "Twin"}
        )
        result = _link(target_with_customer, links=["Customer"])
        assert _cls(target_with_customer, "Customer")["uri"] == self.OLD
        assert result["uri_renames"] == {}

    def test_second_import_is_a_no_op_for_uris(self, target_with_customer):
        _link(target_with_customer, links=["Customer"])
        result = _link(target_with_customer, links=["Customer"])
        assert result["uri_renames"] == {}
        assert _cls(target_with_customer, "Customer")["uri"] == f"{SRC}Customer"

    def test_unlink_keeps_the_source_uri(self, target_with_customer):
        _link(target_with_customer, links=["Customer"])
        EntityImport(target_with_customer).unlink_reference("Customer")
        assert _cls(target_with_customer, "Customer")["uri"] == f"{SRC}Customer"

    def test_change_is_recorded_with_the_renames(self, target_with_customer, monkeypatch):
        seen = {}
        monkeypatch.setattr(
            target_with_customer, "record_change",
            lambda *a, **k: seen.update(k),
        )
        _link(target_with_customer, links=["Customer"])
        assert seen["meta"]["uri_renames"] == {self.OLD: f"{SRC}Customer"}


class TestVirtualAbsent:
    """A virtual entity absent from the current context is created as a reference class."""

    def test_absent_entity_is_created_as_reference_with_source_uri(self, target):
        result = _link(target, links=["Order"])
        assert result["linked"] == ["Order"]
        assert result["imported"] == []
        order = _cls(target, "Order")
        assert order["reference"] is True
        assert order["uri"] == f"{SRC}Order"
        assert order["importedFrom"] == {
            "domain": "Sales", "version": "3", "uri": f"{SRC}Order",
            "instance_base": "http://src.org/onto/", "segment": "Order",
        }

    def test_absent_reference_keeps_attributes_without_domain_bound_fields(self, target):
        _link(target, links=["Customer"])
        customer = _cls(target, "Customer")
        assert [a["name"] for a in customer["dataProperties"]] == ["email"]
        assert "dataset" not in customer and "bridges" not in customer
        assert customer["parent"] == ""

    def test_relationship_between_two_virtual_entities_is_created(self, target):
        result = _link(target, links=["Customer", "Order"])
        assert result["relationships"] == ["places"]
        rel = next(p for p in target.ontology["properties"] if p["name"] == "places")
        assert (rel["domain"], rel["range"]) == ("Customer", "Order")

    def test_copy_and_virtual_mix(self, target):
        result = _link(target, names=["Person"], links=["Order"])
        assert result["imported"] == ["Person"]
        assert result["linked"] == ["Order"]
        assert "reference" not in _cls(target, "Person")
        assert _cls(target, "Order")["reference"] is True

    def test_absent_virtual_alone_is_saved(self, target, monkeypatch):
        calls = []
        monkeypatch.setattr(target, "save", lambda: calls.append(1))
        _link(target, links=["Order"])
        assert calls == [1]


class TestCatalogMapping:
    def test_flags_class_with_active_entity_mapping(self, target):
        assignment = {"entities": [{"ontology_class": "http://tgt.org/onto#Address"}]}
        cat = EntityImport.build_catalog(_source(), target.ontology, assignment)
        by_name = {e["name"]: e for e in cat["entities"]}
        assert by_name["Address"]["existing_mapped"] is True
        assert by_name["Person"]["existing_mapped"] is False

    def test_excluded_mapping_does_not_count(self, target):
        assignment = {"entities": [
            {"ontology_class": "http://tgt.org/onto#Address", "excluded": True}]}
        cat = EntityImport.build_catalog(_source(), target.ontology, assignment)
        assert next(e for e in cat["entities"] if e["name"] == "Address")["existing_mapped"] is False


class TestChainedSnapshot:
    """A source class that is itself virtual keeps the namespace it was frozen with."""

    MASTER = "http://master.org/onto/"

    @classmethod
    def _chained_source(cls):
        source = _source()
        source["classes"] = [
            c for c in source["classes"] if c["name"] != "Address"
        ] + [{
            "name": "Address", "uri": f"{SRC}Address", "label": "Address", "parent": "",
            "reference": True, "dataProperties": [],
            "importedFrom": {"domain": "Master", "version": "1", "uri": "http://master.org/onto#Address",
                             "instance_base": cls.MASTER, "segment": "Address"},
        }]
        return source

    def test_snapshot_of_a_virtual_class_reuses_its_frozen_base(self):
        from back.objects.ontology.EntityImport import _snapshot

        source = self._chained_source()
        addr = next(c for c in source["classes"] if c["name"] == "Address")
        assert _snapshot(source, addr) == {"instance_base": self.MASTER, "segment": "Address"}

    def test_snapshot_of_a_local_class_still_uses_the_source_base(self):
        from back.objects.ontology.EntityImport import _snapshot

        source = _source()
        order = next(c for c in source["classes"] if c["name"] == "Order")
        assert _snapshot(source, order) == {
            "instance_base": "http://src.org/onto/", "segment": "Order",
        }

    def test_link_through_a_virtual_source_points_at_the_minting_namespace(self, target):
        result = _link(target, links=["Address"], source=self._chained_source())
        assert result["linked"] == ["Address"]
        origin = _cls(target, "Address")["importedFrom"]
        assert origin["domain"] == "Sales"
        assert origin["instance_base"] == self.MASTER
        assert origin["segment"] == "Address"


class TestRepinRefreshesSnapshot:
    def test_repin_updates_the_frozen_snapshot_in_place(self, target):
        _link(target, links=["Address"])
        moved = _source()
        moved["base_uri"] = "http://new.org/onto#"
        EntityImport(target).repin_reference("Address", moved, "4")
        origin = _cls(target, "Address")["importedFrom"]
        assert origin["version"] == "4"
        assert origin["instance_base"] == "http://new.org/onto/"
        assert origin["segment"] == "Address"
        assert "snapshot" not in origin


class TestUnlink:
    def test_unlink_clears_reference_and_keeps_provenance(self, target):
        _link(target, links=["Address"])
        result = EntityImport(target).unlink_reference("Address")
        assert result == {"success": True, "name": "Address"}
        addr = _cls(target, "Address")
        assert "reference" not in addr
        assert addr["importedFrom"]["domain"] == "Sales"

    def test_unlink_rejects_class_that_is_not_linked(self, target):
        with pytest.raises(ValidationError):
            EntityImport(target).unlink_reference("Address")

    def test_unlink_unknown_entity_is_not_found(self, target):
        with pytest.raises(NotFoundError):
            EntityImport(target).unlink_reference("Ghost")


class TestProvenanceSurvivesEdit:
    def test_class_update_keeps_link_provenance(self):
        from back.objects.ontology.ClassModel import ClassModel

        linked = {"name": "Address", "uri": "http://tgt.org/onto#Address", "reference": True,
                  "importedFrom": {"domain": "Sales", "version": "3", "uri": "x",
                                   "instance_base": "http://src.org/onto/", "segment": "Address"}}
        built = ClassModel.build_class_from_data({"name": "Address", "label": "Address"}, linked)
        assert built["reference"] is True
        assert built["importedFrom"] == linked["importedFrom"]


class TestSnapshotWarnings:
    """Diagnostics rows for virtual entities whose frozen source snapshot went stale."""

    @staticmethod
    def _virtual(snapshot_overrides=None, uri=f"{SRC}Customer"):
        from back.objects.ontology.EntityImport import _normalized, _snapshot

        source = _normalized(_source())
        src_cls = next(c for c in source["classes"] if c["uri"] == uri)
        snap = {"domain": "Sales", "version": "3", "uri": uri, **_snapshot(source, src_cls)}
        snap.update(snapshot_overrides or {})
        return {"name": "Customer", "uri": "http://tgt.org/onto#Customer", "label": "Customer",
                "reference": True, "importedFrom": snap}

    def test_fresh_snapshot_has_no_row(self):
        ontology = {"classes": [self._virtual()]}
        assert EntityImport.snapshot_warnings(ontology, {("Sales", "3"): _source()}) == []

    def test_moved_instance_base_is_reported(self):
        ontology = {"classes": [self._virtual({"instance_base": "http://old.org/onto/"})]}
        rows = EntityImport.snapshot_warnings(ontology, {("Sales", "3"): _source()})
        assert len(rows) == 1
        row = rows[0]
        assert row["status"] == "warning"
        assert row["source"] == "Virtual: Sales"
        assert row["ontology_class"] == "http://tgt.org/onto#Customer"
        check = row["checks"][0]
        assert check["check"] == "reference_snapshot"
        assert "Virtual mode" in check["detail"]

    def test_source_entity_gone_is_reported(self):
        gone = _source()
        gone["classes"] = [c for c in gone["classes"] if c["name"] != "Customer"]
        ontology = {"classes": [self._virtual()]}
        rows = EntityImport.snapshot_warnings(ontology, {("Sales", "3"): gone})
        assert len(rows) == 1
        assert "no longer exists" in rows[0]["checks"][0]["detail"]

    def test_unreadable_source_is_reported_not_skipped(self):
        ontology = {"classes": [self._virtual()]}
        rows = EntityImport.snapshot_warnings(ontology, {})
        assert len(rows) == 1
        assert "Could not read context 'Sales'" in rows[0]["checks"][0]["detail"]

    def test_local_and_copied_classes_are_ignored(self):
        local = {"name": "Order", "uri": "http://tgt.org/onto#Order", "label": "Order"}
        copied = {"name": "Person", "uri": "http://tgt.org/onto#Person", "label": "Person",
                  "importedFrom": {"domain": "Sales", "version": "3", "uri": f"{SRC}Person"}}
        assert EntityImport.snapshot_warnings({"classes": [local, copied]}, {}) == []


class TestVirtualInheritance:
    """A class inheriting from a virtual entity gets the attributes of the source class.

    The virtual entity stores no attributes locally (its source is the truth),
    so the inherited ones are resolved from the source context on read.
    """

    @staticmethod
    def _ontology(parent_attrs=None):
        virtual = {"name": "Person", "uri": "http://tgt.org/onto#Person", "reference": True,
                   "importedFrom": {"domain": "Sales", "version": "3", "uri": f"{SRC}Person"},
                   "dataProperties": parent_attrs or []}
        child = {"name": "Employee", "uri": "http://tgt.org/onto#Employee", "parent": "Person",
                 "dataProperties": [{"name": "salary"}]}
        grandchild = {"name": "Manager", "uri": "http://tgt.org/onto#Manager",
                      "parent": "Employee", "dataProperties": [{"name": "salary", "inherited": True}]}
        return {"classes": [virtual, child, grandchild], "properties": []}

    @staticmethod
    def _names(ontology, cls):
        return [p["name"] for c in ontology["classes"] if c["name"] == cls
                for p in c["dataProperties"]]

    def test_child_gets_source_attributes_flagged_inherited(self):
        out = EntityImport.with_virtual_inheritance(self._ontology(), {("Sales", "3"): _source()})
        assert self._names(out, "Employee") == ["salary", "fullName"]
        added = out["classes"][1]["dataProperties"][1]
        assert added["inherited"] is True and added["inheritedFrom"] == "Person"
        assert added["uri"] == f"{SRC}fullName"

    def test_grandchild_inherits_through_the_chain(self):
        out = EntityImport.with_virtual_inheritance(self._ontology(), {("Sales", "3"): _source()})
        assert "fullName" in self._names(out, "Manager")

    def test_no_duplicate_when_already_present_locally(self):
        ontology = self._ontology(parent_attrs=[{"name": "fullName"}])
        ontology["classes"][1]["dataProperties"].append(
            {"name": "fullName", "inherited": True, "inheritedFrom": "Person"})
        out = EntityImport.with_virtual_inheritance(ontology, {("Sales", "3"): _source()})
        assert self._names(out, "Employee").count("fullName") == 1

    def test_input_ontology_is_not_mutated(self):
        ontology = self._ontology()
        EntityImport.with_virtual_inheritance(ontology, {("Sales", "3"): _source()})
        assert self._names(ontology, "Employee") == ["salary"]

    def test_unreadable_source_leaves_class_untouched(self):
        out = EntityImport.with_virtual_inheritance(self._ontology(), {})
        assert self._names(out, "Employee") == ["salary"]

    def test_virtual_class_itself_is_not_modified(self):
        out = EntityImport.with_virtual_inheritance(self._ontology(), {("Sales", "3"): _source()})
        assert self._names(out, "Person") == []

    def test_source_domains_lists_only_sources_with_descendants(self):
        assert EntityImport.virtual_parent_pins(self._ontology()) == {("Sales", "3")}
        alone = {"classes": [self._ontology()["classes"][0]]}
        assert EntityImport.virtual_parent_pins(alone) == set()


class TestLinkToSourceWithStaleSourceIri:
    """A source class whose own IRI is not under its Base URI (clone leftovers) is linked
    under the IRI it should have: ``{source base}{LocalName}``."""

    STALE = "https://databricks-ontology.com/Elsewhere#"

    def _stale_source(self):
        source = _source()
        for cls in source["classes"]:
            if cls["name"] in ("Customer", "Address"):
                cls["uri"] = f"{self.STALE}{cls['name']}"
        return source

    def test_existing_local_class_takes_the_corrected_source_iri(self, target_with_customer):
        result = _link(target_with_customer, links=["Customer"], source=self._stale_source())
        assert _cls(target_with_customer, "Customer")["uri"] == f"{SRC}Customer"
        assert result["uri_renames"] == {"http://tgt.org/onto#Customer": f"{SRC}Customer"}

    def test_iri_is_corrected_even_when_it_equals_the_local_one(self, target):
        """The local class already carries the stale source IRI: it still moves."""
        _cls(target, "Address")["uri"] = f"{self.STALE}Address"
        result = _link(target, links=["Address"], source=self._stale_source())
        assert _cls(target, "Address")["uri"] == f"{SRC}Address"
        assert result["uri_renames"] == {f"{self.STALE}Address": f"{SRC}Address"}

    def test_new_virtual_class_is_created_under_the_corrected_iri(self, target):
        _link(target, links=["Customer"], source=self._stale_source())
        customer = _cls(target, "Customer")
        assert customer["uri"] == f"{SRC}Customer"
        assert customer["importedFrom"]["uri"] == f"{SRC}Customer"

    def test_source_iri_outside_known_namespaces_is_kept(self, target_with_customer):
        source = _source()
        _cls_in(source, "Customer")["uri"] = "https://spec.example.org/fibo/Customer"
        _link(target_with_customer, links=["Customer"], source=source)
        assert _cls(target_with_customer, "Customer")["uri"] == "https://spec.example.org/fibo/Customer"


def _cls_in(ontology, name):
    return next(c for c in ontology["classes"] if c["name"] == name)


def _version_source(attr):
    """A source context whose Person class carries one attribute, named after its version."""
    return {
        "base_uri": SRC,
        "classes": [
            {"name": "Person", "uri": f"{SRC}Person", "parent": "",
             "dataProperties": [{"name": attr, "uri": f"{SRC}{attr}"}]},
        ],
        "properties": [],
    }


def _pinned(name, version, uri=f"{SRC}Person"):
    return {"name": name, "uri": f"http://tgt.org/onto#{name}", "reference": True,
            "importedFrom": {"domain": "Sales", "version": version, "uri": uri},
            "dataProperties": []}


class TestPinnedSourceVersion:
    """A virtual entity is read from the source version it was imported from, never another."""

    def test_pin_of_reads_the_version_the_entity_was_imported_from(self):
        assert EntityImport.pin_of(_pinned("Person", "2")) == ("Sales", "2")
        assert EntityImport.pin_of({"name": "Order"}) is None
        assert EntityImport.pin_of({"importedFrom": {"domain": "Sales"}}) == ("Sales", "")

    def test_two_entities_from_the_same_context_read_their_own_version(self):
        ontology = {"classes": [_pinned("Person", "2"), _pinned("Human", "3")]}
        sources = {("Sales", "2"): _version_source("legacyId"),
                   ("Sales", "3"): _version_source("email")}
        out = EntityImport.with_virtual_attributes(ontology, sources)
        assert [p["name"] for p in out["classes"][0]["dataProperties"]] == ["legacyId"]
        assert [p["name"] for p in out["classes"][1]["dataProperties"]] == ["email"]

    def test_inheritance_reads_the_pinned_version(self):
        parent = _pinned("Person", "2")
        child = {"name": "Employee", "uri": "http://tgt.org/onto#Employee", "parent": "Person",
                 "dataProperties": []}
        sources = {("Sales", "2"): _version_source("legacyId"),
                   ("Sales", "3"): _version_source("email")}
        out = EntityImport.with_virtual_inheritance({"classes": [parent, child]}, sources)
        assert [p["name"] for p in out["classes"][1]["dataProperties"]] == ["legacyId"]

    def test_a_missing_pinned_version_is_never_replaced_by_another(self):
        ontology = {"classes": [_pinned("Person", "2")]}
        sources = {("Sales", "3"): _version_source("email")}
        out = EntityImport.with_virtual_attributes(ontology, sources)
        assert out["classes"][0]["dataProperties"] == []
        rows = EntityImport.snapshot_warnings(ontology, sources)
        assert len(rows) == 1
        assert "Could not read context 'Sales' version 2" in rows[0]["checks"][0]["detail"]

    def test_virtual_parent_pins_lists_the_pin_of_each_parent(self):
        parent_v2 = _pinned("Person", "2")
        parent_v3 = _pinned("Human", "3", uri=f"{SRC}Human")
        employee = {"name": "Employee", "parent": "Person", "dataProperties": []}
        manager = {"name": "Manager", "parent": "Human", "dataProperties": []}
        ontology = {"classes": [parent_v2, parent_v3, employee, manager]}
        assert EntityImport.virtual_parent_pins(ontology) == {("Sales", "2"), ("Sales", "3")}


class TestFindMatches:
    """Add Entity: names already used by other contexts, checked case-insensitively."""

    def test_finds_same_named_class_in_each_source(self):
        other = {"classes": [{"name": "customer", "label": "Client", "emoji": "👥",
                              "dataProperties": [{"name": "email", "uri": f"{SRC}email"}]}]}
        matches = EntityImport.find_matches(
            "Customer", [("CRM", "2", _source()), ("Sales", "5", other)]
        )
        assert [(m["domain"], m["version"], m["name"]) for m in matches] == [
            ("CRM", "2", "Customer"), ("Sales", "5", "customer")]
        sales = matches[1]
        assert sales["label"] == "Client"
        assert sales["emoji"] == "👥"
        assert sales["attributes"] == 1

    def test_no_match_returns_empty_list(self):
        assert EntityImport.find_matches("Invoice", [("CRM", "2", _source())]) == []

    def test_blank_name_matches_nothing(self):
        assert EntityImport.find_matches("   ", [("CRM", "2", _source())]) == []

    def test_does_not_mutate_the_source(self):
        source = _source()
        before = copy.deepcopy(source)
        EntityImport.find_matches("Customer", [("CRM", "2", source)])
        assert source == before
