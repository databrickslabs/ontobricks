"""One mapping per source/target pair of a reused relationship, up to the graph (#286)."""

import pytest

from back.core.w3c.PropertyUsages import PropertyUsages
from back.core.graphql.GraphQLSchemaBuilder import GraphQLSchemaBuilder
from back.core.w3c.r2rml.R2RMLGenerator import R2RMLGenerator
from back.core.w3c.shacl.SHACLService import SHACLService
from back.core.w3c.sparql import extract_r2rml_mappings
from back.objects.digitaltwin.query.TwinMapping import TwinMapping
from back.objects.domain.Domain import Domain
from back.objects.domain.HomeService import HomeService
from back.objects.mapping import Mapping
from back.objects.mapping.MappingDiagnostics import MappingDiagnostics

pytestmark = pytest.mark.unit

BASE = "http://test.org/ontology#"
CREATOR = "http://purl.org/dc/terms/creator"
NAMES = ("Document", "Person", "Dataset", "Agent")
CLASSES = [{"name": n, "label": n, "uri": BASE + n, "dataProperties": []} for n in NAMES]


def _prop():
    return {"name": "creator", "label": "Creator", "uri": CREATOR, "type": "ObjectProperty",
            "domain": "Document", "range": "Person",
            "usages": [{"domain": "Document", "range": "Person"},
                       {"domain": "Dataset", "range": "Agent"}]}


def _entity(name, **extra):
    return {"ontology_class": BASE + name, "ontology_class_label": name, "id_column": "id",
            "sql_query": f"SELECT id FROM c.s.{name.lower()}", "attribute_mappings": {}, **extra}


def _rel(source, target, sql=None, **extra):
    return {"property": CREATOR, "property_label": "Creator",
            "source_class": BASE + source, "source_class_label": source,
            "target_class": BASE + target, "target_class_label": target,
            "sql_query": sql or f"SELECT a, b FROM c.s.{source.lower()}_creator",
            "source_id_column": "a", "target_id_column": "b", **extra}


@pytest.fixture
def session(domain_session):
    domain_session.ontology.update(
        {"name": "t", "base_uri": BASE, "classes": [dict(c) for c in CLASSES],
         "properties": [_prop()]})
    domain_session._data["assignment"]["entities"] = [_entity(n) for n in NAMES]
    return domain_session


def _sources(session):
    return [m.get("source_class_label") for m in session.get_relationship_mappings()]


def _both(session):
    mapping = Mapping(session)
    mapping.add_or_update_relationship_mapping(_rel("Document", "Person"))
    mapping.add_or_update_relationship_mapping(_rel("Dataset", "Agent"))
    return mapping


def test_each_pair_has_its_own_mapping(session):
    mapping = _both(session)
    assert _sources(session) == ["Document", "Dataset"]
    updated, _ = mapping.add_or_update_relationship_mapping(_rel("Dataset", "Agent", "SELECT 2"))
    assert updated
    assert [m["sql_query"] for m in session.get_relationship_mappings()][1] == "SELECT 2"


def test_delete_removes_the_mapping_of_one_pair(session):
    mapping = _both(session)
    assert mapping.delete_relationship_mapping(CREATOR, BASE + "Document", BASE + "Person")
    assert _sources(session) == ["Dataset"]
    assert mapping.delete_relationship_mapping(CREATOR)
    assert _sources(session) == []


def test_single_pair_relationship_is_still_keyed_by_its_property(session):
    session.ontology["properties"][0].pop("usages")
    _both(session)
    assert _sources(session) == ["Dataset"]


def test_exclusion_covers_every_pair_and_survives_a_new_mapping(session):
    mapping = _both(session)
    mapping.toggle_exclude_items([CREATOR], True, "relationship")
    assert all(m["excluded"] for m in session.get_relationship_mappings())
    mapping.delete_relationship_mapping(CREATOR, BASE + "Dataset", BASE + "Agent")
    mapping.add_or_update_relationship_mapping(_rel("Dataset", "Agent"))
    assert all(m["excluded"] for m in session.get_relationship_mappings())
    mapping.toggle_exclude_items([CREATOR], False, "relationship")
    assert not any(m.get("excluded") for m in session.get_relationship_mappings())


def test_progress_counts_pairs(session):
    Mapping(session).add_or_update_relationship_mapping(_rel("Document", "Person"))
    stats = Domain(session).get_domain_stats()
    assert (stats["relationships"], stats["relationship_mappings"]) == (2, 1)


def test_gaps_report_the_pair_left_unmapped(session):
    rows = PropertyUsages.expand(session.get_properties())
    _, missing, *_ = Mapping.compute_mapping_gaps(CLASSES, rows, [], [_rel("Document", "Person")])
    assert [(m["domain"], m["range"]) for m in missing] == [("Dataset", "Agent")]


def test_active_pairs_ignore_only_the_pairs_of_an_excluded_class(session):
    session._data["assignment"]["entities"][0]["excluded"] = True
    _, active, every, _ = HomeService._active_classes_and_properties(session)
    assert [(p["domain"], p["range"]) for p in active] == [("Dataset", "Agent")]
    assert len(every) == 2


def _graph_edges(entities, relationships):
    ontology = {"base_uri": BASE, "classes": CLASSES, "properties": [_prop()]}
    config = {"entities": entities, "relationships": relationships}
    ttl = R2RMLGenerator(BASE).generate_mapping(config, ontology)
    _, rels = extract_r2rml_mappings(ttl)
    rels = TwinMapping.augment_relationships_from_config(rels, config, BASE, ontology)
    return sorted((r["predicate"].rsplit("/")[-1], r["subject_template"].split("/")[-2],
                   r["object_template"].split("/")[-2]) for r in rels)


def test_both_pairs_reach_the_graph_once():
    edges = _graph_edges([_entity(n) for n in NAMES],
                         [_rel("Document", "Person"), _rel("Dataset", "Agent")])
    assert edges == [("creator", "Dataset", "Agent"), ("creator", "Document", "Person")]


def test_excluding_a_class_keeps_the_other_pair_in_the_graph():
    edges = _graph_edges([_entity("Document", excluded=True), *map(_entity, NAMES[1:])],
                         [_rel("Document", "Person"), _rel("Dataset", "Agent")])
    assert edges == [("creator", "Dataset", "Agent")]


def test_two_pairs_sharing_one_query_are_both_in_the_graph():
    sql = "SELECT a, b FROM c.s.creators"
    edges = _graph_edges([_entity(n) for n in NAMES],
                         [_rel("Document", "Person", sql), _rel("Dataset", "Agent", sql)])
    assert len(edges) == 2


def test_diagnostics_compare_a_mapping_with_its_own_pair():
    entities = [_entity(n) for n in NAMES]
    report = MappingDiagnostics._check_relationship_property(
        CREATOR, "Creator", entities[2], entities[3],
        {"props": {CREATOR: _prop()}, "prop_names": {}})
    assert [c["status"] for c in report] == ["ok"]


def test_auto_map_result_goes_to_the_first_pair(session):
    existing = [_rel("Document", "Person", "OLD"), _rel("Dataset", "Agent")]
    incoming = [{"property": CREATOR, "sql_query": "NEW"}]
    merged = Mapping._merge_relationship_mappings(existing, incoming, session.ontology)
    assert [(m["source_class"], m["sql_query"]) for m in merged] == [
        (BASE + "Document", "NEW"), (BASE + "Dataset", existing[1]["sql_query"])]


def test_bulk_save_logs_a_change_per_pair(session):
    _both(session)
    seen = []
    session.record_change = lambda kind, **kw: seen.append((kind, kw["entity_ref"]))
    Mapping(session).save_mapping_config(
        {"entities": session.get_entity_mappings(),
         "relationships": [Mapping.build_relationship_mapping(m) for m in (
             _rel("Document", "Person", "NEW"), _rel("Dataset", "Agent"))]})
    assert len(seen) == 1
    assert seen[0][0] == "mapping_relationship_updated" and CREATOR in seen[0][1]


def test_graphql_links_both_sources_and_follows_a_rename():
    renamed = {**_prop(), "name": "author"}
    builder = GraphQLSchemaBuilder()
    rels, _ = builder._index_relationships(
        [renamed], BASE, set(NAMES), {c["uri"]: c["name"] for c in CLASSES})
    assert {d: [(n, r) for n, r, _ in v] for d, v in rels.items()} == {
        "Document": [("author", "Person")], "Dataset": [("author", "Agent")]}
    assert {uri for v in rels.values() for *_, uri in v} == {
        builder.normalize_base(BASE) + "creator"}


def test_shacl_suggestions_check_each_source_against_its_target():
    def targets(prop):
        shapes = SHACLService.suggest_from_ontology(CLASSES, [prop], BASE)
        return [(s["target_class"], s["parameters"]["sh:class"].removeprefix(BASE))
                for s in shapes if s["shacl_type"] == "sh:class"]

    assert targets(_prop()) == [("Document", "Person"), ("Dataset", "Agent")]
    either = _prop()
    either["usages"].append({"domain": "Document", "range": "Agent"})
    assert targets(either) == [("Dataset", "Agent")]
