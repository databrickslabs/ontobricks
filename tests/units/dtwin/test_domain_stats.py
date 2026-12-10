"""``collect_domain_stats`` — the stat block recorded with a build run."""

from __future__ import annotations

from back.objects.digitaltwin.build.domain_stats import collect_domain_stats


class TestCollectDomainStats:
    """Ontology + mapping stat block recorded with a build run."""

    def test_counts_ontology_and_mapping(self):
        ontology = {
            "classes": [{"uri": "C1"}, {"uri": "C2"}],
            "properties": [
                {"type": "ObjectProperty"},
                {"type": "ObjectProperty"},
                {"type": "DatatypeProperty"},
            ],
            "constraints": [{"x": 1}],
        }
        assignment = {
            "entities": [{"excluded": False}, {"excluded": True}],
            "relationships": [{"excluded": False}],
        }
        stats = collect_domain_stats(
            ontology, assignment, if_then_rules=[{"r": 1}], axioms=[], shacl_shapes=[{}]
        )

        assert stats["ontology"] == {
            "classes": 2,
            "properties": 3,
            "object_properties": 2,
            "attributes": 1,
            "constraints": 1,
            "if_then_rules": 1,
            "axioms": 0,
            "shacl_shapes": 1,
        }
        assert stats["mapping"]["entity_mappings"] == 2
        assert stats["mapping"]["excluded_entities"] == 1
        assert stats["mapping"]["active_entity_mappings"] == 1
        assert stats["mapping"]["relationship_mappings"] == 1
        assert stats["mapping"]["active_relationship_mappings"] == 1

    def test_empty_inputs_yield_zeros(self):
        stats = collect_domain_stats(None, None)
        assert stats["ontology"]["classes"] == 0
        assert stats["mapping"]["entity_mappings"] == 0

    def test_legacy_assignment_keys(self):
        assignment = {
            "data_source_mappings": [{"excluded": False}],
            "relationship_mappings": [{"excluded": False}, {"excluded": False}],
        }
        stats = collect_domain_stats({}, assignment)
        assert stats["mapping"]["entity_mappings"] == 1
        assert stats["mapping"]["relationship_mappings"] == 2
