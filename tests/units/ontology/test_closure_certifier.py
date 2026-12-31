"""Derivation certificates for the OWL 2 RL closure (#374)."""

import builtins

import pytest

from back.core.errors import InfrastructureError

PREFIXES = """\
@prefix ex: <http://example.org/> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
"""
CHAIN = PREFIXES + "ex:A rdfs:subClassOf ex:B . ex:B rdfs:subClassOf ex:C .\n"
EX = "http://example.org/"
SUBCLASS = "http://www.w3.org/2000/01/rdf-schema#subClassOf"


def _reasoner():
    from back.core.reasoning.OWLRLReasoner import OWLRLReasoner

    return OWLRLReasoner()


def test_no_certificate_unless_asked():
    assert "certificate" not in _reasoner().compute_closure(CHAIN).stats


def test_missing_extra_is_an_ontobricks_error(monkeypatch, tmp_path):
    real_import = builtins.__import__

    def without_package(name, *args, **kwargs):
        if name == "open_ontologies_lite":
            raise ImportError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_package)
    with pytest.raises(InfrastructureError, match="certificates"):
        _reasoner().compute_closure(CHAIN, certificate_dir=tmp_path)


class TestWithPackage:
    @pytest.fixture(autouse=True)
    def _package(self):
        pytest.importorskip("open_ontologies_lite")

    def test_each_step_names_its_premises(self, tmp_path):
        result = _reasoner().compute_closure(CHAIN, certificate_dir=tmp_path)
        cert = result.stats["certificate"]
        assert cert["covered_count"] == 1
        assert cert["uncovered_count"] == 0

        rules = (tmp_path / "rules.tsv").read_text().splitlines()
        (step,) = (tmp_path / "horn.tsv").read_text().splitlines()
        fields = step.split("\t")
        assert rules[int(fields[0])].startswith("rdfs11\t")
        terms = [fields[-9:][i : i + 3] for i in (0, 3, 6)]
        sub = f"<{SUBCLASS}>"
        assert terms == [
            [f"<{EX}A>", sub, f"<{EX}C>"],
            [f"<{EX}A>", sub, f"<{EX}B>"],
            [f"<{EX}B>", sub, f"<{EX}C>"],
        ]

    def test_asserted_file_holds_no_inferred_triple(self, tmp_path):
        _reasoner().compute_closure(CHAIN, certificate_dir=tmp_path)
        asserted = (tmp_path / "asserted.tsv").read_text().splitlines()
        assert len(asserted) == 2
        assert f"<{EX}A>\t<{SUBCLASS}>\t<{EX}C>" not in asserted

    def test_inference_outside_the_rule_table_is_reported(self, tmp_path):
        inverse_functional = PREFIXES + (
            "ex:p a owl:InverseFunctionalProperty . ex:a ex:p ex:x . ex:b ex:p ex:x .\n"
        )
        result = _reasoner().compute_closure(
            inverse_functional, certificate_dir=tmp_path
        )
        cert = result.stats["certificate"]
        same_as = "http://www.w3.org/2002/07/owl#sameAs"
        assert [EX + "a", same_as, EX + "b"] in cert["uncovered_sample"]
        assert cert["uncovered_count"] == len(result.inferred_triples)

    def test_certificate_does_not_change_the_inferences(self, tmp_path):
        def triples(result):
            return {(t.subject, t.predicate, t.object) for t in result.inferred_triples}

        plain = _reasoner().compute_closure(CHAIN)
        certified = _reasoner().compute_closure(CHAIN, certificate_dir=tmp_path)
        assert triples(plain) == triples(certified)

    def test_instances_are_certified_too(self, tmp_path):
        instance = {
            "subject": EX + "fido",
            "predicate": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
            "object": EX + "A",
        }
        result = _reasoner().compute_closure_with_instances(
            CHAIN, [instance], certificate_dir=tmp_path
        )
        assert result.stats["certificate"]["uncovered_count"] == 0
        assert result.stats["certificate"]["covered_count"] == 3
