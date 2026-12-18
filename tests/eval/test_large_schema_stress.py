"""Offline tests for the #173 large-schema stress harness.

The harness is meant to be run live (see ``large_schema_stress.py``); these
tests script the LLM so CI proves the harness itself drives the real
detect -> relations -> attributes -> axioms chain, observes paging, and
reports the failing stage correctly.
"""

from __future__ import annotations

import json
import re

import pytest

import large_schema_stress as stress


def _answer(content: str, finish_reason: str = "stop") -> dict:
    return {
        "choices": [{"finish_reason": finish_reason, "message": {"content": content}}],
        "usage": {"prompt_tokens": 100, "completion_tokens": 50},
    }


class _ScriptedLLM:
    """Answers by stage. Attributes arrive in 3 pages of 10 to prove the
    harness observes paging; ``truncate_attributes`` makes every attributes
    call hit the output cap."""

    def __init__(self, truncate_attributes: bool = False):
        self.truncate_attributes = truncate_attributes
        self.attribute_pages = 0

    def __call__(self, host, token, endpoint, messages, **kwargs):
        stage = kwargs["trace_name"].rsplit(".", 1)[-1]
        if stage == "detect":
            if kwargs.get("tools"):
                return _answer("")  # no tool call -> gathering ends
            labels = ["Shipment", "Carrier", "Port"]
            return _answer(
                json.dumps(
                    {"candidate_entities": [{"canonical_label": x} for x in labels]}
                )
            )
        ids = re.findall(r"id: ([\w-]+)", messages[1]["content"])
        if stage == "relations":
            rel = {"label": "carries", "domain": ids[1], "range": ids[0]}
            return _answer(json.dumps({"relations": [rel], "has_more": False}))
        if stage == "attributes":
            if self.truncate_attributes:
                return _answer('{"attributes": [{"label": "x', "length")
            page = self.attribute_pages
            self.attribute_pages += 1
            attrs = [
                {"label": f"attr{page}_{j}", "domain": ids[0], "datatype": "xsd:string"}
                for j in range(10)
            ]
            return _answer(json.dumps({"attributes": attrs, "has_more": page < 2}))
        return _answer(json.dumps({"axioms": [], "has_more": False}))


def _run(name: str, llm) -> dict:
    return stress.run_scenario(name, host="h", token="t", endpoint="e", llm=llm)


@pytest.mark.parametrize(
    "name, tables, cols",
    [
        ("wide_table_164", 1, 164),
        ("wide_table_360", 1, 360),
        ("wide_table_450", 1, 450),
        ("many_tables_100x18", 100, 18),
        ("doc_only_large", 0, 0),
    ],
)
def test_synthetic_metadata_matches_issue_shapes(name, tables, cols):
    md = stress.synthetic_metadata(*stress.SCENARIOS[name])
    assert len(md["tables"]) == tables
    full_names = [t["full_name"] for t in md["tables"]]
    assert len(set(full_names)) == tables
    for table in md["tables"]:
        names = [c["name"] for c in table["columns"]]
        assert len(names) == cols
        assert len(set(names)) == cols, "column names must be unique"


def test_doc_only_large_attaches_a_large_sectioned_document():
    doc = stress.synthetic_document(stress.DOCUMENT_SCENARIOS["doc_only_large"])
    assert len(doc) == 300_000
    assert doc.count("\n## ") > 25


def test_detection_visibility_is_bounded_and_never_silent():
    # #173 (b): the outline shows only the first column names / first tables,
    # but every cut is stated and every column stays reachable in pages.
    wide = stress.detection_visibility(stress.synthetic_metadata(1, 450), {})
    assert wide["columns_total"] == wide["columns_reachable"] == 450
    assert wide["column_names_in_outline"] == 10
    assert wide["silent_truncations"] == 0
    assert wide["max_column_page_chars"] < 12_000
    many = stress.detection_visibility(stress.synthetic_metadata(100, 18), {})
    assert many["tables_total"] == 100
    assert many["silent_truncations"] == 0
    assert many["detection_passes"] > 1
    assert many["max_pass_tables"] <= 15
    doc = stress.detection_visibility(
        {"tables": []}, {"spec.md": stress.synthetic_document(300_000)}
    )
    assert doc["document_chars"] == 300_000
    assert doc["max_document_read_chars"] < 12_000


def test_full_chain_reports_paging_per_stage():
    report = _run("wide_table_360", _ScriptedLLM())
    assert report["success"] is True
    assert report["stage_reached"] == "done"
    stages = report["stages"]
    assert stages["detect"]["items"] == 3
    assert stages["relations"]["items"] == 1
    assert stages["attributes"]["items"] == 30
    assert stages["attributes"]["llm_calls"] == 3
    # Paged requests stay a single [system, user] exchange.
    assert stages["attributes"]["max_messages"] == 2
    assert stages["attributes"]["completion_tokens"] == 150
    json.dumps(report)  # report must be JSON-serialisable for MLflow


def test_failing_stage_and_user_message_are_reported():
    report = _run("many_tables_100x18", _ScriptedLLM(truncate_attributes=True))
    assert report["success"] is False
    assert report["stage_reached"] == "attributes"
    assert report["stages"]["attributes"]["truncated_calls"] == 2
    assert "truncated" in report["user_message"]
    assert "attributes" not in [s for s, v in report["stages"].items() if v["success"]]


@pytest.mark.parametrize("name", sorted(stress.SCENARIOS))
def test_fake_endpoint_passes_every_acceptance_shape_without_truncation(name):
    # Offline acceptance (#173 b): every shape completes with zero
    # truncated calls in every stage. A live FM run is still required.
    report = _run(name, stress.FakeEndpoint())
    assert report["success"] is True, report
    assert all(stats["truncated_calls"] == 0 for stats in report["stages"].values())
    json.dumps(report)


def test_fake_endpoint_reads_wide_tables_and_documents_beyond_the_outline():
    wide = _run("wide_table_450", stress.FakeEndpoint())
    # The outline names 10 columns (2 subjects); the rest came from paging.
    assert wide["stages"]["detect"]["items"] > 20
    doc = _run("doc_only_large", stress.FakeEndpoint())
    assert doc["stages"]["detect"]["items"] >= 25
    assert doc["stages"]["detect"]["max_input_chars"] < 120_000


def test_truncated_detection_is_a_clear_user_facing_failure():
    report = _run("many_tables_100x18", stress.FakeEndpoint(truncate_stage="detect"))
    assert report["success"] is False
    assert report["stage_reached"] == "detect"
    assert report["stages"]["detect"]["truncated_calls"] == 1  # never retried
    assert "selection too large" in report["user_message"]


@pytest.mark.parametrize(
    "name", ["wide_table_164", "wide_table_360", "wide_table_450", "many_tables_100x18"]
)
def test_fake_endpoint_grounds_attributes_and_covers_every_source_column(name):
    # Offline acceptance (#173 c): table-grounded candidates carry platform-
    # resolved source columns, and the attributes stage accounts for EVERY
    # one (mapped or explicitly skipped) — completeness is platform-owned.
    report = _run(name, stress.FakeEndpoint())
    assert report["success"] is True, report
    detect = report["stages"]["detect"]
    assert detect["grounded_candidates"] == detect["items"] > 0
    assert detect["source_columns_total"] > 0
    coverage = report["stages"]["attributes"]["coverage"]
    assert coverage["grounded_entities"] == detect["grounded_candidates"]
    assert coverage["source_columns_total"] == detect["source_columns_total"]
    assert coverage["covered"] + coverage["skipped"] == coverage["source_columns_total"]
    assert coverage["covered"] > 0


def test_fake_endpoint_doc_only_attributes_stay_description_inferred():
    # No tables → no source columns → the paged description-inferred path is
    # preserved (no coverage block), exactly as before #173 c.
    report = _run("doc_only_large", stress.FakeEndpoint())
    assert report["success"] is True
    assert report["stages"]["detect"]["grounded_candidates"] == 0
    assert report["stages"]["attributes"]["coverage"] == {}
    assert report["stages"]["attributes"]["items"] > 0
