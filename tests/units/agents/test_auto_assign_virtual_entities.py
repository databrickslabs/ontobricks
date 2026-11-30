"""Auto-Map maps relationships to a virtual (reference) entity from the local FK."""

import json
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
for _p in (ROOT / "src", ROOT / "tests" / "eval"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import virtual_endpoint_contract as vec  # noqa: E402

from agents.agent_auto_assignment import engine  # noqa: E402
from agents.tools.context import ToolContext  # noqa: E402
from agents.tools.ontology import tool_get_ontology  # noqa: E402
from back.objects.ontology.ReferenceClass import ReferenceClass  # noqa: E402

DATASET = ROOT / "tests/eval/datasets/agent_auto_assignment/virtual_endpoint.jsonl"

CLASSES = [
    {"name": "Customer", "uri": "http://o#Customer"},
    {
        "name": "Order",
        "label": "Order",
        "uri": "http://o#Order",
        "reference": True,
        "importedFrom": {"domain": "Sales"},
    },
    {"name": "Hidden", "uri": "http://o#Hidden", "reference": True, "excluded": True},
]
VIRTUAL = [{"uri": "http://o#Order", "name": "Order", "label": "Order", "source_context": "Sales"}]


class TestVirtualEntitiesHint:
    def test_lists_only_non_excluded_reference_classes(self):
        assert ReferenceClass.virtual_entities(CLASSES) == VIRTUAL

    def test_empty_without_reference_class(self):
        assert ReferenceClass.virtual_entities([{"name": "A"}]) == []

    def test_agent_ontology_flags_virtual_entities(self):
        payload = ReferenceClass.agent_ontology(CLASSES, [{"name": "Customer"}], [{"name": "places"}])
        assert payload["virtual_entities"] == VIRTUAL
        assert payload["entities"] == [{"name": "Customer"}]

    def test_agent_ontology_unchanged_without_virtual_entities(self):
        payload = ReferenceClass.agent_ontology([{"name": "A"}], [], [])
        assert "virtual_entities" not in payload


class TestAgentIsToldAboutVirtualEntities:
    def test_get_ontology_returns_virtual_entities(self):
        ctx = ToolContext(
            host="h",
            token="t",
            ontology={"entities": [], "relationships": [], "virtual_entities": VIRTUAL},
        )
        assert json.loads(tool_get_ontology(ctx))["virtual_entities"] == VIRTUAL

    def test_get_ontology_omits_the_key_when_none(self):
        ctx = ToolContext(host="h", token="t", ontology={"entities": [], "relationships": []})
        assert "virtual_entities" not in json.loads(tool_get_ontology(ctx))

    def test_system_prompt_explains_the_virtual_end(self):
        prompt = engine.SYSTEM_PROMPT
        assert "VIRTUAL ENTITIES" in prompt
        assert "NEVER passed to submit_entity_mapping" in prompt
        assert "foreign key" in prompt
        assert "do not guess: skip that relationship" in prompt

    def test_user_prompt_names_virtual_entities(self):
        text = engine._build_user_prompt([], [{"name": "places"}], VIRTUAL)
        assert "Virtual entities" in text and "Order" in text

    def test_user_prompt_unchanged_without_virtual_entities(self):
        assert "Virtual entities" not in engine._build_user_prompt([], [{"name": "r"}])


class TestJudgeForTheVirtualEndpointContract:
    def _examples(self):
        return vec.load_examples(DATASET)

    def test_dataset_has_at_least_ten_rows(self):
        assert len(self._examples()) >= 10

    def test_reference_answer_scores_perfectly(self):
        for example in self._examples():
            score = vec.score_example(example, vec.reference_sql(example))
            assert score["weighted"] == pytest.approx(1.0), example["id"]

    def test_judge_rejects_a_join_to_a_virtual_table(self):
        example = self._examples()[0]
        sql = (
            "SELECT c.customer_id AS source_id, o.order_id AS target_id "
            "FROM cat.sales.customer c JOIN cat.sales.orders o ON o.cid = c.customer_id"
        )
        assert vec.score_example(example, sql)["weighted"] < 1.0

    def test_judge_rejects_swapped_direction(self):
        example = next(e for e in self._examples() if e["id"] == "ve-order-reverse")
        sql = "SELECT `order_id` AS source_id, `customer_id` AS target_id FROM cat.sales.order WHERE `customer_id` IS NOT NULL"
        assert vec.score_example(example, sql)["weighted"] < 1.0

    def test_judge_rejects_missing_null_filter(self):
        example = self._examples()[0]
        sql = "SELECT `customer_id` AS source_id, `order_id` AS target_id FROM cat.sales.customer"
        assert vec.score_example(example, sql)["weighted"] < 1.0

    def test_dry_run_meets_threshold(self):
        agg = vec.run_contract(dataset_path=DATASET, threshold=0.95)
        assert agg == pytest.approx(1.0)
