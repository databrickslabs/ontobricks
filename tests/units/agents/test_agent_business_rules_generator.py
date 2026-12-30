"""Engine-level tests for ``agents.agent_business_rules_generator.engine``.

We never talk to a real LLM serving endpoint -- ``call_serving_endpoint`` is
patched to return a scripted sequence of responses that drive the agent
through:

  user prompt
   -> tool_call: get_ontology_design     (LLM iter 1)
   -> final text message: JSON rule lists (LLM iter 2)

The result we assert on is the two rule lists (Simple/IF-THEN and Complex/SPARQL)
on :class:`AgentResult`.
"""

from __future__ import annotations

import json
from unittest.mock import patch

from agents.agent_business_rules_generator import engine as br_engine
from agents.agent_business_rules_generator import tools as br_tools
from agents.tools.context import ToolContext


_ONTOLOGY_DESIGN = {
    "entities": [
        {
            "name": "Customer",
            "uri": "http://ex.org/Customer",
            "attributes": ["age", "balance", "riskTier"],
        },
        {"name": "Order", "uri": "http://ex.org/Order", "attributes": ["total"]},
        # Derived/target classes used by the fixture rules below — under the
        # strict "no invented terms" gate these must exist in the ontology.
        {"name": "Adult", "uri": "http://ex.org/Adult", "attributes": []},
        {"name": "LargeOrder", "uri": "http://ex.org/LargeOrder", "attributes": []},
        {"name": "FrequentBuyer", "uri": "http://ex.org/FrequentBuyer", "attributes": []},
        {"name": "LoyalCustomer", "uri": "http://ex.org/LoyalCustomer", "attributes": []},
    ],
    "relationships": [
        {"name": "placesOrder", "domain": "Customer", "range": "Order"},
    ],
}

_RULES_OUTPUT = {
    "swrl_rules": [
        {
            "name": "AdultCustomer",
            "description": "18+ are adults",
            "antecedent": "Customer(?c) ^ age(?c, ?a) ^ builtin:greaterThanOrEqual(?a, 18)",
            "consequent": "Adult(?c)",
        }
    ],
    "sparql_rules": [
        {
            "name": "FlagBigOrder",
            "query": "CONSTRUCT { ?o a :LargeOrder } WHERE { ?o a :Order . ?o :total ?t . FILTER(?t > 10000) }",
        }
    ],
}


def _tool_call_response(name: str, arguments: str = "{}"):
    return {
        "choices": [
            {
                "message": {
                    "content": "",
                    "tool_calls": [
                        {"id": "tc1", "function": {"name": name, "arguments": arguments}}
                    ],
                }
            }
        ],
        "usage": {"prompt_tokens": 100, "completion_tokens": 5},
    }


def _text_response(content: str):
    return {
        "choices": [{"message": {"content": content}}],
        "usage": {"prompt_tokens": 200, "completion_tokens": 50},
    }


def _run(responses):
    with patch.object(br_engine, "call_serving_endpoint") as mock_llm:
        mock_llm.side_effect = responses
        return br_engine.run_agent(
            host="https://test.databricks.com",
            token="tok",
            endpoint_name="dbx-llm",
            registry={"catalog": "main", "schema": "ob", "volume": "documents"},
            ontology_design=_ONTOLOGY_DESIGN,
            base_uri="http://ex.org/",
        )


class TestRunAgent:
    def test_full_round_trip_returns_two_rule_lists(self):
        responses = [
            _tool_call_response("get_ontology_design"),
            _text_response(json.dumps(_RULES_OUTPUT)),
        ]
        result = _run(responses)

        assert result.success is True
        assert result.iterations == 2
        assert len(result.if_then_rules) == 1
        assert len(result.sparql_rules) == 1
        assert result.total_rules() == 2
        # enabled is defaulted to True on every rule.
        assert all(r["enabled"] is True for r in result.if_then_rules)
        assert result.if_then_rules[0]["name"] == "AdultCustomer"
        # usage summed across iterations.
        assert result.usage["prompt_tokens"] == 300

    def test_json_wrapped_in_code_fences_is_parsed(self):
        fenced = "```json\n" + json.dumps(_RULES_OUTPUT) + "\n```"
        result = _run([_text_response(fenced)])
        assert result.success is True
        assert result.total_rules() == 2

    def test_json_embedded_in_prose_is_extracted(self):
        prose = "Here are the rules:\n" + json.dumps(_RULES_OUTPUT) + "\nDone."
        result = _run([_text_response(prose)])
        assert result.success is True
        assert result.total_rules() == 2

    def test_invalid_json_triggers_retry_then_succeeds(self):
        responses = [
            _text_response("not json at all"),
            _text_response(json.dumps(_RULES_OUTPUT)),
        ]
        result = _run(responses)
        assert result.success is True
        assert result.total_rules() == 2

    def test_persistently_invalid_json_fails(self):
        responses = [_text_response("nope") for _ in range(5)]
        result = _run(responses)
        assert result.success is False
        assert "JSON" in result.error

    def test_if_then_referencing_unknown_entities_is_dropped(self):
        bad = {
            "swrl_rules": [
                {
                    "name": "GoodLoyal",
                    "antecedent": "Customer(?c) ^ placesOrder(?c, ?o)",
                    "consequent": "LoyalCustomer(?c)",
                },
                {
                    "name": "BadGhost",
                    "antecedent": "Widget(?w) ^ frobnicates(?w, ?x)",
                    "consequent": "BigWidget(?w)",
                },
            ]
        }
        result = _run([_text_response(json.dumps(bad))])
        assert result.success is True
        # Only the rule that references existing ontology terms survives.
        names = [r["name"] for r in result.if_then_rules]
        assert names == ["GoodLoyal"]

    def test_tautological_if_then_rule_is_dropped(self):
        out = {
            "swrl_rules": [
                {
                    "name": "UselessSelfType",
                    # ?o is already an Order in the IF; concluding Order(?o) again
                    # infers nothing and must be discarded.
                    "antecedent": "Customer(?c) ^ placesOrder(?c, ?o) ^ Order(?o)",
                    "consequent": "Order(?o)",
                },
                {
                    "name": "AdultCustomer",
                    "antecedent": "Customer(?c) ^ age(?c, ?a) ^ builtin:greaterThanOrEqual(?a, 18)",
                    "consequent": "Adult(?c)",
                },
            ]
        }
        result = _run([_text_response(json.dumps(out))])
        assert result.success is True
        names = [r["name"] for r in result.if_then_rules]
        assert names == ["AdultCustomer"]

    def test_missing_keys_yield_empty_lists(self):
        result = _run([_text_response(json.dumps({"swrl_rules": _RULES_OUTPUT["swrl_rules"]}))])
        assert result.success is True
        assert len(result.if_then_rules) == 1
        assert result.sparql_rules == []

    def test_llm_failure_is_reported(self):
        with patch.object(
            br_engine, "call_serving_endpoint", side_effect=RuntimeError("boom")
        ):
            result = br_engine.run_agent(
                host="h",
                token="t",
                endpoint_name="e",
                registry={},
                ontology_design=_ONTOLOGY_DESIGN,
                base_uri="http://ex.org/",
            )
        assert result.success is False
        assert result.error == "LLM request failed."
        assert "boom" not in result.error


class TestOntologyDesignTool:
    def test_returns_entities_and_relationships(self):
        ctx = ToolContext(host="", token="", ontology=_ONTOLOGY_DESIGN)
        out = json.loads(br_tools.tool_get_ontology_design(ctx))
        assert out["entity_count"] == len(_ONTOLOGY_DESIGN["entities"])
        assert out["relationship_count"] == 1

    def test_empty_ontology_returns_message(self):
        ctx = ToolContext(host="", token="", ontology={})
        out = json.loads(br_tools.tool_get_ontology_design(ctx))
        assert out["entities"] == []
        assert "message" in out


class TestSparqlCompilabilityFilter:
    """Regression tests for #395: uncompilable SPARQL proposals must be dropped."""

    def test_drops_now_and_nested_not_exists_keeps_fixed_date(self):
        res = br_engine.AgentResult(
            success=True,
            sparql_rules=[
                {
                    "name": "FlagExpiredContractsNow",
                    "query": "CONSTRUCT { ?ct a :ExpiredContract } WHERE { ?ct a :Contract . ?ct :endDate ?end . FILTER(?end < NOW()) }",
                },
                {
                    "name": "FlagInactiveMeters",
                    "query": 'CONSTRUCT { ?m a :InactiveMeter } WHERE { ?m a :Meter . FILTER NOT EXISTS { ?m :hasReading ?r . ?r :readingDate ?rd . FILTER(?rd >= NOW() - "P90D"^^xsd:duration) } }',
                },
                {
                    "name": "FlagExpiredContractsFixedDate",
                    "query": 'CONSTRUCT { ?ct a :ExpiredContract } WHERE { ?ct a :Contract . ?ct :endDate ?end . FILTER(?end < "2026-12-31") }',
                },
            ],
        )
        notes = []
        br_engine._drop_uncompilable_sparql_rules(res, notes.append)
        assert [r["name"] for r in res.sparql_rules] == ["FlagExpiredContractsFixedDate"]
        assert any("Filtered out 2" in n for n in notes)

    def test_system_prompt_documents_sparql_constraints(self):
        assert "NO NOW()" in br_engine.SYSTEM_PROMPT
        assert "NOT EXISTS" in br_engine.SYSTEM_PROMPT

    def test_run_agent_returns_only_rules_the_engine_accepts(self):
        """The filter must be wired into the agent, not only exist (#395)."""
        head = "CONSTRUCT { ?c a :Customer } WHERE { ?c a :Customer . ?c :name ?n . "
        rules = [
            {"name": "Bad", "query": head + "FILTER(?n < NOW()) }"},
            {"name": "Good", "query": head + 'FILTER(?n < "2026-12-31") }'},
        ]
        with patch.object(br_engine, "_drop_rules_with_unknown_refs"):
            result = _run([_text_response(json.dumps({"sparql_rules": rules}))])
        assert result.success is True
        assert [r["name"] for r in result.sparql_rules] == ["Good"]
