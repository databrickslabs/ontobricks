"""Stage-1 detection at scale (issue #173, part b).

* the finalization is paged with ``has_more`` (merged, deduped, bounded);
  a truncated page fails with an actionable "selection too large" message
  and is never retried;
* a selection larger than one group runs one bounded pass per group of
  related tables (metadata tools only) plus one documents pass, candidates
  are deduped across passes and still capped;
* the gathering phase stops at a tool-result budget.

``call_serving_endpoint`` is scripted; no live endpoint is needed.
"""

from __future__ import annotations

import json
from unittest.mock import patch

import pytest

from agents.agent_owl_generator import prompts, staged
from back.objects.ontology.generate.GenerateDraft import GenerateEntity


def _answer(content: str, finish_reason: str = "stop") -> dict:
    return {
        "choices": [{"finish_reason": finish_reason, "message": {"content": content}}],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5},
    }


def _tool_call(name: str, args: dict | None = None, call_id: str = "tc-1") -> dict:
    return {
        "choices": [
            {
                "finish_reason": "tool_calls",
                "message": {
                    "content": None,
                    "tool_calls": [
                        {
                            "id": call_id,
                            "function": {
                                "name": name,
                                "arguments": json.dumps(args or {}),
                            },
                        }
                    ],
                },
            }
        ],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5},
    }


def _page(labels, has_more: bool) -> dict:
    return _answer(
        json.dumps(
            {
                "candidate_entities": [{"canonical_label": x} for x in labels],
                "has_more": has_more,
            }
        )
    )


def _tables(n: int, cols: int = 18) -> list:
    return [
        {
            "name": f"t{i:03d}",
            "full_name": f"main.s.t{i:03d}",
            "comment": "",
            "columns": [{"name": f"c{j}", "type": "string"} for j in range(cols)],
        }
        for i in range(n)
    ]


def _detect(llm, *, tables=(), docs=None, options=None, on_step=None, anchors=()):
    with patch.object(staged, "call_serving_endpoint", side_effect=llm) as mock_llm:
        result = staged.detect_entities(
            host="https://h",
            token="t",
            endpoint_name="e",
            metadata={"tables": list(tables)},
            options=options or {},
            existing_anchors=list(anchors),
            selected_tables=[t["full_name"] for t in tables] or None,
            selected_docs=docs,
            registry={},
            on_step=on_step,
        )
    return result, mock_llm


def _finalization_calls(mock_llm):
    return [c for c in mock_llm.call_args_list if c.kwargs.get("response_format")]


class TestPagedFinalization:
    def test_pages_are_merged_and_deduped(self):
        result, mock_llm = _detect(
            [
                _answer(""),
                _page(["Carrier", "Invoice"], True),
                _page(["invoice", "Port"], False),  # case-folded duplicate dropped
            ]
        )
        assert result.success
        assert [c.canonical_label for c in result.candidate_entities] == [
            "Carrier",
            "Invoice",
            "Port",
        ]
        assert len(_finalization_calls(mock_llm)) == 2

    def test_continuation_keeps_context_lists_emitted_and_stays_constant_size(self):
        result, mock_llm = _detect(
            [
                _tool_call("get_metadata"),
                _answer(""),
                _page(["A1"], True),
                _page(["B2"], True),
                _page(["C3"], False),
            ],
            tables=_tables(2),
        )
        assert result.success
        finals = [c.args[3] for c in _finalization_calls(mock_llm)]
        first, second, third = finals
        # Gathered tool context stays in every page request.
        assert any(m.get("role") == "tool" for m in third)
        # One continuation turn replaces the previous one (constant size).
        assert len(second) == len(first) + 1 == len(third)
        assert "A1" in second[-1]["content"] and "B2" in third[-1]["content"]
        assert "Items already emitted" in third[-1]["content"]
        roles = [m.get("role") for m in third]
        assert all(
            not (a == b == "user") for a, b in zip(roles, roles[1:], strict=False)
        )

    def test_continuation_without_tool_context_merges_into_the_user_turn(self):
        _, mock_llm = _detect([_answer(""), _page(["A1"], True), _page(["B2"], False)])
        second = _finalization_calls(mock_llm)[1].args[3]
        assert [m["role"] for m in second] == ["system", "user"]
        assert "Items already emitted" in second[-1]["content"]

    def test_truncated_page_fails_with_actionable_message_and_no_retry(self):
        tables = _tables(4)
        result, mock_llm = _detect(
            [
                _answer(""),
                _page(["A1"], True),
                _answer('{"candidate_entities": [{"cano', "length"),
            ],
            tables=tables,
            docs=["spec.pdf", "glossary.md"],
        )
        assert not result.success and not result.rejected
        assert "truncated" in result.error.lower()
        assert "selection too large" in result.user_message
        assert "Reduce it to 2 tables / 1 document" in result.user_message
        assert mock_llm.call_count == 3  # gather + 2 pages, never a retry

    def test_page_budget_fails_with_user_safe_message(self):
        pages = [_page([f"E{i}"], True) for i in range(staged._MAX_DETECTION_PAGES + 2)]
        result, mock_llm = _detect([_answer(""), *pages], tables=_tables(1))
        assert not result.success
        assert f"within {staged._MAX_DETECTION_PAGES} pages" in result.user_message
        assert "selection too large" in result.user_message
        assert len(_finalization_calls(mock_llm)) == staged._MAX_DETECTION_PAGES

    def test_repeated_pages_stall(self):
        result, _ = _detect(
            [_answer(""), _page(["A1"], True), _page(["A1"], True), _page(["A1"], True)]
        )
        assert not result.success
        assert "stalled" in result.user_message

    def test_candidate_cap_stops_paging(self):
        steps = []
        result, mock_llm = _detect(
            [_answer(""), _page(["A1", "B2"], True), _page(["C3", "D4"], True)],
            options={"max_classes": 3},
            on_step=steps.append,
        )
        assert result.success
        assert [c.canonical_label for c in result.candidate_entities] == [
            "A1",
            "B2",
            "C3",
        ]
        assert len(_finalization_calls(mock_llm)) == 2
        assert any("Candidate cap (3)" in s for s in steps)

    def test_malformed_page_is_rejected_not_reprompted(self):
        result, mock_llm = _detect(
            [_answer(""), _page(["A1"], True), _answer("not json")]
        )
        assert result.rejected and not result.success
        assert mock_llm.call_count == 3


class _PassScript:
    """Answers each pass: no tool call, then one page with the pass's labels."""

    def __init__(self, labels_per_pass):
        self.labels_per_pass = list(labels_per_pass)
        self.gather_calls = []
        self.final_calls = []

    def __call__(self, host, token, endpoint, messages, **kwargs):
        if kwargs.get("tools"):
            self.gather_calls.append((list(messages), kwargs["tools"]))
            return _answer("")
        self.final_calls.append(list(messages))
        labels = self.labels_per_pass[len(self.final_calls) - 1]
        return _page(labels, False)


class TestGroupedPasses:
    def test_small_selection_is_one_pass_with_the_full_tool_set(self):
        script = _PassScript([["A1"]])
        result, _ = _detect(script, tables=_tables(3), docs=["spec.pdf"])
        assert result.success
        ((messages, tools),) = script.gather_calls
        assert tools is staged.TOOL_DEFINITIONS
        assert "DETECTION PASS" not in messages[1]["content"]

    def test_large_selection_runs_one_bounded_pass_per_group_then_documents(self):
        tables = _tables(40)  # 720 columns -> several groups
        groups = staged._plan_detection_passes(tables, ["spec.pdf"])
        n_passes = len(groups)
        assert (
            n_passes >= 3 and groups[-1].docs == ["spec.pdf"] and not groups[-1].tables
        )
        script = _PassScript([[f"E{i}"] for i in range(n_passes)])
        steps = []
        result, _ = _detect(
            script, tables=tables, docs=["spec.pdf"], on_step=steps.append
        )

        assert result.success
        assert [c.canonical_label for c in result.candidate_entities] == [
            f"E{i}" for i in range(n_passes)
        ]
        table_tool_names = {d["function"]["name"] for d in script.gather_calls[0][1]}
        assert table_tool_names == {
            "get_metadata",
            "get_table_columns",
            "get_table_detail",
        }
        doc_tool_names = {d["function"]["name"] for d in script.gather_calls[-1][1]}
        assert doc_tool_names == {
            "list_documents",
            "read_document",
            "read_document_chunk",
        }
        seen = []
        for i, (messages, _tools) in enumerate(script.gather_calls[:-1]):
            prompt = messages[1]["content"]
            assert f"DETECTION PASS {i + 1} of {n_passes}" in prompt
            listed = (
                prompt.split("Selected tables: ", 1)[1].split("\n", 1)[0].split(", ")
            )
            assert len(listed) <= staged.DETECT_GROUP_MAX_TABLES
            seen += listed
        assert sorted(seen) == sorted(t["full_name"] for t in tables)
        # Later passes see earlier candidates as context.
        assert (
            "Already detected in earlier passes"
            in script.gather_calls[1][0][1]["content"]
        )
        assert "E0" in script.gather_calls[1][0][1]["content"]
        assert any(f"pass 2 of {n_passes}" in s for s in steps)

    def test_each_pass_tool_context_holds_only_its_group(self):
        tables = _tables(40)
        outlines = []

        def llm(host, token, endpoint, messages, **kwargs):
            if kwargs.get("tools"):
                if any(m.get("role") == "tool" for m in messages):
                    outlines.append(json.loads(messages[-1]["content"]))
                    return _answer("")
                return _tool_call("get_metadata")
            return _page([], False)

        result, _ = _detect(llm, tables=tables)
        assert result.success
        assert len(outlines) >= 3
        for outline in outlines:
            assert outline["table_count"] <= staged.DETECT_GROUP_MAX_TABLES
        assert sum(o["table_count"] for o in outlines) == 40

    def test_group_budgets_are_configurable_per_run(self):
        tables = _tables(40)
        default = staged._plan_detection_passes(tables, [])
        assert all(len(p.tables) <= staged.DETECT_GROUP_MAX_TABLES for p in default)
        tight = staged._plan_detection_passes(
            tables, [], {"detect_group_max_tables": 5, "detect_group_max_columns": 90}
        )
        assert len(tight) > len(default)
        assert all(len(p.tables) <= 5 for p in tight)
        # One pass when the budgets cover the whole selection.
        (one,) = staged._plan_detection_passes(
            tables,
            [],
            {"detect_group_max_tables": 40, "detect_group_max_columns": 10_000},
        )
        assert len(one.tables) == 40 and one.tools is staged.TOOL_DEFINITIONS
        # Non-positive or invalid overrides fall back to the defaults.
        for bad in ({"detect_group_max_tables": 0}, {"detect_group_max_columns": "x"}):
            assert len(staged._plan_detection_passes(tables, [], bad)) == len(default)

    def test_candidates_are_deduped_across_passes_and_against_anchors(self):
        tables = _tables(40)
        n_passes = len(staged._plan_detection_passes(tables, []))
        labels = [["Customer", "Order"]] + [["order", "Carrier"]] * (n_passes - 1)
        result, _ = _detect(
            _PassScript(labels),
            tables=tables,
            anchors=[GenerateEntity.locked_anchor("cls-Customer", "Customer")],
        )
        assert [c.canonical_label for c in result.candidate_entities] == [
            "Order",
            "Carrier",
        ]

    def test_cap_is_global_and_skipped_passes_are_reported(self):
        tables = _tables(40)
        n_passes = len(staged._plan_detection_passes(tables, []))
        steps = []
        result, _ = _detect(
            _PassScript([[f"P{p}E{i}" for i in range(3)] for p in range(n_passes)]),
            tables=tables,
            options={"max_classes": 4},
            on_step=steps.append,
        )
        assert len(result.candidate_entities) == 4
        assert any("pass(es) were not run" in s for s in steps)

    def test_a_failing_pass_fails_the_whole_detection(self):
        tables = _tables(40)

        def llm(host, token, endpoint, messages, **kwargs):
            if kwargs.get("tools"):
                return _answer("")
            if "DETECTION PASS 2" in messages[1]["content"]:
                return _answer('{"cut', "length")
            return _page(["A1"], False)

        result, _ = _detect(llm, tables=tables)
        assert not result.success
        assert "selection too large" in result.user_message


class TestGatheringBudget:
    def test_gathering_stops_once_tool_results_reach_the_budget(self, monkeypatch):
        monkeypatch.setattr(staged, "_MAX_GATHERED_CHARS", 3_000)
        tables = _tables(1, cols=450)
        calls = []

        def llm(host, token, endpoint, messages, **kwargs):
            calls.append(kwargs.get("tools") is not None)
            if kwargs.get("tools"):
                offset = 100 * sum(1 for m in messages if m.get("role") == "tool")
                return _tool_call(
                    "get_table_columns",
                    {"table_name": "t000", "offset": offset},
                    f"tc-{offset}",
                )
            return _page(["Shipment"], False)

        result, _ = _detect(llm, tables=tables)
        assert result.success
        # One page of 100 columns already exceeds 3k chars: gather once, finalize.
        assert calls == [True, False]


class TestDetectionPrompts:
    def test_system_prompt_states_paging_and_bounded_reading(self):
        text = prompts.build_detection_system_prompt(existing_anchors=())
        assert "PAGED OUTPUT" in text and '"has_more": false' in text
        assert "get_table_columns" in text and "read_document_chunk" in text
        # Zero-candidate contract wording is unchanged.
        assert '{"candidate_entities": []}' in text

    def test_single_pass_user_prompt_has_no_pass_header(self):
        text = prompts.build_detection_user_prompt(
            guidelines="g", selected_tables=["a"], selected_docs=[]
        )
        assert "DETECTION PASS" not in text

    @pytest.mark.parametrize("budget", [None, 6])
    def test_multi_pass_user_prompt(self, budget):
        text = prompts.build_detection_user_prompt(
            guidelines="g",
            selected_tables=["a"],
            selected_docs=[],
            pass_index=2,
            pass_count=5,
            already_detected=["Customer", "Order"],
            candidate_budget=budget,
        )
        assert "DETECTION PASS 2 of 5" in text
        assert "Customer, Order" in text
        assert ("at most 6 NEW candidates" in text) is (budget == 6)
