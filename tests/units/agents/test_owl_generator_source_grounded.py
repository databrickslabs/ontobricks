"""Source-grounded attributes (issue #173, part c).

* Stage-1 detection names each candidate's ``source_tables`` / optional
  ``column_prefixes``; the platform resolves the real columns from the
  selected metadata into ``GenerateEntity.source_columns`` (bounded output —
  the model never emits a column list);
* Stage-3 attributes map each grounded entity's columns per entity in bounded
  column chunks; the platform injects the entity id and checks that EVERY
  source column is covered or explicitly skipped (reject-only) — completeness
  is platform-owned, not a model ``has_more`` flag;
* entities without source columns (anchors, document-only/manual candidates)
  keep the paged description-inferred path.

``call_serving_endpoint`` is scripted; no live endpoint is needed.
"""

from __future__ import annotations

import json
import re
from unittest.mock import patch

import pytest

from agents.agent_owl_generator import prompts, schemas, staged
from back.objects.ontology.generate.DraftValidationError import DraftValidationError
from back.objects.ontology.generate.GenerateDraft import (
    CHECKPOINT_DONE,
    GenerateDraft,
    GenerateEntity,
)


def _answer(content: str, finish_reason: str = "stop") -> dict:
    return {
        "choices": [{"finish_reason": finish_reason, "message": {"content": content}}],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5},
    }


def _columns(table: str, names: list) -> list:
    return [
        {"table": table, "column": n, "type": "string", "comment": ""} for n in names
    ]


def _grounded_candidate(label: str, entity_id: str, columns: list) -> GenerateEntity:
    return GenerateEntity.new_candidate(
        label, entity_id=entity_id, source_columns=columns
    )


def _ready_draft(*entities: GenerateEntity) -> GenerateDraft:
    draft = GenerateDraft.new(
        source_fingerprint="sha256:fp", candidate_entities=list(entities)
    )
    return draft.with_checkpoint("relations", CHECKPOINT_DONE, result={"relations": []})


_COLUMN_RE = re.compile(r"^- column: (\S+)", re.MULTILINE)
_ID_RE = re.compile(r"^- id: (\S+)", re.MULTILINE)


def _chunk_columns(messages) -> list:
    return _COLUMN_RE.findall(messages[-1]["content"])


def _grounded_page(columns, *, skip=(), drop=(), extra=None, both=()) -> dict:
    """A coverage-complete grounded answer for *columns*: map every column
    except those in ``skip`` (explicit skip) / ``drop`` (omitted → coverage
    gap). ``extra`` injects an out-of-slice column reference; ``both`` marks
    columns as mapped AND skipped."""
    attrs, skips = [], []
    for name in columns:
        if name in skip or name in both:
            skips.append({"column": name, "reason": "surrogate key"})
        if name in drop:
            continue
        if name not in skip:
            attrs.append(
                {
                    "label": name,
                    "datatype": "xsd:string",
                    "source_column": name,
                    "evidence": None,
                }
            )
    if extra:
        attrs.append(
            {
                "label": extra,
                "datatype": "xsd:string",
                "source_column": extra,
                "evidence": None,
            }
        )
    return {"attributes": attrs, "skipped_columns": skips}


def _grounded_llm(pages):
    """Serve pre-built grounded pages in order (one per chunk call)."""
    it = iter(pages)

    def llm(_host, _token, _endpoint, messages, **kwargs):
        return _answer(json.dumps(next(it)))

    return llm


def _infer_attributes(draft, llm, *, options=None):
    with patch.object(staged, "call_serving_endpoint", side_effect=llm) as mock_llm:
        result = staged.infer_attributes(
            host="h", token="t", endpoint_name="e", draft=draft, options=options
        )
    return result, mock_llm


class TestSourceColumnResolution:
    def _detect(self, llm, tables):
        with patch.object(staged, "call_serving_endpoint", side_effect=llm):
            return staged.detect_entities(
                host="h",
                token="t",
                endpoint_name="e",
                metadata={"tables": tables},
                selected_tables=[t["full_name"] for t in tables],
                registry={},
            )

    def test_source_tables_resolve_to_real_columns(self):
        tables = [
            {
                "name": "customer",
                "full_name": "main.s.customer",
                "columns": [
                    {"name": "customer_id", "type": "bigint"},
                    {"name": "customer_name", "type": "string", "comment": "Name"},
                ],
            }
        ]

        def llm(_h, _t, _e, messages, **kwargs):
            if kwargs.get("tools"):
                return _answer("")
            return _answer(
                json.dumps(
                    {
                        "candidate_entities": [
                            {
                                "canonical_label": "Customer",
                                "source_tables": ["main.s.customer"],
                            }
                        ],
                        "has_more": False,
                    }
                )
            )

        result = self._detect(llm, tables)
        assert result.success
        (entity,) = result.candidate_entities
        assert entity.source_column_names() == {"customer_id", "customer_name"}
        assert entity.source_columns[0]["table"] == "main.s.customer"
        assert entity.source_columns[1]["comment"] == "Name"

    def test_column_prefixes_filter_a_wide_table(self):
        wide = [
            {
                "name": "fact",
                "full_name": "main.s.fact",
                "columns": [
                    {"name": f"{subject}_{stem}", "type": "string"}
                    for subject in ("customer", "order")
                    for stem in ("id", "name", "code")
                ],
            }
        ]

        def llm(_h, _t, _e, messages, **kwargs):
            if kwargs.get("tools"):
                return _answer("")
            return _answer(
                json.dumps(
                    {
                        "candidate_entities": [
                            {
                                "canonical_label": "Customer",
                                "source_tables": ["main.s.fact"],
                                "column_prefixes": ["customer"],
                            },
                            {
                                "canonical_label": "Order",
                                "source_tables": ["main.s.fact"],
                                "column_prefixes": ["order"],
                            },
                        ],
                        "has_more": False,
                    }
                )
            )

        result = self._detect(llm, wide)
        by_label = {c.canonical_label: c for c in result.candidate_entities}
        assert by_label["Customer"].source_column_names() == {
            "customer_id",
            "customer_name",
            "customer_code",
        }
        assert by_label["Order"].source_column_names() == {
            "order_id",
            "order_name",
            "order_code",
        }

    def test_no_hint_leaves_source_columns_empty(self):
        tables = [{"name": "t", "full_name": "main.s.t", "columns": [{"name": "c"}]}]

        def llm(_h, _t, _e, messages, **kwargs):
            if kwargs.get("tools"):
                return _answer("")
            return _answer(
                json.dumps(
                    {"candidate_entities": [{"canonical_label": "Thing"}], "has_more": False}
                )
            )

        result = self._detect(llm, tables)
        assert result.candidate_entities[0].source_columns == []

    def test_unknown_source_table_is_skipped_not_fatal(self):
        tables = [{"name": "t", "full_name": "main.s.t", "columns": [{"name": "c"}]}]

        def llm(_h, _t, _e, messages, **kwargs):
            if kwargs.get("tools"):
                return _answer("")
            return _answer(
                json.dumps(
                    {
                        "candidate_entities": [
                            {
                                "canonical_label": "Thing",
                                "source_tables": ["main.s.missing"],
                            }
                        ],
                        "has_more": False,
                    }
                )
            )

        result = self._detect(llm, tables)
        assert result.success
        assert result.candidate_entities[0].source_columns == []

    def test_source_columns_survive_serialization(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("main.s.customer", ["customer_name"])
        )
        restored = GenerateEntity.from_dict(entity.to_dict())
        assert restored.source_columns == entity.source_columns
        # Older persisted drafts without the field self-heal to empty.
        legacy = entity.to_dict()
        del legacy["source_columns"]
        assert GenerateEntity.from_dict(legacy).source_columns == []


class TestGroundedAttributes:
    def test_columns_mapped_per_entity_with_domain_injected(self):
        entity = _grounded_candidate(
            "Customer",
            "cand-1",
            _columns("main.s.customer", ["customer_id", "customer_name", "customer_code"]),
        )
        page = _grounded_page(
            ["customer_id", "customer_name", "customer_code"], skip=["customer_id"]
        )
        result, mock_llm = _infer_attributes(_ready_draft(entity), _grounded_llm([page]))
        assert result.success
        attrs = result.result["attributes"]
        assert {a["label"] for a in attrs} == {"customer_name", "customer_code"}
        assert all(a["domain"] == "cand-1" for a in attrs)
        assert result.result["coverage"] == {
            "grounded_entities": 1,
            "source_columns_total": 3,
            "covered": 2,
            "skipped": 1,
        }
        assert mock_llm.call_count == 1

    def test_wide_table_is_chunked_and_every_column_accounted(self):
        names = [f"customer_c{i}" for i in range(95)]
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("main.s.fact", names)
        )
        chunks = [names[i : i + 40] for i in range(0, len(names), 40)]
        pages = [_grounded_page(chunk) for chunk in chunks]
        result, mock_llm = _infer_attributes(_ready_draft(entity), _grounded_llm(pages))
        assert result.success
        assert mock_llm.call_count == 3  # 95 columns / 40 per chunk
        assert len(result.result["attributes"]) == 95
        assert result.result["coverage"]["source_columns_total"] == 95
        assert result.result["coverage"]["covered"] == 95
        # Each call's input stays bounded (one chunk, not the whole table).
        for call in mock_llm.call_args_list:
            assert len(_chunk_columns(call.args[3])) <= 40

    def test_chunk_size_is_configurable(self):
        names = [f"c{i}" for i in range(10)]
        entity = _grounded_candidate("Thing", "cand-1", _columns("t", names))
        pages = [_grounded_page(names[i : i + 5]) for i in range(0, 10, 5)]
        result, mock_llm = _infer_attributes(
            _ready_draft(entity),
            _grounded_llm(pages),
            options={"attribute_column_chunk_size": 5},
        )
        assert result.success
        assert mock_llm.call_count == 2

    def test_missing_column_is_rejected(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name", "customer_code"])
        )
        page = _grounded_page(["customer_name", "customer_code"], drop=["customer_code"])
        result, _ = _infer_attributes(_ready_draft(entity), _grounded_llm([page]))
        assert result.rejected and not result.success
        assert "neither mapped" in result.error
        assert "customer_code" in result.error

    def test_out_of_slice_column_is_rejected(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name"])
        )
        page = _grounded_page(["customer_name"], extra="intruder_col")
        result, _ = _infer_attributes(_ready_draft(entity), _grounded_llm([page]))
        assert result.rejected and not result.success
        assert "outside the entity's source slice" in result.error

    def test_column_both_mapped_and_skipped_is_rejected(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name"])
        )
        page = _grounded_page(["customer_name"], both=["customer_name"])
        result, _ = _infer_attributes(_ready_draft(entity), _grounded_llm([page]))
        assert result.rejected and not result.success
        assert "both mapped and skipped" in result.error

    def test_attribute_without_source_column_is_rejected(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name"])
        )
        page = {
            "attributes": [
                {"label": "name", "datatype": "xsd:string", "evidence": None}
            ],
            "skipped_columns": [{"column": "customer_name", "reason": "x"}],
        }
        result, _ = _infer_attributes(_ready_draft(entity), _grounded_llm([page]))
        assert result.rejected and not result.success
        assert "source_column" in result.error

    def test_truncated_chunk_retries_once_then_succeeds(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name"])
        )
        good = _grounded_page(["customer_name"])
        calls = []

        def llm(_h, _t, _e, messages, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                return _answer('{"attributes": [{"cut', "length")
            return _answer(json.dumps(good))

        result, _ = _infer_attributes(_ready_draft(entity), llm)
        assert result.success
        assert len(calls) == 2

    def test_truncated_chunk_fails_after_one_retry(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name"])
        )

        def llm(_h, _t, _e, messages, **kwargs):
            return _answer('{"attributes": [{"cut', "length")

        result, mock_llm = _infer_attributes(_ready_draft(entity), llm)
        assert not result.success and not result.rejected
        assert "truncated" in result.user_message
        assert mock_llm.call_count == 2  # one retry, never a loop

    def test_multiple_entities_each_get_their_own_chunks(self):
        a = _grounded_candidate("Customer", "cand-a", _columns("t", ["customer_name"]))
        b = _grounded_candidate("Order", "cand-b", _columns("t", ["order_date"]))
        pages = [_grounded_page(["customer_name"]), _grounded_page(["order_date"])]
        result, mock_llm = _infer_attributes(_ready_draft(a, b), _grounded_llm(pages))
        assert result.success
        assert mock_llm.call_count == 2
        domains = {attr["domain"] for attr in result.result["attributes"]}
        assert domains == {"cand-a", "cand-b"}
        assert result.result["coverage"]["grounded_entities"] == 2


class TestUngroundedFallback:
    def test_anchor_without_source_columns_uses_paged_path(self):
        anchor = GenerateEntity.locked_anchor("cls-Customer", "Customer")
        draft = GenerateDraft.new(
            source_fingerprint="fp", existing_anchors=[anchor]
        ).with_checkpoint("relations", CHECKPOINT_DONE, result={"relations": []})
        page = {
            "attributes": [
                {
                    "label": "name",
                    "domain": "cls-Customer",
                    "datatype": "xsd:string",
                    "evidence": None,
                }
            ],
            "has_more": False,
        }
        result, mock_llm = _infer_attributes(draft, _grounded_llm([page]))
        assert result.success
        assert result.result["attributes"][0]["domain"] == "cls-Customer"
        assert "coverage" not in result.result
        # The legacy paged prompt (closed entity set), not the grounded one.
        assert "SOURCE COLUMNS" not in mock_llm.call_args_list[0].args[3][1]["content"]

    def test_mixed_grounded_and_ungrounded_are_merged(self):
        grounded = _grounded_candidate(
            "Carrier", "cand-1", _columns("t", ["carrier_name"])
        )
        anchor = GenerateEntity.locked_anchor("cls-Customer", "Customer")
        draft = GenerateDraft.new(
            source_fingerprint="fp",
            existing_anchors=[anchor],
            candidate_entities=[grounded],
        ).with_checkpoint("relations", CHECKPOINT_DONE, result={"relations": []})

        def llm(_h, _t, _e, messages, **kwargs):
            content = messages[-1]["content"]
            if "SOURCE COLUMNS" in content:
                return _answer(json.dumps(_grounded_page(["carrier_name"])))
            return _answer(
                json.dumps(
                    {
                        "attributes": [
                            {
                                "label": "name",
                                "domain": "cls-Customer",
                                "datatype": "xsd:string",
                                "evidence": None,
                            }
                        ],
                        "has_more": False,
                    }
                )
            )

        result, _ = _infer_attributes(draft, llm)
        assert result.success
        by_domain = {a["domain"]: a["label"] for a in result.result["attributes"]}
        assert by_domain == {"cand-1": "carrier_name", "cls-Customer": "name"}
        assert result.result["coverage"]["grounded_entities"] == 1

    def test_ungrounded_pass_cannot_reference_grounded_entity(self):
        grounded = _grounded_candidate(
            "Carrier", "cand-1", _columns("t", ["carrier_name"])
        )
        anchor = GenerateEntity.locked_anchor("cls-Customer", "Customer")
        draft = GenerateDraft.new(
            source_fingerprint="fp",
            existing_anchors=[anchor],
            candidate_entities=[grounded],
        ).with_checkpoint("relations", CHECKPOINT_DONE, result={"relations": []})

        def llm(_h, _t, _e, messages, **kwargs):
            content = messages[-1]["content"]
            if "SOURCE COLUMNS" in content:
                return _answer(json.dumps(_grounded_page(["carrier_name"])))
            # Adversarial: the legacy pass tries to attribute a grounded entity.
            return _answer(
                json.dumps(
                    {
                        "attributes": [
                            {
                                "label": "sneaky",
                                "domain": "cand-1",
                                "datatype": "xsd:string",
                                "evidence": None,
                            }
                        ],
                        "has_more": False,
                    }
                )
            )

        result, _ = _infer_attributes(draft, llm)
        # The platform grounding invariant rejects an attribute on a grounded
        # entity that maps none of its source columns (reject-only).
        assert result.rejected and not result.success
        assert "does not map one of its source columns" in result.error


class TestGroundedPromptsAndSchema:
    def test_system_prompt_states_coverage_contract(self):
        text = prompts.build_grounded_attributes_system_prompt()
        assert "skipped_columns" in text and "source_column" in text
        assert "EVERY" in text

    def test_user_prompt_lists_chunk_and_accepted_labels(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name"])
        )
        text = prompts.build_grounded_attributes_user_prompt(
            entity, entity.source_columns, ["alreadyHave"]
        )
        assert "- id: cand-1" in text
        assert "- column: customer_name" in text
        assert "alreadyHave" in text
        assert "SOURCE COLUMNS (1" in text

    def test_response_format_mirrors_parser(self):
        fmt = schemas.build_grounded_attributes_response_format()["json_schema"]
        assert fmt["strict"] is True
        props = fmt["schema"]["properties"]
        assert set(props) == {"attributes", "skipped_columns"}
        attr_props = props["attributes"]["items"]["properties"]
        assert set(attr_props) == {"label", "datatype", "source_column", "evidence"}
        # No domain field — the platform injects the entity id.
        assert "domain" not in attr_props
        assert "has_more" not in props

    def test_parser_requires_source_column(self):
        with pytest.raises(schemas.SchemaValidationError):
            schemas.parse_grounded_attributes_payload(
                json.dumps(
                    {
                        "attributes": [
                            {"label": "x", "datatype": "xsd:string"}
                        ],
                        "skipped_columns": [],
                    }
                )
            )


class TestReviewStepSelector:
    """Review-step per-entity attribute selector (issue #173 c, bullet 4):
    users drop noise source columns before any LLM call."""

    def test_excluded_columns_are_not_sent_and_count_as_skipped(self):
        entity = _grounded_candidate(
            "Customer",
            "cand-1",
            _columns("t", ["customer_id", "customer_name", "customer_code"]),
        ).with_updates(excluded_source_columns=["customer_code"])
        page = _grounded_page(["customer_id", "customer_name"], skip=["customer_id"])
        result, mock_llm = _infer_attributes(_ready_draft(entity), _grounded_llm([page]))
        assert result.success
        prompt = mock_llm.call_args_list[0].args[3][1]["content"]
        assert "customer_code" not in prompt  # dropped before any LLM call
        assert {a["label"] for a in result.result["attributes"]} == {"customer_name"}
        assert result.result["coverage"] == {
            "grounded_entities": 1,
            "source_columns_total": 3,
            "covered": 1,
            "skipped": 2,  # customer_id (model) + customer_code (user)
        }

    def test_all_columns_excluded_makes_no_llm_call(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_id", "customer_name"])
        ).with_updates(excluded_source_columns=["customer_id", "customer_name"])
        result, mock_llm = _infer_attributes(_ready_draft(entity), _grounded_llm([]))
        assert result.success
        assert mock_llm.call_count == 0
        assert result.result["attributes"] == []
        assert result.result["coverage"] == {
            "grounded_entities": 1,
            "source_columns_total": 2,
            "covered": 0,
            "skipped": 2,
        }

    def test_excluding_unknown_column_is_rejected(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name"])
        )
        with pytest.raises(DraftValidationError):
            entity.with_updates(excluded_source_columns=["ghost"])

    def test_excluded_source_columns_round_trip_and_self_heal(self):
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name", "customer_code"])
        ).with_updates(excluded_source_columns=["customer_code"])
        restored = GenerateEntity.from_dict(entity.to_dict())
        assert restored.excluded_source_columns == ["customer_code"]
        assert restored.active_source_column_names() == {"customer_name"}
        raw = entity.to_dict()
        raw["excluded_source_columns"] = ["customer_code", "ghost"]
        assert GenerateEntity.from_dict(raw).excluded_source_columns == ["customer_code"]

    def test_review_update_op_can_set_exclusions(self):
        from back.objects.ontology.generate.GenerateWorkflow import _EDITABLE_FIELDS

        assert "excluded_source_columns" in _EDITABLE_FIELDS
        entity = _grounded_candidate(
            "Customer", "cand-1", _columns("t", ["customer_name", "customer_code"])
        )
        draft = GenerateDraft.new(source_fingerprint="fp", candidate_entities=[entity])
        updated = draft.with_candidate_updated(
            "cand-1", excluded_source_columns=["customer_code"]
        )
        assert updated.candidate_entities[0].excluded_source_columns == ["customer_code"]
        assert updated.candidate_entities[0].source_column_names() == {
            "customer_name",
            "customer_code",
        }  # ground truth intact


class TestUnassignedColumnReport:
    """Issue #173 c review: columns matching no detected entity are surfaced,
    never silently dropped."""

    def _detect(self, llm, tables):
        with patch.object(staged, "call_serving_endpoint", side_effect=llm):
            return staged.detect_entities(
                host="h",
                token="t",
                endpoint_name="e",
                metadata={"tables": tables},
                selected_tables=[t["full_name"] for t in tables],
                registry={},
            )

    def test_columns_matching_no_entity_are_reported(self):
        tables = [
            {
                "name": "fact",
                "full_name": "main.s.fact",
                "columns": [
                    {"name": "customer_id"},
                    {"name": "customer_name"},
                    {"name": "orphan_col"},
                ],
            }
        ]

        def llm(_h, _t, _e, messages, **kwargs):
            if kwargs.get("tools"):
                return _answer("")
            return _answer(
                json.dumps(
                    {
                        "candidate_entities": [
                            {
                                "canonical_label": "Customer",
                                "source_tables": ["main.s.fact"],
                                "column_prefixes": ["customer"],
                            }
                        ],
                        "has_more": False,
                    }
                )
            )

        steps = []
        with patch.object(staged, "call_serving_endpoint", side_effect=llm):
            result = staged.detect_entities(
                host="h",
                token="t",
                endpoint_name="e",
                metadata={"tables": tables},
                selected_tables=["main.s.fact"],
                registry={},
                on_step=steps.append,
            )
        assert result.success
        assert result.unassigned_source_columns == [
            {"table": "main.s.fact", "column": "orphan_col"}
        ]
        assert any("matched no detected entity" in s for s in steps)

    def test_fully_assigned_table_reports_nothing(self):
        tables = [
            {
                "name": "customer",
                "full_name": "main.s.customer",
                "columns": [{"name": "customer_id"}, {"name": "customer_name"}],
            }
        ]

        def llm(_h, _t, _e, messages, **kwargs):
            if kwargs.get("tools"):
                return _answer("")
            return _answer(
                json.dumps(
                    {
                        "candidate_entities": [
                            {
                                "canonical_label": "Customer",
                                "source_tables": ["main.s.customer"],
                            }
                        ],
                        "has_more": False,
                    }
                )
            )

        result = self._detect(llm, tables)
        assert result.success
        assert result.unassigned_source_columns == []


class TestPriorResultsSummary:
    """Issue #173 review: prior substage results past ~60 items are summarized
    (counts only) so the axioms input stays bounded."""

    def _draft_with_attributes(self, n):
        entity = _grounded_candidate("Thing", "cand-1", _columns("t", ["c"]))
        draft = GenerateDraft.new(source_fingerprint="fp", candidate_entities=[entity])
        draft = draft.with_checkpoint("relations", CHECKPOINT_DONE, result={"relations": []})
        attrs = [
            {"label": f"a{i}", "domain": "cand-1", "datatype": "xsd:string"}
            for i in range(n)
        ]
        return draft.with_checkpoint(
            "attributes", CHECKPOINT_DONE, result={"attributes": attrs}
        )

    def test_large_prior_attributes_are_summarized(self):
        text = prompts.build_axioms_user_prompt(self._draft_with_attributes(100))
        assert "100 items (summary only" in text
        assert "a99" not in text  # not embedded verbatim

    def test_small_prior_attributes_are_listed(self):
        text = prompts.build_axioms_user_prompt(self._draft_with_attributes(5))
        assert "a4" in text
        assert "summary only" not in text
