"""Tests for agents.tracing – MLflow tracing helpers."""

import pytest
from unittest.mock import patch, MagicMock

import agents.tracing as tracing_mod
from agents.tracing import (
    _resolve_experiment_name,
    _safe_inputs,
    _safe_result,
    _truncate,
    trace_agent,
    trace_llm,
    trace_tool,
    is_tracing_ready,
    setup_tracing,
)


class TestResolveExperimentName:
    def test_absolute_path_unchanged(self, monkeypatch):
        monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
        assert _resolve_experiment_name("/Users/me/exp") == "/Users/me/exp"

    def test_local_tracking_unchanged(self, monkeypatch):
        monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
        assert _resolve_experiment_name("my-experiment") == "my-experiment"

    def test_databricks_tracking_adds_shared(self, monkeypatch):
        monkeypatch.setenv("MLFLOW_TRACKING_URI", "databricks")
        assert _resolve_experiment_name("my-exp") == "/Shared/my-exp"

    def test_databricks_tracking_case_insensitive(self, monkeypatch):
        monkeypatch.setenv("MLFLOW_TRACKING_URI", "Databricks")
        assert _resolve_experiment_name("my-exp") == "/Shared/my-exp"

    def test_non_databricks_tracking(self, monkeypatch):
        monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
        assert _resolve_experiment_name("my-exp") == "my-exp"


class TestTruncate:
    def test_short_string(self):
        assert _truncate("hello", 10) == "hello"

    def test_exact_limit(self):
        assert _truncate("hello", 5) == "hello"

    def test_over_limit(self):
        result = _truncate("hello world", 5)
        assert result == "hello…"
        assert len(result) == 6  # 5 chars + ellipsis


class TestSafeInputs:
    def test_excludes_secrets(self):
        result = _safe_inputs({"token": "secret", "host": "https://h", "client": "obj", "name": "ok"})
        assert "token" not in result
        assert "host" not in result
        assert "client" not in result
        assert result["name"] == "ok"

    def test_truncates_strings(self):
        result = _safe_inputs({"data": "x" * 500})
        assert result["data"].endswith("…")

    def test_lists_summarised(self):
        result = _safe_inputs({"items": [1, 2, 3]})
        assert "list" in result["items"]
        assert "3" in result["items"]

    def test_dicts_summarised(self):
        result = _safe_inputs({"cfg": {"a": 1, "b": 2}})
        assert "dict" in result["cfg"]

    def test_other_types(self):
        result = _safe_inputs({"obj": object()})
        assert result["obj"] == "object"

    def test_primitives(self):
        result = _safe_inputs({"n": 42, "f": 3.14, "b": True, "none": None})
        assert result["n"] == "42"
        assert result["b"] == "True"


class TestSafeResult:
    def test_none_result(self):
        assert _safe_result(None) == {}

    def test_agent_result_like(self):
        class FakeResult:
            success = True
            iterations = 3
            error = None
            usage = {"prompt_tokens": 10}

        result = _safe_result(FakeResult())
        assert result["success"] is True
        assert result["iterations"] == 3
        assert "error" not in result

    def test_plain_object(self):
        assert _safe_result(object()) == {}


class TestSetupTracing:
    def test_success(self, monkeypatch):
        tracing_mod._TRACING_READY = False
        mock_mlflow = MagicMock()

        with patch.dict("sys.modules", {"mlflow": mock_mlflow}):
            result = setup_tracing("test-exp")

        assert result is True
        assert tracing_mod._TRACING_READY is True

    def test_failure_graceful(self, monkeypatch):
        tracing_mod._TRACING_READY = True

        with patch.dict("sys.modules", {"mlflow": None}):
            with patch("builtins.__import__", side_effect=ImportError("no mlflow")):
                result = setup_tracing()

        assert result is False
        assert tracing_mod._TRACING_READY is False

    def test_is_tracing_ready_reflects_state(self):
        tracing_mod._TRACING_READY = False
        assert is_tracing_ready() is False
        tracing_mod._TRACING_READY = True
        assert is_tracing_ready() is True
        tracing_mod._TRACING_READY = False


class TestTraceDecorators:
    """When tracing is NOT ready, decorators should be no-ops."""

    def setup_method(self):
        tracing_mod._TRACING_READY = False

    def test_trace_agent_passthrough(self):
        @trace_agent("test")
        def my_agent(**kwargs):
            return "result"

        assert my_agent() == "result"

    def test_trace_llm_passthrough(self):
        @trace_llm("test")
        def my_llm(*args, **kwargs):
            return {"choices": [{"message": {"content": "hi"}}]}

        assert my_llm()["choices"][0]["message"]["content"] == "hi"

    def test_trace_tool_passthrough(self):
        @trace_tool("test")
        def my_dispatch(*args, **kwargs):
            return "tool result"

        assert my_dispatch() == "tool result"

    def test_preserves_function_name(self):
        @trace_agent()
        def original_name():
            pass

        assert original_name.__name__ == "original_name"


class TestTraceAgentStageTags:
    """When tracing IS ready, ``trace_agent`` tags the span with the staged
    identifiers (stage, draft_id, draft_revision) so a resumed run's traces
    correlate across substages (SPEC §8)."""

    def _fake_mlflow(self, recorded):
        class _Span:
            def set_inputs(self, *_a, **_k):
                pass

            def set_outputs(self, *_a, **_k):
                pass

            def set_attributes(self, attrs):
                recorded.update(attrs)

        class _CM:
            def __enter__(self_inner):
                return _Span()

            def __exit__(self_inner, *exc):
                return False

        mock = MagicMock()
        mock.start_span.return_value = _CM()

        class _SpanType:
            AGENT = "AGENT"
            LLM = "LLM"
            TOOL = "TOOL"

        entities = MagicMock()
        entities.SpanType = _SpanType
        return mock, entities

    def test_stage_and_draft_tags_set_on_span(self, monkeypatch):
        recorded: dict = {}
        mock_mlflow, mock_entities = self._fake_mlflow(recorded)
        tracing_mod._TRACING_READY = True
        with patch.dict(
            "sys.modules",
            {"mlflow": mock_mlflow, "mlflow.entities": mock_entities},
        ):
            @trace_agent(name="owl_generator.detect", stage="detect")
            def my_stage(**kwargs):
                return "ok"

            assert my_stage(draft_id="draft-1", draft_revision=4) == "ok"
        tracing_mod._TRACING_READY = False
        assert recorded.get("stage") == "detect"
        assert recorded.get("draft_id") == "draft-1"
        assert recorded.get("draft_revision") == "4"


class TestTraceToolStatus:
    """Review fix (item 2/3): ``trace_tool``'s span carries both the tool
    name (input) and an ok/error ``status`` (output) derived from the
    dispatched result, both surfaced as **span attributes** — MLflow's
    ``Span.set_attributes``/``set_inputs``/``set_outputs`` API, not trace-
    level ``tags`` (see the docstring fix in ``trace_agent``/``trace_tool``:
    this module never calls a trace-tags API)."""

    def _fake_mlflow(self):
        class _Span:
            def __init__(self):
                self.inputs = {}
                self.outputs = {}

            def set_inputs(self, data):
                self.inputs.update(data)

            def set_outputs(self, data):
                self.outputs.update(data)

        class _CM:
            def __init__(self, span):
                self._span = span

            def __enter__(self_inner):
                return self_inner._span

            def __exit__(self_inner, *exc):
                return False

        span = _Span()
        mock = MagicMock()
        mock.start_span.return_value = _CM(span)

        class _SpanType:
            AGENT = "AGENT"
            LLM = "LLM"
            TOOL = "TOOL"

        entities = MagicMock()
        entities.SpanType = _SpanType
        return mock, entities, span

    def test_status_ok_for_a_plain_result(self):
        mock_mlflow, mock_entities, span = self._fake_mlflow()
        tracing_mod._TRACING_READY = True
        try:
            with patch.dict(
                "sys.modules",
                {"mlflow": mock_mlflow, "mlflow.entities": mock_entities},
            ):
                @trace_tool()
                def dispatch(ctx, tool_name, arguments, *, trace_name="x"):
                    return '{"tables": []}'

                dispatch(None, "get_metadata", {})
        finally:
            tracing_mod._TRACING_READY = False
        assert span.inputs["tool_name"] == "get_metadata"
        assert span.outputs["status"] == "ok"

    def test_status_error_for_a_json_error_result(self):
        mock_mlflow, mock_entities, span = self._fake_mlflow()
        tracing_mod._TRACING_READY = True
        try:
            with patch.dict(
                "sys.modules",
                {"mlflow": mock_mlflow, "mlflow.entities": mock_entities},
            ):
                @trace_tool()
                def dispatch(ctx, tool_name, arguments, *, trace_name="x"):
                    return '{"error": "table_name is required"}'

                dispatch(None, "get_table_detail", {})
        finally:
            tracing_mod._TRACING_READY = False
        assert span.outputs["status"] == "error"

    def test_status_ok_for_a_non_json_string_result(self):
        mock_mlflow, mock_entities, span = self._fake_mlflow()
        tracing_mod._TRACING_READY = True
        try:
            with patch.dict(
                "sys.modules",
                {"mlflow": mock_mlflow, "mlflow.entities": mock_entities},
            ):
                @trace_tool()
                def dispatch(ctx, tool_name, arguments, *, trace_name="x"):
                    return "not json"

                dispatch(None, "some_tool", {})
        finally:
            tracing_mod._TRACING_READY = False
        assert span.outputs["status"] == "ok"


class TestTraceToolNamedHandler:
    """A handler called as ``fn(ctx, **arguments)`` is named by the decorator."""

    def _run(self, decorated, *args, **kwargs):
        mock_mlflow, mock_entities, span = TestTraceToolStatus()._fake_mlflow()
        tracing_mod._TRACING_READY = True
        try:
            with patch.dict(
                "sys.modules",
                {"mlflow": mock_mlflow, "mlflow.entities": mock_entities},
            ):
                decorated(*args, **kwargs)
        finally:
            tracing_mod._TRACING_READY = False
        return mock_mlflow, span

    def test_named_handler_uses_decorator_name_and_kwargs(self):
        @trace_tool("evolve:list_classes")
        def handler(ctx, **kwargs):
            return "{}"

        mock_mlflow, span = self._run(handler, None, query="vendor")
        assert (
            mock_mlflow.start_span.call_args.kwargs["name"]
            == "tool:evolve:list_classes"
        )
        assert span.inputs["tool_name"] == "evolve:list_classes"
        assert "vendor" in span.inputs["arguments"]

    def test_named_dispatcher_keeps_the_dispatched_name(self):
        @trace_tool("responses_agent:tool")
        def dispatch(ctx, tool_name, arguments):
            return "{}"

        _mock, span = self._run(dispatch, None, "get_item", {"name": "Order"})
        assert span.inputs["tool_name"] == "get_item"

    def test_unnamed_handler_falls_back_to_placeholder(self):
        @trace_tool()
        def handler(ctx, **kwargs):
            return "{}"

        _mock, span = self._run(handler, None, query="vendor")
        assert span.inputs["tool_name"] == "?"
        assert "vendor" in span.inputs["arguments"]

    def test_dispatcher_called_fully_by_keyword(self):
        @trace_tool("x")
        def dispatch(ctx, tool_name, arguments):
            return "{}"

        _mock, span = self._run(
            dispatch, ctx=None, tool_name="get_item", arguments={"name": "Order"}
        )
        assert span.inputs["tool_name"] == "get_item"
        assert "Order" in span.inputs["arguments"]

    def test_empty_keyword_tool_name_does_not_raise(self):
        @trace_tool("x")
        def dispatch(ctx=None, tool_name="", arguments=None):
            return "{}"

        _mock, span = self._run(dispatch, tool_name="")
        assert span.inputs["tool_name"] == "?"
