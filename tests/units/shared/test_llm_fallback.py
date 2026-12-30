"""Tests for the unsupported-parameter fallback shared by LLM callers."""

from unittest.mock import MagicMock

import pytest
import requests

from shared.llm_fallback import (
    apply_banned_llm_params,
    looks_unsupported_param,
    post_llm_request,
)

# ---------------------------------------------------------------------------
# Claude 5.x behind the AI Gateway (issue #362) rejects optional OpenAI-style
# parameters with a 400, one parameter at a time, and phrases the structured
# output rejection without ever naming the `response_format` field.
# ---------------------------------------------------------------------------

TEMPERATURE_400 = (
    "Model eu.anthropic.claude-opus-5-5 does not support the " "temperature parameter."
)
STRUCTURED_OUTPUT_400 = (
    "Structured output is not supported for this model because its "
    "translation requires forced tool use, which newer Anthropic models "
    "reject."
)


def _rejection(status_code, body_text):
    response = MagicMock()
    response.status_code = status_code
    response.text = body_text
    return requests.exceptions.HTTPError(response=response)


def test_temperature_rejection_is_recognised_by_name():
    assert looks_unsupported_param(TEMPERATURE_400, "temperature")


def test_structured_output_rejection_needs_no_field_name():
    assert "response_format" not in STRUCTURED_OUTPUT_400
    assert looks_unsupported_param(STRUCTURED_OUTPUT_400, "response_format")


def test_a_rejection_only_names_the_parameter_it_complains_about():
    # Over-matching would strip a parameter the endpoint is happy with.
    assert not looks_unsupported_param(TEMPERATURE_400, "response_format")
    assert not looks_unsupported_param(STRUCTURED_OUTPUT_400, "temperature")
    assert not looks_unsupported_param("messages: field required", "temperature")
    assert not looks_unsupported_param("messages: field required", "response_format")


def test_apply_banned_params_leaves_an_unknown_endpoint_alone():
    payload = {"temperature": 0.1, "messages": []}
    apply_banned_llm_params(payload, "never-seen-ep")
    assert payload == {"temperature": 0.1, "messages": []}


def test_post_passes_the_request_through_when_accepted():
    ok = MagicMock()
    seen = []

    def post(url, headers, payload):
        seen.append((url, headers, dict(payload)))
        return ok

    result = post_llm_request(
        post,
        "https://u",
        {"A": "b"},
        {"temperature": 0.1},
        endpoint_name="pass-ep",
    )

    assert result is ok
    assert seen == [("https://u", {"A": "b"}, {"temperature": 0.1})]


def test_a_discovered_ban_is_cached_per_endpoint():
    ok = MagicMock()
    seen = []

    def post(_url, _headers, payload):
        seen.append(dict(payload))
        if len(seen) == 1:
            raise _rejection(400, TEMPERATURE_400)
        return ok

    result = post_llm_request(post, "u", {}, {"temperature": 0.1}, endpoint_name="ban-cache-ep")

    assert result is ok
    assert seen == [{"temperature": 0.1}, {}]

    # A later call to the same endpoint omits the field up front, so it never
    # re-discovers the 400.
    seen_after = []

    def post_again(_url, _headers, payload):
        seen_after.append(dict(payload))
        return ok

    post_llm_request(post_again, "u", {}, {"temperature": 0.1}, endpoint_name="ban-cache-ep")

    assert seen_after == [{}]


def test_post_reraises_a_400_that_names_nothing_droppable():
    def post(_url, _headers, _payload):
        raise _rejection(400, "messages: field required")

    with pytest.raises(requests.exceptions.HTTPError):
        post_llm_request(post, "u", {}, {"temperature": 0.1}, endpoint_name="no-drop-ep")


def test_post_reraises_a_non_400_error():
    # The body names a droppable parameter, but only a 400 may trigger the
    # strip-and-retry path.
    def post(_url, _headers, _payload):
        raise _rejection(500, TEMPERATURE_400)

    with pytest.raises(requests.exceptions.HTTPError):
        post_llm_request(post, "u", {}, {"temperature": 0.1}, endpoint_name="status-500-ep")


def test_post_stops_once_every_droppable_param_is_gone():
    attempts = []

    def post(_url, _headers, payload):
        attempts.append(dict(payload))
        body = TEMPERATURE_400 if "temperature" in payload else STRUCTURED_OUTPUT_400
        raise _rejection(400, body)

    with pytest.raises(requests.exceptions.HTTPError):
        post_llm_request(
            post,
            "u",
            {},
            {"temperature": 0.1, "response_format": {"type": "json_object"}},
            endpoint_name="exhausted-ep",
        )

    assert len(attempts) == 3
    assert attempts[-1] == {}
