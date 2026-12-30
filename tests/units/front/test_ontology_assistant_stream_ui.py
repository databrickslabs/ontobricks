"""Contract tests for the streamed Studio AI assistant and the shared SSE reader."""

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[3]
UTILS_JS = REPO_ROOT / "src/front/static/global/js/utils.js"
ASSISTANT_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-assistant.js"
QUERY_CHAT_JS = REPO_ROOT / "src/front/static/query/js/query-chat.js"
ASSISTANT_CSS = REPO_ROOT / "src/front/static/ontology/css/ontology-assistant.css"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _read_sse_stream_source() -> str:
    """Extract the ``readSseStream`` function text from utils.js (top-level, closed by ``\\n}``)."""
    source = _read(UTILS_JS)
    start = source.index("async function readSseStream(")
    end = source.index("\n}\n", start) + len("\n}\n")
    return source[start:end]


def test_assistant_streams_from_the_step_endpoint():
    source = _read(ASSISTANT_JS)
    assert "fetch('/ontology/assistant/chat/stream'" in source
    assert "readSseStream(response" in source
    assert "fetch('/ontology/assistant/chat'," not in source


def test_assistant_renders_live_trace_and_keeps_it_on_the_reply():
    source = _read(ASSISTANT_JS)
    for marker in (
        "function createLiveTurn(",
        "function applyLiveEvent(",
        "function renderLiveTurn(",
        "function closeLiveTurn(",
        "function buildTraceDetails(",
        "'model_request'",
        "'model_response'",
        "'tool_call'",
        "'tool_result'",
        "trace: turn ? turn.trace : []",
        "Waiting for the model…",
    ):
        assert marker in source, f"missing marker: {marker}"
    # The old static placeholder is gone.
    assert "showThinking" not in source
    assert "hideThinking" not in source


def test_assistant_error_keeps_partial_trace():
    source = _read(ASSISTANT_JS)
    assert "appendError(prefix + err.message, turn ? turn.trace : []);" in source
    assert "function appendError(text, trace) {" in source


def test_live_text_is_rendered_with_textcontent_only():
    """Trace labels come from tool names and model text: never inject them as HTML."""
    source = _read(ASSISTANT_JS)
    start = source.index("function buildTraceList(")
    end = source.index("function buildTraceDetails(")
    block = source[start:end]
    assert "textContent" in block
    assert "innerHTML" not in block


def test_query_chat_uses_the_shared_sse_reader():
    source = _read(QUERY_CHAT_JS)
    assert "readSseStream(response" in source
    assert "response.body.getReader()" not in source


def test_utils_defines_the_shared_sse_reader():
    source = _read(UTILS_JS)
    assert "async function readSseStream(response, onEvent)" in source
    assert "line.startsWith('data:')" in source


def test_assistant_css_styles_trace_and_live_status():
    css = _read(ASSISTANT_CSS)
    assert ".assistant-trace {" in css
    assert ".assistant-trace-item.running" in css
    assert ".assistant-live-status {" in css


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_read_sse_stream_parses_frames_split_across_chunks():
    """Run the real readSseStream on a fake response that splits frames at every 3 bytes."""
    harness = r"""
const fs = require('fs');
eval(process.env.READ_SSE_SRC);

function fakeResponse(chunks) {
    const enc = new TextEncoder();
    let i = 0;
    return {
        body: {
            getReader() {
                return {
                    read: async () => (i < chunks.length
                        ? { done: false, value: enc.encode(chunks[i++]) }
                        : { done: true, value: undefined }),
                    releaseLock() {},
                };
            },
        },
    };
}

(async () => {
    const all = [
        ': keep-alive\n\n',
        'data: {"type":"step","step_type":"model_request"}\n\n',
        'data: {"type":"step","step_type":"tool_call","tool_name":"get_ontology_classes"}\n\n',
        'data: {"type":"done","reply":"ok"}\n\n',
    ].join('');
    const chunks = [];
    for (let k = 0; k < all.length; k += 3) chunks.push(all.slice(k, k + 3));

    const seen = [];
    const stopped = await readSseStream(fakeResponse(chunks), (ev) => {
        seen.push(ev.type + ':' + (ev.step_type || ev.reply || ''));
        return ev.type === 'done';
    });
    process.stdout.write(JSON.stringify({ seen, stopped }));
})().catch((err) => { console.error(err); process.exit(1); });
"""
    env = dict(os.environ, READ_SSE_SRC=_read_sse_stream_source())
    proc = subprocess.run(
        ["node", "-e", harness],
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout)
    assert result == {
        "seen": [
            "step:model_request",
            "step:tool_call",
            "done:ok",
        ],
        "stopped": True,
    }
