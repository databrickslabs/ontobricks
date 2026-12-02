"""Unit tests for tests/eval/run_agent_ontology_evolution.py threshold enforcement."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from tests.eval import run_agent_ontology_evolution as runner
from tests.eval.evolution_agent_live import p95_seconds

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[4]
THRESHOLDS_PATH = REPO_ROOT / "tests/eval/thresholds.yaml"


def _report(baseline=0.9, pages_with=1.0, proposal=1.0, seconds=5.0, records=None):
    return {
        "repeats": [
            {
                "repeat": 1,
                "summary": {
                    "intent_accuracy_baseline": baseline,
                    "intent_accuracy_pages_with": pages_with,
                    "proposal_valid": proposal,
                    "latency_p95_seconds": seconds,
                },
                "records": [{"seconds": seconds}] if records is None else records,
            }
        ]
    }


def test_every_threshold_key_is_known_and_enforced():
    data = yaml.safe_load(THRESHOLDS_PATH.read_text(encoding="utf-8"))
    keys = set(data["ontology_evolution"])
    assert keys == {
        "schema_valid",
        "intent_accuracy_dev",
        "intent_accuracy_holdout",
        "gap_correct",
        "proposal_valid",
        "false_ready",
        "abstention",
        "latency_p95_seconds",
    }


def test_live_gate_reads_split_specific_intent_floor(monkeypatch):
    floors = {
        "intent_accuracy_dev": 0.90,
        "intent_accuracy_holdout": 0.80,
        "proposal_valid": 0.90,
        "latency_p95_seconds": 60.0,
    }
    monkeypatch.setattr(runner, "_threshold", lambda name: floors[name])
    rep = _report(baseline=0.85, pages_with=1.0, proposal=1.0, seconds=10.0)
    ok_dev, _means, limits_dev = runner.evaluate_live_report(rep, "dev")
    ok_holdout, _means, limits_holdout = runner.evaluate_live_report(rep, "holdout")
    assert ok_dev is False and limits_dev["intent_accuracy_dev"] == 0.90
    assert ok_holdout is True and limits_holdout["intent_accuracy_holdout"] == 0.80


def test_live_gate_enforces_latency_p95_ceiling_and_rejects_bad_timings():
    ok, _means, _limits = runner.evaluate_live_report(_report(seconds=12.0), "dev")
    slow, _means, _limits = runner.evaluate_live_report(_report(seconds=65.0), "dev")
    assert ok is True
    assert slow is False
    # 18 samples at 5s + 1 at 80s -> nearest-rank p95 is 80.0s (fails 60s ceiling).
    tail = _report(records=[{"seconds": 5.0}] * 18 + [{"seconds": 80.0}])
    tail_ok, tail_means, _ = runner.evaluate_live_report(tail, "dev")
    assert tail_means["latency_p95_seconds"] == 80.0
    assert tail_ok is False
    # Proposal-only latency gate: 30 fast intents cannot mask a slow 61s proposal.
    mixed = _report(
        records=[{"task": "intent", "seconds": 1.0}] * 30
        + [{"task": "proposal", "seconds": 61.0}]
    )
    mixed_ok, mixed_means, _ = runner.evaluate_live_report(mixed, "dev")
    assert mixed_means["latency_p95_seconds"] == 61.0
    assert mixed_ok is False
    # Empty, NaN or negative timings must fail the gate rather than pass at 0.0s.
    empty = _report(seconds=None, records=[])
    assert runner.evaluate_live_report(empty, "dev")[0] is False
    nan_rep = _report(records=[{"seconds": float("nan")}])
    assert runner.evaluate_live_report(nan_rep, "dev")[0] is False
    assert p95_seconds([-1.0]) is None


def test_live_rejects_all_split_and_empty_repeats():
    with pytest.raises(ValueError, match="dev.*holdout"):
        runner.evaluate_live_report(_report(), "all")
    with pytest.raises(ValueError, match="zero repeats"):
        runner.evaluate_live_report({"repeats": []}, "dev")
    with pytest.raises(SystemExit):
        runner.live("ep", "all", 1, "")
    with pytest.raises(SystemExit):
        runner.live("ep", "dev", 0, "")


def test_live_report_prints_split_and_floor(monkeypatch, capsys):
    from tests.eval import evolution_agent_live

    monkeypatch.setattr(
        evolution_agent_live,
        "run",
        lambda endpoint, split, repeats, judge: _report(baseline=0.92, seconds=8.0),
    )
    rc = runner.live("ep", "holdout", 1, "")
    out = capsys.readouterr().out
    assert rc == 0
    assert "split=holdout" in out
    assert "intent_accuracy_holdout_floor=0.850" in out
    assert "latency_p95_ceiling=60.0s" in out


def test_dry_run_validates_both_baseline_and_pages():
    rows = runner.load_rows()
    assert runner.dry_run(rows, split="all") == 0
    assert runner.dry_run([], split="holdout") == 1
