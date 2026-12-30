"""Unit tests for tests/eval/run_agent_ontology_evolution.py and evolution_live.py."""

from __future__ import annotations

import copy
from pathlib import Path

import pytest
import yaml

from tests.eval import evolution_live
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
        "candidate_fixes_gold",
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


def test_deterministic_suite_passes_including_candidate_fixes_gold(capsys):
    """Enforces deterministic coverage, proposal and offline gold gates in CI."""
    rows = runner.load_rows()
    assert runner.deterministic(rows) == 0
    out = capsys.readouterr().out
    assert "candidate_fixes_gold=1.000" in out


def test_deterministic_fails_on_wrong_gold_answer():
    rows = [
        copy.deepcopy(r)
        for r in runner.load_rows()
        if r["expected"].get("decision") == "PASS"
        and r["expected"].get("gold_question_id")
        and not r["expected"].get("simulate")
    ][:1]
    assert rows, "expected at least one PASS row with gold_question_id"
    rows[0]["expected"]["gold_ids_override"] = ["WRONG_ID"]
    assert runner.deterministic(rows) == 1


@pytest.mark.parametrize(
    "result,evaluated,expected",
    [
        (
            {
                "proposal": {"passed": True},
                "evaluation": {
                    "decision": "PASS",
                    "questions": [
                        {"id": "target", "outcome": "fixed"},
                        {"id": "check1", "outcome": "unchanged"},
                    ],
                },
            },
            True,
            True,
        ),
        (
            {
                "proposal": {"passed": True},
                "evaluation": {
                    "decision": "FAIL",
                    "questions": [{"id": "target", "outcome": "still_broken"}],
                },
            },
            True,
            False,
        ),
        (
            {
                "proposal": {"passed": True},
                "evaluation": {
                    "decision": "PASS",
                    "questions": [
                        {"id": "target", "outcome": "fixed"},
                        {"id": "check1", "outcome": "regressed"},
                    ],
                },
            },
            True,
            False,
        ),
        ({"proposal": {"passed": False}}, False, False),
        ({"proposal": {"passed": True}}, False, True),
    ],
)
def test_evolution_live_scenario_passed(result, evaluated, expected):
    assert evolution_live.scenario_passed(result, evaluated=evaluated) is expected


def test_evolution_live_scenario_passed_matches_target_by_id_and_falls_back():
    reordered = {
        "target": "orders_by_supplier",
        "proposal": {"passed": True},
        "evaluation": {
            "decision": "PASS",
            "questions": [
                {"id": "customers_in_nation", "outcome": "unchanged"},
                {"id": "orders_by_supplier", "outcome": "fixed"},
            ],
        },
    }
    assert evolution_live.scenario_passed(reordered, evaluated=True) is True
    # Explicit target id missing from questions must fail (never silently fall back).
    missing_target = {
        "target": "unmatched_id",
        "proposal": {"passed": True},
        "evaluation": {
            "decision": "PASS",
            "questions": [
                {"id": "q0", "outcome": "fixed"},
                {"id": "q1", "outcome": "unchanged"},
            ],
        },
    }
    assert evolution_live.scenario_passed(missing_target, evaluated=True) is False
    # When target is omitted, falls back to questions[0].
    omitted_pass = {
        "proposal": {"passed": True},
        "evaluation": {
            "decision": "PASS",
            "questions": [
                {"id": "q0", "outcome": "fixed"},
                {"id": "q1", "outcome": "unchanged"},
            ],
        },
    }
    omitted_fail = {
        "proposal": {"passed": True},
        "evaluation": {
            "decision": "PASS",
            "questions": [
                {"id": "q0", "outcome": "unchanged"},
                {"id": "q1", "outcome": "fixed"},
            ],
        },
    }
    assert evolution_live.scenario_passed(omitted_pass, evaluated=True) is True
    assert evolution_live.scenario_passed(omitted_fail, evaluated=True) is False


def test_world_refresh_auth_updates_llm_and_client(monkeypatch):
    from tests.eval import evolution_agent_live as live_mod

    tokens = iter([("https://h", "tok-1"), ("https://h", "tok-2")])
    clients = iter(["client-1", "client-2"])
    monkeypatch.setattr(
        live_mod.DatabricksHelpers,
        "get_databricks_host_and_token",
        staticmethod(lambda sess, settings: next(tokens)),
    )
    monkeypatch.setattr(
        live_mod, "get_databricks_client", lambda sess, settings: next(clients)
    )
    world = object.__new__(live_mod.World)
    world.settings = object()
    world.sess = object()
    world.endpoint = "databricks-claude-sonnet-5-5"
    world.refresh_auth()
    assert world.llm == ("https://h", "tok-1", "databricks-claude-sonnet-5-5", "")
    assert world.client == "client-1"
    world.refresh_auth()
    assert world.llm == ("https://h", "tok-2", "databricks-claude-sonnet-5-5", "")
    assert world.client == "client-2"


def test_live_run_refreshes_auth_between_repeats(monkeypatch):
    from tests.eval import evolution_agent_live as live_mod

    refreshed = []

    class _FakeWorld:
        def __init__(self, endpoint):
            self.endpoint = endpoint

        def refresh_auth(self):
            refreshed.append(self.endpoint)

    monkeypatch.setattr(live_mod, "World", _FakeWorld)
    monkeypatch.setattr(live_mod, "intent_records", lambda w, s, j: [])
    monkeypatch.setattr(live_mod, "proposal_records", lambda w, s: [])
    live_mod.run("ep", "holdout", 3, lambda *a: 1.0)
    # 3 repeats: refreshed before proposal_records in each repeat (3) + between repeats (2) = 5.
    assert refreshed == ["ep"] * 5
