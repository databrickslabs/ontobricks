"""Live Ontology Evolve driver: real Lakebase registry, real warehouses, real Delta builds.

Calls the same services the ``/evolution`` routes call (coverage, proposal,
evaluation with both arm builds), without HTTP, and reports timings,
warehouse query counts and outcomes per scenario. Environment: the local
app environment (``DATABRICKS_*``, ``REGISTRY_*``, ``LAKEBASE_*``).

    uv run --frozen python tests/eval/evolution_live.py --tier S --variant base \
        --target orders_by_supplier --checks customers_in_nation orders_by_customer
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for extra in (ROOT / "src", ROOT):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from back.core.errors import OntoBricksError  # noqa: E402
from back.core.helpers import get_databricks_client  # noqa: E402
from back.core.helpers.DatabricksHelpers import DatabricksHelpers  # noqa: E402
from back.objects.ontology.evolution import (  # noqa: E402
    CandidateBuilder,
    EvaluationService,
    EvolutionAssistant,
    EvolutionPipeline,
    EvolutionService,
    WarehouseSourceProbe,
)
from back.objects.registry.RegistryService import RegistryService  # noqa: E402
from back.objects.registry.schedule.TaskContext import _FakeSessionMgr  # noqa: E402
from back.objects.session import sanitize_domain_folder  # noqa: E402
from back.objects.session.DomainSession import DomainSession  # noqa: E402
from shared.config.settings import get_settings  # noqa: E402
from tests.fixtures.evolution.tpch.tpch_domain import (  # noqa: E402
    questions,
    tpch_document,
)  # noqa: E402

CATALOG = "serverless_lakebase_praneeth_catalog"
GLOSSARY_PAGE = "pages/a96e1fe2-40d7-4ec6-8df7-d85b71151b7e"
# Glossary wording for the target questions, used by --agent.
AGENT_QUESTIONS = {
    "orders_by_supplier": "Which books contain shipment lines fulfilled by VOR {v}?",
    "orders_by_part": "Which books contain the SKU {v}?",
}


class Counter:
    def __init__(self, client):
        self._client = client
        self.n = 0

    def __call__(self, sql):
        self.n += 1
        return self._client.sql.execute_query(sql, statement_timeout_s=300)


def session(settings, registry_schema: str):
    domain = DomainSession(_FakeSessionMgr())
    domain.settings["registry"] = {
        "catalog": CATALOG,
        "schema": registry_schema,
        "volume": "OntoBricksRegistry",
    }
    domain.databricks["host"] = settings.databricks_host
    return domain


def params(probe: WarehouseSourceProbe, schema: str):
    rows = probe._execute(
        f"SELECT question_id, value FROM {CATALOG}.{schema}.gold_params"
    )
    return {r["question_id"]: r["value"] for r in rows}


def scenario(args) -> dict:
    settings = get_settings()
    sess = session(settings, args.registry_schema)
    registry = RegistryService.from_context(sess, settings)
    probe_exec = Counter(get_databricks_client(sess, settings))
    probe = WarehouseSourceProbe(probe_exec)
    schema = f"ontobricks_evo_tpch_{args.tier.lower()}"
    doc = tpch_document(CATALOG, schema, args.variant)
    doc["info"]["name"] = f"EvoTpch{args.tier}{args.variant.title()}"
    if args.agent:
        doc["info"]["name"] += "Agent"
        doc["info"]["llm_endpoint"] = args.agent
        doc["info"]["knowledge_pages"] = [{"name": GLOSSARY_PAGE}]
    folder = sanitize_domain_folder(doc["info"]["name"])
    ok, msg = registry.store.write_version(folder, "1", doc)
    if not ok:
        raise RuntimeError(f"Could not seed {folder} v1: {msg}")
    svc = EvolutionService(registry, folder)
    qs = questions(params(probe, schema))
    out = {
        "tier": args.tier,
        "variant": args.variant,
        "folder": folder,
        "target": args.target,
    }
    assistant, suggestion, question = None, None, args.target
    if args.agent:
        host, token = DatabricksHelpers.get_databricks_host_and_token(sess, settings)
        assistant = EvolutionAssistant(
            svc,
            (host, token, args.agent, ""),
            get_databricks_client(sess, settings).knowledge_pages.get_page,
        )
        question = AGENT_QUESTIONS[args.target].format(
            v=params(probe, schema)[args.target]
        )
        t0 = time.time()
        suggestion = assistant.suggest_intent("1", question)
        out["agent_intent"] = {
            "seconds": round(time.time() - t0, 1),
            "question": question,
            "matches_hand_intent": suggestion["intent"]["output_class"]
            == qs[args.target]["output_class"]
            and [
                (f["class"], f["attribute"], f["value"])
                for f in suggestion["intent"]["filters"]
            ]
            == [
                (f["class"], f["attribute"], f["value"])
                for f in qs[args.target]["filters"]
            ],
            "citations": suggestion["citations"],
        }
    run = svc.create_run(
        "1",
        suggestion["intent"] if suggestion else qs[args.target],
        question=question,
        owner="live",
        idempotency_key=uuid.uuid4().hex,
        suggestion=suggestion,
    )
    out["intent_source"] = run["manifest"]["intent_source"]["kind"]
    pipe = EvolutionPipeline(svc, probe)
    t0, q0 = time.time(), probe_exec.n
    run = pipe.assess(run["id"], run["revision"])
    cov = run["coverage"]
    out["coverage"] = {
        "seconds": round(time.time() - t0, 1),
        "queries": probe_exec.n - q0,
        "ready": cov["ready"],
        "decision_hint": cov["decision_hint"],
        "gap": cov.get("gap"),
        "not_resolved": {k: v for k, v in cov["states"].items() if v != "RESOLVED"},
        "join_chosen": {
            k: (cov.get("join") or {}).get("chosen", {}).get(k)
            for k in ("source_column", "target_column", "evidence")
        },
        "join_candidates": len((cov.get("join") or {}).get("candidates") or []),
    }
    if cov["decision_hint"] != "PROPOSE":
        return out
    t0, q0 = time.time(), probe_exec.n
    try:
        if assistant:
            run = assistant.propose(pipe, run["id"], run["revision"])
        else:
            run = pipe.propose(run["id"], run["revision"])
    except OntoBricksError as exc:
        out["proposal"] = {"error": exc.message}
        return out
    val = run["proposal"]["validation"]
    ops = run["proposal"]["alternatives"][0]["operations"]
    out["proposal"] = {
        "seconds": round(time.time() - t0, 1),
        "queries": probe_exec.n - q0,
        "passed": val["passed"],
        "failures": val["failures"],
        "source": run["proposal"]["source"],
        "relationship": ops[0]["target"]["name"],
        "description": ops[0]["params"].get("description"),
        "citations": run["proposal"]["alternatives"][run["proposal"]["selected"]].get(
            "citations"
        ),
        "mapping_sql": next(
            (
                o["params"].get("sql_query")
                for o in ops
                if o["op"] == "set_relationship_mapping"
            ),
            None,
        ),
    }
    if not val["passed"] or args.no_evaluate:
        return out
    builder = CandidateBuilder(settings, sess.settings)
    evaluator = EvaluationService(svc, builder, probe, settings=settings)
    body = {
        "gold_table": f"{CATALOG}.{schema}.gold_answers",
        "target_question_id": args.target,
        "checks": [{"question_id": q, "intent": qs[q]} for q in args.checks],
    }
    t0, q0 = time.time(), probe_exec.n
    run = evaluator.prepare(run["id"], run["revision"], body)
    run = evaluator.execute(run["id"])
    ev = run["evaluation"]
    out["evaluation"] = {
        "seconds": round(time.time() - t0, 1),
        "probe_queries": probe_exec.n - q0,
        "decision": ev.get("decision"),
        "reasons": ev.get("reasons"),
        "error": ev.get("error"),
        "builds": [(b["arm"], b["triple_count"]) for b in ev.get("builds") or []],
        "questions": [
            {
                "id": q["question_id"],
                "outcome": q["outcome"],
                "expected": len(q["expected_ids"] or []),
                "parent": [
                    q["parent"]["status"],
                    len(q["parent"]["ids"]),
                    q["parent"]["truncated"],
                ],
                "candidate": [
                    q["candidate"]["status"],
                    len(q["candidate"]["ids"]),
                    q["candidate"]["truncated"],
                ],
            }
            for q in ev.get("questions") or []
        ],
    }
    if not args.keep_tables:
        out["dropped"] = len(
            builder.drop(sess, (run.get("manifest") or {}).get("builds") or [])
        )
    return out


def scenario_passed(result: dict, *, evaluated: bool) -> bool:
    """True iff the live scenario produced a passing proposal (and PASS evaluation).

    ``EvaluationService._questions`` places the target question first
    (``questions[0]``). When ``result["target"]`` is set, the matching question
    must exist by ``id`` (an unmatched target fails); when omitted, falls back
    to ``questions[0]``.
    """
    proposal = result.get("proposal") or {}
    if not proposal.get("passed"):
        return False
    if not evaluated:
        return True
    ev = result.get("evaluation") or {}
    if ev.get("decision") != "PASS":
        return False
    questions_out = ev.get("questions") or []
    if not questions_out:
        return False
    target_id = result.get("target")
    if target_id:
        target = next((q for q in questions_out if q.get("id") == target_id), None)
        if target is None:
            return False
    else:
        target = questions_out[0]
    checks = [q for q in questions_out if q is not target]
    return target.get("outcome") == "fixed" and all(
        q.get("outcome") == "unchanged" for q in checks
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tier", default="S")
    ap.add_argument("--variant", default="base")
    ap.add_argument("--target", default="orders_by_supplier")
    ap.add_argument("--checks", nargs="*", default=[])
    ap.add_argument("--registry-schema", default="ontobricks_evo_registry")
    ap.add_argument("--no-evaluate", action="store_true")
    ap.add_argument("--keep-tables", action="store_true")
    ap.add_argument(
        "--agent",
        default="",
        help="LLM endpoint: the agent writes the intent (glossary wording) and the proposal",
    )
    args = ap.parse_args()
    result = scenario(args)
    print(json.dumps(result, indent=1, default=str))
    return 0 if scenario_passed(result, evaluated=not args.no_evaluate) else 1


if __name__ == "__main__":
    sys.exit(main())
