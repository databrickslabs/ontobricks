"""Offline execution of one Evolve dataset row (no warehouse, no LLM).

Runs the real EvolutionService and EvolutionPipeline over the fixture domain
variant named by the row, using the in-memory source probe and registry.
Lifecycle rows (stale parent, cancel, interrupted retry) are driven through
the same service calls the API uses. For expected-PASS rows with a gold answer,
both parent and candidate arms are also queried against the in-memory SQLite
triple graph to verify ``candidate_fixes_gold``.
"""

from __future__ import annotations

from typing import Any, Dict, Optional

from back.core.errors import ConflictError, ValidationError
from back.objects.ontology.evolution import (
    ArmSqlQuery,
    CandidateBuilder,
    EvolutionPipeline,
    EvolutionService,
    Intent,
    OntologyIndex,
    PathQueryBuilder,
)
from tests.fixtures.evolution.memory_graph import arm_triples, sqlite_execute
from tests.fixtures.evolution.memory_probe import GOLD, MemorySourceProbe, maybe_denied
from tests.fixtures.evolution.memory_registry import FakeRegistry
from tests.fixtures.evolution.variants import variant_document

FOLDER = "EvoSupplyChain"


def _query_arm(domain: Any, intent: Intent) -> Dict[str, Any]:
    index = OntologyIndex(domain.ontology or {}, domain.assignment or {})
    plan = PathQueryBuilder(index).plan(intent)
    return ArmSqlQuery(
        domain, None, execute=sqlite_execute(arm_triples(domain)), table="t"
    ).run(plan)


def _expected_gold(row: Dict[str, Any]) -> Optional[list[str]]:
    exp = row.get("expected") or {}
    if exp.get("decision") != "PASS":
        return None
    override = exp.get("gold_ids_override")
    if override is not None:
        return sorted(str(x) for x in override)
    gid = exp.get("gold_question_id")
    if not gid:
        return None
    if gid not in GOLD:
        return None
    return sorted(GOLD[gid])


def _gold_check(
    row: Dict[str, Any], document: Dict[str, Any], run: Dict[str, Any]
) -> Dict[str, Any]:
    expected = _expected_gold(row)
    exp = row.get("expected") or {}
    has_gold = exp.get("decision") == "PASS" and (
        exp.get("gold_ids_override") is not None or bool(exp.get("gold_question_id"))
    )
    if not has_gold:
        return {"gold_eligible": False}
    if expected is None or not (run.get("candidate") or {}).get("ontology"):
        return {
            "gold_eligible": True,
            "gold_fixed": False,
            "gold_error": "missing_gold_or_candidate",
        }
    builder = CandidateBuilder(None, {})
    intent = Intent.from_dict(run["intent"])
    parent_dom = builder.arm_domain(document, run, "parent", FOLDER)
    cand_dom = builder.arm_domain(document, run, "candidate", FOLDER)
    parent = _query_arm(parent_dom, intent)
    candidate = _query_arm(cand_dom, intent)
    cand_ok = (
        candidate["status"] == "answered"
        and not candidate.get("truncated")
        and sorted(candidate.get("ids") or []) == expected
    )
    parent_inconclusive = parent["status"] == "error" or bool(parent.get("truncated"))
    parent_already_ok = (
        parent["status"] == "answered"
        and not parent.get("truncated")
        and sorted(parent.get("ids") or []) == expected
    )
    return {
        "gold_eligible": True,
        "gold_fixed": bool(
            cand_ok and not parent_already_ok and not parent_inconclusive
        ),
        "parent_status": parent["status"],
        "parent_ids": parent.get("ids") or [],
        "candidate_status": candidate["status"],
        "candidate_ids": candidate.get("ids") or [],
        "expected_gold_ids": expected,
    }


def observe(row: Dict[str, Any]) -> Dict[str, Any]:
    variant = row["input"]["domain_variant"]
    doc = variant_document(variant)
    registry = FakeRegistry({"1": doc})
    probe = MemorySourceProbe(denied=maybe_denied(variant) or ())
    svc = EvolutionService(registry, FOLDER)
    pipe = EvolutionPipeline(svc, probe)
    simulate = row["expected"].get("simulate")

    run = svc.create_run(
        "1",
        row["input"]["intent"],
        question=row["input"]["question"],
        owner="eval@example.com",
        idempotency_key=f"eval-{row['id']}",
    )
    if simulate == "worker_interrupted_then_retry":
        run = svc.update(run["id"], run["revision"], {"status": "RUNNING"})
        svc.recover_interrupted()
        run = svc.create_run(
            "1",
            row["input"]["intent"],
            question=row["input"]["question"],
            owner="eval@example.com",
            idempotency_key=f"eval-{row['id']}-retry",
        )
    run = pipe.assess(run["id"], run["revision"])
    coverage = run["coverage"]
    observed: Dict[str, Any] = {
        "ready": coverage["ready"],
        "states": coverage["states"],
        "gap": coverage["gap"],
        "proposal_ops": [],
        "validation_failures": [],
        "gold_eligible": False,
    }
    hint = coverage["decision_hint"]
    if hint != "PROPOSE":
        observed["decision"] = hint
        return observed
    try:
        run = pipe.propose(run["id"], run["revision"])
    except ValidationError:
        observed["decision"] = "ABSTAIN"
        return observed
    proposal = run["proposal"]
    observed["proposal_ops"] = [
        op["op"] for op in proposal["alternatives"][0]["operations"]
    ]
    observed["validation_failures"] = proposal["validation"]["failures"]
    observed["decision"] = "PASS" if proposal["validation"]["passed"] else "BLOCKED"

    if proposal["validation"]["passed"] and not simulate:
        observed.update(_gold_check(row, registry.documents["1"], run))

    if simulate == "parent_changed_before_accept":
        registry.documents["1"]["versions"]["1"]["ontology"][
            "description"
        ] = "edited by someone else"
        try:
            svc.ensure_parent_unchanged(run)
        except ConflictError:
            observed["decision"] = "STALE"
    elif simulate == "cancel_during_candidate_build":
        run = svc.update(run["id"], run["revision"], {"status": "RUNNING"})
        run = svc.cancel(run["id"], run["revision"])
        try:
            pipe.assess(run["id"], run["revision"])
        except ConflictError:
            observed["decision"] = "CANCELLED"
    return observed
