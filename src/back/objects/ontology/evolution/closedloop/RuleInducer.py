"""Dynamic Horn-rule induction (PCA + cross-cohort + counterfactual gating) and Kinetic precondition mining."""

from __future__ import annotations

import hashlib
import json
import math
import re
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from back.core.errors import ValidationError
from back.core.w3c.shacl import ShapeConditions
from back.core.w3c.shacl.SHACLService import (
    IN_MEMORY_TYPES,
    LENGTH_OPS,
    RANGE_OPS,
    SHACLService,
)
from back.objects.ontology.evolution.closedloop.HornRuleProposal import HornRuleProposal
from back.objects.ontology.evolution.closedloop.InterventionCase import InterventionCase
from back.objects.ontology.evolution.closedloop.LoopEvent import LoopEvent
from back.objects.ontology.evolution.closedloop.PreconditionProposal import (
    PreconditionProposal,
)


def _finite_dec(raw: Any) -> Optional[Decimal]:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        d = Decimal(str(raw).strip())
    except InvalidOperation:
        return None
    return d if d.is_finite() else None


class RuleInducer:
    """Induce Dynamic Horn rules and Kinetic preconditions with anti-proxy & anti-overblock gates."""

    def __init__(
        self,
        *,
        min_support: int = 20,
        min_pca: float = 0.90,
        min_rejections: int = 3,
        min_cf_recall: float = 0.50,
    ) -> None:
        self.min_support = min_support
        self.min_pca = min_pca
        self.min_rejections = min_rejections
        self.min_cf_recall = min_cf_recall

    def score_horn_rule(
        self,
        rule: HornRuleProposal,
        entities: Dict[str, Dict[str, Any]],
        gold_positive: Set[str],
        observed_subjects: Set[str],
        interventions: Sequence[InterventionCase] = (),
        existing_edges: Mapping[str, Set[str]] | None = None,
        cohort_snapshots: Sequence[Tuple[Dict[str, Dict[str, Any]], Set[str], Set[str]]] = (),
        require_full_cf_recall: bool = False,
    ) -> Tuple[HornRuleProposal, bool, List[str]]:
        """Score a candidate Horn rule by PCA, cross-cohort invariance, and counterfactual diffs."""
        rule.validate(existing_edges=existing_edges)
        support, obs_count, pca, coverage = self._pca_metrics(
            rule, entities, gold_positive, observed_subjects
        )
        cf_prec, cf_rec, unexpected, causal_total, tp = self._eval_interventions(
            rule, interventions
        )
        min_cohort_pca, cohort_reasons = self._eval_cohort_invariance(rule, cohort_snapshots)

        scored = HornRuleProposal(
            rule_id=rule.rule_id,
            target_class=rule.target_class,
            head_predicate=rule.head_predicate,
            head_value=rule.head_value,
            body=rule.body,
            support=support,
            observed_predictions=obs_count,
            pca_confidence=pca,
            head_coverage=coverage,
            counterfactual_precision=cf_prec,
            counterfactual_recall=cf_rec,
            unexpected_changes=unexpected,
            min_cohort_pca=min_cohort_pca,
            patch_id=rule.patch_id or self._hash_rule(rule),
        )
        reasons: List[str] = list(cohort_reasons)
        if obs_count == 0:
            reasons.append("undefined_pca_denominator")
        if support < self.min_support:
            reasons.append(f"support_below_min:{support}<{self.min_support}")
        if pca < self.min_pca:
            reasons.append(f"pca_below_min:{pca:.3f}<{self.min_pca:.3f}")
        if interventions:
            if unexpected > 0:
                reasons.append(f"unexpected_counterfactual_changes:{unexpected}")
            if cf_prec < 1.0:
                reasons.append(f"counterfactual_precision_failed:prec={cf_prec:.2f}")
            recall_floor = 1.0 if require_full_cf_recall else self.min_cf_recall
            if causal_total > 0 and (tp == 0 or cf_rec < recall_floor):
                reasons.append(
                    f"counterfactual_recall_below_floor:rec={cf_rec:.2f}<{recall_floor:.2f}"
                )
        return scored, (len(reasons) == 0), reasons

    @staticmethod
    def _pca_metrics(
        rule: HornRuleProposal,
        entities: Dict[str, Dict[str, Any]],
        gold_positive: Set[str],
        observed_subjects: Set[str],
    ) -> Tuple[int, int, float, float]:
        predicted = {eid for eid, facts in entities.items() if rule.matches(facts)}
        p_obs = predicted & observed_subjects
        obs_gold = gold_positive & observed_subjects
        obs_hits = p_obs & obs_gold
        support = len(obs_hits)
        obs_count = len(p_obs)
        pca = (support / obs_count) if obs_count > 0 else 0.0
        coverage = (support / len(obs_gold)) if obs_gold else 0.0
        return support, obs_count, pca, coverage

    def _eval_cohort_invariance(
        self,
        rule: HornRuleProposal,
        snapshots: Sequence[Tuple[Dict[str, Dict[str, Any]], Set[str], Set[str]]],
    ) -> Tuple[float, List[str]]:
        """Oracle-free anti-proxy check: require stable PCA and non-zero hits across shifted cohorts."""
        if not snapshots:
            return 1.0, []
        pcas: List[float] = []
        reasons: List[str] = []
        for idx, (ents, gold, obs) in enumerate(snapshots):
            sup, obs_cnt, pca, cov = self._pca_metrics(rule, ents, gold, obs)
            if not (gold & obs):
                if obs_cnt == 0:
                    pcas.append(1.0)
                else:
                    pcas.append(0.0)
                    reasons.append(f"cohort_false_positives_on_all_negative:cohort_{idx}:{obs_cnt}")
                continue
            pcas.append(pca)
            if obs_cnt == 0 or sup == 0:
                reasons.append(f"cohort_collapse_zero_support:cohort_{idx}")
            elif pca < self.min_pca:
                reasons.append(
                    f"cohort_invariance_failed:cohort_{idx}:pca={pca:.3f}<{self.min_pca:.3f}"
                )
            elif cov < self.min_cf_recall:
                reasons.append(
                    f"cohort_coverage_collapse:cohort_{idx}:cov={cov:.3f}<{self.min_cf_recall:.3f}"
                )
        return min(pcas), reasons

    @staticmethod
    def _eval_interventions(
        rule: HornRuleProposal, interventions: Sequence[InterventionCase]
    ) -> Tuple[float, float, int, int, int]:
        if not interventions:
            return 1.0, 1.0, 0, 0, 0
        seen: Set[str] = set()
        tp = fp = fn = unexpected = causal_total = 0
        for case in interventions:
            key = json.dumps(
                [case.before_facts, case.after_facts, case.expected_delta],
                sort_keys=True,
                default=str,
            )
            if key in seen:
                continue
            seen.add(key)
            before = rule.matches(case.before_facts)
            after = rule.matches(case.after_facts)
            obs = "add" if (not before and after) else ("remove" if (before and not after) else "unchanged")

            if case.expected_delta == "unchanged":
                if obs != "unchanged":
                    unexpected += 1
                    fp += 1
            else:
                causal_total += 1
                if obs == case.expected_delta:
                    tp += 1
                else:
                    fn += 1
                    if obs != "unchanged":
                        fp += 1
        prec = tp / (tp + fp) if (tp + fp) > 0 else (0.0 if fp > 0 else 1.0)
        rec = tp / (tp + fn) if (tp + fn) > 0 else 1.0
        return prec, rec, unexpected, causal_total, tp

    def materialize_with_provenance(
        self,
        rule: HornRuleProposal,
        entities: Dict[str, Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Recompute inferred triples cleanly from assertions, stamped with rule provenance."""
        out: List[Dict[str, Any]] = []
        for eid, facts in sorted(entities.items()):
            if facts.get("_derived_by_rule") == rule.rule_id:
                continue
            if rule.matches(facts):
                out.append(
                    {
                        "subject": eid,
                        "predicate": rule.head_predicate,
                        "object": rule.head_value,
                        "origin": "reasoning",
                        "rule_id": rule.rule_id,
                        "patch_id": rule.patch_id,
                    }
                )
        return out

    def materialize_document_rules(
        self,
        ontology: Mapping[str, Any],
        entities: Dict[str, Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Consume persisted ``ontology['horn_rules']``, validate batch acyclicity, and materialize triples."""
        raw_rules = ontology.get("horn_rules") or []
        if not raw_rules:
            return []
        rules = [HornRuleProposal.from_dict(r) for r in raw_rules]
        HornRuleProposal.validate_batch(rules)
        out: List[Dict[str, Any]] = []
        for rule in rules:
            out.extend(self.materialize_with_provenance(rule, entities))
        return out

    def mine_precondition_tightening(
        self,
        *,
        action_name: str,
        events: Sequence[LoopEvent],
        candidate_spec: Dict[str, Any],
        legal_near_neighbors: Sequence[List[Dict[str, str]]],
        rejected_entity_triples: Sequence[List[Dict[str, str]]] = (),
        scope_conditions: Sequence[Dict[str, Any]] = (),
    ) -> Tuple[Optional[PreconditionProposal], List[str]]:
        """Mine a scoped SHACL precondition strictly from confirmed policy rejections."""
        confirmed = [
            ev
            for ev in events
            if ev.kind == "ActionOutcome"
            and ev.capability == action_name
            and ev.disposition == "policy_rejection"
            and ev.policy_owner_confirmed is True
        ]
        distinct_entities = {ev.entity_id for ev in confirmed if ev.entity_id}
        reasons: List[str] = []
        if len(distinct_entities) < self.min_rejections:
            return None, [f"insufficient_confirmed_rejections:{len(distinct_entities)}<{self.min_rejections}"]

        self._validate_candidate_spec(candidate_spec)
        conditions = list(candidate_spec.get("conditions") or []) + list(scope_conditions)
        if conditions:
            cond_err = ShapeConditions.validate(
                conditions, "and", "conformance", candidate_spec.get("target_class_uri", "")
            )
            if cond_err:
                raise ValidationError(f"Invalid precondition scope conditions: {cond_err}")

        scopes = sorted({ev.policy_scope for ev in confirmed if ev.policy_scope})
        scope = scopes[0] if len(scopes) == 1 else ("scoped_multi" if scopes else "global")
        if scope not in ("", "global") and not conditions:
            reasons.append(f"missing_executable_scope_conditions:{scope}")

        prop_id = (
            f"pre_{action_name}_"
            f"{hashlib.sha256(json.dumps(candidate_spec, sort_keys=True).encode()).hexdigest()[:10]}"
        )
        proposal = PreconditionProposal(
            proposal_id=prop_id,
            action_name=action_name,
            scope=scope,
            target_class=candidate_spec["target_class"],
            target_class_uri=candidate_spec["target_class_uri"],
            property_path=candidate_spec["property_path"],
            property_uri=candidate_spec["property_uri"],
            shacl_type=candidate_spec["shacl_type"],
            parameters=dict(candidate_spec.get("parameters") or {}),
            conditions=conditions,
            rejection_count=len(distinct_entities),
            evidence_ids=tuple(sorted(ev.event_id for ev in confirmed)),
        )

        primary_shape = proposal.to_shacl_shape()
        guard_shapes = proposal.to_guard_shapes()
        matched_rej_subjects = {
            t.get("subject", "")
            for rt in rejected_entity_triples
            for t in rt
            if t.get("subject", "") in distinct_entities
        }
        rejected_blocked = sum(1 for rt in rejected_entity_triples if self._shapes_block(guard_shapes, rt))
        primary_blocked = sum(1 for rt in rejected_entity_triples if self._shapes_block((primary_shape,), rt))
        false_denials = sum(1 for nt in legal_near_neighbors if self._shapes_block(guard_shapes, nt))

        checked = PreconditionProposal(
            **{
                **proposal.__dict__,
                "rejected_blocked_count": rejected_blocked,
                "rejected_total_count": len(rejected_entity_triples),
                "legal_pass_count": len(legal_near_neighbors) - false_denials,
                "legal_false_denials": false_denials,
            }
        )
        if len(matched_rej_subjects) < self.min_rejections:
            reasons.append(
                f"unmatched_rejected_entities:{len(matched_rej_subjects)}<{self.min_rejections}"
            )
        if not rejected_entity_triples or len(rejected_entity_triples) < self.min_rejections:
            reasons.append(f"missing_rejected_entity_triples:{len(rejected_entity_triples)}<{self.min_rejections}")
        elif rejected_blocked < len(rejected_entity_triples):
            reasons.append(f"rejected_entities_not_blocked:{rejected_blocked}/{len(rejected_entity_triples)}")
        elif primary_blocked == 0:
            reasons.append("primary_bound_vacuous_on_rejected_entities")
        if not legal_near_neighbors:
            reasons.append("missing_matched_legal_near_neighbors")
        if false_denials > 0:
            reasons.append(f"false_denials_on_legal_neighbors:{false_denials}")
        return checked, reasons

    @staticmethod
    def _validate_candidate_spec(spec: Dict[str, Any]) -> None:
        stype = str(spec.get("shacl_type") or "")
        params = spec.get("parameters")
        if stype not in IN_MEMORY_TYPES or not isinstance(params, dict) or not params:
            raise ValidationError(f"Invalid precondition candidate shacl_type/parameters: {stype!r}")
        if stype == "sh:pattern":
            pat = params.get("sh:pattern")
            if not isinstance(pat, str) or not pat:
                raise ValidationError("sh:pattern precondition requires non-empty regex")
            try:
                re.compile(pat)
            except re.error as exc:
                raise ValidationError(f"Invalid precondition regex: {exc}") from exc
        if stype in RANGE_OPS or any(k in params for k in RANGE_OPS):
            rkeys = [k for k in RANGE_OPS if k in params]
            if not rkeys or any(_finite_dec(params[k]) is None for k in rkeys):
                raise ValidationError("Range precondition requires finite numeric bound")
        if stype in LENGTH_OPS or any(k in params for k in LENGTH_OPS):
            lkeys = [k for k in LENGTH_OPS if k in params]
            if not lkeys or any(isinstance(params[k], bool) or not isinstance(params[k], int) or params[k] < 0 for k in lkeys):
                raise ValidationError("Length precondition requires non-negative integer bound")

    def induce_with_cegar(
        self,
        *,
        propose_fn: Callable[[int, List[Dict[str, Any]]], Sequence[HornRuleProposal]],
        entities: Dict[str, Dict[str, Any]],
        gold_positive: Set[str],
        observed_subjects: Set[str],
        cohort_snapshots: Sequence[Tuple[Dict[str, Dict[str, Any]], Set[str], Set[str]]] = (),
        interventions: Sequence[InterventionCase] = (),
        existing_edges: Mapping[str, Set[str]] | None = None,
        max_rounds: int = 2,
        target_coverage: float = 0.99,
    ) -> Dict[str, Any]:
        """Run Counterexample-Guided Refinement (CEGAR) over cross-cohort / intervention gates."""
        admitted: List[HornRuleProposal] = []
        rejected_history: List[Dict[str, Any]] = []
        rounds_run = 0

        for r_idx in range(max_rounds):
            rounds_run = r_idx + 1
            candidates = list(propose_fn(r_idx, list(rejected_history)))
            for prop in candidates:
                scored, ok, reasons = self.score_horn_rule(
                    prop,
                    entities,
                    gold_positive,
                    observed_subjects,
                    interventions=interventions,
                    existing_edges=existing_edges,
                    cohort_snapshots=cohort_snapshots,
                )
                if ok:
                    admitted.append(scored)
                else:
                    rejected_history.append(
                        self._rejection_telemetry(scored, reasons, cohort_snapshots)
                    )
            if admitted and max(r.head_coverage for r in admitted) >= target_coverage:
                break

        ranked, pruned_dominated = self._rank_and_dedupe_rules(
            admitted, entities, gold_positive
        )
        if len(ranked) > 1:
            HornRuleProposal.validate_batch(ranked, existing_edges=existing_edges)
        return {
            "rounds_run": rounds_run,
            "best_rule": ranked[0] if ranked else None,
            "admitted": ranked,
            "pruned_dominated": pruned_dominated,
            "rejected": rejected_history,
        }

    @staticmethod
    def _rule_sig(rule: HornRuleProposal) -> Tuple[Any, ...]:
        body_sig = tuple(sorted((a.predicate, a.op, a.canonical_value_key()) for a in rule.body))
        return (rule.target_class, rule.head_predicate, rule.head_value, body_sig)

    @staticmethod
    def _rank_and_dedupe_rules(
        rules: Sequence[HornRuleProposal],
        entities: Dict[str, Dict[str, Any]],
        gold_positive: Set[str],
    ) -> Tuple[List[HornRuleProposal], List[HornRuleProposal]]:
        """Dedupe by canonical semantic signature, rank, and prune Pareto-dominated rules."""
        if not rules:
            return [], []

        by_sig: Dict[Tuple[Any, ...], HornRuleProposal] = {}
        for r in rules:
            sig = RuleInducer._rule_sig(r)
            cur = by_sig.get(sig)
            if cur is None or RuleInducer._rule_rank_key(r) < RuleInducer._rule_rank_key(cur):
                by_sig[sig] = r

        ordered = sorted(by_sig.values(), key=RuleInducer._rule_rank_key)
        covered_map: Dict[Tuple[Any, ...], Set[str]] = {
            RuleInducer._rule_sig(r): {
                eid for eid in gold_positive if eid in entities and r.matches(entities[eid])
            }
            for r in ordered
        }

        kept: List[HornRuleProposal] = []
        pruned: List[HornRuleProposal] = []
        for cand in ordered:
            c_sig = RuleInducer._rule_sig(cand)
            c_cov = covered_map[c_sig]
            dominated = any(
                dom.target_class == cand.target_class
                and dom.head_predicate == cand.head_predicate
                and dom.head_value == cand.head_value
                and c_cov.issubset(covered_map[RuleInducer._rule_sig(dom)])
                and (
                    len(covered_map[RuleInducer._rule_sig(dom)]) > len(c_cov)
                    or len(dom.body) < len(cand.body)
                )
                and dom.min_cohort_pca >= cand.min_cohort_pca
                and dom.pca_confidence >= cand.pca_confidence
                for dom in kept
            )
            if dominated:
                pruned.append(cand)
            else:
                kept.append(cand)
        return kept, pruned

    @staticmethod
    def _rule_rank_key(rule: HornRuleProposal) -> Tuple[float, float, float, int, str]:
        return (
            -round(rule.head_coverage, 6),
            -round(rule.min_cohort_pca, 6),
            -round(rule.pca_confidence, 6),
            len(rule.body),
            rule.rule_id,
        )

    @staticmethod
    def _rejection_telemetry(
        rule: HornRuleProposal,
        reasons: Sequence[str],
        cohort_snapshots: Sequence[Tuple[Dict[str, Dict[str, Any]], Set[str], Set[str]]],
    ) -> Dict[str, Any]:
        counterexamples: List[Dict[str, Any]] = []
        if cohort_snapshots:
            ents, gold, _ = cohort_snapshots[0]
            for eid in sorted(ents):
                pred = rule.matches(ents[eid])
                actual = eid in gold
                if pred != actual:
                    counterexamples.append(
                        {
                            "entity_id": eid,
                            "facts": ents[eid],
                            "rule_predicted": pred,
                            "actual_positive": actual,
                        }
                    )
                if len(counterexamples) >= 4:
                    break
        return {
            "rule_id": rule.rule_id,
            "body": [{"predicate": a.predicate, "op": a.op, "value": a.value} for a in rule.body],
            "discovery_pca": round(rule.pca_confidence, 4),
            "shifted_min_pca": round(rule.min_cohort_pca, 4),
            "reasons": list(reasons),
            "counterexamples": counterexamples,
        }

    @staticmethod
    def find_boundary_gap(
        property_uri: str,
        rejected_triples: Sequence[List[Dict[str, str]]],
        legal_triples: Sequence[List[Dict[str, str]]],
        *,
        relative_gap_threshold: float = 0.25,
    ) -> Optional[Dict[str, float]]:
        """Detect wide scale-invariant ambiguity gap between finite max legal & min rejected values."""
        def _vals(groups: Sequence[List[Dict[str, str]]]) -> List[float]:
            out: List[float] = []
            for triples in groups:
                for t in triples:
                    if t.get("predicate") == property_uri:
                        try:
                            v = float(t.get("object", ""))
                        except (TypeError, ValueError):
                            continue
                        if math.isfinite(v):
                            out.append(v)
            return out

        rej_vals = _vals(rejected_triples)
        leg_vals = _vals(legal_triples)
        if not rej_vals or not leg_vals:
            return None
        max_leg = max(leg_vals)
        min_rej = min(rej_vals)
        if min_rej <= max_leg:
            return None
        gap = min_rej - max_leg
        scale = max(abs(max_leg), abs(min_rej), 1e-9)
        ratio = gap / scale
        if ratio < relative_gap_threshold:
            return None
        return {
            "max_legal": max_leg,
            "min_rejected": min_rej,
            "midpoint": (max_leg + min_rej) / 2.0,
            "gap_ratio": round(ratio, 4),
        }

    @staticmethod
    def _shapes_block(
        shapes: Sequence[Dict[str, Any]], triples: List[Dict[str, str]]
    ) -> bool:
        return any(bool(SHACLService.evaluate_shape_in_memory(sh, triples)) for sh in shapes)

    @staticmethod
    def _hash_rule(rule: HornRuleProposal) -> str:
        raw = json.dumps(
            {
                "rule_id": rule.rule_id,
                "head": [rule.head_predicate, rule.head_value],
                "body": [(a.predicate, a.op, a.canonical_value_key()) for a in rule.body],
            },
            sort_keys=True,
            default=str,
        ).encode("utf-8")
        return f"patch_{hashlib.sha256(raw).hexdigest()[:12]}"
