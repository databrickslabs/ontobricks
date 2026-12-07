"""Two-stage single-layer counterfactual attribution router for closed-loop evolution."""

from __future__ import annotations

from typing import Any, Dict, List, Sequence, Tuple

from back.objects.ontology.evolution.closedloop.AttributionDecision import (
    AttributionDecision,
)
from back.objects.ontology.evolution.closedloop.WitnessSpec import WitnessSpec

LAYERS = ("abox", "semantic", "dynamic", "kinetic")


class AttributionRouter:
    """Attribute a failure cluster to at most one ontology layer.

    Two-stage formal rule:
      1. Resolve environment blockers first (``auth_denied``, ``stale_sync``).
      2. Require baseline witness ``baseline_passes == False``.
      3. Stage 1 (cheap structural triage): skip layers whose ``prerequisite_met``
         is False or whose optional ``structural_triage()`` fails without running
         expensive candidate synthesis.
      4. Stage 2 (counterfactual witness): evaluate surviving layers and retain
         those with ``passed is True``. Witness callbacks may downgrade their
         ``grounding_tier`` below ``spec.grounding_tier`` but can never self-promote.
      5. Route ONLY when a unique layer wins — either ``|L(c)| == 1`` or a
         strictly higher ``grounding_tier`` uniquely dominates. Equal-tier ties
         ALWAYS defer (``ambiguous_defer``).
    """

    def route(
        self,
        *,
        baseline_passes: bool,
        auth_ok: bool,
        sync_fresh: bool,
        witnesses: Sequence[WitnessSpec],
    ) -> AttributionDecision:
        if not auth_ok:
            return AttributionDecision(
                status="deferred_auth",
                layer=None,
                reason="principal_lacks_source_or_graph_access",
            )
        if not sync_fresh:
            return AttributionDecision(
                status="deferred_stale_sync",
                layer=None,
                reason="lakebase_sync_generation_behind_delta_manifest",
            )
        if baseline_passes:
            return AttributionDecision(
                status="unresolved",
                layer=None,
                reason="baseline_already_passes_witness",
            )

        qualifying, results = self._evaluate_witnesses(witnesses)
        return self._resolve_layers(qualifying, results)

    @staticmethod
    def _effective_tier(spec: WitnessSpec, outcome: Dict[str, Any]) -> int:
        reported = outcome.get("grounding_tier", spec.grounding_tier)
        try:
            rep_int = int(reported)
        except (TypeError, ValueError):
            rep_int = spec.grounding_tier
        return min(spec.grounding_tier, rep_int)

    @staticmethod
    def _evaluate_witnesses(
        witnesses: Sequence[WitnessSpec],
    ) -> Tuple[List[Tuple[str, WitnessSpec, Dict[str, Any]]], Dict[str, Any]]:
        qualifying: List[Tuple[str, WitnessSpec, Dict[str, Any]]] = []
        results: Dict[str, Any] = {}
        attempts: List[Dict[str, Any]] = []
        for idx, w in enumerate(witnesses):
            if w.layer not in LAYERS:
                continue
            if not w.prerequisite_met:
                entry = {"layer": w.layer, "witness_index": idx, "passed": False, "skipped": "prerequisite_unmet"}
                attempts.append(entry)
                if w.layer not in results:
                    results[w.layer] = entry
                continue
            if w.structural_triage is not None and not w.structural_triage():
                entry = {"layer": w.layer, "witness_index": idx, "passed": False, "skipped": "structural_triage_rejected"}
                attempts.append(entry)
                if w.layer not in results:
                    results[w.layer] = entry
                continue
            outcome = dict(w.evaluate() or {})
            eff_tier = AttributionRouter._effective_tier(w, outcome)
            outcome["effective_grounding_tier"] = eff_tier
            attempts.append({"layer": w.layer, "witness_index": idx, **outcome})
            prev = results.get(w.layer)
            if prev is None or (outcome.get("passed") is True and prev.get("passed") is not True):
                results[w.layer] = outcome
            if outcome.get("passed") is True:
                qualifying.append((w.layer, w, outcome))
        results["_attempts"] = attempts
        return qualifying, results

    def _resolve_layers(
        self,
        qualifying: Sequence[Tuple[str, WitnessSpec, Dict[str, Any]]],
        results: Dict[str, Any],
    ) -> AttributionDecision:
        by_layer: Dict[str, Tuple[WitnessSpec, Dict[str, Any]]] = {}
        for layer, spec, out in qualifying:
            cur = by_layer.get(layer)
            if cur is None or self._rank_key(spec, out) < self._rank_key(cur[0], cur[1]):
                by_layer[layer] = (spec, out)

        layers_found = tuple(sorted(by_layer.keys()))
        if not layers_found:
            return AttributionDecision(
                status="unresolved",
                layer=None,
                qualifying_layers=(),
                reason="no_single_layer_intervention_fixed_witness",
                witness_results=results,
            )
        if len(layers_found) == 1:
            winner = layers_found[0]
            return AttributionDecision(
                status="routed",
                layer=winner,
                qualifying_layers=layers_found,
                winning_patch=by_layer[winner][1].get("patch"),
                reason="unique_single_layer_counterfactual_witness",
                witness_results=results,
            )

        top_tier = max(
            self._effective_tier(spec, out) for spec, out in by_layer.values()
        )
        top_layers = tuple(
            sorted(
                layer
                for layer, (spec, out) in by_layer.items()
                if self._effective_tier(spec, out) == top_tier
            )
        )
        if len(top_layers) > 1:
            return AttributionDecision(
                status="ambiguous_defer",
                layer=None,
                qualifying_layers=layers_found,
                reason="multiple_layers_explain_failure_require_disambiguating_evidence",
                witness_results=results,
            )
        winner = top_layers[0]
        return AttributionDecision(
            status="routed",
            layer=winner,
            qualifying_layers=layers_found,
            winning_patch=by_layer[winner][1].get("patch"),
            reason="dominant_grounding_tier_counterfactual_witness",
            witness_results=results,
        )

    @staticmethod
    def _rank_key(spec: WitnessSpec, outcome: Dict[str, Any]) -> Tuple[int, int, int, str]:
        tier = AttributionRouter._effective_tier(spec, outcome)
        support = int(outcome.get("support", spec.support))
        footprint = int(outcome.get("footprint", spec.footprint))
        patch_id = str((outcome.get("patch") or {}).get("id", ""))
        return (-tier, -support, footprint, patch_id)
