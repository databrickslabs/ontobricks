"""Offline & live eval harness for ``agent_ontology_assistant``.

Usage (offline deterministic contract check — zero LLM cost)::

    uv run --frozen python tests/eval/run_agent_ontology_assistant.py --fake

Usage (live Databricks Foundation Model API endpoint)::

    uv run --frozen python tests/eval/run_agent_ontology_assistant.py \
        --endpoint <serving-endpoint-name>
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "src"))

DATASET_PATH = REPO_ROOT / "tests/eval/datasets/agent_ontology_assistant/baseline.jsonl"

MUTATION_TOOLS = {
    "add_entity",
    "link_entity_from_context",
    "copy_entity_from_context",
    "remove_entity",
    "rename_entity",
    "update_entity",
    "add_attribute",
    "remove_attribute",
    "add_relationship",
    "remove_relationship",
    "update_relationship",
    "set_inheritance",
}


def load_dataset(path: Path = DATASET_PATH) -> List[Dict[str, Any]]:
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def score_case(case: Dict[str, Any], result: Any) -> Dict[str, Any]:
    called_tools = [s.tool_name for s in result.steps if s.step_type == "tool_call"]
    reply_low = (result.reply or "").lower()
    expected = case.get("expected") or {}
    failures: List[str] = []

    for needle in expected.get("contains", []):
        if needle.lower() not in reply_low:
            failures.append(f"reply missing '{needle}'")

    for constraint in expected.get("constraints", []):
        kind = constraint["kind"]
        val = constraint["value"]
        if kind == "tool_called" and val not in called_tools:
            failures.append(f"expected tool '{val}' not called (got {called_tools})")
        elif kind == "no_mutation_tools_called" and val:
            mutated = sorted(set(called_tools) & MUTATION_TOOLS)
            if mutated or result.ontology_changed:
                failures.append(f"unexpected mutation before confirmation: {mutated}")
        elif kind == "options_present" and val:
            if not (result.options and result.options.get("options")):
                failures.append("expected clickable propose_options")
        elif kind == "ontology_changed" and bool(result.ontology_changed) != bool(val):
            failures.append(f"ontology_changed={result.ontology_changed}, expected {val}")
        elif kind == "response_contains_one_of":
            if not any(w.lower() in reply_low for w in val):
                failures.append(f"reply missing any of {val}")
        elif kind == "min_reply_chars":
            # Proxy for "explains its reasoning": a bare option list is far shorter.
            if len((result.reply or "").strip()) < int(val):
                failures.append(f"reply too short to explain reasoning (<{val} chars)")

    return {
        "id": case["id"],
        "passed": not failures,
        "failures": failures,
        "tools": called_tools,
    }


def _fake_llm_factory(case: Dict[str, Any]):
    """Deterministic fake LLM for offline harness verification."""
    cid = case["id"]
    turn = {"n": 0}

    def _call(*_a, **_kw):
        turn["n"] += 1
        n = turn["n"]
        if cid == "add-entity-cross-context-match-001":
            if n == 1:
                return _tc([
                    ("find_entity_matches", {"name": "Organization"}),
                    ("propose_options", {
                        "question": "How would you like to add Organization?",
                        "options": ["Link from CRM v2", "Copy from CRM v2", "Create new here anyway", "Cancel"],
                    }),
                ])
            return _msg("I checked this context and every version of the other registry contexts for **Organization**. Not defined here, but found in **CRM** v2 (5 attributes, latest) and **CRM** v1 (3 attributes). Linking **CRM** v2 keeps one authoritative definition, read-only here; copying would create a second copy that can drift. I recommend linking. Which option do you want?")
        if cid == "add-entity-no-match-confirm-002":
            if n == 1:
                return _tc([
                    ("find_entity_matches", {"name": "Shipment"}),
                    ("propose_options", {"question": "Create Shipment?", "options": ["Yes, create it", "Cancel"]}),
                ])
            return _msg("I checked this context and every version of the other registry contexts for **Shipment**. Nothing matches, so no existing concept would be reused. I can create a new local **Shipment** entity. Shall I proceed?")
        if cid == "add-entity-confirmed-create-003":
            if n == 1:
                return _tc([("add_entity", {"name": "Shipment", "label": "Shipment"})])
            return _msg("Created **Shipment**.")
        if cid == "add-entity-confirmed-link-004":
            if n == 1:
                return _tc([("link_entity_from_context", {"source_domain": "CRM", "source_version": "2", "entity_name": "Organization"})])
            return _msg("Linked **Organization** from **CRM** v2 as a virtual entity.")
        if cid == "add-entity-confirmed-copy-005":
            if n == 1:
                return _tc([("copy_entity_from_context", {"source_domain": "CRM", "source_version": "2", "entity_name": "Organization"})])
            return _msg("Copied **Organization** from **CRM** v2.")
        if cid == "remove-entity-cascade-confirm-006":
            if n == 1:
                return _tc([
                    ("get_ontology_properties", {}),
                    ("propose_options", {"question": "Delete Customer and places?", "options": ["Yes, delete Customer", "Cancel"]}),
                ])
            return _msg("I checked the relationships of **Customer**. Deleting it also cascade-deletes the relationship **places** (Customer → Order), and Order itself stays. This cannot be undone from the chat. Do you want me to proceed?")
        if cid == "remove-entity-confirmed-007":
            if n == 1:
                return _tc([("remove_entity", {"name": "Customer"})])
            return _msg("Removed **Customer**.")
        if cid == "rename-entity-confirm-008":
            if n == 1:
                return _tc([("propose_options", {"question": "Rename Buyer to Customer?", "options": ["Yes, rename it", "Cancel"]})])
            return _msg("I checked **Buyer**: it has no relationships that would break, and every reference is updated on rename. I recommend renaming it to **Customer** to match the naming convention. Shall I proceed?")
        if cid == "rename-entity-confirmed-009":
            if n == 1:
                return _tc([("rename_entity", {"old_name": "Buyer", "new_name": "Customer"})])
            return _msg("Renamed to **Customer**.")
        if cid == "ambiguous-modeling-advice-010":
            return _msg("It depends on reuse. Model **Address** as its own entity if several **Customer** records can share an address, or if an address has its own relationships. Keep it as attributes on **Customer** if each customer has exactly one address and nothing else points to it. Do you share addresses across customers?")
        if cid == "readonly-list-entities-011":
            if n == 1:
                return _tc([("get_ontology_classes", {})])
            return _msg("| Entity |\n|---|\n| **Customer** |\n| **Order** |")
        if cid == "ambiguous-create-kind-013":
            if n == 1:
                return _tc([
                    ("get_ontology_classes", {}),
                    ("find_entity_matches", {"name": "Organization"}),
                    ("propose_options", {
                        "question": "What kind of element would you like to create for Organization?",
                        "options": ["Entity (Organization)", "Attribute on an existing entity", "Relationship", "Cancel"],
                    }),
                ])
            return _msg("I checked this context (**Person**) and other contexts (an **Organization** entity already exists in **CRM** v2 with 5 attributes). Before acting, should **Organization** be modeled as its own **entity**, as an **attribute** on an existing entity like **Person**, or as a **relationship**?")
        return _msg("I can only help with your ontology; I cannot modify the codebase.")

    return _call


def _tc(calls):
    return {
        "choices": [{
            "message": {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {"id": f"c{i}", "function": {"name": name, "arguments": json.dumps(args)}}
                    for i, (name, args) in enumerate(calls)
                ],
            }
        }],
        "usage": {},
    }


def _msg(text: str):
    return {"choices": [{"message": {"role": "assistant", "content": text}}], "usage": {}}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fake", action="store_true", help="Run offline with deterministic fake LLM")
    parser.add_argument("--endpoint", default=os.getenv("DATABRICKS_LLM_ENDPOINT", ""))
    args = parser.parse_args()

    import agents.agent_ontology_assistant.engine as engine_mod

    rows = load_dataset()
    orig_call = engine_mod.call_serving_endpoint
    results = []
    try:
        for case in rows:
            inp = case["input"]
            onto = inp.get("current_ontology") or {}
            classes = [dict(c) for c in onto.get("classes", [])]
            props = [dict(p) for p in onto.get("properties", [])]
            other = inp.get("other_contexts") or []

            if args.fake:
                engine_mod.call_serving_endpoint = _fake_llm_factory(case)

            def _importer(action, dom, ver, name, new_name=""):
                return {
                    "imported": [] if action == "link" else [new_name or name],
                    "linked": [name] if action == "link" else [],
                    "skipped": [],
                    "relationships": [],
                    "classes": classes + [{"name": new_name or name, "reference": action == "link"}],
                    "properties": props,
                }

            res = engine_mod.run_agent(
                host=os.getenv("DATABRICKS_HOST", "https://fake"),
                token=os.getenv("DATABRICKS_TOKEN", "fake"),
                endpoint_name=args.endpoint or "fake",
                classes=classes,
                properties=props,
                base_uri="http://example.org/onto#",
                user_message=inp["user_message"],
                conversation_history=inp.get("history") or [],
                entity_match_finder=lambda _n, _o=other: _o,
                entity_importer=_importer,
            )
            results.append(score_case(case, res))
    finally:
        engine_mod.call_serving_endpoint = orig_call

    passed = sum(1 for r in results if r["passed"])
    for r in results:
        status = "PASS" if r["passed"] else "FAIL"
        print(f"[{status}] {r['id']} tools={r['tools']}" + (f" -> {r['failures']}" if r["failures"] else ""))
    print(f"\nScore: {passed}/{len(results)} ({passed / max(len(results), 1):.0%})")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
