"""Offline evaluation harness for agent_business_rules_generator (#395).

Verifies that:
1. Non-compilable SPARQL proposals (e.g. NOW(), computed FILTERs, FILTER inside
   NOT EXISTS) are dropped by ``_drop_uncompilable_sparql_rules`` before reaching
   the user.
2. Valid SPARQL proposals (e.g. fixed-date FILTER) are preserved.

Run:
    uv run --frozen python tests/eval/run_agent_business_rules_generator.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

DATASET_PATH = (
    Path(__file__).resolve().parent
    / "datasets"
    / "agent_business_rules_generator"
    / "regression.jsonl"
)


def main() -> int:
    from agents.agent_business_rules_generator.engine import (
        AgentResult,
        _drop_uncompilable_sparql_rules,
    )

    rows = [
        json.loads(line)
        for line in DATASET_PATH.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    passed = 0
    for row in rows:
        rule = row["input"]["rule"]
        expected = row["expected"]
        res = AgentResult(success=True, sparql_rules=[dict(rule)])
        _drop_uncompilable_sparql_rules(res, lambda _m: None)
        was_dropped = len(res.sparql_rules) == 0
        ok = was_dropped == expected["dropped"]
        status = "PASS" if ok else "FAIL"
        print(f"[{status}] {row['id']}: dropped={was_dropped} expected={expected['dropped']}")
        if ok:
            passed += 1

    score = passed / len(rows) if rows else 1.0
    print(f"\nsparql_compilability_gate: {passed}/{len(rows)} ({score:.2%})")
    return 0 if passed == len(rows) else 1


if __name__ == "__main__":
    sys.exit(main())
