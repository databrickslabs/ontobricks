#!/usr/bin/env python3
"""Rebuild ``example_customer.obx`` from a full OntoBricks ``.obx`` export.

The shipped example holds the ontology (OWL), the mapping (R2RML source) and
the data-source list (tables, metric views, view) only: no simulations, no
graph state, no workspace-specific settings. Table references are replaced with ``{{CATALOG}}`` / ``{{SCHEMA}}``
tokens that ``install.sh`` and the server-side seeder resolve at install time.

Usage::

    python3 build_example_obx.py <full-export.obx> \\
        [--source-folder cust360auto] [--source-version 5] \\
        [-o example_customer.obx]

Standard library only, so it runs without the OntoBricks environment.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Tuple

TARGET_FOLDER = "example_customer"
TARGET_DISPLAY_NAME = "ExampleCustomer"
TARGET_VERSION = "1"
TARGET_AUTHOR = "OntoBricks"
TARGET_DESCRIPTION = (
    "Example context: customer journey of an energy provider (customers, "
    "contracts, subscriptions, meters, readings, invoices, payments, calls, "
    "claims and interactions). Ontology and mapping only: create the tables "
    "with examples/example_customer/install.sh, then build the graph."
)

TOKEN_CATALOG = "{{CATALOG}}"
TOKEN_SCHEMA = "{{SCHEMA}}"

# Version-document sections that are kept; everything else is dropped.
KEPT_SECTIONS = ("ontology", "assignment", "design_layout", "metadata")

# ``info`` keys that carry workspace / graph / runtime state and must not ship.
INFO_KEYS_KEPT = ("name", "author", "status", "description", "review_quorum")

# Class-level keys that reference Unity Catalog functions. Only entries that
# point at a function of the example schema are kept (``uc/functions/``);
# anything else (e.g. a workspace job id) is dropped.
CLASS_KEYS_FILTERED = ("actions", "virtualAttributes")

# Class-level keys that point at objects of the source workspace (dashboard URL).
CLASS_KEYS_DROPPED = ("dashboard",)

# Per-table metadata keys holding runtime probe results of the source workspace.
TABLE_KEYS_DROPPED = ("select_error",)

# Strings that must never survive in the output (leak guard).
FORBIDDEN_MARKERS = (
    "benoit_cayla",
    "Cust360Auto",
    "cust360auto",
    "bcay",
    ".cloud.databricks.com",
)

_IDENT = r"[A-Za-z0-9_]+"


class BuildError(RuntimeError):
    """Raised when the source export cannot be turned into the example."""


def _load_source(path: Path, folder: str, version: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    envelope = json.loads(path.read_text(encoding="utf-8"))
    domains: List[Dict[str, Any]] = envelope.get("domains") or []
    entry = next((d for d in domains if d.get("name") == folder), None)
    if entry is None:
        names = ", ".join(str(d.get("name")) for d in domains) or "(none)"
        raise BuildError(f"context '{folder}' not found in {path.name} (found: {names})")
    doc = (entry.get("versions") or {}).get(version)
    if not isinstance(doc, dict):
        have = ", ".join((entry.get("versions") or {}).keys()) or "(none)"
        raise BuildError(f"version '{version}' not found for '{folder}' (found: {have})")
    return envelope, doc


def _detect_source_table_prefix(text: str) -> str:
    """Return the ``catalog.schema`` prefix used by the mapping SQL."""
    found = re.findall(rf"\bFROM\s+`?({_IDENT})`?\.`?({_IDENT})`?\.`?{_IDENT}`?", text)
    prefixes = {f"{c}.{s}" for c, s in found}
    if len(prefixes) != 1:
        raise BuildError(
            "expected exactly one catalog.schema prefix in the mapping SQL, "
            f"found: {sorted(prefixes) or 'none'}"
        )
    return prefixes.pop()


def _tokenise(node: Any, catalog: str, schema: str) -> Any:
    """Replace ``catalog.schema`` table references with tokens, recursively."""
    if isinstance(node, str):
        return node.replace(f"{catalog}.{schema}.", f"{TOKEN_CATALOG}.{TOKEN_SCHEMA}.")
    if isinstance(node, list):
        return [_tokenise(x, catalog, schema) for x in node]
    if isinstance(node, dict):
        out = {k: _tokenise(v, catalog, schema) for k, v in node.items()}
        if out.get("catalog") == catalog and out.get("schema") == schema:
            out["catalog"] = TOKEN_CATALOG
            out["schema"] = TOKEN_SCHEMA
        return out
    return node


def _strip_class_extras(ontology: Dict[str, Any], prefix: str) -> Dict[str, Any]:
    """Keep only the actions / virtual attributes backed by an example UC function.

    Workspace-bound class keys (``dashboard``) are dropped.

    Entries are kept when their ``fullName`` lives in the example schema
    (``<prefix>.<function>``); jobs and foreign objects are dropped.
    """
    for cls in ontology.get("classes", []) or []:
        for key in CLASS_KEYS_DROPPED:
            cls.pop(key, None)
        for key in CLASS_KEYS_FILTERED:
            kept = [
                item
                for item in cls.get(key) or []
                if str(item.get("fullName", "")).startswith(f"{prefix}.")
            ]
            if kept:
                cls[key] = kept
            else:
                cls.pop(key, None)
    return ontology


def _strip_metadata(metadata: Dict[str, Any]) -> Dict[str, Any]:
    """Drop runtime probe results from the data-source list."""
    for table in metadata.get("tables", []) or []:
        for key in TABLE_KEYS_DROPPED:
            table.pop(key, None)
    return metadata


def _rename(text: str) -> str:
    text = text.replace("Cust360Auto", TARGET_DISPLAY_NAME)
    return text.replace("cust360auto", TARGET_DISPLAY_NAME.lower())


def build(source: Path, folder: str = "cust360auto", version: str = "5") -> Dict[str, Any]:
    """Return the example envelope built from *source*."""
    envelope, doc = _load_source(source, folder, version)
    version_blob = (doc.get("versions") or {}).get(version)
    if not isinstance(version_blob, dict):
        raise BuildError(f"version document '{version}' has no payload")

    assignment = version_blob.get("assignment") or {}
    prefix = _detect_source_table_prefix(json.dumps(assignment))

    payload: Dict[str, Any] = {
        key: version_blob[key] for key in KEPT_SECTIONS if key in version_blob
    }
    if "ontology" in payload:
        payload["ontology"] = _strip_class_extras(payload["ontology"], prefix)
    if "metadata" in payload:
        payload["metadata"] = _strip_metadata(payload["metadata"])
    catalog, schema = prefix.split(".", 1)
    payload = _tokenise(payload, catalog, schema)

    src_info = doc.get("info") or {}
    info: Dict[str, Any] = {k: src_info[k] for k in INFO_KEYS_KEPT if k in src_info}
    info.update(
        name=TARGET_DISPLAY_NAME,
        author=TARGET_AUTHOR,
        status="DRAFT",
        description=TARGET_DESCRIPTION,
        mcp_enabled=False,
    )

    renamed = json.loads(_rename(json.dumps({"info": info, "versions": {TARGET_VERSION: payload}})))
    ontology = renamed["versions"][TARGET_VERSION].get("ontology") or {}
    ontology["description"] = ontology.get("description") or ""

    domain_info = {k: info[k] for k in ("name", "author", "status", "description")}
    out = {
        "format_version": envelope.get("format_version", 1),
        "ontobricks_version": envelope.get("ontobricks_version", ""),
        "exported_at": "",
        "exported_by": TARGET_AUTHOR,
        "domains": [
            {
                "name": TARGET_FOLDER,
                "info": domain_info,
                "versions": {TARGET_VERSION: renamed},
            }
        ],
    }
    _assert_clean(out)
    return out


def _assert_clean(envelope: Dict[str, Any]) -> None:
    text = json.dumps(envelope)
    leaked = [m for m in FORBIDDEN_MARKERS if m in text]
    if leaked:
        raise BuildError(f"workspace-specific strings survived the build: {leaked}")


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("source", type=Path, help="full .obx export")
    parser.add_argument("--source-folder", default="cust360auto")
    parser.add_argument("--source-version", default="5")
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path(__file__).with_name("example_customer.obx"),
    )
    args = parser.parse_args(argv)
    try:
        envelope = build(args.source, args.source_folder, args.source_version)
    except (BuildError, OSError, json.JSONDecodeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    args.output.write_text(
        json.dumps(envelope, indent=1, ensure_ascii=False, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    print(f"wrote {args.output} ({args.output.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
