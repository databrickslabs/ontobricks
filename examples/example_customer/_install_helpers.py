#!/usr/bin/env python3
"""Small JSON / template helpers for ``install.sh`` (standard library only).

Keeps the parsing out of bash. Subcommands read from stdin unless noted:

* ``render``       print ``example_customer.obx`` with the catalog / schema
                   tokens replaced (identifiers validated).
* ``context-exists NAME``  exit 0 when the ``/settings/registry/domains``
                   JSON on stdin lists the context, 1 otherwise.
* ``json-get PATH``  print one value of the JSON on stdin (dotted path).
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
OBX_FILE = HERE / "example_customer.obx"
TOKEN_CATALOG = "{{CATALOG}}"
TOKEN_SCHEMA = "{{SCHEMA}}"
_IDENTIFIER = re.compile(r"^[A-Za-z0-9_]+$")


def render(text: str, catalog: str, schema: str) -> str:
    """Replace the tokens; only plain Unity Catalog identifiers are accepted."""
    for label, value in (("catalog", catalog), ("schema", schema)):
        if not _IDENTIFIER.match(value or ""):
            raise ValueError(f"{label} must match [A-Za-z0-9_]+ (got {value!r})")
    return text.replace(TOKEN_CATALOG, catalog).replace(TOKEN_SCHEMA, schema)


def context_exists(payload: dict, name: str) -> bool:
    return any(d.get("name") == name for d in payload.get("domains", []) or [])


def json_get(payload: object, path: str) -> str:
    node = payload
    for part in path.split("."):
        if isinstance(node, dict):
            node = node.get(part)
        else:
            return ""
    return "" if node is None else str(node)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_render = sub.add_parser("render")
    p_render.add_argument("--catalog", required=True)
    p_render.add_argument("--schema", required=True)
    p_exists = sub.add_parser("context-exists")
    p_exists.add_argument("name")
    p_get = sub.add_parser("json-get")
    p_get.add_argument("path")
    args = parser.parse_args(argv)

    try:
        if args.cmd == "render":
            sys.stdout.write(
                render(OBX_FILE.read_text(encoding="utf-8"), args.catalog, args.schema)
            )
            return 0
        payload = json.load(sys.stdin)
        if args.cmd == "context-exists":
            return 0 if context_exists(payload, args.name) else 1
        print(json_get(payload, args.path))
        return 0
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
