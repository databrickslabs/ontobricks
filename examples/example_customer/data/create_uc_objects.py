#!/usr/bin/env python3
"""Create the Unity Catalog functions, metric views and view of ``example_customer``.

Runs every ``uc/**/*.sql`` file (one ``CREATE OR REPLACE`` statement per file)
against the target ``catalog.schema`` through a SQL warehouse, after the tables
exist (``generate_data.py``):

* ``functions/``      UC functions the ontology references: ``customer_churn_risk``
                      (class action) and ``customer_data_quality_kpis`` (virtual
                      attribute).
* ``metric_views/``   UC metric views: ``call_metrics``, ``invoice_metrics``,
                      ``subscription_metrics``.
* ``views/``          ``vw_customer_360``.

Idempotent (``CREATE OR REPLACE``). A failing object is reported and the others
are still created; the exit code is non-zero if any object failed.

Usage::

    python create_uc_objects.py --catalog main --schema example_customer \\
        --warehouse <id>        # DATABRICKS_HOST / DATABRICKS_TOKEN in the env
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path
from typing import List, Tuple

UC_DIR = Path(__file__).resolve().parent.parent / "uc"
# Execution order: views and metric views read tables only, functions too.
OBJECT_DIRS = ("functions", "metric_views", "views")
TOKEN_CATALOG = "{{CATALOG}}"
TOKEN_SCHEMA = "{{SCHEMA}}"
_IDENTIFIER = re.compile(r"^[A-Za-z0-9_]+$")


def render(sql: str, catalog: str, schema: str) -> str:
    """Replace the catalog / schema tokens; only plain identifiers are accepted."""
    for label, value in (("catalog", catalog), ("schema", schema)):
        if not _IDENTIFIER.match(value or ""):
            raise ValueError(f"--{label} must match [A-Za-z0-9_]+ (got {value!r})")
    return sql.replace(TOKEN_CATALOG, catalog).replace(TOKEN_SCHEMA, schema)


def collect_statements(uc_dir: Path = UC_DIR) -> List[Tuple[str, Path]]:
    """Return ``(object name, file)`` pairs in execution order."""
    found: List[Tuple[str, Path]] = []
    for sub in OBJECT_DIRS:
        for path in sorted((uc_dir / sub).glob("*.sql")):
            found.append((f"{sub}/{path.stem}", path))
    return found


def run(args: argparse.Namespace) -> int:
    host = (args.host or os.environ.get("DATABRICKS_HOST", "")).rstrip("/")
    token = args.token or os.environ.get("DATABRICKS_TOKEN", "")
    warehouse = args.warehouse or os.environ.get("DATABRICKS_SQL_WAREHOUSE_ID", "")
    if not host or not token or not warehouse:
        print(
            "ERROR: needs --host, --token, --warehouse (or DATABRICKS_HOST, "
            "DATABRICKS_TOKEN, DATABRICKS_SQL_WAREHOUSE_ID).",
            file=sys.stderr,
        )
        return 1
    if not host.startswith("https://"):
        host = f"https://{host}"

    statements = [
        (name, render(path.read_text(encoding="utf-8"), args.catalog, args.schema))
        for name, path in collect_statements()
    ]
    if not statements:
        print(f"ERROR: no SQL files found under {UC_DIR}", file=sys.stderr)
        return 1

    from databricks import sql as dbsql

    print(f"Creating UC objects in {args.catalog}.{args.schema} ...")
    failed: List[str] = []
    conn = dbsql.connect(
        server_hostname=host.replace("https://", ""),
        http_path=f"/sql/1.0/warehouses/{warehouse}",
        access_token=token,
    )
    try:
        cursor = conn.cursor()
        try:
            for name, statement in statements:
                try:
                    cursor.execute(statement)
                    print(f"  ✓ {name}")
                except Exception as exc:  # noqa: BLE001 -- report and keep going
                    failed.append(name)
                    first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else exc
                    print(f"  ✗ {name}: {first_line}", file=sys.stderr)
        finally:
            cursor.close()
    finally:
        conn.close()

    if failed:
        print(f"{len(failed)} object(s) failed: {', '.join(failed)}", file=sys.stderr)
        return 1
    print(f"Created {len(statements)} UC object(s).")
    return 0


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--catalog", required=True, help="Unity Catalog catalog name")
    parser.add_argument("--schema", default="example_customer", help="schema (default: example_customer)")
    parser.add_argument("--host", default=None, help="workspace host (or DATABRICKS_HOST)")
    parser.add_argument("--token", default=None, help="access token (or DATABRICKS_TOKEN)")
    parser.add_argument("--warehouse", default=None, help="SQL warehouse id (or DATABRICKS_SQL_WAREHOUSE_ID)")
    try:
        return run(parser.parse_args(argv))
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
