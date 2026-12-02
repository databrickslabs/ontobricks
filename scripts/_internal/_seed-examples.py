#!/usr/bin/env python3
"""Deploy-time seeding of the example contexts (``examples/*/*.obx``).

Used by ``scripts/deploy.sh`` right after the registry schema is initialised.
Thin wrapper around :class:`back.objects.registry.ExampleSeeder.ExampleSeeder`,
the same code the app runs at startup. Best effort: always exits 0 unless the
seeder itself reports an error, and the deploy script treats a failure as a
warning only (the app retries at its next start).

Run with ``PYTHONPATH=src``; reads the registry location from the environment
(``REGISTRY_CATALOG``, ``REGISTRY_SCHEMA``, ``LAKEBASE_*``, ``PG*``) exactly
like ``_init-lakebase-registry.py``.
"""

from __future__ import annotations

import sys
from typing import Optional

from back.objects.registry.ExampleSeeder import STATUS_ERROR, ExampleSeeder
from shared.config.settings import get_settings


def main(argv: Optional[list[str]] = None) -> int:
    del argv
    results = ExampleSeeder.run(get_settings())
    for result in results:
        label = result.folder or "examples"
        suffix = f" ({result.message})" if result.message else ""
        print(f"{label}: {result.status}{suffix}")
    if not results:
        print("examples: nothing to seed")
    return 1 if any(r.status == STATUS_ERROR for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
