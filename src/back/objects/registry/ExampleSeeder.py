"""Seed the example contexts shipped under ``examples/`` into the registry.

Every ``examples/<name>/*.obx`` is a regular OntoBricks export whose table
references use ``{{CATALOG}}`` / ``{{SCHEMA}}`` tokens. :class:`ExampleSeeder`
resolves the tokens and writes the context **only when its folder does not
exist yet**. An existing context is never modified, so a user who edited,
renamed or deleted the example is not overwritten on the next deploy.

The seed is best effort: failures are logged and returned, never raised, so
they cannot stop the app from starting or a deployment from completing. The
graph is not built; only the ontology and the mapping are imported.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List

from back.core.errors import OntoBricksError
from back.core.logging import get_logger
from back.objects.registry import obx_format
from back.objects.registry.RegistryCfg import RegistryCfg
from back.objects.registry.RegistryService import RegistryService
from back.objects.registry.SeedResult import (
    STATUS_CREATED,
    STATUS_ERROR,
    STATUS_EXISTS,
    STATUS_SKIPPED,
    SeedResult,
)
from back.objects.session.DomainSession import sanitize_domain_folder
from shared.config.settings import Settings

logger = get_logger(__name__)

TOKEN_CATALOG = "{{CATALOG}}"
TOKEN_SCHEMA = "{{SCHEMA}}"
_IDENTIFIER = re.compile(r"^[A-Za-z0-9_]+$")

__all__ = [
    "ExampleSeeder",
    "SeedResult",
    "STATUS_CREATED",
    "STATUS_ERROR",
    "STATUS_EXISTS",
    "STATUS_SKIPPED",
]


class ExampleSeeder:
    """Import the bundled example contexts when they are missing."""

    # Repo / app root: src/back/objects/registry/ExampleSeeder.py -> parents[4]
    DEFAULT_EXAMPLES_DIR = Path(__file__).resolve().parents[4] / "examples"

    @staticmethod
    def render_tokens(text: str, catalog: str, schema: str) -> str:
        """Replace the catalog / schema tokens; reject non-identifier values.

        The values end up in the stored mapping SQL, so only plain Unity
        Catalog identifiers are accepted.
        """
        for label, value in (("catalog", catalog), ("schema", schema)):
            if not _IDENTIFIER.match(value or ""):
                raise ValueError(
                    f"Example {label} must match [A-Za-z0-9_]+ (got {value!r})"
                )
        return text.replace(TOKEN_CATALOG, catalog).replace(TOKEN_SCHEMA, schema)

    @staticmethod
    def seed_file(
        path: Path, svc: RegistryService, catalog: str, schema: str
    ) -> List[SeedResult]:
        """Import every context of one ``.obx`` file that is not in the registry."""
        try:
            raw = ExampleSeeder.render_tokens(
                path.read_text(encoding="utf-8"), catalog, schema
            )
            envelope = obx_format.load(json.loads(raw))
        except (OSError, ValueError, OntoBricksError) as exc:
            logger.warning("Example %s ignored: %s", path.name, exc)
            return [SeedResult(path.stem, STATUS_ERROR, str(exc))]
        return [
            ExampleSeeder._seed_domain(entry, svc)
            for entry in envelope.get("domains", [])
        ]

    @staticmethod
    def _seed_domain(entry: Dict[str, Any], svc: RegistryService) -> SeedResult:
        raw_name = (entry.get("name") or "").strip()
        if not raw_name:
            return SeedResult("", STATUS_ERROR, "context entry without a name")
        folder = sanitize_domain_folder(raw_name)
        try:
            if svc.domain_exists(folder):
                return SeedResult(folder, STATUS_EXISTS)
            for version, doc in (entry.get("versions") or {}).items():
                ok, msg = svc.write_version(folder, str(version), doc)
                if not ok:
                    logger.warning(
                        "Example '%s' v%s not written: %s", folder, version, msg
                    )
                    return SeedResult(folder, STATUS_ERROR, f"v{version}: {msg}")
        except Exception as exc:  # noqa: BLE001 -- best effort, never block startup
            logger.warning("Example '%s' not seeded: %s", folder, exc)
            return SeedResult(folder, STATUS_ERROR, str(exc))
        logger.info("Example context '%s' created in the registry", folder)
        return SeedResult(folder, STATUS_CREATED)

    @staticmethod
    def seed_all(
        svc: RegistryService,
        examples_dir: Path,
        catalog: str,
        schema: str,
    ) -> List[SeedResult]:
        """Seed every ``examples/*/*.obx`` file. A missing folder is a no-op."""
        if not examples_dir.is_dir():
            return []
        results: List[SeedResult] = []
        for path in sorted(examples_dir.glob("*/*.obx")):
            results.extend(ExampleSeeder.seed_file(path, svc, catalog, schema))
        return results

    @staticmethod
    def run(settings: Settings) -> List[SeedResult]:
        """Entry point for the startup hook and the deploy script.

        Builds the registry service from environment settings (no session at
        startup), checks that the registry is ready, then seeds. Never raises.
        """
        if not settings.example_seed_enabled:
            return [SeedResult("", STATUS_SKIPPED, "EXAMPLE_SEED_ENABLED is false")]
        try:
            svc = ExampleSeeder._registry_service(settings)
            if not svc.cfg.is_configured:
                return [SeedResult("", STATUS_SKIPPED, "registry not configured")]
            if not svc.is_initialized():
                return [SeedResult("", STATUS_SKIPPED, "registry not initialized")]
            catalog = settings.example_catalog or svc.cfg.catalog
            results = ExampleSeeder.seed_all(
                svc,
                ExampleSeeder.examples_dir(settings),
                catalog,
                settings.example_schema,
            )
        except Exception as exc:  # noqa: BLE001 -- best effort, never block startup
            logger.warning("Example seeding failed: %s", exc)
            return [SeedResult("", STATUS_ERROR, str(exc))]
        return results

    @staticmethod
    def examples_dir(settings: Settings) -> Path:
        override = (settings.examples_dir or "").strip()
        return Path(override) if override else ExampleSeeder.DEFAULT_EXAMPLES_DIR

    @staticmethod
    def _registry_service(settings: Settings) -> RegistryService:
        """Registry service bound to the environment-level registry location."""
        from back.objects.registry.store import RegistryFactory

        cfg = RegistryCfg.from_domain(None, settings)
        return RegistryService(cfg, None, store=RegistryFactory.from_cfg(cfg))
