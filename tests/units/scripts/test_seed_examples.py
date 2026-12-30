"""Contracts for the example seeding hooks (deploy script and app startup)."""

from __future__ import annotations

import asyncio
import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

from back.objects.registry.SeedResult import STATUS_CREATED, STATUS_ERROR, SeedResult

ROOT = Path(__file__).resolve().parents[3]
MOD_PATH = ROOT / "scripts" / "_internal" / "_seed-examples.py"


def _load():
    spec = importlib.util.spec_from_file_location("seed_examples_script", MOD_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_script_exits_zero_when_seeding_succeeds(monkeypatch, capsys):
    mod = _load()
    monkeypatch.setattr(mod, "get_settings", lambda: object())
    monkeypatch.setattr(
        mod.ExampleSeeder, "run", staticmethod(lambda s: [SeedResult("example_customer", STATUS_CREATED)])
    )
    assert mod.main([]) == 0
    assert "example_customer: created" in capsys.readouterr().out


def test_script_exits_non_zero_on_error(monkeypatch):
    mod = _load()
    monkeypatch.setattr(mod, "get_settings", lambda: object())
    monkeypatch.setattr(
        mod.ExampleSeeder, "run", staticmethod(lambda s: [SeedResult("", STATUS_ERROR, "boom")])
    )
    assert mod.main([]) == 1


def test_deploy_script_runs_the_seed_step_best_effort():
    text = (ROOT / "scripts" / "deploy.sh").read_text(encoding="utf-8")
    assert "_seed-examples.py" in text
    step = text[text.index("10c. Example contexts") :]
    assert "warn" in step.split("# ── 11.")[0]  # failure is a warning, never die


def test_startup_task_never_raises(monkeypatch):
    from shared.fastapi import main as app_main

    async def boom(*_args, **_kwargs):
        raise RuntimeError("registry down")

    import back.core.helpers as helpers

    monkeypatch.setattr(helpers, "run_blocking", boom)
    logger = MagicMock()
    monkeypatch.setattr(app_main, "logger", logger)
    asyncio.run(app_main._seed_examples(MagicMock()))
    assert "Example seeding task failed" in logger.warning.call_args.args[0]
