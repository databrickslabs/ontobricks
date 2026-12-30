"""Tests for :class:`ExampleSeeder` (seeding of ``examples/*/*.obx``)."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from back.objects.registry.ExampleSeeder import (
    STATUS_CREATED,
    STATUS_ERROR,
    STATUS_EXISTS,
    STATUS_SKIPPED,
    ExampleSeeder,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _envelope(name="example_customer", versions=("1",)):
    doc = {
        "info": {"name": "ExampleCustomer", "status": "DRAFT"},
        "versions": {
            v: {"assignment": {"entities": [{"sql_query": "SELECT 1 FROM {{CATALOG}}.{{SCHEMA}}.t"}]}}
            for v in versions
        },
    }
    return {
        "format_version": 1,
        "domains": [{"name": name, "versions": {v: doc for v in versions}}],
    }


def _write(tmp_path: Path, envelope: dict, folder="example_customer") -> Path:
    path = tmp_path / folder
    path.mkdir(parents=True, exist_ok=True)
    (path / f"{folder}.obx").write_text(json.dumps(envelope), encoding="utf-8")
    return tmp_path


def _svc(exists=False, write_ok=True):
    svc = MagicMock()
    svc.domain_exists.return_value = exists
    svc.write_version.return_value = (write_ok, "" if write_ok else "boom")
    svc.cfg = SimpleNamespace(is_configured=True, catalog="regcat")
    svc.is_initialized.return_value = True
    return svc


def _settings(tmp_path, **overrides):
    values = dict(
        example_seed_enabled=True,
        example_catalog="",
        example_schema="example_customer",
        example_load_data=False,
        examples_dir=str(tmp_path),
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def test_seeds_when_missing_and_resolves_tokens(tmp_path):
    svc = _svc()
    results = ExampleSeeder.seed_all(svc, _write(tmp_path, _envelope()), "main", "ex")
    assert [(r.folder, r.status) for r in results] == [("example_customer", STATUS_CREATED)]
    folder, version, doc = svc.write_version.call_args.args
    assert (folder, version) == ("example_customer", "1")
    sql = doc["versions"]["1"]["assignment"]["entities"][0]["sql_query"]
    assert sql == "SELECT 1 FROM main.ex.t"


def test_skips_an_existing_context_without_writing(tmp_path):
    svc = _svc(exists=True)
    results = ExampleSeeder.seed_all(svc, _write(tmp_path, _envelope()), "main", "ex")
    assert [r.status for r in results] == [STATUS_EXISTS]
    svc.write_version.assert_not_called()


def test_missing_examples_folder_is_a_noop(tmp_path):
    assert ExampleSeeder.seed_all(_svc(), tmp_path / "nope", "main", "ex") == []


def test_invalid_obx_returns_an_error_without_raising(tmp_path):
    folder = tmp_path / "bad"
    folder.mkdir()
    (folder / "bad.obx").write_text("{not json", encoding="utf-8")
    results = ExampleSeeder.seed_all(_svc(), tmp_path, "main", "ex")
    assert [r.status for r in results] == [STATUS_ERROR]


def test_unsupported_format_version_is_reported(tmp_path):
    env = _envelope()
    env["format_version"] = 999
    results = ExampleSeeder.seed_all(_svc(), _write(tmp_path, env), "main", "ex")
    assert [r.status for r in results] == [STATUS_ERROR]


def test_unsafe_catalog_is_rejected(tmp_path):
    svc = _svc()
    results = ExampleSeeder.seed_all(svc, _write(tmp_path, _envelope()), "a; DROP", "ex")
    assert [r.status for r in results] == [STATUS_ERROR]
    svc.write_version.assert_not_called()


def test_write_failure_is_reported(tmp_path):
    results = ExampleSeeder.seed_all(_svc(write_ok=False), _write(tmp_path, _envelope()), "main", "ex")
    assert results[0].status == STATUS_ERROR and "boom" in results[0].message


def test_store_exception_is_reported_not_raised(tmp_path):
    svc = _svc()
    svc.domain_exists.side_effect = RuntimeError("db down")
    results = ExampleSeeder.seed_all(svc, _write(tmp_path, _envelope()), "main", "ex")
    assert results[0].status == STATUS_ERROR


def test_entry_without_a_name_is_reported(tmp_path):
    results = ExampleSeeder.seed_all(_svc(), _write(tmp_path, _envelope(name="")), "main", "ex")
    assert results[0].status == STATUS_ERROR


def test_run_is_disabled_by_the_switch(tmp_path):
    results = ExampleSeeder.run(_settings(tmp_path, example_seed_enabled=False))
    assert [r.status for r in results] == [STATUS_SKIPPED]


@pytest.mark.parametrize(
    "configured,initialized,reason",
    [(False, True, "not configured"), (True, False, "not initialized")],
)
def test_run_skips_when_the_registry_is_not_ready(tmp_path, monkeypatch, configured, initialized, reason):
    svc = _svc()
    svc.cfg = SimpleNamespace(is_configured=configured, catalog="regcat")
    svc.is_initialized.return_value = initialized
    monkeypatch.setattr(ExampleSeeder, "_registry_service", staticmethod(lambda s: svc))
    results = ExampleSeeder.run(_settings(tmp_path))
    assert [r.status for r in results] == [STATUS_SKIPPED]
    assert reason in results[0].message
    svc.write_version.assert_not_called()


def test_run_defaults_the_catalog_to_the_registry_catalog(tmp_path, monkeypatch):
    svc = _svc()
    _write(tmp_path, _envelope())
    monkeypatch.setattr(ExampleSeeder, "_registry_service", staticmethod(lambda s: svc))
    results = ExampleSeeder.run(_settings(tmp_path))
    assert [r.status for r in results] == [STATUS_CREATED]
    sql = svc.write_version.call_args.args[2]["versions"]["1"]["assignment"]["entities"][0]["sql_query"]
    assert sql == "SELECT 1 FROM regcat.example_customer.t"


def test_run_honours_the_catalog_override(tmp_path, monkeypatch):
    svc = _svc()
    _write(tmp_path, _envelope())
    monkeypatch.setattr(ExampleSeeder, "_registry_service", staticmethod(lambda s: svc))
    ExampleSeeder.run(_settings(tmp_path, example_catalog="main", example_schema="demo"))
    sql = svc.write_version.call_args.args[2]["versions"]["1"]["assignment"]["entities"][0]["sql_query"]
    assert sql == "SELECT 1 FROM main.demo.t"


def test_run_never_raises_when_the_registry_cannot_be_built(tmp_path, monkeypatch):
    def boom(_settings):
        raise RuntimeError("no lakebase")

    monkeypatch.setattr(ExampleSeeder, "_registry_service", staticmethod(boom))
    results = ExampleSeeder.run(_settings(tmp_path))
    assert [r.status for r in results] == [STATUS_ERROR]


def test_default_examples_dir_points_at_the_repo_examples_folder():
    assert ExampleSeeder.DEFAULT_EXAMPLES_DIR == REPO_ROOT / "examples"
    assert (ExampleSeeder.DEFAULT_EXAMPLES_DIR / "example_customer" / "example_customer.obx").is_file()


def test_shipped_example_seeds_into_a_fresh_registry():
    svc = _svc()
    results = ExampleSeeder.seed_all(svc, ExampleSeeder.DEFAULT_EXAMPLES_DIR, "main", "example_customer")
    assert [(r.folder, r.status) for r in results] == [("example_customer", STATUS_CREATED)]
    doc = svc.write_version.call_args.args[2]
    assert "{{" not in json.dumps(doc)
