"""Optional SQL warehouse binding (BIND_SQL_WAREHOUSE)."""

from __future__ import annotations

import importlib.util
import os
import re
import string
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
ENSURE = ROOT / "scripts" / "_internal" / "_ensure-instance-target.sh"
GENERATED = ROOT / "resources" / "_generated_instance_target.yml"
TEMPLATES = [ROOT / "app.yaml.template", ROOT / "src" / "mcp-server" / "app.yaml.template"]


@pytest.fixture(scope="module")
def render():
    spec = importlib.util.spec_from_file_location(
        "render_app_yaml", ROOT / "scripts" / "_internal" / "_render-app-yaml.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestGeneratedTarget:
    def teardown_method(self):
        GENERATED.unlink(missing_ok=True)

    @pytest.mark.parametrize("flag,bound", [("true", True), ("", True), ("false", False)])
    def test_binding_follows_flag(self, flag, bound):
        env = {k: v for k, v in os.environ.items() if not k.startswith("PYPI_")}
        result = subprocess.run(
            ["bash", "-c", f"source '{ENSURE}'\nensure_instance_target dev-lakebase-080"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            env={**env, "BIND_SQL_WAREHOUSE": flag},
        )
        assert result.returncode == 0, result.stderr
        apps = yaml.safe_load(GENERATED.read_text())["targets"]["dev-lakebase-080"]["resources"]["apps"]
        for app in apps.values():
            names = [r["name"] for r in app["resources"]]
            assert ("sql-warehouse" in names) is bound
            assert "postgres" in names


class TestStaticBundle:
    def test_warehouse_is_bound_per_target_not_globally(self):
        bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
        for app in bundle["resources"]["apps"].values():
            assert "resources" not in app
        for target in ("dev", "dev-lakebase"):
            for app in bundle["targets"][target]["resources"]["apps"].values():
                assert "sql-warehouse" in [r["name"] for r in app["resources"]]


@pytest.mark.parametrize("template", TEMPLATES, ids=lambda p: p.parent.name)
def test_unbound_render_uses_literal_id(render, template):
    raw = template.read_text()
    text = string.Template(raw).substitute({n: "x" for n in re.findall(r"\$\{(\w+)\}", raw)})
    doc = yaml.safe_load(render._unbind_warehouse(text, "abc123"))
    env = {e["name"]: e for e in doc["env"]}
    assert env["DATABRICKS_SQL_WAREHOUSE_ID"] == {"name": "DATABRICKS_SQL_WAREHOUSE_ID", "value": "abc123"}
    assert all(r.get("name") != "sql-warehouse" for r in doc.get("resources") or [])
