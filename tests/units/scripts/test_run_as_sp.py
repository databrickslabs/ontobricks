"""Running both apps as the deploy service principal (APP_RUN_AS_DEPLOY_SP)."""

from __future__ import annotations

import importlib.util
import os
import re
import string
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
ENSURE = ROOT / "scripts" / "_internal" / "_ensure-instance-target.sh"
GENERATED = ROOT / "resources" / "_generated_instance_target.yml"
TEMPLATES = [ROOT / "app.yaml.template", ROOT / "src" / "mcp-server" / "app.yaml.template"]
SP_ID = "11111111-2222-3333-4444-555555555555"


def _bash(script: str, **env: str) -> subprocess.CompletedProcess[str]:
    base = {k: v for k, v in os.environ.items() if not k.startswith(("PYPI_", "APP_RUN_AS_"))}
    return subprocess.run(
        ["bash", "-c", script], cwd=ROOT, capture_output=True, text=True, env={**base, **env}
    )


class TestRunAsSecretBinding:
    def teardown_method(self):
        GENERATED.unlink(missing_ok=True)

    def _secrets(self, **env: str) -> dict[str, list[dict]]:
        result = _bash(f"source '{ENSURE}'\nensure_instance_target dev-lakebase-080", **env)
        assert result.returncode == 0, result.stderr
        apps = yaml.safe_load(GENERATED.read_text())["targets"]["dev-lakebase-080"]["resources"]["apps"]
        return {k: [r["secret"] for r in v["resources"] if "secret" in r] for k, v in apps.items()}

    def test_run_as_binds_secret_to_both_apps(self):
        secrets = self._secrets(
            APP_RUN_AS_DEPLOY_SP="true",
            APP_RUN_AS_SP_SECRET_SCOPE="scope",
            APP_RUN_AS_SP_SECRET_KEY="run-as-sp-secret",
        )
        expected = [{"scope": "scope", "key": "run-as-sp-secret", "permission": "READ"}]
        assert secrets == {"ontobricks_dev_app": expected, "mcp_ontobricks_app": expected}

    def test_disabled_binds_nothing(self):
        secrets = self._secrets(APP_RUN_AS_DEPLOY_SP="false")
        assert all(v == [] for v in secrets.values())


@pytest.mark.parametrize("template", TEMPLATES, ids=lambda p: p.parent.name)
class TestRenderedRunAsEnv:
    @pytest.fixture(scope="class")
    def render(self):
        spec = importlib.util.spec_from_file_location(
            "render_app_yaml", ROOT / "scripts" / "_internal" / "_render-app-yaml.py"
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod

    def _env(self, render, template: Path, client_id: str) -> dict:
        raw = template.read_text()
        values = {n: "x" for n in re.findall(r"\$\{(\w+)\}", raw)} | {"APP_RUN_AS_SP_CLIENT_ID": client_id}
        text, _ = render._strip_empty_optional(string.Template(raw).substitute(values))
        if client_id:
            text = render._use_run_as_sp_secret(text)
        return {e["name"]: e for e in yaml.safe_load(text)["env"]}

    def test_unset_omits_run_as_env(self, render, template):
        env = self._env(render, template, "")
        assert "ONTO_SPN_CLIENT_ID" not in env and "ONTO_SPN_CLIENT_SECRET" not in env

    def test_set_renders_id_literal_and_secret_from_resource(self, render, template):
        env = self._env(render, template, SP_ID)
        assert env["ONTO_SPN_CLIENT_ID"]["value"] == SP_ID
        assert env["ONTO_SPN_CLIENT_SECRET"] == {
            "name": "ONTO_SPN_CLIENT_SECRET",
            "valueFrom": "run-as-sp-secret",
        }


@pytest.mark.parametrize(
    "module,pythonpath",
    [("shared.fastapi.main", "src"), ("server.main", "src/mcp-server")],
)
def test_entry_point_swaps_identity_to_run_as_sp(module, pythonpath):
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT / pythonpath),
        "ONTO_SPN_CLIENT_ID": SP_ID,
        "ONTO_SPN_CLIENT_SECRET": "s3cret",
        "DATABRICKS_CLIENT_ID": "app-sp",
        "DATABRICKS_CLIENT_SECRET": "app-secret",
        "PGUSER": "app-sp",
    }
    probe = (
        f"import os, {module}; "
        "print(os.environ['DATABRICKS_CLIENT_ID'], os.environ['DATABRICKS_CLIENT_SECRET'], os.environ['PGUSER'])"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], cwd=ROOT, capture_output=True, text=True, env=env
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().splitlines()[-1].split() == [SP_ID, "s3cret", SP_ID]
