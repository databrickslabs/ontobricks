"""Private Python package repository support in the deploy scripts."""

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
CONFIG = ROOT / "scripts" / "deploy.config.sh"
ENSURE = ROOT / "scripts" / "_internal" / "_ensure-instance-target.sh"
GENERATED = ROOT / "resources" / "_generated_instance_target.yml"
TEMPLATES = [ROOT / "app.yaml.template", ROOT / "src" / "mcp-server" / "app.yaml.template"]
PYPI_VARS = (
    "PYPI_REPOSITORY_URL",
    "PYPI_REPOSITORY_AUTH",
    "PYPI_REPOSITORY_SECRET_SCOPE",
    "APP_PYPI_INDEX_URL",
)


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _bash(script: str, **env: str) -> subprocess.CompletedProcess[str]:
    base = {k: v for k, v in os.environ.items() if k not in PYPI_VARS}
    return subprocess.run(
        ["bash", "-c", script], cwd=ROOT, capture_output=True, text=True, env={**base, **env}
    )


class TestIndexUrlDerivation:
    @pytest.mark.parametrize(
        "repo,expected",
        [
            ("", ""),
            ("https://repo.example.com/api/pypi/remote", "https://repo.example.com/api/pypi/remote/simple"),
            ("https://repo.example.com/api/pypi/remote/", "https://repo.example.com/api/pypi/remote/simple"),
            ("https://repo.example.com/api/pypi/remote/simple", "https://repo.example.com/api/pypi/remote/simple"),
        ],
    )
    def test_simple_suffix_is_appended_once(self, repo, expected):
        result = _bash(
            f"source '{CONFIG}'\nprintf '%s' \"$APP_PYPI_INDEX_URL\"", PYPI_REPOSITORY_URL=repo
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout == expected


class TestInstanceTargetSecretBinding:
    def teardown_method(self):
        GENERATED.unlink(missing_ok=True)

    def _secrets(self, **env: str) -> dict[str, list[dict]]:
        result = _bash(f"source '{ENSURE}'\nensure_instance_target dev-lakebase-080", **env)
        assert result.returncode == 0, result.stderr
        apps = yaml.safe_load(GENERATED.read_text())["targets"]["dev-lakebase-080"]["resources"]["apps"]
        return {k: [r["secret"] for r in v["resources"] if "secret" in r] for k, v in apps.items()}

    def test_authenticated_repository_binds_index_secret_to_both_apps(self):
        secrets = self._secrets(
            PYPI_REPOSITORY_URL="https://repo.example.com/pypi",
            PYPI_REPOSITORY_AUTH="true",
            PYPI_REPOSITORY_SECRET_SCOPE="scope",
            PYPI_REPOSITORY_INDEX_KEY="pypi-index-url",
        )
        expected = [{"scope": "scope", "key": "pypi-index-url", "permission": "READ"}]
        assert secrets == {"ontobricks_dev_app": expected, "mcp_ontobricks_app": expected}

    @pytest.mark.parametrize("auth", ["false", ""])
    def test_anonymous_repository_binds_nothing(self, auth):
        secrets = self._secrets(PYPI_REPOSITORY_URL="https://repo.example.com/pypi", PYPI_REPOSITORY_AUTH=auth)
        assert all(v == [] for v in secrets.values())


@pytest.mark.parametrize("template", TEMPLATES, ids=lambda p: p.parent.name)
class TestRenderedIndexEnv:
    @pytest.fixture(scope="class")
    def render(self):
        return _load("render_app_yaml", ROOT / "scripts" / "_internal" / "_render-app-yaml.py")

    def _env(self, render, template: Path, index_url: str, auth: bool) -> dict:
        raw = template.read_text()
        values = {n: "x" for n in re.findall(r"\$\{(\w+)\}", raw)} | {"APP_PYPI_INDEX_URL": index_url}
        text, _ = render._strip_empty_optional(string.Template(raw).substitute(values))
        if auth:
            text = render._use_pypi_index_secret(text)
        return {e["name"]: e for e in yaml.safe_load(text)["env"]}

    def test_unset_repository_omits_index_env(self, render, template):
        env = self._env(render, template, "", auth=False)
        assert "PIP_INDEX_URL" not in env and "UV_INDEX_URL" not in env

    def test_anonymous_repository_renders_literal_url(self, render, template):
        env = self._env(render, template, "https://repo.example.com/simple", auth=False)
        for name in ("PIP_INDEX_URL", "UV_INDEX_URL"):
            assert env[name]["value"] == "https://repo.example.com/simple"

    def test_authenticated_repository_uses_bound_secret(self, render, template):
        env = self._env(render, template, "https://repo.example.com/simple", auth=True)
        for name in ("PIP_INDEX_URL", "UV_INDEX_URL"):
            assert env[name] == {"name": name, "valueFrom": "pypi-index"}


class TestAuthenticatedIndexUrl:
    @pytest.fixture(scope="class")
    def helper(self):
        return _load("pypi_repository", ROOT / "scripts" / "_internal" / "_pypi-repository.py")

    def test_credentials_are_inserted_and_escaped(self, helper):
        url = helper.authenticated_index_url("https://repo.example.com:8443/api/pypi/simple", "me@corp", "t/k:n")
        assert url == "https://me%40corp:t%2Fk%3An@repo.example.com:8443/api/pypi/simple"


class TestSecretScopeKeyCheck:
    """deploy.sh matches repository secret keys exactly, not as JSON substrings."""

    @pytest.fixture(scope="class")
    def helper(self) -> str:
        body = (ROOT / "scripts" / "deploy.sh").read_text()
        match = re.search(r"^_secret_scope_has_key\(\) \{\n.*?^\}\n", body, re.M | re.S)
        assert match, "_secret_scope_has_key() not found in deploy.sh"
        return match.group(0)

    def _has(self, helper: str, payload: str, key: str) -> bool:
        result = _bash(f"{helper}printf '%s' \"$PAYLOAD\" | _secret_scope_has_key \"$KEY\"", PAYLOAD=payload, KEY=key)
        return result.returncode == 0

    @pytest.mark.parametrize(
        "payload",
        [
            '[{"key": "pypi-token", "last_updated_timestamp": 1}]',
            '{"secrets": [{"key": "pypi-token"}]}',
        ],
    )
    def test_listed_key_is_found(self, helper, payload):
        assert self._has(helper, payload, "pypi-token")

    @pytest.mark.parametrize(
        "payload",
        [
            '[{"key": "other", "comment": "pypi-token"}]',
            '[{"key": "pypi-token-old"}]',
            "[]",
            "not json",
        ],
    )
    def test_key_named_only_elsewhere_is_not_found(self, helper, payload):
        assert not self._has(helper, payload, "pypi-token")
