"""Deploy-as-service-principal switch (scripts/_internal/_deploy-sp-auth.sh)."""

from __future__ import annotations

import base64
import os
import stat
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
HELPER = ROOT / "scripts" / "_internal" / "_deploy-sp-auth.sh"

FAKE_CLI = """#!/usr/bin/env bash
case "$1 $2" in
  "current-user me") echo '{"userName": "human@example.com"}' ;;
  "auth describe") echo '{"details": {"host": "https://ws.example.com"}}' ;;
  "secrets get-secret")
    [[ "$3" == "deploy" ]] || exit 1
    case "$4" in
      sp-id) echo '{"key": "sp-id", "value": "%(id)s"}' ;;
      sp-secret) echo '{"key": "sp-secret", "value": "%(secret)s"}' ;;
      *) exit 1 ;;
    esac ;;
  *) exit 1 ;;
esac
""" % {
    "id": base64.b64encode(b"11111111-2222-3333-4444-555555555555\n").decode(),
    "secret": base64.b64encode(b"dose-very-secret").decode(),
}


@pytest.fixture
def fake_path(tmp_path: Path) -> str:
    cli = tmp_path / "databricks"
    cli.write_text(FAKE_CLI)
    cli.chmod(cli.stat().st_mode | stat.S_IEXEC)
    return f"{tmp_path}:{os.environ['PATH']}"


def _switch(fake_path: str, secret_key: str) -> subprocess.CompletedProcess[str]:
    script = (
        f"source '{HELPER}'\n"
        f"use_deploy_service_principal deploy sp-id {secret_key} || exit 3\n"
        'printf "%s|%s|%s|%s|%s|%s\\n" "$DATABRICKS_HOST" "$DATABRICKS_CLIENT_ID" '
        '"${DATABRICKS_CLIENT_SECRET:+set}" "$DATABRICKS_AUTH_TYPE" "$APP_MANAGER_USER" '
        '"${DATABRICKS_CONFIG_PROFILE-unset}"\n'
    )
    env = {"PATH": fake_path, "DATABRICKS_CONFIG_PROFILE": "MY-PROFILE", "DATABRICKS_TOKEN": "x"}
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, env=env)


class TestUseDeployServicePrincipal:
    def test_exports_m2m_credentials_and_keeps_profile_user_as_manager(self, fake_path):
        result = _switch(fake_path, "sp-secret")
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == (
            "https://ws.example.com|11111111-2222-3333-4444-555555555555|set|oauth-m2m"
            "|human@example.com|unset"
        )

    def test_secret_value_is_never_printed(self, fake_path):
        result = _switch(fake_path, "sp-secret")
        assert "dose-very-secret" not in result.stdout + result.stderr

    def test_missing_secret_fails_without_switching(self, fake_path):
        result = _switch(fake_path, "missing-key")
        assert result.returncode == 3
        assert "deploy/missing-key" in result.stderr


class TestBundleUsesHumanManager:
    """An SP-authenticated deploy must not put the SP id in ``user_name``."""

    def test_app_acls_use_app_manager_user(self):
        bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
        assert "app_manager_user" in bundle["variables"]
        for app in bundle["resources"]["apps"].values():
            managers = [p for p in app["permissions"] if p["level"] == "CAN_MANAGE"]
            assert managers == [{"level": "CAN_MANAGE", "user_name": "${var.app_manager_user}"}]

    def test_job_failure_mail_uses_app_manager_user(self):
        job = yaml.safe_load((ROOT / "resources" / "graph_analytics.job.yml").read_text())
        notify = job["resources"]["jobs"]["graph_analytics_job"]["email_notifications"]
        assert notify["on_failure"] == ["${var.app_manager_user}"]

    def test_deploy_passes_app_manager_user(self):
        assert "--var=app_manager_user=" in (ROOT / "scripts" / "deploy.sh").read_text()
