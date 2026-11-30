"""scripts/marketplace/publish.py: package a ref onto the `marketplace` branch and tag it.

Databricks Marketplace installs an app from a subfolder of a tagged commit. The
`marketplace` branch holds only ``ontobricks/`` (the assembled app) and a short
README, one commit per published version, each tagged ``marketplace-v<version>``.
A listing pins a tag, so tags are never moved or overwritten.

The git tests drive real repositories in a temp directory against a bare
"origin"; the assembled folder is faked so they don't depend on the repo layout.
"""

from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[3]
_SPEC = importlib.util.spec_from_file_location(
    "marketplace_publish", _ROOT / "scripts" / "marketplace" / "publish.py"
)
publish = importlib.util.module_from_spec(_SPEC)
assert _SPEC.loader is not None
_SPEC.loader.exec_module(publish)

WORKFLOW = _ROOT / ".github" / "workflows" / "marketplace-publish.yml"


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, text=True, capture_output=True
    ).stdout.strip()


def _fake_assemble(app_yaml: str):
    def assemble(out: Path) -> Path:
        app = out / "ontobricks"
        app.mkdir(parents=True)
        (app / "app.yaml").write_text(app_yaml)
        (app / "manifest.yaml").write_text("version: 1\n")
        (app / "run.py").write_text("print('hi')\n")
        return app

    return assemble


@pytest.fixture
def repos(tmp_path):
    """A source repo (pyproject version 0.10.0) with a bare origin."""
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    src = tmp_path / "src"
    subprocess.run(["git", "init", "-q", "-b", "main", str(src)], check=True)
    for key, value in (("user.name", "Test"), ("user.email", "test@example.com"), ("commit.gpgsign", "false")):
        _git(src, "config", key, value)
    (src / "pyproject.toml").write_text('[project]\nname = "ontobricks"\nversion = "0.10.0"\n')
    _git(src, "add", "-A")
    _git(src, "commit", "-qm", "init")
    _git(src, "remote", "add", "origin", str(origin))
    _git(src, "push", "-q", "origin", "main")
    return src, origin


def _publish(src, version, *, push=True, app_yaml="command: [run]\n"):
    return publish.publish(version, repo=src, push=push, assemble=_fake_assemble(app_yaml))


def _origin_files(origin: Path, ref: str) -> list[str]:
    return sorted(_git(origin, "ls-tree", "-r", "--name-only", ref).splitlines())


# --- pure checks -------------------------------------------------------------


@pytest.mark.unit
@pytest.mark.parametrize("version", ["v0.10.0", "v0.10.0-rc1", "v1.2.3-beta.2"])
def test_accepts_release_and_prerelease_versions(version):
    assert publish.tag_for(version) == f"marketplace-{version}"


@pytest.mark.unit
@pytest.mark.parametrize("version", ["0.10.0", "v0.10", "v0.10.0 ", "latest", "v0.10.0;rm"])
def test_rejects_malformed_versions(version):
    with pytest.raises(ValueError, match="version"):
        publish.tag_for(version)


@pytest.mark.unit
def test_version_must_match_the_packaged_pyproject(tmp_path):
    (tmp_path / "pyproject.toml").write_text('[project]\nversion = "0.10.0"\n')
    with pytest.raises(ValueError, match="0.10.0"):
        publish.check_version_matches("v0.9.3", tmp_path)


@pytest.mark.unit
def test_prerelease_suffix_is_ignored_for_the_version_match(tmp_path):
    (tmp_path / "pyproject.toml").write_text('[project]\nversion = "0.10.0"\n')
    publish.check_version_matches("v0.10.0-rc1", tmp_path)


# --- git behaviour -----------------------------------------------------------


@pytest.mark.integration
def test_first_publish_creates_the_branch_with_only_the_app_folder(repos):
    src, origin = repos
    _publish(src, "v0.10.0-rc1")
    assert _origin_files(origin, "marketplace") == [
        "README.md",
        "ontobricks/app.yaml",
        "ontobricks/manifest.yaml",
        "ontobricks/run.py",
    ]


@pytest.mark.integration
def test_publish_pushes_the_version_tag(repos):
    src, origin = repos
    _publish(src, "v0.10.0-rc1")
    assert _git(origin, "rev-parse", "marketplace-v0.10.0-rc1^{commit}") == _git(origin, "rev-parse", "marketplace")


@pytest.mark.integration
def test_next_publish_adds_a_commit_and_keeps_history(repos):
    src, origin = repos
    _publish(src, "v0.10.0-rc1")
    first = _git(origin, "rev-parse", "marketplace")
    _publish(src, "v0.10.0-rc2", app_yaml="command: [run, --new]\n")
    assert _git(origin, "rev-parse", "marketplace^") == first
    assert "--new" in _git(origin, "show", "marketplace-v0.10.0-rc2:ontobricks/app.yaml")


@pytest.mark.integration
def test_existing_tag_is_never_overwritten(repos):
    src, origin = repos
    _publish(src, "v0.10.0-rc1")
    with pytest.raises(ValueError, match="already exists"):
        _publish(src, "v0.10.0-rc1", app_yaml="command: [changed]\n")
    assert "changed" not in _git(origin, "show", "marketplace-v0.10.0-rc1:ontobricks/app.yaml")


@pytest.mark.integration
def test_dry_run_pushes_nothing_and_leaves_no_local_trace(repos):
    src, origin = repos
    _publish(src, "v0.10.0-rc1", push=False)
    assert _git(origin, "for-each-ref", "refs/heads/marketplace", "refs/tags/marketplace-*") == ""
    assert _git(src, "tag", "--list", "marketplace-*") == ""
    assert _git(src, "branch", "--list", "marketplace") == ""
    assert len(_git(src, "worktree", "list").splitlines()) == 1


@pytest.mark.integration
def test_commit_records_the_source_commit(repos):
    src, origin = repos
    source_sha = _git(src, "rev-parse", "HEAD")
    _publish(src, "v0.10.0-rc1")
    assert source_sha in _git(origin, "log", "-1", "--format=%B", "marketplace")


# --- workflow contract -------------------------------------------------------


def _workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text())


@pytest.mark.unit
def test_workflow_runs_on_published_releases_and_by_hand():
    on = _workflow()[True]  # YAML 1.1 reads the `on:` key as True
    assert on["release"]["types"] == ["published"] and "workflow_dispatch" in on


@pytest.mark.unit
def test_manual_runs_are_dry_runs_by_default():
    inputs = _workflow()[True]["workflow_dispatch"]["inputs"]
    assert inputs["push"]["default"] is False


@pytest.mark.unit
def test_write_permission_is_scoped_to_the_publish_job():
    wf = _workflow()
    assert wf["permissions"] == {"contents": "read"}
    assert wf["jobs"]["publish"]["permissions"] == {"contents": "write"}


@pytest.mark.unit
def test_inputs_reach_shell_only_through_env():
    """No ${{ inputs.* }} / release fields interpolated into run: (script injection)."""
    for step in _workflow()["jobs"]["publish"]["steps"]:
        assert "${{" not in step.get("run", ""), step.get("name")


@pytest.mark.unit
def test_workflow_delegates_to_the_publish_script():
    runs = " ".join(s.get("run", "") for s in _workflow()["jobs"]["publish"]["steps"])
    assert "scripts/marketplace/publish.py" in runs
