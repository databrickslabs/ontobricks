#!/usr/bin/env python3
"""Private Python package repository helpers for ``scripts/deploy.sh``.

Subcommands (config comes from the env exported by ``deploy.config.sh``):

``sync-secret``
    Compose ``https://<user>:<token>@<host>/…/simple`` from the username and
    token secrets and store it under ``PYPI_REPOSITORY_INDEX_KEY`` in the same
    scope, where the apps read it through the ``pypi-index`` resource.
``relock``
    Re-lock ``uv.lock`` and ``src/mcp-server/uv.lock`` against the repository
    so ``uv run --frozen`` downloads from it at app startup.

Credentials are passed only through the SDK and child-process environments;
nothing is printed or written to disk.
"""

from __future__ import annotations

import base64
import os
import subprocess
import sys
from pathlib import Path
from urllib.parse import quote, urlsplit

REPO_ROOT = Path(__file__).resolve().parents[2]
LOCK_PROJECTS = (REPO_ROOT, REPO_ROOT / "src" / "mcp-server")


def _env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        sys.exit(f"ERROR: {name} is not set (see scripts/deploy.config.sh)")
    return value


def authenticated_index_url(index_url: str, username: str, token: str) -> str:
    parts = urlsplit(index_url)
    host = parts.hostname or ""
    if parts.port:
        host = f"{host}:{parts.port}"
    creds = f"{quote(username, safe='')}:{quote(token, safe='')}"
    return parts._replace(netloc=f"{creds}@{host}").geturl()


def _read_secret(client, scope: str, key: str) -> str:
    return base64.b64decode(client.secrets.get_secret(scope=scope, key=key).value).decode()


def _index_url() -> str:
    index_url = _env("APP_PYPI_INDEX_URL")
    if os.environ.get("PYPI_REPOSITORY_AUTH") != "true":
        return index_url
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient()
    scope = _env("PYPI_REPOSITORY_SECRET_SCOPE")
    return authenticated_index_url(
        index_url,
        _read_secret(client, scope, _env("PYPI_REPOSITORY_USERNAME_KEY")),
        _read_secret(client, scope, _env("PYPI_REPOSITORY_TOKEN_KEY")),
    )


def sync_secret() -> None:
    from databricks.sdk import WorkspaceClient

    WorkspaceClient().secrets.put_secret(
        scope=_env("PYPI_REPOSITORY_SECRET_SCOPE"),
        key=_env("PYPI_REPOSITORY_INDEX_KEY"),
        string_value=_index_url(),
    )


def relock() -> None:
    env = {**os.environ, "UV_INDEX_URL": _index_url()}
    env.pop("UV_DEFAULT_INDEX", None)
    for project in LOCK_PROJECTS:
        subprocess.run(["uv", "lock"], cwd=project, env=env, check=True)


def main() -> int:
    commands = {"sync-secret": sync_secret, "relock": relock}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        print(f"usage: {sys.argv[0]} {{{'|'.join(commands)}}}", file=sys.stderr)
        return 2
    commands[sys.argv[1]]()
    return 0


if __name__ == "__main__":
    sys.exit(main())
