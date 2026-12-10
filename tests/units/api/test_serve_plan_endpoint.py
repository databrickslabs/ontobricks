"""GET /dtwin/serve/plan: thin wrapper around ServePlan for the current domain."""

import asyncio
from unittest.mock import MagicMock, patch

import pytest

from api.routers.internal import dtwin
from back.core.graphdb.serve import ServePlan

pytestmark = pytest.mark.unit

_PLAN = {"success": True, "backend": "neo4j", "graph_name": "Sales_V1", "groups": [], "message": ""}


def test_serve_plan_returns_the_plan_of_the_current_domain():
    async def _inline(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    domain, settings = MagicMock(), MagicMock()
    with patch.object(dtwin, "get_domain", return_value=domain), patch.object(
        dtwin, "run_blocking", _inline
    ), patch.object(ServePlan, "for_domain", return_value=dict(_PLAN)) as plan:
        out = asyncio.run(dtwin.serve_plan(MagicMock(), settings))

    plan.assert_called_once_with(domain, settings)
    assert out["backend"] == "neo4j"


def test_route_is_registered_under_dtwin():
    paths = {getattr(r, "path", "") for r in dtwin.router.routes}
    assert "/dtwin/serve/plan" in paths or "/serve/plan" in paths
