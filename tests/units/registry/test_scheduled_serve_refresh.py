"""A scheduled Serve Refresh works on the context's PUBLISHED version only.

Three things are pinned here: a scheduled run always loads the published
version (never a stale ``latest`` or pinned number), a successful refresh
writes a Publication audit entry as the ``scheduler`` actor, and the audit
wording is the one an interactive refresh writes, so the two read the same.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import NotFoundError
from back.objects.registry.ServeRun import ServeRun
from back.objects.registry.collab.ReviewService import ACTION_COMMENTED
from back.objects.registry.schedule import serve_refresh
from back.objects.registry.schedule.TaskContext import (
    PUBLISHED_VERSION,
    load_domain_headless,
)

pytestmark = pytest.mark.unit

SERVE_INFO = {
    "status": "PUBLISHED",
    "serve_config": {"backend": "lakebase", "overrides": {}},
}


def _ctx(svc=None, **over):
    base = dict(
        domain_name="Acme",
        loaded_version="2",
        target_key="",
        config={},
        domain=SimpleNamespace(info=dict(SERVE_INFO)),
        settings=MagicMock(),
        registry_service=svc or MagicMock(),
        progress=lambda pct, msg: None,
        tm=MagicMock(),
        task_id="task-1",
    )
    base.update(over)
    return SimpleNamespace(**base)


class TestPublishedResolution:
    def test_the_published_sentinel_loads_the_published_version(self):
        svc = MagicMock()
        svc.load_published_domain_data.return_value = (True, {"info": {}}, "2", "")

        with patch("back.objects.session.DomainSession.DomainSession") as session:
            _domain, loaded = load_domain_headless(svc, "Acme", PUBLISHED_VERSION, "h", {})

        svc.load_published_domain_data.assert_called_once_with("Acme")
        svc.read_version.assert_not_called()
        svc.load_latest_domain_data.assert_not_called()
        assert loaded == "2"
        session.return_value.import_from_file.assert_called_once()

    def test_a_context_with_no_published_version_is_not_found(self):
        svc = MagicMock()
        svc.load_published_domain_data.return_value = (
            False,
            {},
            "",
            'No PUBLISHED version available for context "Acme"',
        )

        with pytest.raises(NotFoundError, match="No PUBLISHED version"):
            load_domain_headless(svc, "Acme", PUBLISHED_VERSION, "h", {})

    def test_an_explicit_version_still_reads_that_version(self):
        """Publish-side code (serve teardown) still names a concrete version."""
        svc = MagicMock()
        svc.read_version.return_value = (True, {"info": {}}, "")

        with patch("back.objects.session.DomainSession.DomainSession"):
            _domain, loaded = load_domain_headless(svc, "Acme", "3", "h", {})

        svc.read_version.assert_called_once_with("Acme", "3")
        svc.load_published_domain_data.assert_not_called()
        assert loaded == "3"


class TestScheduledRefreshAudit:
    def _run(self, ctx, result):
        with patch.object(ServeRun, "execute_exclusive", return_value=result) as execute, \
            patch(
                "back.objects.registry.schedule.serve_refresh.GraphDBFactory.resolve_build_mode",
                return_value="view",
            ), patch(
                "back.objects.registry.schedule.serve_refresh.GraphDBFactory.resolve_serve_target",
                return_value=("lakebase", {}),
            ):
            outcome = serve_refresh.run(ctx)
        return outcome, execute

    def test_a_successful_refresh_is_logged_as_the_scheduler(self):
        svc = MagicMock()
        ctx = _ctx(svc)
        result = {"triple_count": 7, "rules": {"rules_selected": 0}}

        outcome, _ = self._run(ctx, result)

        assert outcome.status == "success"
        svc.record_review_event.assert_called_once()
        args, kwargs = svc.record_review_event.call_args
        assert args == ("Acme", "2", "scheduler", ACTION_COMMENTED)
        assert kwargs["comment"] == "Serve refreshed on lakebase"
        assert kwargs["meta"]["trigger"] == "scheduled"
        assert kwargs["meta"]["serve_backend"] == "lakebase"
        assert kwargs["meta"]["serve"] == result

    def test_the_audit_comment_counts_the_business_rules(self):
        svc = MagicMock()
        result = {
            "triple_count": 7,
            "rules": {"rules_selected": 2, "inferred_count": 5, "removed_count": 1},
        }

        self._run(_ctx(svc), result)

        comment = svc.record_review_event.call_args.kwargs["comment"]
        assert comment == "Serve refreshed on lakebase (2 rule(s): +5 inferred, -1 removed)"

    def test_a_failed_audit_write_does_not_fail_the_refresh(self):
        svc = MagicMock()
        svc.record_review_event.side_effect = RuntimeError("lakebase blip")

        outcome, _ = self._run(_ctx(svc), {"triple_count": 3})

        assert outcome.status == "success"
        assert outcome.count == 3

    def test_a_failed_refresh_writes_no_audit_entry(self):
        svc = MagicMock()
        ctx = _ctx(svc)
        with patch.object(ServeRun, "execute_exclusive", side_effect=RuntimeError("boom")), \
            patch(
                "back.objects.registry.schedule.serve_refresh.GraphDBFactory.resolve_build_mode",
                return_value="view",
            ), patch(
                "back.objects.registry.schedule.serve_refresh.GraphDBFactory.resolve_serve_target",
                return_value=("lakebase", {}),
            ):
            with pytest.raises(RuntimeError):
                serve_refresh.run(ctx)

        svc.record_review_event.assert_not_called()


class TestRefreshSummary:
    def test_the_plain_summary_names_the_backend(self):
        assert ServeRun.refresh_summary("neo4j", {}) == "Serve refreshed on neo4j"

    def test_no_selected_rules_leaves_the_summary_plain(self):
        result = {"rules": {"rules_selected": 0, "inferred_count": 9}}
        assert ServeRun.refresh_summary("lakebase", result) == "Serve refreshed on lakebase"

    def test_a_none_result_is_tolerated(self):
        assert ServeRun.refresh_summary("lakebase", None) == "Serve refreshed on lakebase"
