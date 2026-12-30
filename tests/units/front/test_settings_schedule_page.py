"""The Scheduler offers the four refresh types, and only those.

Build and inference are interactive now, so they have no radio, no fields
and no descriptor. Every scheduled type targets a published context, so the
modal has no version picker and lists only published contexts. These are
wiring assertions: the fields each type needs exist in the template, the
descriptor covers every backend type, and the JS talks to the generic
endpoint.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
TEMPLATE = ROOT / "src/front/templates/partials/settings/_settings_schedule.html"
SCRIPT = ROOT / "src/front/static/config/js/schedule.js"


@pytest.fixture(scope="module")
def template() -> str:
    return TEMPLATE.read_text()


@pytest.fixture(scope="module")
def script() -> str:
    return SCRIPT.read_text()


class TestTheTypeSelector:
    @pytest.mark.parametrize(
        "task_type", ["serve_refresh", "cohort", "analytics", "cache_refresh"]
    )
    def test_every_backend_type_has_a_radio(self, template, task_type):
        assert 'name="scheduleType" id="scheduleType' in template
        assert f'value="{task_type}"' in template

    def test_the_radios_match_the_backend_registry(self, template):
        from back.objects.registry.schedule import TASK_TYPES

        for key in TASK_TYPES:
            assert f'value="{key}"' in template, f"no radio for '{key}'"

    def test_serve_refresh_is_the_default(self, template):
        assert re.search(r'id="scheduleTypeServeRefresh"[^>]*\schecked', template)

    @pytest.mark.parametrize("retired", ["build", "reasoning"])
    def test_interactive_types_are_not_offered(self, template, retired):
        assert f'value="{retired}"' not in template


class TestPerTypeFieldGroups:
    def test_cohort_keeps_its_rule_picker_and_outputs(self, template):
        assert 'class="mb-3 schedule-type-cohort"' in template
        assert 'id="scheduleCohortRule"' in template
        assert 'id="scheduleOutputGraph"' in template
        assert 'id="scheduleOutputUc"' in template

    def test_serve_refresh_explains_the_published_target(self, template):
        assert 'schedule-type-serve_refresh' in template
        assert "published" in template.split('schedule-type-serve_refresh')[1][:600].lower()

    def test_the_build_and_inference_fields_are_gone(self, template):
        for gone in (
            "scheduleAutoRefreshServed",
            "schedule-phase",
            "scheduleMaterializeGraph",
            "scheduleMaterializeDelta",
            "scheduleMaterializeTable",
            "schedule-type-build",
            "schedule-type-reasoning",
        ):
            assert gone not in template, f"'{gone}' should not be in the modal"

    def test_there_is_no_version_picker(self, template, script):
        assert 'id="scheduleVersion"' not in template
        assert "scheduleVersion" not in script

    def test_the_context_picker_says_only_published_contexts_are_listed(self, template):
        assert "Published context" in template
        assert "Only contexts with a published version are listed" in template

    def test_analytics_warns_about_the_run_length(self, template):
        """A run submits a Databricks job and blocks its worker, so the
        interval floor of 2 minutes is not a sane choice here."""
        assert 'schedule-type-analytics' in template
        analytics_block = template.split('schedule-type-analytics')[1][:600]
        assert "interval" in analytics_block.lower()


class TestTheScriptIsTypeDriven:
    def test_the_descriptor_covers_every_backend_type(self, script):
        from back.objects.registry.schedule import TASK_TYPES

        descriptors = script.split("const TYPES = {")[1].split("\n    };")[0]
        for key in TASK_TYPES:
            assert f"{key}: {{" in descriptors, f"no descriptor for '{key}'"

    def test_the_context_picker_lists_only_published_contexts(self, script):
        assert "function publishedVersion(context)" in script
        assert "'PUBLISHED'" in script
        assert "No published contexts" in script

    def test_it_reads_one_endpoint(self, script):
        assert "const API = '/settings/schedules'" in script
        assert "cohort-schedules" not in script, (
            "the cohort-only endpoints were removed from the router"
        )

    def test_the_target_travels_as_a_query_parameter(self, script):
        assert "'?target=' + encodeURIComponent(targetKey)" in script

    def test_per_type_options_travel_in_config(self, script):
        body = script.split("body: JSON.stringify({")[1].split("}),")[0]
        assert "task_type: taskType" in body
        assert "target_key: targetKey" in body
        assert "config: config" in body

    def test_the_config_blob_never_round_trips_through_a_dom_attribute(self, script):
        """``escapeHtml`` does not escape quotes, so serialising arbitrary
        JSON into an attribute would break the row (or worse)."""
        assert "data-config" not in script
        assert "schedulesByRow" in script

    def test_the_history_columns_come_from_the_descriptor(self, script):
        assert "extraColumns.map" in script
        assert "historyColumns" in script
