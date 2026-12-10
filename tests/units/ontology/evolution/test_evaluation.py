"""Stage 3: arm builds, paired GraphQL evaluation, accept and the review link (offline)."""

from __future__ import annotations

import copy
import re
from datetime import datetime, timedelta, timezone

import pytest

from back.core.errors import (
    ConflictError,
    InfrastructureError,
    NotFoundError,
    ValidationError,
)
from back.core.task_manager import get_task_manager
from back.objects.ontology.evolution import (
    CandidateBuilder,
    Decision,
    EvaluationService,
    EvolutionCleanup,
    EvolutionPipeline,
    EvolutionReviewLink,
    EvolutionService,
    Intent,
    OntologyIndex,
    PathQueryBuilder,
    RunStatus,
    SourceAccessDenied,
    VersionAllocator,
)
from back.objects.ontology.evolution.ArmSqlQuery import ArmSqlQuery
from back.objects.ontology.evolution.PathQueryBuilder import RDFS_LABEL
from back.objects.ontology.evolution.EvaluationService import source_tables
from tests.fixtures.evolution.memory_graph import memory_query_factory
from tests.fixtures.evolution.memory_probe import MemorySourceProbe
from tests.fixtures.evolution.memory_registry import FakeRegistry
from tests.fixtures.evolution.variants import variant_document

pytestmark = pytest.mark.unit

ACME = {
    "output_class": "Order",
    "mentions": ["orders", "Acme"],
    "filters": [{"class": "Supplier", "attribute": "supplierName", "value": "Acme"}],
}
ACME_PRODUCTS = {
    "output_class": "Product",
    "filters": [{"class": "Supplier", "attribute": "supplierName", "value": "Acme"}],
}


class FakeGraphBuilder:
    """Delta builder stand-in: derives run-owned names, completes the task."""

    def __init__(self, domain, log, fail=False, on_build=None):
        self._domain = domain
        self._log = log
        self._fail = fail
        self._on_build = on_build

    def _stem(self):
        safe = re.sub(r"[^a-z0-9_]", "_", self._domain.info["name"].lower())
        return f"cat.reg.triplestore_{safe}_V{self._domain.current_version}"

    def data_table_fqn(self):
        return self._stem() + "_data"

    def inferred_table_fqn(self):
        return self._stem() + "_inferred"

    def graph_view_fqn(self):
        return self._stem() + "_graph"

    def build_steps(self, materialization):
        return [{"name": "build", "description": materialization}]

    def run_triplestore_build(self, *, tm, task_id, record_history, **kw):
        self._log.append(("build", kw["data_table"], record_history))
        if self._on_build:
            self._on_build()
        if self._fail:
            tm.fail_task(task_id, "warehouse stopped")
        else:
            tm.complete_task(task_id, result={"triple_count": 42})

    def drop_relation(self, fqn, *, kind="table", strict=False):
        self._log.append(("drop", fqn, kind))


@pytest.fixture(autouse=True)
def _credentials(monkeypatch):
    from back.core.helpers.DatabricksHelpers import DatabricksHelpers

    monkeypatch.setattr(
        DatabricksHelpers,
        "get_triplestore_sql_credentials",
        staticmethod(lambda d, s: ("https://h", "", "wh")),
    )


def _world(variant="base", fail_build=False, on_build=None, fail_arms=()):
    registry = FakeRegistry({"1": variant_document(variant)})
    svc = EvolutionService(registry, "EvoSupplyChain")
    probe = MemorySourceProbe()
    log = []
    builder = CandidateBuilder(
        None,
        {"registry": {"catalog": "cat", "schema": "reg"}},
        task_manager=get_task_manager(),
        builder_factory=lambda d: FakeGraphBuilder(d, log, fail_build, on_build),
    )
    evaluator = EvaluationService(
        svc, builder, probe, query_factory=memory_query_factory(fail_arms)
    )
    return svc, evaluator, probe, registry, log


def _proposed(svc, probe, intent=ACME, key="k"):
    pipe = EvolutionPipeline(svc, probe)
    run = svc.create_run("1", intent, question="q", owner="o", idempotency_key=key)
    run = pipe.assess(run["id"], run["revision"])
    return pipe.propose(run["id"], run["revision"])


def _evaluate(evaluator, svc, run, body):
    run = evaluator.prepare(run["id"], run["revision"], body)
    assert run["status"] == "RUNNING"
    return evaluator.execute(run["id"])


GOLD = {"gold_table": "cat.fix.gold_answers", "target_question_id": "acme_orders"}


def _base_domain(variant="base", mutate=None, arm="candidate"):
    """Arm domain with the candidate ops applied (``candidate``) or the parent."""
    svc, _evaluator, probe, *_ = _world(variant)
    run = _proposed(svc, probe)
    doc = variant_document(variant)
    if mutate:
        mutate(doc["versions"]["1"])
    return CandidateBuilder(None, {}).arm_domain(doc, run, arm, "F")


def _answer(domain, intent):
    from tests.fixtures.evolution.memory_graph import arm_triples, sqlite_execute

    index = OntologyIndex(domain.ontology, domain.assignment)
    plan = PathQueryBuilder(index).plan(Intent.from_dict(intent))
    query = ArmSqlQuery(
        domain, None, execute=sqlite_execute(arm_triples(domain)), table="t"
    )
    return plan, query.run(plan)


class TestPathQueries:
    def _plan(self, intent, variant="base"):
        doc = variant_document(variant)
        sl = doc["versions"]["1"]
        return PathQueryBuilder(OntologyIndex(sl["ontology"], sl["assignment"])).plan(
            Intent.from_dict(intent)
        )

    def test_parent_has_no_plan_for_the_missing_link(self):
        plan = self._plan(ACME)
        assert plan["queries"] == []
        assert plan["unresolved"] == [
            {"filter": "Supplier.supplierName=Acme", "reason": "no_unique_path"}
        ]

    def test_label_column_attribute_matches_rdfs_label(self):
        (item,) = self._plan(ACME_PRODUCTS)["queries"]
        assert item["match"]["predicate"] == RDFS_LABEL
        assert item["edges"] == [
            {
                "predicate": "http://ontobricks.local/evo/supplychain/suppliedBy",
                "forward": True,
            }
        ]

    def test_candidate_answers_the_three_hop_question(self):
        _plan, result = _answer(_base_domain(), ACME)
        assert result["status"] == "answered"
        assert result["ids"] == ["O1", "O3", "O5"]

    def test_reverse_and_mixed_paths_are_answered(self):
        northwind = {
            "output_class": "OrderLine",
            "filters": [
                {"class": "Order", "attribute": "customerName", "value": "Northwind"}
            ],
        }
        plan, result = _answer(_base_domain(), northwind)
        assert plan["queries"][0]["edges"][0]["forward"] is False
        assert result["ids"] == ["L1", "L2", "L5"]
        # Supplier <- Product <- OrderLine <- Order: three reversed hops.
        suppliers = {
            "output_class": "Supplier",
            "filters": [{"class": "Order", "attribute": "id", "value": "O1"}],
        }
        _plan, result = _answer(_base_domain(), suppliers)
        assert result["ids"] == ["S1", "S2"]

    def test_root_filter_and_no_filter(self):
        acme = {
            "output_class": "Supplier",
            "filters": [
                {"class": "Supplier", "attribute": "supplierName", "value": "Acme"}
            ],
        }
        _plan, result = _answer(_base_domain(), acme)
        assert result["ids"] == ["S1"]
        _plan, result = _answer(_base_domain(), {"output_class": "Supplier"})
        assert result["ids"] == ["S1", "S2", "S3", "S4"]

    def test_several_filters_intersect(self):
        both = {
            "output_class": "Order",
            "filters": [
                {"class": "Supplier", "attribute": "supplierName", "value": "Acme"},
                {"class": "Order", "attribute": "customerName", "value": "Northwind"},
            ],
        }
        _plan, result = _answer(_base_domain(), both)
        assert result["ids"] == ["O1"]

    def test_values_are_literals_in_the_sql(self):
        evil = {
            "output_class": "Supplier",
            "filters": [
                {
                    "class": "Supplier",
                    "attribute": "supplierName",
                    "value": "x'; DROP TABLE t; --",
                }
            ],
        }
        plan, result = _answer(_base_domain(), evil)
        assert result["status"] == "answered" and result["ids"] == []
        assert "'x''; DROP TABLE t; --'" in result["queries"][0]

    @pytest.mark.parametrize(
        "intent,reason",
        [
            ({"output_class": "Nope"}, "unknown_output_class"),
            (
                {
                    "output_class": "Order",
                    "filters": [
                        {"class": "Supplier", "attribute": "rating", "value": "A"}
                    ],
                },
                "unknown_attribute",
            ),
            (
                {
                    "output_class": "Order",
                    "filters": [
                        {
                            "class": "Order",
                            "attribute": "orderDate",
                            "op": "gt",
                            "value": "x",
                        }
                    ],
                },
                "unsupported_operator",
            ),
        ],
    )
    def test_unresolved_reasons(self, intent, reason):
        assert self._plan(intent)["unresolved"][0]["reason"] == reason

    def test_truncation_and_store_errors(self):
        domain = _base_domain()
        plan = PathQueryBuilder(OntologyIndex(domain.ontology, domain.assignment)).plan(
            Intent.from_dict({"output_class": "Supplier"})
        )
        many = [{"n": f"u/{i}"} for i in range(ArmSqlQuery.MAX_IDS + 1)]
        out = ArmSqlQuery(domain, None, execute=lambda sql: many, table="t").run(plan)
        assert out["truncated"] is True

        def boom(sql):
            raise InfrastructureError("warehouse stopped")

        out = ArmSqlQuery(domain, None, execute=boom, table="t").run(plan)
        assert out["status"] == "error"


class TestEvaluation:
    def test_candidate_fixes_the_question_and_parent_cannot_answer(self):
        svc, evaluator, probe, _, log = _world()
        run = _evaluate(
            evaluator,
            svc,
            _proposed(svc, probe),
            {
                **GOLD,
                "checks": [{"question_id": "acme_products", "intent": ACME_PRODUCTS}],
            },
        )
        ev = run["evaluation"]
        assert run["status"] == "EVALUATED" and ev["decision"] == "PASS", ev
        target, check = ev["questions"]
        assert target["parent"]["status"] == "unresolved"
        assert target["candidate"]["ids"] == ["O1", "O3", "O5"]
        assert target["outcome"] == "fixed"
        assert check["outcome"] == "unchanged"
        assert check["parent"]["ids"] == check["candidate"]["ids"] == ["P1", "P3"]
        assert len(ev["evaluation_hash"]) == 64
        builds = [entry for entry in log if entry[0] == "build"]
        assert [b[2] for b in builds] == [False, False]  # no build history
        assert all("__evo" in b[1] for b in builds)
        assert len(svc.list_results(run["id"])) == 4
        assert [b["arm"] for b in run["manifest"]["builds"]] == ["parent", "candidate"]

    def test_inline_expected_that_does_not_match_fails(self):
        svc, evaluator, probe, *_ = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), {"expected_ids": ["O1"]})
        assert run["evaluation"]["decision"] == "FAIL"
        assert "candidate_does_not_match_expected" in run["evaluation"]["reasons"]

    def test_source_change_between_arms_is_inconclusive(self):
        svc, evaluator, probe, *_ = _world()
        bump = lambda: probe.versions.update({"cat.fix.suppliers": 2})  # noqa: E731
        evaluator._builder._builder_factory = lambda d: FakeGraphBuilder(
            d, [], on_build=bump
        )
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        assert run["evaluation"]["decision"] == "INCONCLUSIVE"
        assert "source_changed_between_arms" in run["evaluation"]["reasons"]

    def test_view_sources_are_reported_unpinned_without_blocking(self):
        svc, evaluator, probe, *_ = _world()
        probe.versions["cat.fix.suppliers"] = None
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        assert run["evaluation"]["decision"] == "PASS"
        assert run["evaluation"]["unpinned_sources"] == ["cat.fix.suppliers"]
        assert run["evaluation"]["notes"] == ["unpinned_sources"]

    def test_unreadable_arm_graph_is_inconclusive_not_empty(self):
        svc, evaluator, probe, *_ = _world(fail_arms=("candidate",))
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        assert run["evaluation"]["decision"] == "INCONCLUSIVE"
        assert run["evaluation"]["questions"][0]["candidate"]["status"] == "error"

    def test_failed_build_leaves_an_inconclusive_retryable_run(self):
        svc, evaluator, probe, *_ = _world(fail_build=True)
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        assert run["status"] == "EVALUATED"
        assert run["evaluation"]["decision"] == "INCONCLUSIVE"
        assert run["error_code"] == "evaluation_error"
        assert (
            evaluator.prepare(run["id"], run["revision"], GOLD)["status"] == "RUNNING"
        )

    def test_cancel_during_evaluation(self):
        svc, evaluator, probe, *_ = _world()
        run = evaluator.prepare(*_ids(_proposed(svc, probe)), GOLD)
        svc.cancel(*_ids(run))
        run = evaluator.execute(run["id"])
        assert run["status"] == "CANCELLED"

    def test_unexpected_error_never_leaves_the_run_running(self, monkeypatch):
        svc, evaluator, probe, *_ = _world()
        run = evaluator.prepare(*_ids(_proposed(svc, probe)), GOLD)
        monkeypatch.setattr(evaluator, "_evaluate", lambda *a: 1 / 0)
        assert evaluator.execute(run["id"])["evaluation"]["decision"] == "INCONCLUSIVE"

    def test_parent_already_answering_is_no_change(self):
        svc, evaluator, probe, *_ = _world()
        run = _proposed(svc, probe)
        run = svc.update(
            *_ids(run), {"intent": Intent.from_dict(ACME_PRODUCTS).to_dict()}
        )
        run = _evaluate(evaluator, svc, run, {"expected_ids": ["P1", "P3"]})
        assert run["evaluation"]["decision"] == "NO_CHANGE"


def _ids(run):
    return run["id"], run["revision"]


def _drops(log):
    return sorted(entry[1] for entry in log if entry[0] == "drop")


class TestArmGraphLifecycle:
    """The arm graphs are dropped when the evaluation ends, whatever the outcome."""

    def test_pass_drops_both_arms(self):
        svc, evaluator, probe, _, log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        assert run["evaluation"]["decision"] == "PASS"
        manifest = run["manifest"]
        assert len(_drops(log)) == 12 and all("__evo" in d for d in _drops(log))
        assert manifest["dropped"] == _drops(log)
        assert manifest["relations_left"] == [] and manifest["relations_dropped_at"]

    def test_failed_build_drops_the_planned_relations(self):
        svc, evaluator, probe, _, log = _world(fail_build=True)
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        assert run["evaluation"]["decision"] == "INCONCLUSIVE"
        # The parent arm failed before reporting; its names were recorded first.
        assert [b["arm"] for b in run["manifest"]["builds"]] == ["parent"]
        assert len(_drops(log)) == 6

    def test_cancel_during_a_build_stops_before_the_next_and_drops(self):
        svc, evaluator, probe, _, log = _world()
        run = evaluator.prepare(*_ids(_proposed(svc, probe)), GOLD)

        def cancel():
            current = svc.get_run(run["id"])
            svc.cancel(*_ids(current))

        evaluator._builder._builder_factory = lambda d: FakeGraphBuilder(
            d, log, on_build=cancel
        )
        run = evaluator.execute(run["id"])
        assert run["status"] == "CANCELLED"
        assert len([e for e in log if e[0] == "build"]) == 1  # candidate never built
        assert len(_drops(log)) == 6
        assert svc.list_results(run["id"]) == []

    def test_cancel_between_questions_skips_the_rest(self, monkeypatch):
        svc, evaluator, probe, _, log = _world()
        run = evaluator.prepare(
            *_ids(_proposed(svc, probe)),
            {
                **GOLD,
                "checks": [{"question_id": "acme_products", "intent": ACME_PRODUCTS}],
            },
        )
        real = evaluator._question

        def question(run_id, *args):
            out = real(run_id, *args)
            current = svc.get_run(run_id)
            svc.cancel(*_ids(current))
            return out

        monkeypatch.setattr(evaluator, "_question", question)
        run = evaluator.execute(run["id"])
        assert run["status"] == "CANCELLED"
        assert len(svc.list_results(run["id"])) == 2  # target only, both arms
        assert len(_drops(log)) == 12

    def test_re_evaluation_records_fresh_builds(self):
        svc, evaluator, probe, _, log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), {"expected_ids": ["O1"]})
        run = _evaluate(evaluator, svc, run, GOLD)
        assert run["evaluation"]["decision"] == "PASS"
        assert len(run["manifest"]["builds"]) == 2
        assert run["manifest"]["relations_left"] == []

    def test_sweep_drops_what_a_dead_worker_left(self):
        svc, evaluator, probe, registry, log = _world()
        run = evaluator.prepare(*_ids(_proposed(svc, probe)), GOLD)
        domain = evaluator._builder.arm_domain(
            svc.read_parent("1"), svc.get_run(run["id"]), "parent", svc.folder
        )
        # The worker recorded the parent arm's names, then the pod died.
        evaluator._record_builds(
            run["id"], [evaluator._builder.relations(domain, "parent")]
        )
        svc.INTERRUPTED_AFTER_S = -1  # the heartbeat has gone stale
        assert svc.recover_interrupted() == 1
        assert svc.get_run(run["id"])["status"] == "INTERRUPTED"
        cleaner = EvolutionCleanup(svc, evaluator._builder)
        assert cleaner.sweep(domain) == 1
        assert len(_drops(log)) == 6
        manifest = svc.get_run(run["id"])["manifest"]
        assert manifest["relations_left"] == [] and manifest["relations_dropped_at"]
        assert cleaner.sweep(domain) == 0  # nothing left to drop

    def test_sweep_ignores_live_and_finished_runs(self):
        svc, evaluator, probe, _, log = _world()
        done = _evaluate(evaluator, svc, _proposed(svc, probe, key="a"), GOLD)
        live = evaluator.prepare(*_ids(_proposed(svc, probe, key="b")), GOLD)
        svc.heartbeat(live["id"])
        before = len(_drops(log))
        assert EvolutionCleanup(svc, evaluator._builder).sweep(object()) == 0
        assert len(_drops(log)) == before
        assert done["status"] == "EVALUATED"

    def test_sweep_picks_up_evaluated_run_with_relations_left_and_preserves_status(
        self,
    ):
        svc, evaluator, probe, _, log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        leftover = run["manifest"]["builds"][0]["data_table"]
        run = svc.record_cleanup(
            run["id"],
            run["revision"],
            {**run["manifest"], "relations_left": [leftover]},
        )
        cleaner = EvolutionCleanup(svc, evaluator._builder)
        assert EvolutionCleanup.needs_sweep(run) is True
        assert cleaner.sweep(object()) == 1
        after = svc.get_run(run["id"])
        assert after["status"] == "EVALUATED"
        assert after["manifest"]["relations_left"] == []

    def test_cleanup_failed_is_terminal_not_auto_swept_and_retry_deletes(self):
        svc, evaluator, probe, _, log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)

        class _BoomBuilder:
            def data_table_fqn(self):
                return "cat.reg.triplestore_x_V1_data"

            def drop_relation(self, fqn, *, kind="table", strict=False):
                raise RuntimeError("warehouse denied DROP")

        failing = CandidateBuilder(
            None,
            {"registry": {"catalog": "cat", "schema": "reg"}},
            builder_factory=lambda d: _BoomBuilder(),
        )
        res = EvolutionCleanup(svc, failing).delete_run(object(), run["id"])
        assert res["deleted"] is False and res["relations_left"]
        stuck = svc.get_run(run["id"])
        assert stuck["status"] == RunStatus.CLEANUP_FAILED.value
        assert stuck["stage"] == "cleanup_failed"
        assert RunStatus(stuck["status"]).terminal is True
        assert EvolutionCleanup.needs_sweep(stuck) is False
        with pytest.raises(ConflictError):
            svc.update_intent(stuck["id"], stuck["revision"], ACME)
        # Manual cleanup_run can also retry a CLEANUP_FAILED run without 409.
        manual = EvolutionCleanup(svc, evaluator._builder).cleanup_run(
            object(), run["id"]
        )
        assert manual["relations_left"] == [] and len(manual["dropped"]) == 12
        # Retrying delete once drops succeed removes the run cleanly.
        done = EvolutionCleanup(svc, evaluator._builder).delete_run(object(), run["id"])
        assert done["deleted"] is True and len(done["dropped"]) == 12
        with pytest.raises(NotFoundError):
            svc.get_run(run["id"])

    def test_cleanup_run_preserves_accepted_status_when_drop_fails(self):
        svc, registry, probe, run = _passed()
        accepted = VersionAllocator(svc, registry, probe).accept(*_ids(run))["run"]

        class _BoomBuilder:
            def data_table_fqn(self):
                return "cat.reg.triplestore_x_V1_data"

            def drop_relation(self, fqn, *, kind="table", strict=False):
                raise RuntimeError("warehouse denied DROP")

        failing = CandidateBuilder(
            None,
            {"registry": {"catalog": "cat", "schema": "reg"}},
            builder_factory=lambda d: _BoomBuilder(),
        )
        out = EvolutionCleanup(svc, failing).cleanup_run(object(), accepted["id"])
        assert out["relations_left"]
        after = svc.get_run(accepted["id"])
        assert after["status"] == RunStatus.ACCEPTED.value
        assert after["stage"] == accepted["stage"]

    def test_sweep_stops_retrying_undroppable_foreign_leftovers(self):
        svc, evaluator, probe, _, _log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        foreign = "other_cat.other_sch.triplestore_x__evo1234abcdp_V1_data"
        run = svc.record_cleanup(
            run["id"],
            run["revision"],
            {**run["manifest"], "relations_left": [foreign]},
        )
        cleaner = EvolutionCleanup(svc, evaluator._builder)
        assert cleaner.sweep(object()) == 1
        after_first = svc.get_run(run["id"])
        assert after_first["manifest"]["sweep_exhausted"] is True
        assert after_first["manifest"]["relations_left"] == [foreign]
        assert EvolutionCleanup.needs_sweep(after_first) is False
        assert cleaner.sweep(object()) == 0
        assert svc.get_run(run["id"])["revision"] == after_first["revision"]

    def test_evaluate_and_mutations_refuse_run_while_cleanup_stage_is_active(self):
        svc, evaluator, probe, _, _log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        claimed = svc.record_cleanup(
            run["id"], run["revision"], run["manifest"], stage="cleanup"
        )
        with pytest.raises(ConflictError, match="Cleanup is in progress"):
            evaluator.prepare(claimed["id"], claimed["revision"], GOLD)
        with pytest.raises(ConflictError, match="Cleanup is in progress"):
            EvolutionPipeline(svc, probe).assess(claimed["id"], claimed["revision"])

    @staticmethod
    def _abandon_claim(svc, run_id):
        """Age the run's cleanup claim past the stale window."""
        svc._store.runs[run_id]["updated_at"] = (
            datetime.now(timezone.utc)
            - timedelta(seconds=svc.CLEANUP_CLAIM_STALE_AFTER_S + 5)
        ).isoformat()
        return svc.get_run(run_id)

    def test_stale_cleanup_claim_can_be_cleaned_up_again(self):
        svc, evaluator, probe, _, log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        claimed = svc.record_cleanup(
            run["id"], run["revision"], run["manifest"], stage="cleanup"
        )
        cleaner = EvolutionCleanup(svc, evaluator._builder)
        with pytest.raises(ConflictError, match="already in progress"):
            cleaner.cleanup_run(object(), claimed["id"])  # a live claim still blocks
        self._abandon_claim(svc, claimed["id"])
        out = cleaner.cleanup_run(object(), claimed["id"])
        assert out["relations_left"] == [] and len(out["dropped"]) == 12
        after = svc.get_run(claimed["id"])
        assert after["stage"] == "" and after["status"] == "EVALUATED"

    def test_stale_claim_on_a_cleanup_failed_run_returns_to_cleanup_failed(self):
        svc, evaluator, probe, _, _log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        claimed = svc.record_cleanup(
            run["id"],
            run["revision"],
            run["manifest"],
            status=RunStatus.CLEANUP_FAILED.value,
            stage="cleanup",
        )
        stale = self._abandon_claim(svc, claimed["id"])
        assert EvolutionService.resting_stage(stale) == "cleanup_failed"
        EvolutionCleanup(svc, evaluator._builder).cleanup_run(object(), stale["id"])
        assert svc.get_run(stale["id"])["stage"] == "cleanup_failed"

    def test_stale_claim_is_swept_and_unblocks_mutations(self):
        svc, evaluator, probe, _, _log = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
        leftover = run["manifest"]["builds"][0]["data_table"]
        claimed = svc.record_cleanup(
            run["id"],
            run["revision"],
            {**run["manifest"], "relations_left": [leftover]},
            stage="cleanup",
        )
        cleaner = EvolutionCleanup(svc, evaluator._builder)
        assert EvolutionCleanup.needs_sweep(claimed) is False  # live claim
        stale = self._abandon_claim(svc, claimed["id"])
        assert EvolutionService.cleanup_claim_active(stale) is False
        assert EvolutionCleanup.needs_sweep(stale) is True
        assert cleaner.sweep(object()) == 1
        after = svc.get_run(stale["id"])
        assert after["stage"] == "" and after["manifest"]["relations_left"] == []

    def test_unreadable_claim_time_counts_as_live(self):
        run = {"stage": "cleanup", "updated_at": ""}
        assert EvolutionService.cleanup_claim_active(run) is True
        run["updated_at"] = "not a date"
        assert EvolutionService.cleanup_claim_active(run) is True

    def test_interrupted_retry_carries_forward_undropped_candidate_arm(self):
        svc, evaluator, probe, _, _log = _world()
        run = _proposed(svc, probe)
        cand_data = f"cat.reg.triplestore_evosupplychain__evo{run['id'][:8]}c_V1_data"
        prior_builds = [
            {
                "arm": "parent",
                "data_table": f"cat.reg.triplestore_evosupplychain__evo{run['id'][:8]}p_V1_data",
            },
            {"arm": "candidate", "data_table": cand_data},
        ]
        run = svc.update(
            run["id"],
            run["revision"],
            {
                "status": "INTERRUPTED",
                "manifest": {**run["manifest"], "builds": prior_builds},
            },
        )
        # Retry records only the parent arm before failing; candidate must stay tracked.
        evaluator._record_builds(run["id"], [prior_builds[0]])
        after = svc.get_run(run["id"])
        assert cand_data in after["manifest"].get("relations_left", [])


class TestOutcomes:
    def _q(self, parent, cand, gold, role="protected"):
        def arm(status, ids, truncated=False):
            return {"status": status, "ids": ids, "truncated": truncated}

        return {
            "parent": arm(*parent),
            "candidate": arm(*cand),
            "expected_ids": gold,
            "role": role,
        }

    @pytest.mark.parametrize(
        "parent,cand,gold,outcome",
        [
            (("answered", ["a"]), ("answered", ["b"]), ["a"], "regressed"),
            (("answered", ["a"]), ("answered", ["a"]), ["a"], "unchanged"),
            (("answered", ["x"]), ("answered", ["a"]), ["a"], "fixed"),
            (("answered", ["x"]), ("answered", ["y"]), ["a"], "still_broken"),
            (("answered", ["a"]), ("answered", ["b"]), None, "regressed"),
            (("unresolved", []), ("answered", ["b"]), None, "new_answer"),
            (("unresolved", []), ("unresolved", []), None, "unchanged"),
            (("error", []), ("answered", ["a"]), ["a"], "inconclusive"),
            (("answered", ["a"], True), ("answered", ["a"]), ["a"], "inconclusive"),
        ],
    )
    def test_outcome_table(self, parent, cand, gold, outcome):
        assert EvaluationService._outcome(self._q(parent, cand, gold)) == outcome

    def test_regression_fails_even_when_target_is_fixed(self):
        questions = [
            {"role": "target", "outcome": "fixed"},
            {"role": "protected", "outcome": "regressed"},
        ]
        reasons = []
        assert EvaluationService._decide(questions, reasons) == Decision.FAIL.value
        assert reasons == ["protected_question_regressed"]


class TestPrepare:
    def test_needs_a_validated_proposal(self):
        svc, evaluator, probe, *_ = _world()
        run = svc.create_run("1", ACME, question="q", owner="o", idempotency_key="x")
        with pytest.raises(ConflictError):
            evaluator.prepare(*_ids(run), GOLD)
        run = EvolutionPipeline(svc, probe).assess(*_ids(run))
        bad = [
            {
                "op": "add_relationship",
                "target": {"name": "x"},
                "params": {"uri": "u:x", "domain": "OrderLine", "range": "Nope"},
            }
        ]
        run = EvolutionPipeline(svc, probe).propose(run["id"], run["revision"], bad)
        with pytest.raises(ValidationError):
            evaluator.prepare(*_ids(run), GOLD)

    def test_needs_an_expected_answer(self):
        svc, evaluator, probe, *_ = _world()
        with pytest.raises(ValidationError):
            evaluator.prepare(*_ids(_proposed(svc, probe)), {})

    def test_unknown_gold_question(self):
        svc, evaluator, probe, *_ = _world()
        with pytest.raises(NotFoundError):
            evaluator.prepare(
                *_ids(_proposed(svc, probe)), {**GOLD, "target_question_id": "nope"}
            )

    def test_gold_table_name_is_validated(self):
        svc, evaluator, probe, *_ = _world()
        with pytest.raises(ValidationError):
            evaluator.prepare(
                *_ids(_proposed(svc, probe)), {**GOLD, "gold_table": "x; DROP TABLE t"}
            )

    def test_too_many_checks(self):
        svc, evaluator, probe, *_ = _world()
        checks = [{"intent": ACME_PRODUCTS}] * 21
        with pytest.raises(ValidationError):
            evaluator.prepare(*_ids(_proposed(svc, probe)), {**GOLD, "checks": checks})

    def test_access_is_checked_as_the_caller(self):
        svc, evaluator, probe, *_ = _world()
        run = _proposed(svc, probe)
        evaluator._probe = MemorySourceProbe(denied=["suppliers"])
        with pytest.raises(SourceAccessDenied):
            evaluator.prepare(*_ids(run), {"expected_ids": ["O1"]})

    def test_source_tables_cover_entities_and_mapping_sql(self):
        sl = variant_document("broken_mapping")["versions"]["1"]
        tables = source_tables(sl["ontology"], sl["assignment"])
        assert "cat.fix.order_lines" in tables and "cat.fix.suppliers" in tables


def _passed():
    svc, evaluator, probe, registry, log = _world()
    run = _evaluate(evaluator, svc, _proposed(svc, probe), GOLD)
    assert run["evaluation"]["decision"] == "PASS"
    return svc, registry, probe, run


class TestAccept:
    def test_creates_one_draft_version_with_the_evidence_link(self):
        svc, registry, probe, run = _passed()
        before = copy.deepcopy(registry.documents["1"])
        out = VersionAllocator(svc, registry, probe).accept(*_ids(run))
        assert out["created"] is True and out["version"] == "2"
        assert registry.documents["1"] == before
        doc = registry.documents["2"]
        assert doc["info"]["status"] == "DRAFT"
        link = doc["info"]["evolution"]
        assert link["run_id"] == run["id"] and link["decision"] == "PASS"
        names = [p["name"] for p in doc["versions"]["2"]["ontology"]["properties"]]
        assert "hasProduct" in names
        assert ("copy_documents", "1", "2") in registry.writes
        again = VersionAllocator(svc, registry, probe).accept(*_ids(out["run"]))
        assert again["created"] is False and again["version"] == "2"
        assert set(registry.documents) == {"1", "2"}

    def test_only_pass_can_be_accepted(self):
        svc, evaluator, probe, *_ = _world()
        run = _evaluate(evaluator, svc, _proposed(svc, probe), {"expected_ids": ["O9"]})
        with pytest.raises(ValidationError):
            VersionAllocator(svc, svc.registry, probe).accept(*_ids(run))

    def test_tampered_candidate_is_refused(self):
        svc, registry, probe, run = _passed()
        cand = copy.deepcopy(run["candidate"])
        cand["ontology"]["properties"].pop()
        run = svc.update(*_ids(run), {"candidate": cand})
        with pytest.raises(ConflictError):
            VersionAllocator(svc, registry, probe).accept(*_ids(run))

    def test_access_is_rechecked(self):
        svc, registry, _probe, run = _passed()
        with pytest.raises(SourceAccessDenied):
            VersionAllocator(
                svc, registry, MemorySourceProbe(denied=["products"])
            ).accept(*_ids(run))

    def test_document_copy_failure_is_reported_not_raised(self, monkeypatch):
        svc, registry, probe, run = _passed()
        monkeypatch.setattr(registry, "copy_version_documents", lambda *a: 1 / 0)
        out = VersionAllocator(svc, registry, probe).accept(*_ids(run))
        assert out["created"] and out["documents"]


class TestReviewLink:
    def _accepted(self):
        svc, registry, probe, run = _passed()
        VersionAllocator(svc, registry, probe).accept(*_ids(run))
        return registry.documents["2"]

    def test_review_meta_carries_the_evaluation(self):
        meta = EvolutionReviewLink.review_meta(self._accepted(), "2")
        assert meta["evolution"]["decision"] == "PASS"
        assert len(meta["evolution"]["evaluation_hash"]) == 64

    def test_edit_after_evaluation_blocks_submission(self):
        doc = self._accepted()
        doc["versions"]["2"]["ontology"]["classes"].pop()
        with pytest.raises(ValidationError):
            EvolutionReviewLink.review_meta(doc, "2")

    def test_ordinary_versions_are_unaffected(self):
        assert EvolutionReviewLink.review_meta(variant_document("base"), "1") == {}


class TestCandidateBuilder:
    def _builder(self, log, **kw):
        return CandidateBuilder(
            None,
            {"registry": {"catalog": "cat"}},
            task_manager=get_task_manager(),
            builder_factory=lambda d: FakeGraphBuilder(d, log, **kw),
        )

    def _run(self):
        svc, _evaluator, probe, *_ = _world()
        return _proposed(svc, probe)

    def test_arm_domains_are_isolated_and_renamed(self):
        doc = variant_document("base")
        before = copy.deepcopy(doc)
        run = self._run()
        b = self._builder([])
        parent = b.arm_domain(doc, run, "parent", "EvoSupplyChain")
        cand = b.arm_domain(doc, run, "candidate", "EvoSupplyChain")
        assert doc == before
        assert parent.info["name"] == f"EvoSupplyChain__evo{run['id'][:8]}p"
        assert cand.info["name"].endswith("c")
        assert parent.info["graph_cache_enabled"] is False
        assert "hasProduct" not in [p["name"] for p in parent.ontology["properties"]]
        assert "hasProduct" in [p["name"] for p in cand.ontology["properties"]]
        assert cand.get_r2rml()

    def test_candidate_arm_needs_a_candidate(self):
        run = {**self._run(), "candidate": {}}
        with pytest.raises(ValidationError):
            self._builder([]).arm_domain(
                variant_document("base"), run, "candidate", "F"
            )
        with pytest.raises(ValidationError):
            CandidateBuilder.arm_name("x", "abc", "other")

    def test_refuses_an_ontology_only_version(self):
        doc = variant_document("base")
        doc["info"]["graph_backend"] = "none"
        b = self._builder([])
        domain = b.arm_domain(doc, self._run(), "parent", "F")
        with pytest.raises(ValidationError):
            b.build(domain, "abcdef123456", "parent")

    def test_failed_build_raises(self):
        b = self._builder([], fail=True)
        domain = b.arm_domain(variant_document("base"), self._run(), "parent", "F")
        with pytest.raises(InfrastructureError):
            b.build(domain, "abcdef123456", "parent")

    def test_refuses_a_name_that_is_not_run_owned(self):
        b = self._builder([])
        domain = b.arm_domain(variant_document("base"), self._run(), "parent", "F")
        domain.info["name"] = "EvoSupplyChain"
        with pytest.raises(ValidationError):
            b.build(domain, "abcdef123456", "parent")

    def test_drop_touches_only_run_owned_relations(self):
        log = []
        builds = [
            {
                "view_table": "c.s.triplestore_x__evoabcdef12p_V1",
                "data_table": "c.s.triplestore_x__evoabcdef12p_V1_data",
                "inferred_table": "c.s.triplestore_x__evoabcdef12p_V1_inferred",
                "overrides_table": "c.s.triplestore_x__evoabcdef12p_V1_overrides",
                "asserted_view": "c.s.triplestore_x__evoabcdef12p_V1_asserted",
                "graph_view": "c.s.triplestore_x__evoabcdef12p_V1_graph",
            },
            {
                "data_table": "c.s.triplestore_x_V1_data",
                "graph_view": "c.s.other",
                # Wrong catalog/schema must never be dropped even with an __evo leaf.
                "view_table": "other_cat.s.triplestore_x__evoabcdef12p_V1",
                "inferred_table": "c.other_sch.triplestore_x__evoabcdef12p_V1_inferred",
            },
        ]
        builder = CandidateBuilder(
            None,
            {"registry": {"catalog": "c", "schema": "s"}},
            task_manager=get_task_manager(),
            builder_factory=lambda d: FakeGraphBuilder(d, log),
        )
        dropped, left = builder.drop_manifest(object(), builds)
        assert len(dropped) == 6
        assert sorted(left) == [
            "c.other_sch.triplestore_x__evoabcdef12p_V1_inferred",
            "other_cat.s.triplestore_x__evoabcdef12p_V1",
            "other_cat.s.triplestore_x__evoabcdef12p_V1_asserted",
            "other_cat.s.triplestore_x__evoabcdef12p_V1_overrides",
        ]
        kinds = {fqn: kind for _, fqn, kind in log}
        assert kinds["c.s.triplestore_x__evoabcdef12p_V1_data"] == "table"
        assert kinds["c.s.triplestore_x__evoabcdef12p_V1_overrides"] == "table"
        assert kinds["c.s.triplestore_x__evoabcdef12p_V1_graph"] == "view"
        assert kinds["c.s.triplestore_x__evoabcdef12p_V1_asserted"] == "view"
        assert "c.s.triplestore_x_V1_data" not in kinds
        assert "other_cat.s.triplestore_x__evoabcdef12p_V1" not in kinds
        assert "c.other_sch.triplestore_x__evoabcdef12p_V1_inferred" not in kinds

    def test_real_delta_builder_drop_failure_surfaces_in_remaining(self):
        from back.core.graphdb.delta.Builder import Builder as DeltaBuilder

        class _DeniedClient:
            def execute_statement(self, sql):
                raise RuntimeError("PERMISSION_DENIED on DROP")

        fqn = "c.s.triplestore_x__evoabcdef12p_V1_data"
        builder = CandidateBuilder(
            None,
            {"registry": {"catalog": "c", "schema": "s"}},
            builder_factory=lambda d: DeltaBuilder(d, None, client=_DeniedClient()),
        )
        dropped, left = builder.drop_manifest(object(), [{"data_table": fqn}])
        assert dropped == []
        assert left == [fqn]

    @pytest.mark.parametrize(
        "fqn,expected",
        [
            ("c.s.triplestore_x__evoabcdef12p_V1", True),
            ("c.s.triplestore_x__evoabcdef12c_V12_data", True),
            ("c.s.triplestore_x__evoabcdef12c_V12_overrides", True),
            ("c.s.triplestore_x__evoabcdef12c_V12_asserted", True),
            ("c.s.triplestore_x__evoabcdef12p_V1_extra", False),
            ("c.s.prefix_triplestore_x__evoabcdef12p_V1", False),
            ("triplestore_x__evoabcdef12p_V1", False),
            ("c.s.triplestore_x__evoabcdef12x_V1", False),
        ],
    )
    def test_is_owned_uses_anchored_fullmatch(self, fqn, expected):
        assert CandidateBuilder.is_owned(fqn) is expected

    def test_drop_manifest_refuses_when_namespace_unverified(self):
        log = []
        builds = [{"data_table": "c.s.triplestore_x__evoabcdef12p_V1_data"}]
        builder = CandidateBuilder(
            None, {}, builder_factory=lambda d: FakeGraphBuilder(d, log)
        )
        dropped, left = builder.drop_manifest(object(), builds)
        assert dropped == []
        assert left == ["c.s.triplestore_x__evoabcdef12p_V1_data"]
        assert log == []


class TestArmSqlQueryDefaults:
    def test_missing_store_raises(self, monkeypatch):
        import back.core.graphdb as graphdb

        monkeypatch.setattr(graphdb, "get_graphdb", lambda d, s: None)
        with pytest.raises(InfrastructureError):
            ArmSqlQuery(_base_domain(), None)

    def test_store_and_table_come_from_the_arm(self, monkeypatch):
        import back.core.graphdb as graphdb
        from back.objects.digitaltwin import TwinGraphAccess

        store = type("S", (), {"execute_query": lambda self, sql: []})()
        monkeypatch.setattr(graphdb, "get_graphdb", lambda d, s: store)
        monkeypatch.setattr(
            TwinGraphAccess, "graph_query_table", staticmethod(lambda *a, **k: "c.s.g")
        )
        assert ArmSqlQuery(_base_domain(), None).table == "c.s.g"
