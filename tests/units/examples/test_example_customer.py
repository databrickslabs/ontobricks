"""Checks on the shipped ``examples/example_customer`` folder.

Covers the ``.obx`` content (workspace-independent, mapping consistent with the
generated tables), the rebuild script, the install helpers and ``install.sh``.
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
EXAMPLE_DIR = REPO_ROOT / "examples" / "example_customer"
OBX_PATH = EXAMPLE_DIR / "example_customer.obx"
INSTALL_SH = EXAMPLE_DIR / "install.sh"

_SQL_WORDS = {"select", "distinct", "concat", "as", "from", "where", "is", "not", "null", "and"}


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def generate_data():
    return _load("example_generate_data", EXAMPLE_DIR / "data" / "generate_data.py")


@pytest.fixture(scope="module")
def helpers():
    return _load("example_install_helpers", EXAMPLE_DIR / "_install_helpers.py")


@pytest.fixture(scope="module")
def build_script():
    return _load("example_build_obx", EXAMPLE_DIR / "build_example_obx.py")


@pytest.fixture(scope="module")
def envelope():
    return json.loads(OBX_PATH.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def version_doc(envelope):
    return envelope["domains"][0]["versions"]["1"]


# ---------------------------------------------------------------- shipped .obx


def test_obx_is_accepted_by_the_importer_format(envelope):
    from back.objects.registry import obx_format

    loaded = obx_format.load(envelope)
    assert [d["name"] for d in loaded["domains"]] == ["example_customer"]


def test_obx_has_one_draft_version(envelope):
    domain = envelope["domains"][0]
    assert list(domain["versions"]) == ["1"]
    doc = domain["versions"]["1"]
    assert doc["info"]["status"] == "DRAFT"
    assert doc["info"]["name"] == "ExampleCustomer"


def test_obx_keeps_ontology_mapping_layout_and_data_sources(version_doc):
    assert set(version_doc["versions"]["1"]) == {
        "ontology", "assignment", "design_layout", "metadata"
    }


@pytest.mark.parametrize(
    "marker",
    [
        "benoit_cayla", "Cust360Auto", "cust360auto", "bcayla", ".cloud.databricks.com",
        "llm_endpoint", "simulation", "knowledge_pages", "job_id",
    ],
)
def test_obx_has_no_workspace_specific_content(marker):
    assert marker not in OBX_PATH.read_text(encoding="utf-8")


def test_obx_uses_catalog_and_schema_tokens(version_doc):
    text = json.dumps(version_doc)
    assert "{{CATALOG}}.{{SCHEMA}}." in text
    # every fully-qualified table reference is tokenised
    assert not re.search(r"FROM\s+(?!\{\{)\w+\.\w+\.\w+", text)


def test_obx_references_the_example_uc_functions(version_doc):
    classes = {c["name"]: c for c in version_doc["versions"]["1"]["ontology"]["classes"]}
    customer = classes["Customer"]
    assert [a["fullName"] for a in customer["actions"]] == [
        "{{CATALOG}}.{{SCHEMA}}.customer_churn_risk"
    ]
    assert [v["fullName"] for v in customer["virtualAttributes"]] == [
        "{{CATALOG}}.{{SCHEMA}}.customer_data_quality_kpis"
    ]
    for cls in classes.values():
        assert "dashboard" not in cls
        for item in (cls.get("actions") or []) + (cls.get("virtualAttributes") or []):
            assert item["catalog"] == "{{CATALOG}}" and item["schema"] == "{{SCHEMA}}"


def test_obx_data_sources_list_the_metric_views_and_view(version_doc):
    tables = version_doc["versions"]["1"]["metadata"]["tables"]
    names = {t["name"] for t in tables}
    assert {"call_metrics", "invoice_metrics", "subscription_metrics", "vw_customer_360"} <= names
    assert all(t["full_name"].startswith("{{CATALOG}}.{{SCHEMA}}.") for t in tables)
    assert all("select_error" not in t for t in tables)


# ---------------------------------------------------------------- UC objects

UC_OBJECTS = {
    "functions/customer_churn_risk": "CREATE OR REPLACE FUNCTION",
    "functions/customer_data_quality_kpis": "CREATE OR REPLACE FUNCTION",
    "metric_views/call_metrics": "WITH METRICS",
    "metric_views/invoice_metrics": "WITH METRICS",
    "metric_views/subscription_metrics": "WITH METRICS",
    "views/vw_customer_360": "CREATE OR REPLACE VIEW",
}


@pytest.fixture(scope="module")
def uc_objects():
    return _load("example_create_uc_objects", EXAMPLE_DIR / "data" / "create_uc_objects.py")


def test_uc_objects_cover_everything_the_ontology_references(uc_objects):
    found = {name for name, _ in uc_objects.collect_statements()}
    assert found == set(UC_OBJECTS)
    for name, path in uc_objects.collect_statements():
        text = path.read_text(encoding="utf-8")
        assert UC_OBJECTS[name] in text
        assert "{{CATALOG}}.{{SCHEMA}}." in text
        assert "benoit_cayla" not in text
        # no unqualified or foreign three-part table reference
        assert not re.search(r"(?:FROM|JOIN)\s+(?!\{\{)\w+\.\w+\.\w+", text)


def test_uc_objects_only_read_generated_tables(uc_objects, generate_data):
    tables = set(generate_data.TABLE_SCHEMAS)
    for _, path in uc_objects.collect_statements():
        text = path.read_text(encoding="utf-8")
        for ref in re.findall(r"\{\{SCHEMA\}\}\.(\w+)", text):
            assert ref in tables | {name.split("/")[1] for name in UC_OBJECTS}, ref
        for ref in re.findall(r"(?:FROM|JOIN|source:)\s+\{\{CATALOG\}\}\.\{\{SCHEMA\}\}\.(\w+)", text):
            assert ref in tables, ref


def test_uc_objects_render_and_reject_unsafe_identifiers(uc_objects):
    assert uc_objects.render("{{CATALOG}}.{{SCHEMA}}.t", "main", "ex") == "main.ex.t"
    with pytest.raises(ValueError):
        uc_objects.render("{{CATALOG}}", "a-b", "ok")


def test_uc_objects_main_requires_connection_settings(uc_objects, monkeypatch, capsys):
    for var in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "DATABRICKS_SQL_WAREHOUSE_ID"):
        monkeypatch.delenv(var, raising=False)
    assert uc_objects.main(["--catalog", "main"]) == 1
    assert "needs --host" in capsys.readouterr().err


def test_obx_ontology_uses_the_new_base_uri(version_doc):
    ontology = version_doc["versions"]["1"]["ontology"]
    assert ontology["base_uri"] == "https://databricks-ontology.com/ExampleCustomer#"


def _select_columns(sql: str) -> set:
    select = re.split(r"\bFROM\b", sql, maxsplit=1)[0]
    select = re.sub(r"'[^']*'", "", select)
    select = re.sub(r"\bAS\s+`?\w+`?", "", select, flags=re.I)
    words = {w.lower() for w in re.findall(r"[A-Za-z_][A-Za-z_0-9]*", select)}
    return words - _SQL_WORDS


def test_mapping_sql_only_uses_generated_tables_and_columns(version_doc, generate_data):
    assignment = version_doc["versions"]["1"]["assignment"]
    schemas = {t: {c for c, _ in cols} for t, cols in generate_data.TABLE_SCHEMAS.items()}
    checked = 0
    for item in assignment["entities"] + assignment["relationships"]:
        sql = item.get("sql_query") or ""
        if not sql:
            continue
        match = re.search(r"FROM\s+\{\{CATALOG\}\}\.\{\{SCHEMA\}\}\.(\w+)", sql)
        assert match, sql
        table = match.group(1)
        assert table in schemas, f"{table} is not created by generate_data.py"
        unknown = _select_columns(sql) - schemas[table] - {"id", "label", "source_id", "target_id"}
        assert not unknown, f"{table}: unknown columns {unknown}"
        checked += 1
    assert checked >= 20


# ---------------------------------------------------------------- build script


def _source_export(tmp_path: Path) -> Path:
    doc = {
        "info": {
            "name": "Src",
            "author": "someone",
            "status": "VALIDATED",
            "description": "d",
            "llm_endpoint": "my.cat.endpoint",
            "knowledge_pages": [{"name": "p"}],
            "review_quorum": 2,
        },
        "versions": {
            "5": {
                "ontology": {
                    "name": "cust360auto",
                    "base_uri": "https://databricks-ontology.com/Cust360Auto#",
                    "classes": [
                        {
                            "name": "Customer",
                            "uri": "https://databricks-ontology.com/Cust360Auto#Customer",
                            "dashboard": "https://ws.example.com/embed/dashboardsv3/abc",
                            "actions": [
                                {"fullName": "mycat.sch.fn", "catalog": "mycat", "schema": "sch"},
                                {"kind": "job", "job_id": 7, "fullName": "job:7"},
                            ],
                            "virtualAttributes": [{"fullName": "mycat.sch.kpi"}],
                            "dataset": {
                                "catalog": "mycat",
                                "schema": "sch",
                                "fullName": "mycat.sch.customer",
                            },
                        }
                    ],
                },
                "assignment": {
                    "entities": [
                        {
                            "catalog": "mycat",
                            "schema": "sch",
                            "table": "customer",
                            "sql_query": "SELECT customer_id AS ID FROM mycat.sch.customer",
                        }
                    ],
                    "relationships": [],
                },
                "design_layout": {"map": {}},
                "metadata": {
                    "tables": [{"full_name": "mycat.sch.customer", "select_error": "boom"}]
                },
                "simulations": [{"id": 1}],
            }
        },
    }
    path = tmp_path / "full.obx"
    path.write_text(
        json.dumps({"format_version": 1, "domains": [{"name": "cust360auto", "versions": {"5": doc}}]}),
        encoding="utf-8",
    )
    return path


def test_build_renames_tokenises_and_strips(build_script, tmp_path):
    out = build_script.build(_source_export(tmp_path))
    domain = out["domains"][0]
    assert domain["name"] == "example_customer"
    doc = domain["versions"]["1"]
    assert doc["info"]["name"] == "ExampleCustomer"
    assert doc["info"]["status"] == "DRAFT"
    assert "llm_endpoint" not in doc["info"] and "knowledge_pages" not in doc["info"]
    payload = doc["versions"]["1"]
    assert set(payload) == {"ontology", "assignment", "design_layout", "metadata"}
    cls = payload["ontology"]["classes"][0]
    # function-backed entries of the example schema stay (tokenised); jobs and the dashboard go
    assert [a["fullName"] for a in cls["actions"]] == ["{{CATALOG}}.{{SCHEMA}}.fn"]
    assert [v["fullName"] for v in cls["virtualAttributes"]] == ["{{CATALOG}}.{{SCHEMA}}.kpi"]
    assert "dashboard" not in cls
    assert payload["metadata"]["tables"] == [{"full_name": "{{CATALOG}}.{{SCHEMA}}.customer"}]
    assert cls["dataset"] == {
        "catalog": "{{CATALOG}}",
        "schema": "{{SCHEMA}}",
        "fullName": "{{CATALOG}}.{{SCHEMA}}.customer",
    }
    entity = payload["assignment"]["entities"][0]
    assert entity["sql_query"] == "SELECT customer_id AS ID FROM {{CATALOG}}.{{SCHEMA}}.customer"
    assert entity["catalog"] == "{{CATALOG}}" and entity["schema"] == "{{SCHEMA}}"
    assert payload["ontology"]["base_uri"] == "https://databricks-ontology.com/ExampleCustomer#"


def test_build_fails_when_the_context_is_missing(build_script, tmp_path):
    with pytest.raises(build_script.BuildError, match="not found"):
        build_script.build(_source_export(tmp_path), folder="other")


# ---------------------------------------------------------------- helpers


def test_render_replaces_tokens(helpers):
    assert helpers.render("{{CATALOG}}.{{SCHEMA}}.t", "main", "ex") == "main.ex.t"


@pytest.mark.parametrize("catalog,schema", [("a-b", "ok"), ("ok", "x; DROP"), ("", "ok")])
def test_render_rejects_non_identifiers(helpers, catalog, schema):
    with pytest.raises(ValueError):
        helpers.render("{{CATALOG}}", catalog, schema)


def test_helpers_agree_with_the_server_seeder(helpers):
    from back.objects.registry.ExampleSeeder import ExampleSeeder

    text = OBX_PATH.read_text(encoding="utf-8")
    assert helpers.render(text, "main", "ex") == ExampleSeeder.render_tokens(text, "main", "ex")


def test_context_exists_and_json_get(helpers):
    payload = {"domains": [{"name": "a"}, {"name": "example_customer"}], "x": {"y": 3}}
    assert helpers.context_exists(payload, "example_customer")
    assert not helpers.context_exists(payload, "nope")
    assert helpers.json_get(payload, "x.y") == "3"
    assert helpers.json_get(payload, "x.z") == ""


# ---------------------------------------------------------------- generate_data


def test_generate_data_declares_the_ten_tables(generate_data):
    assert generate_data.TABLE_ORDER == [
        "customer", "contract", "subscription", "meter", "meter_reading",
        "invoice", "payment", "call", "claim", "interaction",
    ]


def test_generate_data_rejects_unsafe_identifiers(generate_data):
    with pytest.raises(SystemExit):
        generate_data._validate_identifier("catalog", "x; DROP TABLE")
    assert generate_data._validate_identifier("schema", "example_customer") == "example_customer"


def test_generate_data_inlines_escaped_sql_literals(generate_data):
    sql = generate_data._build_insert_sql(
        "c.s.t",
        ["a", "b", "c", "d"],
        [{"a": "O'Brien\\x", "b": None, "c": 1.5, "d": "true"}],
    )
    assert sql == "INSERT INTO c.s.t (a, b, c, d) VALUES ('O''Brien\\\\x', NULL, 1.5, 'true')"
    assert "%s" not in sql and "?" not in sql


def test_generate_data_builds_one_row_per_record(generate_data):
    rows = [{"a": i} for i in range(3)]
    sql = generate_data._build_insert_sql("c.s.t", ["a"], rows)
    assert sql.endswith("VALUES (0), (1), (2)")


# ---------------------------------------------------------------- install.sh


def test_install_script_is_executable_and_parses():
    assert INSTALL_SH.stat().st_mode & stat.S_IXUSR
    subprocess.run(["bash", "-n", str(INSTALL_SH)], check=True)


def _run_install(args, env_extra=None, path_prefix=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DATABRICKS", "EXAMPLE_", "REGISTRY_"))}
    env.update(env_extra or {})
    if path_prefix:
        env["PATH"] = f"{path_prefix}{os.pathsep}{env['PATH']}"
    return subprocess.run(
        ["bash", str(INSTALL_SH), *args], capture_output=True, text=True, env=env, timeout=60
    )


def test_install_dry_run_prints_the_plan():
    res = _run_install(["myapp", "--catalog", "main", "--schema", "ex", "--warehouse", "w1", "--dry-run"])
    assert res.returncode == 0, res.stderr
    assert "main.ex" in res.stdout and "myapp" in res.stdout and "dry run" in res.stdout


def test_install_dry_run_lists_uc_objects_unless_skipped():
    args = ["myapp", "--catalog", "main", "--warehouse", "w1", "--dry-run"]
    assert "UC objects" in _run_install(args).stdout
    skipped = _run_install([*args, "--no-uc-objects"])
    assert skipped.returncode == 0 and "UC objects" not in skipped.stdout


def test_install_rejects_unsafe_catalog():
    res = _run_install(["myapp", "--catalog", "a-b", "--dry-run"])
    assert res.returncode != 0
    assert "[A-Za-z0-9_]+" in res.stderr


def test_install_rejects_conflicting_modes():
    res = _run_install(["myapp", "--catalog", "main", "--no-data", "--data-only", "--dry-run"])
    assert res.returncode != 0


def _fake_bin(tmp_path: Path, *, domains: dict, import_code: str = "200") -> Path:
    """Fake ``databricks`` and ``curl`` that record the calls they receive."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    (bin_dir / "databricks").write_text(
        "#!/usr/bin/env bash\n"
        f'echo "databricks $*" >> "{log}"\n'
        'case "$*" in\n'
        '  *"auth token"*) echo \'{"access_token":"tok123"}\' ;;\n'
        '  *"apps get"*) echo \'{"url":"https://app.example.com"}\' ;;\n'
        '  *) echo "{}" ;;\n'
        "esac\n"
    )
    (bin_dir / "curl").write_text(
        "#!/usr/bin/env bash\n"
        f'echo "curl $*" >> "{log}"\n'
        'out=""; url=""\n'
        'while [[ $# -gt 0 ]]; do case "$1" in -o) out="$2"; shift 2;; http*) url="$1"; shift;; *) shift;; esac; done\n'
        'case "$url" in\n'
        f'  */settings/registry/domains) echo \'{json.dumps(domains)}\' > "$out"; echo 200 ;;\n'
        f'  */settings/registry/import) echo \'{{"success":true,"message":"Imported 1 version(s)","errors":[]}}\' > "$out"; echo {import_code} ;;\n'
        "esac\n"
    )
    for name in ("databricks", "curl"):
        (bin_dir / name).chmod(0o755)
    return bin_dir


def test_install_imports_the_context_when_missing(tmp_path):
    bin_dir = _fake_bin(tmp_path, domains={"domains": []})
    res = _run_install(
        ["myapp", "--catalog", "main", "--schema", "ex", "--no-data"], path_prefix=str(bin_dir)
    )
    assert res.returncode == 0, res.stderr + res.stdout
    calls = (tmp_path / "calls.log").read_text()
    assert "registry/import" in calls and "Authorization: Bearer tok123" in calls
    # double-submit CSRF: header and cookie carry the same non-empty value
    header = re.search(r"X-CSRF-Token: (\w+)", calls)
    assert header and f"csrf_token={header.group(1)}" in calls
    assert "add_missing" in calls
    assert "Imported 1 version" in res.stdout


def test_install_leaves_an_existing_context_alone(tmp_path):
    bin_dir = _fake_bin(tmp_path, domains={"domains": [{"name": "example_customer"}]})
    res = _run_install(
        ["myapp", "--catalog", "main", "--schema", "ex", "--no-data"], path_prefix=str(bin_dir)
    )
    assert res.returncode == 0, res.stderr + res.stdout
    assert "already exists" in res.stdout
    assert "registry/import" not in (tmp_path / "calls.log").read_text()


def test_install_reports_a_refused_import(tmp_path):
    bin_dir = _fake_bin(tmp_path, domains={"domains": []}, import_code="403")
    res = _run_install(
        ["myapp", "--catalog", "main", "--schema", "ex", "--no-data"], path_prefix=str(bin_dir)
    )
    assert res.returncode != 0
    assert "admin" in res.stderr
