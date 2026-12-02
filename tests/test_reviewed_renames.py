import copy
import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

import sql_impact_analyzer as sia


RENAME = {"kind": "rename_column", "column": "amount", "new_column": "order_amount"}
JOIN = (
    "SELECT amount, amount * 2 FROM {outcatalog}.{schema}.orders o "
    "JOIN {outcatalog}.{schema}.customers c ON o.id = c.id;"
)


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    storage = tmp_path / "driver_temp"
    storage.mkdir()
    monkeypatch.setattr(sia.tempfile, "tempdir", str(storage))
    return repo, storage


def analyze(repo, **kwargs):
    return sia.run_impact_analysis(
        str(repo), "main.sales.orders", kwargs.pop("operations", RENAME),
        include_lineage=False, verbose=False, **kwargs,
    )


def test_full_preview_and_apply_use_identical_edits_without_a_second_review_gate(workspace, monkeypatch):
    repo, storage = workspace
    query = repo / "q.sql"
    query.write_text(JOIN, encoding="utf-8")
    preview = analyze(repo)
    assert preview.rename_policy == "reviewed"
    assert preview.summary()["manual_review"] == 0
    assert preview.summary()["included_flagged_references"] == 2
    assert preview.summary()["pending_auto_matches"] == 2
    assert preview.review_summary() == []
    assert preview.impact_rows()[0]["after"] == JOIN.replace("amount", "order_amount")
    assert preview.impact_rows()[0]["status"] == "planned"
    assert query.read_text(encoding="utf-8") == JOIN
    assert not list(storage.iterdir())

    def no_rescan(*args, **kwargs):
        raise AssertionError("Applying a reviewed plan must not discover different edits.")

    monkeypatch.setattr(sia, "scan_repository", no_rescan)
    monkeypatch.setattr(sia, "load_table_metadata", no_rescan)
    applied = analyze(repo, apply=True, reviewed_plan=preview)
    assert not applied.errors
    assert applied.plan_id == preview.plan_id
    assert applied.applied_matches == 2
    assert applied.summary()["manual_review"] == 0
    assert applied.review_summary() == []
    assert query.read_text(encoding="utf-8") == preview.impact_rows()[0]["after"]
    row = applied.impact_rows()[0]
    assert row["before"] == JOIN
    assert row["after"] == preview.impact_rows()[0]["after"]
    assert row["status"] == "applied" and not row["manual_review"]
    assert row["review_reason"] == row["action"] == ""
    assert "Approved by apply=true" in row["note"]
    assert "manual" not in row["note"].lower()
    assert not preview.apply and not preview.applied
    assert not any(m.applied for m in preview.matches)
    assert Path(applied.backup_root).is_relative_to(storage)
    assert applied.scripts == applied.artifacts == {}
    assert set(repo.iterdir()) == {query}
    subprocess.run([sys.executable, applied.restore_script], check=True, capture_output=True)
    assert query.read_text(encoding="utf-8") == JOIN


@pytest.mark.parametrize("source,filename,strict,expected", [
    (JOIN, "q.sql", False, JOIN.replace("amount", "order_amount")),
    (
        "MERGE INTO main.sales.orders t USING main.other.stage s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.amount = s.amount;",
        "q.sql", False,
        "MERGE INTO main.sales.orders t USING main.other.stage s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.order_amount = s.order_amount;",
    ),
    (
        'a = spark.table("main.sales.orders")\nb = spark.table("main.other.stage")\n'
        'joined = a.join(b, "id")\njoined.select("amount")\n',
        "job.py", False,
        'a = spark.table("main.sales.orders")\nb = spark.table("main.other.stage")\n'
        'joined = a.join(b, "id")\njoined.select("order_amount")\n',
    ),
    (
        'df = spark.table(f"{cat}.{schema}.orders")\ndf.select("amount")\n',
        "job.py", True,
        'df = spark.table(f"{cat}.{schema}.orders")\ndf.select("order_amount")\n',
    ),
    (
        "SELECT amount FROM {outcatalog}.{schema}.orders;",
        "q.sql", True, "SELECT order_amount FROM {outcatalog}.{schema}.orders;",
    ),
])
def test_all_proposed_column_renames_apply_including_previous_manual_categories(
    workspace, source, filename, strict, expected,
):
    repo, _ = workspace
    path = repo / filename
    path.write_text(source, encoding="utf-8")
    preview = analyze(repo, strict_short_names=strict)
    assert preview.matches
    assert preview.summary()["manual_review"] == 0
    assert any(m.approval_override for m in preview.matches)
    applied = analyze(repo, strict_short_names=strict, apply=True, reviewed_plan=preview)
    assert not applied.errors
    assert applied.applied_matches == len(preview.matches)
    assert applied.remaining_matches == 0
    assert applied.review_summary() == []
    assert path.read_text(encoding="utf-8") == expected
    for before, after in zip(preview.impact_rows(), applied.impact_rows()):
        assert before["before"] == after["before"]
        assert before["after"] == after["after"]
        assert after["status"] == "applied"


def test_reviewed_table_renames_include_short_and_comment_references(workspace):
    repo, _ = workspace
    source = (
        "-- Old: SELECT * FROM main.sales.orders\n"
        "SELECT * FROM orders;\n"
        "SELECT * FROM {outcatalog}.{schema}.orders;\n"
    )
    path = repo / "q.sql"
    path.write_text(source, encoding="utf-8")
    operations = {"kind": "rename_table", "new_name": "orders_v2"}
    preview = analyze(repo, operations=operations, strict_short_names=True)
    assert len(preview.matches) == 3
    assert preview.summary()["manual_review"] == 0
    assert all("orders_v2" in row["after"] for row in preview.impact_rows())
    applied = analyze(repo, operations=operations, strict_short_names=True, apply=True, reviewed_plan=preview)
    assert not applied.errors
    assert applied.applied_matches == 3
    assert path.read_text(encoding="utf-8") == source.replace("orders", "orders_v2")


def test_all_means_all_proposals_not_unrestricted_repo_text_replacement(workspace):
    repo, _ = workspace
    source = (
        "SELECT amount, amount_tax, 'amount' AS label FROM main.sales.orders;\n"
        "SELECT amount FROM main.other.customers;\n"
    )
    query = repo / "q.sql"
    query.write_text(source, encoding="utf-8")
    unrelated = repo / "other.py"
    unrelated.write_text('other.select("amount")\n', encoding="utf-8")
    preview = analyze(repo)
    assert len(preview.matches) == 1
    applied = analyze(repo, apply=True, reviewed_plan=preview)
    assert applied.applied_matches == 1
    assert query.read_text(encoding="utf-8") == source.replace("SELECT amount,", "SELECT order_amount,")
    assert unrelated.read_text(encoding="utf-8") == 'other.select("amount")\n'


def test_70_previously_manual_references_in_36_files_apply_without_peer_schemas(workspace):
    repo, _ = workspace
    originals = {}
    for index in range(36):
        source = JOIN if index < 34 else JOIN.replace("amount, amount * 2", "amount")
        path = repo / f"job_{index:02d}.sql"
        path.write_text(source, encoding="utf-8")
        originals[path] = source
    old_policy = analyze(repo, rename_policy="conservative")
    assert old_policy.summary()["manual_review"] == 70
    preview = analyze(repo)
    assert preview.files_impacted == 36
    assert len(preview.matches) == 70
    assert preview.summary()["manual_review"] == 0
    assert preview.summary()["pending_auto_matches"] == 70
    applied = analyze(repo, apply=True, reviewed_plan=preview)
    assert not applied.errors
    assert applied.applied_files == 36
    assert applied.applied_matches == 70
    assert applied.remaining_matches == 0
    assert applied.summary()["manual_review"] == 0
    assert applied.summary()["pending_auto_matches"] == 0
    assert all(row["status"] == "applied" for row in applied.impact_rows())
    assert not any(path.is_dir() for path in repo.iterdir())
    for path, source in originals.items():
        assert path.read_text(encoding="utf-8") == source.replace("amount", "order_amount")


def test_stale_preview_stops_before_writing_any_file_or_creating_backups(workspace):
    repo, storage = workspace
    first, second = repo / "a.sql", repo / "z.sql"
    first.write_text(JOIN, encoding="utf-8")
    second.write_text(JOIN, encoding="utf-8")
    preview = analyze(repo)
    changed = "-- Someone edited this\n" + JOIN
    second.write_text(changed, encoding="utf-8")
    applied = analyze(repo, apply=True, reviewed_plan=preview)
    assert not applied.applied
    assert applied.applied_matches == 0
    assert "changed since preview" in applied.errors[0]
    assert first.read_text(encoding="utf-8") == JOIN
    assert second.read_text(encoding="utf-8") == changed
    assert not list(storage.iterdir())
    assert applied.summary()["manual_review"] == 0
    assert all(row["status"] == "not_applied" for row in applied.impact_rows())


@pytest.mark.parametrize("settings", [
    {"strict_short_names": True},
    {"scan_all_files_for_columns": True},
    {"operations": {"kind": "rename_column", "column": "amount", "new_column": "total"}},
    {"rename_policy": "conservative"},
])
def test_changed_rename_settings_require_a_fresh_preview(workspace, settings):
    repo, storage = workspace
    query = repo / "q.sql"
    query.write_text(JOIN, encoding="utf-8")
    preview = analyze(repo)
    with pytest.raises(ValueError, match="settings changed since preview"):
        analyze(repo, apply=True, reviewed_plan=preview, **settings)
    assert query.read_text(encoding="utf-8") == JOIN
    assert not list(storage.iterdir())


def test_reports_can_be_enabled_after_review_without_changing_the_code_plan(workspace):
    repo, _ = workspace
    path = repo / "q.sql"
    path.write_text(JOIN, encoding="utf-8")
    preview = analyze(repo)
    applied = analyze(repo, apply=True, reviewed_plan=preview, reports_needed=True, output_dir="docs/reports")
    assert not applied.errors
    assert applied.plan_id == preview.plan_id
    assert path.read_text(encoding="utf-8") == preview.impact_rows()[0]["after"]
    assert Path(applied.artifacts["impact_csv"]).is_file()
    assert Path(applied.scripts["01_backup.sql"]).is_file()
    assert not list(Path(applied.output_dir).glob("*.html"))
    payload = json.loads(Path(applied.artifacts["json"]).read_text(encoding="utf-8"))
    assert payload["summary"]["manual_review"] == 0
    assert payload["impact_rows"][0]["status"] == "applied"


def test_updated_analyzer_requires_a_new_preview(workspace, monkeypatch):
    repo, _ = workspace
    (repo / "q.sql").write_text(JOIN, encoding="utf-8")
    preview = analyze(repo)
    monkeypatch.setattr(sia, "__version__", "new-version")
    with pytest.raises(ValueError, match="version changed since preview"):
        analyze(repo, apply=True, reviewed_plan=preview)


@pytest.mark.parametrize("tamper", ["replacement", "updated_raw"])
def test_edited_plan_cannot_write_different_content_than_was_reviewed(workspace, tamper):
    repo, _ = workspace
    path = repo / "q.sql"
    path.write_text(JOIN, encoding="utf-8")
    preview = analyze(repo)
    if tamper == "replacement":
        preview.matches[0].replacement = "not_reviewed"
    else:
        preview.file_changes[0].updated_raw = "not_reviewed"
    with pytest.raises(ValueError, match="plan was modified"):
        analyze(repo, apply=True, reviewed_plan=preview)
    assert path.read_text(encoding="utf-8") == JOIN


def test_conflicting_edits_are_errors_not_silently_skipped_manual_references(workspace, monkeypatch):
    repo, storage = workspace
    path = repo / "q.sql"
    path.write_text("SELECT amount FROM main.sales.orders;", encoding="utf-8")
    scan = sia.scan_repository(
        str(repo), sia.TableTarget(["main", "sales", "orders"], "main.sales.orders"),
        [sia.Operation(**RENAME)],
    )
    conflict = copy.deepcopy(scan.matches[0])
    conflict.replacement = "different_name"
    scan.matches.append(conflict)
    monkeypatch.setattr(sia, "scan_repository", lambda *args, **kwargs: scan)
    report = analyze(repo, apply=True)
    assert report.errors
    assert report.summary()["edit_conflicts"] == 2
    assert report.summary()["manual_review"] == 0
    assert report.impact_rows()[0]["status"] == "conflict"
    assert report.review_summary() == []
    assert not report.applied
    assert not list(storage.iterdir())
    assert "SELECT amount" in path.read_text(encoding="utf-8")


def test_add_drop_queries_are_not_invented_by_rename_approval(workspace):
    repo, _ = workspace
    path = repo / "q.sql"
    path.write_text("SELECT amount FROM main.sales.orders;", encoding="utf-8")
    report = analyze(repo, apply=True, operations={"kind": "drop_column", "column": "amount"})
    assert not report.errors
    assert not report.applied
    assert not report.matches[0].auto_fixable
    assert "SELECT amount" in path.read_text(encoding="utf-8")


def test_cli_apply_approves_all_renames_even_with_strict_and_fail_on_manual(workspace, capsys):
    repo, _ = workspace
    path = repo / "q.sql"
    path.write_text(JOIN, encoding="utf-8")
    result = sia.main([
        "--repo-path", str(repo), "--table", "main.sales.orders",
        "--operation", "rename_column", "--column", "amount", "--new-column", "order_amount",
        "--apply", "--strict-short-names", "--fail-on-manual", "--no-lineage",
    ])
    assert result == 0
    output = capsys.readouterr().out
    assert "SUCCESS: updated 1 file(s) and 2 reference(s)" in output
    assert "manual" not in output.lower()
    assert path.read_text(encoding="utf-8") == JOIN.replace("amount", "order_amount")


def notebook_environment(repo):
    class Widgets:
        def __init__(self):
            self.values = {
                "repo_path": str(repo), "tool_path": str(Path(sia.__file__).parent),
                "table": "main.sales.orders", "column": "amount", "new_column": "order_amount",
                "apply": "false", "include_lineage": "false", "reports_needed": "false",
                "strict_short_names": "true",
            }

        def text(self, name, default, label):
            self.values.setdefault(name, default)

        def dropdown(self, name, default, options, label):
            self.values.setdefault(name, default)

        def get(self, name):
            return self.values[name]

    class Session:
        def sql(self, query):
            raise RuntimeError("No live Databricks metadata in local tests")

        def createDataFrame(self, rows, schema):
            return {"rows": rows, "schema": schema}

    widgets = Widgets()
    tables = []
    namespace = {"dbutils": SimpleNamespace(widgets=widgets), "spark": Session(), "display": tables.append}
    source = (Path(sia.__file__).parent / "databricks_impact_analysis.py").read_text(encoding="utf-8")
    exec(compile(source, "databricks_impact_analysis.py", "exec"), namespace)
    cells = source.split("# COMMAND ----------")
    analysis = next(cell for cell in cells if "report = analyzer.run_impact_analysis(" in cell)
    result = next(cell for cell in cells if "rows = report.impact_rows()" in cell)
    return namespace, widgets, tables, analysis, result


def test_notebook_toggle_uses_cached_full_preview_across_module_reload(workspace):
    repo, _ = workspace
    path = repo / "q.sql"
    path.write_text(JOIN, encoding="utf-8")
    namespace, widgets, tables, analysis, result = notebook_environment(repo)
    preview = namespace["report"]
    assert preview.summary()["pending_auto_matches"] == 2
    assert tables[0]["rows"][0]["status"] == "planned"
    # This file was never reviewed, so it must not be added to the approved plan.
    new_file = repo / "unreviewed.sql"
    new_file.write_text(JOIN, encoding="utf-8")
    widgets.values["apply"] = "true"
    exec(analysis, namespace)
    exec(result, namespace)
    applied = namespace["report"]
    assert applied.plan_id == preview.plan_id
    assert applied.applied_matches == 2
    assert applied.summary()["manual_review"] == 0
    assert tables[-1]["rows"][0]["status"] == "applied"
    assert "manual_review" not in tables[-1]["schema"]
    assert tables[-1]["rows"][0]["before"] == JOIN
    assert path.read_text(encoding="utf-8") == JOIN.replace("amount", "order_amount")
    assert new_file.read_text(encoding="utf-8") == JOIN


def test_notebook_changing_parameters_after_review_requires_a_new_preview(workspace):
    repo, _ = workspace
    path = repo / "q.sql"
    path.write_text(JOIN, encoding="utf-8")
    namespace, widgets, _, analysis, _ = notebook_environment(repo)
    widgets.values.update(apply="true", new_column="different_name")
    with pytest.raises(ValueError, match="settings changed since preview"):
        exec(analysis, namespace)
    assert path.read_text(encoding="utf-8") == JOIN
