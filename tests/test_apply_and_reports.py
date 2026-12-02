import ast
import importlib
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

import sql_impact_analyzer as sia


RENAME = {"kind": "rename_column", "column": "amount", "new_column": "order_amount"}


def repo_with_query(tmp_path, sql="SELECT amount FROM {cat}.{schema}.orders;"):
    repo = tmp_path / "repo"
    repo.mkdir()
    query = repo / "q.sql"
    query.write_text(sql, encoding="utf-8")
    return repo, query


def run(repo, **kwargs):
    return sia.run_impact_analysis(
        str(repo), "main.sales.orders", RENAME,
        rename_policy=kwargs.pop("rename_policy", "conservative"),
        include_lineage=False, verbose=False, **kwargs,
    )


@pytest.fixture
def backup_storage(tmp_path, monkeypatch):
    outside = tmp_path / "driver_temp"
    outside.mkdir()
    monkeypatch.setattr(sia.tempfile, "tempdir", str(outside))
    return outside


@pytest.mark.parametrize("value", [False, "false", "no", "0"])
def test_no_reports_means_no_generated_folder_or_files_on_preview(tmp_path, monkeypatch, value):
    repo, query = repo_with_query(tmp_path)
    original = query.read_bytes()

    def not_called(*args, **kwargs):
        raise AssertionError("Report generation must not be attempted")

    monkeypatch.setattr(sia, "build_migration_scripts", not_called)
    monkeypatch.setattr(sia, "write_artifacts", not_called)
    monkeypatch.setattr(sia, "_default_output_dir", not_called)
    report = run(repo, reports_needed=value, output_dir=str(repo / "docs" / "reports"))
    assert not report.errors
    assert report.scripts == report.artifacts == {}
    assert report.output_dir == ""
    assert query.read_bytes() == original
    assert set(repo.iterdir()) == {query}
    assert report.impact_rows()[0]["after"] == "SELECT order_amount FROM {cat}.{schema}.orders;"


def test_reports_off_is_the_default(tmp_path):
    repo, query = repo_with_query(tmp_path)
    report = run(repo)
    assert report.reports_needed is False
    assert sia.write_artifacts(report) == {}
    assert set(repo.iterdir()) == {query}


def test_reports_off_apply_updates_code_with_recoverable_backup_outside_repo(tmp_path, backup_storage):
    repo, query = repo_with_query(tmp_path)
    original = query.read_bytes()
    report = run(repo, apply=True, reports_needed=False, output_dir="docs/reports")
    assert not report.errors
    assert report.applied_matches == 1
    assert "order_amount" in query.read_text(encoding="utf-8")
    assert set(repo.iterdir()) == {query}
    assert Path(report.backup_root).is_relative_to(backup_storage)
    assert (Path(report.backup_root) / "q.sql").read_bytes() == original
    assert not report.scripts and not report.artifacts
    subprocess.run([sys.executable, report.restore_script], capture_output=True, check=True)
    assert query.read_bytes() == original


def test_reports_off_and_explicit_no_backup_creates_only_source_changes(tmp_path):
    repo, query = repo_with_query(tmp_path)
    report = run(repo, apply=True, backup_files=False)
    assert report.applied_matches == 1
    assert report.backup_root is None
    assert report.restore_script is None
    assert set(repo.iterdir()) == {query}


def test_no_edits_does_not_create_even_a_backup_directory(tmp_path, monkeypatch):
    repo, query = repo_with_query(tmp_path)

    def no_temp(*args, **kwargs):
        raise AssertionError("No files are changing, so no backup directory should be created")

    monkeypatch.setattr(sia.tempfile, "mkdtemp", no_temp)
    report = run(repo, apply=True, strict_short_names=True)
    assert not report.applied and not report.errors
    assert report.backup_root is None
    assert set(repo.iterdir()) == {query}
    assert report.summary()["manual_review_reasons"] == {"strict_short_names": 1}
    assert "strict_short_names=false" in report.impact_rows()[0]["action"]


def test_reports_yes_writes_relative_docs_folder_and_later_scans_skip_it(tmp_path):
    repo, query = repo_with_query(tmp_path)
    report = run(repo, reports_needed="true", output_dir="docs/reports")
    out = repo / "docs" / "reports"
    assert not report.errors
    assert report.output_dir == str(out)
    assert (out / ".sql_impact_generated.json").is_file()
    for file in ("impact_analysis.csv", "impact_report.json", "01_backup.sql", "02_alter_inplace.sql", "05_rollback.sql"):
        assert (out / file).is_file()
    assert not list(out.glob("*.html"))
    second = run(repo)
    assert second.files_scanned == 1
    assert len(second.matches) == 1
    assert set(repo.iterdir()) == {query, repo / "docs"}


def test_legacy_report_folder_is_not_scanned_again(tmp_path):
    repo, _ = repo_with_query(tmp_path)
    first = run(repo, reports_needed=True, output_dir="docs/reports")
    (Path(first.output_dir) / ".sql_impact_generated.json").unlink()
    second = run(repo)
    assert second.files_scanned == 1
    assert len(second.matches) == 1


def test_report_root_cannot_be_the_source_root(tmp_path):
    repo, _ = repo_with_query(tmp_path)
    with pytest.raises(ValueError, match="separate output folder"):
        run(repo, reports_needed=True, output_dir=str(repo))


def test_dry_run_pending_changes_are_not_reported_as_manual(tmp_path):
    repo, _ = repo_with_query(tmp_path, "SELECT amount, amount + 1 FROM {cat}.{schema}.orders;")
    report = run(repo)
    assert report.summary()["pending_auto_matches"] == 2
    assert report.summary()["manual_review"] == 0
    assert report.summary()["remaining_matches"] == 2
    assert report.review_summary() == []
    assert report.impact_rows()[0]["status"] == "planned"


def test_apply_and_preview_reasons_are_actionable_not_generic_manual_flags(tmp_path):
    repo, _ = repo_with_query(tmp_path)
    report = run(repo, apply=True, strict_short_names=True)
    assert report.review_summary()[0]["reason"] == "strict_short_names"
    assert "false" in report.review_summary()[0]["action"]
    assert "No files were updated" in report.to_markdown()
    assert "Reports are disabled" in report.to_markdown()


def driver_functions():
    driver = Path(sia.__file__).parent / "databricks_impact_analysis.py"
    module = ast.parse(driver.read_text(encoding="utf-8"))
    functions = ast.Module(body=[n for n in module.body if isinstance(n, ast.FunctionDef)], type_ignores=[])
    namespace = {"importlib": importlib, "os": os, "sys": sys}
    exec(compile(functions, str(driver), "exec"), namespace)
    return namespace


def test_changing_apply_widget_is_honoured_without_rerunning_parameter_cell(tmp_path, backup_storage):
    repo, query = repo_with_query(tmp_path)
    values = dict.fromkeys([
        "repo_path", "table", "operation", "new_table", "column", "new_column", "data_type",
        "tool_path", "default_catalog", "default_schema", "output_dir", "fail_on_risk",
        "apply", "reports_needed", "include_lineage", "include_query_history",
        "strict_short_names", "scan_all_files", "lookback_days", "max_depth",
    ], "")
    values.update(repo_path=str(repo), table="orders", operation="rename_column",
                  column="amount", new_column="order_amount", apply="false")
    functions = driver_functions()
    functions["dbutils"] = SimpleNamespace(widgets=SimpleNamespace(get=values.__getitem__))
    read = functions["_request_from_widgets"]
    preview, _, _ = read()
    first = sia.run_impact_analysis(**preview, verbose=False)
    assert not first.applied
    assert "order_amount" not in query.read_text(encoding="utf-8")
    # Only the Run analysis cell is rerun; no cached apply_changes variable.
    values["apply"] = "true"
    current, _, _ = read()
    second = sia.run_impact_analysis(**current, verbose=False)
    assert second.applied_matches == 1
    assert "order_amount" in query.read_text(encoding="utf-8")
    assert not (repo / "_sql_impact").exists()


def test_driver_reloads_updated_library_instead_of_using_the_cached_module(tmp_path, monkeypatch):
    stub = tmp_path / "tool"
    stub.mkdir()
    module_file = stub / "sql_impact_analyzer.py"
    module_file.write_text(
        '__version__ = "cached"\nclass ImpactReport:\n    request_signature = ""\n',
        encoding="utf-8",
    )
    functions = driver_functions()
    with monkeypatch.context() as patcher:
        patcher.delitem(sys.modules, "sql_impact_analyzer", raising=False)
        patcher.syspath_prepend(str(stub))
        old = importlib.import_module("sql_impact_analyzer")
        assert old.__version__ == "cached"
        module_file.write_text(
            '__version__ = "fresh-updated-version"\nclass ImpactReport:\n    request_signature = ""\n',
            encoding="utf-8",
        )
        fresh = functions["_load_analyzer"](str(stub), str(tmp_path))
        assert fresh.__version__ == "fresh-updated-version"
        assert fresh.__file__ == str(module_file)
    # The real imported analyzer remains available to the other tests.
    sys.modules["sql_impact_analyzer"] = sia


@pytest.mark.parametrize("peer_ddl,should_apply", [
    ("CREATE TABLE main.dim.customers (id BIGINT);", True),
    ("CREATE TABLE main.dim.customers (id BIGINT, amount DECIMAL(12,2));", False),
    ("CREATE TABLE main.dim.customers (id BIGINT); ALTER TABLE main.dim.customers ADD COLUMNS (amount INT);", False),
    ("CREATE TABLE main.dim.customers (id BIGINT); CREATE TABLE main.dim.customers (id BIGINT, amount INT);", False),
    ("", False),
])
def test_join_ownership_requires_complete_nonconflicting_peer_schemas(tmp_path, backup_storage, peer_ddl, should_apply):
    sql = "SELECT amount FROM main.sales.orders o JOIN main.dim.customers c ON o.id = c.id;"
    repo, query = repo_with_query(tmp_path, sql)
    if peer_ddl:
        (repo / "ddl.sql").write_text(peer_ddl, encoding="utf-8")
    report = run(repo, apply=True)
    assert bool(report.applied_matches) is should_apply
    assert ("SELECT order_amount" in query.read_text(encoding="utf-8")) is should_apply
    if should_apply:
        assert "source schemas exclude" in report.matches[0].note
    else:
        assert report.matches[0].review_reason == "ambiguous_sql_source"


def test_unknown_runtime_peer_parameters_cannot_be_inferred_from_unrelated_target_values(tmp_path):
    repo, _ = repo_with_query(
        tmp_path,
        "SELECT amount FROM {cat}.{schema}.orders o JOIN {other_cat}.{other_schema}.customers c ON o.id = c.id;",
    )
    calls = []
    scan = sia.scan_repository(
        str(repo), sia.TableTarget(["main", "sales", "orders"], "main.sales.orders"),
        [sia.Operation(**RENAME)],
        schema_lookup=lambda parts: calls.append(parts) or ["id"],
    )
    assert len(scan.matches) == 1
    assert not scan.matches[0].auto_fixable
    assert calls == []


def test_live_peer_metadata_is_cached_and_can_prove_join_ownership(tmp_path, backup_storage, monkeypatch):
    repo, query = repo_with_query(
        tmp_path,
        "SELECT amount, amount * 2 FROM {cat}.{schema}.orders o JOIN {cat}.{schema}.customers c ON o.id = c.id;",
    )
    calls = []

    class Session:
        def table(self, name):
            calls.append(name)
            assert name == "`main`.`sales`.`customers`"
            return SimpleNamespace(columns=["id"])

    monkeypatch.setattr(
        sia, "load_table_metadata",
        lambda target, *a, **k: sia.TableMetadata(target.full_name),
    )
    report = run(repo, apply=True, spark=Session())
    assert report.applied_matches == 2
    assert calls == ["`main`.`sales`.`customers`"]
    assert "live table metadata" in report.matches[0].note
    assert query.read_text(encoding="utf-8").count("order_amount") == 2


def test_unqualified_merge_rhs_is_not_assumed_to_belong_to_the_target(tmp_path, backup_storage):
    repo, query = repo_with_query(
        tmp_path,
        "MERGE INTO main.sales.orders o USING main.dim.stage s ON o.id = s.id "
        "WHEN MATCHED THEN UPDATE SET amount = amount;",
    )
    report = run(repo, apply=True)
    assert report.applied_matches == 1
    assert "SET order_amount = amount;" in query.read_text(encoding="utf-8")
    assert report.summary()["manual_review"] == 1


def test_70_references_in_36_files_update_when_source_ownership_is_proven(tmp_path, backup_storage):
    repo = tmp_path / "repo"
    repo.mkdir()
    originals = {}
    for i in range(36):
        columns = "amount, amount * 2" if i < 34 else "amount"
        sql = f"SELECT {columns} FROM {{cat}}.{{schema}}.orders o JOIN {{cat}}.{{schema}}.customers c ON o.id = c.id;"
        path = repo / f"job_{i:02d}.sql"
        path.write_text(sql, encoding="utf-8")
        originals[path] = sql
    unresolved = run(repo)
    assert unresolved.files_impacted == 36
    assert unresolved.summary()["manual_review"] == 70
    assert unresolved.summary()["manual_review_reasons"] == {"ambiguous_sql_source": 70}
    # This declaration proves the peer has no amount column. Nothing is guessed.
    (repo / "ddl.sql").write_text("CREATE TABLE {cat}.{schema}.customers (id BIGINT);", encoding="utf-8")
    applied = run(repo, apply=True)
    assert applied.applied_files == 36
    assert applied.applied_matches == 70
    assert applied.summary()["manual_review"] == 0
    assert applied.summary()["pending_auto_matches"] == 0
    assert applied.scripts == applied.artifacts == {}
    assert not any(p.is_dir() for p in repo.iterdir())
    for path, original in originals.items():
        assert path.read_text(encoding="utf-8") == original.replace("amount", "order_amount")
    subprocess.run([sys.executable, applied.restore_script], check=True, capture_output=True)
    for path, original in originals.items():
        assert path.read_text(encoding="utf-8") == original


def test_strict_python_receivers_show_the_actual_policy_blocker(tmp_path):
    repo, query = repo_with_query(tmp_path)
    query.unlink()
    (repo / "job.py").write_text(
        'df = spark.table(f"{cat}.{schema}.orders")\ndf.select("amount")\n', encoding="utf-8",
    )
    report = run(repo, apply=True, strict_short_names=True)
    assert report.summary()["manual_review_reasons"] == {"strict_short_names": 1}
    assert not report.applied
    assert "strict_short_names=false" in report.impact_rows()[0]["action"]


def test_quoted_keyword_alias_is_resolved_instead_of_marked_manual(tmp_path, backup_storage):
    repo, query = repo_with_query(tmp_path, "SELECT `data`.amount FROM main.sales.orders AS `data`;")
    report = run(repo, apply=True)
    assert report.applied_matches == 1
    assert query.read_text(encoding="utf-8").startswith("SELECT `data`.order_amount")


def test_parameter_names_remain_case_sensitive_for_declared_schemas(tmp_path):
    repo, _ = repo_with_query(
        tmp_path,
        "SELECT amount FROM {cat}.{schema}.orders o JOIN {CAT}.{schema}.customers c ON o.id = c.id;",
    )
    (repo / "ddl.sql").write_text("CREATE TABLE {cat}.{schema}.customers (id BIGINT);", encoding="utf-8")
    report = run(repo)
    assert report.summary()["manual_review"] == 1
    assert not report.matches[0].auto_fixable


def test_cli_blocked_apply_fails_instead_of_reporting_success(tmp_path, capsys):
    repo, _ = repo_with_query(tmp_path)
    result = sia.main([
        "--repo-path", str(repo), "--table", "main.sales.orders",
        "--operation", "rename_column", "--column", "amount", "--new-column", "order_amount",
        "--apply", "--strict-short-names", "--no-lineage", "--quiet", "--rename-policy", "conservative",
    ])
    assert result == 3
    assert "No rename was applied" in capsys.readouterr().err
    assert not (repo / "_sql_impact").exists()


@pytest.mark.parametrize("reports", [False, True])
def test_cli_report_generation_is_opt_in(tmp_path, reports):
    repo, _ = repo_with_query(tmp_path)
    args = [
        "--repo-path", str(repo), "--table", "main.sales.orders",
        "--operation", "rename_column", "--column", "amount", "--new-column", "order_amount",
        "--no-lineage", "--quiet", "--output-dir", "docs/reports",
    ]
    if reports:
        args.append("--reports-needed")
    assert sia.main(args) == 0
    assert (repo / "docs" / "reports").exists() is reports


def test_cli_write_errors_return_failure(monkeypatch):
    monkeypatch.setattr(
        sia, "run_impact_analysis", lambda **kwargs: SimpleNamespace(errors=["write refused"]),
    )
    assert sia.main([
        "--repo-path", "unused", "--table", "main.sales.orders", "--operation", "rename_column",
        "--column", "amount", "--new-column", "order_amount", "--quiet",
    ]) == 2


def test_partial_writes_are_not_labelled_as_complete_success(tmp_path, backup_storage, monkeypatch, capsys):
    repo, first = repo_with_query(tmp_path)
    second = repo / "second.sql"
    second.write_text(first.read_text(encoding="utf-8"), encoding="utf-8")
    original_apply = sia.apply_file_changes

    def concurrent_edit(changes, repo_root, output_dir, backup_files=True):
        first.write_text("-- User edit\n" + first.read_text(encoding="utf-8"), encoding="utf-8")
        return original_apply(changes, repo_root, output_dir, backup_files)

    monkeypatch.setattr(sia, "apply_file_changes", concurrent_edit)
    report = run(repo, apply=True)
    assert report.applied_files == 1
    assert report.summary()["manual_review"] == 0
    assert report.summary()["pending_auto_matches"] == 1
    sia._print_summary(report)
    output = capsys.readouterr().out
    assert "PARTIAL UPDATE" in output
    assert "SUCCESS" not in output
    assert "PARTIAL UPDATE" in report.to_markdown()
    assert "order_amount" not in first.read_text(encoding="utf-8")
    assert "order_amount" in second.read_text(encoding="utf-8")
