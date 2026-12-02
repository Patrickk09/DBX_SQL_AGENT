import csv
import json
from pathlib import Path

import pytest

import sql_impact_analyzer as sia


RENAME = {"kind": "rename_column", "column": "amount", "new_column": "order_amount"}


def analyze(tmp_path, source, *, table="main.sales.orders", apply=False, filename="q.sql", operations=None, **kwargs):
    repo = tmp_path / "repo"
    repo.mkdir(exist_ok=True)
    path = repo / filename
    path.write_text(source, encoding="utf-8")
    report = sia.run_impact_analysis(
        str(repo), table, operations or RENAME, apply=apply, include_lineage=False,
        reports_needed=kwargs.pop("reports_needed", True),
        rename_policy=kwargs.pop("rename_policy", "conservative"),
        output_dir=str(tmp_path / ("applied" if apply else "dry")),
        verbose=False, **kwargs,
    )
    assert not report.errors
    return path, report


@pytest.mark.parametrize("prefix", [
    "{outcatalog}.{schema}", "${outcatalog}.${schema}",
    "{{ outcatalog }}.{{ schema }}", "`{outcatalog}`.`{schema}`",
])
@pytest.mark.parametrize("apply", [False, True])
def test_table_only_template_match_preserves_parameters(tmp_path, prefix, apply):
    source = f"SELECT amount FROM {prefix}.hospital_encounter;\n"
    path, report = analyze(tmp_path, source, table="hospital_encounter", apply=apply)
    assert len(report.matches) == 1
    assert report.matches[0].auto_fixable
    expected = source.replace("SELECT amount", "SELECT order_amount")
    assert report.impact_rows()[0]["after"] == expected.rstrip("\n")
    assert path.read_text(encoding="utf-8") == (expected if apply else source)
    assert prefix in report.impact_rows()[0]["after"]


@pytest.mark.parametrize("source,expected", [
    (
        "INSERT INTO main.other.archive (amount) SELECT amount FROM main.sales.orders;",
        "INSERT INTO main.other.archive (amount) SELECT order_amount FROM main.sales.orders;",
    ),
    (
        "INSERT INTO main.sales.orders (amount) SELECT amount FROM main.other.stage;",
        "INSERT INTO main.sales.orders (order_amount) SELECT amount FROM main.other.stage;",
    ),
    (
        "MERGE INTO main.sales.orders t USING main.other.stage s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET amount = s.amount;",
        "MERGE INTO main.sales.orders t USING main.other.stage s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET order_amount = s.amount;",
    ),
    (
        "UPDATE main.sales.orders SET `amount` = 2 WHERE amount > 0;",
        "UPDATE main.sales.orders SET `order_amount` = 2 WHERE order_amount > 0;",
    ),
])
def test_resolve_write_columns_separately_from_read_columns(tmp_path, source, expected):
    path, report = analyze(tmp_path, source, apply=True)
    assert path.read_text(encoding="utf-8") == expected
    assert report.impact_rows()[0]["after"] == expected


def test_merge_source_comparisons_after_set_are_not_treated_as_assignments(tmp_path):
    source = (
        "MERGE INTO main.sales.orders t USING main.other.stage s ON t.id = s.id\n"
        "WHEN MATCHED THEN UPDATE SET amount = s.amount\n"
        "WHEN NOT MATCHED AND s.amount = 1 THEN INSERT (amount) VALUES (s.amount);"
    )
    path, report = analyze(tmp_path, source, apply=True)
    text = path.read_text(encoding="utf-8")
    assert "SET order_amount = s.amount" in text
    assert "s.amount = 1" in text
    assert "INSERT (order_amount) VALUES (s.amount)" in text
    assert all("s.order_amount" not in row["after"] for row in report.impact_rows())


@pytest.mark.parametrize("source,expected", [
    (
        "WITH c AS (SELECT amount FROM main.sales.orders) SELECT c.amount FROM c;",
        "WITH c AS (SELECT order_amount FROM main.sales.orders) SELECT c.order_amount FROM c;",
    ),
    (
        "WITH c AS (SELECT * FROM main.sales.orders), d AS (SELECT amount FROM c) SELECT amount FROM d;",
        "WITH c AS (SELECT * FROM main.sales.orders), d AS (SELECT order_amount FROM c) SELECT order_amount FROM d;",
    ),
    (
        "SELECT q.amount FROM (SELECT amount FROM main.sales.orders) q;",
        "SELECT q.order_amount FROM (SELECT order_amount FROM main.sales.orders) q;",
    ),
    (
        "WITH c AS (SELECT amount AS amount FROM main.sales.orders) SELECT amount FROM c;",
        "WITH c AS (SELECT order_amount AS amount FROM main.sales.orders) SELECT amount FROM c;",
    ),
    (
        "SELECT amount AS amount FROM main.sales.orders ORDER BY amount;",
        "SELECT order_amount AS amount FROM main.sales.orders ORDER BY amount;",
    ),
    (
        "SELECT amount amount FROM main.sales.orders ORDER BY amount;",
        "SELECT order_amount amount FROM main.sales.orders ORDER BY amount;",
    ),
    (
        "SELECT 'constant' amount, amount + amount FROM main.sales.orders;",
        "SELECT 'constant' amount, order_amount + order_amount FROM main.sales.orders;",
    ),
])
def test_simple_ctes_and_derived_tables_follow_column_names_not_stable_aliases(tmp_path, source, expected):
    path, _ = analyze(tmp_path, source, apply=True)
    assert path.read_text(encoding="utf-8") == expected


def test_nested_alias_shadowing_keeps_unrelated_source_unchanged(tmp_path):
    source = (
        "SELECT t.amount FROM main.sales.orders t WHERE EXISTS "
        "(SELECT t.amount FROM main.other.customers t WHERE t.id = 1);"
    )
    path, _ = analyze(tmp_path, source, apply=True)
    assert path.read_text(encoding="utf-8") == source.replace("SELECT t.amount", "SELECT t.order_amount", 1)


def test_nested_cte_name_shadowing_cannot_prove_passthrough(tmp_path):
    source = (
        "WITH c AS (SELECT amount FROM main.sales.orders), "
        "q AS (WITH c AS (SELECT amount FROM main.other.customers) SELECT amount FROM c) "
        "SELECT amount FROM q;"
    )
    path, _ = analyze(tmp_path, source, apply=True)
    assert path.read_text(encoding="utf-8") == source.replace("SELECT amount", "SELECT order_amount", 1)


def test_fully_qualified_column_does_not_collapse_to_other_tables_short_name(tmp_path):
    source = (
        "MERGE INTO main.sales.orders USING main.other.orders "
        "ON main.sales.orders.id = main.other.orders.id "
        "WHEN MATCHED THEN UPDATE SET amount = main.other.orders.amount;"
    )
    path, _ = analyze(tmp_path, source, apply=True)
    assert path.read_text(encoding="utf-8") == source.replace("SET amount =", "SET order_amount =")


def test_sql_literals_and_semicolons_in_embedded_sql_are_not_identifiers(tmp_path):
    source = (
        'spark.sql("""SELECT amount, \'amount; SELECT amount FROM main.other.customers\' AS label\n'
        'FROM main.sales.orders;\nSELECT amount FROM main.other.customers;""")\n'
    )
    path, _ = analyze(tmp_path, source, apply=True, filename="job.py")
    assert path.read_text(encoding="utf-8") == source.replace("SELECT amount,", "SELECT order_amount,", 1)


def test_databricks_magic_column_only_lines_are_scanned(tmp_path):
    source = (
        "# Databricks notebook source\n# MAGIC %sql\n# MAGIC SELECT\n"
        "# MAGIC   amount,\n# MAGIC   id\n# MAGIC FROM {cat}.{schema}.orders;\n"
    )
    path, report = analyze(tmp_path, source, apply=True, filename="job.py")
    assert "# MAGIC   order_amount," in path.read_text(encoding="utf-8")
    assert report.impact_rows()[0]["line_number"] == 4


def test_select_comments_do_not_turn_the_first_column_into_an_implicit_alias(tmp_path):
    source = "SELECT -- a column comment\n  amount FROM main.sales.orders;"
    path, report = analyze(tmp_path, source, apply=True)
    assert path.read_text(encoding="utf-8") == source.replace("  amount", "  order_amount")
    assert report.impact_rows()[0]["line_number"] == 2


def test_dataframe_aliases_multiline_selects_attributes_subscripts_and_reassignments(tmp_path):
    source = (
        'TABLE = "{outcatalog}.{schema}.orders"\n'
        "df = spark.table(TABLE)\n"
        "clean = df.filter(df.amount > 0)\n"
        "clean.select(\n"
        '    "amount",\n'
        '    clean["amount"],\n'
        "    clean.amount,\n"
        ")\n"
        'clean = spark.table("main.other.customers")\n'
        'clean.select("amount")\n'
    )
    path, report = analyze(tmp_path, source, apply=True, filename="job.py")
    text = path.read_text(encoding="utf-8")
    assert "df.order_amount > 0" in text
    assert '    "order_amount",' in text
    assert '    clean["order_amount"],' in text
    assert "    clean.order_amount," in text
    assert text.endswith('clean.select("amount")\n')
    assert report.applied_matches == 4


def test_dataframe_fstrings_and_aliases_preserve_widgets_and_output_names(tmp_path):
    source = (
        'cat = dbutils.widgets.get("outcatalog")\n'
        'schema = dbutils.widgets.get("schema")\n'
        'df = spark.table(f"{cat}.{schema}.orders")\n'
        'df.select(F.col("amount").alias("amount"), F.lit("amount"))\n'
    )
    path, _ = analyze(tmp_path, source, apply=True, filename="job.py")
    assert path.read_text(encoding="utf-8") == source.replace('col("amount")', 'col("order_amount")')


def test_dataframe_joins_do_not_allow_guessing_unqualified_column_owners(tmp_path):
    source = (
        'a = spark.table("main.sales.orders")\n'
        'b = spark.table("main.other.customers")\n'
        'joined = a.join(b, "id")\n'
        'joined.select("amount")\n'
    )
    path, report = analyze(tmp_path, source, apply=True, filename="job.py")
    assert path.read_text(encoding="utf-8") == source
    assert not any(m.auto_fixable for m in report.matches)


def test_dataframe_aggregations_and_explicit_output_names(tmp_path):
    source = (
        'df = spark.table("main.sales.orders")\n'
        'df.groupBy("id").agg(F.sum("amount").alias("amount"))\n'
        'out = df.selectExpr("amount AS amount")\n'
        'out.select("amount")\n'
    )
    path, _ = analyze(tmp_path, source, filename="job.py", apply=True)
    assert path.read_text(encoding="utf-8") == source.replace(
        'sum("amount")', 'sum("order_amount")'
    ).replace('"amount AS amount"', '"order_amount AS amount"')


def test_notebook_dataframe_variables_are_tracked_in_cell_order(tmp_path):
    cells = [
        'df.select("amount")',
        'df = spark.table("main.sales.orders")',
        'copy = df.filter(df.amount > 0)',
        'copy.select("amount")',
        'df = spark.table("main.other.customers")\ndf.select("amount")',
    ]
    notebook = {
        "cells": [{"cell_type": "code", "metadata": {}, "source": [s]} for s in cells],
        "metadata": {"language": "python"}, "nbformat": 4, "nbformat_minor": 5,
    }
    path, report = analyze(tmp_path, json.dumps(notebook), apply=True, filename="n.ipynb")
    updated = json.loads(path.read_text(encoding="utf-8"))["cells"]
    assert "order_amount" not in "".join(updated[0]["source"])
    assert "df.order_amount" in "".join(updated[2]["source"])
    assert 'copy.select("order_amount")' in "".join(updated[3]["source"])
    assert "order_amount" not in "".join(updated[4]["source"])
    assert {m.unit_index for m in report.matches if m.applied} == {2, 3}


def test_explicit_use_context_allows_safe_short_table_rename(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    path = repo / "q.sql"
    path.write_text("USE CATALOG main;\nUSE SCHEMA sales;\nSELECT * FROM orders;", encoding="utf-8")
    report = sia.run_impact_analysis(
        str(repo), "main.sales.orders", {"kind": "rename_table", "new_name": "orders_v2"},
        apply=True, include_lineage=False, output_dir=str(tmp_path / "out"), verbose=False,
    )
    assert not report.errors
    assert report.applied_matches == 1
    assert "FROM orders_v2;" in path.read_text(encoding="utf-8")


@pytest.mark.parametrize("apply", [False, True])
def test_line_table_matches_full_plan_and_keeps_original_before(tmp_path, apply):
    source = "SELECT amount, amount * 2 FROM main.sales.orders;\n"
    expected = "SELECT order_amount, order_amount * 2 FROM main.sales.orders;"
    path, report = analyze(tmp_path, source, apply=apply)
    rows = report.impact_rows()
    assert len(rows) == 1
    row = rows[0]
    assert row["file_path"] == str(path)
    assert row["file_name"] == "q.sql"
    assert row["line_number"] == 1
    assert row["before"] == source.rstrip("\n")
    assert row["after"] == expected
    assert row["status"] == ("applied" if apply else "planned")
    assert row["applied"] is apply
    assert all(m.after == expected for m in report.matches)
    with Path(report.artifacts["impact_csv"]).open(encoding="utf-8", newline="") as handle:
        csv_rows = list(csv.DictReader(handle))
    assert csv_rows[0]["after"] == expected
    payload = json.loads(Path(report.artifacts["json"]).read_text(encoding="utf-8"))
    assert payload["impact_rows"] == rows
    for name in ("file_path", "file_name", "before", "after", "line_number"):
        assert name in report.to_markdown()
    assert not list(Path(report.output_dir).glob("*.html"))
    assert "html" not in report.artifacts
    assert Path(report.scripts["01_backup.sql"]).is_file()
    assert Path(report.scripts["02_alter_inplace.sql"]).is_file()
    assert Path(report.scripts["05_rollback.sql"]).is_file()


def test_manual_source_does_not_appear_renamed_in_after_preview(tmp_path):
    source = (
        "MERGE INTO main.sales.orders t USING main.other.stage s ON t.id = s.id\n"
        "WHEN MATCHED THEN UPDATE SET t.amount = s.amount;"
    )
    _, report = analyze(tmp_path, source)
    row = report.impact_rows()[0]
    assert row["after"].endswith("t.order_amount = s.amount;")
    assert row["status"] == "planned_with_manual_review"


def test_strict_mode_keeps_unresolved_template_edits_manual(tmp_path):
    source = "SELECT amount FROM {cat}.{schema}.orders;"
    path, report = analyze(tmp_path, source, apply=True, strict_short_names=True)
    assert path.read_text(encoding="utf-8") == source
    assert report.impact_rows()[0]["after"] == source
    assert not report.matches[0].auto_fixable


def test_physical_catalog_schema_mismatch_is_not_renamed(tmp_path):
    source = (
        "SELECT amount FROM main.sales.orders;\n"
        "SELECT amount FROM main.other.orders;\n"
    )
    path, _ = analyze(tmp_path, source, apply=True)
    assert path.read_text(encoding="utf-8") == source.replace("SELECT amount", "SELECT order_amount", 1)


def test_python_utf8_offsets_do_not_change_unrelated_literals(tmp_path):
    source = (
        'df = spark.table("main.sales.orders")\n'
        'label = "₹"; df.select("amount", F.lit("amount"))\n'
    )
    path, _ = analyze(tmp_path, source, filename="job.py", apply=True)
    assert path.read_text(encoding="utf-8") == source.replace('select("amount"', 'select("order_amount"')


def test_table_only_rename_keeps_both_literal_and_template_qualifiers(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    path = repo / "q.sql"
    source = (
        "SELECT * FROM {outcatalog}.{schema}.hospital_encounter;\n"
        "SELECT * FROM actual.actual_schema.hospital_encounter;\n"
    )
    path.write_text(source, encoding="utf-8")
    report = sia.run_impact_analysis(
        str(repo), "hospital_encounter",
        {"kind": "rename_table", "new_name": "hospital_encounter_v2"},
        apply=True, include_lineage=False, output_dir=str(tmp_path / "out"), verbose=False,
    )
    assert not report.errors
    assert path.read_text(encoding="utf-8") == source.replace("hospital_encounter", "hospital_encounter_v2")
    assert report.applied_matches == 2


def test_restore_roundtrip_preserves_exact_original_bytes(tmp_path):
    import subprocess
    import sys

    source = "SELECT amount FROM {cat}.{schema}.orders;\n"
    path, report = analyze(tmp_path, source, apply=True)
    before = Path(report.backup_root, "q.sql").read_bytes()
    assert before != path.read_bytes()
    subprocess.run([sys.executable, report.restore_script], check=True, capture_output=True)
    assert path.read_bytes() == before


def test_failed_write_is_not_reported_as_applied(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    path = repo / "q.sql"
    path.write_text("SELECT amount FROM main.sales.orders;", encoding="utf-8")
    original_apply = sia.apply_file_changes

    def concurrent_change(changes, repo_root, output_dir, backup_files=True):
        path.write_text("-- Concurrent user edit\n" + path.read_text(encoding="utf-8"), encoding="utf-8")
        return original_apply(changes, repo_root, output_dir, backup_files)

    monkeypatch.setattr(sia, "apply_file_changes", concurrent_change)
    report = sia.run_impact_analysis(
        str(repo), "main.sales.orders", RENAME, apply=True,
        include_lineage=False, output_dir=str(tmp_path / "out"), verbose=False,
    )
    assert report.errors
    assert not report.applied
    assert report.impact_rows()[0]["status"] == "not_applied"
    assert not report.impact_rows()[0]["applied"]
    assert path.read_text(encoding="utf-8").startswith("-- Concurrent user edit")
    assert "order_amount" not in path.read_text(encoding="utf-8")


@pytest.mark.parametrize("new_column", ["new amount", "class", 'display"name'])
def test_python_attribute_new_names_remain_valid_python(tmp_path, new_column):
    import ast

    source = 'df = spark.table("main.sales.orders")\ndf.select(df.amount, df["amount"])\n'
    path, _ = analyze(
        tmp_path, source, apply=True, filename="job.py",
        operations={"kind": "rename_column", "column": "amount", "new_column": new_column},
    )
    updated = path.read_text(encoding="utf-8")
    ast.parse(updated)
    assert "[" + repr(new_column) + "]" in updated
    assert "df.amount" not in updated


def test_column_name_equal_to_dataframe_variable_does_not_rename_the_variable(tmp_path):
    source = 'amount = spark.table("main.sales.orders")\nresult = amount.amount\n'
    path, _ = analyze(tmp_path, source, apply=True, filename="job.py")
    assert path.read_text(encoding="utf-8") == source.replace("amount.amount", "amount.order_amount")


def test_combined_table_and_column_renames_share_the_full_after_line(tmp_path):
    source = "SELECT amount FROM main.sales.orders;\n"
    path, report = analyze(
        tmp_path, source, apply=True,
        operations=[RENAME, {"kind": "rename_table", "new_name": "orders_v2"}],
    )
    expected = "SELECT order_amount FROM main.sales.orders_v2;"
    assert path.read_text(encoding="utf-8").rstrip("\n") == expected
    assert report.impact_rows()[0]["before"] == source.rstrip("\n")
    assert report.impact_rows()[0]["after"] == expected
    assert all(m.after == expected for m in report.matches)


class _SessionContext:
    class catalog:
        @staticmethod
        def currentCatalog():
            return "unrelated_catalog"

        @staticmethod
        def currentDatabase():
            return "unrelated_schema"


def test_table_only_scan_is_not_narrowed_by_the_notebook_session(tmp_path, monkeypatch):
    monkeypatch.setattr(
        sia, "load_table_metadata",
        lambda target, *args, **kwargs: sia.TableMetadata(target.full_name),
    )
    source = "SELECT amount FROM actual.real_schema.orders;\nSELECT amount FROM {cat}.{schema}.orders;\n"
    path, report = analyze(
        tmp_path, source, table="orders", apply=True, spark=_SessionContext(),
    )
    assert path.read_text(encoding="utf-8") == source.replace("SELECT amount", "SELECT order_amount")
    assert any(w.kind == "table_name_scope" for w in report.warnings)


def test_short_new_table_name_inherits_target_not_unrelated_session(tmp_path, monkeypatch):
    monkeypatch.setattr(
        sia, "load_table_metadata",
        lambda target, *args, **kwargs: sia.TableMetadata(target.full_name),
    )
    path, report = analyze(
        tmp_path, "SELECT * FROM main.sales.orders;", apply=True, spark=_SessionContext(),
        operations={"kind": "rename_table", "new_name": "orders_v2"},
    )
    assert path.read_text(encoding="utf-8") == "SELECT * FROM main.sales.orders_v2;"
    assert report.operations[0].new_name == "main.sales.orders_v2"
