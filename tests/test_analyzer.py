import json
from pathlib import Path

import pytest

import sql_impact_analyzer as sia


def write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def run(repo: Path, table: str, operations, **kwargs):
    out = kwargs.pop("output_dir", repo.parent / "out")
    return sia.run_impact_analysis(
        repo_path=str(repo),
        table=table,
        operations=operations,
        output_dir=str(out),
        include_lineage=False,
        reports_needed=kwargs.pop("reports_needed", True),
        # Keep the original conservative-detector regressions explicit.
        rename_policy=kwargs.pop("rename_policy", "conservative"),
        verbose=False,
        **kwargs
    )


def test_split_qualified_name_and_quotes():
    assert sia.split_qualified_name("main.sales.orders") == [
        "main",
        "sales",
        "orders",
    ]
    assert sia.split_qualified_name("`main`.`sales`.`orders`") == [
        "main",
        "sales",
        "orders",
    ]
    assert sia.split_qualified_name("`a.b`.`c`") == ["a.b", "c"]
    assert sia.split_qualified_name("orders") == ["orders"]
    with pytest.raises(ValueError):
        sia.split_qualified_name("a.b.c.d")
    with pytest.raises(ValueError):
        sia.split_qualified_name("")


def test_tool_files_are_excluded_when_scanning_their_own_repo():
    root = Path(sia.__file__).resolve().parent
    found = {
        Path(path).resolve()
        for path in sia.iter_repo_files(str(root), include_extensions=(".py",))
    }
    assert Path(sia.__file__).resolve() not in found
    assert (root / "databricks_impact_analysis.py").resolve() not in found


def test_normalize_operations_validation():
    ops = sia.normalize_operations(
        [
            {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
            {"kind": "add_column", "column": "discount", "data_type": "DECIMAL(5,2)"},
        ]
    )
    assert [op.kind for op in ops] == ["rename_column", "add_column"]
    with pytest.raises(ValueError):
        sia.normalize_operations({"kind": "rename_table"})
    with pytest.raises(ValueError):
        sia.normalize_operations(
            [
                {"kind": "rename_table", "new_name": "a.b"},
                {"kind": "rename_table", "new_name": "a.c"},
            ]
        )
    with pytest.raises(ValueError):
        sia.normalize_operations({"kind": "drop_column"})
    with pytest.raises(ValueError):
        sia.normalize_operations({"kind": "rename_column", "column": "x"})
    with pytest.raises(ValueError):
        sia.normalize_operations(
            [
                {"kind": "rename_column", "column": "a", "new_column": "b"},
                {"kind": "drop_column", "column": "b"},
            ]
        )
    with pytest.raises(ValueError):
        sia.normalize_operations(
            [
                {"kind": "rename_column", "column": "a", "new_column": "b"},
                {"kind": "rename_column", "column": "c", "new_column": "b"},
            ]
        )


def test_rename_table_matches_code_config_and_not_prefix(tmp_path):
    repo = tmp_path / "repo"
    write(repo / "sql" / "query.sql", "SELECT * FROM main.sales.orders;\n")
    write(repo / "sql" / "archive.sql", "SELECT * FROM main.sales.orders_archive;\n")
    write(repo / "jobs" / "job.py", 'df = spark.table("main.sales.orders")\n')
    write(repo / "config" / "pipeline.yml", "source_table: main.sales.orders\n")

    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_table", "new_name": "main.sales.orders_v2"},
    )

    assert report.table == "main.sales.orders"
    assert report.files_scanned == 4
    assert report.summary()["table_references"] == 3
    locations = {m.rel_path for m in report.matches}
    assert locations == {"sql/query.sql", "jobs/job.py", "config/pipeline.yml"}
    assert all(m.replacement == "main.sales.orders_v2" for m in report.matches)
    assert report.scripts
    assert (tmp_path / "out" / "01_backup.sql").exists()
    assert (tmp_path / "out" / "02_alter_inplace.sql").exists()
    alter = (tmp_path / "out" / "02_alter_inplace.sql").read_text(encoding="utf-8")
    assert "RENAME TO `main`.`sales`.`orders_v2`" in alter


def test_short_rename_target_is_resolved_against_target_schema(tmp_path):
    repo = tmp_path / "repo"
    write(repo / "q.sql", "SELECT * FROM main.sales.orders;\n")
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_table", "new_name": "orders_v2"},
    )
    assert report.operations[0].new_name == "main.sales.orders_v2"
    assert report.matches[0].replacement == "main.sales.orders_v2"


def test_rename_column_is_scoped_to_target_statements(tmp_path):
    repo = tmp_path / "repo"
    write(
        repo / "sql" / "mixed.sql",
        "SELECT status FROM main.sales.orders;\n"
        "SELECT status FROM main.other.orders;\n",
    )
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_column", "column": "status", "new_column": "order_status"},
    )
    assert len(report.matches) == 1
    match = report.matches[0]
    assert match.line == 1
    assert match.replacement == "order_status"
    assert match.auto_fixable is True


def test_rename_column_alias_handling(tmp_path):
    repo = tmp_path / "repo"
    write(
        repo / "sql" / "merge.sql",
        "MERGE INTO main.sales.orders AS t\n"
        "USING main.staging.orders_stage AS s\n"
        "ON t.order_id = s.order_id\n"
        "WHEN MATCHED THEN UPDATE SET t.amount = s.amount;\n",
    )
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
    )
    assert len(report.matches) == 2
    automatic = [m for m in report.matches if m.auto_fixable]
    manual = [m for m in report.matches if not m.auto_fixable]
    assert len(automatic) == 1
    assert len(manual) == 1
    assert "not a target-table alias" in manual[0].note
    assert manual[0].line == 4
    # The source-side s.amount must not be rewritten in the preview.
    assert "t.order_amount = s.amount" in report.file_changes[0].updated_raw


def test_rename_column_unqualified_multi_table_is_manual(tmp_path):
    repo = tmp_path / "repo"
    write(
        repo / "sql" / "join.sql",
        "SELECT amount\n"
        "FROM main.sales.orders o\n"
        "JOIN main.other.customers c ON o.customer_id = c.id;\n",
    )
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
    )
    assert len(report.matches) == 1
    assert report.matches[0].auto_fixable is False
    assert "multi-table" in report.matches[0].note


def test_apply_writes_backup_and_restore_script(tmp_path):
    repo = tmp_path / "repo"
    original = 'orders = spark.table("main.sales.orders")\norders.select("amount")\n'
    write(repo / "job.py", original)

    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
        apply=True,
    )

    updated = (repo / "job.py").read_text(encoding="utf-8")
    assert 'select("order_amount")' in updated
    assert report.applied is True
    assert report.applied_files == 1
    assert report.backup_root is not None
    backup = Path(report.backup_root) / "job.py"
    assert backup.read_text(encoding="utf-8") == original
    assert report.restore_script is not None
    restore = Path(report.restore_script).read_text(encoding="utf-8")
    assert "job.py" in restore
    manifest = json.loads(
        (tmp_path / "out" / "manifest.json").read_text(encoding="utf-8")
    )
    assert manifest["file_hashes"]["job.py"]["applied"] is True


def test_notebook_edit_preserves_structure(tmp_path):
    repo = tmp_path / "repo"
    notebook = {
        "cells": [
            {
                "cell_type": "markdown",
                "metadata": {},
                "source": ["# Orders"],
            },
            {
                "cell_type": "code",
                "execution_count": None,
                "metadata": {"language": "sql"},
                "outputs": [],
                "source": [
                    "%sql\n",
                    "SELECT amount FROM main.sales.orders;",
                ],
            },
        ],
        "metadata": {"language": "python"},
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    write(repo / "nb.ipynb", json.dumps(notebook, indent=1))

    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
        apply=True,
    )

    assert report.applied_files == 1
    updated = json.loads((repo / "nb.ipynb").read_text(encoding="utf-8"))
    assert len(updated["cells"]) == 2
    assert "order_amount" in "".join(updated["cells"][1]["source"])
    assert updated["cells"][0]["source"] == ["# Orders"]


def test_python_functions_are_scoped_to_their_own_dataframes(tmp_path):
    repo = tmp_path / "repo"
    write(
        repo / "jobs.py",
        "def job1():\n"
        '    df = spark.table("main.sales.orders")\n'
        '    df.select("amount").show()\n'
        "\n"
        "def job2():\n"
        '    df = spark.table("main.other.customers")\n'
        '    df.select("amount").show()\n',
    )
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
    )
    assert len(report.matches) == 2
    automatic = [m for m in report.matches if m.auto_fixable]
    manual = [m for m in report.matches if not m.auto_fixable]
    assert len(automatic) == 1
    assert automatic[0].line == 3
    assert len(manual) == 1
    assert manual[0].line == 7
    assert "Could not tie" in manual[0].note


def test_notebook_cells_are_scoped_to_target_dataframes(tmp_path):
    repo = tmp_path / "repo"
    notebook = {
        "cells": [
            {
                "cell_type": "code",
                "metadata": {},
                "outputs": [],
                "execution_count": None,
                "source": ['orders = spark.table("main.sales.orders")\n'],
            },
            {
                "cell_type": "code",
                "metadata": {},
                "outputs": [],
                "execution_count": None,
                "source": [
                    'other = spark.table("main.other.customers")\n',
                    'other.select("amount").show()\n',
                ],
            },
            {
                "cell_type": "code",
                "metadata": {},
                "outputs": [],
                "execution_count": None,
                "source": ['orders.select("amount").show()\n'],
            },
        ],
        "metadata": {"language": "python"},
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    write(repo / "nb.ipynb", json.dumps(notebook))
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
    )
    assert len(report.matches) == 1
    assert report.matches[0].unit_index == 2
    assert report.matches[0].auto_fixable is True


def test_drop_column_is_manual_and_does_not_edit(tmp_path):
    repo = tmp_path / "repo"
    original = "SELECT status FROM main.sales.orders;\n"
    write(repo / "q.sql", original)
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "drop_column", "column": "status"},
        apply=True,
    )
    assert (repo / "q.sql").read_text(encoding="utf-8") == original
    assert report.applied is False
    assert report.matches[0].auto_fixable is False
    assert report.remaining_matches == 1
    assert "intentionally manual" in report.matches[0].note


def test_add_column_warns_about_positional_insert(tmp_path):
    repo = tmp_path / "repo"
    write(
        repo / "sql" / "load.sql",
        "INSERT INTO main.sales.orders VALUES (1, 2, 3);\n"
        "INSERT INTO main.sales.orders SELECT * FROM main.staging.orders;\n",
    )
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "add_column", "column": "discount", "data_type": "DECIMAL(5,2)"},
    )
    kinds = {w.kind for w in report.warnings}
    assert "positional_insert" in kinds
    assert "insert_select_star" in kinds
    assert all(w.severity == "high" for w in report.warnings)
    alter = (tmp_path / "out" / "02_alter_inplace.sql").read_text(encoding="utf-8")
    assert "ADD COLUMNS (`discount` DECIMAL(5,2))" in alter
    assert "SHOW TBLPROPERTIES" not in alter


def test_sql_comments_are_reported_but_not_auto_edited(tmp_path):
    repo = tmp_path / "repo"
    write(
        repo / "sql" / "q.sql",
        "-- Old: SELECT * FROM main.sales.orders\n"
        "SELECT * FROM main.sales.orders;\n",
    )
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_table", "new_name": "main.sales.orders_v2"},
    )
    assert len(report.matches) == 2
    comment_match = next(m for m in report.matches if m.line == 1)
    code_match = next(m for m in report.matches if m.line == 2)
    assert comment_match.auto_fixable is False
    assert "comment" in comment_match.note.lower()
    assert code_match.auto_fixable is True


def test_short_name_is_not_silently_auto_fixed(tmp_path):
    repo = tmp_path / "repo"
    write(repo / "sql" / "q.sql", "SELECT * FROM orders;\n")
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_table", "new_name": "main.sales.orders_v2"},
    )
    assert len(report.matches) == 1
    match = report.matches[0]
    assert match.confidence in ("low", "medium")
    assert match.auto_fixable is False


def _metadata(**overrides):
    values = dict(
        full_name="main.sales.orders",
        exists=True,
        table_type="MANAGED",
        provider="delta",
        location="s3://bucket/orders",
        owner="data@example.com",
        columns=[
            sia.ColumnMetadata("order_id", "BIGINT", nullable=False),
            sia.ColumnMetadata("customer_id", "BIGINT"),
            sia.ColumnMetadata("amount", "DECIMAL(10,2)"),
            sia.ColumnMetadata("status", "STRING"),
            sia.ColumnMetadata("order_date", "DATE", is_partition=True),
        ],
        partition_columns=["order_date"],
        properties={
            "delta.columnMapping.mode": "name",
            "delta.minReaderVersion": "2",
            "delta.appendOnly": "false",
        },
        current_version=7,
        grants=[
            {"principal": "analysts", "action": "SELECT"},
            {"principal": "data@example.com", "action": "OWNER"},
        ],
        loaded=True,
    )
    values.update(overrides)
    return sia.TableMetadata(**values)


class _FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return [dict(row) for row in self._rows]


class _FakeSpark:
    def sql(self, query):
        if query.startswith("DESCRIBE TABLE EXTENDED"):
            return _FakeResult(
                [
                    {"col_name": "order_id", "data_type": "bigint", "comment": None},
                    {"col_name": "amount", "data_type": "decimal(10,2)", "comment": "Order amount"},
                    {"col_name": "order_date", "data_type": "date", "comment": None},
                    {"col_name": "# Partition Information", "data_type": "", "comment": ""},
                    {"col_name": "# col_name", "data_type": "data_type", "comment": "comment"},
                    {"col_name": "order_date", "data_type": "date", "comment": None},
                    {"col_name": "# Detailed Table Information", "data_type": "", "comment": ""},
                    {"col_name": "Type", "data_type": "MANAGED", "comment": None},
                    {"col_name": "Provider", "data_type": "delta", "comment": None},
                    {"col_name": "Location", "data_type": "s3://bucket/orders", "comment": None},
                    {"col_name": "Owner", "data_type": "data@example.com", "comment": None},
                    {
                        "col_name": "Table Properties",
                        "data_type": "[delta.columnMapping.mode=name, delta.minReaderVersion=2]",
                        "comment": None,
                    },
                ]
            )
        if query.startswith("DESCRIBE DETAIL"):
            return _FakeResult(
                [
                    {
                        "format": "delta",
                        "location": "s3://bucket/orders",
                        "properties": {
                            "delta.columnMapping.mode": "name",
                            "delta.minReaderVersion": "2",
                        },
                        "partitionColumns": ["order_date"],
                        "clusteringColumns": ["amount"],
                    }
                ]
            )
        if query.startswith("SHOW GRANTS"):
            return _FakeResult(
                [{"Principal": "analysts", "ActionType": "SELECT"}]
            )
        if query.startswith("DESCRIBE HISTORY"):
            return _FakeResult([{"version": 7}])
        return _FakeResult([])


def test_transitive_downstream_lineage_with_fake_spark():
    target = sia.TableTarget(parts=["main", "sales", "a"], original="main.sales.a")

    class _FakeTable:
        def __init__(self, cols):
            self.columns = cols

    class _FakeResult:
        def __init__(self, rows):
            self._rows = rows

        def collect(self):
            return [dict(r) for r in self._rows]

    class _FakeSpark:
        def table(self, name):
            if name == "system.access.table_lineage":
                return _FakeTable(["source_table_full_name", "target_table_full_name", "event_time", "entity_type", "entity_id"])
            return _FakeTable([])

        def sql(self, query):
            q = query.lower()
            if "system.access.table_lineage" not in q or "lower(target_table_full_name)" in q:
                return _FakeResult([])
            if "lower(source_table_full_name) = 'main.sales.a'" in q:
                return _FakeResult([{"source_table_full_name": "main.sales.a", "target_table_full_name": "main.sales.b"}])
            if "lower(source_table_full_name) = 'main.sales.b'" in q:
                return _FakeResult([{"source_table_full_name": "main.sales.b", "target_table_full_name": "main.sales.c"}])
            if "lower(source_table_full_name) = 'main.sales.c'" in q:
                return _FakeResult([{"source_table_full_name": "main.sales.c", "target_table_full_name": "main.sales.d"}])
            return _FakeResult([])

    result = sia.collect_lineage(target, spark=_FakeSpark(), include_query_history=False, max_depth=2)
    rows = result["downstream_tables"]
    by_table = {row["target_table_full_name"]: row["depth"] for row in rows}
    assert by_table == {"main.sales.b": 1, "main.sales.c": 2}
    assert result["max_depth"] == 2


def test_load_table_metadata_with_fake_spark():
    target = sia.TableTarget(parts=["main", "sales", "orders"], original="main.sales.orders")
    meta = sia.load_table_metadata(target, spark=_FakeSpark())
    assert meta.loaded is True
    assert meta.exists is True
    assert meta.table_type == "MANAGED"
    assert meta.provider == "delta"
    assert meta.location == "s3://bucket/orders"
    assert meta.owner == "data@example.com"
    assert [c.name for c in meta.columns] == ["order_id", "amount", "order_date"]
    assert meta.partition_columns == ["order_date"]
    assert meta.clustering_columns == ["amount"]
    assert meta.column_mapping_mode() == "name"
    assert meta.current_version == 7
    assert meta.grants == [{"principal": "analysts", "action": "SELECT"}]


def test_scripts_with_metadata_and_column_mapping(tmp_path):
    target = sia.TableTarget(parts=["main", "sales", "orders"], original="main.sales.orders")
    ops = sia.normalize_operations(
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"}
    )
    scripts = sia.build_migration_scripts(target, ops, _metadata(), str(tmp_path))
    assert set(scripts) >= {
        "00_preflight.sql",
        "01_backup.sql",
        "02_alter_inplace.sql",
        "03_rebuild_table.sql",
        "04_validate.sql",
        "05_rollback.sql",
        "06_grants.sql",
    }
    alter = Path(scripts["02_alter_inplace.sql"]).read_text(encoding="utf-8")
    assert "RENAME COLUMN `amount` TO `order_amount`" in alter
    assert "SKIPPED" not in alter
    backup = Path(scripts["01_backup.sql"]).read_text(encoding="utf-8")
    assert "DEEP CLONE" in backup
    rollback = Path(scripts["05_rollback.sql"]).read_text(encoding="utf-8")
    assert "RESTORE TABLE `main`.`sales`.`orders` TO VERSION AS OF 7" in rollback
    grants = Path(scripts["06_grants.sql"]).read_text(encoding="utf-8")
    assert "GRANT SELECT ON TABLE" in grants
    assert "OWNER TO `data@example.com`" in grants
    rebuild = Path(scripts["03_rebuild_table.sql"]).read_text(encoding="utf-8")
    assert "`order_amount` DECIMAL(10,2)" in rebuild
    assert "SELECT `order_id`, `customer_id`, `amount`, `status`, `order_date`" in rebuild
    assert "delta.columnMapping.mode" not in rebuild


def test_scripts_without_column_mapping_skip_inplace(tmp_path):
    target = sia.TableTarget(parts=["main", "sales", "orders"], original="main.sales.orders")
    ops = sia.normalize_operations(
        {"kind": "drop_column", "column": "order_date"}
    )
    meta = _metadata(properties={"delta.appendOnly": "false"})
    scripts = sia.build_migration_scripts(target, ops, meta, str(tmp_path))
    alter = Path(scripts["02_alter_inplace.sql"]).read_text(encoding="utf-8")
    assert "SKIPPED in-place operation" in alter
    assert "partition column" in alter
    rebuild = Path(scripts["03_rebuild_table.sql"]).read_text(encoding="utf-8")
    assert "PARTITIONED BY" not in rebuild
    assert "`order_date`" not in rebuild
    create_block = rebuild.split("CREATE TABLE", 1)[1].split("USING", 1)[0]
    assert "`amount`" in create_block
    assert "`order_date`" not in create_block


def test_report_artifacts_are_written(tmp_path):
    repo = tmp_path / "repo"
    write(repo / "q.sql", "SELECT * FROM main.sales.orders;\n")
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_table", "new_name": "main.sales.orders_v2"},
    )
    for name in (
        "impact_report.md",
        "impact_analysis.csv",
        "impact_report.json",
        "matches.csv",
        "code_changes.diff",
        "manifest.json",
        "00_preflight.sql",
        "01_backup.sql",
        "02_alter_inplace.sql",
        "04_validate.sql",
        "05_rollback.sql",
        "06_grants.sql",
        "README_MIGRATION.txt",
    ):
        assert (tmp_path / "out" / name).exists(), name
    assert "SQL Impact Analysis" in report.to_markdown()
    assert not (tmp_path / "out" / "impact_report.html").exists()
    assert "html" not in report.artifacts


def test_risk_meets_threshold():
    assert sia.risk_meets_threshold("low", "low") is True
    assert sia.risk_meets_threshold("high", "medium") is True
    assert sia.risk_meets_threshold("medium", "high") is False
    assert sia.risk_meets_threshold("low", "high") is False
    assert sia.risk_meets_threshold("high", None) is False
    assert sia.risk_meets_threshold("high", "critical") is True
    assert sia.risk_meets_threshold("medium", "critical") is False

def test_dependency_dot_artifact_is_written(tmp_path):
    repo = tmp_path / "repo"
    write(repo / "q.sql", "SELECT amount FROM main.sales.orders;\n")
    report = run(
        repo,
        "main.sales.orders",
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
    )
    dot = sia.render_dependency_dot(report)
    assert "digraph impact" in dot
    assert "main.sales.orders" in dot
    assert "q.sql" in dot
    assert "->" in dot

def test_template_catalog_schema_and_table_name_scan(tmp_path):
    repo = tmp_path / "repo"
    write(
        repo / "q.sql",
        "INSERT INTO {outcatalog}.{schema}.hospital_encounter (amount)\nSELECT 1;\n",
    )
    report = run(
        repo,
        "outcatalog.schema.hospital_encounter",
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
    )
    assert len(report.matches) == 1
    assert report.matches[0].matched == "amount"
    assert report.matches[0].replacement == "order_amount"
    assert report.matches[0].auto_fixable is True

    target = sia.TableTarget(
        parts=["outcatalog", "schema", "hospital_encounter"],
        original="outcatalog.schema.hospital_encounter",
    )
    unit = sia.FileUnit(
        index=0,
        unit_id=None,
        text="INSERT INTO {outcatalog}.{schema}.hospital_encounter SELECT 1",
        language="sql",
    )
    table_matches = sia.scan_table_refs(unit, target)
    assert table_matches
    assert table_matches[0]["matched"] == "{outcatalog}.{schema}.hospital_encounter"


def test_template_prefix_preserved_on_rename_table():
    replacement = sia._table_replacement(
        "{outcatalog}.{schema}.hospital_encounter",
        ["{outcatalog}", "{schema}", "hospital_encounter"],
        ["outcatalog", "schema", "hospital_encounter_v2"],
    )
    assert replacement == "{outcatalog}.{schema}.hospital_encounter_v2"


def test_default_catalog_and_schema_for_short_table(tmp_path):
    repo = tmp_path / "repo"
    write(repo / "q.sql", "SELECT amount FROM hospital_encounter;\n")
    report = sia.run_impact_analysis(
        repo_path=str(repo),
        table="hospital_encounter",
        operations=[{"kind": "rename_column", "column": "amount", "new_column": "order_amount"}],
        output_dir=str(tmp_path / "out"),
        include_lineage=False,
        default_catalog="outcatalog",
        default_schema="schema",
        verbose=False,
    )
    assert report.table == "outcatalog.schema.hospital_encounter"
