# Databricks notebook source
# MAGIC %md
# MAGIC # SQL impact analysis and safe schema-change planner
# MAGIC
# MAGIC This notebook is a thin driver around `sql_impact_analyzer.py`.
# MAGIC
# MAGIC 1. Put `sql_impact_analyzer.py` in this folder, or set `tool_path` to the
# MAGIC    folder that contains it.
# MAGIC 2. Set `repo_path` to the Repo or Workspace folder you want to scan.
# MAGIC 3. Fill in the remaining widgets and run once with **apply = false**.
# MAGIC 4. Review the report. Re-run with **apply = true** only when the proposed
# MAGIC    changes look correct.
# MAGIC 5. Review and run the generated SQL scripts in numeric order.
# MAGIC
# MAGIC Keeping the tool in a separate `tool_path` avoids scanning the analyzer's
# MAGIC own documentation. The analyzer never creates a Spark session. Attach this
# MAGIC notebook to a cluster (or a serverless notebook with an active session) to
# MAGIC get live table metadata and Unity Catalog lineage.
# MAGIC
# MAGIC This notebook can also run as a Databricks **Notebook task**. Pass the
# MAGIC widget names as job parameters. Use `apply = false` for scheduled scans and
# MAGIC set `output_dir` to a Unity Catalog volume (for example
# MAGIC `/Volumes/main/ops/sql_impact`) so the reports survive the job cluster.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

import json
import os
import sys

# Widget defaults are intentionally empty for values that must be supplied.
# Databricks widgets are persistent per notebook; update them before each run.
dbutils.widgets.text("repo_path", "", "1. Repository path to scan")
dbutils.widgets.text(
    "tool_path", "", "1b. Tool folder (blank = repo_path)"
)
dbutils.widgets.text("default_catalog", "", "1c. Default catalog (optional)")
dbutils.widgets.text("default_schema", "", "1d. Default schema (optional)")
dbutils.widgets.text("table", "", "2. Target table (catalog.schema.table)")
dbutils.widgets.dropdown(
    "operation",
    "rename_column",
    ["rename_column", "rename_table", "add_column", "drop_column"],
    "3. Operation",
)
dbutils.widgets.text("new_table", "", "4a. New table name (rename_table)")
dbutils.widgets.text("column", "", "4b. Column name (column operations)")
dbutils.widgets.text("new_column", "", "4c. New column name (rename_column)")
dbutils.widgets.text("data_type", "", "4d. Data type (add_column), e.g. DECIMAL(18,2)")
dbutils.widgets.dropdown("apply", "false", ["false", "true"], "5. Apply code changes")
dbutils.widgets.text("output_dir", "", "6. Output directory (blank = repo/_sql_impact/<timestamp>)")
dbutils.widgets.dropdown("include_lineage", "true", ["true", "false"], "7. Unity Catalog lineage")
dbutils.widgets.dropdown(
    "include_query_history", "false", ["false", "true"], "8. Include query history"
)
dbutils.widgets.text("lookback_days", "30", "9. Lineage lookback (days)")
dbutils.widgets.dropdown(
    "strict_short_names", "false", ["false", "true"], "10. Strict short table names"
)
dbutils.widgets.dropdown(
    "scan_all_files", "false", ["false", "true"], "11. Scan columns in all files"
)
dbutils.widgets.text("max_depth", "3", "12. Transitive lineage depth")
dbutils.widgets.dropdown(
    "fail_on_risk", "", ["", "low", "medium", "high"], "13. Fail job if risk >= (blank = off)"
)

# COMMAND ----------

repo_path = dbutils.widgets.get("repo_path").strip()
tool_path = dbutils.widgets.get("tool_path").strip()
default_catalog = dbutils.widgets.get("default_catalog").strip()
default_schema = dbutils.widgets.get("default_schema").strip()
table = dbutils.widgets.get("table").strip()
operation = dbutils.widgets.get("operation").strip()
new_table = dbutils.widgets.get("new_table").strip()
column = dbutils.widgets.get("column").strip()
new_column = dbutils.widgets.get("new_column").strip()
data_type = dbutils.widgets.get("data_type").strip()
apply_changes = dbutils.widgets.get("apply").strip().lower() == "true"
output_dir = dbutils.widgets.get("output_dir").strip()
include_lineage = dbutils.widgets.get("include_lineage").strip().lower() == "true"
include_query_history = (
    dbutils.widgets.get("include_query_history").strip().lower() == "true"
)
lookback_days = int(dbutils.widgets.get("lookback_days").strip() or "30")
strict_short_names = (
    dbutils.widgets.get("strict_short_names").strip().lower() == "true"
)
scan_all_files = dbutils.widgets.get("scan_all_files").strip().lower() == "true"
try:
    max_depth = int(dbutils.widgets.get("max_depth").strip() or "3")
except ValueError:
    raise ValueError("max_depth must be an integer.")
fail_on_risk = dbutils.widgets.get("fail_on_risk").strip().lower()

if not repo_path:
    raise ValueError("Set the 'repo_path' widget to the Repo or Workspace folder to scan.")
if not table:
    raise ValueError("Set the 'table' widget to the target table name.")
if tool_path and not os.path.isdir(tool_path):
    raise ValueError("The 'tool_path' folder does not exist: {0}".format(tool_path))

if operation == "rename_table":
    if not new_table:
        raise ValueError("Set the 'new_table' widget for rename_table.")
    operations = [{"kind": "rename_table", "new_name": new_table}]
elif operation == "rename_column":
    if not column or not new_column:
        raise ValueError("Set 'column' and 'new_column' for rename_column.")
    operations = [
        {"kind": "rename_column", "column": column, "new_column": new_column}
    ]
elif operation == "add_column":
    if not column or not data_type:
        raise ValueError("Set 'column' and 'data_type' for add_column.")
    operations = [
        {"kind": "add_column", "column": column, "data_type": data_type}
    ]
elif operation == "drop_column":
    if not column:
        raise ValueError("Set the 'column' widget for drop_column.")
    operations = [{"kind": "drop_column", "column": column}]
else:
    raise ValueError("Unsupported operation: {0}".format(operation))

# COMMAND ----------

# Make the analyzer importable. By default the tool lives next to the code it
# scans. Set the optional tool_path widget to keep the analyzer in a separate
# folder, so it never appears in its own scan results.
import_root = tool_path or repo_path
if import_root not in sys.path:
    sys.path.insert(0, import_root)

try:
    from sql_impact_analyzer import risk_meets_threshold, run_impact_analysis
except ImportError as exc:
    raise ImportError(
        "Could not import sql_impact_analyzer from {0!r}. "
        "Put sql_impact_analyzer.py in that folder (or set the 'tool_path' "
        "widget) and re-run. Original error: {1}".format(import_root, exc)
    )

# COMMAND ----------

report = run_impact_analysis(
    repo_path=repo_path,
    table=table,
    operations=operations,
    apply=apply_changes,
    output_dir=output_dir or None,
    spark=spark,
    include_lineage=include_lineage,
    include_query_history=include_query_history,
    lookback_days=lookback_days,
    max_depth=max_depth,
    default_catalog=default_catalog or None,
    default_schema=default_schema or None,
    strict_short_names=strict_short_names,
    scan_all_files_for_columns=scan_all_files,
    verbose=True,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Result

# COMMAND ----------

rows = report.impact_rows()
try:
    native_display = display
except NameError:
    native_display = None
if rows and callable(native_display):
    # Native Databricks results table, not a generated HTML report.
    native_display(spark.createDataFrame(
        rows,
        schema=(
            "file_path string, file_name string, before string, after string, "
            "line_number int, cell string, table string, status string, "
            "applied boolean, manual_review boolean, note string"
        ),
    ))
else:
    print(report.to_markdown())

# COMMAND ----------

summary = report.summary()
print(json.dumps(summary, indent=2, default=str))

if report.applied:
    print(
        "SUCCESS: updated {0} file(s) and {1} reference(s).".format(
            report.applied_files, report.applied_matches
        )
    )
    if report.remaining_matches:
        print(
            "MANUAL FOLLOW-UP: {0} reference(s) still need review.".format(
                report.remaining_matches
            )
        )
elif apply_changes:
    print(
        "No automatic edits were available; {0} reference(s) need manual review.".format(
            report.remaining_matches
        )
    )
else:
    print("DRY RUN: no files were modified. Review the report, then set apply = true.")

print("Output directory:", report.output_dir)
for name, path in report.scripts.items():
    print("  {0}: {1}".format(name, path))
if report.backup_root:
    print("Code backup:", report.backup_root)
if report.restore_script:
    print("Restore code: python {0}".format(report.restore_script))
if report.artifacts.get("dot"):
    print("Dependency graph:", report.artifacts["dot"])

if fail_on_risk and risk_meets_threshold(report.risk_level, fail_on_risk):
    raise RuntimeError(
        "fail_on_risk: risk level {0} meets threshold {1}".format(
            report.risk_level, fail_on_risk
        )
    )
