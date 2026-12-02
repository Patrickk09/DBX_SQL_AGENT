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
# MAGIC    changes look correct. This approves **every proposed rename**, including
# MAGIC    references whose table/column ownership could not be proven automatically.
# MAGIC    There is no second manual-review gate for renames.
# MAGIC 5. Optional: set **reports_needed = true** to generate report/SQL files.
# MAGIC    Set `output_dir` to `docs/reports` or another report folder.
# MAGIC    Review the migration runbook before running any SQL.
# MAGIC
# MAGIC After changing apply, rerun the analysis cell: it rereads the current
# MAGIC widgets and reloads the analyzer, rather than using stale values/code.
# MAGIC The last dry-run plan is retained in memory: applying uses those exact edits.
# MAGIC Changed rename settings/files require a new preview. In a fresh session,
# MAGIC apply=true builds and approves the current plan; preview first whenever possible.
# MAGIC With reports off, code safety backups are kept outside the source repo
# MAGIC on temporary driver storage; the printed path can be copied to durable storage.
# MAGIC
# MAGIC Keeping the tool in a separate `tool_path` avoids scanning the analyzer's
# MAGIC own documentation. The analyzer never creates a Spark session. Attach this
# MAGIC notebook to a cluster (or a serverless notebook with an active session) to
# MAGIC get live table metadata and Unity Catalog lineage.
# MAGIC
# MAGIC This notebook can also run as a Databricks **Notebook task**. Pass the
# MAGIC widget names as job parameters. Use `apply = false` for scheduled scans and
# MAGIC enable `reports_needed` and set `output_dir` to a Unity Catalog volume (for example
# MAGIC `/Volumes/main/ops/sql_impact`) so the reports survive the job cluster.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

import json
import importlib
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
dbutils.widgets.dropdown("reports_needed", "false", ["false", "true"], "6. Reports needed? (CSV/JSON/SQL files)")
dbutils.widgets.text("output_dir", "", "6b. Report folder (used only when reports_needed=true)")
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

def _request_from_widgets():
    """Read CURRENT values each time the analysis cell is run."""
    get = lambda name: dbutils.widgets.get(name).strip()
    repo_path, table = get("repo_path"), get("table")
    if not repo_path or not table:
        raise ValueError("Set repo_path and table before running analysis.")
    operation = get("operation")
    if operation == "rename_table":
        op = {"kind": operation, "new_name": get("new_table")}
        if not op["new_name"]:
            raise ValueError("Set new_table for rename_table.")
    else:
        op = {"kind": operation, "column": get("column")}
        if not op["column"]:
            raise ValueError("Set column for this operation.")
        if operation == "rename_column":
            op["new_column"] = get("new_column")
            if not op["new_column"]:
                raise ValueError("Set new_column for rename_column.")
        elif operation == "add_column":
            op["data_type"] = get("data_type")
            if not op["data_type"]:
                raise ValueError("Set data_type for add_column.")
        elif operation != "drop_column":
            raise ValueError("Unsupported operation: " + operation)
    return {
        "repo_path": repo_path, "table": table, "operations": [op],
        "apply": get("apply").lower() == "true",
        "reports_needed": get("reports_needed").lower() == "true",
        "output_dir": get("output_dir") or None,
        "default_catalog": get("default_catalog") or None,
        "default_schema": get("default_schema") or None,
        "include_lineage": get("include_lineage").lower() == "true",
        "include_query_history": get("include_query_history").lower() == "true",
        "lookback_days": int(get("lookback_days") or "30"),
        "max_depth": int(get("max_depth") or "3"),
        "strict_short_names": get("strict_short_names").lower() == "true",
        "scan_all_files_for_columns": get("scan_all_files").lower() == "true",
    }, get("tool_path"), get("fail_on_risk").lower()

# COMMAND ----------

def _load_analyzer(tool_path, repo_path):
    import_root = tool_path or repo_path
    if tool_path and not os.path.isdir(tool_path):
        raise ValueError("The tool_path folder does not exist: " + tool_path)
    if tool_path and not os.path.isfile(os.path.join(tool_path, "sql_impact_analyzer.py")):
        raise ImportError("tool_path must contain the regular Python file sql_impact_analyzer.py: " + tool_path)
    while import_root in sys.path:
        sys.path.remove(import_root)
    sys.path.insert(0, import_root)
    importlib.invalidate_caches()
    try:
        module = importlib.import_module("sql_impact_analyzer")
        module = importlib.reload(module)
    except ImportError as exc:
        raise ImportError(
            "Put sql_impact_analyzer.py in {0!r}, or set tool_path to its folder. {1}".format(import_root, exc)
        ) from exc
    if not hasattr(module.ImpactReport, "request_signature"):
        raise ImportError("The analyzer is too old. Replace BOTH .py files with version 1.6.0 or newer.")
    return module

# COMMAND ----------

# Always refresh widgets AND the imported module here, even if only this cell
# is rerun after changing apply=false to apply=true.
request, tool_path, fail_on_risk = _request_from_widgets()
analyzer = _load_analyzer(tool_path, request["repo_path"])
apply_changes = request["apply"]
print("Analyzer", analyzer.__version__, "from", analyzer.__file__)
print("Current apply =", apply_changes, "| reports_needed =", request["reports_needed"],
      "| strict_short_names =", request["strict_short_names"])
preview_plan = globals().get("_rename_preview_plan") if apply_changes else None
report = analyzer.run_impact_analysis(
    **request, spark=spark, verbose=True, reviewed_plan=preview_plan,
)
if not apply_changes:
    _rename_preview_plan = report
elif not report.errors:
    _rename_preview_plan = None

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
    result_schema = (
        "file_path string, file_name string, before string, after string, "
        "line_number int, cell string, table string, status string, applied boolean, "
    )
    if not report.is_reviewed_rename:
        result_schema += "manual_review boolean, review_reason string, action string, "
    native_display(spark.createDataFrame(rows, schema=result_schema + "note string"))
else:
    print(report.to_markdown())

# COMMAND ----------

summary = report.summary()
visible_summary = dict(summary)
if report.is_reviewed_rename:
    visible_summary.pop("manual_review", None)
    visible_summary.pop("manual_review_reasons", None)
print(json.dumps(visible_summary, indent=2, default=str))

if report.applied:
    print(
        "{0}: updated {1} file(s) and {2} reference(s).".format(
            "PARTIAL UPDATE" if report.errors or summary["pending_auto_matches"] else "SUCCESS",
            report.applied_files, report.applied_matches,
        )
    )
    if summary["manual_review"]:
        print(
            "MANUAL FOLLOW-UP: {0} reference(s) still need review.".format(
                summary["manual_review"]
            )
        )
elif apply_changes:
    print("Files updated:", report.applied_files, "| planned edits not applied:", summary["pending_auto_matches"])
else:
    print("DRY RUN: no files were modified. Review the report, then set apply = true.")

for item in report.review_summary():
    print(item["reason"], ":", item["count"], "-", item["action"])
if report.reports_needed:
    print("Reports directory:", report.output_dir)
else:
    print("Reports disabled. The impact table above is available without generating report/SQL files.")
for name, path in report.scripts.items():
    print("  {0}: {1}".format(name, path))
if report.backup_root:
    print("Code backup:", report.backup_root)
if report.restore_script:
    print("Restore code: python {0}".format(report.restore_script))
if report.artifacts.get("dot"):
    print("Dependency graph:", report.artifacts["dot"])

if report.errors:
    raise RuntimeError("Analysis/write errors: " + "; ".join(report.errors))
if apply_changes and report.rename_policy == "conservative" and report.matches and not summary["auto_fixable"] and any(
    op.kind.startswith("rename_") for op in report.operations
):
    raise RuntimeError("No rename was applied under the conservative policy. See review_reason/action above.")
if fail_on_risk and analyzer.risk_meets_threshold(report.risk_level, fail_on_risk):
    raise RuntimeError(
        "fail_on_risk: risk level {0} meets threshold {1}".format(
            report.risk_level, fail_on_risk
        )
    )
