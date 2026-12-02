# Databricks SQL Impact Analyzer (DBX SQL Agent)

**DBX SQL Agent** is a single-file Python tool for planning a Databricks table schema
change. It scans a repository for references it can resolve to a table or column, shows
the exact lines that would change, applies the reviewed table/column rename plan, and
can optionally generate a migration runbook (backup, ALTER, rebuild fallback,
validation, rollback, grants).

It is distributed as `sql_impact_analyzer.py`, can run on a local machine, in a
Databricks notebook, or as a Databricks job, has no mandatory third-party
dependencies, and is MIT licensed.

The analyzer is designed to be copied into a Databricks Repo and imported from a
notebook, run as a Python task, or used from a normal terminal. It has no mandatory
third-party dependencies. Spark is optional and is used only for live table metadata
and Unity Catalog lineage.

## What it does

1. Scans `.sql`, `.py`, `.scala`, `.ipynb`, YAML/JSON/TOML config, and Markdown files.
2. Finds table references in SQL, `spark.table(...)`, `saveAsTable`, `insertInto`,
   `toTable`, `writeTo`, `DeltaTable.forName`, and similar APIs.
3. Finds column references in SQL, DataFrame string literals, attribute access, DDL,
   partitioning/clustering clauses, and config values.
4. Reports file, line, before/after text, confidence, and scope/ownership advisories.
5. Flags risky patterns: `SELECT *`, positional `INSERT ... VALUES`,
   `INSERT ... SELECT *`, `MERGE ... UPDATE SET *`, streaming writes, dynamic table
   names, partition/clustering columns, missing column mapping, and stale DDL.
6. Optionally queries `system.access.table_lineage`, `system.access.column_lineage`,
   and `system.query.history` for impact outside the repository.
7. Always provides an in-memory impact table. CSV/JSON/Markdown reports and migration
   scripts are optional (`reports_needed=true`). No HTML reports.

## Safety model

* **Dry run by default.** Source files are not modified unless `apply=True` / `--apply`
   is passed. Live SQL is never run.
* **Preview, then approve all renames.** `apply=False` shows the **complete** rename
  plan, including references previously marked manual. `apply=True` approves and
  writes every proposed rename; it does not ask for a second manual review.
  Check the full `after` values: unknown join ownership, short names, comments,
  and detected other-source columns are included if they appear in this plan.
  This is approval of the displayed edits, not proof that every reference belongs
  to the target and not unrestricted text replacement across the repo.
* **Reports off by default.** No report folder, docs, or SQL scripts are created unless
  `reports_needed=True` / `--reports-needed` is selected. `output_dir` is ignored when off.
* **Backups before writes.** Every modified file is backed up and a `restore_code.py`
  script is generated. With reports off, these safety backups are outside the source
  repo, on temporary driver storage (the path is printed). Copy them to durable storage
  before cluster termination if needed. With reports on, backups are inside the chosen
  output directory, in a unique `code_backup/<run>/` folder.
* **Atomic writes.** Files are written through a temporary file and renamed.
* **Exact-plan and concurrent-change checks.** The notebook retains its last dry run
  in memory and applies those exact edits, even across module reloads. Changed rename
  settings, analyzer version, or source files require a fresh preview. All planned
  files are checked before any write; each file is checked again immediately before
  its write. A race or I/O failure during writing is reported as an error/partial
  update, never disguised as manual review.
* **Renames only are auto-edited.** Table renames, column renames, and exact config
  value references can be rewritten. Add-column changes are additive and are only
  reported. Drop-column code edits are intentionally manual because the correct query
  rewrite depends on business semantics.
* **Optional conservative policy.** The default `rename_policy="reviewed"` includes
  every detected rename proposal. Python/CLI callers can opt into
  `rename_policy="conservative"` / `--rename-policy conservative` for the earlier
  automatic-only behavior. In that policy, ambiguous ownership, unresolved short
  names, and strict template qualifiers still require manual review.
* **No silent guessing.** If live metadata is unavailable, the scripts contain explicit
  TODOs rather than a fabricated schema.

Always review the preview and any generated scripts. The tool is a careful assistant, not a
replacement for a change-review process.

## Installation

No runtime dependencies are required. Either copy `sql_impact_analyzer.py`, or
install the package:

```bash
pip install -e .                 # editable
# or: pip install .[dev]        # + pytest for tests
```

This registers the `dbx-sql-agent` command (alias `sql-impact-analyzer`):

```bash
dbx-sql-agent --repo-path ./my-repo --table main.sales.orders \
  --operation rename_column --column amount --new-column order_amount
```

## Quick start: CLI

```bash
python sql_impact_analyzer.py \
  --repo-path ./my-repo \
  --table main.sales.orders \
  --operation rename_column \
  --column amount \
  --new-column order_amount
```

After reviewing the complete preview, add `--apply` to approve and write all proposed
renames (no further manual-review gate):

```bash
python sql_impact_analyzer.py \
  --repo-path ./my-repo \
  --table main.sales.orders \
  --operation rename_column \
  --column amount \
  --new-column order_amount \
  --apply
```

To save reports and SQL scripts as well:

```bash
dbx-sql-agent --repo-path ./my-repo --table main.sales.orders \
  --operation rename_column --column amount --new-column order_amount \
  --reports-needed --output-dir docs/reports
```

Without `--reports-needed`, use `--print-report` or `--json` to inspect the preview
in the terminal without creating documentation files.

Separate CLI invocations scan the current files; use unchanged settings/code between
preview and apply. For exact in-memory plan reuse, use the notebook driver or pass the
previous Python `ImpactReport` as `reviewed_plan`.

Rename a table:

```bash
python sql_impact_analyzer.py \
  --repo-path ./my-repo \
  --table main.sales.orders \
  --operation rename_table \
  --new-name main.sales.orders_v2
```

Add a column:

```bash
python sql_impact_analyzer.py \
  --repo-path ./my-repo \
  --table main.sales.orders \
  --operation add_column \
  --column discount_pct \
  --data-type "DECIMAL(5,2)" \
  --comment "Discount percentage"
```

Drop a column (report only; code changes are manual):

```bash
python sql_impact_analyzer.py \
  --repo-path ./my-repo \
  --table main.sales.orders \
  --operation drop_column \
  --column status
```

Multiple operations can be supplied as JSON, either inline or from a file:

```bash
python sql_impact_analyzer.py \
  --repo-path ./my-repo \
  --table main.sales.orders \
  --ops-json ops.json \
  --apply
```

```json
[
  {"kind": "rename_column", "column": "amount", "new_column": "order_amount"},
  {"kind": "add_column", "column": "discount_pct", "data_type": "DECIMAL(5,2)"}
]
```

Useful flags:

| Flag | Purpose |
| --- | --- |
| `--apply` | Approve and write every proposed rename after backing up files. |
| `--rename-policy {reviewed,conservative}` | Full rename plan by default; opt into the earlier automatic-only policy if needed. |
| `--reports-needed` | Opt in to report and SQL-script files (off by default). |
| `--output-dir PATH` | Used only with reports enabled. Relative paths, e.g. `docs/reports`, are relative to the scanned repo. |
| `--default-catalog` | Catalog used when `--table` is short. |
| `--default-schema` | Schema used when `--table` is short. |
| `--no-lineage` | Skip Unity Catalog lineage queries. |
| `--include-query-history` | Also query `system.query.history`. |
| `--lookback-days N` | Lineage lookback window (default 30). |
| `--max-depth N` | Max transitive downstream lineage depth (default 3). |
| `--strict-short-names` | Flag unresolved short/template qualifiers; blocks their edits only with the conservative policy. |
| `--scan-all-files` | Scan columns in every file, not only files that reference the table. |
| `--fail-on-manual` | Exit with code 3 if any reference still needs manual review. |
| `--fail-on-risk {low,medium,high}` | Exit with code 3 when risk is at least this threshold. |
| `--json` | Print the machine-readable report instead of the summary. |
| `--print-report` | Print the Markdown report. |
| `--debug` | Print a traceback on failure. |

## Quick start: Databricks notebook

Copy `sql_impact_analyzer.py` to the root of a Repo, then run:

```python
import sys
sys.path.insert(0, "/Workspace/Repos/me/my-repo")

from sql_impact_analyzer import run_impact_analysis

report = run_impact_analysis(
    repo_path="/Workspace/Repos/me/my-repo",
    table="main.sales.orders",
    operations=[
        {"kind": "rename_column", "column": "amount", "new_column": "order_amount"}
    ],
    apply=False,          # dry run first
    reports_needed=False, # table only; no report/SQL files
    include_lineage=True,
)

print(report.to_markdown())
# Or use the ready-made notebook driver for a native Databricks results table.
rows = report.impact_rows()

# After reviewing ALL before/after rows:
applied = run_impact_analysis(
    repo_path=report.repo_path,
    table="main.sales.orders",
    operations=[{"kind": "rename_column", "column": "amount", "new_column": "order_amount"}],
    apply=True,
    reviewed_plan=report,  # exact preview; no rescan or second review gate
)
```

When an active Spark session exists, the analyzer uses it automatically for table
metadata and lineage. You can pass `spark=spark` explicitly. If no session is available,
the code scan still works; metadata-dependent script sections are marked as TODOs.

A ready-to-run notebook driver is included as `databricks_impact_analysis.py`. Import it
into the Repo and attach it to a cluster. It creates widgets for the repo path, optional
tool folder, table, operation, apply flag, output folder, lineage options (including
transitive depth), and an optional `fail_on_risk` gate.

The analysis cell rereads widget values and reloads `sql_impact_analyzer.py` on
**every run**. After switching `apply=false` to `apply=true`, rerunning that cell
uses the new value rather than a stale variable. The loaded version/path and
effective `apply`, `reports_needed`, and strict-mode settings are printed.
The notebook caches the latest dry-run plan in memory. Toggle `apply=true` and rerun
the analysis cell (then the results cells): it applies **all proposed renames** from
that preview. Applied rename results have `status=applied`, not `manual_review`.
Changed rename parameters/files require a fresh `apply=false` preview. A new notebook
session has no cached plan; `apply=true` then scans and approves the current proposals.

### Workspace layout

The simplest layout puts the tool at the root of the Repo it scans:

```
my-repo/
├── sql_impact_analyzer.py
├── databricks_impact_analysis.py
├── notebooks/
├── sql/
└── ...
```

Set `repo_path` to `/Workspace/Repos/me/my-repo` (or the equivalent Git-folder path) and
leave `tool_path` blank. The analyzer automatically skips its own two files, so its
documentation examples do not appear as matches.

If you want to keep the tool outside the scanned code, use a separate folder:

```
/Workspace/Users/me/sql-impact-tools/
├── sql_impact_analyzer.py
└── databricks_impact_analysis.py
```

Set `repo_path` to the code repo and `tool_path` to
`/Workspace/Users/me/sql-impact-tools`. The notebook can live in either folder.

### Running as a Databricks job

Create a job with a **Notebook** task pointing at `databricks_impact_analysis.py`, then
pass the widget names as task parameters: `repo_path`, `tool_path`,
`default_catalog`, `default_schema`, `table`, `operation`, `new_table`, `column`,
`new_column`, `data_type`, `apply`, `reports_needed`, `output_dir`,
`include_lineage`, `include_query_history`, `lookback_days`, `max_depth`,
`strict_short_names`, `scan_all_files`, and `fail_on_risk`.

* Use `apply = false` for scheduled or automated scans. A job runs against a checkout,
  so code edits made with `apply = true` may not be committed back to Git. Run
  `apply = true` from an interactive Repo session and commit the result.
* Enable `reports_needed=true` and set `output_dir` to a Unity Catalog volume (for example
  `/Volumes/main/ops/sql_impact/<run-id>`) if you want reports to survive the job
  cluster. The job identity needs `USE CATALOG`, `USE SCHEMA`, and `WRITE VOLUME` (or
  ownership) on the volume.
* Grant the job's run-as identity read access to the code repo. For lineage, it also
  needs `SELECT` on the relevant `system.access` tables; without it, the report records
  a warning and continues.
* Use a Unity Catalog-enabled cluster to get live metadata and lineage. Without it, the
  scan still works and the metadata-dependent script sections are marked as TODOs.

### Do I need a volume?

Not for the analysis itself. Reports are disabled by default. When enabled, small
report/script/diff files go to `<repo>/_sql_impact/<timestamp>/` unless overridden.
A volume is useful when the repo is read-only,
when a job checkout is ephemeral, or when you want a stable artifact location across
runs.

With reports enabled, generated `01_backup.sql` uses `DEEP CLONE` to create a backup **table** in Unity
Catalog, not a volume. The data backup does not need a volume.

## Output folder

**`reports_needed=false` (default):** no reports, SQL scripts, or output folder are
created. The native notebook table and `report.impact_rows()` still work. Source
updates are independent of report generation. Safety backups are the exception:
when applying changes, they are created outside the source repo.

**`reports_needed=true`:** output is `<repo>/_sql_impact/<timestamp>/`, or set
`output_dir="docs/reports"`. If the default repo output is not writable, a temporary
directory is used. Generated directories have a marker and are excluded from future
scans, even when reports are later disabled.

The following files are generated **only when reports are enabled**, except the code
backup and restore script needed for actual writes:

| File | Description |
| --- | --- |
| `impact_report.md` | Human-readable report with line-level matches, warnings, and diffs. |
| `impact_analysis.csv` | One row per original source line: `file_path`, `file_name`, `before`, `after`, `line_number`, plus cell, table, status and notes. |
| `impact_report.json` | Full machine-readable report. |
| `manifest.json` | Report plus before/after hashes for every touched file. |
| `matches.csv` | Every match as a CSV row. |
| `code_changes.diff` | Unified diff for all proposed code changes. |
| `dependency_graph.dot` | Graphviz DOT graph: files -> table, upstream -> table, table -> downstream. Render with `dot -Tsvg`. |
| `00_preflight.sql` | Inspect schema, properties, grants, history, and row count. |
| `01_backup.sql` | `DEEP CLONE` backup, with a CTAS fallback. |
| `02_alter_inplace.sql` | Preferred `ALTER TABLE` path. |
| `03_rebuild_table.sql` | Fallback rebuild for no column mapping or partition columns. |
| `04_validate.sql` | Row counts, schema, sample rows, and per-column checks. |
| `05_rollback.sql` | Delta time travel / DEEP CLONE restore plus table rename reversal. |
| `06_grants.sql` | Re-apply owner/grants after a rebuild. |
| `lineage_queries.sql` | Manual system-table lineage queries (when lineage is enabled). |
| `README_MIGRATION.txt` | Short runbook for the generated scripts. |
| `code_backup/<run>/` | Original copies of modified files; outside the repo on temporary storage when reports are off. |
| `restore_code.py` | Copies every backup back to its original location. |

Run the SQL scripts in numeric order. `02_alter_inplace.sql` and
`03_rebuild_table.sql` are alternative paths; do not run both. `05_rollback.sql`
is for rollback only, not part of a successful forward migration.

### Before / after table (both apply modes)

`databricks_impact_analysis.py` displays the following as a native results table.
With reports enabled, the same rows are in `impact_analysis.csv` and
`impact_report.json` (`impact_rows`).
For Python callers, use `report.impact_rows()`.

| file_path | file_name | before | after | line_number |
| --- | --- | --- | --- | --- |
| /Workspace/my-repo/orders.sql | orders.sql | SELECT amount, amount * 2 FROM {cat}.{schema}.orders; | SELECT order_amount, order_amount * 2 FROM {cat}.{schema}.orders; | 12 |

* `before` is retained from the original scan, even after a successful apply.
* `after` is the **full planned line**, combining all proposed rename edits on that
  line, including previously flagged tokens. Preview/apply use the same edit policy.
* Rename `status` is `planned`, `applied`, `not_applied` (a failed/stale write), or
  `conflict` (contradictory edits). `after` remains a plan if a write failed; check
  status/errors, not just the preview.
* Full reviewed renames have `manual_review=false`, empty `review_reason`/`action`,
  and no second review gate. The notebook omits these compatibility columns for
  reviewed rename results. `note` shows scope advisories during preview and approval
  after apply; original detector notes remain available in match JSON for auditing.
* `manual_review` statuses/reasons are retained for add/drop remediation and the
  optional conservative policy. `pending_auto_matches` counts selected edits not
  yet written; a failed write is an error, not a manual-review item.
* `.py`/`.sql` line numbers refer to the original file. `.ipynb` line numbers are
  cell-local, distinguished by the `cell` column.
* No HTML renderer or HTML report is included. Use Markdown, CSV, JSON or the native
  Databricks table instead.

### Scope detection and rename approval

The detector recognizes the following. In the default reviewed policy it provides
confidence/advisories, not a second approval gate. The optional conservative policy
edits only provable cases:

* `{outcatalog}.{schema}.hospital_encounter`, `${catalog}.${schema}.table`, and simple
  `{{ catalog }}.{{ schema }}.table` qualifiers. Parameters are preserved, never replaced
  by hard-coded environment names. Job values are not evaluated or inferred.
* Destination INSERT column lists, unqualified MERGE/UPDATE assignment targets, and
  SELECT columns from a single source are resolved separately. Other-source candidates
  are flagged in the full preview and included when approved; the conservative policy
  leaves them unchanged.
* Target aliases, simple single-source passthrough CTEs and derived tables. Explicit
  output aliases remain stable; ambiguous detected references receive scope advisories.
* Python DataFrame copies/chains, multiline selectors, attributes (`df.amount`),
  subscripts (`df["amount"]`), common column expressions/aggregates, and simple table
  string constants/f-strings. Reassignments and notebook cell order are respected.
* Short table references with explicit matching `USE CATALOG` / `USE SCHEMA` context.
* Unqualified join columns when exactly one target-derived source can own them and
  all other source schemas exclude the column. Complete repository `CREATE TABLE`
  declarations or cached read-only Spark metadata provide this proof. Conflicting
  declarations, later ALTERs, unavailable schemas, and columns present on multiple
  sources cannot prove ownership. In reviewed mode these candidates are still
  included in the full preview; only conservative mode leaves them manual.
  Repository declarations must match the schemas used by the
  jobs; declaration-based edits are marked medium-confidence and warned about.
  No job code is executed to discover parameter values.

Keep `strict_short_names=false` for normal template matching. Strict mode deliberately
flags unresolved qualifiers; it only blocks edits with the conservative policy.
Add/drop column query rewrites remain manual:
choosing a replacement expression or removing a business calculation is not a safe rename.

### Upgrading from manual-review-only rename results

Version **1.6.0** changes the default workflow to:

1. Replace **both `.py` files** and run setup once. Verify the printed version/path.
2. Run `apply=false` and review the **full** `before`/`after` table.
3. Switch to `apply=true`: all proposed renames are written, including those the old
   version labeled manual. No extra widget or approval flag is needed.
4. If a source file/rename parameter changes, rerun `apply=false` before approving.

Use `operation=rename_column` plus `new_column` for replacement. `drop_column` still
does not invent a query rewrite. Conflicting edits and actual read/write errors fail
explicitly instead of silently skipping references. CLI returns `2` for these errors;
`3` remains for configured risk/manual gates or blocked conservative renames.

## Supported operations

| Kind | Auto code edits | Notes |
| --- | --- | --- |
| `rename_table` | Yes, for table references | Updates SQL, DataFrame/API strings, notebooks, and config values. |
| `rename_column` | Yes, every proposed rename after approval | Full preview includes flagged/ambiguous candidates; conservative policy is available separately. |
| `add_column` | No | Reports wildcard/positional writers; generates `ALTER TABLE ... ADD COLUMNS`. |
| `drop_column` | No | Reports every reference and generates the ALTER/rebuild; code edits are manual. |

Operation object fields:

```json
{
  "kind": "rename_column",
  "new_name": "main.sales.orders_v2",
  "column": "amount",
  "new_column": "order_amount",
  "data_type": "DECIMAL(10,2)",
  "comment": "Order amount",
  "nullable": true,
  "default": null
}
```

Only the fields relevant to the chosen `kind` are used.

## CI / job gating

* `--fail-on-risk high` exits with code `3` when the aggregate risk level is at least
  `high`. `--fail-on-manual` exits with code `3` when any reference still needs manual
  review. Use this to gate a deployment in CI or a Databricks job.
* The notebook driver's `fail_on_risk` widget raises an error to fail a job when risk
  meets the chosen threshold.
* `--json` prints the full machine-readable report for downstream tooling.
* Default reviewed renames do not fail a manual-review gate. Configured risk gates
  remain independent. I/O errors, changed reviewed files, or conflicting edits are
  real failures, not manual-review items.

## What is detected

* SQL: `FROM`, `JOIN`, `INSERT INTO`, `MERGE INTO`, `UPDATE`, `DELETE FROM`,
  `CREATE/ALTER/DROP TABLE`, `OPTIMIZE`, `VACUUM`, `TRUNCATE`, and nested queries.
* Python/Scala: `spark.table`, `spark.read.table`, `saveAsTable`, `insertInto`,
  `toTable`, `writeTo`, `DeltaTable.forName`, `dlt.read`, `dlt.read_stream`, and SQL
  strings passed to `spark.sql`.
* Databricks notebooks: only code cells are scanned and edited; Markdown cells and
  notebook metadata are preserved.
* Databricks Python files: SQL in `# MAGIC` lines is recognized.
* Config/documentation: YAML/JSON/TOML/INI/properties values and Markdown code blocks.
* Columns: SQL identifiers, qualified references, string literals in DataFrame calls,
  attribute access, DDL definitions, partition/clustering clauses, and exact config
  values.
* Risk patterns: wildcards, positional inserts, `MERGE` star updates, streaming,
  dynamic table names, partition/clustering columns, missing column mapping, and
  references to columns that are not present in the live schema.

## Live metadata and lineage

On a Databricks cluster the analyzer runs, best-effort:

* `DESCRIBE TABLE EXTENDED` for schema, provider, table type, location, owner, and
  properties.
* `DESCRIBE DETAIL` for Delta properties, partition columns, clustering columns, and
  the current version.
* `SHOW GRANTS ON TABLE` for owner/grants.
* `DESCRIBE HISTORY ... LIMIT 1` for the rollback version.
* `system.access.table_lineage`, `system.access.column_lineage`, and optionally
  `system.query.history` for runtime impact.

System-table access is optional. If the tables are disabled or the caller lacks
permission, the report records a warning and the rest of the analysis continues.

## Column mapping and rebuilds

Databricks requires Delta column mapping for in-place column rename/drop. The generated
`02_alter_inplace.sql` checks `delta.columnMapping.mode` and includes the in-place
statement. If metadata shows that mapping is disabled, or the column is a partition or
clustering column, the in-place statement is commented out and
`03_rebuild_table.sql` is the intended path.

The rebuild script:

1. Creates a new table with the post-change schema.
2. Copies data with an explicit column list (never `SELECT *`).
3. Compares row counts.
4. Renames the old table to `__old_<timestamp>` and the new table to the target name.
5. Leaves the old table in place for validation and manual cleanup.

A rebuild is **not atomic**. Stop writers and streams before the name swap. Re-apply
grants and owner with `06_grants.sql`.

## Comparison with similar tools

We reviewed **`skavade00/databricks-impact-analyzer`** (MIT). That project is read-only
analysis and has some excellent ideas; **DBX SQL Agent** adopts a few of them while
adding safe execution.

| Capability | `skavade00/databricks-impact-analyzer` | DBX SQL Agent |
| --- | --- | --- |
| Static scan (SQL / Python / notebooks / `databricks.yml` / job JSON) | Yes | Yes (we scan YAML/JSON config and Databricks `# MAGIC` too) |
| Unity Catalog lineage | Direct + transitive downstream | Direct + transitive downstream (`--max-depth`) |
| Dependency graph | Graphviz DOT + inline HTML SVG | Graphviz DOT artifact (`dependency_graph.dot`) |
| Severity / CI gate | `--fail-on` severity | risk levels + `--fail-on-risk` + `--fail-on-manual` |
| Constant propagation (`TBL = "..."; spark.table(TBL)`) | Yes | Simple same-scope Python string constants + DataFrame tracking |
| Job/file mapping (`databricks.yml` -> jobs) | Yes | Scans `databricks.yml` for table refs; no job rollup yet |
| Safe code edits | No | Yes: rename table/column, backup + restore, atomic write, concurrency check |
| Rename approval | N/A | full before/after preview, then apply all; optional conservative automatic-only policy |
| Drop-column remediation | reports | reports; code edits intentionally manual |
| Generated SQL runbook | No | `00`–`06` + rollback + rebuild + grants + lineage |
| Delta column-mapping / rebuild fallback | detection | generates in-place vs rebuild + `DEEP CLONE` backup |
| Databricks notebook driver | widgets | widgets + `tool_path` + `fail_on_risk` |
| Run as Databricks job | CLI + Python task | notebook task + CLI |
| Packaging | `pip install`, `impact-analyzer` CLI | `pip install`, `dbx-sql-agent` CLI |
| Dependencies | none required; optional SDK/YAML | none required |

Ideas such as severity/fail-on, a dependency graph, transitive lineage, and a packaged
CLI were inspired by that project. No upstream code was copied; this implementation is
independent. Both projects are MIT licensed.

## Limitations

* Matching is heuristic, not a full SQL parser. Runtime table-name expressions,
  imported constants, templating logic, and generated code may be missed or
  misclassified. Simple same-scope Python string constants/f-strings are supported;
  scanned code is never executed.
* `{catalog}` / `{schema}` template parts in scanned SQL are matched conservatively:
  they match real catalog/schema values, but this analyzer does not read job
  parameters to resolve them. Pass `table=actual_catalog.actual_schema.actual_table`
  (or `default_catalog` / `default_schema` for short table names). Generated SQL uses
  real table names, not `{}`. For `rename_table`, `{}` catalog/schema prefixes in
  scanned code are preserved and only the table identifier is renamed; review anyway.
* Python DataFrame provenance is tracked in source order within function/module
  scopes and notebook cells. Joins, branch-dependent assignments, helper return values,
  imported variables, and explicit output-contract changes may be unresolved.
  Review these candidates carefully: default apply approves them when included in the
  preview. Scala/R do not have equivalent AST-based DataFrame provenance.
* "All" means every proposed rename, not every textual occurrence or every live
  lineage dependency. Literal data, stable output aliases, unrelated SQL statements,
  and files with no detected proposal are not blindly rewritten. New files discovered
  after a cached preview require a new preview to be included.
* SQL dialect coverage is focused on Spark SQL / Databricks SQL. Other dialects may
  produce false positives or misses.
* The rebuild script cannot reconstruct generated columns, check constraints, row
  filters, column masks, Delta features, or external-table storage settings. Review the
  TODOs and warnings in the generated scripts.
* `DEEP CLONE` does not copy owner, grants, or all table properties. Use
  `06_grants.sql` and verify properties.
* Streaming tables and column mapping have interaction rules. Stop streams before a
  rebuild and test the change on a copy.
* Delta time travel retention may be shorter than your rollback window. Keep the
  backup table until validation is complete.
* The tool never creates a local Spark session. Without a cluster, live metadata and
  lineage are skipped.

## Development

Run the tests without Spark:

```bash
python -m pytest tests -q
```

The test suite covers qualified-name parsing, operation validation, table/column
scanning, alias-aware column handling, notebook editing, backup/restore, manual
drop-column behavior, add-column warnings, metadata-aware script generation, template
matching, DataFrame receiver tracking, CTEs, combined line previews in both modes,
concurrent-change refusal, and the absence of HTML output.
It also checks no-file report-off runs, current-widget reads, module reloads,
per-reason diagnostics, schema-proven join updates, and a 70-reference/36-file
apply/restore regression fixture.
Reviewed-mode tests also apply all 70 previously manual references **without peer
schemas**, verify exact preview reuse across notebook module reloads, and reject
stale/modified plans before writing.

The example repository under `examples/repo` contains SQL, a notebook, a Databricks
Python file, a config file, and deliberately unrelated lookalike names.
