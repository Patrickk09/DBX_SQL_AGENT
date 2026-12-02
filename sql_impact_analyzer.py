"""
sql_impact_analyzer.py
======================

Databricks-friendly SQL impact analysis and safe schema-change planner.

What it does
------------
1. Scans a repository (Repos / Workspace / local / DBFS mount) for references to
   a table and, optionally, one of its columns.
2. Produces a line-level impact report (path, line, before/after, confidence)
   plus unified diffs, Markdown, JSON, and a CSV line-impact table.
3. Applies every proposed table / column rename after approval (dry-run by default).
4. Generates runnable SQL scripts for a live table migration:
   preflight, backup (DEEP CLONE), in-place ALTER, rebuild fallback,
   validation, rollback and grants.
5. Optionally pulls Unity Catalog lineage and recent query history from system
   tables to show runtime impact outside the repository.

Design rules
------------
* Dry-run by default. `apply=True` is required to write files.
* Dry-run shows the complete rename plan, including scope advisories.
  `apply=True` approves all proposed renames, not a second manual-review gate.
* Code is backed up before any write; a restore script is generated.
* Renames are auto-edited. Add/drop column impacts are reported, but query
  semantics are not guessed: drop-column code edits are manual by design.
* Report/script generation is opt-in. Enabled scripts contain clearly marked
  TODOs when Spark metadata is unavailable instead of fabricating a schema.
* Every network/Spark operation is best-effort. A missing system table or
  permission downgrades the report; it does not crash the run.

Quick start (Databricks notebook)
---------------------------------
    import sys
    sys.path.insert(0, "/Workspace/Repos/me/my-repo")
    from sql_impact_analyzer import run_impact_analysis

    report = run_impact_analysis(
        repo_path="/Workspace/Repos/me/my-repo",
        table="main.sales.orders",
        operations=[{"kind": "rename_column",
                     "column": "amount", "new_column": "order_amount"}],
        apply=False,
    )
    print(report.to_markdown())

Quick start (CLI)
-----------------
    python sql_impact_analyzer.py \
      --repo-path ./repo --table main.sales.orders \
      --operation rename_column --column amount --new-column order_amount

Add `--apply` to write code changes.
"""

from __future__ import annotations

import argparse
import ast
import base64
import copy
import csv
import dataclasses
import datetime as _dt
import difflib
import fnmatch
import functools
import hashlib
import json
import keyword
import os
import re
import shutil
import sys
import tempfile
import traceback
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

__version__ = "1.6.0"

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SUPPORTED_EXTENSIONS: Tuple[str, ...] = (
    ".sql",
    ".py",
    ".scala",
    ".ipynb",
    ".yaml",
    ".yml",
    ".json",
    ".toml",
    ".ini",
    ".cfg",
    ".conf",
    ".properties",
    ".md",
)

DEFAULT_EXCLUDE_DIRS: Tuple[str, ...] = (
    ".git",
    ".hg",
    ".svn",
    ".venv",
    "venv",
    "env",
    "__pycache__",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".tox",
    ".idea",
    ".vscode",
    "node_modules",
    "target",
    "build",
    "dist",
    "out",
    "_sql_impact",
    "code_backup",
    ".sql_impact",
    "sql_impact_output",
    "site-packages",
)

DEFAULT_EXCLUDE_FILES: Tuple[str, ...] = (
    "package-lock.json",
    "poetry.lock",
    "yarn.lock",
    "pnpm-lock.yaml",
    "*.min.js",
    "*.map",
    "*.log",
)

SQL_KEYWORDS = {
    "select", "from", "where", "group", "by", "order", "having", "limit",
    "join", "inner", "left", "right", "full", "outer", "cross", "semi",
    "anti", "on", "using", "as", "and", "or", "not", "in", "is", "null",
    "case", "when", "then", "else", "end", "union", "all", "distinct",
    "insert", "into", "values", "update", "set", "delete", "merge",
    "create", "table", "view", "database", "schema", "catalog", "drop",
    "alter", "add", "column", "columns", "rename", "to", "replace",
    "overwrite", "partition", "partitioned", "cluster", "clustered",
    "using", "tblproperties", "location", "comment", "if", "exists",
    "temporary", "temp", "external", "managed", "delta", "parquet",
    "orc", "json", "csv", "avro", "text", "binaryfile", "jdbc",
    "copy", "optimize", "vacuum", "analyze", "truncate", "describe",
    "cache", "uncache", "refresh", "msck", "repair", "show", "tables",
    "extended", "history", "detail", "restore", "version", "timestamp",
    "deep", "shallow", "clone", "streaming", "materialized", "live",
    "with", "recursive", "lateral", "pivot", "unpivot", "tablesample",
    "window", "qualify", "distribute", "sort", "zorder", "constraint",
    "references", "primary", "foreign", "key", "generated", "always",
    "default", "not", "null", "enable", "disable", "feature", "owner",
    "grant", "revoke", "privileges", "modify", "usage", "select",
    "execute", "immediate", "declare", "begin", "commit", "rollback",
    "return", "returns", "function", "procedure", "call", "explain",
    "format", "options", "path", "load", "data", "local", "inpath",
}

TABLE_INTRO_KEYWORDS = {
    "from", "join", "into", "update", "table", "view", "using",
    "optimize", "vacuum", "analyze", "truncate", "describe", "cache",
    "uncache", "refresh", "restore", "clone", "references", "overwrite",
    "convert",
}

CLAUSE_BOUNDARIES = {
    "where", "group", "having", "limit", "qualify", "window", "union",
    "except", "intersect", "minus", "on", "set", "values", "returning",
    "when", "then", "else", "end", "select", "lateral", "pivot",
    "unpivot", "tablesample", "cluster", "distribute", "sort", "zorder",
    "partitioned", "partition", "with", "insert", "delete", "update",
    "merge", "create", "alter", "drop", "comment", "grant", "revoke",
    "show", "describe", "explain", "using", "from", "join", "into",
}

FORMAT_KEYWORDS = {
    "delta", "parquet", "orc", "json", "csv", "avro", "text",
    "binaryfile", "jdbc", "snowflake", "redshift", "bigquery", "sqlserver",
    "postgresql", "mysql", "teradata", "netezza", "hive", "libsvm",
}

SIMPLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")

# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class Operation:
    """A requested schema operation."""

    kind: str
    new_name: Optional[str] = None
    column: Optional[str] = None
    new_column: Optional[str] = None
    data_type: Optional[str] = None
    comment: Optional[str] = None
    nullable: bool = True
    default: Optional[str] = None

    def describe(self) -> str:
        if self.kind == "rename_table":
            return "rename_table -> {0}".format(self.new_name)
        if self.kind == "add_column":
            return "add_column {0} {1}".format(self.column, self.data_type)
        if self.kind == "drop_column":
            return "drop_column {0}".format(self.column)
        if self.kind == "rename_column":
            return "rename_column {0} -> {1}".format(self.column, self.new_column)
        return self.kind

    def to_dict(self) -> Dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class TableTarget:
    parts: List[str]
    original: str

    @property
    def full_name(self) -> str:
        return ".".join(self.parts)

    @property
    def table(self) -> str:
        return self.parts[-1]

    @property
    def schema(self) -> Optional[str]:
        return self.parts[-2] if len(self.parts) >= 2 else None

    @property
    def catalog(self) -> Optional[str]:
        return self.parts[-3] if len(self.parts) >= 3 else None


@dataclasses.dataclass
class ColumnMetadata:
    name: str
    data_type: str = ""
    comment: Optional[str] = None
    nullable: Optional[bool] = None
    is_partition: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class TableMetadata:
    full_name: str
    exists: Optional[bool] = None
    table_type: Optional[str] = None
    provider: Optional[str] = None
    location: Optional[str] = None
    owner: Optional[str] = None
    comment: Optional[str] = None
    columns: List[ColumnMetadata] = dataclasses.field(default_factory=list)
    partition_columns: List[str] = dataclasses.field(default_factory=list)
    clustering_columns: List[str] = dataclasses.field(default_factory=list)
    properties: Dict[str, str] = dataclasses.field(default_factory=dict)
    current_version: Optional[int] = None
    grants: List[Dict[str, str]] = dataclasses.field(default_factory=list)
    error: Optional[str] = None
    loaded: bool = False

    def column(self, name: str) -> Optional[ColumnMetadata]:
        needle = unquote_identifier(name).lower()
        for col in self.columns:
            if col.name.lower() == needle:
                return col
        return None

    def is_partition_column(self, name: str) -> bool:
        needle = unquote_identifier(name).lower()
        return any(c.lower() == needle for c in self.partition_columns)

    def is_clustering_column(self, name: str) -> bool:
        needle = unquote_identifier(name).lower()
        return any(c.lower() == needle for c in self.clustering_columns)

    def column_mapping_mode(self) -> str:
        for key, value in self.properties.items():
            if key.lower() == "delta.columnmapping.mode":
                return str(value).lower()
        return "none"

    def is_delta(self) -> bool:
        provider = (self.provider or "").lower()
        if provider == "delta":
            return True
        return any(k.lower().startswith("delta.") for k in self.properties)

    def to_dict(self) -> Dict[str, Any]:
        data = dataclasses.asdict(self)
        return data


@dataclasses.dataclass
class FileUnit:
    """A scan/edit unit. One per file, or one per notebook code cell."""

    index: int
    unit_id: Optional[str]
    text: str
    language: str
    line_base: int = 1


@dataclasses.dataclass
class LoadedFile:
    path: str
    rel_path: str
    raw: str
    units: List[FileUnit]
    encoding: str = "utf-8"
    newline: str = "\n"
    is_notebook: bool = False
    notebook: Optional[Dict[str, Any]] = None
    original_hash: str = ""
    error: Optional[str] = None


@dataclasses.dataclass
class ImpactMatch:
    path: str
    rel_path: str
    unit_index: int
    unit_id: Optional[str]
    line: int
    column: int
    start: int
    end: int
    matched: str
    replacement: Optional[str]
    kind: str
    operation: str
    confidence: str = "high"
    auto_fixable: bool = False
    applied: bool = False
    note: str = ""
    context: str = ""
    before: str = ""
    after: Optional[str] = None
    approval_override: bool = False
    detector_note: str = ""
    edit_error: str = ""

    @property
    def review_reason(self) -> str:
        if self.edit_error:
            return "conflicting_edits"
        if self.auto_fixable:
            return ""
        text = self.note.lower()
        checks = (
            ("intentionally manual", "drop_column_manual"),
            ("strict", "strict_short_names"),
            ("conflicting overlapping", "conflicting_edits"),
            ("catalog/schema move", "template_move"),
            ("different source/write table", "other_table"),
            ("not a target-table alias", "other_table"),
            ("global scan", "unscoped_scan"),
            ("comment", "comment"),
            ("multi-table", "ambiguous_sql_source"),
            ("not resolved in this query block", "ambiguous_sql_source"),
            ("could not tie", "unresolved_dataframe"),
            ("attribute access", "unresolved_dataframe"),
            ("unqualified table name", "unqualified_table"),
        )
        return next((reason for needle, reason in checks if needle in text), "unresolved_reference")

    @property
    def location(self) -> str:
        if self.unit_id:
            return "{0} [{1}]:{2}".format(self.rel_path, self.unit_id, self.line)
        return "{0}:{1}".format(self.rel_path, self.line)

    def to_dict(self) -> Dict[str, Any]:
        data = dataclasses.asdict(self)
        data["location"] = self.location
        data["file_path"] = self.path
        data["file_name"] = os.path.basename(self.path)
        data["line_number"] = self.line
        data["review_reason"] = self.review_reason
        return data


@dataclasses.dataclass
class WarningItem:
    path: str
    rel_path: str
    unit_id: Optional[str]
    line: Optional[int]
    severity: str
    kind: str
    message: str
    snippet: str = ""

    @property
    def location(self) -> str:
        base = self.rel_path or self.path
        if self.unit_id:
            base += " [{0}]".format(self.unit_id)
        if self.line:
            base += ":{0}".format(self.line)
        return base

    def to_dict(self) -> Dict[str, Any]:
        data = dataclasses.asdict(self)
        data["location"] = self.location
        return data


@dataclasses.dataclass
class FileChange:
    loaded: LoadedFile
    matches: List[ImpactMatch] = dataclasses.field(default_factory=list)
    updated_raw: Optional[str] = None
    diff: str = ""
    applied: bool = False
    backup_path: Optional[str] = None
    error: Optional[str] = None

    @property
    def auto_fixable_count(self) -> int:
        return sum(1 for m in self.matches if m.auto_fixable)

    @property
    def manual_count(self) -> int:
        return sum(1 for m in self.matches if not m.auto_fixable and not m.edit_error)


@dataclasses.dataclass
class ImpactReport:
    repo_path: str
    table: str
    operations: List[Operation]
    apply: bool
    generated_at: str
    output_dir: str
    files_scanned: int = 0
    files_impacted: int = 0
    matches: List[ImpactMatch] = dataclasses.field(default_factory=list)
    warnings: List[WarningItem] = dataclasses.field(default_factory=list)
    file_changes: List[FileChange] = dataclasses.field(default_factory=list)
    metadata: Optional[TableMetadata] = None
    lineage: Dict[str, Any] = dataclasses.field(default_factory=dict)
    scripts: Dict[str, str] = dataclasses.field(default_factory=dict)
    artifacts: Dict[str, str] = dataclasses.field(default_factory=dict)
    risk_level: str = "low"
    risk_reasons: List[str] = dataclasses.field(default_factory=list)
    errors: List[str] = dataclasses.field(default_factory=list)
    backup_root: Optional[str] = None
    restore_script: Optional[str] = None
    applied: bool = False
    applied_files: int = 0
    applied_matches: int = 0
    remaining_matches: int = 0
    reports_needed: bool = False
    rename_policy: str = "reviewed"
    tool_version: str = __version__
    request_signature: str = ""
    plan_id: str = ""

    @property
    def is_reviewed_rename(self) -> bool:
        return self.rename_policy == "reviewed" and all(op.kind.startswith("rename_") for op in self.operations)

    def review_summary(self) -> List[Dict[str, Any]]:
        groups: Dict[str, List[ImpactMatch]] = defaultdict(list)
        for match in self.matches:
            if not match.auto_fixable and not match.edit_error:
                groups[match.review_reason].append(match)
        return [
            {"reason": reason, "count": len(matches), "action": REVIEW_ACTIONS[reason],
             "examples": [m.location for m in matches[:3]]}
            for reason, matches in sorted(groups.items())
        ]

    def impact_rows(self) -> List[Dict[str, Any]]:
        """One row per original source line; identical previews in both modes."""
        grouped: Dict[Tuple[str, int, int], List[ImpactMatch]] = defaultdict(list)
        for match in self.matches:
            grouped[(match.path, match.unit_index, match.line)].append(match)
        errors = {fc.loaded.path: fc.error for fc in self.file_changes if fc.error}
        rows = []
        for _, matches in sorted(grouped.items()):
            first = matches[0]
            automatic = [m for m in matches if m.auto_fixable]
            applied = any(m.applied for m in matches)
            manual = any(not m.auto_fixable and not m.edit_error for m in matches)
            status = "manual_review"
            if automatic:
                status = "applied" if applied else "planned"
                if self.apply and not applied:
                    status = "not_applied"
                if manual:
                    status += "_with_manual_review"
            if any(m.edit_error for m in matches):
                status = "conflict"
            notes = []
            for match in matches:
                if match.approval_override:
                    notes.append(
                        "Approved by apply=true; included in the reviewed rename plan."
                        if self.apply else
                        "Included in the full rename preview. Applying approves this proposal, including its scope advisory: "
                        + match.detector_note
                    )
                elif match.note:
                    notes.append(match.note)
                if match.edit_error:
                    notes.append(match.edit_error)
            rows.append({
                "file_path": first.path,
                "file_name": os.path.basename(first.path),
                "before": first.before,
                "after": first.after if first.after is not None else first.before,
                "line_number": first.line,
                "cell": first.unit_id or "",
                "table": self.table,
                "status": status,
                "applied": applied,
                "manual_review": manual,
                "review_reason": ", ".join(sorted({m.review_reason for m in matches if m.review_reason})),
                "action": " ".join(dict.fromkeys(
                    REVIEW_ACTIONS[m.review_reason] for m in matches if m.review_reason
                )),
                "note": " ".join(dict.fromkeys(notes + ([errors[first.path]] if first.path in errors else []))),
            })
        return rows

    def summary(self) -> Dict[str, Any]:
        auto = sum(1 for m in self.matches if m.auto_fixable)
        manual = sum(1 for m in self.matches if not m.auto_fixable and not m.edit_error)
        table_refs = sum(1 for m in self.matches if m.kind == "table_reference")
        column_refs = sum(1 for m in self.matches if m.kind == "column_reference")
        return {
            "table": self.table,
            "operations": [op.describe() for op in self.operations],
            "files_scanned": self.files_scanned,
            "files_impacted": self.files_impacted,
            "references": len(self.matches),
            "table_references": table_refs,
            "column_references": column_refs,
            "auto_fixable": auto,
            "manual_review": manual,
            "warnings": len(self.warnings),
            "risk_level": self.risk_level,
            "applied": self.applied,
            "applied_files": self.applied_files,
            "applied_matches": self.applied_matches,
            "remaining_matches": self.remaining_matches,
            "pending_auto_matches": sum(1 for m in self.matches if m.auto_fixable and not m.applied),
            "manual_review_reasons": {row["reason"]: row["count"] for row in self.review_summary()},
            "reports_needed": self.reports_needed,
            "rename_policy": self.rename_policy,
            "included_flagged_references": sum(m.approval_override for m in self.matches),
            "edit_conflicts": sum(bool(m.edit_error) for m in self.matches),
        }

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tool_version": self.tool_version,
            "rename_policy": self.rename_policy,
            "plan_id": self.plan_id,
            "generated_at": self.generated_at,
            "repo_path": self.repo_path,
            "table": self.table,
            "apply": self.apply,
            "reports_needed": self.reports_needed,
            "output_dir": self.output_dir,
            "summary": self.summary(),
            "risk_level": self.risk_level,
            "risk_reasons": self.risk_reasons,
            "operations": [op.to_dict() for op in self.operations],
            "metadata": self.metadata.to_dict() if self.metadata else None,
            "lineage": self.lineage,
            "matches": [m.to_dict() for m in self.matches],
            "impact_rows": self.impact_rows(),
            "review_summary": self.review_summary(),
            "warnings": [w.to_dict() for w in self.warnings],
            "files": [
                {
                    "path": fc.loaded.rel_path,
                    "matches": len(fc.matches),
                    "auto_fixable": fc.auto_fixable_count,
                    "manual": fc.manual_count,
                    "applied": fc.applied,
                    "backup_path": fc.backup_path,
                    "error": fc.error,
                }
                for fc in self.file_changes
            ],
            "scripts": self.scripts,
            "artifacts": self.artifacts,
            "backup_root": self.backup_root,
            "restore_script": self.restore_script,
            "errors": self.errors,
        }

    # Report renderers are added later in this module.


REVIEW_ACTIONS = {
    "strict_short_names": "Set strict_short_names=false for runtime-template matching, then rerun the preview.",
    "drop_column_manual": "For a column replacement use operation=rename_column and supply new_column; drop-column query rewrites remain manual.",
    "conflicting_edits": "Split conflicting operations into separate reviewed runs.",
    "template_move": "Review the runtime catalog/schema parameter changes for this table move.",
    "other_table": "This reference belongs to another source/write table; do not rename it for the selected target.",
    "unscoped_scan": "Use the exact target table or qualify its receiver; scan_all_files is discovery, not unrestricted replacement.",
    "comment": "Comment/documentation text is not automatically rewritten.",
    "ambiguous_sql_source": "Qualify the column with the target alias, or make source schemas available to prove ownership.",
    "unresolved_dataframe": "Use a target-derived DataFrame receiver; dynamic/helper/join output requires review.",
    "unqualified_table": "Use matching USE CATALOG/SCHEMA context or an explicit table-name-only scan scope.",
    "unresolved_reference": "Review the note and SQL/receiver context before changing this reference.",
}

# ---------------------------------------------------------------------------
# Identifier / path / text utilities
# ---------------------------------------------------------------------------


def split_qualified_name(name: str) -> List[str]:
    """Split `catalog.schema.table`, `schema.table` or `table` into parts.

    Backtick-quoted parts are supported. A quoted part may contain dots.
    """
    if name is None:
        raise ValueError("Table name is required")
    s = str(name).strip()
    if not s:
        raise ValueError("Table name is empty")
    parts: List[str] = []
    buf: List[str] = []
    in_backtick = False
    i = 0
    while i < len(s):
        ch = s[i]
        if ch == "`":
            if in_backtick and i + 1 < len(s) and s[i + 1] == "`":
                buf.append("`")
                i += 2
                continue
            in_backtick = not in_backtick
            i += 1
            continue
        if ch == "." and not in_backtick:
            part = "".join(buf).strip()
            if not part:
                raise ValueError("Invalid qualified name: {0!r}".format(name))
            parts.append(part)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    if in_backtick:
        raise ValueError("Unclosed backtick in name: {0!r}".format(name))
    part = "".join(buf).strip()
    if not part:
        raise ValueError("Invalid qualified name: {0!r}".format(name))
    parts.append(part)
    if len(parts) > 3:
        raise ValueError(
            "Expected table / schema.table / catalog.schema.table, got: {0!r}".format(name)
        )
    return parts


def unquote_identifier(name: str) -> str:
    s = str(name).strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ("`", '"'):
        s = s[1:-1]
        if s and s[0] in ("`", '"'):
            s = s.replace(s[0] * 2, s[0])
    return s


def _is_template_part(part: str) -> bool:
    s = unquote_identifier(part)
    return bool(re.fullmatch(
        r"(?:\{[A-Za-z_]\w*\}|\$\{[A-Za-z_]\w*\}|\{\{\s*[A-Za-z_]\w*\s*\}\})", s
    ))


def quote_identifier(name: str) -> str:
    return "`" + str(name).replace("`", "``") + "`"


def sql_name(parts: Sequence[str]) -> str:
    return ".".join(quote_identifier(p) for p in parts)


def sql_string(value: Optional[str]) -> str:
    if value is None:
        return "NULL"
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def suffix_match(ref_parts: Sequence[str], target_parts: Sequence[str]) -> bool:
    """True when ref_parts is a suffix of target_parts (case-insensitive).

    `{catalog}` / `{schema}` template parts in scanned SQL match any real
    catalog/schema value. The table name itself must still match. This does
    not resolve job parameters; `target_parts` must contain real values.
    """
    if not ref_parts or not target_parts:
        return False
    count = min(len(ref_parts), len(target_parts))
    ref_raw = list(ref_parts[-count:])
    ref = [unquote_identifier(p).lower() for p in ref_raw]
    target = [unquote_identifier(p).lower() for p in target_parts[-count:]]
    for index, part in enumerate(ref):
        # Only allow template wildcards for catalog/schema, not the table name.
        if index < len(ref) - 1 and _is_template_part(ref_raw[index]):
            continue
        if part != target[index]:
            return False
    return True


def normalize_path(path: str) -> str:
    p = str(path).strip()
    if p.startswith("dbfs:/"):
        p = "/dbfs/" + p[len("dbfs:/"):].lstrip("/")
    elif p.startswith("file:/"):
        p = p[len("file:/"):]
        if os.name == "nt" and re.match(r"^/[A-Za-z]:", p):
            p = p[1:]
    return os.path.normpath(os.path.abspath(os.path.expanduser(p)))


def relative_path(path: str, root: str) -> str:
    try:
        return os.path.relpath(path, root).replace(os.sep, "/")
    except Exception:
        return path.replace(os.sep, "/")


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="replace")).hexdigest()


def now_utc() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def timestamp_slug() -> str:
    return _dt.datetime.now().strftime("%Y%m%d_%H%M%S")


def line_info(text: str, pos: int) -> Tuple[int, int, str, int, int]:
    """Return (line_no, column_no, line_text, line_start, line_end)."""
    pos = max(0, min(pos, len(text)))
    line_start = text.rfind("\n", 0, pos) + 1
    line_end = text.find("\n", pos)
    if line_end == -1:
        line_end = len(text)
    line_no = text.count("\n", 0, pos) + 1
    line_text = text[line_start:line_end]
    if line_text.endswith("\r"):
        line_text = line_text[:-1]
    return line_no, pos - line_start + 1, line_text, line_start, line_end


def line_after_replacement(
    text: str, start: int, end: int, replacement: Optional[str]
) -> Optional[str]:
    if replacement is None:
        return None
    _, _, line_text, line_start, line_end = line_info(text, start)
    rel_start = start - line_start
    rel_end = min(end, line_end) - line_start
    if rel_end < rel_start:
        rel_end = rel_start
    return line_text[:rel_start] + replacement + line_text[rel_end:]


def apply_replacements(
    text: str, replacements: Sequence[Tuple[int, int, str]]
) -> str:
    """Apply non-overlapping replacements to text."""
    if not replacements:
        return text
    ordered = sorted(replacements, key=lambda x: (x[0], x[1]))
    filtered: List[Tuple[int, int, str]] = []
    last_end = -1
    for start, end, repl in ordered:
        if start < last_end:
            # Overlapping edit: keep the first one, it came from a higher-level match.
            continue
        filtered.append((start, end, repl))
        last_end = end
    out = text
    for start, end, repl in reversed(filtered):
        out = out[:start] + repl + out[end:]
    return out


def is_probably_text_file(path: str) -> bool:
    ext = os.path.splitext(path)[1].lower()
    return ext in SUPPORTED_EXTENSIONS


def _matches_any(name: str, patterns: Sequence[str]) -> bool:
    low = name.lower()
    return any(fnmatch.fnmatch(low, p.lower()) for p in patterns)


def _tool_own_files() -> set:
    """Absolute paths of the analyzer and its notebook driver.

    When the tool lives inside the repository it scans, its own documentation
    examples must not appear as impact matches (and must never be auto-edited).
    """
    here = os.path.dirname(os.path.abspath(__file__))
    return {
        os.path.normcase(os.path.abspath(__file__)),
        os.path.normcase(os.path.join(here, "databricks_impact_analysis.py")),
    }


def iter_repo_files(
    repo_path: str,
    include_extensions: Sequence[str] = SUPPORTED_EXTENSIONS,
    exclude_dirs: Sequence[str] = DEFAULT_EXCLUDE_DIRS,
    exclude_files: Sequence[str] = DEFAULT_EXCLUDE_FILES,
    max_file_size: int = 5_000_000,
) -> Iterable[str]:
    root = normalize_path(repo_path)
    include = tuple(e.lower() if e.startswith(".") else "." + e.lower() for e in include_extensions)
    exclude_names = {d.lower() for d in exclude_dirs}
    own_files = _tool_own_files()
    if os.path.isfile(root):
        ext = os.path.splitext(root)[1].lower()
        if ext in include:
            yield root
        return
    if not os.path.isdir(root):
        raise FileNotFoundError("Repository path not found: {0}".format(repo_path))
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        if _is_generated_report_dir(dirpath):
            dirnames[:] = []
            continue
        dirnames[:] = sorted(
            d for d in dirnames
            if d.lower() not in exclude_names and not d.startswith(".sql_impact")
        )
        for filename in sorted(filenames):
            if filename.lower() in {f.lower() for f in exclude_files}:
                continue
            if _matches_any(filename, exclude_files):
                continue
            ext = os.path.splitext(filename)[1].lower()
            if ext not in include:
                continue
            full = os.path.join(dirpath, filename)
            if os.path.normcase(os.path.abspath(full)) in own_files:
                continue
            try:
                if os.path.getsize(full) > max_file_size:
                    continue
            except OSError:
                continue
            yield full


def _is_generated_report_dir(path: str) -> bool:
    marker = os.path.join(path, ".sql_impact_generated.json")
    try:
        if os.path.getsize(marker) <= 4096:
            with open(marker, encoding="utf-8") as handle:
                return json.load(handle).get("generated_by") == "dbx_sql_agent"
    except (OSError, ValueError, AttributeError):
        pass
    # Recognise previous releases' custom output directories too.
    if all(os.path.isfile(os.path.join(path, name)) for name in (
        "impact_report.json", "manifest.json", "README_MIGRATION.txt"
    )):
        try:
            with open(os.path.join(path, "impact_report.json"), encoding="utf-8") as handle:
                header = handle.read(4096)
            return '"tool_version"' in header and '"repo_path"' in header
        except OSError:
            pass
    return False


def language_for_path(path: str) -> str:
    ext = os.path.splitext(path)[1].lower()
    if ext == ".sql":
        return "sql"
    if ext == ".py":
        return "python"
    if ext == ".scala":
        return "scala"
    if ext == ".ipynb":
        return "notebook"
    if ext in (".yaml", ".yml", ".json", ".toml", ".ini", ".cfg", ".conf", ".properties"):
        return "config"
    if ext == ".md":
        return "docs"
    return "text"


def _decode_bytes(data: bytes) -> Tuple[str, str]:
    if data.startswith(b"\xef\xbb\xbf"):
        return data.decode("utf-8-sig"), "utf-8-sig"
    for enc in ("utf-8", "cp1252", "latin-1"):
        try:
            return data.decode(enc), enc
        except UnicodeDecodeError:
            continue
    return data.decode("utf-8", errors="replace"), "utf-8"


def _notebook_language(notebook: Dict[str, Any], cell: Dict[str, Any], source: str) -> str:
    cell_meta = cell.get("metadata") or {}
    nb_meta = notebook.get("metadata") or {}
    candidates = [
        cell_meta.get("language"),
        cell_meta.get("kernelspec", {}).get("language") if isinstance(cell_meta.get("kernelspec"), dict) else None,
        nb_meta.get("language"),
        (nb_meta.get("language_info") or {}).get("name") if isinstance(nb_meta.get("language_info"), dict) else None,
        (nb_meta.get("kernelspec") or {}).get("language") if isinstance(nb_meta.get("kernelspec"), dict) else None,
    ]
    lang = next((str(c).lower() for c in candidates if c), "")
    first = ""
    for raw_line in source.splitlines():
        if raw_line.strip():
            first = raw_line.strip().lower()
            break
    if first.startswith("%sql"):
        return "sql"
    if first.startswith("%python"):
        return "python"
    if first.startswith("%scala"):
        return "scala"
    if first.startswith("%r"):
        return "r"
    if first.startswith("%md") or first.startswith("%markdown"):
        return "markdown"
    if "sql" in lang:
        return "sql"
    if "scala" in lang:
        return "scala"
    if lang in ("python", "py", "python3"):
        return "python"
    if lang in ("r", "ir"):
        return "r"
    return "python"


def load_file(path: str, repo_root: str) -> LoadedFile:
    rel = relative_path(path, repo_root)
    try:
        data = Path(path).read_bytes()
    except Exception as exc:
        return LoadedFile(
            path=path, rel_path=rel, raw="", units=[], error=str(exc)
        )
    text, encoding = _decode_bytes(data)
    newline = "\r\n" if "\r\n" in text else "\n"
    loaded = LoadedFile(
        path=path,
        rel_path=rel,
        raw=text,
        units=[],
        encoding=encoding,
        newline=newline,
        original_hash=sha256_text(text),
    )
    ext = os.path.splitext(path)[1].lower()
    if ext == ".ipynb":
        try:
            notebook = json.loads(text)
        except Exception as exc:
            loaded.error = "Invalid notebook JSON: {0}".format(exc)
            return loaded
        loaded.is_notebook = True
        loaded.notebook = notebook
        cells = notebook.get("cells") or []
        for idx, cell in enumerate(cells):
            if not isinstance(cell, dict) or cell.get("cell_type") != "code":
                continue
            source = cell.get("source", "")
            if isinstance(source, list):
                source = "".join(str(s) for s in source)
            else:
                source = str(source)
            if not source.strip():
                continue
            lang = _notebook_language(notebook, cell, source)
            if lang in ("markdown", "md"):
                continue
            loaded.units.append(
                FileUnit(
                    index=idx,
                    unit_id="cell {0}".format(idx + 1),
                    text=source,
                    language=lang,
                )
            )
        return loaded
    lang = language_for_path(path)
    loaded.units = [
        FileUnit(index=0, unit_id=None, text=text, language=lang)
    ]
    return loaded


# ---------------------------------------------------------------------------
# Spark metadata / Unity Catalog lineage
# ---------------------------------------------------------------------------


def get_spark_session(spark: Any = None) -> Any:
    """Return an active Spark session without creating a local one."""
    if spark is not None:
        return spark
    try:
        from pyspark.sql import SparkSession  # type: ignore

        return SparkSession.getActiveSession()
    except Exception:
        return None


def qualify_target(
    target: TableTarget,
    spark: Any = None,
    default_catalog: Optional[str] = None,
    default_schema: Optional[str] = None,
) -> TableTarget:
    """Best-effort fully-qualified target using explicit values or session context."""
    if len(target.parts) == 3:
        return target
    session = get_spark_session(spark)
    parts = list(target.parts)
    catalog = default_catalog or None
    database = default_schema or None
    if session is not None:
        if not catalog:
            try:
                catalog = session.catalog.currentCatalog()
            except Exception:
                catalog = None
        if not database:
            try:
                database = session.catalog.currentDatabase()
            except Exception:
                database = None
    if len(parts) == 2 and catalog:
        parts = [catalog] + parts
    elif len(parts) == 1 and catalog and database:
        parts = [catalog, database] + parts
    elif len(parts) == 1 and database and not catalog:
        parts = [database] + parts
    return TableTarget(parts=parts, original=target.original)


def _row_to_dict(row: Any) -> Dict[str, Any]:
    try:
        return dict(row.asDict(recursive=True))
    except Exception:
        try:
            return dict(row)
        except Exception:
            return {}


def _spark_rows(spark: Any, query: str) -> List[Dict[str, Any]]:
    return [_row_to_dict(r) for r in spark.sql(query).collect()]


def _parse_properties(raw: Any) -> Dict[str, str]:
    if isinstance(raw, dict):
        return {str(k): str(v) for k, v in raw.items()}
    if not raw:
        return {}
    text = str(raw).strip()
    if text.startswith("[") and text.endswith("]"):
        text = text[1:-1]
    props: Dict[str, str] = {}
    # Properties are usually comma-separated, but values may contain commas.
    for match in re.finditer(r"([A-Za-z0-9_.\-]+)=([^,\]]+)", text):
        props[match.group(1)] = match.group(2).strip()
    return props


def _normalize_string_list(value: Any) -> List[str]:
    if value is None:
        return []
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("[") and text.endswith("]"):
            try:
                parsed = json.loads(text.replace("'", '"'))
                return _normalize_string_list(parsed)
            except Exception:
                text = text[1:-1]
        return [p.strip().strip("'\"`") for p in text.split(",") if p.strip()]
    if isinstance(value, dict):
        for key in ("name", "column", "col_name"):
            if key in value:
                return [str(value[key])]
        return [str(v) for v in value.values() if isinstance(v, str)]
    if isinstance(value, (list, tuple, set)):
        out: List[str] = []
        for item in value:
            out.extend(_normalize_string_list(item))
        return out
    return [str(value)]


def load_table_metadata(
    target: TableTarget,
    spark: Any = None,
    full_name: Optional[str] = None,
) -> TableMetadata:
    """Load schema / Delta properties / grants without failing the run."""
    session = get_spark_session(spark)
    name = full_name or target.full_name
    meta = TableMetadata(full_name=name)
    if session is None:
        meta.error = "No active Spark session; table metadata was not loaded."
        return meta

    qualified = sql_name(split_qualified_name(name))
    try:
        describe_rows = _spark_rows(
            session, "DESCRIBE TABLE EXTENDED {0}".format(qualified)
        )
    except Exception as exc:
        meta.error = "DESCRIBE TABLE failed: {0}".format(exc)
        meta.exists = False
        return meta

    meta.exists = True
    meta.loaded = True
    in_partition_section = False
    in_detailed_info = False
    partition_names: List[str] = []
    for row in describe_rows:
        col_name = str(row.get("col_name", "") or "").strip()
        data_type = row.get("data_type")
        comment = row.get("comment")
        if col_name.startswith("#"):
            if "Partition Information" in col_name:
                in_partition_section = True
                in_detailed_info = False
                continue
            if "Detailed Table Information" in col_name:
                in_partition_section = False
                in_detailed_info = True
                continue
            if col_name.startswith("# col_name"):
                continue
            continue
        if in_detailed_info:
            key = col_name
            value = data_type if data_type is not None else comment
            if key == "Type":
                meta.table_type = str(value).upper() if value else None
            elif key == "Provider":
                meta.provider = str(value).lower() if value else None
            elif key == "Location":
                meta.location = str(value) if value else None
            elif key == "Owner":
                meta.owner = str(value) if value else None
            elif key == "Table Properties":
                meta.properties.update(_parse_properties(value))
            elif key in ("Comment", "Table Comment"):
                meta.comment = str(value) if value else None
            continue
        if not col_name or not data_type:
            continue
        if in_partition_section:
            if col_name not in partition_names:
                partition_names.append(col_name)
            continue
        if col_name.lower() in ("col_name",):
            continue
        meta.columns.append(
            ColumnMetadata(
                name=col_name,
                data_type=str(data_type),
                comment=str(comment) if comment else None,
            )
        )

    try:
        detail_rows = _spark_rows(session, "DESCRIBE DETAIL {0}".format(qualified))
        if detail_rows:
            detail = detail_rows[0]
            meta.provider = str(detail.get("format") or meta.provider or "").lower() or None
            meta.location = detail.get("location") or meta.location
            meta.properties.update(_parse_properties(detail.get("properties")))
            detail_partitions = _normalize_string_list(detail.get("partitionColumns"))
            if detail_partitions:
                partition_names = detail_partitions
            meta.clustering_columns = _normalize_string_list(
                detail.get("clusteringColumns")
            )
    except Exception as exc:
        # Views and some external tables do not support DESCRIBE DETAIL.
        if "VIEW" not in (meta.table_type or ""):
            meta.error = (meta.error + " | " if meta.error else "") + (
                "DESCRIBE DETAIL failed: {0}".format(exc)
            )

    meta.partition_columns = list(dict.fromkeys(partition_names))
    partition_lookup = {p.lower() for p in meta.partition_columns}
    for col in meta.columns:
        if col.name.lower() in partition_lookup:
            col.is_partition = True
        if col.name.lower() in {c.lower() for c in meta.clustering_columns}:
            pass

    try:
        grant_rows = _spark_rows(session, "SHOW GRANTS ON TABLE {0}".format(qualified))
        for grant in grant_rows:
            principal = (
                grant.get("Principal")
                or grant.get("principal")
                or grant.get("principal_name")
            )
            action = (
                grant.get("ActionType")
                or grant.get("action_type")
                or grant.get("Privilege")
            )
            if principal and action:
                meta.grants.append(
                    {"principal": str(principal), "action": str(action)}
                )
    except Exception as exc:
        meta.properties.setdefault("_grants_error", str(exc))

    if meta.is_delta() or (meta.table_type or "").upper() != "VIEW":
        try:
            history = _spark_rows(
                session,
                "DESCRIBE HISTORY {0} LIMIT 1".format(qualified),
            )
            if history:
                version = history[0].get("version")
                if version is not None:
                    meta.current_version = int(version)
        except Exception:
            pass

    if not meta.columns:
        # Fallback for sessions where DESCRIBE output is shaped differently.
        try:
            for col in session.catalog.listColumns(name):
                meta.columns.append(
                    ColumnMetadata(
                        name=str(col.name),
                        data_type=str(getattr(col, "dataType", "") or ""),
                        comment=getattr(col, "description", None),
                        nullable=getattr(col, "nullable", None),
                        is_partition=bool(getattr(col, "isPartition", False)),
                    )
                )
        except Exception:
            pass

    if meta.partition_columns:
        for col in meta.columns:
            if col.name.lower() in {p.lower() for p in meta.partition_columns}:
                col.is_partition = True
    return meta


def _target_filter_sql(
    target: TableTarget,
    columns: Sequence[str],
    prefix: str = "source",
) -> str:
    """Build a case-insensitive predicate for a table in a lineage table."""
    cols = {c.lower() for c in columns}
    parts = target.parts
    if len(parts) == 3 and "{0}_table_full_name".format(prefix) in cols:
        return "lower({0}_table_full_name) = {1}".format(
            prefix, sql_string(target.full_name.lower())
        )
    if len(parts) >= 2 and "{0}_table_schema".format(prefix) in cols and "{0}_table_name".format(prefix) in cols:
        return (
            "lower({0}_table_schema) = {1} AND lower({0}_table_name) = {2}".format(
                prefix,
                sql_string(parts[-2].lower()),
                sql_string(parts[-1].lower()),
            )
        )
    if "{0}_table_full_name".format(prefix) in cols:
        suffix = ".".join(parts[-2:]).lower() if len(parts) >= 2 else parts[-1].lower()
        return "lower({0}_table_full_name) LIKE {1}".format(
            prefix, sql_string("%." + suffix if len(parts) >= 2 else suffix)
        )
    if "{0}_table_name".format(prefix) in cols:
        return "lower({0}_table_name) = {1}".format(
            prefix, sql_string(parts[-1].lower())
        )
    return "1 = 0"


def _json_safe(value: Any) -> Any:
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return str(value)


def _table_columns(spark: Any, table_name: str) -> Optional[List[str]]:
    try:
        return [str(c).lower() for c in spark.table(table_name).columns]
    except Exception:
        return None


def _lineage_select_sql(
    columns: Sequence[str],
    prefix: str,
    filter_sql: str,
    lookback_days: int,
    limit: int = 100,
) -> str:
    """Build a grouped lineage query for one side (source or target)."""
    cols = {c.lower() for c in columns}
    name_col = (
        "{0}_table_full_name".format(prefix)
        if "{0}_table_full_name".format(prefix) in cols
        else "{0}_table_name".format(prefix)
    )
    select_parts = [name_col]
    type_col = "{0}_table_type".format(prefix)
    if type_col in cols:
        select_parts.append(type_col)
    entity_cols = [c for c in ("entity_type", "entity_id") if c in cols]
    select_parts.extend(entity_cols)
    group_parts = list(select_parts)
    time_col = "event_time" if "event_time" in cols else (
        "event_date" if "event_date" in cols else None
    )
    if time_col:
        select_parts.append("MAX({0}) AS last_seen".format(time_col))
        where_time = " AND {0} >= current_timestamp() - INTERVAL {1} DAYS".format(
            time_col, int(lookback_days)
        )
    else:
        select_parts.append("NULL AS last_seen")
        where_time = ""
    return (
        "SELECT {0} FROM system.access.table_lineage "
        "WHERE {1}{2} GROUP BY {3} ORDER BY last_seen DESC LIMIT {4}"
    ).format(
        ", ".join(select_parts),
        filter_sql,
        where_time,
        ", ".join(group_parts),
        int(limit),
    )


def _lineage_row_table_name(row: Dict[str, Any], prefix: str) -> Optional[str]:
    full = row.get("{0}_table_full_name".format(prefix))
    if full:
        return str(full)
    name = row.get("{0}_table_name".format(prefix))
    if not name:
        return None
    parts = [
        row.get("{0}_table_catalog".format(prefix)),
        row.get("{0}_table_schema".format(prefix)),
        name,
    ]
    return ".".join(str(p) for p in parts if p)


def _filter_for_table_name(
    table_name: str, columns: Sequence[str], prefix: str
) -> str:
    try:
        ref = TableTarget(
            parts=split_qualified_name(table_name),
            original=table_name,
        )
    except ValueError:
        return "1 = 0"
    return _target_filter_sql(ref, columns, prefix)


def collect_lineage(
    target: TableTarget,
    spark: Any = None,
    lookback_days: int = 30,
    include_query_history: bool = False,
    max_depth: int = 3,
    max_nodes: int = 200,
) -> Dict[str, Any]:
    """Collect table/column lineage and optional query-history impact.

    Every query is best-effort: system tables may be disabled or inaccessible.
    """
    session = get_spark_session(spark)
    max_depth = max(1, int(max_depth))
    max_nodes = max(1, int(max_nodes))
    result: Dict[str, Any] = {
        "available": False,
        "lookback_days": lookback_days,
        "max_depth": max_depth,
        "downstream_tables": [],
        "upstream_tables": [],
        "downstream_columns": [],
        "recent_queries": [],
        "errors": [],
        "queries": {},
    }
    if session is None:
        result["errors"].append("No active Spark session; lineage was not queried.")
        return result

    table_cols = _table_columns(session, "system.access.table_lineage")
    if not table_cols:
        result["errors"].append(
            "system.access.table_lineage is not available or not readable."
        )
    else:
        target_name_col = (
            "target_table_full_name"
            if "target_table_full_name" in table_cols
            else ("target_table_name" if "target_table_name" in table_cols else None)
        )
        source_name_col = (
            "source_table_full_name"
            if "source_table_full_name" in table_cols
            else ("source_table_name" if "source_table_name" in table_cols else None)
        )
        target_filter = _target_filter_sql(target, table_cols, "target")

        if target_name_col:
            downstream_rows: List[Dict[str, Any]] = []
            seen_tables = {target.full_name.lower()}
            frontier = [target.full_name]
            truncated = False
            for depth in range(1, max(1, int(max_depth)) + 1):
                next_frontier: List[str] = []
                for name in frontier:
                    if depth == 1:
                        filter_sql = _target_filter_sql(target, table_cols, "source")
                    else:
                        filter_sql = _filter_for_table_name(name, table_cols, "source")
                    downstream_sql = _lineage_select_sql(
                        table_cols, "target", filter_sql, lookback_days
                    )
                    if depth == 1:
                        result["queries"]["downstream_tables"] = downstream_sql
                    try:
                        rows = _json_safe(_spark_rows(session, downstream_sql))
                        result["available"] = True
                    except Exception as exc:
                        result["errors"].append(
                            "Downstream lineage (depth {0}) failed: {1}".format(
                                depth, exc
                            )
                        )
                        rows = []
                    for row in rows:
                        row["depth"] = depth
                        downstream_rows.append(row)
                        child = _lineage_row_table_name(row, "target")
                        if not child:
                            continue
                        key = child.lower()
                        if key in seen_tables:
                            continue
                        seen_tables.add(key)
                        next_frontier.append(child)
                        if len(seen_tables) >= max_nodes:
                            truncated = True
                            break
                    if truncated:
                        break
                if truncated or not next_frontier:
                    break
                frontier = next_frontier
            result["downstream_tables"] = downstream_rows
            if truncated:
                result["errors"].append(
                    "Downstream lineage truncated at {0} tables.".format(max_nodes)
                )

        if source_name_col:
            upstream_sql = _lineage_select_sql(
                table_cols, "source", target_filter, lookback_days
            )
            result["queries"]["upstream_tables"] = upstream_sql
            try:
                result["upstream_tables"] = _json_safe(
                    _spark_rows(session, upstream_sql)
                )
                result["available"] = True
            except Exception as exc:
                result["errors"].append("Upstream lineage failed: {0}".format(exc))

    column_cols = _table_columns(session, "system.access.column_lineage")
    if column_cols:
        required = {
            "source_column_name",
            "target_column_name",
            "target_table_full_name",
            "source_table_full_name",
        }
        if required.issubset(set(column_cols)):
            time_col = "event_time" if "event_time" in column_cols else (
                "event_date" if "event_date" in column_cols else None
            )
            target_cols = [
                "target_table_full_name",
                "target_column_name",
                "entity_type",
                "entity_id",
            ]
            target_cols = [c for c in target_cols if c in column_cols]
            select_parts = list(target_cols)
            if time_col:
                select_parts.append("MAX({0}) AS last_seen".format(time_col))
            else:
                select_parts.append("NULL AS last_seen")
            where_time = ""
            if time_col:
                where_time = " AND {0} >= current_timestamp() - INTERVAL {1} DAYS".format(
                    time_col, int(lookback_days)
                )
            column_sql = (
                "SELECT {0} FROM system.access.column_lineage "
                "WHERE {1}{2} GROUP BY {3} ORDER BY last_seen DESC LIMIT 200"
            ).format(
                ", ".join(select_parts),
                _target_filter_sql(target, column_cols, "source"),
                where_time,
                ", ".join(target_cols),
            )
            result["queries"]["downstream_columns"] = column_sql
            try:
                result["downstream_columns"] = _json_safe(
                    _spark_rows(session, column_sql)
                )
                result["available"] = True
            except Exception as exc:
                result["errors"].append("Column lineage failed: {0}".format(exc))

    if include_query_history:
        history_cols = _table_columns(session, "system.query.history")
        if not history_cols:
            result["errors"].append(
                "system.query.history is not available or not readable."
            )
        elif "statement_text" in history_cols and "start_time" in history_cols:
            select_parts = ["start_time", "statement_text"]
            for optional in ("executed_by", "query_source", "total_duration_ms"):
                if optional in history_cols:
                    select_parts.append(optional)
            history_sql = (
                "SELECT {0} FROM system.query.history "
                "WHERE start_time >= current_timestamp() - INTERVAL {1} DAYS "
                "AND lower(statement_text) LIKE {2} "
                "ORDER BY start_time DESC LIMIT 25"
            ).format(
                ", ".join(select_parts),
                int(lookback_days),
                sql_string("%" + target.full_name.lower() + "%"),
            )
            result["queries"]["recent_queries"] = history_sql
            try:
                result["recent_queries"] = _json_safe(
                    _spark_rows(session, history_sql)
                )
                result["available"] = True
            except Exception as exc:
                result["errors"].append("Query history failed: {0}".format(exc))
    return result


def lineage_queries_for_script(
    target: TableTarget, lookback_days: int = 30, max_depth: int = 3
) -> Dict[str, str]:
    """Queries that can be pasted into a SQL editor if system tables fail."""
    name = target.full_name
    return {
        "downstream_tables": """-- Direct downstream readers of {0}
-- The analyzer walks up to {3} level(s) in Python. Rerun this query with each
-- newly discovered table for a manual walk, or build a recursive CTE.
SELECT target_table_catalog, target_table_schema, target_table_name,
       target_table_type, entity_type, entity_id,
       MAX(event_time) AS last_seen
FROM system.access.table_lineage
WHERE lower(source_table_full_name) = lower({1})
  AND event_time >= current_timestamp() - INTERVAL {2} DAYS
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY last_seen DESC;""".format(name, sql_string(name), lookback_days, max_depth),
        "upstream_tables": """-- Upstream tables that write into {0}
SELECT source_table_catalog, source_table_schema, source_table_name,
       source_table_type, entity_type, entity_id,
       MAX(event_time) AS last_seen
FROM system.access.table_lineage
WHERE lower(target_table_full_name) = lower({1})
  AND event_time >= current_timestamp() - INTERVAL {2} DAYS
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY last_seen DESC;""".format(name, sql_string(name), lookback_days),
        "recent_queries": """-- Recent SQL that mentions {0}
SELECT start_time, executed_by, statement_text
FROM system.query.history
WHERE start_time >= current_timestamp() - INTERVAL {1} DAYS
  AND lower(statement_text) LIKE {2}
ORDER BY start_time DESC
LIMIT 50;""".format(name, lookback_days, sql_string("%" + name.lower() + "%")),
    }


# ---------------------------------------------------------------------------
# Scanner: table references
# ---------------------------------------------------------------------------

_QPART = (
    r"(?:`[^`\n]+`|\{\{\s*[A-Za-z_]\w*\s*\}\}|\$?\{[A-Za-z_]\w*\}"
    r"|[A-Za-z_][A-Za-z0-9_$]*)"
)
QNAME_RE = re.compile(
    r"(?<![\w$`])"
    + _QPART
    + r"(?:\s*\.\s*" + _QPART + r"){0,2}"
    + r"(?![\w$`])"
)

TRIPLE_STRING_RE = re.compile(r"(?s)(?P<q>'''|\"\"\")(?P<body>.*?)(?P=q)")
SINGLE_STRING_RE = re.compile(r"(?s)(?P<q>['\"])(?P<body>(?:\\.|(?!\1).)*)(?P=q)")

FROM_JOIN_RE = re.compile(r"(?i)\b(FROM|JOIN)\b")

DIRECT_INTRO_RE = re.compile(
    r"(?is)\b(INTO|UPDATE|TABLE|VIEW|USING|OPTIMIZE|VACUUM|ANALYZE|TRUNCATE|"
    r"DESCRIBE|CACHE|UNCACHE|REFRESH|RESTORE|CLONE|REFERENCES|OVERWRITE|CONVERT)\b"
    r"\s+(?:(?:IF\s+(?:NOT\s+)?EXISTS|TABLE|EXTENDED|HISTORY|DETAIL|OVERWRITE|"
    r"TO\s+DELTA)\s+)*"
    r"(" + _QPART + r"(?:\s*\.\s*" + _QPART + r"){0,2})"
)

API_TABLE_PATTERNS = (
    re.compile(
        r"""(?is)\.(?:table|saveAsTable|insertInto|toTable|writeTo)\s*\(\s*
            (?:name\s*=\s*|tableName\s*=\s*)?
            (?P<q>["'])(?P<name>[^"'\n]+)(?P=q)""",
        re.VERBOSE,
    ),
    re.compile(
        r"""(?is)DeltaTable\s*\.\s*forName\s*\(\s*[^,\n]+,\s*
            (?P<q>["'])(?P<name>[^"'\n]+)(?P=q)""",
        re.VERBOSE,
    ),
    re.compile(
        r"""(?is)dlt\s*\.\s*(?:read|read_stream)\s*\(\s*
            (?P<q>["'])(?P<name>[^"'\n]+)(?P=q)""",
        re.VERBOSE,
    ),
)

CONFIG_VALUE_RE = re.compile(
    r"(?im)^[ \t]*(?:[-][ \t]+)?[A-Za-z0-9_.\-\[\]]+[ \t]*[:=][ \t]*"
    r"(?P<value>\"[^\"\n]*\"|'[^'\n]*'|[^\s#;,]+)"
)

SQL_BOUNDARY_WORDS = {
    "where", "group", "order", "having", "limit", "qualify", "window",
    "union", "except", "intersect", "minus", "on", "using", "set", "values",
    "returning", "when", "then", "else", "end", "lateral", "pivot",
    "unpivot", "tablesample", "cluster", "distribute", "sort", "zorder",
    "join", "left", "right", "full", "inner", "cross", "semi", "anti",
    "partitioned", "partition", "select", "insert", "delete", "update",
    "merge", "create", "alter", "drop", "comment", "grant", "revoke",
    "show", "describe", "explain",
}


def _string_spans(text: str) -> List[Tuple[int, int, int, int, str]]:
    """Return (start, end, body_start, body_end, quote) for string literals."""
    spans: List[Tuple[int, int, int, int, str]] = []
    for match in TRIPLE_STRING_RE.finditer(text):
        spans.append(
            (match.start(), match.end(), match.start("body"), match.end("body"), match.group("q"))
        )
    for match in SINGLE_STRING_RE.finditer(text):
        start, end = match.start(), match.end()
        if any(s <= start < e or s < end <= e for s, e, _, _, _ in spans):
            continue
        spans.append(
            (start, end, match.start("body"), match.end("body"), match.group("q"))
        )
    spans.sort(key=lambda x: x[0])
    return spans


def _span_contains(spans: Sequence[Tuple[int, int, int, int, str]], pos: int) -> Optional[Tuple[int, int, int, int, str]]:
    for span in spans:
        if span[0] <= pos < span[1]:
            return span
    return None


def _looks_like_sql(body: str) -> bool:
    if not body or len(body.strip()) < 8:
        return False
    keywords = re.findall(
        r"(?i)\b(select|insert|merge|update|delete|create|alter|drop|with|from|join|where|group\s+by)\b",
        body,
    )
    if not keywords:
        return False
    first = body.strip().lstrip("(").strip().lower()
    if first.startswith(("select ", "with ", "insert ", "merge ", "update ", "delete ", "create ", "alter ", "drop ")):
        return True
    return len(set(k.lower() for k in keywords)) >= 2


def _paren_depth(text: str, pos: int) -> int:
    depth = 0
    i = 0
    quote: Optional[str] = None
    while i < pos:
        ch = text[i]
        if quote:
            if ch == "\\":
                i += 2
                continue
            if text.startswith(quote, i):
                i += len(quote)
                quote = None
                continue
            i += 1
            continue
        if text.startswith("'''", i) or text.startswith('"""', i):
            quote = text[i:i + 3]
            i += 3
            continue
        if ch in ("'", '"'):
            quote = ch
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        i += 1
    return depth


def _skip_balanced(text: str, pos: int) -> int:
    """Given text[pos] == '(', return index just after the matching ')'."""
    if pos >= len(text) or text[pos] != "(":
        return pos
    depth = 0
    i = pos
    quote: Optional[str] = None
    while i < len(text):
        ch = text[i]
        if quote:
            if ch == "\\":
                i += 2
                continue
            if text.startswith(quote, i):
                i += len(quote)
                quote = None
                continue
            i += 1
            continue
        if text.startswith("'''", i) or text.startswith('"""', i):
            quote = text[i:i + 3]
            i += 3
            continue
        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return len(text)


def _find_clause_end(text: str, pos: int, base_depth: int) -> int:
    i = pos
    depth = base_depth
    quote: Optional[str] = None
    while i < len(text):
        ch = text[i]
        if quote:
            if ch == "\\":
                i += 2
                continue
            if text.startswith(quote, i):
                i += len(quote)
                quote = None
                continue
            i += 1
            continue
        if text.startswith("'''", i) or text.startswith('"""', i):
            quote = text[i:i + 3]
            i += 3
            continue
        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth -= 1
            if depth < base_depth:
                return i
            i += 1
            continue
        if ch == ";":
            if depth == base_depth:
                return i
            i += 1
            continue
        if depth == base_depth and (ch.isalpha() or ch == "_"):
            word_match = re.match(r"[A-Za-z_][A-Za-z0-9_]*", text[i:])
            if word_match:
                word = word_match.group(0).lower()
                if word in SQL_BOUNDARY_WORDS:
                    return i
                i += len(word)
                continue
        i += 1
    return len(text)


def _next_word(text: str, pos: int) -> str:
    match = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)", text[pos:])
    return match.group(1).lower() if match else ""


def _in_extract_context(text: str, pos: int) -> bool:
    prefix = text[max(0, pos - 80):pos]
    return bool(
        re.search(
            r"(?is)\b(?:EXTRACT|SUBSTRING|SUBSTR|TRIM|POSITION|OVERLAY|GET_JSON_OBJECT|"
            r"DATE_PART|DATEADD|DATEDIFF)\s*\([^()]*$",
            prefix,
        )
    )


def _skip_sql_space_and_comments(text: str, pos: int, limit: int) -> int:
    i = pos
    while i < limit:
        if text[i].isspace():
            i += 1
            continue
        if text.startswith("--", i):
            nl = text.find("\n", i, limit)
            i = limit if nl == -1 else nl + 1
            continue
        if text.startswith("/*", i):
            end = text.find("*/", i + 2, limit)
            i = limit if end == -1 else end + 2
            continue
        break
    return i


def _from_clause_items(text: str, pos: int, base_depth: int) -> List[Tuple[int, int, str]]:
    """Parse comma-separated table items immediately after FROM."""
    end = _find_clause_end(text, pos, base_depth)
    items: List[Tuple[int, int, str]] = []
    i = pos
    while i < end:
        i = _skip_sql_space_and_comments(text, i, end)
        if i >= end:
            break
        if text[i] == "(":
            i = _skip_balanced(text, i)
        else:
            # Skip table-valued functions such as LATERAL VIEW / TABLE(...)
            word_match = re.match(r"(?i)(LATERAL|VALUES|STREAM|TABLE)\b", text[i:])
            if word_match:
                after = i + word_match.end()
                after = _skip_sql_space_and_comments(text, after, end)
                if after < end and text[after] == "(":
                    i = _skip_balanced(text, after)
                else:
                    i = after
            else:
                match = QNAME_RE.match(text, i)
                if match:
                    items.append((match.start(), match.end(), match.group(0)))
                    i = match.end()
                else:
                    i += 1
        # Advance to the next top-level comma or the clause end.
        while i < end:
            if text[i] == "(":
                i = _skip_balanced(text, i)
                continue
            if text[i] == ",":
                i += 1
                break
            i += 1
        else:
            break
    return items


def _from_join_refs(text: str, language: str) -> List[Tuple[int, int, str]]:
    refs: List[Tuple[int, int, str]] = []
    for match in FROM_JOIN_RE.finditer(text):
        keyword = match.group(1).upper()
        if _in_extract_context(text, match.start()):
            continue
        base_depth = _paren_depth(text, match.start())
        after = _skip_sql_space_and_comments(text, match.end(), len(text))
        if after >= len(text):
            continue
        if keyword == "FROM":
            items = _from_clause_items(text, after, base_depth)
        else:
            if text[after] == "(":
                continue
            word_match = re.match(r"(?i)(LATERAL|STREAM|TABLE)\b", text[after:])
            if word_match:
                after2 = _skip_sql_space_and_comments(
                    text, after + word_match.end(), len(text)
                )
                if after2 < len(text) and text[after2] == "(":
                    continue
                after = after2
            item = QNAME_RE.match(text, after)
            items = [(item.start(), item.end(), item.group(0))] if item else []
        for start, end, raw in items:
            # Python's "from package import name" is not SQL.
            if language == "python" and _next_word(text, end) == "import":
                continue
            line_start = text.rfind("\n", 0, start) + 1
            prefix_line = text[line_start:start].strip().lower()
            if language == "python" and prefix_line in ("from", "from ."):
                continue
            refs.append((start, end, raw))
    return refs


def _direct_table_refs(text: str, language: str) -> List[Tuple[int, int, str]]:
    refs: List[Tuple[int, int, str]] = []
    for match in DIRECT_INTRO_RE.finditer(text):
        keyword = match.group(1).lower()
        raw = match.group(2)
        start, end = match.start(2), match.end(2)
        if language in ("sql",) and _paren_depth(text, start) > 0:
            continue
        ref_parts = split_qualified_name(raw)
        if keyword == "using" and len(ref_parts) == 1:
            if unquote_identifier(ref_parts[0]).lower() in FORMAT_KEYWORDS:
                continue
        if keyword == "table" and _next_word(text, end) == "as":
            # CREATE TABLE ... AS SELECT: the table is still a reference.
            pass
        refs.append((start, end, raw))
    return refs


def _config_string_refs(text: str) -> List[Tuple[int, int, str]]:
    refs: List[Tuple[int, int, str]] = []
    for match in CONFIG_VALUE_RE.finditer(text):
        raw_value = match.group("value")
        value = raw_value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
            offset = match.start("value") + raw_value.find(value)
        else:
            offset = match.start("value")
        if value and not any(c in value for c in "*$"):
            refs.append((offset, offset + len(value), value))
    return refs


def _qualified_prefix(raw: str) -> str:
    """Return the catalog/schema prefix before the final table identifier."""
    in_backtick = False
    brace_depth = 0
    last_dot = -1
    for index, ch in enumerate(raw):
        if ch == "`":
            in_backtick = not in_backtick
        elif not in_backtick and ch == "{":
            brace_depth += 1
        elif not in_backtick and ch == "}":
            brace_depth = max(0, brace_depth - 1)
        elif ch == "." and not in_backtick and brace_depth == 0:
            last_dot = index
    return raw[: last_dot + 1] if last_dot >= 0 else ""


def _table_replacement(
    ref_text: str, ref_parts: Sequence[str], new_parts: Sequence[str]
) -> str:
    if len(ref_parts) > len(new_parts):
        if len(new_parts) == 1:
            name = new_parts[0]
            if not SIMPLE_IDENT_RE.fullmatch(name) or ref_text.rstrip().endswith("`"):
                name = quote_identifier(name)
            return _qualified_prefix(ref_text) + name
        use_parts = list(ref_parts[:len(ref_parts) - len(new_parts)]) + list(new_parts)
    else:
        use_parts = list(new_parts[-len(ref_parts):])

    # If catalog/schema are `{}` job parameters in scanned SQL, preserve them
    # and replace only the table identifier. This keeps templated repos working.
    if any(_is_template_part(part) for part in ref_parts[:-1]):
        new_table = use_parts[-1]
        if not SIMPLE_IDENT_RE.match(new_table):
            new_table = quote_identifier(new_table)
        return _qualified_prefix(ref_text) + new_table

    quoted = "`" in ref_text or '"' in ref_text
    if quoted:
        return ".".join(quote_identifier(p) for p in use_parts)
    if all(SIMPLE_IDENT_RE.match(p) for p in use_parts):
        return ".".join(use_parts)
    return ".".join(quote_identifier(p) for p in use_parts)


def _confidence_rank(confidence: str) -> int:
    return {"high": 3, "medium": 2, "low": 1}.get(confidence, 0)


def _cte_names(text: str) -> set:
    """Collect CTE names so a CTE alias is not mistaken for the target table."""
    names = set()
    for with_match in re.finditer(r"(?i)\bWITH\b", text):
        i = _skip_sql_space_and_comments(text, with_match.end(), len(text))
        recursive = re.match(r"(?i)RECURSIVE\b", text[i:])
        if recursive:
            i = _skip_sql_space_and_comments(text, i + recursive.end(), len(text))
        while i < len(text):
            name_match = re.match(r"`?([A-Za-z_][A-Za-z0-9_$]*)`?", text[i:])
            if not name_match:
                break
            name = name_match.group(1)
            i = _skip_sql_space_and_comments(
                text, i + name_match.end(), len(text)
            )
            if i < len(text) and text[i] == "(":
                i = _skip_balanced(text, i)
                i = _skip_sql_space_and_comments(text, i, len(text))
            as_match = re.match(r"(?i)AS\b", text[i:])
            if not as_match:
                break
            i = _skip_sql_space_and_comments(
                text, i + as_match.end(), len(text)
            )
            if i >= len(text) or text[i] != "(":
                break
            i = _skip_balanced(text, i)
            names.add(name.lower())
            i = _skip_sql_space_and_comments(text, i, len(text))
            if i < len(text) and text[i] == ",":
                i = _skip_sql_space_and_comments(text, i + 1, len(text))
                continue
            break
    return names


@functools.lru_cache(maxsize=16)
def _sql_mask(text: str, mask_literals: bool = True) -> str:
    """Hide data literals/comments, keeping offsets, identifiers and newlines."""
    chars = list(text)
    pattern = re.compile(r"--[^\n]*|/\*[\s\S]*?\*/|'(?:''|\\.|[^'\\])*'|`(?:``|[^`])*`")
    for match in pattern.finditer(text):
        if match.group().startswith("`") or (not mask_literals and match.group().startswith("'")):
            continue
        for i in range(match.start(), match.end()):
            if chars[i] not in "\r\n":
                chars[i] = " "
    masked = "".join(chars)
    return re.sub(
        r"(?m)^[ \t]*(?:#\s*MAGIC[ \t]*(?:%sql\b)?|%sql\b)",
        lambda m: " " * len(m.group()), masked,
    )


def _statement_bounds(text: str, pos: int) -> Tuple[int, int]:
    mask = _sql_mask(text)
    start = mask.rfind(";", 0, pos) + 1
    end = mask.find(";", pos)
    if end == -1:
        end = len(text)
    return start, end


def _column_prefix(text: str, start: int) -> Optional[str]:
    match = re.search(
        r"(" + _QPART + r"(?:\s*\.\s*" + _QPART + r"){0,2})\s*\.\s*$",
        text[:start],
    )
    return ".".join(split_qualified_name(match.group(1))) if match else None


def _alias_after_table(text: str, end: int) -> Optional[str]:
    i = _skip_sql_space_and_comments(text, end, len(text))
    as_match = re.match(r"(?i)AS\b", text[i:])
    if as_match:
        i = _skip_sql_space_and_comments(text, i + as_match.end(), len(text))
    alias_match = re.match(r"(`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_$]*)", text[i:])
    if not alias_match:
        return None
    raw_alias = alias_match.group(1)
    alias = unquote_identifier(raw_alias)
    if not raw_alias.startswith("`") and (alias.lower() in SQL_KEYWORDS or alias.lower() in SQL_BOUNDARY_WORDS):
        return None
    after = _skip_sql_space_and_comments(
        text, i + alias_match.end(), len(text)
    )
    if after < len(text) and text[after] == "(":
        return None
    return alias


def _target_aliases_in_statement(
    text: str, start: int, end: int, target: TableTarget
) -> set:
    aliases = {target.table.lower()}
    if len(target.parts) >= 2:
        aliases.add(".".join(target.parts[-2:]).lower())
    aliases.add(target.full_name.lower())
    statement = text[start:end]
    raw_refs = _from_join_refs(statement, "sql") + _direct_table_refs(statement, "sql")
    seen_spans = set()
    for ref_start, ref_end, raw in raw_refs:
        if (ref_start, ref_end) in seen_spans:
            continue
        seen_spans.add((ref_start, ref_end))
        try:
            ref_parts = split_qualified_name(raw)
        except ValueError:
            continue
        if not suffix_match(ref_parts, target.parts):
            continue
        aliases.add(".".join(ref_parts).lower())
        alias = _alias_after_table(statement, ref_end)
        if alias:
            aliases.add(alias.lower())
    return aliases


def _sql_column_owner(
    text: str, pos: int, column: str, target: TableTarget, column_schemas: Any = None
) -> Tuple[str, str]:
    """Resolve common SQL column roles without treating a write target as a source.

    Return target / other / unknown / alias. Query-block boundaries prevent
    aliases in nested SELECTs from leaking into their parent/sibling queries.
    """
    mask = _sql_mask(text)
    refs = sorted(set(_from_join_refs(mask, "sql")), key=lambda r: r[0])
    writes = list(re.finditer(
        r"(?i)\b(?:INSERT\s+(?:INTO|OVERWRITE)\s+(?:TABLE\s+)?|MERGE\s+INTO\s+"
        r"|UPDATE\s+(?!SET\b)|DELETE\s+FROM\s+|(?:CREATE|ALTER)\s+TABLE\s+)"
        r"(" + _QPART + r"(?:\s*\.\s*" + _QPART + r"){0,2})", mask
    ))

    def is_target(raw: str) -> bool:
        try:
            return suffix_match(split_qualified_name(raw), target.parts)
        except ValueError:
            return False

    bindings: Dict[str, str] = {}
    conflicting_bindings = set()
    for _, _, raw in set(refs + _direct_table_refs(mask, "sql")):
        parts = split_qualified_name(raw)
        if not is_target(raw):
            continue
        common = min(len(parts), len(target.parts))
        for part, actual in zip(parts[-common:], target.parts[-common:]):
            if _is_template_part(part) and not _is_template_part(actual):
                name = _template_variable(part)
                if name in bindings and bindings[name] != actual:
                    conflicting_bindings.add(name)
                bindings[name] = actual
    for name in conflicting_bindings:
        bindings.pop(name, None)

    cte_names = _cte_names(mask)
    passthrough: set = set()

    def relation_is_target(raw: str) -> bool:
        parts = split_qualified_name(raw)
        if len(parts) == 1 and parts[0].lower() in cte_names:
            return parts[0].lower() in passthrough
        return is_target(raw)

    def prove_join_owner(sources: Sequence[Tuple[int, int, str]], owned: Any) -> Optional[str]:
        """Prove uniqueness; never infer ownership from a nearest-table guess."""
        if column_schemas is None or sum(bool(owned(r)) for r in sources) != 1:
            return None
        proof_sources = set()
        for ref in sources:
            if owned(ref):
                continue
            columns, origin = column_schemas.columns(ref[2], bindings)
            if columns is None or column.lower() in columns:
                return None
            proof_sources.add(origin)
        if proof_sources:
            return "Resolved unqualified join column: other source schemas exclude it ({0}).".format(
                ", ".join(sorted(proof_sources))
            )
        return None

    def transparent(query: str) -> bool:
        """Only a single-source, unaliased column/* can carry its renamed name."""
        select = re.match(r"(?i)\s*SELECT\s+(?:DISTINCT\s+)?", query)
        if not select:
            return False
        sources = [r for r in _from_join_refs(query, "sql") if _paren_depth(query, r[0]) == 0]
        if len(sources) != 1 or not relation_is_target(sources[0][2]):
            return False
        if re.search(r"(?i)\b(?:UNION|INTERSECT|EXCEPT)\b|\b(?:FROM|JOIN)\s*\(", query):
            return False
        from_token = next((m for m in FROM_JOIN_RE.finditer(query)
                           if _paren_depth(query, m.start()) == 0), None)
        if not from_token:
            return False
        projection = query[select.end():from_token.start()]
        if re.search(r"(?i)\bAS\s+`?" + re.escape(column) + r"`?(?![\w$])", projection):
            return False
        boundaries = [-1] + [i for i, c in enumerate(projection)
                             if c == "," and _paren_depth(projection, i) == 0] + [len(projection)]
        for a, b in zip(boundaries, boundaries[1:]):
            term = projection[a + 1:b].strip()
            if term == "*" or re.fullmatch(_QPART + r"\s*\.\s*\*", term):
                return True
            if QNAME_RE.fullmatch(term) and split_qualified_name(term)[-1].lower() == column.lower():
                return True
        return False

    declarations = list(re.finditer(r"(?i)(`?[A-Za-z_]\w*`?)\s+AS\s*\(", mask))
    declared_names = [unquote_identifier(m.group(1)).lower() for m in declarations]
    shadowed = {name for name in declared_names if declared_names.count(name) > 1}
    for cte in declarations:
        name = unquote_identifier(cte.group(1)).lower()
        if name not in cte_names or name in shadowed:
            continue
        opening = cte.end() - 1
        closing = _skip_balanced(mask, opening)
        if transparent(mask[opening + 1:closing - 1]):
            passthrough.add(name)

    # Target-side INSERT lists and UPDATE assignment LHS belong to the sink.
    for write in writes:
        if _paren_depth(mask, write.start()) != 0:
            continue
        owner = "target" if is_target(write.group(1)) else "other"
        i = _skip_sql_space_and_comments(mask, write.end(), len(mask))
        if i < len(mask) and mask[i] == "(" and i < pos < _skip_balanced(mask, i):
            return owner, "Explicit write-target column list."
        if mask[write.start():write.start() + 5].upper() == "MERGE":
            for insert in re.finditer(r"(?i)\bINSERT\s*\(", mask[write.end():]):
                opening = write.end() + insert.end() - 1
                if opening < pos < _skip_balanced(mask, opening):
                    return owner, "MERGE target INSERT column list."
        before = mask[write.end():pos]
        token_end = pos + len(column) + (2 if mask[pos:pos + 1] == "`" else 0)
        if (
            _paren_depth(mask, pos) == 0
            and re.search(r"(?i)(?:\bSET|,)\s*(?:" + _QPART + r"\s*\.\s*)?$", before)
            and re.match(r"\s*=", mask[token_end:])
        ):
            return owner, "UPDATE/MERGE assignment target."

    # Find the nearest SELECT block, not a neighbouring INSERT/CTE/UNION block.
    blocks = []
    for select in re.finditer(r"(?i)\bSELECT\b", mask):
        depth = _paren_depth(mask, select.start())
        end = len(mask)
        for boundary in re.finditer(r"\)|\b(?:UNION|EXCEPT|INTERSECT)\b", mask[select.end():], re.I):
            p = select.end() + boundary.start()
            d = _paren_depth(mask, p)
            if (boundary.group() == ")" and d == depth) or (
                boundary.group() != ")" and d == depth
            ):
                end = p
                break
        if select.start() <= pos < end:
            blocks.append((depth, select.start(), end))
    block = max(blocks, default=None, key=lambda b: (b[0], b[1]))
    if block:
        depth, begin, end = block
        block_refs = [r for r in refs if begin <= r[0] < end and _paren_depth(mask, r[0]) == depth]
        derived_targets = set()
        for derived in re.finditer(r"(?i)\b(?:FROM|JOIN)\s*\(", mask[begin:end]):
            opening = begin + derived.end() - 1
            if _paren_depth(mask, opening) != depth:
                continue
            closing = _skip_balanced(mask, opening)
            alias = _alias_after_table(mask, closing) or "_derived"
            block_refs.append((opening, closing, alias))
            if transparent(mask[opening + 1:closing - 1]):
                derived_targets.add(opening)

        def source_is_target(ref: Tuple[int, int, str]) -> bool:
            return ref[0] in derived_targets or relation_is_target(ref[2])

        if re.search(r"(?i)\bAS\s*$", mask[begin:pos]):
            return "alias", "Output aliases are kept stable."
        prefix = _column_prefix(mask, pos)
        select_end = begin + len("SELECT")
        distinct = re.match(r"(?i)\s*(?:DISTINCT|ALL)\b", mask[select_end:])
        if distinct:
            select_end += distinct.end()
        from_pos = next((m.start() for m in FROM_JOIN_RE.finditer(mask, select_end, end)
                         if _paren_depth(mask, m.start()) == depth), end)

        def implicit_alias_at(p: int) -> bool:
            if p >= from_pos or _paren_depth(mask, p) != depth or _column_prefix(mask, p):
                return False
            token_end = p + len(column) + (2 if mask[p:p + 1] == "`" else 0)
            if not re.match(r"\s*(?:,|\bFROM\b|$)", mask[token_end:from_pos + 4], re.I):
                return False
            term_start = select_end
            point = mask.rfind(",", select_end, p)
            while point >= select_end:
                if _paren_depth(mask, point) == depth:
                    term_start = point + 1
                    break
                point = mask.rfind(",", select_end, point)
            expr = _sql_mask(text, False)[term_start:p].strip()
            return bool(expr and not re.search(
                r"(?i)[+\-*/%=<>.,(]$|\b(?:THEN|ELSE|WHEN|AND|OR|NOT)\s*$", expr
            ))

        if implicit_alias_at(pos):
            return "alias", "Implicit output aliases are kept stable."
        # Explicit SELECT aliases can be used in ORDER BY/GROUP BY, independently
        # of the physical column's new name.
        alias_re = re.compile(r"(?i)\bAS\s+`?" + re.escape(column) + r"`?(?![\w$])")
        if not prefix and re.search(r"(?i)\b(?:ORDER|GROUP)\s+BY\b", mask[begin:pos]):
            aliases = [m for m in alias_re.finditer(mask, begin, from_pos)
                       if _paren_depth(mask, m.start()) == depth]
            aliases += [m for m in _column_pattern(column).finditer(mask, select_end, from_pos)
                        if implicit_alias_at(m.start())]
            if aliases:
                return "alias", "Reference uses a preserved output alias."
        if prefix:
            matching = []
            for ref in block_refs:
                _, ref_end, raw = ref
                parts = split_qualified_name(raw)
                alias = _alias_after_table(mask, ref_end)
                names = {".".join(parts[-n:]).lower() for n in range(1, len(parts) + 1)}
                if alias:
                    names.add(alias.lower())
                if prefix.lower() in names:
                    matching.append(ref)
            if len(matching) == 1:
                return ("target" if source_is_target(matching[0]) else "other"), "Resolved SELECT source alias."
            return "unknown", "Qualified source is not resolved in this query block."
        if len(block_refs) == 1:
            return ("target" if source_is_target(block_refs[0]) else "other"), "Resolved the sole SELECT source."
        proof = prove_join_owner(block_refs, source_is_target)
        if proof:
            return "target", proof
        return "unknown", "Unqualified column in a multi-table or derived query block."

    prefix = _column_prefix(mask, pos)
    if prefix:
        matching = []
        for _, ref_end, raw in set(refs + _direct_table_refs(mask, "sql")):
            parts = split_qualified_name(raw)
            if len(parts) == 1 and parts[0].lower() in SQL_KEYWORDS:
                continue
            names = {".".join(parts[-n:]).lower() for n in range(1, len(parts) + 1)}
            alias = _alias_after_table(mask, ref_end)
            if alias:
                names.add(alias.lower())
            if prefix.lower() in names:
                matching.append(relation_is_target(raw))
        if matching and all(matching):
            return "target", "Resolved target alias."
        return "other", "Qualified by {0}, which is not a target-table alias.".format(prefix)
    relations = [
        r for r in set(refs + _direct_table_refs(mask, "sql"))
        if _paren_depth(mask, r[0]) == 0
        and not (len(split_qualified_name(r[2])) == 1 and r[2].lower() in SQL_KEYWORDS)
    ]
    if writes and relations and all(is_target(r[2]) for r in relations):
        return ("target" if is_target(writes[0].group(1)) else "other"), "Single-table DML/DDL."
    proof = prove_join_owner(relations, lambda ref: relation_is_target(ref[2]))
    if proof:
        return "target", proof
    return "unknown", "Unqualified column in a multi-table statement; source is unresolved."


def _short_ref_policy(
    ref_parts: Sequence[str], target_parts: Sequence[str], strict: bool
) -> Tuple[str, bool, str]:
    match_len = len(ref_parts)
    target_len = len(target_parts)
    if strict and match_len < target_len:
        return "low", False, "Short reference; strict mode requires a fully qualified name."
    if any(_is_template_part(p) for p in ref_parts[:-1]):
        return (
            "medium", not strict,
            "Matched the literal table name under runtime catalog/schema parameters; "
            "parameter values are not inferred. Template prefixes are preserved."
            + (" Strict mode requires resolved qualifiers." if strict else ""),
        )
    if match_len > target_len:
        return "medium", not strict, "Table-name-only scope: matching this table name across qualifiers."
    if match_len == target_len:
        return "high", True, ""
    if match_len >= 2:
        return "medium", True, "Schema-qualified short reference; verify it resolves to the target."
    return (
        "medium",
        False,
        "Unqualified table name; confirm it resolves to the target before renaming "
        "(it may be another table or a CTE alias).",
    )


def _short_ref_in_context(
    text: str, start: int, ref_parts: Sequence[str], target: TableTarget, strict: bool
) -> Optional[Tuple[str, bool, str]]:
    if strict or len(ref_parts) != 1 or len(target.parts) < 2:
        return None
    catalog, schema = None, None
    for match in re.finditer(
        r"(?im)(?:^|;)\s*USE\s+(?:(CATALOG|SCHEMA|DATABASE)\s+)?"
        r"(" + _QPART + r"(?:\s*\.\s*" + _QPART + r")?)",
        _sql_mask(text[:start]),
    ):
        kind, raw = match.group(1), match.group(2)
        parts = split_qualified_name(raw)
        if kind and kind.upper() == "CATALOG":
            catalog, schema = parts[-1], None
        else:
            schema = parts[-1]
            if len(parts) == 2:
                catalog = parts[0]
    if schema and schema.lower() == (target.schema or "").lower():
        if target.catalog and (catalog or "").lower() != target.catalog.lower():
            return None
        return "high", True, "Resolved short table reference using explicit USE catalog/schema context."
    return None


def scan_table_refs(
    unit: FileUnit,
    target: TableTarget,
    strict_short_names: bool = False,
) -> List[Dict[str, Any]]:
    """Find table references in one unit. Returns raw candidates."""
    language = unit.language
    text = unit.text
    cte_names = _cte_names(text) if language in ("sql", "python", "scala", "r") else set()
    candidates: List[Dict[str, Any]] = []
    regions = _sql_regions(text, language) if language in ("python", "scala", "r") else []
    for begin, end in regions:
        for candidate in scan_table_refs(
            FileUnit(0, None, text[begin:end], "sql"), target, strict_short_names
        ):
            candidate = dict(candidate)
            candidate["start"] += begin
            candidate["end"] += begin
            candidates.append(candidate)
    if language in ("sql", "python", "scala", "r"):
        source = _sql_mask(text) if language == "sql" else text
        raw_refs = _from_join_refs(source, language) + _direct_table_refs(source, language)
        if language == "sql":
            raw_refs += [
                r for r in _from_join_refs(text, language) + _direct_table_refs(text, language)
                if _in_sql_comment(text, r[0])
            ]
        for start, end, raw in raw_refs:
            if _in_regions(regions, start):
                continue
            try:
                ref_parts = split_qualified_name(raw)
            except ValueError:
                continue
            if (
                len(ref_parts) == 1
                and unquote_identifier(ref_parts[0]).lower() in cte_names
            ):
                continue
            if not suffix_match(ref_parts, target.parts):
                continue
            if len(ref_parts) == 1 and raw[0] not in ("`", '"'):
                if unquote_identifier(ref_parts[0]).lower() in SQL_KEYWORDS:
                    continue
            confidence, auto, note = _short_ref_policy(
                ref_parts, target.parts, strict_short_names
            )
            resolved = _short_ref_in_context(text, start, ref_parts, target, strict_short_names)
            if resolved:
                confidence, auto, note = resolved
            if language == "sql" and _in_sql_comment(text, start):
                auto = False
                confidence = "medium" if confidence == "high" else confidence
                note = (note + " Inside a SQL comment; not auto-edited.").strip()
            candidates.append(
                {
                    "start": start,
                    "end": end,
                    "matched": raw,
                    "parts": ref_parts,
                    "confidence": confidence,
                    "auto_fixable": auto,
                    "note": note,
                    "source": "sql",
                }
            )

    for pattern in API_TABLE_PATTERNS:
        for match in pattern.finditer(text):
            if _in_regions(regions, match.start()):
                continue
            raw = match.group("name")
            try:
                ref_parts = split_qualified_name(raw)
            except ValueError:
                continue
            if not suffix_match(ref_parts, target.parts):
                continue
            confidence, auto, note = _short_ref_policy(
                ref_parts, target.parts, strict_short_names
            )
            candidates.append(
                {
                    "start": match.start("name"),
                    "end": match.end("name"),
                    "matched": raw,
                    "parts": ref_parts,
                    "confidence": confidence,
                    "auto_fixable": auto,
                    "note": "DataFrame/API table reference. " + note,
                    "source": "api",
                }
            )

    if language in ("config", "docs"):
        for start, end, raw in _config_string_refs(text):
            try:
                ref_parts = split_qualified_name(raw)
            except ValueError:
                continue
            if not suffix_match(ref_parts, target.parts):
                continue
            confidence, auto, note = _short_ref_policy(
                ref_parts, target.parts, strict_short_names
            )
            candidates.append(
                {
                    "start": start,
                    "end": end,
                    "matched": raw,
                    "parts": ref_parts,
                    "confidence": confidence if confidence != "high" else "medium",
                    "auto_fixable": auto,
                    "note": "Configuration/documentation reference. " + note,
                    "source": "config",
                }
            )

    if language in ("python", "scala", "r", "config", "docs", "text"):
        spans = _string_spans(text)
        for start, end, body_start, body_end, quote in spans:
            raw = text[body_start:body_end].strip()
            if not raw or QNAME_RE.fullmatch(raw) is None:
                continue
            try:
                ref_parts = split_qualified_name(raw)
            except ValueError:
                continue
            if not suffix_match(ref_parts, target.parts):
                continue
            if language in ("python", "scala", "r") and len(ref_parts) < 2:
                confidence, auto, note = "low", False, "Unqualified string literal; verify manually."
            else:
                confidence, auto, note = _short_ref_policy(
                    ref_parts, target.parts, strict_short_names
                )
                confidence = "medium" if confidence == "high" else confidence
                note = "String literal equals the table name. " + note
            candidates.append(
                {
                    "start": body_start + text[body_start:body_end].find(raw),
                    "end": body_start + text[body_start:body_end].find(raw) + len(raw),
                    "matched": raw,
                    "parts": ref_parts,
                    "confidence": confidence,
                    "auto_fixable": auto,
                    "note": note,
                    "source": "string",
                }
            )

    # Deduplicate overlapping candidates; prefer auto-fixable / higher confidence.
    by_span: Dict[Tuple[int, int], Dict[str, Any]] = {}
    for cand in candidates:
        key = (cand["start"], cand["end"])
        existing = by_span.get(key)
        if existing is None:
            by_span[key] = cand
            continue
        existing_rank = (
            1 if existing["auto_fixable"] else 0,
            _confidence_rank(existing["confidence"]),
        )
        new_rank = (1 if cand["auto_fixable"] else 0, _confidence_rank(cand["confidence"]))
        if new_rank > existing_rank:
            by_span[key] = cand
    result = sorted(by_span.values(), key=lambda c: c["start"])
    return result


# ---------------------------------------------------------------------------
# Scanner: column references and risk warnings
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class ScanConfig:
    include_extensions: Sequence[str] = SUPPORTED_EXTENSIONS
    exclude_dirs: Sequence[str] = DEFAULT_EXCLUDE_DIRS
    exclude_files: Sequence[str] = DEFAULT_EXCLUDE_FILES
    max_file_size: int = 5_000_000
    strict_short_names: bool = False
    scan_all_files_for_columns: bool = False


@dataclasses.dataclass
class ScanResult:
    loaded_files: List[LoadedFile] = dataclasses.field(default_factory=list)
    matches: List[ImpactMatch] = dataclasses.field(default_factory=list)
    warnings: List[WarningItem] = dataclasses.field(default_factory=list)
    table_ref_files: set = dataclasses.field(default_factory=set)
    errors: List[str] = dataclasses.field(default_factory=list)


def _sql_regions(text: str, language: str) -> List[Tuple[int, int]]:
    if language == "sql":
        return [(0, len(text))]
    if language not in ("python", "scala", "r"):
        return []
    regions: List[Tuple[int, int]] = []
    for start, end, body_start, body_end, _ in _string_spans(text):
        body = text[body_start:body_end]
        if _looks_like_sql(body):
            regions.append((body_start, body_end))
    # Include the entire exported SQL cell, including column-only MAGIC lines.
    for match in re.finditer(
        r"(?m)^[ \t]*#\s*MAGIC\s+%sql\b[^\n]*(?:\n[ \t]*#\s*MAGIC\b[^\n]*)*", text
    ):
        regions.append((match.start(), match.end()))
    regions.sort()
    return regions


def _in_regions(regions: Sequence[Tuple[int, int]], pos: int) -> bool:
    return any(start <= pos < end for start, end in regions)


def _in_sql_comment(text: str, pos: int) -> bool:
    line_start = text.rfind("\n", 0, pos) + 1
    prefix = text[line_start:pos]
    if "--" in prefix:
        return True
    last_open = text.rfind("/*", 0, pos)
    last_close = text.rfind("*/", 0, pos)
    return last_open != -1 and last_open > last_close


def _column_replacement(matched: str, new_column: str) -> str:
    if matched.startswith("`") and matched.endswith("`"):
        return quote_identifier(new_column)
    if matched.startswith('"') and matched.endswith('"'):
        return '"' + new_column.replace('"', '""') + '"'
    if matched.startswith("'") and matched.endswith("'"):
        return "'" + new_column.replace("'", "''") + "'"
    if matched.startswith("."):
        if SIMPLE_IDENT_RE.match(new_column):
            return "." + new_column
        return "." + quote_identifier(new_column)
    if SIMPLE_IDENT_RE.match(new_column):
        return new_column
    return quote_identifier(new_column)


def _python_node_span(text: str, node: Any) -> Tuple[int, int]:
    """AST columns are UTF-8 byte offsets, not character offsets."""
    lines = text.splitlines(keepends=True)

    def offset(line: int, col: int) -> int:
        prefix = sum(len(s) for s in lines[:line - 1])
        current = lines[line - 1] if 0 < line <= len(lines) else ""
        return prefix + len(current.encode("utf-8")[:col].decode("utf-8", errors="ignore"))

    return (
        offset(node.lineno, node.col_offset),
        offset(node.end_lineno, node.end_col_offset),
    )


class _PythonReferences:
    """Sequential, scope-aware DataFrame provenance. Never executes scanned code."""

    _preserving = {
        "select", "selectExpr", "filter", "where", "groupBy", "agg", "orderBy",
        "sort", "drop", "dropDuplicates", "distinct", "withColumn", "alias",
        "cache", "persist", "unpersist", "repartition", "coalesce", "limit",
        "withColumnRenamed", "toDF",
    }
    _selectors = {
        "select", "selectExpr", "filter", "where", "groupBy", "agg", "orderBy",
        "sort", "drop", "dropDuplicates", "repartition", "withColumn",
        "withColumnRenamed", "partitionBy",
    }

    def __init__(self, target: TableTarget, previous: Any = None, strict: bool = False):
        self.target = target
        self.strict = strict
        self.frames = dict(previous.frames) if previous else {}
        self.constants = dict(previous.constants) if previous else {}
        self.spans: List[Tuple[int, int]] = []
        self.ignored: List[Tuple[int, int]] = []
        self.strict_spans: List[Tuple[int, int]] = []
        self.has_target_input = False
        self.text = ""

    def owns(self, pos: int) -> bool:
        return any(s <= pos < e for s, e in self.spans)

    def ignores(self, pos: int) -> bool:
        return not self.owns(pos) and any(s <= pos < e for s, e in self.ignored)

    def strict_at(self, pos: int) -> bool:
        return any(s <= pos < e for s, e in self.strict_spans)

    @staticmethod
    def dotted(node: Any) -> str:
        if isinstance(node, ast.Name):
            return node.id
        if isinstance(node, ast.Attribute):
            return _PythonReferences.dotted(node.value) + "." + node.attr
        if isinstance(node, ast.Call):
            return _PythonReferences.dotted(node.func)
        return ""

    def string_value(self, node: Any) -> Optional[str]:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.Name):
            return self.constants.get(node.id)
        if isinstance(node, ast.JoinedStr):
            chunks = []
            for item in node.values:
                if isinstance(item, ast.Constant):
                    chunks.append(str(item.value))
                elif isinstance(item, ast.FormattedValue) and isinstance(item.value, ast.Name):
                    chunks.append(self.constants.get(item.value.id, "{" + item.value.id + "}"))
                else:
                    return None
            return "".join(chunks)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            left, right = self.string_value(node.left), self.string_value(node.right)
            return left + right if left is not None and right is not None else None
        return None

    def selector(self, node: Any, owned: bool, bare: bool = True, expression: bool = False) -> None:
        if not owned:
            return
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            start, end = _python_node_span(self.text, node)
            raw = self.text[start:end]
            if bare and expression:
                # Mask SQL data literals and preserve explicit output aliases.
                spans = _string_spans(raw)
                if not spans:
                    return
                body_start, body_end = spans[0][2:4]
                body = raw[body_start:body_end]
                masked = _sql_mask(body)
                for token in QNAME_RE.finditer(masked):
                    if re.search(r"(?i)\bAS\s*$", masked[:token.start()]):
                        continue
                    self.spans.append((start + body_start + token.start(), start + body_start + token.end()))
            elif bare and (SIMPLE_IDENT_RE.fullmatch(node.value) or node.value.startswith("`")):
                self.spans.append((start, end))
        elif isinstance(node, (ast.List, ast.Tuple, ast.Set)):
            for child in node.elts:
                self.selector(child, owned, bare, expression)
        elif isinstance(node, ast.Dict):
            for key in node.keys:
                if key is not None:
                    self.selector(key, owned, True)
        elif isinstance(node, ast.Call):
            name = self.dotted(node.func).split(".")[-1]
            if name in ("lit", "alias"):
                if isinstance(node.func, ast.Attribute) and name == "alias":
                    self.selector(node.func.value, owned, False)
                return
            if name in ("col", "column", "expr") and node.args:
                self.selector(node.args[0], owned, True, name == "expr")
            elif name in {
                "sum", "avg", "mean", "min", "max", "count", "first", "last",
                "collect_list", "collect_set", "countDistinct", "asc", "desc",
                "upper", "lower", "trim", "to_date", "to_timestamp",
            } and node.args:
                self.selector(node.args[0], owned, True)
            else:
                if isinstance(node.func, ast.Attribute):
                    self.selector(node.func.value, owned, False)
                for arg in node.args:
                    self.selector(arg, owned, False)
        elif isinstance(node, ast.Attribute):
            self.expr_owner(node)
        elif isinstance(node, ast.Subscript):
            self.expr_owner(node)
        else:
            for child in ast.iter_child_nodes(node):
                self.selector(child, owned, False)

    def expr_owner(self, node: Any) -> str:
        if isinstance(node, ast.Name):
            owner = self.frames.get(node.id, "unknown")
            self.has_target_input |= owner in ("target", "strict")
            return owner
        if isinstance(node, ast.Subscript):
            owner = self.expr_owner(node.value)
            self.selector(node.slice, owner == "target")
            if owner == "strict":
                self.strict_spans.append(_python_node_span(self.text, node.slice))
            return owner
        if isinstance(node, ast.Attribute):
            owner = self.expr_owner(node.value)
            if owner == "strict":
                self.strict_spans.append(_python_node_span(self.text, node))
            if owner == "target" and node.attr not in {
                "schema", "columns", "dtypes", "write", "writeStream", "rdd",
                "stat", "na", "storageLevel", "isStreaming", "sparkSession",
            }:
                _, end = _python_node_span(self.text, node)
                self.spans.append((end - len(node.attr), end))
            return owner
        if not isinstance(node, ast.Call):
            if isinstance(node, ast.Compare):
                self.ignored.extend(
                    _python_node_span(self.text, child)
                    for child in (node.left, *node.comparators)
                    if isinstance(child, ast.Constant) and isinstance(child.value, str)
                )
            for child in ast.iter_child_nodes(node):
                self.expr_owner(child)
            return "unknown"
        name = self.dotted(node.func)
        method = name.split(".")[-1]
        if method in ("alias", "lit", "toDF"):
            self.ignored.extend(_python_node_span(self.text, arg) for arg in node.args)
        if method == "withColumnRenamed":
            self.ignored.extend(_python_node_span(self.text, arg) for arg in node.args[1:])
        is_read = (
            (name.startswith(("spark.", "sqlContext.")) and method in ("table", "sql"))
            or name in ("DeltaTable.forName", "dlt.read", "dlt.read_stream")
        )
        if is_read:
            index = 1 if name == "DeltaTable.forName" else 0
            arg = node.args[index] if len(node.args) > index else next(
                (kw.value for kw in node.keywords if kw.arg in ("tableName", "name", "sqlQuery")), None
            )
            value = self.string_value(arg)
            owner = "unknown"
            if value is not None:
                if method == "sql":
                    sources = _from_join_refs(_sql_mask(value), "sql")
                    if len(sources) == 1 and not re.search(r"(?i)\bAS\b", _sql_mask(value)):
                        owner = "target" if suffix_match(split_qualified_name(sources[0][2]), self.target.parts) else "other"
                elif QNAME_RE.fullmatch(value):
                    parts = split_qualified_name(value)
                    owner = "target" if suffix_match(parts, self.target.parts) else "other"
                    if self.strict and not _short_ref_policy(parts, self.target.parts, True)[1]:
                        owner = "strict" if owner == "target" else owner
            self.has_target_input |= owner in ("target", "strict")
            return owner
        receiver = self.expr_owner(node.func.value) if isinstance(node.func, ast.Attribute) else "unknown"
        if method in self._selectors:
            for i, arg in enumerate(node.args):
                if method == "withColumnRenamed" and i > 0:
                    continue  # the new output name is not an input column
                if receiver == "strict":
                    self.strict_spans.append(_python_node_span(self.text, arg))
                self.selector(arg, receiver == "target", True, method in ("selectExpr", "filter", "where"))
            for kw in node.keywords:
                self.selector(kw.value, receiver == "target", False)
        for arg in node.args:
            self.expr_owner(arg)
        if method in ("withColumnRenamed", "toDF"):
            return "unknown"  # output contract has explicitly changed
        if method == "agg":
            return "unknown"
        if method == "selectExpr" and any(
            (value := self.string_value(arg)) is None
            or (value != "*" and QNAME_RE.fullmatch(value) is None)
            for arg in node.args
        ):
            return "unknown"
        if method == "select" and any(
            isinstance(child, ast.Call) and self.dotted(child.func).endswith(".alias")
            for arg in node.args for child in ast.walk(arg)
        ):
            return "unknown"  # do not rename a deliberately stable output alias
        return receiver if method in self._preserving else "unknown"

    def statements(self, statements: Sequence[Any]) -> None:
        for stmt in statements:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                saved = self.frames, self.constants
                self.frames, self.constants = dict(self.frames), dict(self.constants)
                args = getattr(stmt, "args", None)
                if args:
                    parameters = list(args.posonlyargs) + list(args.args) + list(args.kwonlyargs)
                    parameters += [a for a in (args.vararg, args.kwarg) if a]
                    for arg in parameters:
                        self.frames.pop(arg.arg, None)
                        self.constants.pop(arg.arg, None)
                # A local assigned later must not inherit a same-named global.
                for child in ast.walk(stmt):
                    if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store):
                        self.frames.pop(child.id, None)
                        self.constants.pop(child.id, None)
                self.statements(stmt.body)
                self.frames, self.constants = saved
            elif isinstance(stmt, (ast.Assign, ast.AnnAssign)):
                value = stmt.value
                owner = self.expr_owner(value) if value is not None else "unknown"
                constant = self.string_value(value)
                targets = stmt.targets if isinstance(stmt, ast.Assign) else [stmt.target]
                for target in targets:
                    for child in ast.walk(target):
                        if isinstance(child, ast.Name):
                            self.frames[child.id] = owner
                            self.constants.pop(child.id, None)
                            if constant is not None:
                                self.constants[child.id] = constant
            elif isinstance(stmt, ast.Expr):
                self.expr_owner(stmt.value)
            else:
                # Analyse branch-local usage, but never carry speculative
                # assignments into a later statement/cell.
                saved = dict(self.frames), dict(self.constants)
                for field in ("test", "value", "iter"):
                    value = getattr(stmt, field, None)
                    if isinstance(value, ast.AST):
                        self.expr_owner(value)
                for field in ("body", "orelse", "finalbody"):
                    self.frames, self.constants = dict(saved[0]), dict(saved[1])
                    self.statements(getattr(stmt, field, []))
                for handler in getattr(stmt, "handlers", []):
                    self.frames, self.constants = dict(saved[0]), dict(saved[1])
                    if handler.name:
                        self.frames.pop(handler.name, None)
                        self.constants.pop(handler.name, None)
                    self.statements(handler.body)
                self.frames, self.constants = saved
                for child in ast.walk(stmt):
                    if isinstance(child, ast.Name) and isinstance(child.ctx, (ast.Store, ast.Del)):
                        self.frames.pop(child.id, None)
                        self.constants.pop(child.id, None)

    def analyze(self, text: str) -> None:
        self.text = text
        try:
            tree = ast.parse(text)
        except SyntaxError:
            return
        self.statements(tree.body)


def _column_pattern(column: str) -> re.Pattern:
    escaped = re.escape(column)
    if SIMPLE_IDENT_RE.match(column):
        return re.compile(
            r"(?<![\w$`])(?P<tok>`?" + escaped + r"`?)(?![\w$`])",
            re.IGNORECASE,
        )
    return re.compile(
        r"(?<![\w$])(?P<tok>`" + escaped + r"`|\"" + escaped + r"\"|'"
        + escaped + r"')(?![\w$])",
        re.IGNORECASE,
    )


def _attribute_pattern(column: str) -> Optional[re.Pattern]:
    if not SIMPLE_IDENT_RE.match(column):
        return None
    return re.compile(
        r"(?<![\w$])\.(?P<tok>" + re.escape(column) + r")(?![\w$])",
        re.IGNORECASE,
    )


def _column_kind_and_note(line: str, column: str) -> Tuple[str, str, bool]:
    low = line.lower()
    if "partitioned by" in low or re.search(r"\bpartition\s*\(", low):
        return (
            "partition_column",
            "Partition column: Delta rename/drop support is restricted; a rebuild may be required.",
            True,
        )
    if "cluster by" in low or "zorder by" in low or "clustering" in low:
        return (
            "clustering_column",
            "Clustering/ZORDER column: update OPTIMIZE and clustering definitions; rebuild may be required.",
            True,
        )
    if re.search(r"\bcreate\s+table\b|\balter\s+table\b", low):
        return "ddl_column", "DDL column definition; keep the repository schema definition in sync.", False
    return "column_reference", "", False


def _template_variable(part: str) -> str:
    return unquote_identifier(part).strip().lstrip("${").rstrip("}").strip()


class _ColumnSchemas:
    """Cached source schemas from explicit DDL or bounded, read-only Spark metadata."""

    def __init__(self, metadata: Optional[TableMetadata], lookup: Any = None):
        self.declared: Dict[Tuple[str, ...], Optional[set]] = {}
        self.invalidated: set = set()
        self.live: Dict[Tuple[str, ...], Optional[set]] = {}
        self.lookup = lookup
        self.lookups = 0
        if metadata and metadata.loaded:
            self.live[self.key(metadata.full_name)] = {c.name.lower() for c in metadata.columns}

    @staticmethod
    def key(raw: str) -> Tuple[str, ...]:
        # Identifier matching is case-insensitive, but Python/job parameter
        # names are not: {CAT} must not borrow the schema declared for {cat}.
        return tuple(
            "{" + _template_variable(p) + "}" if _is_template_part(p) else p.lower()
            for p in split_qualified_name(raw)
        )

    def observe(self, loaded: LoadedFile) -> None:
        for unit in loaded.units:
            for start, end in _sql_regions(unit.text, unit.language):
                sql = _sql_mask(unit.text[start:end])
                create = re.compile(
                    r"(?i)\bCREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"
                    r"(" + _QPART + r"(?:\s*\.\s*" + _QPART + r"){0,2})\s*\("
                )
                for match in create.finditer(sql):
                    key = self.key(match.group(1))
                    opening = match.end() - 1
                    closing = _skip_balanced(sql, opening)
                    if closing <= opening or sql[closing - 1:closing] != ")":
                        continue
                    body = sql[opening + 1:closing - 1]
                    cuts = [-1] + [i for i, ch in enumerate(body)
                                   if ch == "," and _paren_depth(body, i) == 0] + [len(body)]
                    columns = set()
                    complete = True
                    for a, b in zip(cuts, cuts[1:]):
                        definition = body[a + 1:b].strip()
                        first = QNAME_RE.match(definition)
                        if not first:
                            complete = False
                            break
                        name = first.group()
                        if name.upper() in {"CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "UNIQUE"}:
                            continue
                        if name.upper() in {"LIKE", "SELECT", "WITH"}:
                            complete = False
                            break
                        if _is_template_part(name) or not definition[first.end():].strip():
                            complete = False
                            break
                        columns.add(unquote_identifier(name).lower())
                    if complete and columns:
                        if key in self.declared and self.declared[key] != columns:
                            self.invalidated.add(key)
                        self.declared[key] = columns
                for match in re.finditer(
                    r"(?i)\bALTER\s+TABLE\s+(" + _QPART + r"(?:\s*\.\s*" + _QPART + r"){0,2})", sql
                ):
                    self.invalidated.add(self.key(match.group(1)))

    def columns(self, raw: str, bindings: Dict[str, str]) -> Tuple[Optional[set], str]:
        try:
            parts = split_qualified_name(raw)
        except ValueError:
            return None, ""
        symbolic = self.key(raw)
        resolved = []
        for part in parts:
            if _is_template_part(part):
                actual = bindings.get(_template_variable(part))
                if actual is None:
                    resolved = []
                    break
                resolved.append(actual)
            else:
                resolved.append(part)
        concrete = tuple(p.lower() for p in resolved)
        if len(concrete) == 3:
            if concrete not in self.live and self.lookup and self.lookups < 64:
                self.lookups += 1
                try:
                    self.live[concrete] = {str(c).lower() for c in self.lookup(resolved)}
                except Exception:
                    self.live[concrete] = None
            if self.live.get(concrete) is not None:
                return self.live[concrete], "live table metadata"
        for key in (symbolic, concrete):
            if key in self.declared and key not in self.invalidated:
                return self.declared[key], "repository CREATE TABLE schema"
        return None, ""


def scan_column_refs(
    unit: FileUnit,
    op: Operation,
    table_ref_spans: Sequence[Tuple[int, int]],
    metadata: Optional[TableMetadata],
    auto_edit: bool = True,
    target: Optional[TableTarget] = None,
    target_vars: Optional[set] = None,
    notebook: bool = False,
    python_context: Any = None,
    strict_short_names: bool = False,
    column_schemas: Any = None,
) -> List[Dict[str, Any]]:
    """Find references to op.column in one unit."""
    if not op.column:
        return []
    text = unit.text
    language = unit.language
    column = unquote_identifier(op.column)
    if language == "config":
        candidates: List[Dict[str, Any]] = []
        seen_spans = set()
        config_values = list(_config_string_refs(text))
        for start, end, raw in config_values:
            if raw.strip().lower() != column.lower():
                continue
            seen_spans.add((start, end))
            replacement = None
            if op.kind == "rename_column" and op.new_column:
                replacement = unquote_identifier(op.new_column)
            candidates.append(
                {
                    "start": start,
                    "end": end,
                    "matched": raw,
                    "replacement": replacement,
                    "kind": "config_column",
                    "confidence": "medium",
                    "auto_fixable": bool(op.kind == "rename_column" and replacement),
                    "note": "Configuration value equals the column name; verify the key semantics.",
                }
            )
        for start, end, body_start, body_end, _ in _string_spans(text):
            raw = text[body_start:body_end].strip()
            if raw.lower() != column.lower():
                continue
            offset = body_start + text[body_start:body_end].find(raw)
            span = (offset, offset + len(raw))
            if span in seen_spans:
                continue
            replacement = None
            if op.kind == "rename_column" and op.new_column:
                replacement = unquote_identifier(op.new_column)
            candidates.append(
                {
                    "start": span[0],
                    "end": span[1],
                    "matched": raw,
                    "replacement": replacement,
                    "kind": "config_column",
                    "confidence": "medium",
                    "auto_fixable": bool(op.kind == "rename_column" and replacement),
                    "note": "String literal equals the column name; verify the key semantics.",
                }
            )
        return sorted(candidates, key=lambda c: c["start"])
    if language in ("docs", "text"):
        return []
    pattern = _column_pattern(column)
    attr_pattern = _attribute_pattern(column)
    sql_regions = _sql_regions(text, language)
    string_spans = _string_spans(text)
    candidates: List[Dict[str, Any]] = []

    def overlaps_table(start: int, end: int) -> bool:
        return any(start < t_end and end > t_start for t_start, t_end in table_ref_spans)

    for match in pattern.finditer(text):
        start, end = match.start("tok"), match.end("tok")
        if overlaps_table(start, end):
            continue
        if language == "python" and python_context is not None and python_context.ignores(start):
            continue
        matched = match.group("tok")
        if (
            language == "sql"
            and len(matched) == len(column)
            and matched.lower() in SQL_KEYWORDS
        ):
            continue
        quote_span = _span_contains(string_spans, start)
        quote = quote_span[4] if quote_span else ""
        line_no, _, line, _, _ = line_info(text, start)
        kind, note, critical = _column_kind_and_note(line, column)
        in_sql = language == "sql" or _in_regions(sql_regions, start)
        in_comment = _in_sql_comment(text, start) if language == "sql" else False
        confidence = "high"
        auto = auto_edit
        note_parts = [p for p in [note] if p]
        if in_sql:
            region = next((r for r in sql_regions if r[0] <= start < r[1]), (0, len(text)))
            region_text = text[region[0]:region[1]]
            local = start - region[0]
            # Quoted SQL values inside Python strings are data too.
            if _sql_mask(region_text)[local:local + len(matched)].strip() == "":
                continue
        if quote == "'" and language == "sql":
            confidence = "low"
            auto = False
            note_parts.append("Single-quoted SQL string; could be data, not an identifier.")
        elif in_comment:
            confidence = "medium"
            auto = False
            note_parts.append("Reference is inside a SQL comment; not auto-edited.")
        elif not in_sql:
            # Python/Scala: only exact string refs or attribute access are useful.
            if quote:
                api_context = bool(
                    re.search(
                        r"(?i)\b(col|select|selectExpr|filter|where|withColumn|"
                        r"withColumnRenamed|drop|groupBy|agg|orderBy|sort|join|"
                        r"fillna|replace|cast|alias|struct|schema|StructField|toDF|"
                        r"dropDuplicates|createDataFrame)\b",
                        line,
                    )
                )
                confidence = "high" if api_context else "low"
                auto = auto_edit and (api_context or len(column.split()) > 1)
                note_parts.append(
                    "String literal column reference."
                    if api_context
                    else "Unqualified string literal; verify manually."
                )
            elif python_context is not None and python_context.owns(start):
                note_parts.append("Attribute access on a target-derived DataFrame.")
            else:
                continue
        if in_sql and target is not None:
            stmt_start, stmt_end = _statement_bounds(region_text, local)
            statement = region_text[stmt_start:stmt_end]
            statement_refs = scan_table_refs(
                FileUnit(0, None, statement, "sql"), target, strict_short_names
            )
            if not statement_refs:
                continue
            owner, reason = _sql_column_owner(statement, local - stmt_start, column, target, column_schemas)
            if owner == "alias":
                continue
            if owner != "target":
                auto = False
                confidence = "medium" if owner == "unknown" else "low"
                if owner == "other":
                    note_parts.append("Reference belongs to a different source/write table; kept unchanged.")
            elif "repository CREATE TABLE schema" in reason:
                confidence = "medium"
            note_parts.append(reason)
            scope_notes = [
                r["note"] for r in statement_refs
                if any(_is_template_part(p) for p in r["parts"][:-1])
                or len(r["parts"]) > len(target.parts)
            ]
            if scope_notes:
                note_parts.extend(dict.fromkeys(scope_notes))
                confidence = "medium" if confidence == "high" else confidence
            if strict_short_names and not any(r["auto_fixable"] for r in statement_refs):
                auto = False
                note_parts.append("Strict mode requires a resolved, fully qualified target reference.")
        if language == "python" and not in_sql and target is not None:
            if python_context is None or not python_context.owns(start):
                auto = False
                confidence = "low" if confidence == "high" else confidence
                note_parts.append(
                    "Could not tie this column reference to the target table; "
                    "verify the receiver before changing the code."
                )
                if python_context is not None and python_context.strict_at(start):
                    note_parts.append("Strict mode blocked the target DataFrame read's unresolved qualifiers.")
            else:
                auto = auto_edit
                confidence = "high"
                note_parts.append("Resolved target-derived DataFrame receiver.")
        if critical:
            confidence = "medium" if confidence == "high" else confidence
        if not auto_edit:
            auto = False
            note_parts.append(
                "Drop-column code changes are intentionally manual: review the query semantics."
            )
        if metadata is not None and metadata.loaded and metadata.column(column) is None:
            confidence = "low" if confidence == "high" else confidence
            note_parts.append("Column is not present in the loaded table schema.")
        replacement = None
        if op.kind == "rename_column" and op.new_column:
            new_column = unquote_identifier(op.new_column)
            replacement = _column_replacement(matched, new_column)
            if language == "python" and not in_sql:
                if quote:
                    replacement = replacement.replace("\\", "\\\\").replace(quote[0], "\\" + quote[0])
                elif text[start - 1:start] == "." and (
                    not SIMPLE_IDENT_RE.fullmatch(new_column) or keyword.iskeyword(new_column)
                ):
                    start -= 1
                    matched = "." + matched
                    replacement = "[" + repr(new_column) + "]"
        candidates.append(
            {
                "start": start,
                "end": end,
                "matched": matched,
                "replacement": replacement,
                "kind": kind,
                "confidence": confidence,
                "auto_fixable": bool(auto and replacement is not None),
                "note": " ".join(note_parts).strip(),
            }
        )

    if attr_pattern is not None and language in ("python", "scala"):
        for match in attr_pattern.finditer(text):
            start, end = match.start("tok"), match.end("tok")
            if overlaps_table(start, end):
                continue
            if _in_regions(sql_regions, start) or _span_contains(string_spans, start):
                continue
            if any(c["start"] <= start < c["end"] for c in candidates):
                continue
            # Ignore numeric-looking access such as 1.amount.
            if start > 0 and text[start - 1] == "." and start > 1 and text[start - 2].isdigit():
                continue
            line_no, _, line, _, _ = line_info(text, start)
            kind, note, critical = _column_kind_and_note(line, column)
            replacement = None
            if op.kind == "rename_column" and op.new_column:
                replacement = _column_replacement(
                    "." + match.group("tok"), unquote_identifier(op.new_column)
                )
            note_parts = [p for p in [note] if p]
            note_parts.append(
                "Attribute access (df.{0}); confirm the receiver before renaming.".format(
                    match.group("tok")
                )
            )
            owned = python_context is not None and python_context.owns(start)
            candidates.append(
                {
                    "start": start - 1,
                    "end": end,
                    "matched": "." + match.group("tok"),
                    "replacement": replacement,
                    "kind": kind,
                    "confidence": "medium" if not critical else "low",
                    "auto_fixable": bool(owned and auto_edit and replacement is not None),
                    "note": " ".join(note_parts),
                }
            )

    # Deduplicate by span.
    by_span: Dict[Tuple[int, int], Dict[str, Any]] = {}
    for cand in candidates:
        key = (cand["start"], cand["end"])
        existing = by_span.get(key)
        if existing is None or _confidence_rank(cand["confidence"]) > _confidence_rank(
            existing["confidence"]
        ):
            by_span[key] = cand
    return sorted(by_span.values(), key=lambda c: c["start"])


def _make_warning(
    loaded: LoadedFile,
    unit: Optional[FileUnit],
    pos: Optional[int],
    severity: str,
    kind: str,
    message: str,
) -> WarningItem:
    line_no = None
    snippet = ""
    if unit is not None and pos is not None:
        line_no, _, snippet, _, _ = line_info(unit.text, pos)
    return WarningItem(
        path=loaded.path,
        rel_path=loaded.rel_path,
        unit_id=unit.unit_id if unit else None,
        line=line_no,
        severity=severity,
        kind=kind,
        message=message,
        snippet=snippet.strip(),
    )


def _iter_insert_statements(text: str) -> Iterable[Tuple[int, int, str, str]]:
    """Yield (start, end, table, remainder) for INSERT ... target statements."""
    pattern = re.compile(
        r"(?is)\bINSERT\s+(?:INTO|OVERWRITE)\s+(?:TABLE\s+)?("
        + _QPART
        + r"(?:\s*\.\s*"
        + _QPART
        + r"){0,2})\b"
    )
    for match in pattern.finditer(text):
        remainder_start = match.end()
        remainder_end = text.find(";", remainder_start)
        if remainder_end == -1:
            remainder_end = len(text)
        yield match.start(), remainder_start, match.group(1), text[remainder_start:remainder_end]


def _statement_contains_target(
    text: str, pos: int, target: TableTarget, language: str
) -> bool:
    if language == "sql":
        start, end = _statement_bounds(text, pos)
    else:
        start = text.rfind("\n", 0, pos) + 1
        end = text.find("\n", pos)
        if end == -1:
            end = len(text)
    statement = text[start:end]
    temp = FileUnit(index=0, unit_id=None, text=statement, language="sql")
    return bool(scan_table_refs(temp, target))


def _scan_warnings(
    loaded: LoadedFile,
    unit: FileUnit,
    target: TableTarget,
    operations: Sequence[Operation],
    has_table_ref: bool,
    metadata: Optional[TableMetadata],
) -> List[WarningItem]:
    if not has_table_ref:
        return []
    warnings: List[WarningItem] = []
    text = unit.text
    column_ops = [
        op for op in operations if op.kind in ("add_column", "drop_column", "rename_column")
    ]
    rename_table_ops = [op for op in operations if op.kind == "rename_table"]
    if not column_ops and not rename_table_ops:
        return []

    if column_ops:
        wildcard_patterns = [
            re.compile(r"(?i)\bSELECT\s+(?:DISTINCT\s+)?(?:[A-Za-z_][\w$]*\s*\.\s*)?\*"),
            re.compile(r"""(?is)\.select(?:Expr)?\s*\(\s*["']\*["']"""),
        ]
        has_drop = any(op.kind == "drop_column" for op in column_ops)
        for pattern in wildcard_patterns:
            added = False
            for match in pattern.finditer(text):
                if unit.language == "sql":
                    if not _statement_contains_target(
                        text, match.start(), target, unit.language
                    ):
                        continue
                    stmt_start, stmt_end = _statement_bounds(text, match.start())
                    if re.match(r"(?is)^\s*INSERT\b", text[stmt_start:stmt_end]):
                        # The target-aware INSERT ... SELECT * warning below covers this.
                        continue
                severity = "high" if has_drop else "medium"
                warnings.append(
                    _make_warning(
                        loaded,
                        unit,
                        match.start(),
                        severity,
                        "wildcard_projection",
                        "Wildcard projection: schema changes can break downstream consumers or change result columns.",
                    )
                )
                added = True
                break
            if added:
                break

        insert_severity = (
            "high"
            if any(op.kind in ("add_column", "drop_column") for op in column_ops)
            else "medium"
        )
        for start, remainder_start, table_text, remainder in _iter_insert_statements(text):
            try:
                ref_parts = split_qualified_name(table_text)
            except ValueError:
                continue
            if not suffix_match(ref_parts, target.parts):
                continue
            head = remainder.lstrip()
            if re.match(r"(?is)^VALUES\b", head):
                warnings.append(
                    _make_warning(
                        loaded,
                        unit,
                        start,
                        insert_severity,
                        "positional_insert",
                        "INSERT ... VALUES without a column list is positional; add/drop columns can break it.",
                    )
                )
            elif re.match(r"(?is)^SELECT\s+(?:DISTINCT\s+)?(?:\w+\.)?\*", head):
                warnings.append(
                    _make_warning(
                        loaded,
                        unit,
                        start,
                        insert_severity,
                        "insert_select_star",
                        "INSERT ... SELECT * depends on column order and count; schema changes can break it.",
                    )
                )

        for match in re.finditer(
            r"(?is)\bMERGE\s+INTO\s+(" + _QPART + r"(?:\s*\.\s*" + _QPART + r"){0,2})",
            text,
        ):
            try:
                ref_parts = split_qualified_name(match.group(1))
            except ValueError:
                continue
            if not suffix_match(ref_parts, target.parts):
                continue
            tail = text[match.end(): match.end() + 8000]
            if re.search(r"(?is)\bUPDATE\s+SET\s+\*", tail) or re.search(
                r"(?is)\bINSERT\s+\*", tail
            ):
                warnings.append(
                    _make_warning(
                        loaded,
                        unit,
                        match.start(),
                        insert_severity,
                        "merge_star",
                        "MERGE uses UPDATE SET * or INSERT *; schema changes affect matched/inserted columns.",
                    )
                )

        if re.search(r"(?i)\b(readStream|writeStream)\b", text):
            warnings.append(
                _make_warning(
                    loaded,
                    unit,
                    re.search(r"(?i)\b(readStream|writeStream)\b", text).start(),  # type: ignore[union-attr]
                    "high",
                    "streaming",
                    "Streaming workload references this table. Schema changes can break checkpoints/schema tracking; plan restarts.",
                )
            )

        for op in column_ops:
            if not op.column:
                continue
            if metadata is not None and metadata.loaded:
                if op.kind in ("drop_column", "rename_column"):
                    if metadata.is_partition_column(op.column):
                        warnings.append(
                            _make_warning(
                                loaded,
                                unit,
                                None,
                                "high",
                                "partition_column",
                                "Column {0} is a partition column; Delta does not support renaming/dropping partition columns in place.".format(op.column),
                            )
                        )
                    if metadata.is_clustering_column(op.column):
                        warnings.append(
                            _make_warning(
                                loaded,
                                unit,
                                None,
                                "high",
                                "clustering_column",
                                "Column {0} is a clustering column; update CLUSTER BY / OPTIMIZE ZORDER and plan a rebuild.".format(op.column),
                            )
                        )
                if op.kind == "add_column" and metadata.column(op.column) is not None:
                    warnings.append(
                        _make_warning(
                            loaded,
                            unit,
                            None,
                            "high",
                            "column_exists",
                            "Column {0} already exists in the table metadata.".format(op.column),
                        )
                    )
            if op.kind == "add_column":
                # A repository DDL for this table that does not mention the new column is stale.
                for ddl in re.finditer(
                    r"(?is)\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|STREAMING\s+TABLE)\s+"
                    + _QPART + r"(?:\s*\.\s*" + _QPART + r"){0,2}",
                    text,
                ):
                    try:
                        ddl_name = split_qualified_name(
                            QNAME_RE.search(text[ddl.start():ddl.end()]).group(0)  # type: ignore[union-attr]
                        )
                    except Exception:
                        continue
                    if suffix_match(ddl_name, target.parts) and op.column.lower() not in text[ddl.start(): ddl.start() + 5000].lower():
                        warnings.append(
                            _make_warning(
                                loaded,
                                unit,
                                ddl.start(),
                                "medium",
                                "stale_ddl",
                                "Repository DDL for this table does not include new column {0}; update it if it is current.".format(op.column),
                            )
                        )

    if rename_table_ops:
        for match in re.finditer(
            r"(?is)spark\s*\.\s*(?:read\s*\.\s*)?table\s*\(\s*(?![\"'])", text
        ):
            warnings.append(
                _make_warning(
                    loaded,
                    unit,
                    match.start(),
                    "low",
                    "dynamic_table_name",
                    "Dynamic table name in spark.table(); this reference cannot be verified automatically.",
                )
            )
        for match in re.finditer(r"(?is)saveAsTable\s*\(\s*(?![\"'])", text):
            warnings.append(
                _make_warning(
                    loaded,
                    unit,
                    match.start(),
                    "low",
                    "dynamic_table_name",
                    "Dynamic table name in saveAsTable(); verify it does not resolve to the renamed table.",
                )
            )

    # Deduplicate warnings by location/kind/message.
    seen = set()
    unique: List[WarningItem] = []
    for warning in warnings:
        key = (warning.rel_path, warning.unit_id, warning.line, warning.kind, warning.message)
        if key in seen:
            continue
        seen.add(key)
        unique.append(warning)
    return unique


def scan_repository(
    repo_path: str,
    target: TableTarget,
    operations: Sequence[Operation],
    config: Optional[ScanConfig] = None,
    metadata: Optional[TableMetadata] = None,
    new_table_parts: Optional[Sequence[str]] = None,
    schema_lookup: Any = None,
) -> ScanResult:
    cfg = config or ScanConfig()
    result = ScanResult()
    root = normalize_path(repo_path)
    rename_table_op = next((op for op in operations if op.kind == "rename_table"), None)
    column_ops = [
        op for op in operations if op.kind in ("add_column", "drop_column", "rename_column")
    ]
    try:
        files = list(
            iter_repo_files(
                root,
                include_extensions=cfg.include_extensions,
                exclude_dirs=cfg.exclude_dirs,
                exclude_files=cfg.exclude_files,
                max_file_size=cfg.max_file_size,
            )
        )
    except Exception as exc:
        result.errors.append(str(exc))
        return result

    for path in files:
        loaded = load_file(path, root)
        if loaded.error:
            result.errors.append("{0}: {1}".format(loaded.rel_path, loaded.error))
            continue
        result.loaded_files.append(loaded)
    column_schemas = _ColumnSchemas(metadata, schema_lookup)
    for loaded in result.loaded_files:
        column_schemas.observe(loaded)
    for loaded in result.loaded_files:
        # First pass: table references and DataFrame variables derived from the
        # target. The variable set lets a notebook cell such as
        # `df.select("amount")` be scanned even though the cell itself does not
        # repeat the table name.
        unit_refs: Dict[int, List[Dict[str, Any]]] = {}
        python_contexts: Dict[int, _PythonReferences] = {}
        previous_python: Any = None
        for unit in loaded.units:
            refs = scan_table_refs(
                unit, target, strict_short_names=cfg.strict_short_names
            )
            unit_refs[unit.index] = refs
            if unit.language == "python":
                context = _PythonReferences(
                    target, previous_python if loaded.is_notebook else None, cfg.strict_short_names
                )
                context.analyze(unit.text)
                python_contexts[unit.index] = context
                previous_python = context
        file_has_ref = any(unit_refs.values())
        for unit in loaded.units:
            refs = unit_refs.get(unit.index, [])
            ref_spans = [(r["start"], r["end"]) for r in refs]
            if rename_table_op and new_table_parts:
                for ref in refs:
                    replacement = _table_replacement(
                        ref["matched"], ref["parts"], new_table_parts
                    )
                    if replacement == ref["matched"]:
                        continue
                    auto = bool(ref["auto_fixable"])
                    note = ref["note"]
                    if any(_is_template_part(p) for p in ref["parts"][:-1]) and (
                        len(new_table_parts) > 1 and (
                            len(target.parts) == 1
                            or [p.lower() for p in target.parts[:-1]]
                            != [p.lower() for p in new_table_parts[:-1]]
                        )
                    ):
                        auto = False
                        note += " Catalog/schema move cannot be expressed by preserving these templates; review manually."
                    line_no, col_no, line, _, _ = line_info(unit.text, ref["start"])
                    after = line_after_replacement(
                        unit.text, ref["start"], ref["end"], replacement
                    )
                    result.matches.append(
                        ImpactMatch(
                            path=loaded.path,
                            rel_path=loaded.rel_path,
                            unit_index=unit.index,
                            unit_id=unit.unit_id,
                            line=line_no,
                            column=col_no,
                            start=ref["start"],
                            end=ref["end"],
                            matched=ref["matched"],
                            replacement=replacement,
                            kind="table_reference",
                            operation=rename_table_op.describe(),
                            confidence=ref["confidence"],
                            auto_fixable=auto,
                            note=note,
                            context=line,
                            before=line,
                            after=after,
                        )
                    )
            context = python_contexts.get(unit.index)
            unit_uses_target_var = bool(context and context.has_target_input)
            for op in column_ops:
                if not op.column:
                    continue
                should_scan = (
                    bool(refs)
                    or unit_uses_target_var
                    or cfg.scan_all_files_for_columns
                )
                if not should_scan:
                    continue
                col_candidates = scan_column_refs(
                    unit,
                    op,
                    ref_spans,
                    metadata,
                    auto_edit=op.kind == "rename_column",
                    target=target,
                    notebook=loaded.is_notebook,
                    python_context=context,
                    strict_short_names=cfg.strict_short_names,
                    column_schemas=column_schemas,
                )
                for cand in col_candidates:
                    line_no, col_no, line, _, _ = line_info(unit.text, cand["start"])
                    after = line_after_replacement(
                        unit.text, cand["start"], cand["end"], cand["replacement"]
                    )
                    auto = bool(cand["auto_fixable"])
                    if not file_has_ref:
                        auto = False
                        cand["note"] = (
                            cand["note"]
                            + " File does not reference the target table; low-confidence global scan."
                        ).strip()
                    result.matches.append(
                        ImpactMatch(
                            path=loaded.path,
                            rel_path=loaded.rel_path,
                            unit_index=unit.index,
                            unit_id=unit.unit_id,
                            line=line_no,
                            column=col_no,
                            start=cand["start"],
                            end=cand["end"],
                            matched=cand["matched"],
                            replacement=cand["replacement"],
                            kind=cand["kind"],
                            operation=op.describe(),
                            confidence=cand["confidence"],
                            auto_fixable=auto,
                            note=cand["note"],
                            context=line,
                            before=line,
                            after=after,
                        )
                    )
            warnings = _scan_warnings(
                loaded,
                unit,
                target,
                operations,
                bool(refs) or unit_uses_target_var,
                metadata,
            )
            result.warnings.extend(warnings)
        if file_has_ref:
            result.table_ref_files.add(loaded.rel_path)

    # Table-level warnings from metadata.
    if metadata is not None and metadata.loaded:
        for op in column_ops:
            if not op.column:
                continue
            if op.kind in ("drop_column", "rename_column"):
                if metadata.column(op.column) is None:
                    result.warnings.append(
                        WarningItem(
                            path=metadata.full_name,
                            rel_path=metadata.full_name,
                            unit_id=None,
                            line=None,
                            severity="high",
                            kind="column_not_found",
                            message="Column {0} was not found in table metadata.".format(op.column),
                        )
                    )
                if not metadata.is_delta():
                    result.warnings.append(
                        WarningItem(
                            path=metadata.full_name,
                            rel_path=metadata.full_name,
                            unit_id=None,
                            line=None,
                            severity="high",
                            kind="non_delta",
                            message="Table is not Delta; in-place rename/drop requires a rebuild.",
                        )
                    )
                elif metadata.column_mapping_mode() == "none":
                    result.warnings.append(
                        WarningItem(
                            path=metadata.full_name,
                            rel_path=metadata.full_name,
                            unit_id=None,
                            line=None,
                            severity="high",
                            kind="no_column_mapping",
                            message="Delta column mapping is not enabled; use the rebuild script or enable column mapping first.",
                        )
                    )
            if op.kind == "add_column" and metadata.column(op.column) is not None:
                result.warnings.append(
                    WarningItem(
                        path=metadata.full_name,
                        rel_path=metadata.full_name,
                        unit_id=None,
                        line=None,
                        severity="high",
                        kind="column_exists",
                        message="Column {0} already exists in table metadata.".format(op.column),
                    )
                )

    # Sort and dedupe matches.
    result.matches.sort(key=lambda m: (m.rel_path, m.unit_index, m.start))
    seen_matches = set()
    unique_matches: List[ImpactMatch] = []
    for match in result.matches:
        key = (match.rel_path, match.unit_index, match.start, match.end, match.kind)
        if key in seen_matches:
            continue
        seen_matches.add(key)
        unique_matches.append(match)
    result.matches = unique_matches
    if any(m.auto_fixable and "repository CREATE TABLE schema" in m.note for m in result.matches):
        result.warnings.append(WarningItem(
            path=root, rel_path="", unit_id=None, line=None,
            severity="medium", kind="declared_schema_proof",
            message=(
                "Some unqualified join columns were resolved using repository CREATE TABLE declarations. "
                "Verify those declarations match the source schemas used by your jobs; live metadata is preferred."
            ),
        ))
    _populate_line_previews(result)
    return result


# ---------------------------------------------------------------------------
# Operation planning, code editing, backups
# ---------------------------------------------------------------------------


def _populate_line_previews(scan: ScanResult) -> None:
    """Apply all selected edits on a line together, retaining the original snapshot."""
    grouped: Dict[Tuple[str, int, int], List[ImpactMatch]] = defaultdict(list)
    units = {(lf.path, u.index): u for lf in scan.loaded_files for u in lf.units}
    for match in scan.matches:
        grouped[(match.path, match.unit_index, match.line)].append(match)
    # Never silently pick one of two contradictory edits to the same token.
    for matches in grouped.values():
        edits = [m for m in matches if m.auto_fixable and m.replacement is not None]
        for i, left in enumerate(edits):
            for right in edits[i + 1:]:
                if left.start < right.end and right.start < left.end:
                    if (left.start, left.end, left.replacement) != (right.start, right.end, right.replacement):
                        for match in (left, right):
                            match.auto_fixable = False
                            match.edit_error = "Conflicting overlapping replacements; no valid combined edit exists."
    for (path, index, _), matches in grouped.items():
        text = units[(path, index)].text
        start = line_info(text, matches[0].start)[3]
        end = max(line_info(text, m.end - 1)[4] for m in matches)
        before = text[start:end].rstrip("\r")
        replacements = [
            (m.start - start, m.end - start, m.replacement)
            for m in matches if m.auto_fixable and m.replacement is not None
        ]
        after = apply_replacements(before, replacements)
        for match in matches:
            match.before = before
            match.after = after


def _include_reviewed_renames(scan: ScanResult) -> None:
    """Preview ALL proposed renames; apply=True is approval of this complete plan."""
    for match in scan.matches:
        if match.edit_error or match.replacement is None or not match.operation.startswith("rename_"):
            continue
        if not match.auto_fixable:
            match.approval_override = True
            match.detector_note = match.note
            match.note = "Included in the complete reviewed rename plan."
            match.auto_fixable = True
    _populate_line_previews(scan)


def _rename_plan_id(report: ImpactReport) -> str:
    snapshot = {
        "request": report.request_signature,
        "version": report.tool_version,
        "table": report.table,
        "repo_path": report.repo_path,
        "policy": report.rename_policy,
        "operations": [op.to_dict() for op in report.operations],
        "files": [
            (fc.loaded.path, fc.loaded.rel_path, fc.loaded.encoding, fc.loaded.newline,
             fc.loaded.is_notebook, fc.loaded.original_hash, sha256_text(fc.loaded.raw),
             sha256_text(fc.updated_raw) if fc.updated_raw is not None else None)
            for fc in report.file_changes
        ],
        "edits": [
            (m.path, m.unit_index, m.start, m.end, m.matched, m.replacement,
             m.auto_fixable, m.edit_error, m.before, m.after)
            for m in report.matches
        ],
    }
    return sha256_text(json.dumps(snapshot, sort_keys=True))


def _preflight_reviewed_files(changes: Sequence[FileChange]) -> List[str]:
    """Reject stale files before writing ANY file in an approved plan."""
    errors = []
    for change in changes:
        if change.updated_raw is None or change.updated_raw == change.loaded.raw:
            continue
        try:
            current = Path(change.loaded.path).read_text(encoding=change.loaded.encoding)
            expected = sha256_text(change.loaded.raw.replace("\r\n", "\n"))
            if sha256_text(current.replace("\r\n", "\n")) == expected:
                continue
            message = "File changed since preview; rerun apply=false before applying this plan."
        except (OSError, UnicodeError) as exc:
            message = "Cannot verify reviewed file: {0}".format(exc)
        change.error = "{0}: {1}".format(change.loaded.rel_path, message)
        errors.append(change.error)
    return errors


def normalize_operations(raw_operations: Any) -> List[Operation]:
    if raw_operations is None:
        raise ValueError("At least one operation is required.")
    if isinstance(raw_operations, dict):
        raw_operations = [raw_operations]
    if not isinstance(raw_operations, (list, tuple)):
        raise ValueError("operations must be a dict or a list of dicts.")
    operations: List[Operation] = []
    rename_table_seen = False
    seen_columns: Dict[str, Operation] = {}
    for raw in raw_operations:
        if isinstance(raw, Operation):
            op = raw
        elif isinstance(raw, dict):
            kind = str(raw.get("kind") or raw.get("operation") or "").strip().lower()
            kind = kind.replace(" ", "_").replace("-", "_")
            aliases = {
                "rename": "rename_table",
                "rename_table": "rename_table",
                "add": "add_column",
                "add_column": "add_column",
                "drop": "drop_column",
                "drop_column": "drop_column",
                "rename_column": "rename_column",
                "rename_col": "rename_column",
            }
            kind = aliases.get(kind, kind)
            op = Operation(
                kind=kind,
                new_name=raw.get("new_name") or raw.get("new_table"),
                column=raw.get("column") or raw.get("column_name"),
                new_column=raw.get("new_column") or raw.get("new_name_column"),
                data_type=raw.get("data_type") or raw.get("type"),
                comment=raw.get("comment"),
                nullable=bool(raw.get("nullable", True)),
                default=raw.get("default"),
            )
        else:
            raise ValueError("Invalid operation: {0!r}".format(raw))

        if op.kind not in ("rename_table", "add_column", "drop_column", "rename_column"):
            raise ValueError(
                "Unsupported operation kind: {0}. Use rename_table, add_column, "
                "drop_column or rename_column.".format(op.kind)
            )
        if op.kind == "rename_table":
            if rename_table_seen:
                raise ValueError("Only one rename_table operation is supported per run.")
            rename_table_seen = True
            if not op.new_name:
                raise ValueError("rename_table requires new_name.")
            old_parts = split_qualified_name(op.new_name)
            if len(old_parts) > 3:
                raise ValueError("new_name must be table / schema.table / catalog.schema.table.")
        else:
            if not op.column:
                raise ValueError("{0} requires column.".format(op.kind))
            op.column = unquote_identifier(op.column)
            if not op.column:
                raise ValueError("column cannot be empty.")
            key = op.column.lower()
            if key in seen_columns:
                raise ValueError(
                    "Multiple operations target column {0}: {1} and {2}".format(
                        op.column,
                        seen_columns[key].describe(),
                        op.describe(),
                    )
                )
            seen_columns[key] = op
        if op.kind == "add_column":
            if not op.data_type:
                raise ValueError("add_column requires data_type, e.g. DECIMAL(18,2).")
            op.data_type = str(op.data_type).strip()
        if op.kind == "rename_column":
            if not op.new_column:
                raise ValueError("rename_column requires new_column.")
            op.new_column = unquote_identifier(op.new_column)
            if op.column and op.column.lower() == op.new_column.lower():
                raise ValueError("rename_column old and new names are identical.")
        if op.kind in ("add_column", "rename_column") and op.new_column:
            if op.column and op.column.lower() == op.new_column.lower():
                raise ValueError("Column names are identical.")
        operations.append(op)
    if not operations:
        raise ValueError("At least one operation is required.")
    rename_targets: Dict[str, Operation] = {}
    for op in operations:
        if op.kind != "rename_column" or not op.new_column:
            continue
        key = op.new_column.lower()
        if key in seen_columns and seen_columns[key] is not op:
            raise ValueError(
                "rename_column target {0} conflicts with {1}".format(
                    op.new_column, seen_columns[key].describe()
                )
            )
        if key in rename_targets:
            raise ValueError(
                "Two rename_column operations target {0}".format(op.new_column)
            )
        rename_targets[key] = op
    return operations


def _unified_diff(original: str, updated: str, rel_path: str) -> str:
    diff = difflib.unified_diff(
        original.splitlines(),
        updated.splitlines(),
        fromfile="a/" + rel_path,
        tofile="b/" + rel_path,
        lineterm="",
        n=3,
    )
    return "\n".join(diff)


def _notebook_diff(loaded: LoadedFile, updated_units: Dict[int, str]) -> str:
    chunks: List[str] = []
    cells = (loaded.notebook or {}).get("cells") or []
    for unit in loaded.units:
        if unit.index not in updated_units:
            continue
        old = unit.text
        new = updated_units[unit.index]
        if old == new:
            continue
        label = unit.unit_id or "cell {0}".format(unit.index + 1)
        diff = difflib.unified_diff(
            old.splitlines(),
            new.splitlines(),
            fromfile="a/{0} [{1}]".format(loaded.rel_path, label),
            tofile="b/{0} [{1}]".format(loaded.rel_path, label),
            lineterm="",
            n=3,
        )
        chunks.append("\n".join(diff))
    return "\n\n".join(chunks)


def _notebook_updated_raw(
    loaded: LoadedFile, updated_units: Dict[int, str]
) -> str:
    notebook = copy.deepcopy(loaded.notebook or {})
    cells = notebook.get("cells") or []
    for unit in loaded.units:
        if unit.index not in updated_units:
            continue
        if unit.index >= len(cells):
            continue
        cell = cells[unit.index]
        original_source = cell.get("source", "")
        new_source = updated_units[unit.index]
        if isinstance(original_source, list):
            cell["source"] = new_source.splitlines(keepends=True)
        else:
            cell["source"] = new_source
    text = json.dumps(notebook, indent=1, ensure_ascii=False)
    if not text.endswith("\n"):
        text += "\n"
    return text


def build_file_changes(
    scan: ScanResult, operations: Sequence[Operation]
) -> List[FileChange]:
    by_path: Dict[str, List[ImpactMatch]] = defaultdict(list)
    for match in scan.matches:
        by_path[match.path].append(match)
    changes: List[FileChange] = []
    loaded_by_path = {lf.path: lf for lf in scan.loaded_files}
    for path, matches in by_path.items():
        loaded = loaded_by_path.get(path)
        if loaded is None:
            continue
        by_unit: Dict[int, List[ImpactMatch]] = defaultdict(list)
        for match in matches:
            if match.auto_fixable and match.replacement is not None:
                by_unit[match.unit_index].append(match)
        if not by_unit:
            changes.append(FileChange(loaded=loaded, matches=matches, diff=""))
            continue
        updated_units: Dict[int, str] = {}
        for unit in loaded.units:
            unit_matches = by_unit.get(unit.index) or []
            if not unit_matches:
                continue
            replacements = [
                (m.start, m.end, m.replacement or "")
                for m in unit_matches
            ]
            updated_units[unit.index] = apply_replacements(unit.text, replacements)
        if loaded.is_notebook:
            updated_raw = _notebook_updated_raw(loaded, updated_units)
            diff = _notebook_diff(loaded, updated_units)
        else:
            updated_raw = updated_units.get(0, loaded.raw)
            diff = _unified_diff(loaded.raw, updated_raw, loaded.rel_path)
        changes.append(
            FileChange(
                loaded=loaded,
                matches=matches,
                updated_raw=updated_raw,
                diff=diff,
            )
        )
    changes.sort(key=lambda c: c.loaded.rel_path)
    return changes


def _atomic_write_text(path: str, text: str, encoding: str) -> None:
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".sql_impact_", dir=directory)
    os.close(fd)
    try:
        with open(tmp, "w", encoding=encoding, newline="") as handle:
            handle.write(text)
        try:
            shutil.copystat(path, tmp)
        except Exception:
            pass
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except Exception:
                pass


def _backup_file(loaded: LoadedFile, backup_root: str) -> str:
    dest = os.path.join(backup_root, loaded.rel_path.replace("/", os.sep))
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    shutil.copy2(loaded.path, dest)
    return dest


def write_restore_script(
    repo_root: str, backup_root: str, files: Sequence[str], output_dir: str
) -> str:
    path = os.path.join(output_dir, "restore_code.py")
    lines = [
        "#!/usr/bin/env python3",
        '"""Restore repository files changed by sql_impact_analyzer.py.',
        "",
        "Run this from any Python environment that can read the repo and backup",
        "paths. It copies each backed-up file back to its original location.",
        '"""',
        "import shutil",
        "from pathlib import Path",
        "",
        "REPO_ROOT = Path({0!r})".format(repo_root),
        "BACKUP_ROOT = Path({0!r})".format(backup_root),
        "FILES = [",
    ]
    for rel in files:
        lines.append("    {0!r},".format(rel))
    lines.extend(
        [
            "]",
            "",
            "for rel in FILES:",
            "    src = BACKUP_ROOT / rel",
            "    dst = REPO_ROOT / rel",
            "    if not src.exists():",
            '        print("missing backup:", src)',
            "        continue",
            "    dst.parent.mkdir(parents=True, exist_ok=True)",
            "    shutil.copy2(src, dst)",
            '    print("restored", dst)',
            'print("Code restore complete.")',
            "",
        ]
    )
    with open(path, "w", encoding="utf-8", newline="") as handle:
        handle.write("\n".join(lines))
    return path


def apply_file_changes(
    changes: Sequence[FileChange],
    repo_root: str,
    output_dir: Optional[str],
    backup_files: bool = True,
) -> Tuple[int, int, List[str], Optional[str], Optional[str]]:
    """Write selected changes. Returns counts, backup root and restore script."""
    backup_root: Optional[str] = None
    backup_base = output_dir
    changed_files = 0
    changed_matches = 0
    errors: List[str] = []
    backed_up: List[str] = []
    for change in changes:
        loaded = change.loaded
        if not change.updated_raw or change.updated_raw == loaded.raw:
            continue
        try:
            current = Path(loaded.path).read_text(encoding=loaded.encoding)
        except Exception:
            try:
                current = Path(loaded.path).read_text(encoding="utf-8")
            except Exception as exc:
                errors.append("{0}: cannot re-read before writing: {1}".format(loaded.rel_path, exc))
                change.error = errors[-1]
                continue
        # Normalize newlines for hash comparison.
        if sha256_text(current.replace("\r\n", "\n")) != sha256_text(
            loaded.raw.replace("\r\n", "\n")
        ):
            errors.append(
                "{0}: file changed after the scan; refusing to overwrite.".format(
                    loaded.rel_path
                )
            )
            change.error = errors[-1]
            continue
        try:
            if backup_files:
                if backup_root is None:
                    # Reports-off means no generated folders inside the source
                    # repo. Keep safety backups outside it, created only on write.
                    if not backup_base:
                        backup_base = tempfile.mkdtemp(prefix="dbx_sql_backup_")
                    parent = os.path.join(backup_base, "code_backup")
                    os.makedirs(parent, exist_ok=True)
                    backup_root = tempfile.mkdtemp(prefix=timestamp_slug() + "_", dir=parent)
                change.backup_path = _backup_file(loaded, backup_root)
                backed_up.append(loaded.rel_path)
            text_to_write = change.updated_raw
            if loaded.is_notebook and loaded.newline == "\r\n":
                text_to_write = text_to_write.replace("\r\n", "\n").replace("\n", "\r\n")
            _atomic_write_text(loaded.path, text_to_write, loaded.encoding)
            change.applied = True
            changed_files += 1
            for match in change.matches:
                if match.auto_fixable and match.replacement is not None:
                    match.applied = True
                    changed_matches += 1
        except Exception as exc:
            errors.append("{0}: write failed: {1}".format(loaded.rel_path, exc))
            change.error = errors[-1]
    restore_script = None
    if backup_root and backed_up:
        restore_script = write_restore_script(
            repo_root, backup_root, sorted(backed_up), backup_base
        )
    return changed_files, changed_matches, errors, backup_root, restore_script


RISK_LEVELS = ("low", "medium", "high")
RISK_RANKS = {"low": 1, "medium": 2, "high": 3}


def risk_meets_threshold(level: Optional[str], threshold: Optional[str]) -> bool:
    """True when `level` is at least `threshold` (low < medium < high)."""
    if not threshold:
        return False
    thr = str(threshold).strip().lower()
    if thr in ("critical", "high"):
        thr = "high"
    if thr not in RISK_RANKS:
        return False
    lvl = str(level or "low").strip().lower()
    return RISK_RANKS.get(lvl, 0) >= RISK_RANKS[thr]


def assess_risk(
    operations: Sequence[Operation],
    metadata: Optional[TableMetadata],
    matches: Sequence[ImpactMatch],
    warnings: Sequence[WarningItem],
    lineage: Dict[str, Any],
) -> Tuple[str, List[str]]:
    reasons: List[str] = []
    level = "low"
    if any(op.kind == "drop_column" for op in operations):
        level = "high"
        reasons.append("Dropping a column is destructive and requires manual query remediation.")
    if any(op.kind == "rename_column" for op in operations):
        if level == "low":
            level = "medium"
        reasons.append("Renaming a column changes the table contract for all readers.")
    if any(op.kind == "rename_table" for op in operations):
        if level == "low":
            level = "medium"
        reasons.append("Renaming a table changes catalog paths and downstream references.")
    if any(op.kind == "add_column" for op in operations) and level == "low":
        reasons.append("Adding a column is additive, but wildcard and positional writers must be reviewed.")
    if metadata is not None and metadata.loaded:
        for op in operations:
            if op.kind in ("drop_column", "rename_column") and op.column:
                if metadata.is_partition_column(op.column):
                    level = "high"
                    reasons.append("Column {0} is a partition column.".format(op.column))
                if metadata.is_clustering_column(op.column):
                    level = "high"
                    reasons.append("Column {0} is a clustering column.".format(op.column))
                if not metadata.is_delta():
                    level = "high"
                    reasons.append("Table is not Delta; in-place schema changes require a rebuild.")
                elif metadata.column_mapping_mode() == "none":
                    level = "high"
                    reasons.append("Column mapping is disabled; in-place rename/drop is not available.")
    high_warning_kinds = {
        "streaming", "partition_column", "clustering_column",
        "non_delta", "no_column_mapping", "column_not_found",
    }
    for warning in warnings:
        if warning.severity == "high" or warning.kind in high_warning_kinds:
            level = "high"
    if any(m.approval_override for m in matches):
        level = "high"
        reasons.append("The complete rename plan includes flagged scope/ownership references; apply=True approves them.")
    if any(m.edit_error for m in matches):
        level = "high"
        reasons.append("Conflicting replacements must be resolved before any edits can be written.")
    if any(not m.auto_fixable and not m.edit_error for m in matches):
        if level == "low":
            level = "medium"
        reasons.append("Some references require manual review.")
    downstream = lineage.get("downstream_tables") or []
    if downstream:
        if level == "low":
            level = "medium"
        reasons.append(
            "{0} downstream table/entity reference(s) found in Unity Catalog lineage.".format(
                len(downstream)
            )
        )
    if not reasons:
        reasons.append("No destructive change or unresolved reference was detected.")
    return level, list(dict.fromkeys(reasons))


# ---------------------------------------------------------------------------
# Migration script generation
# ---------------------------------------------------------------------------


def _write_text_file(path: str, text: str) -> str:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as handle:
        handle.write(text)
    return path


def _comment_sql_block(text: str) -> str:
    return "\n".join(
        "-- " + line if line.strip() else "--" for line in text.splitlines()
    )


def _script_header(title: str, target: TableTarget, operations: Sequence[Operation]) -> str:
    return """-- ============================================================================
-- {title}
-- Generated by sql_impact_analyzer.py v{version} on {when}
-- Target table : {target}
-- Operations   : {ops}
--
-- REVIEW THIS SCRIPT BEFORE RUNNING IT.
-- Run scripts in numeric order. Test on a non-production copy first.
-- ============================================================================
""".format(
        title=title,
        version=__version__,
        when=now_utc(),
        target=target.full_name,
        ops=", ".join(op.describe() for op in operations),
    )


def _qualified_or_comment(parts: Sequence[str]) -> str:
    return sql_name(parts)


def _column_comment_sql(comment: Optional[str]) -> str:
    if not comment:
        return ""
    return " COMMENT {0}".format(sql_string(comment))


def _table_properties_for_rebuild(properties: Dict[str, str]) -> Dict[str, str]:
    skip_prefixes = (
        "delta.columnmapping.",
        "delta.minreader",
        "delta.minwriter",
        "delta.feature.",
        "delta.lastcommit",
        "delta.lastupdate",
        "delta.history.",
        "delta.checkpointpolicy",
    )
    result: Dict[str, str] = {}
    for key, value in (properties or {}).items():
        low = key.lower()
        if low.startswith("_") or any(low.startswith(p) for p in skip_prefixes):
            continue
        result[key] = value
    return result


def _columns_after_ops(
    metadata: Optional[TableMetadata], operations: Sequence[Operation]
) -> Optional[List[Dict[str, Any]]]:
    if metadata is None or not metadata.loaded or not metadata.columns:
        return None
    drops = {op.column.lower() for op in operations if op.kind == "drop_column" and op.column}
    renames = {
        op.column.lower(): unquote_identifier(op.new_column)
        for op in operations
        if op.kind == "rename_column" and op.column and op.new_column
    }
    columns: List[Dict[str, Any]] = []
    existing = set()
    for col in metadata.columns:
        low = col.name.lower()
        if low in drops:
            continue
        target_name = renames.get(low, col.name)
        existing.add(target_name.lower())
        columns.append(
            {
                "name": target_name,
                "source_name": col.name,
                "data_type": col.data_type,
                "comment": col.comment,
                "nullable": col.nullable,
                "is_new": False,
                "is_partition": col.is_partition,
                "is_clustering": metadata.is_clustering_column(col.name),
            }
        )
    for op in operations:
        if op.kind != "add_column" or not op.column:
            continue
        if op.column.lower() in existing:
            continue
        columns.append(
            {
                "name": op.column,
                "source_name": None,
                "data_type": op.data_type or "STRING",
                "comment": op.comment,
                "nullable": op.nullable,
                "is_new": True,
                "is_partition": False,
                "is_clustering": False,
            }
        )
        existing.add(op.column.lower())
    return columns


def _rebuild_create_sql(
    metadata: Optional[TableMetadata],
    columns: Optional[List[Dict[str, Any]]],
    new_parts: Sequence[str],
    operations: Sequence[Operation],
) -> str:
    if columns is None:
        return """-- TODO: table metadata was unavailable. Replace this block with the real schema.
-- CREATE TABLE {new_name} (
--   `column_1` STRING,
--   `column_2` STRING
-- )
-- USING DELTA;
""".format(new_name=sql_name(new_parts))

    lines: List[str] = []
    lines.append("CREATE TABLE {0} (".format(sql_name(new_parts)))
    column_lines: List[str] = []
    for col in columns:
        null_sql = " NOT NULL" if col.get("nullable") is False else ""
        column_lines.append(
            "  {name} {dtype}{null}{comment}".format(
                name=quote_identifier(col["name"]),
                dtype=col["data_type"] or "STRING",
                null=null_sql,
                comment=_column_comment_sql(col.get("comment")),
            )
        )
    lines.append(",\n".join(column_lines))
    lines.append(")")
    provider = (metadata.provider if metadata else None) or "delta"
    if provider.lower() not in ("delta", "parquet", "orc", "json", "csv", "avro"):
        provider = "delta"
    lines.append("USING {0}".format(provider.upper()))
    partition_cols = [
        c["name"] for c in columns if c.get("is_partition")
    ]
    if partition_cols:
        lines.append(
            "PARTITIONED BY ({0})".format(
                ", ".join(quote_identifier(c) for c in partition_cols)
            )
        )
    cluster_cols = [
        c["name"] for c in columns if c.get("is_clustering")
    ]
    if cluster_cols:
        lines.append(
            "CLUSTER BY ({0})".format(
                ", ".join(quote_identifier(c) for c in cluster_cols)
            )
        )
    if metadata and metadata.comment:
        lines.append("COMMENT {0}".format(sql_string(metadata.comment)))
    props = _table_properties_for_rebuild(metadata.properties if metadata else {})
    if props:
        prop_lines = [
            "{0} = {1}".format(sql_string(k), sql_string(v))
            for k, v in sorted(props.items())
        ]
        lines.append("TBLPROPERTIES (\n  " + ",\n  ".join(prop_lines) + "\n)")
    return "\n".join(lines) + ";\n"


def _rebuild_insert_sql(
    columns: Optional[List[Dict[str, Any]]],
    current_parts: Sequence[str],
    new_parts: Sequence[str],
) -> str:
    if columns is None:
        return """-- TODO: metadata unavailable. Verify column order before running.
-- INSERT INTO {new_name}
-- SELECT * FROM {current_name};
""".format(new_name=sql_name(new_parts), current_name=sql_name(current_parts))
    select_exprs: List[str] = []
    target_cols: List[str] = []
    for col in columns:
        target_cols.append(quote_identifier(col["name"]))
        if col.get("is_new"):
            select_exprs.append("CAST(NULL AS {0})".format(col["data_type"] or "STRING"))
        else:
            select_exprs.append(quote_identifier(col["source_name"]))
    warning = ""
    if any(col.get("is_new") and col.get("nullable") is False for col in columns):
        warning = (
            "-- WARNING: one or more new columns are NOT NULL. The INSERT below supplies\n"
            "-- NULL for new columns; backfill or provide defaults before running it.\n"
        )
    return warning + (
        "INSERT INTO {new_name} ({target_cols})\n"
        "SELECT {select_exprs}\n"
        "FROM {current_name};\n"
    ).format(
        new_name=sql_name(new_parts),
        target_cols=", ".join(target_cols),
        select_exprs=", ".join(select_exprs),
        current_name=sql_name(current_parts),
    )


def _grants_sql(
    metadata: Optional[TableMetadata], final_parts: Sequence[str]
) -> str:
    lines: List[str] = [
        "-- Re-apply grants after a rebuild (rename preserves grants; rebuild does not).",
        "SHOW GRANTS ON TABLE {0};".format(sql_name(final_parts)),
        "",
    ]
    seen = set()
    if metadata and metadata.owner:
        lines.append(
            "ALTER TABLE {0} OWNER TO {1};".format(
                sql_name(final_parts), quote_identifier(metadata.owner)
            )
        )
        seen.add(("OWNER", metadata.owner.lower()))
    if metadata and metadata.grants:
        for grant in metadata.grants:
            action = str(grant.get("action", "")).strip()
            principal = str(grant.get("principal", "")).strip()
            if not action or not principal:
                continue
            if action.upper() in ("OWNER", "OWNERSHIP"):
                key = ("OWNER", principal.lower())
                if key in seen:
                    continue
                seen.add(key)
                lines.append(
                    "ALTER TABLE {0} OWNER TO {1};".format(
                        sql_name(final_parts), quote_identifier(principal)
                    )
                )
                continue
            key = (action.upper(), principal.lower())
            if key in seen:
                continue
            seen.add(key)
            lines.append(
                "GRANT {0} ON TABLE {1} TO {2};".format(
                    action, sql_name(final_parts), quote_identifier(principal)
                )
            )
    else:
        lines.append("-- No grants were captured. Add GRANT statements here if the table is recreated.")
    return "\n".join(lines) + "\n"


def _column_ops_sql(
    operations: Sequence[Operation],
    current_parts: Sequence[str],
    metadata: Optional[TableMetadata],
) -> Tuple[List[str], List[str]]:
    """Return (runnable lines, warnings). Statements are generated conservatively."""
    lines: List[str] = []
    warnings: List[str] = []
    mapping = metadata.column_mapping_mode() if metadata and metadata.loaded else "unknown"
    is_delta = metadata.is_delta() if metadata and metadata.loaded else None
    for op in operations:
        if op.kind == "add_column":
            col = op.column or ""
            exists = metadata.column(col) if metadata and metadata.loaded else None
            if exists is not None:
                warnings.append("Column {0} already exists; ADD COLUMNS will fail.".format(col))
                lines.append(
                    "-- SKIPPED: column {0} already exists.".format(col)
                )
                continue
            lines.append(
                "ALTER TABLE {0} ADD COLUMNS ({1} {2}{3});".format(
                    sql_name(current_parts),
                    quote_identifier(col),
                    op.data_type or "STRING",
                    _column_comment_sql(op.comment),
                )
            )
            if op.default is not None:
                warnings.append(
                    "DEFAULT was not emitted: Delta ADD COLUMNS does not support a DEFAULT clause. Backfill separately."
                )
            if op.nullable is False:
                warnings.append(
                    "nullable=False was requested, but existing rows cannot satisfy it "
                    "immediately. Add the column as nullable, backfill, then run "
                    "ALTER TABLE ... ALTER COLUMN ... SET NOT NULL."
                )
            lines.append("")
            continue
        if op.kind not in ("rename_column", "drop_column") or not op.column:
            continue
        col = op.column
        critical = False
        if metadata and metadata.loaded:
            if metadata.is_partition_column(col):
                critical = True
                warnings.append(
                    "Column {0} is a partition column; in-place {1} is not supported. Use the rebuild script.".format(
                        col, op.kind
                    )
                )
            if metadata.is_clustering_column(col):
                critical = True
                warnings.append(
                    "Column {0} is a clustering column; update clustering and rebuild.".format(col)
                )
        supports_mapping = mapping in ("name", "id")
        if metadata and metadata.loaded and (not is_delta or not supports_mapping):
            critical = True
            warnings.append(
                "Column mapping is {0}; in-place {1} is not available. Use 03_rebuild_table.sql.".format(
                    mapping, op.kind
                )
            )
        if critical:
            lines.append("-- SKIPPED in-place operation: {0}".format(op.describe()))
            if op.kind == "rename_column":
                lines.append(
                    "-- ALTER TABLE {0} RENAME COLUMN {1} TO {2};".format(
                        sql_name(current_parts),
                        quote_identifier(col),
                        quote_identifier(op.new_column or ""),
                    )
                )
            else:
                lines.append(
                    "-- ALTER TABLE {0} DROP COLUMN {1};".format(
                        sql_name(current_parts), quote_identifier(col)
                    )
                )
            lines.append("-- Use 03_rebuild_table.sql for this operation.")
            lines.append("")
            continue
        if op.kind == "rename_column":
            lines.append(
                "ALTER TABLE {0} RENAME COLUMN {1} TO {2};".format(
                    sql_name(current_parts),
                    quote_identifier(col),
                    quote_identifier(op.new_column or ""),
                )
            )
        else:
            lines.append(
                "ALTER TABLE {0} DROP COLUMN {1};".format(
                    sql_name(current_parts), quote_identifier(col)
                )
            )
            lines.append(
                "-- Optional: physically purge dropped-column data after validation:"
            )
            lines.append(
                "-- REORG TABLE {0} APPLY (PURGE);".format(sql_name(current_parts))
            )
        lines.append("")
    return lines, warnings


def build_migration_scripts(
    target: TableTarget,
    operations: Sequence[Operation],
    metadata: Optional[TableMetadata],
    output_dir: str,
    lineage: Optional[Dict[str, Any]] = None,
) -> Dict[str, str]:
    """Generate preflight/backup/alter/rebuild/validate/rollback scripts."""
    os.makedirs(output_dir, exist_ok=True)
    ts = timestamp_slug()
    original_parts = list(target.parts)
    rename_table_op = next((op for op in operations if op.kind == "rename_table"), None)
    new_table_parts = (
        split_qualified_name(rename_table_op.new_name)
        if rename_table_op and rename_table_op.new_name
        else None
    )
    current_parts = list(new_table_parts or original_parts)
    base = original_parts[-1]
    backup_parts = original_parts[:-1] + ["{0}__backup_{1}".format(base, ts)]
    rebuild_new_parts = current_parts[:-1] + [
        "{0}__new_{1}".format(current_parts[-1], ts)
    ]
    rebuild_old_parts = current_parts[:-1] + [
        "{0}__old_{1}".format(current_parts[-1], ts)
    ]
    column_ops = [
        op for op in operations if op.kind in ("add_column", "drop_column", "rename_column")
    ]
    columns_after = _columns_after_ops(metadata, operations)
    scripts: Dict[str, str] = {}
    notes: List[str] = []

    # 00 preflight ---------------------------------------------------------
    preflight = [_script_header("00 PREFLIGHT - inspect the live table", target, operations)]
    preflight.append(
        "-- Run these statements in a SQL warehouse or notebook. Save the output.\n"
    )
    preflight.append("DESCRIBE DETAIL {0};".format(sql_name(original_parts)))
    preflight.append("DESCRIBE TABLE EXTENDED {0};".format(sql_name(original_parts)))
    preflight.append("DESCRIBE HISTORY {0} LIMIT 10;".format(sql_name(original_parts)))
    preflight.append("SHOW TBLPROPERTIES {0};".format(sql_name(original_parts)))
    preflight.append("SHOW GRANTS ON TABLE {0};".format(sql_name(original_parts)))
    preflight.append(
        "SELECT COUNT(*) AS row_count FROM {0};".format(sql_name(original_parts))
    )
    if metadata and metadata.current_version is not None:
        preflight.append(
            "-- Current Delta version: {0} (used by rollback).".format(
                metadata.current_version
            )
        )
    if metadata and metadata.loaded:
        preflight.append(
            "-- Current column mapping mode: {0}".format(metadata.column_mapping_mode())
        )
    else:
        preflight.append(
            "-- Table metadata was not loaded by the analyzer; verify the schema manually."
        )
    preflight.append(
        "-- Also review the Unity Catalog lineage / query history section in impact_report.md."
    )
    scripts["00_preflight.sql"] = _write_text_file(
        os.path.join(output_dir, "00_preflight.sql"), "\n".join(preflight) + "\n"
    )

    # 01 backup ------------------------------------------------------------
    backup = [_script_header("01 BACKUP - create a restore point", target, operations)]
    backup.append(
        "-- Run this FIRST, before any ALTER/RENAME. Keep the backup table until\n"
        "-- validation and downstream deployment are complete.\n"
    )
    if metadata is not None and metadata.exists is False:
        backup.append(
            "-- WARNING: table {0} was not found by the analyzer. Confirm the name.\n".format(
                target.full_name
            )
        )
    if metadata and metadata.loaded and (metadata.table_type or "").upper() == "VIEW":
        backup.append(
            "CREATE TABLE {0} AS SELECT * FROM {1};".format(
                sql_name(backup_parts), sql_name(original_parts)
            )
        )
        backup.append(
            "-- The target is a view; CTAS is the only backup option. Pause writers first."
        )
    elif metadata and metadata.loaded and not metadata.is_delta():
        backup.append(
            "-- Non-Delta table: CTAS backup. Pause writes while this runs.\n"
            "CREATE TABLE {0} AS SELECT * FROM {1};".format(
                sql_name(backup_parts), sql_name(original_parts)
            )
        )
    else:
        backup.append(
            "CREATE TABLE {0} DEEP CLONE {1};".format(
                sql_name(backup_parts), sql_name(original_parts)
            )
        )
        backup.append(
            "-- DEEP CLONE copies data and Delta metadata. It does not copy owner/grants.\n"
            "-- If DEEP CLONE is unavailable, use this CTAS fallback (pause writes first):\n"
            "-- CREATE TABLE {0} AS SELECT * FROM {1};".format(
                sql_name(backup_parts), sql_name(original_parts)
            )
        )
    backup.append("")
    backup.append(
        "SELECT 'source' AS table_name, COUNT(*) AS row_count FROM {0}\n"
        "UNION ALL\n"
        "SELECT 'backup' AS table_name, COUNT(*) AS row_count FROM {1};".format(
            sql_name(original_parts), sql_name(backup_parts)
        )
    )
    backup.append(
        "\n-- Expected: row counts match. If they do not, STOP and investigate."
    )
    scripts["01_backup.sql"] = _write_text_file(
        os.path.join(output_dir, "01_backup.sql"), "\n".join(backup) + "\n"
    )

    # 02 in-place alter ----------------------------------------------------
    alter = [_script_header("02 IN-PLACE ALTER - preferred when supported", target, operations)]
    if rename_table_op:
        alter.append(
            "-- Table rename first. Grants and owner follow the table.\n"
            "ALTER TABLE {0} RENAME TO {1};\n".format(
                sql_name(original_parts), sql_name(new_table_parts or original_parts)
            )
        )
        alter.append(
            "-- Update jobs, dashboards, grants and SQL that reference the old name.\n"
        )
    if column_ops:
        col_lines, col_warnings = _column_ops_sql(column_ops, current_parts, metadata)
        if col_warnings:
            alter.append("-- WARNINGS:")
            for warning in col_warnings:
                alter.append("--   * {0}".format(warning))
            alter.append("")
        needs_mapping = any(
            op.kind in ("rename_column", "drop_column") for op in column_ops
        )
        if needs_mapping:
            alter.append(
                "-- Column mapping check for rename/drop (name or id is required):\n"
                "SHOW TBLPROPERTIES {0} ('delta.columnMapping.mode');\n".format(
                    sql_name(current_parts)
                )
            )
        alter.extend(col_lines)
        if needs_mapping:
            alter.append(
                "-- If the SHOW TBLPROPERTIES result is none or missing, use 03_rebuild_table.sql.\n"
                "-- Do not run both the in-place and rebuild paths."
            )
    else:
        alter.append("-- No column-level ALTER statements are required for this operation.")
    scripts["02_alter_inplace.sql"] = _write_text_file(
        os.path.join(output_dir, "02_alter_inplace.sql"), "\n".join(alter) + "\n"
    )

    # 03 rebuild -----------------------------------------------------------
    rebuild_needed = any(op.kind in ("rename_column", "drop_column") for op in column_ops)
    if rebuild_needed:
        rebuild = [_script_header(
            "03 REBUILD TABLE - fallback for no column mapping / partition columns",
            target,
            operations,
        )]
        rebuild.append(
            "-- USE ONLY IF 02_alter_inplace.sql CANNOT RUN (column mapping disabled,\n"
            "-- partition/clustering column, or non-Delta table).\n"
            "-- This path creates a new table, copies data, then swaps names.\n"
            "-- STOP all writers/streams before the swap. Brief downtime is unavoidable.\n"
        )
        if rename_table_op:
            rebuild.append(
                "-- If you skipped 02_alter_inplace.sql, uncomment and run this rename\n"
                "-- first so the current name matches the statements below. If you already\n"
                "-- ran 02, leave it commented out:\n"
                "-- ALTER TABLE {0} RENAME TO {1};\n".format(
                    sql_name(original_parts), sql_name(current_parts)
                )
            )
        rebuild.append(
            "-- Prerequisite: 01_backup.sql has completed and row counts match.\n"
        )
        if metadata and metadata.loaded and (metadata.table_type or "").upper() == "EXTERNAL":
            rebuild.append(
                "-- WARNING: the source is an EXTERNAL table. CREATE TABLE below makes a\n"
                "-- managed table at a new location. Add LOCATION '<path>' if the new table\n"
                "-- must use the original storage, and confirm ownership/permissions.\n"
            )
        if metadata and metadata.loaded:
            rebuild.append(
                "-- NOTE: generated columns, check constraints, row filters, masking\n"
                "-- policies and Delta features may need to be recreated manually.\n"
            )
        rebuild.append(
            _rebuild_create_sql(metadata, columns_after, rebuild_new_parts, operations)
        )
        rebuild.append(
            _rebuild_insert_sql(columns_after, current_parts, rebuild_new_parts)
        )
        missing_schema = columns_after is None
        if missing_schema:
            rebuild.append(
                "-- WARNING: table schema was unavailable. The count and swap statements\n"
                "-- below are commented out. Replace the TODO schema above, uncomment them,\n"
                "-- and review the script before running it.\n"
            )
        count_sql = (
            "SELECT\n"
            "  (SELECT COUNT(*) FROM {current}) AS current_rows,\n"
            "  (SELECT COUNT(*) FROM {new}) AS rebuilt_rows;".format(
                current=sql_name(current_parts), new=sql_name(rebuild_new_parts)
            )
        )
        rebuild.append(_comment_sql_block(count_sql) if missing_schema else count_sql)
        rebuild.append(
            "-- Expected: row counts match. Inspect sample rows before the swap.\n"
        )
        swap_sql = (
            "ALTER TABLE {0} RENAME TO {1};\n"
            "ALTER TABLE {2} RENAME TO {3};".format(
                sql_name(current_parts),
                sql_name(rebuild_old_parts),
                sql_name(rebuild_new_parts),
                sql_name(current_parts),
            )
        )
        rebuild.append(_comment_sql_block(swap_sql) if missing_schema else swap_sql)
        rebuild.append(
            "\n-- Re-apply grants/owner after the swap (see 06_grants.sql).\n"
            "-- Keep the __old table until validation passes; then drop it manually."
        )
        rebuild.append(
            "\n-- If validation fails before the swap, drop the rebuilt table:\n"
            "-- DROP TABLE IF EXISTS {0};".format(sql_name(rebuild_new_parts))
        )
        scripts["03_rebuild_table.sql"] = _write_text_file(
            os.path.join(output_dir, "03_rebuild_table.sql"), "\n".join(rebuild) + "\n"
        )
    else:
        notes.append("No rebuild script needed: no column rename/drop operations.")

    # 04 validate ----------------------------------------------------------
    validate = [_script_header("04 VALIDATE - compare live table to backup", target, operations)]
    validate.append(
        "-- Run after 02 or 03, before switching traffic back on.\n"
        "SELECT 'current' AS table_name, COUNT(*) AS row_count FROM {0}\n"
        "UNION ALL\n"
        "SELECT 'backup' AS table_name, COUNT(*) AS row_count FROM {1};\n".format(
            sql_name(current_parts), sql_name(backup_parts)
        )
    )
    validate.append("DESCRIBE TABLE {0};".format(sql_name(current_parts)))
    validate.append("SELECT * FROM {0} LIMIT 5;".format(sql_name(current_parts)))
    for op in column_ops:
        if op.kind == "rename_column" and op.column and op.new_column:
            validate.append(
                "SELECT\n"
                "  (SELECT COUNT(*) FROM {current} WHERE {new_col} IS NOT NULL) AS new_non_null,\n"
                "  (SELECT COUNT(*) FROM {backup} WHERE {old_col} IS NOT NULL) AS backup_non_null;".format(
                    current=sql_name(current_parts),
                    backup=sql_name(backup_parts),
                    new_col=quote_identifier(op.new_column),
                    old_col=quote_identifier(op.column),
                )
            )
        elif op.kind == "add_column" and op.column:
            validate.append(
                "SELECT COUNT(*) AS rows, COUNT({0}) AS non_null_new_column FROM {1};".format(
                    quote_identifier(op.column), sql_name(current_parts)
                )
            )
        elif op.kind == "drop_column" and op.column:
            validate.append(
                "-- Dropped column {0}: the schema check below must not list it.\n"
                "SELECT * FROM {1} LIMIT 0;".format(
                    op.column, sql_name(current_parts)
                )
            )
    validate.append(
        "\n-- Also run the repository's own tests and a representative downstream query."
    )
    scripts["04_validate.sql"] = _write_text_file(
        os.path.join(output_dir, "04_validate.sql"), "\n".join(validate) + "\n"
    )

    # 05 rollback ----------------------------------------------------------
    rollback = [_script_header("05 ROLLBACK - restore the previous table state", target, operations)]
    rollback.append(
        "-- Pick ONE rollback path. Delta time travel restores data + schema; DEEP CLONE\n"
        "-- restores a full snapshot. Test the chosen path on a copy first.\n"
    )
    if metadata and metadata.current_version is not None:
        rollback.append(
            "-- Option A: Delta time travel to the pre-change version ({0}).\n"
            "RESTORE TABLE {1} TO VERSION AS OF {0};\n".format(
                metadata.current_version, sql_name(current_parts)
            )
        )
    else:
        rollback.append(
            "-- Option A: Delta time travel. Replace <VERSION> with the version captured in\n"
            "-- 00_preflight.sql (DESCRIBE HISTORY), or use Option B.\n"
            "-- RESTORE TABLE {0} TO VERSION AS OF <VERSION>;\n".format(
                sql_name(current_parts)
            )
        )
    if metadata is not None and metadata.loaded and not metadata.is_delta():
        rollback.append(
            "-- Option B: CTAS restore (types may need review).\n"
            "CREATE OR REPLACE TABLE {0} AS SELECT * FROM {1};\n".format(
                sql_name(current_parts), sql_name(backup_parts)
            )
        )
    else:
        rollback.append(
            "-- Option B: full snapshot from the backup.\n"
            "CREATE OR REPLACE TABLE {0} DEEP CLONE {1};\n".format(
                sql_name(current_parts), sql_name(backup_parts)
            )
        )
        rollback.append(
            "-- If DEEP CLONE is unavailable, use this CTAS fallback instead:\n"
            "-- CREATE OR REPLACE TABLE {0} AS SELECT * FROM {1};\n".format(
                sql_name(current_parts), sql_name(backup_parts)
            )
        )
    if rename_table_op:
        rollback.append(
            "-- The table rename is separate from data restore. After restoring, rename back:\n"
            "ALTER TABLE {0} RENAME TO {1};\n".format(
                sql_name(current_parts), sql_name(original_parts)
            )
        )
    rollback.append(
        "-- Restore repository code with:\n"
        "--   python {0}\n".format(
            os.path.join(output_dir, "restore_code.py")
        )
    )
    scripts["05_rollback.sql"] = _write_text_file(
        os.path.join(output_dir, "05_rollback.sql"), "\n".join(rollback) + "\n"
    )

    # 06 grants ------------------------------------------------------------
    scripts["06_grants.sql"] = _write_text_file(
        os.path.join(output_dir, "06_grants.sql"),
        _grants_sql(metadata, current_parts),
    )

    # lineage queries ------------------------------------------------------
    if lineage is not None:
        lineage_text = [
            "-- Run these if you need to refresh lineage / query history manually.\n"
            "-- Requires access to system.access and system.query system tables.\n"
        ]
        available_queries = set((lineage.get("queries") or {}).keys())
        lookback = int(lineage.get("lookback_days", 30) or 30)
        max_depth = int(lineage.get("max_depth", 3) or 3)
        for key, query in lineage_queries_for_script(
            target, lookback_days=lookback, max_depth=max_depth
        ).items():
            if key == "recent_queries" and key not in available_queries:
                continue
            lineage_text.append("-- ---- {0} ----\n{1}\n".format(key, query))
        scripts["lineage_queries.sql"] = _write_text_file(
            os.path.join(output_dir, "lineage_queries.sql"),
            "\n".join(lineage_text),
        )

    # migration README -----------------------------------------------------
    readme = [
        "SQL IMPACT MIGRATION RUNBOOK",
        "===========================",
        "",
        "Target table : {0}".format(target.full_name),
        "Operations   : {0}".format(", ".join(op.describe() for op in operations)),
        "Generated    : {0}".format(now_utc()),
        "Output dir   : {0}".format(output_dir),
        "",
        "RUN ORDER",
        "---------",
        "0. Review impact_report.md, impact_analysis.csv and every diff.",
        "1. 00_preflight.sql  - inspect schema, properties, grants, row count.",
        "2. 01_backup.sql     - create and verify the backup. Do not skip.",
        "3. 02_alter_inplace.sql - preferred path. If it is not supported, use 03.",
        "4. 03_rebuild_table.sql - fallback only; stops writes and swaps table names.",
        "5. 04_validate.sql   - row counts, schema, sample data, downstream tests.",
        "6. 06_grants.sql     - re-apply owner/grants after a rebuild.",
        "7. Deploy updated code, then re-run jobs/streams.",
        "",
        "ROLLBACK",
        "--------",
        "05_rollback.sql restores the table. restore_code.py restores repository files.",
        "",
        "IMPORTANT",
        "---------",
        "* These scripts cannot reconstruct generated columns, check constraints,",
        "  masking policies, row filters, or owner/grants unless captured above.",
        "* A rebuild is not atomic; stop writers and streams before the name swap.",
        "* Dropping a column does not immediately delete data files. Use REORG/PURGE",
        "  only after validation, and only if compliance requires physical removal.",
        "* Column mapping and streaming have interaction rules; see Databricks docs.",
    ]
    if notes:
        readme.extend(["", "NOTES"] + ["* " + n for n in notes])
    scripts["README_MIGRATION.txt"] = _write_text_file(
        os.path.join(output_dir, "README_MIGRATION.txt"), "\n".join(readme) + "\n"
    )
    return scripts


# ---------------------------------------------------------------------------
# Report rendering
# ---------------------------------------------------------------------------


def _md_cell(value: Any) -> str:
    text = "" if value is None else str(value)
    return text.replace("|", "\\|").replace("\r", "").replace("\n", "<br>")


def _truncate_lines(text: str, limit: int = 200) -> str:
    lines = text.splitlines()
    if len(lines) <= limit:
        return text
    return "\n".join(lines[:limit]) + "\n... ({0} more lines; diff truncated)".format(
        len(lines) - limit
    )


def _render_lineage_markdown(report: ImpactReport) -> List[str]:
    lineage = report.lineage or {}
    lines: List[str] = []
    if not lineage or lineage.get("skipped"):
        return lines
    lines.append("## Unity Catalog lineage / runtime impact")
    lines.append("")
    if lineage.get("available"):
        lines.append(
            "Lookback window: {0} days. Source: `system.access.table_lineage` and `system.access.column_lineage`.".format(
                lineage.get("lookback_days", 30)
            )
        )
    else:
        lines.append(
            "Lineage was not available (system tables disabled, no Spark session, or missing permissions). "
            + ("Use `lineage_queries.sql` in the output folder as an admin." if report.reports_needed
               else "Enable reports_needed to generate manual lineage queries if needed.")
        )
    lines.append("")

    def table_rows(title: str, key: str) -> None:
        rows = lineage.get(key) or []
        if not rows:
            return
        lines.append("### {0} ({1})".format(title, len(rows)))
        lines.append("")
        lines.append("| Table | Type | Entity | Entity ID | Last seen |")
        lines.append("| --- | --- | --- | --- | --- |")
        for row in rows[:100]:
            name = (
                row.get("target_table_full_name")
                or row.get("source_table_full_name")
                or ".".join(
                    str(row.get(k) or "")
                    for k in (
                        "target_table_catalog",
                        "target_table_schema",
                        "target_table_name",
                    )
                    if row.get(k)
                )
                or row.get("target_table_name")
                or row.get("source_table_name")
                or ""
            )
            table_type = (
                row.get("target_table_type")
                or row.get("source_table_type")
                or ""
            )
            lines.append(
                "| {0} | {1} | {2} | {3} | {4} |".format(
                    _md_cell(name),
                    _md_cell(table_type),
                    _md_cell(row.get("entity_type")),
                    _md_cell(row.get("entity_id")),
                    _md_cell(row.get("last_seen")),
                )
            )
        lines.append("")

    table_rows("Downstream readers", "downstream_tables")
    table_rows("Upstream writers", "upstream_tables")
    columns = lineage.get("downstream_columns") or []
    if columns:
        lines.append("### Downstream column lineage ({0})".format(len(columns)))
        lines.append("")
        lines.append("| Table | Column | Entity | Last seen |")
        lines.append("| --- | --- | --- | --- |")
        for row in columns[:100]:
            lines.append(
                "| {0} | {1} | {2} | {3} |".format(
                    _md_cell(row.get("target_table_full_name")),
                    _md_cell(row.get("target_column_name")),
                    _md_cell(row.get("entity_type")),
                    _md_cell(row.get("last_seen")),
                )
            )
        lines.append("")
    queries = lineage.get("recent_queries") or []
    if queries:
        lines.append("### Recent queries mentioning the table ({0})".format(len(queries)))
        lines.append("")
        for query in queries[:20]:
            lines.append(
                "- `{0}` by {1}: `{2}`".format(
                    _md_cell(query.get("start_time")),
                    _md_cell(query.get("executed_by")),
                    _md_cell(str(query.get("statement_text", ""))[:300]),
                )
            )
        lines.append("")
    errors = lineage.get("errors") or []
    if errors:
        lines.append("Lineage warnings:")
        for error in errors:
            lines.append("- {0}".format(error))
        lines.append("")
    return lines


def report_to_markdown(report: ImpactReport) -> str:
    summary = report.summary()
    lines: List[str] = []
    lines.append("# SQL Impact Analysis: `{0}`".format(report.table))
    lines.append("")
    if report.applied:
        lines.append(
            "**{0}: {1} file(s) and {2} reference(s) were updated.**".format(
                "PARTIAL UPDATE" if report.errors or summary["pending_auto_matches"] else "SUCCESS",
                report.applied_files, report.applied_matches,
            )
        )
        if summary["manual_review"]:
            lines.append(
                "**{0} reference(s) still need manual review.**".format(
                    summary["manual_review"]
                )
            )
    elif report.apply and report.errors:
        lines.append("**No files were updated because the plan or write failed.** See errors below.")
    elif report.apply and report.matches:
        lines.append(
            "**No files were updated.** {0} reference(s) require manual review; see the reasons below.".format(
                summary["manual_review"]
            )
        )
    elif report.apply:
        lines.append("**No references matched; no source changes were needed.**")
    else:
        lines.append(
            "**Dry run: no files were modified.** Review the proposed changes, then re-run with `apply=True`."
        )
    if report.is_reviewed_rename:
        lines.append("`apply=True` approves every rename in this preview, including flagged scope/ownership proposals.")
    lines.append("")
    if report.review_summary():
        lines.extend(["### Why references are blocked", "",
                      "| Reason | References | Action |", "| --- | --- | --- |"])
        for item in report.review_summary():
            lines.append("| {0} | {1} | {2} |".format(
                _md_cell(item["reason"]), item["count"], _md_cell(item["action"])
            ))
        lines.append("")
    if not report.reports_needed:
        lines.append("Reports are disabled: no report or migration-script files were generated.")
        lines.append("")
    lines.append(
        "Generated: `{0}` | Repo: `{1}` | Risk: **{2}**".format(
            report.generated_at, report.repo_path, report.risk_level.upper()
        )
    )
    lines.append("")
    lines.append("## Summary")
    lines.append("")
    lines.append("| Metric | Value |")
    lines.append("| --- | --- |")
    for key in (
        "files_scanned",
        "files_impacted",
        "references",
        "table_references",
        "column_references",
        "auto_fixable",
        "manual_review",
        "warnings",
    ):
        if report.is_reviewed_rename and key == "manual_review":
            continue
        lines.append("| {0} | {1} |".format(key.replace("_", " ").title(), summary.get(key, 0)))
    lines.append("| Operations | {0} |".format(_md_cell(", ".join(op.describe() for op in report.operations))))
    lines.append("")
    if report.risk_reasons:
        lines.append("Risk reasons:")
        for reason in report.risk_reasons:
            lines.append("- {0}".format(reason))
        lines.append("")

    if report.metadata is not None:
        meta = report.metadata
        lines.append("## Table metadata")
        lines.append("")
        lines.append(
            "| Property | Value |\n| --- | --- |\n"
            "| Exists | {0} |\n| Type | {1} |\n| Provider | {2} |\n"
            "| Column mapping | {3} |\n| Current version | {4} |\n"
            "| Partition columns | {5} |\n| Clustering columns | {6} |\n"
            "| Location | {7} |\n| Owner | {8} |".format(
                _md_cell(meta.exists),
                _md_cell(meta.table_type),
                _md_cell(meta.provider),
                _md_cell(meta.column_mapping_mode()),
                _md_cell(meta.current_version),
                _md_cell(", ".join(meta.partition_columns)),
                _md_cell(", ".join(meta.clustering_columns)),
                _md_cell(meta.location),
                _md_cell(meta.owner),
            )
        )
        if meta.columns:
            lines.append("")
            lines.append("Columns: " + ", ".join(
                "`{0}` {1}".format(c.name, c.data_type) for c in meta.columns[:80]
            ))
        if meta.error:
            lines.append("")
            lines.append("Metadata note: {0}".format(meta.error))
        lines.append("")

    lines.append("## Line-level impact analysis")
    lines.append("")
    lines.append(
        "`before` is the original source; `after` includes ALL selected edits on that line. "
        "The same preview is retained after apply. "
        "`line_number` is the original file line (cell-local for .ipynb; see `cell`)."
    )
    lines.append("")
    if not report.matches:
        lines.append("No code references matched the requested operation.")
    else:
        fields = ("file_path", "file_name", "before", "after", "line_number", "cell", "status")
        lines.append("| " + " | ".join(fields) + " |")
        lines.append("| " + " | ".join("---" for _ in fields) + " |")
        rows = report.impact_rows()
        for row in rows[:1000]:
            lines.append("| " + " | ".join(_md_cell(row[f]) for f in fields) + " |")
        if len(rows) > 1000:
            lines.append("\n{0} more lines in `impact_analysis.csv`.".format(len(rows) - 1000))
        manual = [m for m in report.matches if not m.auto_fixable and not m.edit_error]
        if manual:
            lines.extend(["", "### References requiring review", ""])
            for match in manual[:500]:
                lines.append("- `{0}`: {1}".format(match.location, match.note))
    lines.append("")

    if report.warnings:
        lines.append("## Warnings")
        lines.append("")
        lines.append("| Severity | Location | Kind | Message |")
        lines.append("| --- | --- | --- | --- |")
        for warning in report.warnings[:500]:
            lines.append(
                "| {0} | `{1}` | {2} | {3} |".format(
                    _md_cell(warning.severity.upper()),
                    _md_cell(warning.location),
                    _md_cell(warning.kind),
                    _md_cell(warning.message),
                )
            )
        lines.append("")

    if report.file_changes:
        lines.append("## Preview: how the code will look after")
        lines.append("")
        lines.append("Full diff: `code_changes.diff`." if report.reports_needed else "In-memory diff preview (no diff file generated).")
        lines.append("")
        for change in report.file_changes:
            if not change.diff:
                continue
            lines.append("### `{0}`".format(change.loaded.rel_path))
            lines.append("")
            lines.append("```diff")
            lines.append(_truncate_lines(change.diff))
            lines.append("```")
            lines.append("")

    lineage_lines = _render_lineage_markdown(report)
    if lineage_lines:
        lines.extend(lineage_lines)

    lines.append("## Generated scripts")
    lines.append("")
    if report.reports_needed:
        lines.append("Review the runbook before executing scripts; rollback is not part of forward migration.")
    else:
        lines.append("Disabled. Set `reports_needed=True` to generate reports and SQL scripts.")
    lines.append("")
    for name, path in report.scripts.items():
        lines.append("- `{0}` — `{1}`".format(name, path))
    lines.append("")
    lines.append("## Code rollback")
    lines.append("")
    if report.restore_script:
        lines.append(
            "Run `python {0}` to restore every changed file from `code_backup/`.".format(
                report.restore_script
            )
        )
    else:
        lines.append("No files were written, so no code rollback is needed.")
    lines.append("")
    lines.append("## Notes")
    lines.append("")
    lines.append(
        "- Automatic edits are limited to table/column renames. Add-column changes are additive; "
        "drop-column code changes are intentionally manual because query semantics cannot be inferred safely."
    )
    lines.append(
        "- The rebuild script does not reconstruct generated columns, constraints, row filters, "
        "masking policies, or grants unless captured in `06_grants.sql`."
    )
    lines.append(
        "- Stop writers/streams before a table swap. Validate row counts and downstream jobs before cleanup."
    )
    if report.errors:
        lines.append("")
        lines.append("## Errors")
        for error in report.errors:
            lines.append("- {0}".format(error))
    return "\n".join(lines) + "\n"


def _dot_escape(value: Any) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"')


def render_dependency_dot(report: ImpactReport) -> str:
    """Render a Graphviz DOT dependency graph from the report.

    Nodes: the target table, impacted files, and Unity Catalog lineage tables.
    Edges: files -> target, target -> downstream, upstream -> target.
    """
    target = report.table
    root_id = "table:" + target.lower()
    nodes: Dict[str, Dict[str, Any]] = {}
    edges: set = set()

    def add_node(node_id: str, kind: str, label: str, color: str = "#f1f3f4") -> None:
        if node_id not in nodes:
            nodes[node_id] = {"kind": kind, "label": label, "color": color}

    def add_edge(src: str, dst: str, kind: str, style: str = "solid") -> None:
        edges.add((src, dst, kind, style))

    risk_color = {
        "high": "#d93025",
        "medium": "#f9ab00",
        "low": "#1a73e8",
    }.get(report.risk_level.lower(), "#1a73e8")
    add_node(root_id, "table", target, risk_color)
    nodes[root_id]["root"] = True

    for rel_path in sorted({m.rel_path for m in report.matches}):
        file_id = "file:" + rel_path
        add_node(file_id, "file", rel_path)
        add_edge(file_id, root_id, "references", "solid")

    lineage = report.lineage or {}
    for row in lineage.get("downstream_tables") or []:
        name = _lineage_row_table_name(row, "target")
        if not name or name.lower() == target.lower():
            continue
        node_id = "table:" + name.lower()
        add_node(node_id, "table", name)
        add_edge(root_id, node_id, "lineage", "dashed")

    for row in lineage.get("upstream_tables") or []:
        name = _lineage_row_table_name(row, "source")
        if not name or name.lower() == target.lower():
            continue
        node_id = "table:" + name.lower()
        add_node(node_id, "table", name, "#f1f3f4")
        add_edge(node_id, root_id, "lineage", "dashed")

    lines = [
        "digraph impact {",
        "  rankdir=LR;",
        '  graph [fontname="Helvetica", bgcolor="white", pad="0.3"];',
        '  node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=10, margin="0.12,0.08"];',
        '  edge [fontname="Helvetica", fontsize=8, color="#9aa0a6", arrowsize=0.7];',
        '  label="{0} ({1})";'.format(_dot_escape(target), _dot_escape(report.risk_level)),
        "  labelloc=t;",
        "",
    ]
    for node_id, node in nodes.items():
        shape = "cylinder" if node["kind"] == "table" else "note"
        penwidth = 2 if node.get("root") else 1
        lines.append(
            '  "{0}" [label="{1}", shape={2}, fillcolor="{3}", penwidth={4}];'.format(
                _dot_escape(node_id),
                _dot_escape(node["label"]),
                shape,
                node["color"],
                penwidth,
            )
        )
    if nodes:
        lines.append("")
    for src, dst, kind, style in sorted(edges):
        lines.append(
            '  "{0}" -> "{1}" [label="{2}", style={3}];'.format(
                _dot_escape(src), _dot_escape(dst), _dot_escape(kind), style
            )
        )
    lines.append("}")
    return "\n".join(lines) + "\n"


ImpactReport.to_markdown = report_to_markdown  # type: ignore[attr-defined]


def write_artifacts(report: ImpactReport) -> Dict[str, str]:
    if not report.reports_needed:
        return {}
    os.makedirs(report.output_dir, exist_ok=True)
    artifacts: Dict[str, str] = {}
    md_path = os.path.join(report.output_dir, "impact_report.md")
    json_path = os.path.join(report.output_dir, "impact_report.json")
    csv_path = os.path.join(report.output_dir, "matches.csv")
    diff_path = os.path.join(report.output_dir, "code_changes.diff")
    manifest_path = os.path.join(report.output_dir, "manifest.json")
    artifacts["markdown"] = _write_text_file(md_path, report.to_markdown())
    impact_path = os.path.join(report.output_dir, "impact_analysis.csv")
    with open(impact_path, "w", encoding="utf-8", newline="") as handle:
        fields = [
            "file_path", "file_name", "before", "after", "line_number",
            "cell", "table", "status", "applied", "manual_review", "review_reason", "action", "note",
        ]
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(report.impact_rows())
    artifacts["impact_csv"] = impact_path
    with open(csv_path, "w", encoding="utf-8", newline="") as handle:
        fields = [
            "file_path", "file_name", "line_number",
            "location", "rel_path", "unit", "line", "kind", "operation",
            "confidence", "auto_fixable", "applied", "matched", "replacement",
            "before", "after", "review_reason", "note",
        ]
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for match in report.matches:
            writer.writerow(
                {
                    "file_path": match.path,
                    "file_name": os.path.basename(match.path),
                    "line_number": match.line,
                    "location": match.location,
                    "rel_path": match.rel_path,
                    "unit": match.unit_id or "",
                    "line": match.line,
                    "kind": match.kind,
                    "operation": match.operation,
                    "confidence": match.confidence,
                    "auto_fixable": match.auto_fixable,
                    "applied": match.applied,
                    "matched": match.matched,
                    "replacement": match.replacement or "",
                    "before": match.before,
                    "after": match.after or "",
                    "review_reason": match.review_reason,
                    "note": match.note,
                }
            )
    artifacts["csv"] = csv_path
    diff_text = "\n\n".join(
        "# {0}\n{1}".format(change.loaded.rel_path, change.diff)
        for change in report.file_changes
        if change.diff
    )
    artifacts["diff"] = _write_text_file(diff_path, diff_text + ("\n" if diff_text else ""))
    artifacts["dot"] = _write_text_file(
        os.path.join(report.output_dir, "dependency_graph.dot"),
        render_dependency_dot(report),
    )
    artifacts["manifest"] = manifest_path
    artifacts["json"] = json_path
    report.artifacts.update(artifacts)
    manifest = report.to_dict()
    manifest["file_hashes"] = {
        change.loaded.rel_path: {
            "before": change.loaded.original_hash,
            "after": sha256_text(change.updated_raw)
            if change.updated_raw is not None
            else change.loaded.original_hash,
            "applied": change.applied,
        }
        for change in report.file_changes
    }
    _write_text_file(
        manifest_path, json.dumps(manifest, indent=2, default=str) + "\n"
    )
    _write_text_file(
        json_path, json.dumps(report.to_dict(), indent=2, default=str) + "\n"
    )
    report.artifacts.update(artifacts)
    return artifacts


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def _as_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    return str(value).strip().lower() in ("1", "true", "yes", "y", "on")


def _default_output_dir(repo_path: str) -> str:
    root = normalize_path(repo_path)
    base = root if os.path.isdir(root) else os.path.dirname(root)
    candidate = os.path.join(base, "_sql_impact", timestamp_slug())
    try:
        os.makedirs(candidate, exist_ok=True)
        return candidate
    except Exception:
        return tempfile.mkdtemp(prefix="sql_impact_")


def _print_summary(report: ImpactReport) -> None:
    summary = report.summary()
    line = "=" * 78
    print(line)
    print("SQL IMPACT ANALYSIS - {0}".format(report.table))
    print("Operations: {0}".format(", ".join(op.describe() for op in report.operations)))
    counts = "Files scanned: {0} | impacted: {1} | references: {2} | planned renames/edits: {3}".format(
        summary["files_scanned"], summary["files_impacted"], summary["references"], summary["auto_fixable"],
    )
    if not report.is_reviewed_rename:
        counts += " | manual: {0}".format(summary["manual_review"])
    print(counts)
    print("Risk: {0}".format(report.risk_level.upper()))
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
    elif report.apply and report.errors:
        print("NO FILES UPDATED: plan/write failed. See errors below.")
    elif report.apply and report.matches:
        print("NO FILES UPDATED: {0} reference(s) are blocked; apply=true does not override their safety checks.".format(
            summary["manual_review"]
        ))
    elif report.apply:
        print("NO CHANGES: no references matched (they may already have been renamed).")
    else:
        print("DRY RUN: {0} change(s) planned. Source files were not modified.".format(summary["auto_fixable"]))
        if report.is_reviewed_rename:
            print("Review the FULL before/after preview; apply=true approves every proposed rename.")
        elif summary["manual_review"]:
            print("{0} reference(s) need manual review.".format(summary["manual_review"]))
    if summary["pending_auto_matches"] and report.apply:
        print("NOT APPLIED: {0} planned automatic edit(s); inspect write errors.".format(summary["pending_auto_matches"]))
    for row in report.review_summary():
        print("  {0}: {1} reference(s). {2}".format(row["reason"], row["count"], row["action"]))
    if report.reports_needed:
        print("Report: {0}".format(report.artifacts.get("markdown", "")))
        print("Table : {0}".format(report.artifacts.get("impact_csv", "")))
    else:
        print("Reports disabled: no report or SQL-script folders/files generated.")
    if report.scripts:
        print("Scripts:")
        for name, path in report.scripts.items():
            print("  {0}: {1}".format(name, path))
    if report.backup_root:
        print("Code backup: {0}".format(report.backup_root))
        if not report.reports_needed:
            print("Safety backup is outside the repo on temporary driver storage; copy it to durable storage if needed.")
    if report.restore_script:
        print("Restore code: python {0}".format(report.restore_script))
    if report.errors:
        print("Errors:")
        for error in report.errors:
            print("  - {0}".format(error))
    print(line)


def run_impact_analysis(
    repo_path: str,
    table: str,
    operations: Any,
    apply: Any = False,
    output_dir: Optional[str] = None,
    spark: Any = None,
    include_lineage: Any = True,
    include_query_history: Any = False,
    lookback_days: int = 30,
    max_depth: int = 3,
    default_catalog: Optional[str] = None,
    default_schema: Optional[str] = None,
    include_extensions: Sequence[str] = SUPPORTED_EXTENSIONS,
    exclude_dirs: Sequence[str] = DEFAULT_EXCLUDE_DIRS,
    max_file_size: int = 5_000_000,
    strict_short_names: bool = False,
    scan_all_files_for_columns: bool = False,
    backup_files: bool = True,
    verbose: bool = True,
    reports_needed: Any = False,
    rename_policy: str = "reviewed",
    reviewed_plan: Optional[ImpactReport] = None,
) -> ImpactReport:
    """Analyze a repository, optionally apply rename edits, and generate scripts.

    Parameters
    ----------
    repo_path:
        Local, Repos/Workspace, or /dbfs path. The path must be readable by the
        Python process running on the cluster.
    table:
        table, schema.table, or catalog.schema.table.
    default_catalog / default_schema:
        Optional values used when `table` is short. Explicit `table` values win.
        Scanned SQL `{catalog}` / `{schema}` template parts still require real
        values for generated SQL; pass `table=catalog.schema.table`.
    operations:
        Dict or list of dicts. Supported kinds: rename_table, add_column,
        drop_column, rename_column. See module docstring.
    apply:
        False (default) previews the complete rename plan. True approves and
        writes every proposed rename after backing up every modified file.
    rename_policy:
        "reviewed" (default) includes all detected rename proposals, even those
        with unresolved scope/ownership. Review their full before/after preview.
        "conservative" retains the earlier automatic-only behavior.
    reviewed_plan:
        Optional previous dry-run ImpactReport. Apply its exact edits without
        rescanning. Changed settings, files, code version or plan content fail
        clearly; rerun apply=False to refresh the preview.
    output_dir:
        Used only when reports_needed=True. Relative paths such as docs/reports
        are resolved against repo_path. Otherwise ignored, never created.
    reports_needed:
        False (default): in-memory table only, no reports or SQL scripts.
        True: generate reports and migration scripts. Code safety backups are
        independent; reports-off apply keeps them on temporary driver storage.
    spark:
        Optional active Spark session. If omitted, the active session is used
        when available. Without Spark, table metadata/lineage are skipped.
    """
    apply = _as_bool(apply, False)
    reports_needed = _as_bool(reports_needed, False)
    include_lineage = _as_bool(include_lineage, True)
    include_query_history = _as_bool(include_query_history, False)
    backup_files = _as_bool(backup_files, True)
    strict_short_names = _as_bool(strict_short_names, False)
    scan_all_files_for_columns = _as_bool(scan_all_files_for_columns, False)
    rename_policy = str(rename_policy).strip().lower()
    if rename_policy not in ("reviewed", "conservative"):
        raise ValueError("rename_policy must be 'reviewed' or 'conservative'.")
    if isinstance(operations, str):
        operations = json.loads(operations.lstrip("\ufeff"))
    if isinstance(include_extensions, str):
        include_extensions = [
            part.strip() for part in include_extensions.split(",") if part.strip()
        ]
    if isinstance(exclude_dirs, str):
        exclude_dirs = [part.strip() for part in exclude_dirs.split(",") if part.strip()]
    ops = normalize_operations(copy.deepcopy(operations))
    repo_root = normalize_path(repo_path)
    if not os.path.exists(repo_root):
        raise FileNotFoundError("Repository path not found: {0}".format(repo_path))

    session = get_spark_session(spark)
    requested_target = TableTarget(
        parts=split_qualified_name(table),
        original=str(table).strip(),
    )
    target = qualify_target(
        requested_target,
        session,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )
    # A table-only input intentionally scopes the code scan by literal table name.
    # Do not silently narrow it to an unrelated notebook session's default schema.
    scan_target = (
        requested_target if len(requested_target.parts) == 1 and not default_catalog and not default_schema
        else target
    )
    rename_table_op = next((op for op in ops if op.kind == "rename_table"), None)
    new_table_parts: Optional[List[str]] = None
    code_new_table_parts: Optional[List[str]] = None
    if rename_table_op and rename_table_op.new_name:
        requested_new_parts = split_qualified_name(rename_table_op.new_name)
        new_target = TableTarget(
            parts=requested_new_parts,
            original=rename_table_op.new_name,
        )
        if len(new_target.parts) < len(target.parts):
            # Resolve a short new name against the target's catalog/schema, not
            # against whatever the current session happens to point at.
            prefix = list(target.parts[: len(target.parts) - len(new_target.parts)])
            new_target = TableTarget(
                parts=prefix + list(new_target.parts),
                original=new_target.original,
            )
        new_target = qualify_target(
            new_target, session,
            default_catalog=default_catalog, default_schema=default_schema,
        )
        if [p.lower() for p in new_target.parts] == [
            p.lower() for p in target.parts
        ]:
            raise ValueError("rename_table new_name is the same as the current table.")
        new_table_parts = list(new_target.parts)
        code_new_table_parts = (
            requested_new_parts
            if len(scan_target.parts) == 1 and len(requested_new_parts) == 1
            else new_table_parts
        )
        # Use fully qualified names in generated SQL when context is available.
        rename_table_op.new_name = new_target.full_name

    request_signature = sha256_text(json.dumps({
        "repo_path": os.path.normcase(repo_root),
        "target": target.parts, "scan_target": scan_target.parts,
        "operations": [op.to_dict() for op in ops],
        "new_table_parts": code_new_table_parts,
        "include_extensions": sorted(include_extensions),
        "exclude_dirs": sorted(exclude_dirs),
        "max_file_size": int(max_file_size),
        "strict_short_names": strict_short_names,
        "scan_all_files_for_columns": scan_all_files_for_columns,
        "rename_policy": rename_policy,
    }, sort_keys=True))
    if reviewed_plan is not None:
        if not apply or reviewed_plan.apply or reviewed_plan.applied:
            raise ValueError("reviewed_plan must be an unapplied dry run, used with apply=True.")
        if getattr(reviewed_plan, "tool_version", None) != __version__:
            raise ValueError("Analyzer version changed since preview; rerun apply=false.")
        if getattr(reviewed_plan, "request_signature", "") != request_signature:
            raise ValueError("Rename settings changed since preview; rerun apply=false before applying.")
        if not reviewed_plan.plan_id or _rename_plan_id(reviewed_plan) != reviewed_plan.plan_id:
            raise ValueError("The preview plan was modified; rerun apply=false before applying.")
        if reviewed_plan.errors:
            raise ValueError("The preview contains errors; fix them and rerun apply=false.")

    out = ""
    if reports_needed:
        if output_dir:
            requested_out = os.path.expanduser(str(output_dir))
            base = repo_root if os.path.isdir(repo_root) else os.path.dirname(repo_root)
            out = os.path.abspath(os.path.join(base, requested_out))
            if os.path.normcase(out) == os.path.normcase(base):
                raise ValueError("Choose a separate output folder such as docs/reports, not the repo root.")
            os.makedirs(out, exist_ok=True)
        else:
            out = _default_output_dir(repo_root)
        _write_text_file(os.path.join(out, ".sql_impact_generated.json"), json.dumps({
            "generated_by": "dbx_sql_agent", "version": __version__,
        }))
    if reviewed_plan is not None:
        # Preserve the reviewed edits AND the original before/after snapshots.
        # Module reloads in the notebook can change class identity, so use the
        # report's data rather than an isinstance check.
        report = copy.deepcopy(reviewed_plan)
        report.apply = True
        report.generated_at = now_utc()
        report.output_dir = out
        report.reports_needed = reports_needed
        report.scripts = {}
        report.artifacts = {}
        metadata, lineage = report.metadata, report.lineage
    else:
        report = ImpactReport(
            repo_path=repo_root,
            table=target.full_name,
            operations=ops,
            apply=apply,
            generated_at=now_utc(),
            output_dir=out,
            reports_needed=reports_needed,
            rename_policy=rename_policy,
            request_signature=request_signature,
        )

        metadata = load_table_metadata(target, session, full_name=target.full_name)
        report.metadata = metadata
        if include_lineage:
            lineage = collect_lineage(
                target,
                session,
                lookback_days=int(lookback_days),
                include_query_history=include_query_history,
                max_depth=int(max_depth),
            )
        else:
            lineage = {"available": False, "skipped": True, "errors": []}
        report.lineage = lineage

        exclude = list(exclude_dirs)
        output_base = os.path.basename(os.path.normpath(out)) if out else ""
        if output_base and output_base not in exclude:
            exclude.append(output_base)
        config = ScanConfig(
            include_extensions=tuple(include_extensions),
            exclude_dirs=tuple(exclude),
            max_file_size=int(max_file_size),
            strict_short_names=bool(strict_short_names),
            scan_all_files_for_columns=bool(scan_all_files_for_columns),
        )
        scan = scan_repository(
            repo_root,
            scan_target,
            ops,
            config=config,
            metadata=metadata,
            new_table_parts=code_new_table_parts,
            schema_lookup=(lambda parts: session.table(sql_name(parts)).columns) if session is not None else None,
        )
        if rename_policy == "reviewed":
            _include_reviewed_renames(scan)
        report.files_scanned = len(scan.loaded_files)
        report.matches = scan.matches
        report.warnings = scan.warnings
        if len(scan_target.parts) == 1:
            report.warnings.append(WarningItem(
                path=repo_root, rel_path="", unit_id=None, line=None,
                severity="medium", kind="table_name_scope",
                message=(
                    "Table-name-only scan includes matching table names across catalog/schema qualifiers. "
                    "Runtime job parameters are not resolved. Generated SQL targets {0}; review its "
                    "qualification or supply a fully qualified table/defaults before deployment."
                ).format(target.full_name),
            ))
        report.errors.extend(scan.errors)
        report.errors.extend(
            "{0}: {1}".format(m.location, m.edit_error) for m in scan.matches if m.edit_error
        )
        report.file_changes = build_file_changes(scan, ops)
        loaded_rel_paths = {lf.rel_path for lf in scan.loaded_files}
        impacted = {m.rel_path for m in scan.matches}
        impacted.update(
            w.rel_path for w in scan.warnings if w.rel_path in loaded_rel_paths
        )
        report.files_impacted = len(impacted)
        report.risk_level, report.risk_reasons = assess_risk(
            ops, metadata, scan.matches, scan.warnings, lineage
        )
        report.plan_id = _rename_plan_id(report)

    if reports_needed:
        try:
            report.scripts = build_migration_scripts(
                target, ops, metadata, out,
                lineage=lineage if include_lineage else None,
            )
        except Exception as exc:
            report.errors.append("Script generation failed: {0}".format(exc))
            if verbose:
                traceback.print_exc()

    if apply and (rename_policy == "reviewed" or reviewed_plan is not None) and not report.errors:
        report.errors.extend(_preflight_reviewed_files(report.file_changes))
    if apply and not report.errors:
        changed_files, changed_matches, write_errors, backup_root, restore_script = apply_file_changes(
            report.file_changes,
            repo_root,
            out or None,
            backup_files=bool(backup_files),
        )
        report.applied = changed_files > 0
        report.applied_files = changed_files
        report.applied_matches = changed_matches
        report.errors.extend(write_errors)
        report.backup_root = backup_root
        report.restore_script = restore_script
    report.remaining_matches = sum(1 for m in report.matches if not m.applied)

    if reports_needed:
        try:
            write_artifacts(report)
        except Exception as exc:
            report.errors.append("Report writing failed: {0}".format(exc))
            if verbose:
                traceback.print_exc()
    if verbose:
        _print_summary(report)
    return report


def display_report(report: ImpactReport) -> str:
    """Print the Markdown report; no HTML report is rendered or generated."""
    text = report.to_markdown()
    print(text)
    return text


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Databricks SQL impact analysis and safe schema-change planner."
    )
    parser.add_argument("--repo-path", required=True, help="Repository / Workspace / DBFS path")
    parser.add_argument("--table", required=True, help="table, schema.table or catalog.schema.table")
    parser.add_argument("--default-catalog", default=None, help="Catalog used when --table is short")
    parser.add_argument("--default-schema", default=None, help="Schema used when --table is short")
    parser.add_argument(
        "--operation",
        choices=["rename_table", "add_column", "drop_column", "rename_column"],
        help="Single operation kind (or use --ops-json).",
    )
    parser.add_argument("--new-name", help="New table name for rename_table")
    parser.add_argument("--column", help="Column name for add/drop/rename_column")
    parser.add_argument("--new-column", help="New column name for rename_column")
    parser.add_argument("--data-type", help="Data type for add_column, e.g. DECIMAL(18,2)")
    parser.add_argument("--comment", help="Column/table comment")
    parser.add_argument("--default", help="Default value for add_column (not emitted for Delta)")
    parser.add_argument(
        "--ops-json",
        help="Path to a JSON file or an inline JSON list of operation objects.",
    )
    parser.add_argument("--apply", action="store_true", help="Approve and write all proposed renames")
    parser.add_argument(
        "--rename-policy", choices=["reviewed", "conservative"], default="reviewed",
        help="reviewed: include every rename proposal (default); conservative: automatic-only",
    )
    parser.add_argument("--output-dir", help="Report/script output directory")
    parser.add_argument("--reports-needed", action="store_true", help="Generate report/SQL files (off by default)")
    parser.add_argument("--no-lineage", action="store_true", help="Skip Unity Catalog lineage")
    parser.add_argument("--include-query-history", action="store_true", help="Query system.query.history")
    parser.add_argument("--lookback-days", type=int, default=30, help="Lineage lookback window")
    parser.add_argument("--max-depth", type=int, default=3, help="Max transitive downstream lineage depth")
    parser.add_argument(
        "--include",
        default=",".join(SUPPORTED_EXTENSIONS),
        help="Comma-separated file extensions",
    )
    parser.add_argument(
        "--exclude",
        default=",".join(DEFAULT_EXCLUDE_DIRS),
        help="Comma-separated directory names to skip",
    )
    parser.add_argument("--max-file-size", type=int, default=5_000_000)
    parser.add_argument("--strict-short-names", action="store_true")
    parser.add_argument("--scan-all-files", action="store_true")
    parser.add_argument("--no-backup", action="store_true", help="Do not back up code before writing")
    parser.add_argument("--print-report", action="store_true", help="Print the Markdown report")
    parser.add_argument("--json", action="store_true", help="Print machine-readable report JSON only")
    parser.add_argument("--quiet", action="store_true")
    parser.add_argument("--fail-on-manual", action="store_true", help="Exit 3 if manual review remains")
    parser.add_argument(
        "--fail-on-risk",
        choices=["low", "medium", "high"],
        help="Exit 3 when risk level is at least this threshold",
    )
    parser.add_argument("--debug", action="store_true")
    return parser


def _operations_from_args(args: argparse.Namespace) -> Any:
    if args.ops_json:
        text = args.ops_json
        if os.path.isfile(text):
            with open(text, "r", encoding="utf-8-sig") as handle:
                return json.load(handle)
        return json.loads(text.lstrip("\ufeff"))
    if not args.operation:
        raise ValueError("Provide --operation or --ops-json.")
    op: Dict[str, Any] = {"kind": args.operation}
    if args.new_name:
        op["new_name"] = args.new_name
    if args.column:
        op["column"] = args.column
    if args.new_column:
        op["new_column"] = args.new_column
    if args.data_type:
        op["data_type"] = args.data_type
    if args.comment:
        op["comment"] = args.comment
    if args.default:
        op["default"] = args.default
    return [op]


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        operations = _operations_from_args(args)
        include = [e.strip() for e in args.include.split(",") if e.strip()]
        exclude = [e.strip() for e in args.exclude.split(",") if e.strip()]
        report = run_impact_analysis(
            repo_path=args.repo_path,
            table=args.table,
            operations=operations,
            apply=args.apply,
            output_dir=args.output_dir,
            include_lineage=not args.no_lineage,
            include_query_history=args.include_query_history,
            lookback_days=args.lookback_days,
            max_depth=args.max_depth,
            default_catalog=args.default_catalog,
            default_schema=args.default_schema,
            include_extensions=include,
            exclude_dirs=exclude,
            max_file_size=args.max_file_size,
            strict_short_names=args.strict_short_names,
            scan_all_files_for_columns=args.scan_all_files,
            backup_files=not args.no_backup,
            verbose=not (args.quiet or args.json),
            reports_needed=args.reports_needed,
            rename_policy=args.rename_policy,
        )
        if args.print_report and not args.json:
            print(report.to_markdown())
        if args.json:
            print(json.dumps(report.to_dict(), indent=2, default=str))
        if report.errors:
            return 2
        if args.apply and args.rename_policy == "conservative" and report.matches and not report.summary()["auto_fixable"] and any(
            op.kind.startswith("rename_") for op in report.operations
        ):
            print("No rename was applied under the conservative policy. See review_reason/action.", file=sys.stderr)
            return 3
        if args.fail_on_manual and report.summary()["manual_review"]:
            return 3
        if args.fail_on_risk and risk_meets_threshold(report.risk_level, args.fail_on_risk):
            print(
                "Risk {0} meets fail-on-risk threshold {1}.".format(
                    report.risk_level, args.fail_on_risk
                ),
                file=sys.stderr,
            )
            return 3
        return 0
    except Exception as exc:
        if args.debug:
            traceback.print_exc()
        else:
            print("ERROR: {0}".format(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
