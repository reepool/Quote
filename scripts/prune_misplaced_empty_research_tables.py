#!/usr/bin/env python
"""Thin CLI entrypoint for triple-gated pruning of misplaced empty research tables."""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import sys
from pathlib import Path
from typing import Optional, Sequence

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Audit or prune historical misplaced empty tables from a scoped research "
            "SQLite database. Defaults to --dry-run; requires verified backup, "
            "COUNT(*) == 0, and zero active references."
        )
    )
    parser.add_argument("--db-path", required=True, help="Target SQLite database path.")
    parser.add_argument(
        "--db-scope",
        required=True,
        choices=("research", "financials", "valuation", "interests"),
        help="Authoritative domain scope owned by --db-path.",
    )
    parser.add_argument("--backup-path", default=None, help="Explicit backup SQLite file path.")
    parser.add_argument(
        "--backup-dir",
        default=None,
        help="Directory containing verified online backups / manifests.",
    )
    parser.add_argument("--manifest-path", default=None, help="Optional backup manifest JSON path.")
    parser.add_argument(
        "--max-backup-age-hours",
        type=float,
        default=24.0,
        help="Maximum allowed backup age in hours (default: 24.0).",
    )
    parser.add_argument(
        "--table",
        action="append",
        dest="tables",
        default=None,
        help="Optional candidate misplaced table name filter (repeatable).",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Report eligible tables without dropping anything (default).",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        default=False,
        help="Execute DROP TABLE for eligible tables after all 3 gates pass.",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON report to stdout.")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stderr if args.json else sys.stdout,
        format="%(levelname)s %(name)s: %(message)s",
    )
    dry_run = not bool(args.apply)

    real_stdout = sys.stdout
    redirect_ctx = contextlib.redirect_stdout(sys.stderr) if args.json else contextlib.nullcontext()
    with redirect_ctx:
        from research.repositories.empty_table_pruner import prune_misplaced_empty_tables

        report = prune_misplaced_empty_tables(
            db_path=args.db_path,
            db_scope=args.db_scope,
            dry_run=dry_run,
            backup_path=args.backup_path,
            backup_dir=args.backup_dir,
            manifest_path=args.manifest_path,
            max_backup_age_hours=args.max_backup_age_hours,
            tables=args.tables,
        )

    if args.json:
        real_stdout.write(json.dumps(report.to_dict(), indent=2, ensure_ascii=False) + "\n")
    else:
        print(
            f"status={report.status} db_scope={report.db_scope} dry_run={report.dry_run} "
            f"backup_verified={report.backup.verified} "
            f"would_drop={len(report.would_drop_tables)} "
            f"dropped={len(report.dropped_tables)} "
            f"refused_non_empty={len(report.refused_non_empty_tables)} "
            f"refused_referenced={len(report.refused_referenced_tables)}"
        )
        if report.refused_reason:
            print(f"refused_reason={report.refused_reason}")

    return 2 if not report.backup.verified else 0


if __name__ == "__main__":
    raise SystemExit(main())
