"""DataBridge command-line interface.

    python -m databridge inspect <connection>
    python -m databridge plan --from <connection> --to <connection|schema.json>
    python -m databridge migrate --plan plan.json [--dry-run] [--replace|--upsert]
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from .connectors import Database, DatabaseConnectionError, DriverMissingError, type_family
from .mapping import build_plan_grok, build_plan_rules, format_cost_lines
from .migrate import MigrationError, format_report, migrate


def _load_target_profile(target: str) -> dict:
    """A target is either a live connection string or a schema JSON file."""
    if target.endswith(".json") and os.path.exists(target):
        with open(target, encoding="utf-8") as fh:
            schema = json.load(fh)
        tables = []
        for table in schema["tables"]:
            columns = [
                {
                    "name": c["name"],
                    "declared_type": c["type"].upper(),
                    "family": type_family(c["type"]),
                    "nullable": c.get("nullable", True),
                    "pk": c.get("pk", False),
                    "null_count": 0,
                    "samples": [],
                }
                for c in table["columns"]
            ]
            tables.append({"name": table["name"], "row_count": 0, "columns": columns})
        return {"connection": None, "dialect": "schema-file", "tables": tables}
    with Database(target) as db:
        return db.inspect()


def _print_profile(profile: dict) -> None:
    print(f"Database: {profile['connection']}  (dialect: {profile['dialect']})")
    for table in profile["tables"]:
        print(f"\nTable {table['name']}  ({table['row_count']} rows)")
        for col in table["columns"]:
            samples = ", ".join(repr(s) for s in col["samples"][:4])
            pk = " PK" if col["pk"] else ""
            print(
                f"  {col['name']:<16} {col['declared_type']:<10} family={col['family']:<8}"
                f" nulls={col['null_count']:<4}{pk}  samples: {samples}"
            )


def _print_plan(plan: dict) -> None:
    print(f"Mapping plan (mode: {plan['mode']})")
    print(f"  source: {plan['source']['connection']}")
    print(f"  target: {plan['target']['connection'] or '(schema file; pass --to at migrate time)'}")
    for table in plan["tables"]:
        print(f"\nTable {table['source_table']} -> {table['target_table']}")
        for m in table["columns"]:
            transforms = ", ".join(m["transforms"]) or "-"
            conf = f"  [{m['confidence']}]" if m.get("confidence") is not None else ""
            print(f"  {m['source']:<16} -> {m['target']:<16} {m['target_type']:<10} transforms: {transforms}{conf}")
        if table["unmapped_source"]:
            print(f"  unmapped source columns: {', '.join(table['unmapped_source'])}")
        if table["unmapped_target"]:
            print(f"  unmapped target columns: {', '.join(table['unmapped_target'])}")
    print()
    for line in format_cost_lines(plan):
        print(line)


def cmd_inspect(args) -> int:
    with Database(args.connection) as db:
        profile = db.inspect()
    _print_profile(profile)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as fh:
            json.dump(profile, fh, indent=2, default=str)
        print(f"\nProfile saved to {args.json}")
    return 0


def cmd_plan(args) -> int:
    with Database(args.from_conn) as db:
        src_profile = db.inspect()
    tgt_profile = _load_target_profile(args.to_conn)

    if os.environ.get("XAI_API_KEY"):
        try:
            plan = build_plan_grok(src_profile, tgt_profile)
        except Exception as exc:  # network, parse, auth — fall back, never block
            print(f"Grok mapping failed ({exc}); falling back to rule-based mapping.", file=sys.stderr)
            plan = build_plan_rules(src_profile, tgt_profile)
    else:
        plan = build_plan_rules(src_profile, tgt_profile)

    _print_plan(plan)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(plan, fh, indent=2)
        print(f"\nPlan saved to {args.out}")
    return 0


def cmd_migrate(args) -> int:
    with open(args.plan, encoding="utf-8") as fh:
        plan = json.load(fh)
    if not args.dry_run and not (args.to_conn or plan["target"].get("connection")):
        print("Plan was built against a schema file; pass --to <target connection>.", file=sys.stderr)
        return 2
    report = migrate(plan, source_conn=args.from_conn, target_conn=args.to_conn,
                     dry_run=args.dry_run, replace=args.replace,
                     upsert=args.upsert)
    for line in format_report(report):
        print(line)
    if args.report:
        with open(args.report, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2, default=str)
        print(f"\nReport saved to {args.report}")
    if args.dry_run:
        # Pre-flight verdict: non-zero when any row would be rejected.
        ok = all(t["rows_rejected"] == 0 for t in report["tables"])
    else:
        ok = all(t["checksum_match"] for t in report["tables"])
    return 0 if ok else 1


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="databridge",
        description="AI-assisted database-to-database migration. "
        "Grok maps the schemas once for a few cents; your data moves locally for free.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("inspect", help="Profile a live database (tables, types, nulls, samples)")
    p.add_argument("connection", help="e.g. sqlite:///app.db, mysql://user:pass@host/db")
    p.add_argument("--json", help="also save the profile as JSON")
    p.set_defaults(func=cmd_inspect)

    p = sub.add_parser("plan", help="Build a schema-mapping plan between two databases")
    p.add_argument("--from", dest="from_conn", required=True, help="source connection string")
    p.add_argument("--to", dest="to_conn", required=True,
                   help="target connection string, or a target schema .json file")
    p.add_argument("--out", help="save the plan JSON here")
    p.set_defaults(func=cmd_plan)

    p = sub.add_parser("migrate", help="Execute a plan: copy data database-to-database")
    p.add_argument("--plan", required=True, help="plan JSON from `databridge plan`")
    p.add_argument("--from", dest="from_conn", help="override source connection")
    p.add_argument("--to", dest="to_conn", help="override target connection")
    p.add_argument("--report", help="save the validation report as JSON")
    p.add_argument("--dry-run", action="store_true",
                   help="convert and validate every row and report what would be "
                        "written, without writing to the target (exit 1 if any "
                        "row would be rejected)")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--replace", action="store_true",
                   help="clear each target table before copying, so re-running "
                        "a migration is idempotent instead of appending "
                        "duplicates (with --dry-run, only reports how many "
                        "existing rows would be cleared)")
    mode.add_argument("--upsert", action="store_true",
                   help="insert rows or update them by primary key when the "
                        "key already exists in the target, preserving "
                        "target rows whose keys are not in the source "
                        "(with --dry-run, reports how many rows would be "
                        "inserted vs updated)")
    p.set_defaults(func=cmd_migrate)

    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (DriverMissingError, DatabaseConnectionError, MigrationError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    except (ValueError, OSError) as exc:
        # Bad connection string, unreadable/invalid plan or schema file:
        # a usage error with a readable message, not a traceback.
        print(f"Error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
