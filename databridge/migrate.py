"""Migration execution for DataBridge: database -> database, in batches.

Reads the source with a server-side cursor in batches, applies the plan's
transforms, writes to the target, and validates the result with row counts,
per-column null counts, and a SHA-256 checksum over canonicalized rows.
Rows that fail conversion are rejected with a reason instead of aborting
the whole migration. A dry run (dry_run=True) converts and validates
every row and reports what would be written, without touching the target.
With replace=True each target table is cleared before copying, so
re-running a migration is idempotent instead of appending duplicates;
a dry run with replace=True only reports how many rows would be cleared.
With upsert=True rows are inserted or, when their primary key already
exists in the target, updated in place -- target rows whose keys are
not in the source are left untouched, so a migration can be re-run
against a living target instead of a cleared one.
"""

from __future__ import annotations

import hashlib
from contextlib import ExitStack
from datetime import date, datetime
from decimal import Decimal

from .connectors import Database, type_family

BATCH_SIZE = 500
MAX_STORED_REJECTS = 100

_DATE_FORMATS = [
    "%Y-%m-%d", "%Y/%m/%d", "%d.%m.%Y", "%d-%m-%Y",
    "%d %b %Y", "%d %B %Y", "%b %d, %Y", "%B %d, %Y", "%b %d %Y",
    "%d/%m/%Y", "%m/%d/%Y",
]
_DATETIME_FORMATS = [
    "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M",
    "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%d.%m.%Y %H:%M",
    "%b %d %Y %H:%M", "%B %d, %Y %H:%M", "%d %b %Y %H:%M",
]
_TRUE_WORDS = {"true", "yes", "y", "t", "1"}
_FALSE_WORDS = {"false", "no", "n", "f", "0"}


class TransformError(ValueError):
    pass


class MigrationError(RuntimeError):
    """A migration that cannot proceed as-is (e.g. re-running into a
    target that already holds conflicting rows). The message says how
    to fix it; the target is left unchanged."""


def _parse_date(value: str) -> str:
    text = value.strip()
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    # A datetime string landing in a DATE column: keep the date part.
    for fmt in _DATETIME_FORMATS:
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    raise TransformError(f"unrecognized date format: {value!r}")


def _fmt_dt(value) -> str:
    """ISO-ish datetime spelling that keeps microseconds when present
    (DATETIME(6)/TIMESTAMP(6) values must not silently lose them)."""
    base = value.strftime("%Y-%m-%d %H:%M:%S")
    micros = getattr(value, "microsecond", 0)
    return f"{base}.{micros:06d}" if micros else base


def _parse_datetime(value: str) -> str:
    text = value.strip()
    for fmt in _DATETIME_FORMATS:
        try:
            return _fmt_dt(datetime.strptime(text, fmt))
        except ValueError:
            continue
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d 00:00:00")
        except ValueError:
            continue
    raise TransformError(f"unrecognized datetime format: {value!r}")


def apply_transforms(value, transforms: list[str]):
    """Apply a column's transform chain. Raises TransformError on bad data."""
    for name in transforms:
        if value is None:
            return None
        if name == "trim":
            value = str(value).strip()
        elif name == "lower":
            value = str(value).lower()
        elif name == "upper":
            value = str(value).upper()
        elif name == "null_if_empty":
            if isinstance(value, str) and value.strip() == "":
                return None
        elif name == "to_int":
            if isinstance(value, bool):
                value = int(value)
            elif isinstance(value, (bytes, memoryview)):
                # MySQL BIT columns read back as bytes (b"\x01").
                value = int.from_bytes(bytes(value), "big") if value else 0
            else:
                text = str(value).replace(",", "").strip()
                try:
                    value = int(text)
                except ValueError:
                    try:
                        as_float = float(text)
                    except ValueError:
                        raise TransformError(f"cannot convert {value!r} to integer")
                    if as_float != int(as_float):
                        raise TransformError(f"cannot convert {value!r} to integer")
                    value = int(as_float)
        elif name == "to_float":
            text = str(value).replace(",", "").replace("$", "").strip()
            try:
                value = float(text)
            except ValueError:
                raise TransformError(f"cannot convert {value!r} to number")
        elif name == "to_bool":
            if isinstance(value, bool):
                pass
            elif isinstance(value, (bytes, memoryview)):
                value = bool(int.from_bytes(bytes(value), "big")) if value else False
            elif isinstance(value, (int, float)):
                value = bool(value)
            else:
                word = str(value).strip().lower()
                if word in _TRUE_WORDS:
                    value = True
                elif word in _FALSE_WORDS:
                    value = False
                else:
                    raise TransformError(f"cannot convert {value!r} to boolean")
        elif name == "parse_date":
            value = value if not isinstance(value, str) else _parse_date(value)
            if hasattr(value, "strftime"):
                value = value.strftime("%Y-%m-%d")
        elif name == "parse_datetime":
            value = value if not isinstance(value, str) else _parse_datetime(value)
            if hasattr(value, "strftime"):
                value = _fmt_dt(value)
        else:
            raise TransformError(f"unknown transform: {name}")
    return value


def _canonical(value, family: str) -> str:
    if value is None:
        return "<NULL>"
    if family == "bool":
        if isinstance(value, (bytes, memoryview)):
            return "1" if value and int.from_bytes(bytes(value), "big") else "0"
        return "1" if value in (True, 1, "1", "true", "True") else "0"
    if family == "int" and isinstance(value, (bytes, memoryview)):
        # MySQL BIT reads back as bytes; the same value bound as an int
        # elsewhere must canonicalize identically.
        return str(int.from_bytes(bytes(value), "big")) if value else "0"
    if isinstance(value, Decimal):
        # PostgreSQL NUMERIC reads back as Decimal('2.50') while the same
        # value in a REAL/DOUBLE column is float 2.5; normalize both to
        # the same spelling or cross-dialect checksums never match.
        return format(value.normalize(), "f")
    if isinstance(value, float):
        return f"{value:.6f}".rstrip("0").rstrip(".")
    if isinstance(value, (bytes, memoryview)):
        return bytes(value).hex()
    if hasattr(value, "strftime"):
        return _fmt_dt(value) if family == "datetime" else value.strftime("%Y-%m-%d")
    return str(value)


def checksum_rows(rows: list[tuple], families: list[str]) -> str:
    canonical = sorted(
        "|".join(_canonical(v, families[i]) for i, v in enumerate(row)) for row in rows
    )
    return hashlib.sha256("\n".join(canonical).encode()).hexdigest()


def _coerce_for_target(value, family: str, dialect: str | None):
    """Normalize a converted value into what the target driver binds
    natively. PostgreSQL/MySQL drivers accept date/datetime/Decimal/
    bytes objects as-is; sqlite3 does not (its date/datetime adapters
    are deprecated), so for a SQLite target dates become ISO strings
    and Decimals become floats. memoryview (psycopg2's bytea type)
    becomes bytes everywhere."""
    if isinstance(value, memoryview):
        value = value.tobytes()
    if family in ("int", "bool") and isinstance(value, bytes):
        # A MySQL BIT value headed for a numeric/boolean column: bind
        # the integer, not the raw bytes (SQLite would store a blob).
        value = int.from_bytes(value, "big") if value else 0
        if family == "bool":
            value = bool(value)
    if dialect != "sqlite" or value is None:
        return value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return _fmt_dt(value)
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    return value


def _db_error_kind(exc: Exception) -> str | None:
    """Classify a driver error without importing the driver: SQLSTATE
    class 23 = integrity constraint violation, 22 = data exception
    (value does not fit the column), 42 = syntax/access rule violation
    (the plan's table/column definitions do not match the database),
    08 = connection failure. Falls back to DB-API class names for
    drivers without SQLSTATEs."""
    sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
    if sqlstate:
        prefix = str(sqlstate)[:2]
        if prefix == "23":
            return "integrity"
        if prefix == "22":
            return "data"
        if prefix == "42":
            return "schema"
        if prefix == "08":
            return "connection"
        # MySQL 8 reports CHECK constraint violations with the generic
        # SQLSTATE HY000 (MariaDB uses 23000, PostgreSQL 23514), so fall
        # back to the vendor errno: 3819 (MySQL) / 4025 (MariaDB).
        errno = getattr(exc, "errno", None)
        if errno is None and exc.args and isinstance(exc.args[0], int):
            errno = exc.args[0]
        if errno in (3819, 4025):
            return "integrity"
        return None
    name = type(exc).__name__
    if "Integrity" in name or name.endswith("Violation"):
        return "integrity"
    if name == "DataError":
        return "data"
    if name == "ProgrammingError":
        return "schema"
    if name == "OperationalError":
        return "connection"
    return None


def _upsert_sql(tgt: Database, table: str, mappings: list[dict],
                pk_targets: list[str]) -> str:
    """INSERT that updates on primary-key conflict, spelled per dialect.

    SQLite and PostgreSQL share ON CONFLICT ... DO UPDATE with EXCLUDED;
    MySQL/MariaDB use ON DUPLICATE KEY UPDATE with VALUES(). When every
    mapped column is part of the key there is nothing to update, so the
    conflict clause degrades to DO NOTHING / a no-op self-assignment.
    """
    q = tgt.quote
    cols = ", ".join(q(m["target"]) for m in mappings)
    placeholders = ", ".join([tgt.placeholder] * len(mappings))
    base = f"INSERT INTO {q(table)} ({cols}) VALUES ({placeholders})"
    update_cols = [m["target"] for m in mappings if m["target"] not in pk_targets]
    if tgt.dialect == "mysql":
        if not update_cols:
            first = q(pk_targets[0])
            return f"{base} ON DUPLICATE KEY UPDATE {first} = {first}"
        assigns = ", ".join(f"{q(c)} = VALUES({q(c)})" for c in update_cols)
        return f"{base} ON DUPLICATE KEY UPDATE {assigns}"
    conflict = ", ".join(q(c) for c in pk_targets)
    if not update_cols:
        return f"{base} ON CONFLICT ({conflict}) DO NOTHING"
    assigns = ", ".join(f"{q(c)} = EXCLUDED.{q(c)}" for c in update_cols)
    return f"{base} ON CONFLICT ({conflict}) DO UPDATE SET {assigns}"


def migrate(plan: dict, source_conn: str | None = None, target_conn: str | None = None,
            batch_size: int = BATCH_SIZE, dry_run: bool = False,
            replace: bool = False, upsert: bool = False) -> dict:
    """Execute a plan. With dry_run=True, convert and validate every row
    and report what would be written, but write nothing to the target;
    a dry run also works with no target connection at all (schema-file
    plans), so a migration can be pre-flighted before the target exists.
    With replace=True, each target table is cleared (all existing rows
    deleted) before copying, in the same transaction as the inserts, so
    re-running a migration yields the same final state instead of
    appending duplicates. Combined with dry_run=True, replace only
    reports how many existing rows would be cleared. With upsert=True,
    each row is inserted or updated by primary key (the plan's target
    table must declare one); rows already in the target whose keys are
    absent from the source are preserved, and validation checksums
    cover exactly the rows this migration is responsible for. A dry
    run with upsert reports how many rows would be inserted vs updated
    when the target can be read. replace and upsert are mutually
    exclusive: one clears the table, the other merges into it.
    """
    if replace and upsert:
        raise MigrationError(
            "--replace and --upsert cannot be combined: --replace clears "
            "each target table before copying, --upsert merges into the "
            "rows already there. Pick one.")
    src_str = source_conn or plan["source"]["connection"]
    tgt_str = target_conn or plan["target"].get("connection")
    report = {
        "source": src_str,
        "target": tgt_str,
        "plan_mode": plan.get("mode"),
        "dry_run": dry_run,
        "replace": replace,
        "upsert": upsert,
        "tables": [],
    }

    with ExitStack() as stack:
        src = stack.enter_context(Database(src_str))
        tgt = None
        if not (dry_run and not tgt_str):
            tgt = stack.enter_context(Database(tgt_str))
        for table_plan in plan["tables"]:
            report["tables"].append(
                _migrate_table(src, tgt, table_plan, batch_size, dry_run, replace, upsert))
    return report


def _target_row_count(tgt: Database | None, table: str) -> int | None:
    """Existing row count of a target table, or None when there is no
    target connection or the table does not exist yet."""
    if tgt is None or table not in tgt.list_tables():
        return None
    return tgt.query(f"SELECT COUNT(*) FROM {tgt.quote(table)}")[0][0]


def _migrate_table(src: Database, tgt: Database | None, table_plan: dict,
                   batch_size: int, dry_run: bool = False,
                   replace: bool = False, upsert: bool = False) -> dict:
    src_table = table_plan["source_table"]
    tgt_table = table_plan["target_table"]
    mappings = table_plan["columns"]
    tgt_columns = table_plan["target_columns"]
    tgt_meta = {c["name"]: c for c in tgt_columns}
    families = [type_family(tgt_meta[m["target"]]["type"]) for m in mappings]

    pk_targets = [m["target"] for m in mappings if tgt_meta[m["target"]].get("pk")]
    pk_indexes = [i for i, m in enumerate(mappings) if m["target"] in pk_targets]
    if upsert and not pk_targets:
        raise MigrationError(
            f"--upsert needs a primary key to merge on, but the plan's "
            f"target table {tgt_table!r} declares none. Rebuild the plan "
            f"against a target with a primary key, or use a plain "
            f"migration / --replace instead.")

    def pk_key(row) -> tuple:
        # Canonical spellings, so a key read back from the target (int,
        # Decimal, bytes for BIT, ...) matches the converted source row.
        return tuple(_canonical(row[i], families[i]) for i in pk_indexes)

    existing_pk_keys: set[tuple] | None = None
    if upsert:
        if tgt is None:
            existing_pk_keys = None  # schema-file dry run: target unreadable
        elif tgt_table not in tgt.list_tables():
            existing_pk_keys = set()  # table will be created empty
        else:
            pk_cols = ", ".join(tgt.quote(c) for c in pk_targets)
            existing_pk_keys = {
                tuple(_canonical(v, families[i]) for v, i in zip(r, pk_indexes))
                for r in tgt.query(f"SELECT {pk_cols} FROM {tgt.quote(tgt_table)}")
            }

    rows_would_clear = _target_row_count(tgt, tgt_table) if replace else None
    rows_cleared = 0
    if not dry_run:
        try:
            tgt.create_table_if_missing(tgt_table, tgt_columns)
            if replace:
                # Clear first, insert after, one commit at the end: a failed
                # run leaves the previous target contents intact.
                rows_cleared = _target_row_count(tgt, tgt_table) or 0
                tgt.execute(f"DELETE FROM {tgt.quote(tgt_table)}")
        except Exception as exc:
            if _db_error_kind(exc) is None:
                raise
            try:
                tgt._conn.rollback()
            except Exception:
                pass
            raise MigrationError(
                f"could not prepare target table {tgt_table!r}: {exc}. "
                f"Nothing was committed for this table."
            ) from exc

    src_cols = ", ".join(src.quote(m["source"]) for m in mappings)
    insert_sql = None
    if not dry_run:
        if upsert:
            insert_sql = _upsert_sql(tgt, tgt_table, mappings, pk_targets)
        else:
            tgt_cols = ", ".join(tgt.quote(m["target"]) for m in mappings)
            placeholders = ", ".join([tgt.placeholder] * len(mappings))
            insert_sql = f"INSERT INTO {tgt.quote(tgt_table)} ({tgt_cols}) VALUES ({placeholders})"

    rows_read = rows_written = 0
    rejects: list[dict] = []
    accepted_rows: list[tuple] = []

    try:
        cursor = src.execute(f"SELECT {src_cols} FROM {src.quote(src_table)}")
    except Exception as exc:
        if _db_error_kind(exc) is None and type(exc).__name__ != "ProgrammingError":
            raise
        raise MigrationError(
            f"could not read source table {src_table!r}: {exc}. "
            f"Check the plan against the source database (inspect it again)."
        ) from exc
    while True:
        batch = cursor.fetchmany(batch_size)
        if not batch:
            break
        out_batch = []
        for raw in batch:
            rows_read += 1
            try:
                converted = tuple(
                    _coerce_for_target(
                        apply_transforms(raw[i], m.get("transforms", [])),
                        families[i],
                        tgt.dialect if tgt is not None else None,
                    )
                    for i, m in enumerate(mappings)
                )
                for i, m in enumerate(mappings):
                    meta = tgt_meta[m["target"]]
                    if converted[i] is None and meta.get("nullable") is False:
                        raise TransformError(f"column {m['target']} must not be NULL")
                    if upsert and converted[i] is None and i in pk_indexes:
                        raise TransformError(
                            f"primary key column {m['target']} must not be NULL "
                            f"for --upsert")
            except TransformError as exc:
                if len(rejects) < MAX_STORED_REJECTS:
                    rejects.append({"source_row": list(raw), "reason": str(exc)})
                continue
            out_batch.append(converted)
            accepted_rows.append(converted)
        if out_batch and not dry_run:
            tgt_cursor = tgt._conn.cursor()
            try:
                tgt_cursor.executemany(insert_sql, out_batch)
            except Exception as exc:
                # Drivers name these differently (sqlite3/pymysql
                # IntegrityError, psycopg UniqueViolation/NotNullViolation/
                # CheckViolation, data errors like value-too-long); classify
                # by SQLSTATE/class name so no driver import is needed here.
                kind = _db_error_kind(exc)
                if kind is None:
                    raise
                try:
                    tgt._conn.rollback()
                except Exception:
                    pass
                if kind == "integrity":
                    if upsert:
                        hint = ("Primary-key conflicts are merged by "
                                "--upsert, so check the target's other "
                                "unique constraints against the plan.")
                    else:
                        hint = ("If rows already there conflict with this "
                                "migration, re-run with --replace to clear "
                                "the target table first, or with --upsert "
                                "to merge by primary key; otherwise check "
                                "the target constraints against the plan.")
                    raise MigrationError(
                        f"target table {tgt_table!r} rejected the data "
                        f"({exc}). Nothing was committed for this table. "
                        f"{hint}"
                    ) from exc
                if kind == "data":
                    raise MigrationError(
                        f"a value does not fit target table {tgt_table!r} "
                        f"({exc}). Nothing was committed for this table. "
                        f"Check the plan's transforms and target types, or "
                        f"fix the offending source data."
                    ) from exc
                if kind == "schema":
                    raise MigrationError(
                        f"target table {tgt_table!r} does not match the plan "
                        f"({exc}). Nothing was committed for this table. "
                        f"Inspect the target again and rebuild the plan."
                    ) from exc
                raise MigrationError(
                    f"lost the connection to the target while writing "
                    f"{tgt_table!r} ({exc}). Nothing was committed for "
                    f"this table."
                ) from exc
            rows_written += len(out_batch)

    # With --upsert, duplicate primary keys in the source merge last-wins
    # (the upsert statement applies them in order), so the rows this
    # migration is responsible for are the deduplicated set.
    if upsert:
        final_by_pk: dict[tuple, tuple] = {}
        for row in accepted_rows:
            final_by_pk[pk_key(row)] = row
        responsible_rows = list(final_by_pk.values())
    else:
        final_by_pk = {}
        responsible_rows = accepted_rows

    def insert_update_counts():
        if existing_pk_keys is None:
            return None, None
        updated = sum(1 for k in final_by_pk if k in existing_pk_keys)
        return len(final_by_pk) - updated, updated

    expected_checksum = checksum_rows(responsible_rows, families)
    if dry_run:
        # Nothing was written: validate the would-be result only.
        null_counts = {}
        for i, m in enumerate(mappings):
            null_counts[m["target"]] = sum(1 for r in responsible_rows if r[i] is None)
        would_insert, would_update = insert_update_counts() if upsert else (None, None)
        return {
            "source_table": src_table,
            "target_table": tgt_table,
            "dry_run": True,
            "replace": replace,
            "upsert": upsert,
            "rows_cleared": 0,
            "rows_would_clear": rows_would_clear if replace else 0,
            "rows_read": rows_read,
            "rows_written": 0,
            "rows_would_write": len(responsible_rows),
            "rows_would_insert": would_insert,
            "rows_would_update": would_update,
            "rows_rejected": rows_read - len(accepted_rows),
            "rejects": rejects,
            "target_row_count": None,
            "target_null_counts": null_counts,
            "checksum_expected": expected_checksum,
            "checksum_actual": None,
            "checksum_match": None,
        }

    tgt.commit()

    # Validation: read the target back and compare counts + checksum.
    # With --upsert the comparison covers exactly the rows this migration
    # is responsible for; target rows with other keys are preserved and
    # reported separately instead of breaking the checksum.
    tgt_cols = ", ".join(tgt.quote(m["target"]) for m in mappings)
    target_rows = tgt.query(f"SELECT {tgt_cols} FROM {tgt.quote(tgt_table)}")
    if upsert:
        actual_rows = [r for r in target_rows if pk_key(r) in final_by_pk]
    else:
        actual_rows = target_rows
    actual_checksum = checksum_rows(actual_rows, families)

    null_counts = {}
    for i, m in enumerate(mappings):
        null_counts[m["target"]] = sum(1 for r in actual_rows if r[i] is None)

    rows_inserted, rows_updated = insert_update_counts() if upsert else (None, None)
    return {
        "source_table": src_table,
        "target_table": tgt_table,
        "dry_run": False,
        "replace": replace,
        "upsert": upsert,
        "rows_cleared": rows_cleared,
        "rows_would_clear": rows_cleared,
        "rows_read": rows_read,
        "rows_written": rows_written,
        "rows_would_write": rows_written,
        "rows_inserted": rows_inserted,
        "rows_updated": rows_updated,
        "rows_preserved": len(target_rows) - len(actual_rows) if upsert else 0,
        "rows_rejected": rows_read - rows_written,
        "rejects": rejects,
        "target_row_count": len(target_rows),
        "target_null_counts": null_counts,
        "checksum_expected": expected_checksum,
        "checksum_actual": actual_checksum,
        "checksum_match": expected_checksum == actual_checksum
        and len(actual_rows) == len(responsible_rows),
    }


def format_report(report: dict) -> list[str]:
    if report.get("dry_run"):
        target = report["target"] or "(no target connection)"
        lines = [
            f"DRY RUN — no data written: {report['source']} -> {target} "
            f"(plan mode: {report['plan_mode']})"
        ]
        for t in report["tables"]:
            lines.append("")
            lines.append(f"Table {t['source_table']} -> {t['target_table']}")
            lines.append(
                f"  rows read {t['rows_read']}, would write {t['rows_would_write']}, "
                f"rejected {t['rows_rejected']}"
            )
            if t.get("replace"):
                would_clear = t.get("rows_would_clear")
                if would_clear is None:
                    lines.append("  --replace: target table does not exist yet, nothing to clear")
                else:
                    lines.append(f"  --replace: would clear {would_clear} existing target rows")
            if t.get("upsert"):
                if t.get("rows_would_insert") is None:
                    lines.append("  --upsert: target not readable, insert/update split unknown")
                else:
                    lines.append(
                        f"  --upsert: would insert {t['rows_would_insert']}, "
                        f"update {t['rows_would_update']} by primary key; "
                        f"other target rows preserved")
            for r in t["rejects"]:
                lines.append(f"  REJECT {r['source_row']}: {r['reason']}")
            nulls = ", ".join(f"{k}={v}" for k, v in t["target_null_counts"].items())
            lines.append(f"  would-be target null counts: {nulls}")
            lines.append(f"  checksum expected {t['checksum_expected'][:16]}...")
            lines.append("  checksum actual   skipped (dry run)")
            lines.append("  checksum match: SKIPPED (dry run)")
        return lines

    lines = [f"Migration: {report['source']} -> {report['target']} (plan mode: {report['plan_mode']})"]
    for t in report["tables"]:
        lines.append("")
        lines.append(f"Table {t['source_table']} -> {t['target_table']}")
        lines.append(
            f"  rows read {t['rows_read']}, written {t['rows_written']}, "
            f"rejected {t['rows_rejected']}"
        )
        if t.get("replace"):
            lines.append(f"  --replace: cleared {t['rows_cleared']} existing target rows first")
        if t.get("upsert"):
            lines.append(
                f"  --upsert: inserted {t['rows_inserted']}, updated "
                f"{t['rows_updated']} by primary key, preserved "
                f"{t['rows_preserved']} other target rows")
        for r in t["rejects"]:
            lines.append(f"  REJECT {r['source_row']}: {r['reason']}")
        nulls = ", ".join(f"{k}={v}" for k, v in t["target_null_counts"].items())
        lines.append(f"  target null counts: {nulls}")
        lines.append(f"  checksum expected {t['checksum_expected'][:16]}...")
        lines.append(f"  checksum actual   {t['checksum_actual'][:16]}...")
        lines.append(f"  checksum match: {'YES' if t['checksum_match'] else 'NO'}")
    return lines
