"""PostgreSQL integration tests for DataBridge.

Run with a real PostgreSQL server reachable:

    DATABRIDGE_TEST_PG_DSN=postgresql://postgres:postgres@localhost:5432/postgres \
        python tests/test_postgres.py

The DSN points at a maintenance database (used to create/drop scratch
databases named databridge_test_*); the tests never touch other data.
Without the env var every test skips, so the SQLite suite stays the
zero-setup default. Also collectable by pytest.

Requires the psycopg driver (pip install "psycopg[binary]"); psycopg2
works too, mirroring the connector's own fallback.
"""

import json
import os
import sqlite3
import sys
import tempfile
from urllib.parse import urlparse, urlunparse

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "demo"))

import make_demo_db  # noqa: E402
from databridge.cli import main as cli_main  # noqa: E402
from databridge.connectors import Database  # noqa: E402
from databridge.mapping import build_plan_rules  # noqa: E402
from databridge.migrate import MigrationError, migrate  # noqa: E402

try:
    import psycopg as _pg
except ImportError:  # pragma: no cover - exercised only without psycopg3
    try:
        import psycopg2 as _pg  # type: ignore[no-redef]
    except ImportError:
        _pg = None


def _base_dsn():
    dsn = os.environ.get("DATABRIDGE_TEST_PG_DSN")
    if not dsn or _pg is None:
        try:
            import pytest

            pytest.skip("DATABRIDGE_TEST_PG_DSN not set or no psycopg driver")
        except ImportError:
            pass
        return None
    return dsn


def _scratch_dsn(base: str, name: str) -> str:
    parsed = urlparse(base)
    return urlunparse(parsed._replace(path=f"/{name}"))


def _fresh_db(base: str, name: str) -> str:
    with _pg.connect(base, autocommit=True) as conn:
        conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        conn.execute(f'CREATE DATABASE "{name}"')
    return _scratch_dsn(base, name)


def _drop_db(base: str, name: str) -> None:
    with _pg.connect(base, autocommit=True) as conn:
        conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


def _exec(dsn: str, sql: str, params=()) -> None:
    with _pg.connect(dsn, autocommit=True) as conn:
        conn.cursor().execute(sql, params)


def _query(dsn: str, sql: str, params=()) -> list:
    with _pg.connect(dsn, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur.fetchall()


def _make_source(dsn: str) -> None:
    """Messy text users (demo data) + native-typed events + composite-PK
    and mixed-case tables: the shapes that broke before real-server tests."""
    with _pg.connect(dsn, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE users (
                id INTEGER PRIMARY KEY, full_name TEXT, e_mail TEXT,
                user_age TEXT, signup_date TEXT, is_active TEXT, balance TEXT
            );
            CREATE TABLE events (
                event_id BIGINT PRIMARY KEY, happened_at TIMESTAMP,
                event_date DATE, amount NUMERIC(12,2),
                ratio DOUBLE PRECISION, flag BOOLEAN, payload BYTEA,
                note TEXT, score INTEGER
            );
            CREATE TABLE order_items (
                order_id INTEGER, line_no INTEGER, "order" INTEGER,
                qty INTEGER, PRIMARY KEY (order_id, line_no)
            );
            CREATE TABLE "UserNotes" ("NoteId" INTEGER PRIMARY KEY, "BodyText" TEXT);
            """
        )
        cur.executemany("INSERT INTO users VALUES (%s,%s,%s,%s,%s,%s,%s)", make_demo_db.USERS)
        cur.executemany(
            "INSERT INTO events VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            [
                (1, "2024-01-05 10:30:00", "2024-01-05", "1234.50", 0.5, True, b"\x00\x01\xff", "hello", 7),
                (2, "2024-02-01 08:00:00", "2024-02-01", "2.50", 2.675, False, b"abc", None, None),
                (3, "2024-03-15 23:59:59", "2024-03-15", "100.00", 1.0, True, b"", "  spaced  ", 42),
            ],
        )
        cur.executemany(
            "INSERT INTO order_items VALUES (%s,%s,%s,%s)",
            [(1, 1, 10, 2), (1, 2, 11, 1), (2, 1, 12, 5)],
        )
        cur.executemany('INSERT INTO "UserNotes" VALUES (%s,%s)', [(1, "first"), (2, "second")])


def _make_target(dsn: str, check_qty: bool = False) -> None:
    with _pg.connect(dsn, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE users (
                id BIGINT PRIMARY KEY, full_name TEXT, email TEXT,
                age BIGINT, signup_date DATE, is_active BOOLEAN,
                balance DOUBLE PRECISION
            );
            CREATE TABLE events (
                event_id BIGINT PRIMARY KEY, happened_at TIMESTAMP,
                event_date DATE, amount NUMERIC(12,2),
                ratio DOUBLE PRECISION, flag BOOLEAN, payload BYTEA,
                note TEXT, score BIGINT
            );
            CREATE TABLE order_items (
                order_id BIGINT, line_no BIGINT, "order" BIGINT,
                qty BIGINT, PRIMARY KEY (order_id, line_no)
            );
            CREATE TABLE "UserNotes" ("NoteId" BIGINT PRIMARY KEY, "BodyText" TEXT);
            """
        )
        if check_qty:
            cur.execute("ALTER TABLE order_items ADD CONSTRAINT qty_positive CHECK (qty > 0)")


def _plan(src_dsn: str, tgt_dsn: str) -> dict:
    with Database(src_dsn) as db:
        src_profile = db.inspect()
    with Database(tgt_dsn) as db:
        tgt_profile = db.inspect()
    return build_plan_rules(src_profile, tgt_profile)


def test_pg_end_to_end():
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")
    try:
        _make_source(src)
        _make_target(tgt)
        with Database(src) as db:
            profile = db.inspect()
        assert "UserNotes" in {t["name"] for t in profile["tables"]}
        report = migrate(_plan(src, tgt))
        by_table = {t["target_table"]: t for t in report["tables"]}
        assert by_table["users"]["rows_written"] == 11
        assert by_table["users"]["rows_rejected"] == 1  # age = "unknown"
        assert by_table["events"]["rows_written"] == 3
        assert by_table["order_items"]["rows_written"] == 3
        assert by_table["UserNotes"]["rows_written"] == 2
        for table in report["tables"]:
            assert table["checksum_match"] is True, table["target_table"]
        alice = _query(tgt, "SELECT email, age, is_active, balance FROM users WHERE id = 1")[0]
        assert alice == ("alice.chen@example.com", 29, True, 1234.56)
        event = _query(tgt, "SELECT amount, flag, payload FROM events WHERE event_id = 1")[0]
        assert str(event[0]) == "1234.50" and event[1] is True and bytes(event[2]) == b"\x00\x01\xff"
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_pg_dry_run_and_replace():
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")
    try:
        _make_source(src)
        _make_target(tgt)
        plan = _plan(src, tgt)
        with tempfile.TemporaryDirectory() as tmp:
            plan_path = os.path.join(tmp, "plan.json")
            with open(plan_path, "w", encoding="utf-8") as fh:
                json.dump(plan, fh)
            # Demo data has one unconvertible row: pre-flight fails, writes nothing.
            assert cli_main(["migrate", "--plan", plan_path, "--dry-run"]) == 1
            assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 0

        first = migrate(plan)
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 11

        # Plain re-run collides with the primary keys: clean error, no change.
        try:
            migrate(plan)
            raise AssertionError("plain re-run should have raised MigrationError")
        except MigrationError as exc:
            assert "--replace" in str(exc)
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 11

        dry = migrate(plan, dry_run=True, replace=True)
        by_table = {t["target_table"]: t for t in dry["tables"]}
        assert by_table["users"]["rows_would_clear"] == 11
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 11

        again = migrate(plan, replace=True)
        by_table = {t["target_table"]: t for t in again["tables"]}
        assert by_table["users"]["rows_cleared"] == 11
        assert by_table["users"]["checksum_match"] is True
        first_by_table = {t["target_table"]: t for t in first["tables"]}
        assert (by_table["users"]["checksum_actual"]
                == first_by_table["users"]["checksum_actual"])
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_pg_upsert_merges_and_preserves():
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")
    try:
        _make_source(src)
        _make_target(tgt)
        plan = _plan(src, tgt)
        migrate(plan)
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 11

        # A target-only row must survive; a changed source row must update.
        _exec(tgt, "INSERT INTO users (id, full_name) VALUES (999, 'Target Only')")
        _exec(src, "UPDATE users SET full_name = 'Alice Updated' WHERE id = 1")

        dry = migrate(plan, dry_run=True, upsert=True)
        by_table = {t["target_table"]: t for t in dry["tables"]}
        assert by_table["users"]["rows_would_update"] == 11
        assert by_table["users"]["rows_would_insert"] == 0
        assert _query(tgt, "SELECT full_name FROM users WHERE id = 1")[0][0] != "Alice Updated"

        merged = migrate(plan, upsert=True)
        by_table = {t["target_table"]: t for t in merged["tables"]}
        assert by_table["users"]["rows_updated"] == 11
        assert by_table["users"]["rows_inserted"] == 0
        assert by_table["users"]["rows_preserved"] == 1
        assert by_table["users"]["checksum_match"] is True
        # Composite primary keys merge too.
        assert by_table["order_items"]["rows_updated"] == 3
        assert by_table["order_items"]["checksum_match"] is True
        assert _query(tgt, "SELECT full_name FROM users WHERE id = 1")[0][0] == "Alice Updated"
        assert _query(tgt, "SELECT full_name FROM users WHERE id = 999")[0][0] == "Target Only"
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 12
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_pg_replace_is_atomic_on_failure():
    """A CHECK violation mid-replace must leave the previous target
    contents intact (DELETE and inserts share one transaction)."""
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")
    try:
        _make_source(src)
        _make_target(tgt, check_qty=True)
        plan = _plan(src, tgt)
        migrate(plan)
        assert _query(tgt, "SELECT COUNT(*) FROM order_items")[0][0] == 3

        _exec(src, "UPDATE order_items SET qty = -5 WHERE order_id = 2")
        try:
            migrate(plan, replace=True)
            raise AssertionError("poisoned replace should have failed")
        except MigrationError:
            pass
        assert _query(tgt, "SELECT COUNT(*) FROM order_items")[0][0] == 3
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 11
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_sqlite_to_pg_and_pg_to_sqlite():
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")
    try:
        _make_source(src)
        _make_target(tgt)
        _exec(
            tgt,
            """CREATE TABLE orders (
                order_id BIGINT PRIMARY KEY, user_id BIGINT, product TEXT,
                qty BIGINT, price DOUBLE PRECISION, ordered_at TIMESTAMP,
                status TEXT)""",
        )
        with tempfile.TemporaryDirectory() as tmp:
            lite_src = os.path.join(tmp, "source.db")
            make_demo_db.make_source(lite_src)
            report = migrate(_plan(f"sqlite:///{lite_src}", tgt))
            by_table = {t["target_table"]: t for t in report["tables"]}
            assert by_table["users"]["rows_written"] == 11
            assert by_table["users"]["checksum_match"] is True
            assert by_table["orders"]["rows_written"] == 15
            assert by_table["orders"]["checksum_match"] is True

            # Back the other way: NUMERIC/BOOLEAN/DATE/TIMESTAMP/BYTEA must
            # canonicalize identically on both sides of the checksum.
            lite_tgt = os.path.join(tmp, "target.db")
            conn = sqlite3.connect(lite_tgt)
            conn.executescript(
                """
                CREATE TABLE users (id INTEGER PRIMARY KEY, full_name TEXT,
                    email TEXT, age INTEGER, signup_date DATE,
                    is_active BOOLEAN, balance REAL);
                CREATE TABLE events (event_id INTEGER PRIMARY KEY,
                    happened_at DATETIME, event_date DATE, amount REAL,
                    ratio REAL, flag BOOLEAN, payload BLOB, note TEXT,
                    score INTEGER);
                CREATE TABLE order_items (order_id INTEGER, line_no INTEGER,
                    "order" INTEGER, qty INTEGER,
                    PRIMARY KEY (order_id, line_no));
                CREATE TABLE "UserNotes" ("NoteId" INTEGER PRIMARY KEY,
                    "BodyText" TEXT);
                """
            )
            conn.commit()
            conn.close()
            report = migrate(_plan(src, f"sqlite:///{lite_tgt}"))
            for table in report["tables"]:
                assert table["checksum_match"] is True, table["target_table"]
            conn = sqlite3.connect(lite_tgt)
            row = conn.execute(
                "SELECT amount, flag, event_date, payload FROM events WHERE event_id = 1"
            ).fetchone()
            conn.close()
            assert row == (1234.5, 1, "2024-01-05", b"\x00\x01\xff")
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_pg_schema_file_plan_creates_tables():
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")  # completely empty database
    try:
        _make_source(src)
        schema = {"tables": [
            {"name": "users", "columns": [
                {"name": "id", "type": "BIGINT", "pk": True, "nullable": False},
                {"name": "full_name", "type": "TEXT"},
                {"name": "email", "type": "TEXT"},
                {"name": "age", "type": "BIGINT"},
                {"name": "signup_date", "type": "DATE"},
                {"name": "is_active", "type": "BOOLEAN"},
                {"name": "balance", "type": "DOUBLE PRECISION"}]},
            {"name": "order_items", "columns": [
                {"name": "order_id", "type": "BIGINT", "pk": True, "nullable": False},
                {"name": "line_no", "type": "BIGINT", "pk": True, "nullable": False},
                {"name": "order", "type": "BIGINT"},
                {"name": "qty", "type": "BIGINT"}]},
        ]}
        with tempfile.TemporaryDirectory() as tmp:
            schema_path = os.path.join(tmp, "schema.json")
            plan_path = os.path.join(tmp, "plan.json")
            with open(schema_path, "w", encoding="utf-8") as fh:
                json.dump(schema, fh)
            assert cli_main(["plan", "--from", src, "--to", schema_path,
                             "--out", plan_path]) == 0
            assert cli_main(["migrate", "--plan", plan_path, "--to", tgt]) == 0
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 11
        assert _query(tgt, "SELECT COUNT(*) FROM order_items")[0][0] == 3
        pk_count = _query(
            tgt,
            """SELECT COUNT(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid
               WHERE c.relname = 'order_items' AND i.indisprimary""",
        )[0][0]
        assert pk_count == 1  # composite PK created as one table constraint
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_pg_clean_errors():
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")
    try:
        _make_source(src)
        _make_target(tgt)
        _exec(tgt, "INSERT INTO users VALUES (1,'Someone Else','x@y.z',99,'2020-01-01',true,0)")
        plan = _plan(src, tgt)
        try:
            migrate(plan)
            raise AssertionError("conflicting pre-existing row should fail")
        except MigrationError:
            pass
        assert _query(tgt, "SELECT full_name FROM users WHERE id = 1")[0][0] == "Someone Else"
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 1

        # Unreachable server: clean exit 2, not a driver traceback.
        parsed = urlparse(base)
        bad = urlunparse(parsed._replace(netloc=f"{parsed.username}:x@127.0.0.1:5999"))
        assert cli_main(["inspect", f"{bad}/nope"]) == 2
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


if __name__ == "__main__":
    if _base_dsn() is None:
        print("SKIP PostgreSQL integration tests (DATABRIDGE_TEST_PG_DSN not set)")
        raise SystemExit(0)
    test_pg_end_to_end()
    print("PASS test_pg_end_to_end")
    test_pg_dry_run_and_replace()
    print("PASS test_pg_dry_run_and_replace")
    test_pg_upsert_merges_and_preserves()
    print("PASS test_pg_upsert_merges_and_preserves")
    test_pg_replace_is_atomic_on_failure()
    print("PASS test_pg_replace_is_atomic_on_failure")
    test_sqlite_to_pg_and_pg_to_sqlite()
    print("PASS test_sqlite_to_pg_and_pg_to_sqlite")
    test_pg_schema_file_plan_creates_tables()
    print("PASS test_pg_schema_file_plan_creates_tables")
    test_pg_clean_errors()
    print("PASS test_pg_clean_errors")
    print("\nAll PostgreSQL integration tests passed.")
