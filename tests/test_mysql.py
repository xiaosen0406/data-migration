"""MySQL integration tests for DataBridge.

Run with a real MySQL (or MariaDB) server reachable:

    DATABRIDGE_TEST_MYSQL_DSN=mysql://root:root@127.0.0.1:3306/mysql \\
        python tests/test_mysql.py

The DSN points at a maintenance database (used to create/drop scratch
databases named databridge_test_*); the tests never touch other data.
Without the env var every test skips, so the SQLite suite stays the
zero-setup default. Also collectable by pytest.

Requires the pymysql driver (pip install "pymysql[rsa]" — the rsa extra
is needed for MySQL 8 caching_sha2_password authentication).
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
    import pymysql as _my
except ImportError:  # pragma: no cover - exercised only without pymysql
    _my = None


def _base_dsn():
    dsn = os.environ.get("DATABRIDGE_TEST_MYSQL_DSN")
    if not dsn or _my is None:
        try:
            import pytest

            pytest.skip("DATABRIDGE_TEST_MYSQL_DSN not set or no pymysql driver")
        except ImportError:
            pass
        return None
    return dsn


def _connect(dsn: str):
    parsed = urlparse(dsn)
    return _my.connect(
        host=parsed.hostname or "localhost",
        port=parsed.port or 3306,
        user=parsed.username or "",
        password=parsed.password or "",
        database=parsed.path.lstrip("/") or None,
        autocommit=True,
    )


def _scratch_dsn(base: str, name: str) -> str:
    parsed = urlparse(base)
    return urlunparse(parsed._replace(path=f"/{name}"))


def _fresh_db(base: str, name: str) -> str:
    with _connect(base) as conn:
        cur = conn.cursor()
        cur.execute(f"DROP DATABASE IF EXISTS `{name}`")
        cur.execute(f"CREATE DATABASE `{name}`")
    return _scratch_dsn(base, name)


def _drop_db(base: str, name: str) -> None:
    with _connect(base) as conn:
        conn.cursor().execute(f"DROP DATABASE IF EXISTS `{name}`")


def _exec(dsn: str, sql: str, params=()) -> None:
    with _connect(dsn) as conn:
        conn.cursor().execute(sql, params)


def _query(dsn: str, sql: str, params=()) -> list:
    with _connect(dsn) as conn:
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur.fetchall()



def _exec_script(dsn: str, script: str) -> None:
    """pymysql refuses multi-statement execute(); run statements one by one."""
    with _connect(dsn) as conn:
        cur = conn.cursor()
        for stmt in script.split(";"):
            if stmt.strip():
                cur.execute(stmt)

def _make_source(dsn: str) -> None:
    """Messy text users (demo data) + native-typed events + composite-PK
    and mixed-case tables, plus a view that inspect must not mistake
    for a table: the shapes that broke before real-server tests."""
    _exec_script(
        dsn,
        """
            CREATE TABLE users (
                id BIGINT PRIMARY KEY, full_name VARCHAR(100), e_mail VARCHAR(100),
                user_age VARCHAR(20), signup_date VARCHAR(20), is_active VARCHAR(10),
                balance VARCHAR(30)
            );
            CREATE TABLE events (
                event_id BIGINT PRIMARY KEY, happened_at DATETIME(6),
                event_date DATE, amount DECIMAL(12,2),
                ratio DOUBLE, flag TINYINT(1), flag_bit BIT(1), payload BLOB,
                note TEXT, score INT
            );
            CREATE TABLE order_items (
                order_id INT, line_no INT, `order` INT,
                qty INT, PRIMARY KEY (order_id, line_no)
            );
            CREATE TABLE `UserNotes` (`NoteId` INT PRIMARY KEY, `BodyText` VARCHAR(200));
            CREATE VIEW v_users AS SELECT id, full_name FROM users;
            """,
    )
    with _connect(dsn) as conn:
        cur = conn.cursor()
        cur.executemany(
            "INSERT INTO users VALUES (%s,%s,%s,%s,%s,%s,%s)", make_demo_db.USERS
        )
        cur.executemany(
            "INSERT INTO events VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            [
                (1, "2024-01-05 10:30:00.123456", "2024-01-05", "1234.50", 0.5, 1, 1, b"\x00\x01\xff", "hello", 7),
                (2, "2024-02-01 08:00:00", "2024-02-01", "2.50", 2.675, 0, 0, b"abc", None, None),
                (3, "2024-03-15 23:59:59", "2024-03-15", "100.00", 1.0, 1, 1, b"", "  spaced  ", 42),
            ],
        )
        cur.executemany(
            "INSERT INTO order_items VALUES (%s,%s,%s,%s)",
            [(1, 1, 10, 2), (1, 2, 11, 1), (2, 1, 12, 5)],
        )
        cur.executemany("INSERT INTO `UserNotes` VALUES (%s,%s)", [(1, "first"), (2, "second")])


def _make_target(dsn: str, check_qty: bool = False) -> None:
    _exec_script(
        dsn,
        """
            CREATE TABLE users (
                id BIGINT PRIMARY KEY, full_name VARCHAR(100), email VARCHAR(100),
                age BIGINT, signup_date DATE, is_active BOOLEAN,
                balance DOUBLE
            );
            CREATE TABLE events (
                event_id BIGINT PRIMARY KEY, happened_at DATETIME(6),
                event_date DATE, amount DECIMAL(12,2),
                ratio DOUBLE, flag BOOLEAN, flag_bit BIT(1), payload BLOB,
                note TEXT, score BIGINT
            );
            CREATE TABLE order_items (
                order_id BIGINT, line_no BIGINT, `order` BIGINT,
                qty BIGINT, PRIMARY KEY (order_id, line_no)
            );
            CREATE TABLE `UserNotes` (`NoteId` BIGINT PRIMARY KEY, `BodyText` VARCHAR(200));
            """,
    )
    if check_qty:
        _exec(dsn, "ALTER TABLE order_items ADD CONSTRAINT qty_positive CHECK (qty > 0)")


def _plan(src_dsn: str, tgt_dsn: str) -> dict:
    with Database(src_dsn) as db:
        src_profile = db.inspect()
    with Database(tgt_dsn) as db:
        tgt_profile = db.inspect()
    return build_plan_rules(src_profile, tgt_profile)


def test_mysql_end_to_end():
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
        names = {t["name"] for t in profile["tables"]}
        assert "UserNotes" in names
        assert "v_users" not in names  # views are not migratable tables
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
        assert alice == ("alice.chen@example.com", 29, 1, 1234.56)
        event = _query(
            tgt,
            "SELECT amount, flag, flag_bit, payload, happened_at FROM events WHERE event_id = 1",
        )[0]
        assert str(event[0]) == "1234.50" and event[1] == 1
        assert event[2] in (1, b"\x01") and bytes(event[3]) == b"\x00\x01\xff"
        assert event[4].microsecond == 123456  # DATETIME(6) survives the trip
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_mysql_dry_run_and_replace():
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
        assert (
            by_table["users"]["checksum_actual"]
            == first_by_table["users"]["checksum_actual"]
        )
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_mysql_upsert_merges_and_preserves():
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


def test_mysql_replace_is_atomic_on_failure():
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


def test_sqlite_to_mysql_and_mysql_to_sqlite():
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
                order_id BIGINT PRIMARY KEY, user_id BIGINT, product VARCHAR(100),
                qty BIGINT, price DOUBLE, ordered_at DATETIME,
                status VARCHAR(50))""",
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

            # Back the other way: DECIMAL/TINYINT/DATE/DATETIME/BLOB must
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
                    ratio REAL, flag BOOLEAN, flag_bit INTEGER, payload BLOB,
                    note TEXT, score INTEGER);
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


def test_mysql_schema_file_plan_creates_tables():
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")  # completely empty database
    try:
        _make_source(src)
        _exec(src, "CREATE TABLE tags (name VARCHAR(50) PRIMARY KEY, label VARCHAR(50))")
        _exec(src, "INSERT INTO tags VALUES ('alpha', 'A'), ('beta', 'B')")
        schema = {"tables": [
            {"name": "users", "columns": [
                {"name": "id", "type": "BIGINT", "pk": True, "nullable": False},
                {"name": "full_name", "type": "TEXT"},
                {"name": "email", "type": "TEXT"},
                {"name": "age", "type": "BIGINT"},
                {"name": "signup_date", "type": "DATE"},
                {"name": "is_active", "type": "BOOLEAN"},
                {"name": "balance", "type": "DOUBLE"}]},
            {"name": "order_items", "columns": [
                {"name": "order_id", "type": "BIGINT", "pk": True, "nullable": False},
                {"name": "line_no", "type": "BIGINT", "pk": True, "nullable": False},
                {"name": "order", "type": "BIGINT"},
                {"name": "qty", "type": "BIGINT"}]},
            # A TEXT primary key: MySQL cannot index TEXT without a key
            # length, so table creation must spell it VARCHAR instead.
            {"name": "tags", "columns": [
                {"name": "name", "type": "TEXT", "pk": True, "nullable": False},
                {"name": "label", "type": "TEXT"}]},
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
        assert _query(tgt, "SELECT COUNT(*) FROM tags")[0][0] == 2
        pk_cols = _query(
            tgt,
            """SELECT COUNT(*) FROM information_schema.key_column_usage
               WHERE table_schema = DATABASE() AND table_name = 'order_items'
                 AND constraint_name = 'PRIMARY'""",
        )[0][0]
        assert pk_cols == 2  # composite PK created as one table constraint
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_mysql_large_batch():
    """More rows than one batch (500): batching + executemany against a
    real server, with DATETIME(6) microseconds intact."""
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")
    try:
        _exec(src, "CREATE TABLE big (id BIGINT PRIMARY KEY, label VARCHAR(50),"
                   " val DECIMAL(10,2), ts DATETIME(6))")
        _exec(tgt, "CREATE TABLE big (id BIGINT PRIMARY KEY, label VARCHAR(50),"
                   " val DECIMAL(10,2), ts DATETIME(6))")
        rows = [
            (i, f"row-{i}", f"{i}.25", f"2024-01-01 00:00:{i % 60:02d}.{i:06d}")
            for i in range(1, 1201)
        ]
        with _connect(src) as conn:
            conn.cursor().executemany("INSERT INTO big VALUES (%s,%s,%s,%s)", rows)
        report = migrate(_plan(src, tgt))
        table = report["tables"][0]
        assert table["rows_written"] == 1200
        assert table["checksum_match"] is True
        ts = _query(tgt, "SELECT ts FROM big WHERE id = 1234 - 1000")[0][0]
        assert ts.microsecond == 234
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


def test_mysql_clean_errors():
    base = _base_dsn()
    if base is None:
        return
    src = _fresh_db(base, "databridge_test_src")
    tgt = _fresh_db(base, "databridge_test_tgt")
    try:
        _make_source(src)
        _make_target(tgt)
        _exec(tgt, "INSERT INTO users VALUES (1,'Someone Else','x@y.z',99,'2020-01-01',1,0)")
        plan = _plan(src, tgt)
        try:
            migrate(plan)
            raise AssertionError("conflicting pre-existing row should fail")
        except MigrationError:
            pass
        assert _query(tgt, "SELECT full_name FROM users WHERE id = 1")[0][0] == "Someone Else"
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 1

        # A value too long for the target column: clean data error in
        # strict mode, not a driver traceback, and nothing committed.
        _exec(tgt, "DELETE FROM users")
        _exec(tgt, "ALTER TABLE users MODIFY full_name VARCHAR(5)")
        try:
            migrate(plan)
            raise AssertionError("over-long value should fail")
        except MigrationError as exc:
            assert "does not fit" in str(exc)
        assert _query(tgt, "SELECT COUNT(*) FROM users")[0][0] == 0

        # Unreachable server: clean exit 2, not a driver traceback.
        parsed = urlparse(base)
        bad = urlunparse(parsed._replace(netloc=f"{parsed.username}:x@127.0.0.1:5999"))
        assert cli_main(["inspect", f"{bad}/nope"]) == 2
    finally:
        _drop_db(base, "databridge_test_src")
        _drop_db(base, "databridge_test_tgt")


if __name__ == "__main__":
    if _base_dsn() is None:
        print("SKIP MySQL integration tests (DATABRIDGE_TEST_MYSQL_DSN not set)")
        raise SystemExit(0)
    test_mysql_end_to_end()
    print("PASS test_mysql_end_to_end")
    test_mysql_dry_run_and_replace()
    print("PASS test_mysql_dry_run_and_replace")
    test_mysql_upsert_merges_and_preserves()
    print("PASS test_mysql_upsert_merges_and_preserves")
    test_mysql_replace_is_atomic_on_failure()
    print("PASS test_mysql_replace_is_atomic_on_failure")
    test_sqlite_to_mysql_and_mysql_to_sqlite()
    print("PASS test_sqlite_to_mysql_and_mysql_to_sqlite")
    test_mysql_schema_file_plan_creates_tables()
    print("PASS test_mysql_schema_file_plan_creates_tables")
    test_mysql_large_batch()
    print("PASS test_mysql_large_batch")
    test_mysql_clean_errors()
    print("PASS test_mysql_clean_errors")
    print("\nAll MySQL integration tests passed.")
