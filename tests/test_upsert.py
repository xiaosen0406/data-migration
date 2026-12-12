"""DataBridge --upsert tests (SQLite). Run with: python tests/test_upsert.py
(Also collectable by pytest: every check is a test_* function.)
"""

import os
import sqlite3
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from databridge.connectors import Database  # noqa: E402
from databridge.mapping import build_plan_rules  # noqa: E402
from databridge.migrate import MigrationError, migrate  # noqa: E402


def _make_dbs(tmpdir: str, source_rows, target_rows, pk=True):
    src = os.path.join(tmpdir, "source.db")
    tgt = os.path.join(tmpdir, "target.db")
    pk_sql = "PRIMARY KEY" if pk else ""
    conn = sqlite3.connect(src)
    conn.execute(f"CREATE TABLE items (id INTEGER {pk_sql}, name TEXT, qty INTEGER)")
    conn.executemany("INSERT INTO items VALUES (?, ?, ?)", source_rows)
    conn.commit()
    conn.close()
    conn = sqlite3.connect(tgt)
    conn.execute(f"CREATE TABLE items (id INTEGER {pk_sql}, name TEXT, qty INTEGER)")
    conn.executemany("INSERT INTO items VALUES (?, ?, ?)", target_rows)
    conn.commit()
    conn.close()
    with Database(f"sqlite:///{src}") as db:
        src_profile = db.inspect()
    with Database(f"sqlite:///{tgt}") as db:
        tgt_profile = db.inspect()
    plan = build_plan_rules(src_profile, tgt_profile)
    return plan, tgt


def _rows(tgt):
    conn = sqlite3.connect(tgt)
    rows = conn.execute("SELECT id, name, qty FROM items ORDER BY id").fetchall()
    conn.close()
    return rows


def test_upsert_inserts_updates_and_preserves():
    with tempfile.TemporaryDirectory() as tmp:
        plan, tgt = _make_dbs(
            tmp,
            source_rows=[(1, "apple", 10), (2, "banana", 5)],
            target_rows=[(1, "apple-old", 1), (3, "cherry", 7)],
        )
        report = migrate(plan, upsert=True)
        table = report["tables"][0]
        assert table["rows_inserted"] == 1, table
        assert table["rows_updated"] == 1, table
        assert table["rows_preserved"] == 1, table
        assert table["checksum_match"] is True, table
        assert table["target_row_count"] == 3, table
        assert _rows(tgt) == [(1, "apple", 10), (2, "banana", 5), (3, "cherry", 7)]


def test_upsert_rerun_is_idempotent():
    with tempfile.TemporaryDirectory() as tmp:
        plan, tgt = _make_dbs(
            tmp,
            source_rows=[(1, "apple", 10), (2, "banana", 5)],
            target_rows=[],
        )
        first = migrate(plan, upsert=True)["tables"][0]
        assert first["rows_inserted"] == 2 and first["rows_updated"] == 0, first
        second = migrate(plan, upsert=True)["tables"][0]
        assert second["rows_inserted"] == 0 and second["rows_updated"] == 2, second
        assert second["checksum_match"] is True, second
        assert _rows(tgt) == [(1, "apple", 10), (2, "banana", 5)]


def test_upsert_dry_run_reports_insert_update_split():
    with tempfile.TemporaryDirectory() as tmp:
        plan, tgt = _make_dbs(
            tmp,
            source_rows=[(1, "apple", 10), (2, "banana", 5)],
            target_rows=[(2, "banana-old", 1)],
        )
        table = migrate(plan, upsert=True, dry_run=True)["tables"][0]
        assert table["rows_would_insert"] == 1, table
        assert table["rows_would_update"] == 1, table
        assert table["rows_written"] == 0, table
        assert _rows(tgt) == [(2, "banana-old", 1)]  # untouched


def test_upsert_duplicate_source_keys_last_wins():
    with tempfile.TemporaryDirectory() as tmp:
        plan, tgt = _make_dbs(
            tmp,
            source_rows=[(1, "first", 1), (1, "second", 2)],
            target_rows=[],
            pk=False,  # source may hold duplicates; target gets the key
        )
        # Give the target a real primary key by rebuilding the plan
        # against a keyed target profile.
        conn = sqlite3.connect(tgt)
        conn.execute("DROP TABLE items")
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)")
        conn.commit()
        conn.close()
        with Database(f"sqlite:///{tgt}") as db:
            tgt_profile = db.inspect()
        src = os.path.join(tmp, "source.db")
        with Database(f"sqlite:///{src}") as db:
            src_profile = db.inspect()
        plan = build_plan_rules(src_profile, tgt_profile)
        table = migrate(plan, upsert=True)["tables"][0]
        assert table["checksum_match"] is True, table
        assert _rows(tgt) == [(1, "second", 2)]


def test_upsert_requires_primary_key():
    with tempfile.TemporaryDirectory() as tmp:
        plan, _ = _make_dbs(
            tmp,
            source_rows=[(1, "apple", 10)],
            target_rows=[],
            pk=False,
        )
        try:
            migrate(plan, upsert=True)
        except MigrationError as exc:
            assert "primary key" in str(exc), exc
        else:
            raise AssertionError("upsert without a primary key must fail")


def test_upsert_and_replace_are_mutually_exclusive():
    with tempfile.TemporaryDirectory() as tmp:
        plan, _ = _make_dbs(tmp, source_rows=[(1, "apple", 10)], target_rows=[])
        try:
            migrate(plan, upsert=True, replace=True)
        except MigrationError as exc:
            assert "cannot be combined" in str(exc), exc
        else:
            raise AssertionError("--replace + --upsert must fail")


def test_upsert_null_primary_key_is_rejected_not_crashed():
    with tempfile.TemporaryDirectory() as tmp:
        plan, tgt = _make_dbs(
            tmp,
            source_rows=[(None, "ghost", 1), (2, "banana", 5)],
            target_rows=[],
            pk=False,
        )
        conn = sqlite3.connect(tgt)
        conn.execute("DROP TABLE items")
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)")
        conn.commit()
        conn.close()
        with Database(f"sqlite:///{tgt}") as db:
            tgt_profile = db.inspect()
        src = os.path.join(tmp, "source.db")
        with Database(f"sqlite:///{src}") as db:
            src_profile = db.inspect()
        plan = build_plan_rules(src_profile, tgt_profile)
        table = migrate(plan, upsert=True)["tables"][0]
        assert table["rows_rejected"] == 1, table
        assert "primary key" in table["rejects"][0]["reason"], table
        assert _rows(tgt) == [(2, "banana", 5)]


if __name__ == "__main__":
    tests = [(name, fn) for name, fn in sorted(globals().items())
             if name.startswith("test_") and callable(fn)]
    for name, fn in tests:
        fn()
        print(f"PASS {name}")
    print(f"{len(tests)} upsert tests passed")
