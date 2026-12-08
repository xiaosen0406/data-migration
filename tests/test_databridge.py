"""DataBridge smoke tests. Run with:  python tests/test_databridge.py
(Also collectable by pytest: every check is a test_* function.)
"""

import json
import os
import sqlite3
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from databridge.connectors import Database  # noqa: E402
from databridge.mapping import build_plan_grok, build_plan_rules  # noqa: E402
from databridge.migrate import MigrationError, _db_error_kind, migrate  # noqa: E402

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "demo"))
import make_demo_db  # noqa: E402


def _run_pipeline(tmpdir: str):
    src = os.path.join(tmpdir, "source.db")
    tgt = os.path.join(tmpdir, "target.db")
    make_demo_db.make_source(src)
    make_demo_db.make_target(tgt)
    with Database(f"sqlite:///{src}") as db:
        src_profile = db.inspect()
    with Database(f"sqlite:///{tgt}") as db:
        tgt_profile = db.inspect()
    plan = build_plan_rules(src_profile, tgt_profile)
    report = migrate(plan)
    return plan, report, tgt


def test_inspect_profiles_live_database():
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "source.db")
        make_demo_db.make_source(src)
        with Database(f"sqlite:///{src}") as db:
            profile = db.inspect()
        tables = {t["name"]: t for t in profile["tables"]}
        assert tables["users"]["row_count"] == 12
        assert tables["orders"]["row_count"] == 16
        cols = {c["name"]: c for c in tables["users"]["columns"]}
        assert cols["e_mail"]["family"] == "text"
        assert "Alice.Chen@Example.COM" in cols["e_mail"]["samples"]


def test_plan_maps_and_prices():
    with tempfile.TemporaryDirectory() as tmp:
        plan, _, _ = _run_pipeline(tmp)
        users = next(t for t in plan["tables"] if t["target_table"] == "users")
        mapping = {m["source"]: m for m in users["columns"]}
        assert mapping["e_mail"]["target"] == "email"
        assert "lower" in mapping["e_mail"]["transforms"]
        assert mapping["user_age"]["target"] == "age"
        assert "to_int" in mapping["user_age"]["transforms"]
        assert "parse_date" in mapping["signup_date"]["transforms"]
        cost = plan["cost_estimate"]["models"]["grok-build-0.1"]["usd"]
        assert 0 < cost < 0.05, f"mapping should cost cents, got ${cost}"


def test_migrate_counts_conversions_and_checksums():
    with tempfile.TemporaryDirectory() as tmp:
        _, report, tgt = _run_pipeline(tmp)
        by_table = {t["target_table"]: t for t in report["tables"]}
        assert by_table["users"]["rows_read"] == 12
        assert by_table["users"]["rows_written"] == 11
        assert by_table["users"]["rows_rejected"] == 1  # age = "unknown"
        assert by_table["orders"]["rows_written"] == 15
        assert by_table["orders"]["rows_rejected"] == 1  # qty = "two"
        assert by_table["users"]["checksum_match"] is True
        assert by_table["orders"]["checksum_match"] is True

        conn = sqlite3.connect(tgt)
        alice = conn.execute(
            "SELECT full_name, email, age, signup_date, is_active, balance "
            "FROM users WHERE id = 1"
        ).fetchone()
        assert alice == ("Alice Chen", "alice.chen@example.com", 29, "2024-01-05", 1, 1234.56)
        bob_date = conn.execute("SELECT signup_date FROM users WHERE id = 2").fetchone()[0]
        assert bob_date == "2024-01-05"  # "05 Jan 2024" normalized
        carol_balance = conn.execute("SELECT balance FROM users WHERE id = 3").fetchone()[0]
        assert carol_balance == 3000.75  # "3,000.75" -> 3000.75
        david = conn.execute("SELECT age, balance FROM users WHERE id = 4").fetchone()
        assert david == (None, None)  # empty strings -> NULL, row kept
        order102 = conn.execute(
            "SELECT ordered_at, status FROM orders WHERE order_id = 102"
        ).fetchone()
        assert order102 == ("2024-01-06 11:15:00", "shipped")
        conn.close()


def test_grok_mode_against_mock_api():
    """Exercise Grok mode end-to-end against a local mock of the
    chat-completions API (no live key needed): fenced JSON, one hallucinated
    column, one unknown transform and a duplicate target must all be
    cleaned up, and the resulting plan must migrate with matching checksums.
    """
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "source.db")
        tgt = os.path.join(tmp, "target.db")
        make_demo_db.make_source(src)
        make_demo_db.make_target(tgt)
        with Database(f"sqlite:///{src}") as db:
            src_profile = db.inspect()
        with Database(f"sqlite:///{tgt}") as db:
            tgt_profile = db.inspect()

        # Build the mock's reply from the rule plan, then add junk a real
        # model might produce.
        rules_plan = build_plan_rules(src_profile, tgt_profile)
        mock_tables = []
        for table in rules_plan["tables"]:
            mock_tables.append(
                {
                    "source_table": table["source_table"],
                    "target_table": table["target_table"],
                    "columns": [
                        {"source": m["source"], "target": m["target"], "transforms": m["transforms"]}
                        for m in table["columns"]
                    ],
                    "unmapped_source": [],
                    "unmapped_target": [],
                }
            )
        mock_tables[0]["columns"].append(
            {"source": "ghost_column", "target": "email", "transforms": ["teleport"]}
        )
        mock_tables[0]["columns"].append(
            {"source": "e_mail", "target": "email", "transforms": ["lower"]}  # duplicate
        )
        reply = "```json\n" + json.dumps({"tables": mock_tables}) + "\n```"

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):  # noqa: N802
                body = json.dumps(
                    {
                        "choices": [{"message": {"content": reply}}],
                        "usage": {"prompt_tokens": 621, "completion_tokens": 714},
                    }
                ).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):  # keep test output clean
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        old_env = {k: os.environ.get(k) for k in ("XAI_API_KEY", "XAI_BASE_URL")}
        try:
            os.environ["XAI_API_KEY"] = "mock-key"
            os.environ["XAI_BASE_URL"] = f"http://127.0.0.1:{server.server_address[1]}/v1"
            plan = build_plan_grok(src_profile, tgt_profile)
        finally:
            server.shutdown()
            for key, value in old_env.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

        assert plan["mode"] == "grok"
        users = next(t for t in plan["tables"] if t["target_table"] == "users")
        sources = [m["source"] for m in users["columns"]]
        assert "ghost_column" not in sources, "hallucinated column must be dropped"
        assert sources.count("e_mail") == 1, "duplicate target must be deduped"
        all_transforms = {t for m in users["columns"] for t in m["transforms"]}
        assert "teleport" not in all_transforms, "unknown transform must be filtered"
        assert plan["cost_estimate"]["basis"] == "actual API usage"
        assert plan["cost_estimate"]["input_tokens"] == 621

        report = migrate(plan)
        by_table = {t["target_table"]: t for t in report["tables"]}
        assert by_table["users"]["rows_written"] == 11
        assert by_table["users"]["checksum_match"] is True
        assert by_table["orders"]["checksum_match"] is True


def _build_demo_plan(tmpdir: str):
    src = os.path.join(tmpdir, "source.db")
    tgt = os.path.join(tmpdir, "target.db")
    make_demo_db.make_source(src)
    make_demo_db.make_target(tgt)
    with Database(f"sqlite:///{src}") as db:
        src_profile = db.inspect()
    with Database(f"sqlite:///{tgt}") as db:
        tgt_profile = db.inspect()
    return build_plan_rules(src_profile, tgt_profile), src, tgt


def test_dry_run_writes_nothing_and_reports_rejects():
    with tempfile.TemporaryDirectory() as tmp:
        plan, _, tgt = _build_demo_plan(tmp)
        dry = migrate(plan, dry_run=True)
        assert dry["dry_run"] is True
        by_table = {t["target_table"]: t for t in dry["tables"]}
        assert by_table["users"]["rows_read"] == 12
        assert by_table["users"]["rows_written"] == 0
        assert by_table["users"]["rows_would_write"] == 11
        assert by_table["users"]["rows_rejected"] == 1  # age = "unknown"
        assert by_table["orders"]["rows_would_write"] == 15
        assert by_table["orders"]["rows_rejected"] == 1  # qty = "two"
        assert by_table["users"]["checksum_match"] is None
        assert by_table["users"]["checksum_actual"] is None
        assert by_table["users"]["target_row_count"] is None
        assert by_table["users"]["target_null_counts"]["age"] == 1

        conn = sqlite3.connect(tgt)
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0
        conn.close()

        # The dry run's expected checksum is the real migration's.
        real = migrate(plan)
        real_by_table = {t["target_table"]: t for t in real["tables"]}
        assert real["dry_run"] is False
        assert by_table["users"]["checksum_expected"] == real_by_table["users"]["checksum_expected"]
        assert by_table["orders"]["checksum_expected"] == real_by_table["orders"]["checksum_expected"]
        assert real_by_table["users"]["rows_would_write"] == real_by_table["users"]["rows_written"]


def test_dry_run_without_target_connection():
    """A schema-file plan (no target connection yet) can still be
    pre-flighted: the dry run must not try to open a target database."""
    with tempfile.TemporaryDirectory() as tmp:
        plan, _, _ = _build_demo_plan(tmp)
        plan["target"]["connection"] = None
        dry = migrate(plan, dry_run=True)
        by_table = {t["target_table"]: t for t in dry["tables"]}
        assert by_table["users"]["rows_would_write"] == 11
        assert by_table["orders"]["rows_would_write"] == 15
        assert dry["target"] is None


def test_cli_dry_run_exit_codes():
    from databridge.cli import main as cli_main

    with tempfile.TemporaryDirectory() as tmp:
        plan, src, tgt = _build_demo_plan(tmp)
        plan_path = os.path.join(tmp, "plan.json")
        with open(plan_path, "w", encoding="utf-8") as fh:
            json.dump(plan, fh)

        # Demo data has two unconvertible rows: pre-flight must fail.
        assert cli_main(["migrate", "--plan", plan_path, "--dry-run"]) == 1
        conn = sqlite3.connect(tgt)
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0
        conn.close()

        # Fix the two bad values in the source: pre-flight passes,
        # still without writing anything.
        conn = sqlite3.connect(src)
        conn.execute("UPDATE users SET user_age = '30' WHERE user_age = 'unknown'")
        conn.execute("UPDATE orders SET qty = '2' WHERE qty = 'two'")
        conn.commit()
        conn.close()
        assert cli_main(["migrate", "--plan", plan_path, "--dry-run"]) == 0
        conn = sqlite3.connect(tgt)
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0
        conn.close()

        # Schema-file plan (no target connection): dry run still works,
        # a real run is refused with exit code 2.
        plan["target"]["connection"] = None
        with open(plan_path, "w", encoding="utf-8") as fh:
            json.dump(plan, fh)
        assert cli_main(["migrate", "--plan", plan_path, "--dry-run"]) == 0
        assert cli_main(["migrate", "--plan", plan_path]) == 2


def test_replace_rerun_is_idempotent():
    with tempfile.TemporaryDirectory() as tmp:
        plan, _, tgt = _build_demo_plan(tmp)
        first = migrate(plan)
        first_by_table = {t["target_table"]: t for t in first["tables"]}
        assert first_by_table["users"]["checksum_match"] is True

        # A plain re-run collides with the rows already there (users.id
        # is a primary key): it must fail with a clear MigrationError,
        # not a driver traceback, and leave the target unchanged.
        try:
            migrate(plan)
            raise AssertionError("plain re-run should have raised MigrationError")
        except MigrationError as exc:
            assert "--replace" in str(exc)
        conn = sqlite3.connect(tgt)
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 11
        conn.close()

        # --replace clears first, so the re-run lands on the same state
        # as the first run, checksum included.
        third = migrate(plan, replace=True)
        third_by_table = {t["target_table"]: t for t in third["tables"]}
        assert third["replace"] is True
        assert third_by_table["users"]["rows_cleared"] == 11
        assert third_by_table["orders"]["rows_cleared"] == 15
        assert third_by_table["users"]["target_row_count"] == 11
        assert third_by_table["orders"]["target_row_count"] == 15
        assert third_by_table["users"]["checksum_match"] is True
        assert third_by_table["orders"]["checksum_match"] is True
        assert (third_by_table["users"]["checksum_actual"]
                == first_by_table["users"]["checksum_actual"])

        conn = sqlite3.connect(tgt)
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 11
        assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 15
        conn.close()


def test_dry_run_replace_reports_would_clear_without_deleting():
    with tempfile.TemporaryDirectory() as tmp:
        plan, _, tgt = _build_demo_plan(tmp)
        migrate(plan)

        dry = migrate(plan, dry_run=True, replace=True)
        by_table = {t["target_table"]: t for t in dry["tables"]}
        assert by_table["users"]["rows_would_clear"] == 11
        assert by_table["orders"]["rows_would_clear"] == 15
        assert by_table["users"]["rows_cleared"] == 0
        assert by_table["users"]["rows_would_write"] == 11

        conn = sqlite3.connect(tgt)
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 11
        assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 15
        conn.close()

        # No target connection: would-clear is unknown (None), not a crash.
        plan["target"]["connection"] = None
        dry_no_target = migrate(plan, dry_run=True, replace=True)
        by_table = {t["target_table"]: t for t in dry_no_target["tables"]}
        assert by_table["users"]["rows_would_clear"] is None


def test_cli_replace_exit_code():
    from databridge.cli import main as cli_main

    with tempfile.TemporaryDirectory() as tmp:
        plan, _, tgt = _build_demo_plan(tmp)
        plan_path = os.path.join(tmp, "plan.json")
        with open(plan_path, "w", encoding="utf-8") as fh:
            json.dump(plan, fh)

        migrate(plan)
        # Plain re-run: clear error, exit 2, target untouched.
        assert cli_main(["migrate", "--plan", plan_path]) == 2
        assert cli_main(["migrate", "--plan", plan_path, "--replace"]) == 0
        conn = sqlite3.connect(tgt)
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 11
        conn.close()


def test_db_error_kind_classification():
    """Driver errors classify by SQLSTATE, with a vendor-errno fallback:
    MySQL 8 reports CHECK violations as HY000/3819 (MariaDB: 23000/4025),
    which must still read as an integrity error, not leak as a traceback."""

    class FakeDriverError(Exception):
        def __init__(self, sqlstate, errno=None):
            super().__init__(errno, "fake driver error")
            self.sqlstate = sqlstate

    assert _db_error_kind(FakeDriverError("23000", 1062)) == "integrity"
    assert _db_error_kind(FakeDriverError("23514")) == "integrity"
    assert _db_error_kind(FakeDriverError("HY000", 3819)) == "integrity"
    assert _db_error_kind(FakeDriverError("HY000", 4025)) == "integrity"
    assert _db_error_kind(FakeDriverError("22001", 1406)) == "data"
    assert _db_error_kind(FakeDriverError("42S02", 1146)) == "schema"
    assert _db_error_kind(FakeDriverError("HY000", 9999)) is None


if __name__ == "__main__":
    test_db_error_kind_classification()
    print("PASS test_db_error_kind_classification")
    test_inspect_profiles_live_database()
    print("PASS test_inspect_profiles_live_database")
    test_plan_maps_and_prices()
    print("PASS test_plan_maps_and_prices")
    test_migrate_counts_conversions_and_checksums()
    print("PASS test_migrate_counts_conversions_and_checksums")
    test_grok_mode_against_mock_api()
    print("PASS test_grok_mode_against_mock_api")
    test_dry_run_writes_nothing_and_reports_rejects()
    print("PASS test_dry_run_writes_nothing_and_reports_rejects")
    test_dry_run_without_target_connection()
    print("PASS test_dry_run_without_target_connection")
    test_cli_dry_run_exit_codes()
    print("PASS test_cli_dry_run_exit_codes")
    test_replace_rerun_is_idempotent()
    print("PASS test_replace_rerun_is_idempotent")
    test_dry_run_replace_reports_would_clear_without_deleting()
    print("PASS test_dry_run_replace_reports_would_clear_without_deleting")
    test_cli_replace_exit_code()
    print("PASS test_cli_replace_exit_code")
    print("\nAll DataBridge tests passed.")
