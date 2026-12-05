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
from databridge.migrate import migrate  # noqa: E402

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


if __name__ == "__main__":
    test_inspect_profiles_live_database()
    print("PASS test_inspect_profiles_live_database")
    test_plan_maps_and_prices()
    print("PASS test_plan_maps_and_prices")
    test_migrate_counts_conversions_and_checksums()
    print("PASS test_migrate_counts_conversions_and_checksums")
    test_grok_mode_against_mock_api()
    print("PASS test_grok_mode_against_mock_api")
    print("\nAll DataBridge tests passed.")
