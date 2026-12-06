# DataBridge

**Database migration shouldn't bill you per row.**

DataBridge is an open-source **database-to-database** migration toolkit that
uses Grok **once** to understand both schemas and propose a field-mapping
plan — a one-time cost of a few cents — then moves your data locally, in
batches, with type conversion and checksum validation. Managed ETL tools
bill per row, every month. DataBridge's AI cost scales with schema size,
not data volume: migrating 16 rows or 16 million rows costs the same few
cents of mapping, and the transfer itself is free.

![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)
![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)

**TL;DR**

- Connects directly to live databases (SQLite out of the box; MySQL and
  PostgreSQL via DB-API drivers) — no CSV exports, no file shuffling.
- Grok reads both schemas plus sample values and returns a reviewable JSON
  mapping plan. Demo schema: **$0.0020 one-time** at grok-build-0.1 rates.
- Copies database-to-database with transforms (dates, money, booleans,
  casing), rejects unconvertible rows with reasons, and proves the result
  with SHA-256 checksums.
- Status: early MVP (v0.1.0), built in public. Pipeline verified end-to-end
  on SQLite with passing tests; see *Limitations* for what's not proven yet.

## Quickstart (60 seconds)

Requires Python 3.10+. No dependencies for SQLite; MySQL/PostgreSQL need
`pip install pymysql` / `pip install psycopg`.

```bash
# 1. Create the demo databases (a messy "legacy" source + a clean target)
python demo/make_demo_db.py

# 2. Profile the source database directly from its catalog
python -m databridge inspect sqlite:///demo/source.db

# 3. Build a mapping plan between the two databases
python -m databridge plan --from sqlite:///demo/source.db \
    --to sqlite:///demo/target.db --out demo/plan.json

# 4. Copy the data, database to database, with validation
python -m databridge migrate --plan demo/plan.json

# Optional pre-flight: convert and validate everything, write nothing.
# Exits 1 because the demo data has two unconvertible rows — that's the point.
python -m databridge migrate --plan demo/plan.json --dry-run

# Safe re-run: clear each target table first, so running migrate twice
# lands on the same state instead of appending duplicates.
python -m databridge migrate --plan demo/plan.json --replace
```

Real output (rule-based mode; set `XAI_API_KEY` for Grok mode — same plan
format, mapping proposed by the model):

```
$ python -m databridge plan --from sqlite:///demo/source.db --to sqlite:///demo/target.db --out demo/plan.json
Mapping plan (mode: rules)
  source: sqlite:///demo/source.db
  target: sqlite:///demo/target.db

Table users -> users
  id               -> id               INTEGER    transforms: -  [1.0]
  full_name        -> full_name        TEXT       transforms: trim  [1.0]
  e_mail           -> email            TEXT       transforms: trim, lower  [1.0]
  user_age         -> age              INTEGER    transforms: null_if_empty, to_int  [0.85]
  signup_date      -> signup_date      DATE       transforms: parse_date  [0.91]
  is_active        -> is_active        BOOLEAN    transforms: to_bool  [0.9]
  balance          -> balance          REAL       transforms: null_if_empty, to_float  [0.91]

Table orders -> orders
  order_id         -> order_id         INTEGER    transforms: -  [1.0]
  user_id          -> user_id          INTEGER    transforms: -  [1.0]
  product          -> product          TEXT       transforms: -  [1.0]
  qty              -> qty              INTEGER    transforms: to_int  [0.91]
  unit_price       -> price            REAL       transforms: to_float  [0.85]
  ordered_at       -> ordered_at       DATETIME   transforms: parse_datetime  [0.91]
  status           -> status           TEXT       transforms: trim, lower  [1.0]

AI mapping cost estimate (estimated (~4 chars/token)): ~621 input + ~714 output tokens
  grok-build-0.1   $0.0020  (one-time)
  grok-4.6         $0.0055  (one-time)
  Data transfer: local, $0. No per-row metering.
  Actual AI spend this run: $0 (rule-based mode; set XAI_API_KEY for Grok mapping).
```

```
$ python -m databridge migrate --plan demo/plan.json
Migration: sqlite:///demo/source.db -> sqlite:///demo/target.db (plan mode: rules)

Table users -> users
  rows read 12, written 11, rejected 1
  REJECT [5, 'Eva Liu', 'EVA.LIU@EXAMPLE.COM', 'unknown', '2024-02-14', 'yes', '99.99']: cannot convert 'unknown' to integer
  target null counts: id=0, full_name=0, email=0, age=1, signup_date=0, is_active=0, balance=1
  checksum expected 3545d7e2e6f65137...
  checksum actual   3545d7e2e6f65137...
  checksum match: YES

Table orders -> orders
  rows read 16, written 15, rejected 1
  REJECT [105, 3, 'USB Cable', 'two', '9.99', '2024-01-14 08:20:00', 'shipped']: cannot convert 'two' to integer
  target null counts: order_id=0, user_id=0, product=0, qty=0, price=0, ordered_at=0, status=0
  checksum expected 56236e24719c483a...
  checksum match: YES
```

What the demo data looks like before → after:

| Source (messy legacy DB) | Target (clean schema) |
|---|---|
| `e_mail = 'Alice.Chen@Example.COM'` | `email = 'alice.chen@example.com'` |
| `user_age = '29'` (TEXT) | `age = 29` (INTEGER) |
| `signup_date = '05 Jan 2024'` | `signup_date = '2024-01-05'` (DATE) |
| `balance = '1,234.56'` | `balance = 1234.56` (REAL) |
| `is_active = 'yes'` | `is_active = 1` (BOOLEAN) |
| `user_age = 'unknown'` | row rejected, reason reported |

## Why Grok

Schema mapping is the judgment-heavy part of migration: `e_mail` means
`email`, `user_age` stored as text should become an integer, `05 Jan 2024`
and `2024/02/01` are the same kind of value. Rules can approximate this;
a model that reads both schemas *and* the sample values does it by meaning.
DataBridge is built around three Grok capabilities:

- **Schema reasoning (Grok API).** One chat-completions call turns two
  schema profiles into a JSON mapping plan — column matches plus transforms
  inferred from messy samples. Implemented today against the
  OpenAI-compatible endpoint (`XAI_API_KEY`, model `grok-build-0.1` by
  default), with an offline rule engine as fallback so the tool never
  blocks on the network.
- **Cheap, fast models make it economical.** At grok-build-0.1 rates
  ($1/$2 per 1M tokens), mapping is a fraction-of-a-cent to few-cents
  one-time cost. That price point is the whole thesis: AI mapping per
  migration only works if the model is fast and cheap enough to run on
  every schema change, not just once a year.
- **SQL-dialect codegen (roadmap).** The next step is Grok-generated,
  per-dialect migration scripts (SQLite/MySQL/PostgreSQL) that users review
  before running — plus developing the connectors themselves with
  Grok Build, so the project is built with Grok, not just calling it.

## The cost math

| Step | Who does it | Cost |
|---|---|---|
| Understand both schemas, propose mappings + transforms | Grok, **once per migration** | ~$0.002–$0.006 for the demo schema at published rates (grok-build-0.1 $1/$2, Grok 4.6 $2/$6 per 1M tokens) |
| Move the data | Your machine, DB-API batches | $0, regardless of row count |

Every plan prints its own cost estimate (token counts × published rates),
so you see the number before you spend it. Only schema text and a few
sample values go to the model — your data itself never leaves your
machines.

## Architecture

```
inspect  ->  plan  ->  migrate
```

- **`inspect <connection>`** — profiles a live database from its own
  catalog: tables, columns, declared types, row counts, per-column null
  counts, sample values (`PRAGMA` on SQLite, `information_schema` on
  MySQL/PostgreSQL). `--json` saves the profile.
- **`plan --from <src> --to <tgt>`** — builds the mapping plan between two
  databases (target may also be a schema JSON file). Grok mode when
  `XAI_API_KEY` is set; rule mode (name similarity × type compatibility,
  sample-driven transform inference) otherwise. Output is a reviewable
  JSON plan with a cost estimate — edit it by hand before migrating if you
  disagree with a mapping.
- **`migrate --plan plan.json`** — creates target tables if missing,
  copies in batches of 500 with transforms and type coercion, rejects
  unconvertible rows with reasons instead of aborting, and emits a
  validation report (row counts, null counts, expected-vs-actual SHA-256
  checksums). Non-zero exit code if any checksum mismatches.
  `--dry-run` pre-flights the same plan: every row is converted and
  validated and the report shows would-write counts, rejects, and the
  expected checksum, but nothing is written to the target — it works
  even before the target exists (schema-file plans). Dry-run exit code
  is 1 if any row would be rejected, 0 if the data is clean.
  `--replace` makes re-runs idempotent: each target table is cleared
  before copying (same transaction as the inserts, so a failed run
  leaves the previous contents intact) and the report shows how many
  existing rows were cleared. Combined `--dry-run --replace` only
  reports how many rows would be cleared. Without `--replace`, a
  re-run into a target that already holds the migrated rows fails
  cleanly (exit 2, target unchanged) with a message pointing at
  `--replace` — no driver traceback, no half-written target.

Everything runs on Python's DB-API 2.0, so each database is one small
dialect branch (`databridge/connectors.py`), not a new code path.

### Connection strings

```
sqlite:///path/to/file.db
mysql://user:password@host:3306/database     # pip install pymysql
postgresql://user:password@host:5432/db      # pip install psycopg
```

Missing drivers produce a clear install hint, not a traceback.

### Transforms

`trim`, `lower`, `upper`, `null_if_empty`, `to_int`, `to_float`, `to_bool`
(yes/no/y/n/true/false/1/0), `parse_date`, `parse_datetime` (a dozen common
formats normalized to ISO).

## Tests

```bash
python tests/test_databridge.py
```

Asserts live-database profiling, mapping choices (e.g. `e_mail → email` with
`lower`), the sub-5-cent cost estimate, row counts (11/12 users, 15/16
orders), specific conversions (dates, money, booleans, empty-string →
NULL), and checksum equality. A fourth test exercises **Grok mode
end-to-end against a local mock of the chat-completions API** — fenced
JSON, a hallucinated column, an unknown transform and a duplicate target
in the model reply are all cleaned up before migrating — so the Grok code
path is covered without needing a live key in CI. Three more tests cover
`--dry-run`: it writes nothing, reports the same rejects and expected
checksums as a real run, works with no target connection, and its CLI
exit codes (1 with rejects, 0 when clean). Three more cover
`--replace`: a plain re-run fails cleanly on the primary-key
collision and leaves the target untouched, `--replace` restores the
first run's exact state (checksum included), and
`--dry-run --replace` reports would-clear counts without deleting.
GitHub Actions runs the
suite plus the full demo on Python 3.10 and 3.12 (`.github/workflows/test.yml`).
All passing.

## Roadmap

- Harden MySQL/PostgreSQL connectors against real servers; add SQL Server
- Grok-generated per-dialect migration scripts (review the SQL before it runs)
- Incremental sync with `updated_at` watermarks (only move changed rows)
- Scheduled migrations and schema-drift alerts (re-plan when a schema changes)
- Web UI for reviewing and editing mapping plans
- Upsert mode (merge by primary key instead of full-table replace)

## Limitations (honest list)

- Early MVP, built in public by a student developer. No users yet — if you
  try it, your bug report is the roadmap.
- The captured demo runs in rule-based mode. Grok mode is implemented
  against the standard chat-completions API and is exercised in tests
  against a local mock of that API (including cleanup of hallucinated
  columns/transforms in model output), but it has not yet been run with a
  live key — that first live run, and prompt tuning from it, is the first
  task after this MVP.
- MySQL/PostgreSQL code paths share the same DB-API layer and catalog
  queries, but the end-to-end demo is verified on SQLite; treat the other
  dialects as implemented-but-unproven until the hardening milestone.
- Re-running a migration into a populated target fails (primary-key
  collision) unless you pass `--replace` (clear-then-copy,
  idempotent). `--replace` clears whole tables;
  row-level upsert/merge is still on the roadmap, and the clear is
  verified on SQLite — MySQL/PostgreSQL share the code path but are
  not yet proven against live servers.
- Foreign keys, indexes beyond primary keys, and views are not migrated yet.

## 中文简介

DataBridge 是一个开源的 AI 辅助**数据库到数据库**迁移工具：直连源库和
目标库，用 Grok 一次性理解两边表结构、生成字段映射（成本几美分），然后
在本机批量搬数据并做校验和验证。托管 ETL 按行计费、月月收钱；DataBridge
的 AI 成本只跟表结构大小有关，跟数据量无关，搬运本身免费。当前是早期
MVP：SQLite 全流程可运行并有测试，MySQL/PostgreSQL 连接器已实现（需装
驱动），无 API Key 时自动用规则引擎离线完成映射。

## License

MIT. See [LICENSE](LICENSE).
