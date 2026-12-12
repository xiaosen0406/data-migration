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
  on SQLite, on a real PostgreSQL 16 server, and on a real MySQL-family
  server (MariaDB 10.11 and MySQL 8.0.46 locally, MySQL 8 in CI) — see
  *Tests*.

## Demo

![DataBridge 60-second demo](docs/databridge-demo.png)

A real run against the bundled demo databases (SQLite shown; the same
pipeline is verified against PostgreSQL 16 and MySQL 8 on real servers):

```bash
python demo/make_demo_db.py
python -m databridge plan --from sqlite:///demo/source.db --to sqlite:///demo/target.db --out demo/plan.json
python -m databridge migrate --plan demo/plan.json
# after the source changes:
python -m databridge migrate --plan demo/plan.json --upsert --dry-run
python -m databridge migrate --plan demo/plan.json --upsert
```

What to notice: messy source columns (`e_mail`, `user_age`, mixed date
formats, `yes/Y/true` booleans) map to a clean typed schema; dirty rows are
rejected with a named reason instead of being silently dropped; every table
ends with an expected-vs-actual SHA-256 checksum; `--upsert --dry-run`
previews the insert/update split before anything is written. The AI mapping
for this schema estimates **$0.0020 one-time** (grok-build-0.1 rates) and the
data itself moves locally for $0 — cost scales with schema size, not rows.

## Quickstart (60 seconds)

Requires Python 3.10+. No dependencies for SQLite; MySQL/PostgreSQL need
`pip install "pymysql[rsa]"` / `pip install psycopg` (the `[rsa]` extra
provides the cryptography MySQL 8's default `caching_sha2_password` auth
needs when the connection doesn't negotiate TLS).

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

# Merge re-run: insert new rows, update existing ones by primary key,
# and leave target rows whose keys are not in the source untouched.
python -m databridge migrate --plan demo/plan.json --upsert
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
  `--upsert` merges instead of clearing: rows are inserted or updated
  by primary key (`ON CONFLICT ... DO UPDATE` on SQLite/PostgreSQL,
  `ON DUPLICATE KEY UPDATE` on MySQL/MariaDB), target rows whose keys
  are not in the source are preserved, and the validation checksum
  covers exactly the rows the migration is responsible for. The
  report counts inserted vs updated vs preserved rows; combined
  `--dry-run --upsert` reports the would-insert/would-update split
  without writing. `--upsert` requires the plan's target table to
  declare a primary key, rejects NULL key values per row, and merges
  duplicate source keys last-wins. `--replace` and `--upsert` cannot
  be combined.

Everything runs on Python's DB-API 2.0, so each database is one small
dialect branch (`databridge/connectors.py`), not a new code path.

### Connection strings

```
sqlite:///path/to/file.db
mysql://user:password@host:3306/database     # pip install "pymysql[rsa]"
postgresql://user:password@host:5432/db      # pip install psycopg (psycopg2 also works)
```

Missing drivers produce a clear install hint, not a traceback. Unreachable
servers and rejected data (constraint violations, values that don't fit the
target column) likewise produce a one-line error and exit code 2, with
nothing committed for the affected table.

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
Seven more cover `--upsert` (`tests/test_upsert.py`): insert/update/
preserve counts, idempotent re-runs, the dry-run insert/update split,
duplicate source keys merging last-wins, NULL keys rejected per row,
and clean errors for keyless targets and `--replace --upsert`.
GitHub Actions runs the
suite plus the full demo on Python 3.10 and 3.12 (`.github/workflows/test.yml`).
All passing.

PostgreSQL has its own integration suite against a **real server**:

```bash
pip install "psycopg[binary]"
DATABRIDGE_TEST_PG_DSN=postgresql://postgres:postgres@localhost:5432/postgres \
    python tests/test_postgres.py
```

Without the env var it skips cleanly. The six tests create and drop their
own scratch databases and cover: PG→PG end to end (messy text data plus
native `NUMERIC`/`BOOLEAN`/`DATE`/`TIMESTAMP`/`BYTEA` columns, a composite
primary key, a mixed-case table name, a reserved-word column), SQLite→PG
and PG→SQLite with matching checksums, `--dry-run` exit codes on PG,
`--replace` idempotence, `--replace` atomicity (a CHECK violation mid-run
leaves the previous target contents intact), schema-file plans creating
tables (including composite PKs) in an empty PG database, and clean
one-line errors for conflicts and unreachable servers. Verified locally
against PostgreSQL 16.15 with both psycopg 3 and the psycopg2 fallback;
CI runs the same suite against a `postgres:16` service on Python 3.10/3.12.

MySQL has the same treatment — seven integration tests against a **real
server**:

```bash
pip install "pymysql[rsa]"
DATABRIDGE_TEST_MYSQL_DSN=mysql://root:root@127.0.0.1:3306/mysql \
    python tests/test_mysql.py
```

Without the env var it skips cleanly. The tests create and drop their own
scratch databases and cover: MySQL→MySQL end to end (messy text data plus
native `DECIMAL`/`TINYINT(1)` boolean/`BIT(1)`/`DATE`/`DATETIME(6)`/`BLOB`
columns, a composite primary key, a mixed-case table name, a reserved-word
column, and a view that `inspect` must not mistake for a table),
SQLite→MySQL and MySQL→SQLite with matching checksums, `--dry-run` exit
codes, `--replace` idempotence, `--replace` atomicity (a CHECK violation
mid-run leaves the previous target contents intact), schema-file plans
creating tables (including composite PKs and a TEXT primary key) in an
empty database, a 1,200-row batched migration, and clean one-line errors
for conflicts, over-long values in strict mode, and unreachable servers.
Verified locally against MariaDB 10.11 and MySQL 8.0.46; CI runs the
same suite against a `mysql:8` service on Python 3.10/3.12. Real-server
testing exposed and fixed five MySQL-specific bugs: views listed as
migratable tables, `BOOLEAN` columns classified as plain integers
(every 'yes'/'no' row rejected), `BIT` values that no transform could
convert, TEXT primary keys that MySQL refuses to index, and
CHECK-constraint violations leaking as raw driver tracebacks on MySQL 8
(its generic HY000 SQLSTATE hid them from the error classifier — a bug
MariaDB-only testing could not see).

## Roadmap

- Add SQL Server (PostgreSQL and MySQL are hardened against real servers —
  see *Tests*)
- Grok-generated per-dialect migration scripts (review the SQL before it runs)
- Incremental sync with `updated_at` watermarks (only move changed rows)
- Scheduled migrations and schema-drift alerts (re-plan when a schema changes)
- Web UI for reviewing and editing mapping plans
- Delete propagation for `--upsert` (remove target rows whose keys
  disappeared from the source, opt-in)

## Limitations (honest list)

- Early MVP, built in public by a student developer. No users yet — if you
  try it, your bug report is the roadmap.
- The captured demo runs in rule-based mode. Grok mode is implemented
  against the standard chat-completions API and is exercised in tests
  against a local mock of that API (including cleanup of hallucinated
  columns/transforms in model output), but it has not yet been run with a
  live key — that first live run, and prompt tuning from it, is the first
  task after this MVP.
- PostgreSQL is verified against a real server (16.15 locally, `postgres:16`
  in CI): PG→PG, SQLite→PG and PG→SQLite end to end, `--dry-run` and
  `--replace` including mid-run-failure atomicity, composite primary keys,
  mixed-case identifiers, and the psycopg2 fallback driver. MySQL is
  verified the same way (MariaDB 10.11 and MySQL 8.0.46 locally,
  `mysql:8` in CI):
  MySQL→MySQL, SQLite→MySQL and MySQL→SQLite end to end, `--dry-run` and
  `--replace` including mid-run-failure atomicity, composite and TEXT
  primary keys, mixed-case identifiers, `BIT`/`TINYINT(1)` booleans, and
  `DATETIME(6)` microseconds.
- PostgreSQL coverage is the default `public` schema (the connection's
  `current_schema()`), plain (non-SSL) connections, and tables up to the
  tested scale (thousands of rows, batched at 500). Exotic column types
  (JSONB, arrays, enums) fall back to text handling and are not covered
  by tests yet.
- Re-running a migration into a populated target fails (primary-key
  collision) unless you pass `--replace` (clear-then-copy,
  idempotent) or `--upsert` (merge by primary key, preserving
  target-only rows). `--upsert` merges on the primary key only —
  conflicts on other unique constraints still fail the table cleanly,
  and rows deleted from the source are not deleted from the target.
  The clear-and-copy transaction is verified on SQLite, PostgreSQL,
  and MySQL (InnoDB); `--upsert` is verified on SQLite, PostgreSQL
  16, and MySQL 8.4 (including composite primary keys).
- Foreign keys, indexes beyond primary keys, and views are not migrated yet.

## 中文简介

DataBridge 是一个开源的 AI 辅助**数据库到数据库**迁移工具：直连源库和
目标库，用 Grok 一次性理解两边表结构、生成字段映射（成本几美分），然后
在本机批量搬数据并做校验和验证。托管 ETL 按行计费、月月收钱；DataBridge
的 AI 成本只跟表结构大小有关，跟数据量无关，搬运本身免费。当前是早期
MVP：SQLite 全流程可运行并有测试，PostgreSQL 已在真实 PostgreSQL 16
服务器上端到端验证（PG→PG、SQLite→PG、PG→SQLite，含 --dry-run 与
--replace 的事务原子性，CI 里也有真 PG 服务跑集成测试）；MySQL 同样已
用真服务器验证（本地 MariaDB 10.11、CI 里 MySQL 8：MySQL→MySQL、
SQLite→MySQL、MySQL→SQLite，含 --dry-run、--replace 原子性、--upsert 按主键合并、复合主键
与 TEXT 主键，修了视图误报、BOOLEAN 被当整数、BIT 无法转换、TEXT 主键
建不了表、MySQL 8 的 CHECK 约束报错漏堆栈五个真 bug）。无 API Key 时自动用规则引擎离线完成映射。

## License

MIT. See [LICENSE](LICENSE).
