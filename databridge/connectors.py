"""Database connectors for DataBridge.

Everything goes through Python's DB-API 2.0, so adding a database means
adding one small dialect branch here, not a new code path elsewhere.

Connection strings:
    sqlite:///path/to/file.db        (stdlib sqlite3, works out of the box)
    mysql://user:pass@host:3306/db  (requires: pip install pymysql)
    postgresql://user:pass@host/db  (requires: pip install psycopg; psycopg2 also works)
"""

from __future__ import annotations

import sqlite3
from urllib.parse import unquote, urlparse


class DriverMissingError(RuntimeError):
    pass


class DatabaseConnectionError(RuntimeError):
    """The database could not be reached or opened. The message names
    the target (never the password) so the CLI can report it cleanly
    instead of dumping a driver traceback."""


class Database:
    """A thin wrapper around a DB-API 2.0 connection with dialect helpers."""

    def __init__(self, conn_str: str):
        self.conn_str = conn_str
        self.dialect, self._conn = self._open(conn_str)
        # DB-API paramstyles: sqlite3 uses "?", pymysql/psycopg use "%s".
        self.placeholder = "?" if self.dialect == "sqlite" else "%s"

    # -- connection handling -------------------------------------------------

    @staticmethod
    def _open(conn_str: str):
        parsed = urlparse(conn_str)
        scheme = parsed.scheme.lower()

        if scheme == "sqlite":
            # sqlite:///relative.db  ->  relative.db
            # sqlite:////abs/path.db ->  /abs/path.db
            path = conn_str[len("sqlite://"):]
            if path.startswith("/") and not conn_str.startswith("sqlite:////"):
                path = path[1:]
            if not path:
                raise ValueError(f"Invalid SQLite connection string: {conn_str!r}")
            try:
                return "sqlite", sqlite3.connect(path)
            except sqlite3.Error as exc:
                raise DatabaseConnectionError(
                    f"could not open SQLite database {path!r}: {exc}"
                ) from exc

        if scheme == "mysql":
            try:
                import pymysql
            except ImportError as exc:
                raise DriverMissingError(
                    "MySQL support requires the pymysql driver. "
                    "Install it with: pip install \"pymysql[rsa]\" "
                    "(the rsa extra is required for MySQL 8 "
                    "caching_sha2_password authentication)"
                ) from exc
            # No autocommit: --replace relies on DELETE + inserts sharing
            # one transaction (committed explicitly by the caller), so a
            # failed run leaves the previous target contents intact.
            try:
                conn = pymysql.connect(
                    host=parsed.hostname or "localhost",
                    port=parsed.port or 3306,
                    user=unquote(parsed.username or ""),
                    password=unquote(parsed.password or ""),
                    database=parsed.path.lstrip("/"),
                    autocommit=False,
                )
            except Exception as exc:
                raise DatabaseConnectionError(
                    f"could not connect to MySQL database "
                    f"{parsed.path.lstrip('/')!r} at "
                    f"{parsed.hostname or 'localhost'}:{parsed.port or 3306}: {exc}"
                ) from exc
            return "mysql", conn

        if scheme in ("postgresql", "postgres"):
            try:
                import psycopg
            except ImportError:
                try:
                    import psycopg2 as psycopg  # type: ignore[no-redef]
                except ImportError as exc:
                    raise DriverMissingError(
                        "PostgreSQL support requires the psycopg driver. "
                        "Install it with: pip install psycopg"
                    ) from exc
            # No autocommit: --replace relies on DELETE + inserts sharing
            # one transaction (committed explicitly by the caller), so a
            # failed run leaves the previous target contents intact.
            # (This connector previously set autocommit=True, which would
            # have committed the DELETE before the inserts ran; the
            # atomic behavior is covered by
            # test_pg_replace_is_atomic_on_failure.)
            try:
                conn = psycopg.connect(
                    host=parsed.hostname or "localhost",
                    port=parsed.port or 5432,
                    user=unquote(parsed.username or ""),
                    password=unquote(parsed.password or ""),
                    dbname=parsed.path.lstrip("/"),
                )
            except Exception as exc:
                raise DatabaseConnectionError(
                    f"could not connect to PostgreSQL database "
                    f"{parsed.path.lstrip('/')!r} at "
                    f"{parsed.hostname or 'localhost'}:{parsed.port or 5432}: {exc}"
                ) from exc
            return "postgresql", conn

        raise ValueError(
            f"Unsupported connection string scheme {scheme!r}. "
            "Use sqlite:///, mysql:// or postgresql://"
        )

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # -- dialect helpers ------------------------------------------------------

    def quote(self, identifier: str) -> str:
        if self.dialect == "mysql":
            return "`" + identifier.replace("`", "``") + "`"
        return '"' + identifier.replace('"', '""') + '"'

    def execute(self, sql: str, params=()):
        cur = self._conn.cursor()
        cur.execute(sql, params)
        return cur

    def query(self, sql: str, params=()) -> list[tuple]:
        return self.execute(sql, params).fetchall()

    def commit(self) -> None:
        self._conn.commit()

    # -- catalog inspection ---------------------------------------------------

    def list_tables(self) -> list[str]:
        if self.dialect == "sqlite":
            rows = self.query(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        elif self.dialect == "mysql":
            # BASE TABLE only: information_schema.tables also lists views,
            # and a view is not a migratable table (inspecting one is fine,
            # but planning inserts into it is not).
            rows = self.query(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE' "
                "ORDER BY table_name"
            )
        else:  # postgresql
            rows = self.query(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' "
                "ORDER BY table_name"
            )
        return [r[0] for r in rows]

    def table_columns(self, table: str) -> list[dict]:
        if self.dialect == "sqlite":
            rows = self.query(f"PRAGMA table_info({self.quote(table)})")
            return [
                {
                    "name": r[1],
                    "declared_type": (r[2] or "TEXT").upper(),
                    "nullable": not bool(r[3]),
                    "pk": bool(r[5]),
                }
                for r in rows
            ]
        rows = self.query(
            "SELECT column_name, data_type, is_nullable, "
            "COALESCE(character_maximum_length, 0), "
            + ("column_type " if self.dialect == "mysql" else "'' ")
            + "FROM information_schema.columns "
            f"WHERE table_name = {self.placeholder} "
            + (
                "AND table_schema = DATABASE() "
                if self.dialect == "mysql"
                else "AND table_schema = current_schema() "
            )
            + "ORDER BY ordinal_position",
            (table,),
        )
        pk_rows = self.query(
            "SELECT column_name FROM information_schema.key_column_usage "
            f"WHERE table_name = {self.placeholder} AND constraint_name = 'PRIMARY'"
            if self.dialect == "mysql"
            # Match on pg_class.relname, not %s::regclass: a regclass cast
            # folds unquoted names to lowercase, so a mixed-case table
            # ("UserNotes") would raise "relation does not exist".
            else "SELECT a.attname FROM pg_index i "
            "JOIN pg_class c ON c.oid = i.indrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
            f"WHERE c.relname = {self.placeholder} "
            "AND n.nspname = current_schema() AND i.indisprimary",
            (table,),
        )
        pks = {r[0] for r in pk_rows}

        def declared(row) -> str:
            # MySQL BOOLEAN is an alias for TINYINT(1): data_type alone
            # says "tinyint", which would classify the column as int and
            # make the planner convert 'yes'/'no' text with to_int
            # (rejecting every row). column_type keeps the (1) width
            # MySQL reserves for boolean semantics, so use it.
            if self.dialect == "mysql" and (row[4] or "").lower() == "tinyint(1)":
                return "BOOLEAN"
            return (row[1] or "text").upper()

        return [
            {
                "name": r[0],
                "declared_type": declared(r),
                "nullable": r[2] == "YES",
                "pk": r[0] in pks,
            }
            for r in rows
        ]

    def table_profile(self, table: str, sample_limit: int = 100) -> dict:
        """Row count, per-column null counts and sample values for one table."""
        columns = self.table_columns(table)
        col_names = [c["name"] for c in columns]
        q = self.quote

        null_exprs = ", ".join(
            f"SUM(CASE WHEN {q(c)} IS NULL THEN 1 ELSE 0 END)" for c in col_names
        )
        stats = self.query(
            f"SELECT COUNT(*), {null_exprs} FROM {q(table)}"
        )[0]
        row_count = stats[0]
        null_counts = {c: (stats[i + 1] or 0) for i, c in enumerate(col_names)}

        select_cols = ", ".join(q(c) for c in col_names)
        sample_rows = self.query(
            f"SELECT {select_cols} FROM {q(table)} LIMIT {int(sample_limit)}"
        )
        samples: dict[str, list] = {c: [] for c in col_names}
        for row in sample_rows:
            for i, c in enumerate(col_names):
                if row[i] is not None and len(samples[c]) < 8:
                    samples[c].append(row[i])

        for col in columns:
            col["family"] = type_family(col["declared_type"])
            col["null_count"] = int(null_counts[col["name"]])
            col["samples"] = samples[col["name"]]

        return {"name": table, "row_count": int(row_count), "columns": columns}

    def inspect(self) -> dict:
        """Full catalog profile of the database."""
        return {
            "connection": self.conn_str,
            "dialect": self.dialect,
            "tables": [self.table_profile(t) for t in self.list_tables()],
        }

    # -- DDL ------------------------------------------------------------------

    def create_table_if_missing(self, table: str, columns: list[dict]) -> None:
        q = self.quote
        defs = []
        pk_cols = []
        for col in columns:
            sql_type = sql_type_for(self.dialect, col.get("type") or col.get("declared_type", "TEXT"))
            if self.dialect == "mysql" and col.get("pk"):
                # MySQL cannot index TEXT/BLOB without a key length
                # (error 1170); a text/blob primary key must be spelled
                # as a bounded VARCHAR/VARBINARY instead.
                family = type_family(col.get("type") or col.get("declared_type", "TEXT"))
                if family == "text":
                    sql_type = "VARCHAR(255)"
                elif family == "blob":
                    sql_type = "VARBINARY(255)"
            piece = f"{q(col['name'])} {sql_type}"
            if col.get("pk"):
                pk_cols.append(col["name"])
            elif col.get("nullable") is False:
                piece += " NOT NULL"
            defs.append(piece)
        if pk_cols:
            # Table-level constraint: inline "PRIMARY KEY" per column is a
            # syntax error for composite keys on every dialect.
            defs.append(f"PRIMARY KEY ({', '.join(q(c) for c in pk_cols)})")
        self.execute(f"CREATE TABLE IF NOT EXISTS {q(table)} ({', '.join(defs)})")
        self.commit()


# -- type helpers ---------------------------------------------------------------

_INT_TYPES = {"INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "SERIAL", "BIGSERIAL"}
_FLOAT_TYPES = {"REAL", "FLOAT", "DOUBLE", "DOUBLE PRECISION", "DECIMAL", "NUMERIC", "MONEY"}
_BOOL_TYPES = {"BOOLEAN", "BOOL"}
_DATE_TYPES = {"DATE"}
_DATETIME_TYPES = {"DATETIME", "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE", "TIMESTAMP WITH TIME ZONE"}


def type_family(declared_type: str) -> str:
    """Map a declared SQL type to a coarse family: int/float/bool/date/datetime/text/blob."""
    t = (declared_type or "TEXT").upper().strip()
    base = t.split("(")[0].strip()
    if base in _INT_TYPES or base.endswith("INT") or base == "BIT":
        # BIT is a bitfield integer (MySQL BIT(1) is the boolean-ish
        # special case); drivers hand it back as bytes, which the
        # int transforms/canonicalization in migrate.py understand.
        return "int"
    if base in _FLOAT_TYPES:
        return "float"
    if base in _BOOL_TYPES:
        return "bool"
    if base in _DATE_TYPES:
        return "date"
    if base in _DATETIME_TYPES or base.startswith("TIMESTAMP"):
        return "datetime"
    if "BLOB" in base or "BYTEA" in base:
        return "blob"
    return "text"


def sql_type_for(dialect: str, declared_type: str) -> str:
    """Translate a type from a plan/schema into the target dialect's spelling."""
    family = type_family(declared_type)
    if dialect == "sqlite":
        return {
            "int": "INTEGER", "float": "REAL", "bool": "BOOLEAN",
            "date": "DATE", "datetime": "DATETIME", "text": "TEXT", "blob": "BLOB",
        }[family]
    if dialect == "mysql":
        return {
            "int": "BIGINT", "float": "DOUBLE", "bool": "BOOLEAN",
            "date": "DATE", "datetime": "DATETIME", "text": "TEXT", "blob": "BLOB",
        }[family]
    return {  # postgresql
        "int": "BIGINT", "float": "DOUBLE PRECISION", "bool": "BOOLEAN",
        "date": "DATE", "datetime": "TIMESTAMP", "text": "TEXT", "blob": "BYTEA",
    }[family]
