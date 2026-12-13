"""A copy of every table an approved statement touches, taken in the statement's transaction.

The copies live in schema `sda_snapshots`, which no analyst role can use, and are listed in
`sda.snapshots` with the table's definition (`ddl`, from pg_dump). `restore` puts a snapshot's
rows back, and first recreates a dropped table from its `ddl`. Code never deletes a snapshot.
"""

import os
import subprocess
from typing import Any

import psycopg
from pglast import parse_sql
from pglast.enums import DropBehavior, ObjectType
from pglast.visitors import Visitor
from psycopg import sql

from safe_data_agent import metrics, pg

SCHEMA = "sda_snapshots"
HASH_CHARS = 12
NAME_TRIES = 1000  # candidate snapshot names tried per table; then the snapshot fails
# Session settings a pg_dump script changes; restore puts each back after running it.
DUMP_SETTINGS = (
    "statement_timeout",
    "lock_timeout",
    "idle_in_transaction_session_timeout",
    "client_encoding",
    "standard_conforming_strings",
    "check_function_bodies",
    "xmloption",
    "client_min_messages",
    "row_security",
    "search_path",
    "default_tablespace",
    "default_table_access_method",
)
PG_DUMP_TIMEOUT = 60  # seconds; on expiry the snapshot fails and the statement does not run
NAME_MAX = 63  # Postgres identifier length


class Unsnapshottable(Exception):
    """A statement writes tables that cannot be named from its text, so no copy can be taken."""


class RestoreRefused(Exception):
    """A snapshot cannot be restored as it is; the message says why."""


def _qualified(schema: str | None, name: str) -> str:
    """`schema.name` as written; a bare `name` when unqualified, which `take` resolves."""
    return f"{schema}.{name}" if schema else name


class _Targets(Visitor):  # type: ignore[misc]
    """The tables any statement in a tree writes, drops, truncates or alters."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: list[str] = []
        self.unnamed: list[str] = []
        self.if_exists = False

    def visit_DoStmt(self, ancestors: Any, node: Any) -> None:
        self.unnamed.append("DO")

    def visit_CallStmt(self, ancestors: Any, node: Any) -> None:
        self.unnamed.append("CALL")

    def visit_ExecuteStmt(self, ancestors: Any, node: Any) -> None:
        self.unnamed.append("EXECUTE")

    def _add(self, rel: Any) -> None:
        if rel is None:
            return
        name = _qualified(rel.schemaname, rel.relname)
        if name not in self.tables:
            self.tables.append(name)

    def visit_InsertStmt(self, ancestors: Any, node: Any) -> None:
        self._add(node.relation)

    def visit_UpdateStmt(self, ancestors: Any, node: Any) -> None:
        self._add(node.relation)

    def visit_DeleteStmt(self, ancestors: Any, node: Any) -> None:
        self._add(node.relation)

    def visit_MergeStmt(self, ancestors: Any, node: Any) -> None:
        self._add(node.relation)

    def visit_TruncateStmt(self, ancestors: Any, node: Any) -> None:
        for rel in node.relations or ():
            self._add(rel)

    def visit_AlterTableStmt(self, ancestors: Any, node: Any) -> None:
        if node.objtype == ObjectType.OBJECT_TABLE:
            self.if_exists = self.if_exists or bool(node.missing_ok)
            self._add(node.relation)

    def visit_RenameStmt(self, ancestors: Any, node: Any) -> None:
        if node.relationType == ObjectType.OBJECT_TABLE or (
            node.renameType == ObjectType.OBJECT_TABLE
        ):
            self._add(node.relation)

    def visit_CopyStmt(self, ancestors: Any, node: Any) -> None:
        if node.is_from:
            self._add(node.relation)

    def visit_DropStmt(self, ancestors: Any, node: Any) -> None:
        if node.removeType == ObjectType.OBJECT_TABLE:
            self.if_exists = self.if_exists or bool(node.missing_ok)
        if (
            node.removeType == ObjectType.OBJECT_SCHEMA
            and node.behavior == DropBehavior.DROP_CASCADE
        ):
            self.unnamed.append("DROP SCHEMA ... CASCADE")
        if node.removeType != ObjectType.OBJECT_TABLE:
            return
        for obj in node.objects or ():
            parts = [p.sval for p in obj]
            if len(parts) >= 2:
                self.tables.append(_qualified(parts[-2], parts[-1]))
            elif parts:
                self.tables.append(_qualified(None, parts[0]))


def tables_touched(sql_text: str) -> list[str]:
    """The `schema.table` names a statement writes or drops; empty when it changes no table.

    Raises Unsnapshottable for a statement whose tables its text does not name (DO, CALL,
    EXECUTE, DROP SCHEMA ... CASCADE): it must not run without a copy.
    """
    visitor = _Targets()
    for stmt in parse_sql(sql_text):
        visitor(stmt.stmt)
    if visitor.unnamed:
        raise Unsnapshottable(
            f"{visitor.unnamed[0]} writes tables its text does not name; no snapshot can be taken"
        )
    seen: list[str] = []
    for name in visitor.tables:
        if name not in seen:
            seen.append(name)
    return seen


def is_if_exists(sql_text: str) -> bool:
    """True when a DROP TABLE or ALTER TABLE in the text says IF EXISTS: a missing table is fine."""
    visitor = _Targets()
    for stmt in parse_sql(sql_text):
        visitor(stmt.stmt)
    return visitor.if_exists


def install(owner_conn: psycopg.Connection) -> None:
    """Create schema sda_snapshots and table sda.snapshots; safe to run again."""
    with owner_conn.transaction():
        owner_conn.execute("CREATE SCHEMA IF NOT EXISTS sda")
        owner_conn.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        owner_conn.execute(
            "CREATE TABLE IF NOT EXISTS sda.snapshots ("
            "id bigserial PRIMARY KEY, sha256 text NOT NULL, source_table text NOT NULL, "
            "snapshot_table text NOT NULL, row_count bigint NOT NULL, "
            "taken_at timestamptz NOT NULL DEFAULT now(), ddl text)"
        )
        owner_conn.execute(
            "ALTER TABLE sda.snapshots ADD COLUMN IF NOT EXISTS warehouse text NOT NULL "
            "DEFAULT 'postgres'"
        )
        owner_conn.execute("REVOKE ALL ON SCHEMA sda FROM PUBLIC")
        owner_conn.execute("REVOKE ALL ON ALL TABLES IN SCHEMA sda FROM PUBLIC")
        owner_conn.execute(f"REVOKE ALL ON SCHEMA {SCHEMA} FROM PUBLIC")
        owner_conn.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA {SCHEMA} FROM PUBLIC")


def _ddl(owner_conn: psycopg.Connection, table: str) -> str:
    info = owner_conn.info
    schema, name = table.split(".", 1)
    # --table takes a pattern; the quoted form names exactly this table.
    exact = sql.Identifier(schema, name).as_string()
    env = dict(os.environ)
    if info.password:
        env["PGPASSWORD"] = info.password
    cmd = [
        str(pg.bin_dir() / "pg_dump"),
        "--schema-only",
        "--table",
        exact,
        "-h",
        str(info.host),
        "-p",
        str(info.port),
        "-U",
        info.user,
        info.dbname,
    ]
    done = subprocess.run(
        cmd, capture_output=True, text=True, check=True, timeout=PG_DUMP_TIMEOUT, env=env
    )
    # psql meta-commands (\restrict) in newer pg_dump output are not SQL.
    return "\n".join(ln for ln in done.stdout.splitlines() if not ln.startswith("\\"))


def _snapshot_name(owner_conn: psycopg.Connection, table: str, sha256: str) -> str:
    """`<table>__<hash12>`, or with the schema in front, or numbered: the first name still free."""
    schema, plain = table.split(".", 1)
    for base in (plain, f"{schema}__{plain}"):
        for n in range(1, NAME_TRIES + 1):
            suffix = f"__{sha256[:HASH_CHARS]}" + (f"_{n}" if n > 1 else "")
            name = base[: NAME_MAX - len(suffix)] + suffix
            free = owner_conn.execute(
                "SELECT to_regclass(%s)", (sql.Identifier(SCHEMA, name).as_string(),)
            ).fetchone()
            if free == (None,):
                return name
    raise RuntimeError(f"no free snapshot name for {table} after {NAME_TRIES} tries")


def _resolve(owner_conn: psycopg.Connection, table: str) -> tuple[str, str] | None:
    """The (schema, name) a name as written reaches through the session's search_path."""
    ident = sql.Identifier(*table.split(".", 1)) if "." in table else sql.Identifier(table)
    row = owner_conn.execute(
        "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.oid = to_regclass(%s)",
        (ident.as_string(),),
    ).fetchone()
    return None if row is None else (row[0], row[1])


def _referencing(owner_conn: psycopg.Connection, schema: str, name: str) -> list[tuple[str, str]]:
    """The table and every table that references it by foreign key, directly or through others."""
    rows = owner_conn.execute(
        "WITH RECURSIVE r(oid) AS (SELECT %s::regclass::oid UNION "
        "SELECT c.conrelid FROM pg_constraint c JOIN r ON c.confrelid = r.oid "
        "WHERE c.contype = 'f') "
        "SELECT n.nspname, t.relname FROM r JOIN pg_class t ON t.oid = r.oid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace",
        (sql.Identifier(schema, name).as_string(),),
    ).fetchall()
    return [(r[0], r[1]) for r in rows]


def take(
    owner_conn: psycopg.Connection,
    tables: list[str],
    sha256: str,
    cascade: bool = False,
    missing_ok: bool = False,
) -> list[int]:
    """Copy each existing table into sda_snapshots and record it; returns the snapshot ids.

    Runs in the caller's transaction, so a failure rolls the statement back with it. A name
    is resolved as the statement will resolve it (search_path); one that reaches no table
    raises, so the statement does not run without a copy, unless `missing_ok` (the statement
    says IF EXISTS), where that name is skipped and the statement does nothing. With
    `cascade`, tables that reference a named one by foreign key (TRUNCATE ... CASCADE,
    ON DELETE CASCADE) are copied too.
    """
    ids: list[int] = []
    with owner_conn.transaction():
        resolved: list[tuple[str, str]] = []
        for written in tables:
            found = _resolve(owner_conn, written)
            if found is None and missing_ok:
                continue
            if found is None:
                raise psycopg.errors.UndefinedTable(f"cannot snapshot {written}: no such table")
            for hit in [found, *(_referencing(owner_conn, *found) if cascade else [])]:
                if hit not in resolved:
                    resolved.append(hit)
        for schema, name in resolved:
            table = f"{schema}.{name}"
            source = sql.Identifier(schema, name)
            copy = _snapshot_name(owner_conn, table, sha256)
            target = sql.Identifier(SCHEMA, copy)
            owner_conn.execute(
                sql.SQL("CREATE TABLE {} AS SELECT * FROM {}").format(target, source)
            )
            count = owner_conn.execute(sql.SQL("SELECT count(*) FROM {}").format(target)).fetchone()
            assert count is not None
            row = owner_conn.execute(
                "INSERT INTO sda.snapshots (sha256, source_table, snapshot_table, row_count, ddl) "
                "VALUES (%s, %s, %s, %s, %s) RETURNING id",
                (sha256, table, copy, count[0], _ddl(owner_conn, table)),
            ).fetchone()
            assert row is not None
            ids.append(row[0])
    return ids


def _columns(owner_conn: psycopg.Connection, schema: str, name: str) -> list[str]:
    rows = owner_conn.execute(
        "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0 "
        "AND NOT attisdropped AND attgenerated = '' ORDER BY attnum",
        (sql.Identifier(schema, name).as_string(),),
    ).fetchall()
    return [r[0] for r in rows]


def restore(owner_conn: psycopg.Connection, snapshot_id: int) -> int:
    """Replace the table's rows with the snapshot's, in one transaction; returns the row count.

    A dropped table is first recreated from the recorded ddl. A table that gained columns
    since the snapshot is refused, naming them.
    """
    with owner_conn.transaction():
        row = owner_conn.execute(
            "SELECT source_table, snapshot_table, ddl FROM sda.snapshots WHERE id = %s",
            (snapshot_id,),
        ).fetchone()
        if row is None:
            raise RestoreRefused(f"no snapshot {snapshot_id}")
        table, copy, ddl = row
        schema, name = table.split(".", 1)
        target = sql.Identifier(schema, name)
        if owner_conn.execute("SELECT to_regclass(%s)", (target.as_string(),)).fetchone() == (
            None,
        ):
            if not ddl:
                raise RestoreRefused(f"{table} is gone and snapshot {snapshot_id} has no ddl")
            saved = {
                s: owner_conn.execute("SELECT current_setting(%s)", (s,)).fetchone()
                for s in DUMP_SETTINGS
            }
            owner_conn.execute(ddl)  # type: ignore[call-overload]
            for setting, value in saved.items():  # the dump's own SETs must not outlive it
                assert value is not None
                owner_conn.execute("SELECT set_config(%s, %s, false)", (setting, value[0]))
        else:
            old = _columns(owner_conn, SCHEMA, copy)
            now = _columns(owner_conn, schema, name)
            new = [c for c in now if c not in old]
            if new:
                raise RestoreRefused(
                    f"{table} has new columns since snapshot {snapshot_id}: {', '.join(new)}"
                )
            gone = [c for c in old if c not in now]
            if gone:
                raise RestoreRefused(
                    f"{table} lost columns since snapshot {snapshot_id}: {', '.join(gone)}"
                )
            owner_conn.execute(sql.SQL("TRUNCATE {}").format(target))
        writable = set(_columns(owner_conn, schema, name))  # not the generated ones
        cols = sql.SQL(", ").join(
            sql.Identifier(c) for c in _columns(owner_conn, SCHEMA, copy) if c in writable
        )
        cur = owner_conn.execute(
            sql.SQL("INSERT INTO {} ({}) OVERRIDING SYSTEM VALUE SELECT {} FROM {}").format(
                target, cols, cols, sql.Identifier(SCHEMA, copy)
            )
        )
        count = max(cur.rowcount, 0)
        _advance_sequences(owner_conn, schema, name, sorted(writable))
        # After every restore: a restored table can feed trips through a trigger or a cascade.
        metrics.refresh_if_present(owner_conn)  # inside this transaction: one commit
        return count


def _advance_sequences(
    owner_conn: psycopg.Connection, schema: str, name: str, columns: list[str]
) -> None:
    """Move each serial or identity sequence of the table past its restored maximum.

    A recreated table's sequences start again at 1, and the restored rows keep their old ids.
    A sequence is only moved forward, never back.
    """
    table = sql.Identifier(schema, name)
    for column in columns:
        seq = owner_conn.execute(
            "SELECT pg_get_serial_sequence(%s, %s)", (table.as_string(), column)
        ).fetchone()
        if seq is None or seq[0] is None:
            continue
        top = owner_conn.execute(
            sql.SQL("SELECT max({}) FROM {}").format(sql.Identifier(column), table)
        ).fetchone()
        if top is None or top[0] is None:
            continue
        owner_conn.execute(
            "SELECT setval(%s, greatest(%s, coalesce(pg_sequence_last_value(%s::regclass), 1)))",
            (seq[0], top[0], seq[0]),
        )
