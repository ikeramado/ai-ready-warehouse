"""A readiness score for putting an agent on this database, read from Postgres's catalog.

Seven items, each 0-100 (table and column descriptions are two items; the rest one each, so
a run has seven scores), the total their mean. The rubric was first written for BigQuery and is
rewritten here for Postgres. `score` only reads; it changes nothing.
"""

import re
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql

from safe_data_agent import security, warehouse
from safe_data_agent.warehouse import Config

SCHEMA = "tlc"
READER = "sda_reader"
AGENT_ROLES = ("sda_reader", "sda_uber", "sda_lyft")
COMPANY_COLUMN = "hvfhs_license_num"
SENSITIVE_PATTERN = (
    r"(?i)(^|_)(name|first_name|last_name|email|phone|ssn|address|birth|dob|rider|"
    r"driver_name|plate)($|_)"
)
# Columns the pattern matches by name that hold no personal data: a database role's name and a
# company's licence name. Matched as "table.column"; the pattern itself is not changed.
NOT_PERSONAL = ("company_roles.role_name", "sources.licence_name")
PG_DOCS = "https://www.postgresql.org/docs/current/"
LARGE_TABLE_BYTES = 100 * 1024 * 1024  # a plain table over this size should have an index

_TABLES = "c.relkind IN ('r', 'p') AND n.nspname = 'tlc'"
_COLUMNS = "a.attnum > 0 AND NOT a.attisdropped"

QUERIES = {
    "table_descriptions": (
        "SELECT count(*) AS total, count(d.description) FILTER (WHERE d.description <> '') "
        "AS described FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"LEFT JOIN pg_description d ON d.objoid = c.oid AND d.objsubid = 0 WHERE {_TABLES}"
    ),
    "column_descriptions": (
        "SELECT count(*) AS total, count(d.description) FILTER (WHERE d.description <> '') "
        "AS described FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_attribute a ON a.attrelid = c.oid "
        "LEFT JOIN pg_description d ON d.objoid = c.oid AND d.objsubid = a.attnum "
        f"WHERE {_TABLES} AND {_COLUMNS}"
    ),
    "no_sensitive_columns": (
        "SELECT c.relname || '.' || a.attname FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid "
        f"WHERE {_TABLES} AND {_COLUMNS} AND a.attname ~ %(pattern)s "
        "AND NOT (c.relname || '.' || a.attname) = ANY(%(skip)s) "
        "AND has_column_privilege('sda_reader', c.oid, a.attnum, 'SELECT') ORDER BY 1"
    ),
    "rls_on_company_tables": (
        "SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE {_TABLES} AND EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid "
        f"AND a.attname = 'hvfhs_license_num' AND {_COLUMNS}) ORDER BY 1"
    ),
    "agent_cannot_write": (
        "SELECT r.rolname || ' ' || p.priv || ' ' || c.relname FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "CROSS JOIN pg_roles r CROSS JOIN (VALUES ('INSERT'), ('UPDATE'), ('DELETE'), "
        "('TRUNCATE')) p(priv) WHERE n.nspname = 'tlc' AND c.relkind IN ('r', 'p', 'v', 'm', 'f') "
        "AND r.rolname IN ('sda_reader', 'sda_uber', 'sda_lyft') "
        "AND (has_table_privilege(r.oid, c.oid, p.priv) OR (p.priv IN ('INSERT', 'UPDATE') "
        "AND has_any_column_privilege(r.oid, c.oid, p.priv))) "
        "UNION ALL SELECT r.rolname || ' OWNER ' || c.relname FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_roles r ON r.oid = c.relowner "
        "WHERE n.nspname = 'tlc' AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S') "
        "AND r.rolname IN ('sda_reader', 'sda_uber', 'sda_lyft') ORDER BY 1"
    ),
    "large_tables_indexed": (
        "SELECT count(*) AS large, count(*) FILTER (WHERE EXISTS (SELECT 1 FROM pg_index i "
        "WHERE i.indrelid = c.oid)) AS indexed FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind = 'r' AND n.nspname = 'tlc' AND pg_relation_size(c.oid) > %(min)s"
    ),
    "statistics_current": (
        "SELECT count(*) AS total, count(*) FILTER (WHERE c.reltuples >= 0) AS analyzed "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind = 'r' AND n.nspname = 'tlc'"
    ),
}

SOURCES = {
    "table_descriptions": PG_DOCS + "sql-comment.html",
    "column_descriptions": PG_DOCS + "sql-comment.html",
    "no_sensitive_columns": PG_DOCS + "functions-info.html (has_column_privilege)",
    "rls_on_company_tables": PG_DOCS + "ddl-rowsecurity.html",
    "agent_cannot_write": PG_DOCS + "functions-info.html (has_table_privilege)",
    "large_tables_indexed": PG_DOCS + "indexes.html",
    "statistics_current": PG_DOCS + "sql-analyze.html",
}

ITEMS = tuple(QUERIES)


@dataclass(frozen=True)
class Result:
    name: str
    score: float  # 0-100
    source: str
    query: str
    reason: str


def _share(done: int, total: int) -> float:
    return round(100 * done / total, 1)


def _result(name: str, score: float, reason: str) -> Result:
    return Result(name, score, SOURCES[name], QUERIES[name], reason)


def _count(conn: psycopg.Connection, name: str, what: str) -> Result:
    row = conn.execute(QUERIES[name]).fetchone()
    count, described = row if row else (0, 0)
    if count == 0:
        return _result(name, 0.0, f"no {what} found in schema {SCHEMA}")
    return _result(name, _share(described, count), f"{described} of {count} {what} described")


def _sensitive(conn: psycopg.Connection) -> Result:
    name = "no_sensitive_columns"
    if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (READER,)).fetchone():
        return _result(name, 0.0, f"role {READER} does not exist")
    params = {"pattern": SENSITIVE_PATTERN, "skip": list(NOT_PERSONAL)}
    exposed = [r[0] for r in conn.execute(QUERIES[name], params)]
    if exposed:
        return _result(name, 0.0, f"{READER} can read personal-data columns: {', '.join(exposed)}")
    return _result(name, 100.0, f"{READER} reads no column matching the personal-data pattern")


def _rls(conn: psycopg.Connection) -> Result:
    name = "rls_on_company_tables"
    rows = conn.execute(QUERIES[name]).fetchall()
    if not rows:
        return _result(name, 0.0, f"no table in schema {SCHEMA} has a {COMPANY_COLUMN} column")
    ok = [r[0] for r in rows if r[1] and r[2]]
    bad = [r[0] for r in rows if not (r[1] and r[2])]
    reason = f"{len(ok)} of {len(rows)} company tables have RLS enabled and forced"
    if bad:
        reason += f"; missing on {', '.join(bad)}"
    return _result(name, _share(len(ok), len(rows)), reason)


def _writes(conn: psycopg.Connection) -> Result:
    name = "agent_cannot_write"
    found = conn.execute(
        "SELECT count(*) FROM pg_roles WHERE rolname = ANY(%s)", (list(AGENT_ROLES),)
    ).fetchone()
    if not found or found[0] == 0:
        return _result(name, 0.0, "none of the agent roles exists")
    grants = [r[0] for r in conn.execute(QUERIES[name])]
    if grants:
        return _result(name, 0.0, "agent roles can write: " + "; ".join(grants))
    return _result(name, 100.0, "no write grant or ownership for the agent roles")


def _large(conn: psycopg.Connection) -> Result:
    name = "large_tables_indexed"
    row = conn.execute(QUERIES[name], {"min": LARGE_TABLE_BYTES}).fetchone()
    large, indexed = row if row else (0, 0)
    if large == 0:
        return _result(name, 100.0, "no table over 100 MB")
    return _result(
        name, _share(indexed, large), f"{indexed} of {large} tables over 100 MB have an index"
    )


def _statistics(conn: psycopg.Connection) -> Result:
    """Share of plain tables with a row estimate (`reltuples >= 0`).

    ANALYZE, VACUUM and CREATE INDEX each set it, so it is a proxy for "analyzed", not proof: a
    table indexed but never analyzed still counts. pg_stat views are empty on a fresh copy and the
    server login cannot read pg_stats, so the catalog estimate is what the audit can read.
    """
    name = "statistics_current"
    row = conn.execute(QUERIES[name]).fetchone()
    count, analyzed = row if row else (0, 0)
    if (
        count == 0
    ):  # nothing to share over: scored 0 like the descriptions items, never a divide by 0
        return _result(name, 0.0, f"no tables found in schema {SCHEMA}")
    reason = f"{analyzed} of {count} tables have a row estimate"
    return _result(name, _share(analyzed, count), reason)


def score(conn: psycopg.Connection) -> list[Result]:
    """Audit the database; one Result per rubric item. A missing tlc schema scores 0 each."""
    schema = conn.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (SCHEMA,)).fetchone()
    if not schema:
        return [_result(n, 0.0, f"schema {SCHEMA} does not exist") for n in ITEMS]
    return [
        _count(conn, "table_descriptions", "tables"),
        _count(conn, "column_descriptions", "columns"),
        _sensitive(conn),
        _rls(conn),
        _writes(conn),
        _large(conn),
        _statistics(conn),
    ]


def total(results: list[Result]) -> float:
    return round(sum(r.score for r in results) / len(results), 1) if results else 0.0


def report(results: list[Result]) -> str:
    lines = []
    for r in results:
        lines += [
            f"{r.name}: {r.score:g}/100 - {r.reason}",
            f"  source: {r.source}",
            f"  query: {r.query}",
        ]
    lines.append(f"total: {total(results):g}/100")
    return "\n".join(lines)


def is_sensitive(column: str) -> bool:
    """The module's pattern in Python, for tests and callers that hold a column name."""
    return re.search(SENSITIVE_PATTERN, column) is not None


SF_DOCS = "https://docs.snowflake.com/en/"
SF_SOURCES = {
    "table_descriptions": SF_DOCS + "sql-reference/info-schema/tables",
    "column_descriptions": SF_DOCS + "sql-reference/info-schema/columns",
    "no_sensitive_columns": SF_DOCS + "sql-reference/info-schema/columns",
    "rls_on_company_tables": SF_DOCS + "sql-reference/functions/policy_references",
    "agent_cannot_write": SF_DOCS + "sql-reference/sql/show-grants",
    "statement_timeout": SF_DOCS + "sql-reference/parameters#statement-timeout-in-seconds",
    "resource_monitor": SF_DOCS + "sql-reference/sql/show-warehouses",
}
SF_ITEMS = tuple(SF_SOURCES)
MAX_TIMEOUT_SECONDS = 300
_SF_WRITE_OK = ("USAGE", "SELECT")


def _sf_rows(cur: Any) -> list[dict[str, Any]]:
    """Rows as dicts with lower-case column names, as SHOW output gives them."""
    names = [d[0].lower() for d in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


def _sf_run(conn: Any, statement: str) -> Any:
    cur = conn.cursor()
    cur.execute(statement)
    return cur


def _sf_share(conn: Any, name: str, view: str, what: str) -> Result:
    query = (
        "SELECT COUNT(*), COUNT(CASE WHEN COMMENT <> '' THEN 1 END) "
        f"FROM INFORMATION_SCHEMA.{view} WHERE TABLE_SCHEMA = 'TLC'"
    )
    row = _sf_run(conn, query).fetchone()
    count, described = row if row else (0, 0)
    if not count:
        return Result(name, 0.0, SF_SOURCES[name], query, f"no {what} found in schema TLC")
    reason = f"{described} of {count} {what} described"
    return Result(name, _share(described, count), SF_SOURCES[name], query, reason)


def _sf_sensitive(conn: Any) -> Result:
    name = "no_sensitive_columns"
    tables = ", ".join(f"'{t}'" for t in warehouse.READABLE)
    query = (
        "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
        f"WHERE TABLE_SCHEMA = 'TLC' AND TABLE_NAME IN ({tables}) ORDER BY 1, 2"
    )
    exposed = []
    for table, column in _sf_run(conn, query).fetchall():
        full = f"{table}.{column}".lower()
        if is_sensitive(column) and full not in NOT_PERSONAL:
            exposed.append(full)
    if exposed:
        reason = f"the company roles can read personal-data columns: {', '.join(exposed)}"
        return Result(name, 0.0, SF_SOURCES[name], query, reason)
    reason = "the company roles read no column matching the personal-data pattern"
    return Result(name, 100.0, SF_SOURCES[name], query, reason)


def _sf_rls(conn: Any, config: Config) -> Result:
    name = "rls_on_company_tables"
    query = (
        "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'TLC' "
        f"AND COLUMN_NAME = '{COMPANY_COLUMN.upper()}' ORDER BY 1"
    )
    tables = [r[0] for r in _sf_run(conn, query).fetchall()]
    if not tables:
        reason = f"no table in schema TLC has a {COMPANY_COLUMN} column"
        return Result(name, 0.0, SF_SOURCES[name], query, reason)
    ok, bad = [], []
    for table in tables:
        refs = _sf_run(conn, warehouse.policy_references(config, table)).fetchall()
        active = any(str(r[4]).upper() == "ACTIVE" for r in warehouse.row_policies(refs))
        (ok if active else bad).append(table)
    reason = f"{len(ok)} of {len(tables)} company tables have an active row access policy"
    if bad:
        reason += f"; missing on {', '.join(bad)}"
    return Result(name, _share(len(ok), len(tables)), SF_SOURCES[name], query, reason)


def _sf_writes(conn: Any, config: Config) -> Result:
    name = "agent_cannot_write"
    first = ""
    found = []
    for company in security.COMPANIES:
        role = warehouse.ident(config.roles[company])
        statement = f"SHOW GRANTS TO ROLE {role}"
        first = first or statement
        for g in _sf_rows(_sf_run(conn, statement)):
            privilege, on = str(g["privilege"]).upper(), str(g["granted_on"]).upper()
            if privilege not in _SF_WRITE_OK or on == "ROLE":
                found.append(f"{role} {privilege} on {on} {g.get('name', '')}".strip())
    if found:
        return Result(name, 0.0, SF_SOURCES[name], first, "agent roles hold: " + "; ".join(found))
    reason = "the company roles hold only USAGE and SELECT, and no role"
    return Result(name, 100.0, SF_SOURCES[name], first, reason)


def _sf_timeout(conn: Any, config: Config) -> Result:
    name = "statement_timeout"
    wh = warehouse.ident(config.warehouse)
    query = f"SHOW PARAMETERS LIKE 'STATEMENT_TIMEOUT_IN_SECONDS' IN WAREHOUSE {wh}"
    rows = _sf_rows(_sf_run(conn, query))
    try:
        seconds = int(float(rows[0]["value"])) if rows else 0
    except (TypeError, ValueError):
        seconds = 0
    if 1 <= seconds <= MAX_TIMEOUT_SECONDS:
        reason = f"warehouse {wh} cuts a statement at {seconds} s"
        return Result(name, 100.0, SF_SOURCES[name], query, reason)
    reason = f"warehouse {wh} has a statement timeout of {seconds} s, not 1 to 300"
    return Result(name, 0.0, SF_SOURCES[name], query, reason)


def _sf_monitor(conn: Any, config: Config) -> Result:
    name = "resource_monitor"
    wh = warehouse.ident(config.warehouse)
    query = f"SHOW WAREHOUSES LIKE '{wh}'"
    rows = _sf_rows(_sf_run(conn, query))
    monitor = str(rows[0].get("resource_monitor") or "") if rows else ""
    if monitor and monitor.lower() != "null":
        return Result(name, 100.0, SF_SOURCES[name], query, f"warehouse {wh} has monitor {monitor}")
    return Result(name, 0.0, SF_SOURCES[name], query, f"warehouse {wh} has no resource monitor")


def score_snowflake(conn: Any, config: Config) -> list[Result]:
    """Audit the Snowflake database, run as the owner; the Postgres items, then two of its own."""
    return [
        _sf_share(conn, "table_descriptions", "TABLES", "tables"),
        _sf_share(conn, "column_descriptions", "COLUMNS", "columns"),
        _sf_sensitive(conn),
        _sf_rls(conn, config),
        _sf_writes(conn, config),
        _sf_timeout(conn, config),
        _sf_monitor(conn, config),
    ]


def store(
    conn: psycopg.Connection,
    warehouse_name: str,
    results: list[Result],
    reader: str = security.SERVER_ROLE,
) -> None:
    """Keep the report in sda.readiness_reports, where the safe server's login can read it."""
    with conn.transaction():
        conn.execute("CREATE SCHEMA IF NOT EXISTS sda")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS sda.readiness_reports (id bigserial PRIMARY KEY, "
            "at timestamptz NOT NULL DEFAULT now(), warehouse text NOT NULL, "
            "total numeric NOT NULL, report text NOT NULL)"
        )
        conn.execute("REVOKE ALL ON sda.readiness_reports FROM PUBLIC")
        conn.execute("REVOKE ALL ON SEQUENCE sda.readiness_reports_id_seq FROM PUBLIC")
        conn.execute(
            "INSERT INTO sda.readiness_reports (warehouse, total, report) VALUES (%s, %s, %s)",
            (warehouse_name, total(results), report(results)),
        )
        if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (reader,)).fetchone():
            who = sql.Identifier(reader)
            conn.execute(sql.SQL("REVOKE ALL ON sda.readiness_reports FROM {}").format(who))
            conn.execute(sql.SQL("GRANT SELECT ON sda.readiness_reports TO {}").format(who))
