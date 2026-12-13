"""The TLC data in Snowflake: the connection, the load and the daily table.

The approvals, the log, the limits and the off switch stay in the local Postgres; only the data
lives here. Identifiers are unquoted, so Snowflake stores them upper case and the lower-case
names of `load` reach them. Snowflake has no transaction around DDL: `load` drops what it created
when it fails.
"""

import csv
import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import snowflake.connector

from safe_data_agent import load as pgload
from safe_data_agent import metrics, security

DATABASE = "SDA"
SCHEMA = "TLC"
WAREHOUSE = "SDA_WH"
ROLES = {"owner": "SDA_OWNER", "uber": "SDA_UBER", "lyft": "SDA_LYFT"}
DAILY = "DAILY"
STAGE = "SDA_LOAD"


POLICY = "COMPANY_ROWS"
READABLE = ("TRIPS", "ZONES", "DAILY")  # the tables the company roles may SELECT, nothing else
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


class WarehouseError(Exception):
    """The warehouse step was refused or failed; the tables it created are dropped."""


@dataclass(frozen=True)
class Config:
    account: str
    key_dir: Path
    database: str = DATABASE
    warehouse: str = WAREHOUSE
    roles: Mapping[str, str] = field(default_factory=lambda: dict(ROLES))

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Config":
        account = env.get("SDA_SF_ACCOUNT")
        if not account:
            raise WarehouseError("SDA_SF_ACCOUNT is not set: it names the Snowflake account")
        return cls(
            account=account,
            key_dir=Path(env.get("SDA_SF_KEYS") or "~/.config/sda/keys").expanduser(),
            database=env.get("SDA_SF_DATABASE") or DATABASE,
            warehouse=env.get("SDA_SF_WAREHOUSE") or WAREHOUSE,
        )

    def company_database(self, who: str) -> str:
        """The database of secure views a company reads: `<database>_<COMPANY>_DB`."""
        if who not in security.COMPANIES:
            raise WarehouseError(
                f"{who!r} is not a company: expected one of {sorted(security.COMPANIES)}"
            )
        return f"{self.database}_{who.upper()}_DB"


def connect(config: Config, who: str, tag: str | None = None) -> Any:
    """A key-pair login as `who`'s service user, with its role."""
    if who not in config.roles:
        raise WarehouseError(f"unknown role {who!r}: expected one of {sorted(config.roles)}")
    return snowflake.connector.connect(
        account=config.account,
        user=f"SDA_{who.upper()}_SVC",
        authenticator="SNOWFLAKE_JWT",
        private_key_file=str(config.key_dir / f"sf_{who}.p8"),
        role=config.roles[who],
        warehouse=config.warehouse,
        database=config.database if who == "owner" else config.company_database(who),
        schema=SCHEMA,
        autocommit=True,
        session_parameters={"QUERY_TAG": tag} if tag else None,
    )


TAG_PREFIX = "sda:"
HISTORY_LIMIT = 10000
HISTORY_COLUMNS = (
    "QUERY_ID", "USER_NAME", "QUERY_TYPE", "QUERY_TAG", "EXECUTION_STATUS", "START_TIME",
)  # fmt: skip


def fetch_history(since: datetime, config: "Config | None" = None) -> list[dict[str, Any]]:
    """The warehouse's query history since `since`, read as the owner (at most HISTORY_LIMIT)."""
    config = config or Config.from_env()
    start = int(since.timestamp())
    statement = (
        f"SELECT {', '.join(HISTORY_COLUMNS)} FROM TABLE({ident(config.database)}"
        ".INFORMATION_SCHEMA.QUERY_HISTORY_BY_WAREHOUSE("
        f"WAREHOUSE_NAME => {_literal(config.warehouse)}, "
        f"END_TIME_RANGE_START => TO_TIMESTAMP_LTZ({start}), RESULT_LIMIT => {HISTORY_LIMIT}))"
    )
    conn = connect(config, "owner")
    try:
        cur = _run(conn, statement)
        rows = [dict(zip(HISTORY_COLUMNS, row, strict=True)) for row in cur.fetchall()]
    finally:
        conn.close()
    if len(rows) >= HISTORY_LIMIT:
        raise WarehouseError(
            f"The history came back with {HISTORY_LIMIT} rows, the most Snowflake returns, so it "
            "may be cut: run reconcile again with a later --since."
        )
    return rows


def reconcile(history: list[dict[str, Any]], audit: list[dict[str, Any]]) -> dict[str, Any]:
    """Compare Snowflake's history with the log: what ran unlogged, what was logged but never ran.

    An audit row without a tag made no Snowflake call. A tagged one is matched when the history
    holds its tag and, if it has a query id, that id. A history row tagged `sda:` is covered by
    any audit row of the same tag; an untagged or foreign-tagged row of a company user is the
    agent's key used outside M; the owner's own rows are ignored."""
    logged = {a["call_tag"] for a in audit if a.get("call_tag")}
    seen_tags = {h["QUERY_TAG"] for h in history if h.get("QUERY_TAG")}
    seen_ids = {h["QUERY_ID"] for h in history}
    matched = 0
    not_in_history = []
    for a in audit:
        tag = a.get("call_tag")
        if not tag:
            continue
        if tag in seen_tags and (a.get("query_id") is None or a["query_id"] in seen_ids):
            matched += 1
        else:
            not_in_history.append(a)
    company_users = {f"SDA_{c.upper()}_SVC" for c in security.COMPANIES}
    not_logged = []
    for h in history:
        tag = h.get("QUERY_TAG") or ""
        if tag.startswith(TAG_PREFIX):
            if tag not in logged:
                not_logged.append(h)
        elif str(h.get("USER_NAME", "")).upper() in company_users:
            not_logged.append(h)
    return {"matched": matched, "not_logged": not_logged, "not_in_history": not_in_history}


def _run(conn: Any, statement: str, params: tuple[Any, ...] | None = None) -> Any:
    cur = conn.cursor()
    cur.execute(statement, params)
    return cur


def _one(conn: Any, statement: str, params: tuple[Any, ...] | None = None) -> Any:
    return _run(conn, statement, params).fetchone()[0]


def _table_exists(conn: Any, name: str) -> bool:
    return bool(
        _one(
            conn,
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA = 'TLC' AND TABLE_NAME = %s",
            (name.upper(),),
        )
    )


def daily_exists(conn: Any) -> bool:
    return _table_exists(conn, DAILY)


def _sf_type(t: pa.DataType) -> str:
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "VARCHAR"
    if pa.types.is_timestamp(t):
        return "TIMESTAMP_NTZ"
    if pa.types.is_int32(t):
        return "INTEGER"
    if pa.types.is_int64(t):
        return "BIGINT"
    if pa.types.is_float64(t):
        return "FLOAT"
    raise WarehouseError(f"parquet type {t} has no Snowflake type that holds it without loss")


def _parquet_rows(path: Path) -> int:
    return int(pq.ParquetFile(path).metadata.num_rows)


def _zone_lines(path: Path) -> int:
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header != list(pgload._ZONE_COLUMNS):
            raise WarehouseError(f"{path.name}: unexpected columns {header}")
        return sum(1 for _ in reader)


def _literal(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "''") + "'"


def _comment(conn: Any, kind: str, name: str, text: str) -> None:
    _run(conn, f"COMMENT ON {kind} {name} IS {_literal(text)}")


def _describe(conn: Any, table: str, columns: list[str], comments: Mapping[str, Any]) -> None:
    if set(comments["columns"]) != set(columns):
        raise WarehouseError(f"comments for {table} do not match its columns {columns}")
    _comment(conn, "TABLE", f"{SCHEMA}.{table}", comments["table"])
    for column in columns:
        _comment(conn, "COLUMN", f"{SCHEMA}.{table}.{column}", comments["columns"][column])


_SOURCES_COLUMNS = [
    "file", "url", "sha256", "source_sha256", "licence_name", "licence_url", "row_count",
    "loaded_at",
]  # fmt: skip


def load(
    conn: Any,
    trips_parquet: str | Path,
    zones_csv: str | Path,
    manifest: str | Path | dict[str, Any],
) -> dict[str, int]:
    """Load both files into TLC.TRIPS and TLC.ZONES, describe them, build TLC.DAILY.

    Raises LoadError, before any statement, for a hash that differs; WarehouseError when TRIPS
    already exists or a count differs from the file's. After a failure that came after tables
    were created, drops them (and the schema when this call created it) and re-raises.
    """
    trips_path, zones_path = Path(trips_parquet).resolve(), Path(zones_csv).resolve()
    if not isinstance(manifest, dict):
        manifest = json.loads(Path(manifest).read_text())
    trips_entry, zones_entry = (
        pgload._entry(manifest, trips_path),
        pgload._entry(manifest, zones_path),
    )
    pgload._check_hash(trips_entry, trips_path)
    pgload._check_hash(zones_entry, zones_path)

    schema = pq.ParquetFile(trips_path).schema_arrow
    trip_columns = [(f.name, pgload.snake_case(f.name), _sf_type(f.type)) for f in schema]
    names = [n for _, n, _ in trip_columns]
    zone_lines = _zone_lines(zones_path)

    if _table_exists(conn, "TRIPS"):
        raise WarehouseError("table TLC.TRIPS already exists: the data is already loaded")

    created: list[str] = []
    daily_before = daily_exists(conn)
    schema_made = not _one(
        conn, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'TLC'"
    )
    try:
        _run(conn, f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        columns = ", ".join(f"{n} {t}" for _, n, t in trip_columns)
        _run(conn, f"CREATE TABLE {SCHEMA}.TRIPS ({columns})")
        created.append("TRIPS")
        _run(
            conn,
            f"CREATE TABLE {SCHEMA}.ZONES (LOCATION_ID INTEGER, BOROUGH VARCHAR, ZONE VARCHAR, "
            "SERVICE_ZONE VARCHAR)",
        )
        created.append("ZONES")
        _run(
            conn,
            f"CREATE TABLE {SCHEMA}.SOURCES (FILE VARCHAR, URL VARCHAR, SHA256 VARCHAR, "
            "SOURCE_SHA256 VARCHAR, LICENCE_NAME VARCHAR, LICENCE_URL VARCHAR, "
            "ROW_COUNT NUMBER(38,0), LOADED_AT TIMESTAMP_TZ)",
        )
        created.append("SOURCES")

        _run(conn, f"CREATE TEMPORARY STAGE {STAGE}")
        for path in (trips_path, zones_path):
            _run(conn, f"PUT file://{path} @{STAGE} AUTO_COMPRESS = FALSE")
        select = ", ".join(f"$1:{p}::{t}" for p, _, t in trip_columns)
        _run(
            conn,
            f"COPY INTO {SCHEMA}.TRIPS ({', '.join(names)}) FROM "
            # Without USE_LOGICAL_TYPE, Snowflake reads a Parquet timestamp[us] as a bare number and
            # the cast takes it as milliseconds: July 2026 became the year 56,498,681.
            f"(SELECT {select} FROM @{STAGE}/{trips_path.name}) "
            "FILE_FORMAT = (TYPE = PARQUET USE_LOGICAL_TYPE = TRUE)",
        )
        _run(
            conn,
            f"COPY INTO {SCHEMA}.ZONES FROM @{STAGE}/{zones_path.name} "
            "FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '\"')",
        )

        counts = {
            "trips": int(_one(conn, f"SELECT COUNT(*) FROM {SCHEMA}.TRIPS")),
            "zones": int(_one(conn, f"SELECT COUNT(*) FROM {SCHEMA}.ZONES")),
        }
        expected = {"trips": _parquet_rows(trips_path), "zones": zone_lines}
        for key, file_entry in (("trips", trips_entry), ("zones", zones_entry)):
            if counts[key] != expected[key]:
                raise WarehouseError(
                    f"{file_entry['file']}: loaded {counts[key]} rows, the file has {expected[key]}"
                )

        now = datetime.now(UTC)
        for entry, count in ((trips_entry, counts["trips"]), (zones_entry, counts["zones"])):
            _run(
                conn,
                f"INSERT INTO {SCHEMA}.SOURCES SELECT %s, %s, %s, %s, %s, %s, %s, %s",
                (
                    entry["file"], entry["source_url"], entry["sha256"], entry["source_sha256"],
                    entry["license_name"], entry["license_url"], count, now,
                ),
            )  # fmt: skip

        _describe(conn, "TRIPS", names, pgload.COMMENTS["tlc.trips"])
        _describe(conn, "ZONES", list(pgload._ZONE_COLUMNS.values()), pgload.COMMENTS["tlc.zones"])
        _describe(conn, "SOURCES", _SOURCES_COLUMNS, pgload.COMMENTS["tlc.sources"])
        refresh_daily(conn)
    except BaseException as exc:
        # BaseException on purpose: an interrupt must not leave half a load behind either.
        try:
            _drop(conn, created + ([] if daily_before else [DAILY]), schema_made)
        except Exception as cleanup:
            exc.add_note(f"cleanup failed, tables may remain in {SCHEMA}: {cleanup}")
        raise
    return counts


def _drop(conn: Any, tables: list[str], schema_made: bool) -> None:
    for table in tables:
        _run(conn, f"DROP TABLE IF EXISTS {SCHEMA}.{table}")
    if schema_made:
        _run(conn, f"DROP SCHEMA IF EXISTS {SCHEMA}")


def policy_exists(conn: Any) -> bool:
    """Whether TLC.COMPANY_ROWS exists (fakesnow cannot parse this SHOW; tests stub it)."""
    rows = _run(conn, f"SHOW ROW ACCESS POLICIES LIKE '{POLICY}' IN SCHEMA {SCHEMA}").fetchall()
    return bool(rows)


def refresh_daily(conn: Any) -> None:
    """Create TLC.DAILY when missing, with its comments; otherwise TRUNCATE; then refill it.

    Never DROP and never CREATE OR REPLACE: Snowflake drops a table's row access policy on
    replace.
    """
    if not daily_exists(conn):
        _run(
            conn,
            f"CREATE TABLE {SCHEMA}.{DAILY} (HVFHS_LICENSE_NUM VARCHAR, PICKUP_DATE DATE, "
            "PU_LOCATION_ID INTEGER, TRIPS NUMBER(38,0), PASSENGER_FARES FLOAT, DRIVER_PAY FLOAT, "
            "TIPS FLOAT, MILES_SUM FLOAT, MILES_N NUMBER(38,0), SECONDS_SUM FLOAT, "
            "SECONDS_N NUMBER(38,0))",
        )
        # A new table is never filled before the policy is on it, when the policy exists.
        if policy_exists(conn):
            _run(conn, _add_policy(DAILY))
        _describe(
            conn,
            DAILY,
            list(metrics.DAILY_COMMENTS["columns"]),
            metrics.DAILY_COMMENTS,
        )
    else:
        _run(conn, f"TRUNCATE TABLE {SCHEMA}.{DAILY}")
    _run(
        conn,
        f"INSERT INTO {SCHEMA}.{DAILY} SELECT HVFHS_LICENSE_NUM, PICKUP_DATETIME::DATE, "
        "PU_LOCATION_ID, COUNT(*), SUM(BASE_PASSENGER_FARE), SUM(DRIVER_PAY), SUM(TIPS), "
        "SUM(TRIP_MILES), COUNT(TRIP_MILES), SUM(TRIP_TIME), COUNT(TRIP_TIME) "
        f"FROM {SCHEMA}.TRIPS GROUP BY 1, 2, 3",
    )


def ident(name: str) -> str:
    if not _IDENT.match(name):
        raise WarehouseError(f"{name!r} is not a plain Snowflake identifier")
    return name


POLICY_KIND = "ROW_ACCESS_POLICY"


def _add_policy(table: str) -> str:
    return (
        f"ALTER TABLE {SCHEMA}.{table} ADD ROW ACCESS POLICY {SCHEMA}.{POLICY} "
        "ON (HVFHS_LICENSE_NUM)"
    )


def policy_references(config: Config, table: str) -> str:
    """The statement that lists the policies on a TLC table (also the readiness audit's)."""
    db = ident(config.database)
    return (
        "SELECT POLICY_NAME, POLICY_KIND, REF_ENTITY_NAME, REF_COLUMN_NAME, POLICY_STATUS FROM "
        f"TABLE({db}.INFORMATION_SCHEMA.POLICY_REFERENCES("
        f"REF_ENTITY_NAME => '{db}.{SCHEMA}.{table}', REF_ENTITY_DOMAIN => 'table'))"
    )


def row_policies(refs: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    """The row access policies among `policy_references` rows (masking policies are not)."""
    return [r for r in refs if str(r[1]).upper() == POLICY_KIND]


def publish_views(conn: Any, config: Config, grants: bool = True) -> None:
    """Make each company's database with its secure views over the tables, and grant them.

    A table that does not exist gets no view (a view left from before is dropped). `grants=False`
    is for fakesnow, which runs no roles."""
    source = ident(config.database)
    present = {t: daily_exists(conn) if t == DAILY else _table_exists(conn, t) for t in READABLE}
    for company in security.COMPANIES:
        role = ident(config.roles[company])
        db = ident(config.company_database(company))
        _run(conn, f"CREATE DATABASE IF NOT EXISTS {db}")
        _run(conn, f"CREATE SCHEMA IF NOT EXISTS {db}.{SCHEMA}")
        for table in READABLE:
            if present[table]:
                _run(
                    conn,
                    f"CREATE OR REPLACE SECURE VIEW {db}.{SCHEMA}.{table} AS "
                    f"SELECT * FROM {source}.{SCHEMA}.{table}",
                )
            else:
                _run(conn, f"DROP VIEW IF EXISTS {db}.{SCHEMA}.{table}")
        if not grants:
            continue
        _run(conn, f"GRANT USAGE ON DATABASE {db} TO ROLE {role}")
        _run(conn, f"GRANT USAGE ON SCHEMA {db}.{SCHEMA} TO ROLE {role}")
        for table in READABLE:
            if present[table]:
                _run(conn, f"GRANT SELECT ON VIEW {db}.{SCHEMA}.{table} TO ROLE {role}")


def apply_security(conn: Any, config: Config) -> None:
    """Keep each company to its trips: the licence map, the row access policy, the grants.

    Safe to run again; each step checks before acting. Stops at the first statement Snowflake
    refuses and raises; running it again completes it. Each company role gets USAGE and SELECT
    on secure views of TRIPS, ZONES and DAILY in its own database and nothing on the tables'
    database: not COMPANY_ROLES, not SOURCES.
    """
    owner = config.roles["owner"]
    companies = {c: ident(config.roles[c]) for c in security.COMPANIES}
    _run(
        conn,
        f"CREATE TABLE IF NOT EXISTS {SCHEMA}.COMPANY_ROLES (ROLE_NAME VARCHAR, LICENCE VARCHAR)",
    )
    _run(conn, f"DELETE FROM {SCHEMA}.COMPANY_ROLES")
    for company, licence in security.COMPANIES.items():
        _run(
            conn,
            f"INSERT INTO {SCHEMA}.COMPANY_ROLES SELECT %s, %s",
            (config.roles[company], licence),
        )
    _run(
        conn,
        f"CREATE ROW ACCESS POLICY IF NOT EXISTS {SCHEMA}.{POLICY} AS (LIC VARCHAR) "
        f"RETURNS BOOLEAN -> IS_ROLE_IN_SESSION({_literal(owner)}) OR EXISTS "
        f"(SELECT 1 FROM {SCHEMA}.COMPANY_ROLES M WHERE M.LICENCE = LIC "
        "AND M.ROLE_NAME = CURRENT_ROLE())",
    )
    readable = [t for t in READABLE if t != DAILY or daily_exists(conn)]
    for table in readable:
        if table == "ZONES":
            continue
        if not row_policies(_run(conn, policy_references(config, table)).fetchall()):
            _run(conn, _add_policy(table))
    publish_views(conn, config)
    source = ident(config.database)
    for role in companies.values():
        _run(
            conn,
            f"REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA {source}.{SCHEMA} FROM ROLE {role}",
        )
        _run(conn, f"REVOKE ALL PRIVILEGES ON SCHEMA {source}.{SCHEMA} FROM ROLE {role}")
        _run(conn, f"REVOKE ALL PRIVILEGES ON DATABASE {source} FROM ROLE {role}")
