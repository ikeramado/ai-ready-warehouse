"""Compare the PostgreSQL source with its copy in DuckDB, row by row, and write the result.

    .venv/bin/python -m sano.migrate diff --pg data/pg --duckdb data/warehouse.duckdb

Three comparisons, per table and per pickup day: the row counts; a checksum that each engine
computes itself over the same text form of every row; and a row diff (`EXCEPT ALL` both ways)
run inside DuckDB with PostgreSQL attached. docs/migration.md explains the text form.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import psycopg
import yaml

from sano import cost as cost_module
from sano import dbt, pg, tlc
from sano.load import LoadError, expected_sha256
from sano.quality import DATABASE, QUESTIONS, _on, _write, change

# DuckDB's `audit.trips_flagged` has these three columns after the raw ones.
FLAGGED_EXTRA = ("row_id", "reasons", "suspect")
# The types the two engines name for the same column; any other pair is refused.
TYPE_PAIRS = {
    "bigint": "BIGINT",
    "integer": "INTEGER",
    "double precision": "DOUBLE",
    "text": "VARCHAR",
    "timestamp without time zone": "TIMESTAMP",
}
TIME_ZONES = ["UTC", "America/New_York"]
SAMPLES = 5  # rows of each side kept in a partition
TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
DOUBLE_PG = "9.9999999999999999EEEE"  # 17 significant digits, like printf's %.16e
TABLES = {
    "trips": {"pg": "raw.trips", "duckdb": "audit.trips_flagged"},
    "zones": {"pg": "raw.zones", "duckdb": "tlc.zones"},
}


class DiffError(Exception):
    """The comparison could not be made, or the two sides cannot be compared."""


# ---- the text form of a row (docs/migration.md), once for each engine -------------------------


def _pg_value(name: str, kind: str) -> str:
    column = f'"{name}"'
    if kind == "timestamp without time zone":
        text = f"to_char({column}, 'YYYY-MM-DD HH24:MI:SS.US')"
    elif kind == "double precision":
        text = (
            f"CASE WHEN {column} = 'NaN' THEN 'NaN' WHEN {column} = 'Infinity' THEN 'Infinity' "
            f"WHEN {column} = '-Infinity' THEN '-Infinity' "
            f"ELSE trim(to_char({column}, '{DOUBLE_PG}')) END"
        )
    else:
        text = f"{column}::text"
    return f"coalesce({text}, chr(30))"


def _duckdb_value(name: str, kind: str) -> str:
    column = f'"{name}"'
    if kind == "timestamp without time zone":
        text = f"strftime({column}, '%Y-%m-%d %H:%M:%S.%f')"
    elif kind == "double precision":
        text = (
            f"CASE WHEN isnan({column}) THEN 'NaN' WHEN {column} = 'Infinity'::double "
            f"THEN 'Infinity' WHEN {column} = '-Infinity'::double THEN '-Infinity' "
            f"ELSE printf('%.16e', {column}) END"
        )
    else:
        text = f"CAST({column} AS VARCHAR)"
    return f"coalesce({text}, chr(30))"


def _pg_checksums(conn: psycopg.Connection, table: str, columns: list[dict]) -> dict:
    """key -> (rows, checksum string) of PostgreSQL's own SQL."""
    row = (
        "concat_ws(chr(31), " + ", ".join(_pg_value(c["name"], c["pg_type"]) for c in columns) + ")"
    )
    key = "to_char(pickup_datetime::date, 'YYYY-MM-DD')" if table == "trips" else "'all'"
    query = (
        f"SELECT {key} AS k, count(*), "
        f"sum((('x' || substr(md5({row}), 1, 15))::bit(60)::bigint)::numeric)::text "
        f"FROM {TABLES[table]['pg']} GROUP BY k"
    )
    return {k: (n, s) for k, n, s in conn.execute(query).fetchall()}


def _duckdb_checksums(con: duckdb.DuckDBPyConnection, table: str, columns: list[dict]) -> dict:
    """key -> (rows, checksum string) of DuckDB's own tables."""
    row = (
        "concat_ws(chr(31), "
        + ", ".join(_duckdb_value(c["name"], c["pg_type"]) for c in columns)
        + ")"
    )
    key = "strftime(CAST(pickup_datetime AS DATE), '%Y-%m-%d')" if table == "trips" else "'all'"
    names = ", ".join(f'"{c["name"]}"' for c in columns)
    query = (
        f"SELECT {key} AS k, count(*), "
        f"CAST(sum(CAST(CAST('0x' || substr(md5({row}), 1, 15) AS BIGINT) AS HUGEINT)) AS VARCHAR) "
        f"FROM (SELECT {names} FROM {TABLES[table]['duckdb']}) GROUP BY k"
    )
    return {k: (n, s) for k, n, s in con.execute(query).fetchall()}


# ---- catalogs ----------------------------------------------------------------------------------


def _pg_columns(conn: psycopg.Connection, relation: str) -> list[tuple[str, str]]:
    schema, name = relation.split(".")
    rows = conn.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        (schema, name),
    ).fetchall()
    if not rows:
        raise DiffError(f"PostgreSQL has no table {relation}")
    return rows


def _duckdb_columns(con: duckdb.DuckDBPyConnection, relation: str) -> list[tuple[str, str]]:
    schema, name = relation.split(".")
    rows = con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ? "
        "ORDER BY ordinal_position",
        [schema, name],
    ).fetchall()
    if not rows:
        raise DiffError(f"DuckDB has no table {relation}")
    return rows


def _columns(conn, con, table: str) -> list[dict]:
    """Each column with its type in both engines; DiffError for a name, position or type pair."""
    relations = TABLES[table]
    on_pg = _pg_columns(conn, relations["pg"])
    on_duckdb = _duckdb_columns(con, relations["duckdb"])
    if table == "trips":
        on_duckdb = [c for c in on_duckdb if c[0] not in FLAGGED_EXTRA]
    for position in range(max(len(on_pg), len(on_duckdb))):
        left = on_pg[position][0] if position < len(on_pg) else None
        right = on_duckdb[position][0] if position < len(on_duckdb) else None
        if left != right:
            raise DiffError(
                f"{table}: column {position + 1} is {left!r} in PostgreSQL and {right!r} in DuckDB"
            )
    columns = []
    for (name, pg_type), (_, duckdb_type) in zip(on_pg, on_duckdb, strict=True):
        if TYPE_PAIRS.get(pg_type) != duckdb_type:
            raise DiffError(
                f"{table}.{name}: types {pg_type} / {duckdb_type} are not a pair known to be equal"
            )
        columns.append({"name": name, "pg_type": pg_type, "duckdb_type": duckdb_type})
    return columns


# ---- the sources and the split ------------------------------------------------------------------


def _sources(conn: psycopg.Connection, counts: dict[str, int], manifest: Path | None) -> dict:
    held = conn.execute("SELECT file, sha256, rows FROM raw.sources ORDER BY file").fetchall()
    sources = {}
    for table in ("trips", "zones"):
        found = [r for r in held if r[2] == counts[table]]
        if not found:
            raise DiffError(
                f"sources: no file in raw.sources has {counts[table]} rows, as raw.{table} does"
            )
        file, sha256, rows = found[0]
        if manifest is not None:
            expected = expected_sha256(Path(file), manifest)
            if sha256 != expected:
                raise DiffError(
                    f"sources: {file} has SHA-256 {sha256} in raw.sources, the manifest's is "
                    f"{expected}"
                )
        sources[table] = {"file": file, "sha256": sha256, "rows": rows}
    return sources


def _split(con: duckdb.DuckDBPyConnection, rows_duckdb: int) -> dict:
    [clean] = con.execute("SELECT count(*) FROM tlc.trips").fetchone()
    [quarantined] = con.execute("SELECT count(*) FROM audit.trips_quarantine").fetchone()
    if clean + quarantined != rows_duckdb:
        raise DiffError(
            f"split: {clean} clean + {quarantined} quarantined rows are not the {rows_duckdb} "
            "rows of audit.trips_flagged"
        )
    return {"rows_clean": clean, "rows_quarantined": quarantined}


# ---- the row diff, inside DuckDB ----------------------------------------------------------------


def _json_value(value):
    if isinstance(value, datetime):
        return value.strftime(TIMESTAMP_FORMAT)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and (value != value or value in (float("inf"), float("-inf"))):
        return str(value)
    return value


def _within(table: str, key: str | None) -> str:
    """The condition that keeps one partition's rows, written so PostgreSQL's scan can use it."""
    if table != "trips":
        return "true"
    if key is None:
        return "pickup_datetime IS NULL"
    day = date.fromisoformat(key)
    return (
        f"pickup_datetime >= TIMESTAMP '{day.isoformat()} 00:00:00' "
        f"AND pickup_datetime < TIMESTAMP '{(day + timedelta(days=1)).isoformat()} 00:00:00'"
    )


def _row_diff(con: duckdb.DuckDBPyConnection, table: str, columns: list[dict], keys: list) -> dict:
    """key -> {only_in_pg, only_in_duckdb, samples}, from one EXCEPT ALL each way per partition.

    One pass over the whole table does not finish on the full month, so each partition's rows are
    read from PostgreSQL by themselves.
    """
    names = ", ".join(f'"{c["name"]}"' for c in columns)
    diff: dict = {}
    for key in keys:
        within = _within(table, key)
        sides = {
            "pg": f"SELECT {names} FROM pg.{TABLES[table]['pg']} WHERE {within}",
            "duckdb": f"SELECT {names} FROM {TABLES[table]['duckdb']} WHERE {within}",
        }
        found = diff.setdefault(key, {"pg": 0, "duckdb": 0, "samples": []})
        for side, other in (("pg", "duckdb"), ("duckdb", "pg")):
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE only_here AS "
                f"({sides[side]}) EXCEPT ALL ({sides[other]})"
            )
            [found[side]] = con.execute("SELECT count(*) FROM only_here").fetchone()
            for values in con.execute(f"SELECT * FROM only_here LIMIT {SAMPLES}").fetchall():
                row = dict(zip((c["name"] for c in columns), map(_json_value, values), strict=True))
                found["samples"].append({"side": f"only_in_{side}", "row": row})
            con.execute("DROP TABLE only_here")
    return diff


def _agent_table(con: duckdb.DuckDBPyConnection, columns: list[dict], keys: list) -> dict:
    """`tlc.trips` against the clean rows of `audit.trips_flagged`, by EXCEPT ALL each way."""
    names = ", ".join(f'"{c["name"]}"' for c in columns)
    [rows] = con.execute("SELECT count(*) FROM tlc.trips").fetchone()
    days = con.execute(
        "SELECT DISTINCT strftime(CAST(pickup_datetime AS DATE), '%Y-%m-%d') FROM tlc.trips"
    ).fetchall()
    every = sorted({*keys, *(d for [d] in days)}, key=_partition_order)
    only = {"agent": 0, "copy": 0}
    for key in every:
        within = _within("trips", key)
        sides = {
            "agent": f"SELECT {names} FROM tlc.trips WHERE {within}",
            "copy": (
                f"SELECT {names} FROM audit.trips_flagged "
                f"WHERE len(reasons) = 0 AND {within}"
            ),
        }
        for side, other in (("agent", "copy"), ("copy", "agent")):
            [n] = con.execute(
                f"SELECT count(*) FROM (({sides[side]}) EXCEPT ALL ({sides[other]}))"
            ).fetchone()
            only[side] += n
    return {
        "relation": "tlc.trips",
        "rows": rows,
        "only_in_agent_table": only["agent"],
        "only_in_copy": only["copy"],
    }


# ---- the command --------------------------------------------------------------------------------


def _partition_order(key):
    return (key is None, key or "")


def diff(
    server: pg.Server, duckdb_path: Path, database: str = DATABASE, manifest: Path | None = None
) -> dict:
    """The comparison of `raw.trips` and `raw.zones` with their copies in the DuckDB file."""
    tables: dict = {}
    zones_same = True
    with (
        psycopg.connect(server.uri_for(database)) as conn,
        dbt.connect(duckdb_path, server.uri_for(database)) as con,
    ):
        for relations in TABLES.values():
            if conn.execute("SELECT to_regclass(%s)", (relations["pg"],)).fetchone()[0] is None:
                raise DiffError(f"PostgreSQL has no table {relations['pg']}")
        counts = {
            t: conn.execute(f"SELECT count(*) FROM {r['pg']}").fetchone()[0]
            for t, r in TABLES.items()
        }
        sources = _sources(conn, counts, manifest)
        split = None
        differences = []
        for table, relations in TABLES.items():
            columns = _columns(conn, con, table)
            by_zone = {}
            for zone in TIME_ZONES:
                conn.execute("SELECT set_config('TimeZone', %s, false)", (zone,))
                by_zone[zone] = _pg_checksums(conn, table, columns)
            conn.execute("SELECT set_config('TimeZone', 'UTC', false)")
            if any(by_zone[zone] != by_zone["UTC"] for zone in TIME_ZONES):
                zones_same = False
            on_pg = by_zone["UTC"]
            on_duckdb = _duckdb_checksums(con, table, columns)
            rows_duckdb = sum(n for n, _ in on_duckdb.values())
            if table == "trips":
                split = _split(con, rows_duckdb)
            keys = sorted({*on_pg, *on_duckdb}, key=_partition_order)
            if table == "trips":
                agent_table = _agent_table(con, columns, keys)
            row_diff = _row_diff(con, table, columns, keys)
            partitions = []
            for key in keys:
                rows_pg, sum_pg = on_pg.get(key, (0, None))
                rows_dk, sum_dk = on_duckdb.get(key, (0, None))
                found = row_diff.get(key, {"pg": 0, "duckdb": 0, "samples": []})
                partitions.append(
                    {
                        "key": key,
                        "rows_pg": rows_pg,
                        "rows_duckdb": rows_dk,
                        "checksum_pg": sum_pg,
                        "checksum_duckdb": sum_dk,
                        "only_in_pg": found["pg"],
                        "only_in_duckdb": found["duckdb"],
                        "samples": found["samples"],
                    }
                )
                if rows_pg != rows_dk or sum_pg != sum_dk or found["pg"] or found["duckdb"]:
                    differences.append(
                        {
                            "table": table,
                            "key": key,
                            "only_in_pg": found["pg"],
                            "only_in_duckdb": found["duckdb"],
                        }
                    )
            tables[table] = {
                "pg_relation": relations["pg"],
                "duckdb_relation": relations["duckdb"],
                "rows_pg": counts[table],
                "rows_duckdb": rows_duckdb,
                "columns": columns,
                "partitions": partitions,
                "rows_only_in_pg": sum(p["only_in_pg"] for p in partitions),
                "rows_only_in_duckdb": sum(p["only_in_duckdb"] for p in partitions),
            }
    return {
        "measured_at": date.today().isoformat(),
        "sources": sources,
        "split": split,
        "agent_table": agent_table,
        "tables": tables,
        "time_zones": {"checked": TIME_ZONES, "same": zones_same},
        "differences": differences,
    }


# ---- the agent's questions, in each engine ------------------------------------------------------

ROUNDING_PCT = 1e-9  # two floating answers this close are the same sum added in another order
PG_FLOATS = ("double precision", "real")
DUCKDB_FLOATS = ("DOUBLE", "FLOAT")
ON_PG = {"tlc.trips": "raw.trips", "tlc.zones": "raw.zones"}
ON_DUCKDB = {
    "tlc.trips": "(SELECT * EXCLUDE (" + ", ".join(FLAGGED_EXTRA) + ") FROM audit.trips_flagged)"
}


def classify(pg_value, duckdb_value, pg_type: str, duckdb_type: str, tolerance_pct: float) -> dict:
    """equal, difference_pct, within_tolerance and kind of one question's two answers."""
    equal = pg_value == duckdb_value
    numbers = all(
        isinstance(v, int | float) and not isinstance(v, bool) for v in (pg_value, duckdb_value)
    )
    difference_pct, changed = (
        change(pg_value, duckdb_value, tolerance_pct) if numbers else (None, True)
    )
    if equal:
        changed, difference_pct = False, 0.0 if numbers else None
    pg_numeric = pg_type == "numeric"
    duckdb_numeric = duckdb_type.upper().startswith("DECIMAL")
    if equal:
        kind = None
    elif pg_type.upper() != duckdb_type.upper() and (pg_numeric or duckdb_numeric):
        kind = "type"
    elif (
        pg_type in PG_FLOATS
        and duckdb_type.upper() in DUCKDB_FLOATS
        and difference_pct is not None
        and difference_pct <= ROUNDING_PCT
    ):
        kind = "rounding"
    else:
        kind = "unexplained"
    return {
        "equal": equal,
        "difference_pct": difference_pct,
        "tolerance_pct": tolerance_pct,
        "within_tolerance": not changed,
        "kind": kind,
    }


def _pg_answer(conn: psycopg.Connection, sql: str) -> tuple:
    """The value and the type name PostgreSQL gives the one column of the one row."""
    cursor = conn.execute(sql)
    oid = cursor.description[0].type_code
    [value] = cursor.fetchone()
    [name] = conn.execute("SELECT format_type(%s::oid, NULL)", (oid,)).fetchone()
    return (float(value) if isinstance(value, Decimal) else value), name


def _duckdb_answer(con: duckdb.DuckDBPyConnection, sql: str) -> tuple:
    cursor = con.execute(sql)
    kind = str(cursor.description[0][1])
    [value] = cursor.fetchone()
    return (float(value) if isinstance(value, Decimal) else value), kind


def answers(server: pg.Server, duckdb_path: Path, database: str = DATABASE) -> dict:
    """The agent's answerable questions, run in PostgreSQL and in DuckDB, each on its own tables."""
    asked = [q for q in yaml.safe_load(QUESTIONS.read_text()) if q["expected"] != "refuse"]
    questions = []
    zones_same = True
    with (
        psycopg.connect(server.uri_for(database)) as conn,
        duckdb.connect(str(duckdb_path), read_only=True) as con,
    ):
        # Parallel workers add a float column's rows in an order that changes from run to run, so
        # the same question could answer differently under the two zones for no reason of zone.
        conn.execute("SET max_parallel_workers_per_gather = 0")
        for table in ("raw.trips", "raw.zones"):
            if conn.execute("SELECT to_regclass(%s)", (table,)).fetchone()[0] is None:
                raise DiffError(f"PostgreSQL has no table {table}")
        for table in ("audit.trips_flagged", "tlc.zones"):
            _duckdb_columns(con, table)
        for question in asked:
            sql_pg, sql_duckdb = _on(question["sql"], ON_PG), _on(question["sql"], ON_DUCKDB)
            try:
                by_zone = {}
                for zone in TIME_ZONES:
                    conn.execute("SELECT set_config('TimeZone', %s, false)", (zone,))
                    by_zone[zone] = _pg_answer(conn, sql_pg)
                conn.execute("SELECT set_config('TimeZone', 'UTC', false)")
                on_duckdb, duckdb_type = _duckdb_answer(con, sql_duckdb)
            except (psycopg.Error, duckdb.Error) as e:
                conn.rollback()
                raise DiffError(f"question {question['id']} failed: {e}") from e
            if any(by_zone[zone] != by_zone["UTC"] for zone in TIME_ZONES):
                zones_same = False
            on_pg, pg_type = by_zone["UTC"]
            questions.append(
                {
                    "id": question["id"],
                    "sql_pg": sql_pg,
                    "sql_duckdb": sql_duckdb,
                    "pg": on_pg,
                    "duckdb": on_duckdb,
                    "pg_type": pg_type,
                    "duckdb_type": duckdb_type,
                    **classify(on_pg, on_duckdb, pg_type, duckdb_type, question["tolerance_pct"]),
                }
            )
    return {
        "measured_at": date.today().isoformat(),
        "time_zones": {"checked": TIME_ZONES, "same": zones_same},
        "questions": questions,
        "questions_equal": sum(q["equal"] for q in questions),
        "questions_within_tolerance": sum(q["within_tolerance"] for q in questions),
        "questions_unexplained": sum(q["kind"] == "unexplained" for q in questions),
    }


# ---- what the questions read and take, in each engine -------------------------------------------

COST_RELATIVE = 1e-9  # a floating answer this close (relative) is the same sum in another order
PG_MEASURES = ("time_ms", "rows_scanned", "blocks_touched", "bytes_touched")
DUCKDB_MEASURES = (
    "time_ms",
    "bytes_read",
    "duckdb_bytes_read",
    "row_groups_scanned",
    "row_groups_total",
    "rows_scanned",
)


def _plan_nodes(node: dict) -> list[dict]:
    found = [node]
    for child in node.get("Plans", []):
        found.extend(_plan_nodes(child))
    return found


def _pg_rows_scanned(plan: dict, question: str) -> int:
    """Rows the scans of `trips` looked at: kept and filtered out, for every loop."""
    total = 0
    for node in _plan_nodes(plan):
        if node.get("Relation Name") != "trips":
            continue
        if node["Node Type"] != "Seq Scan":
            raise DiffError(
                f"question {question}: a {node['Node Type']} of trips is not counted by the "
                f"rule; plan: {json.dumps(plan)}"
            )
        looked = node["Actual Rows"] + node.get("Rows Removed by Filter", 0)
        total += round(looked * node["Actual Loops"])
    return total


def _pg_cost(conn: psycopg.Connection, question: str, sql: str) -> dict:
    value, _ = _pg_answer(conn, sql)
    times = []
    for _ in range(cost_module.TIMED_RUNS):
        started = time.perf_counter()
        conn.execute(sql).fetchall()
        times.append((time.perf_counter() - started) * 1000)
    with conn.transaction():
        conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
        [explained] = conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql).fetchone()
    plan = explained[0]["Plan"]
    [block_size] = conn.execute("SELECT current_setting('block_size')::int").fetchone()
    blocks = plan.get("Shared Hit Blocks", 0) + plan.get("Shared Read Blocks", 0)
    return {
        "value": value,
        "time_ms": statistics.median(times),
        "times_ms": times,
        "rows_scanned": _pg_rows_scanned(plan, question),
        "blocks_touched": blocks,
        "bytes_touched": blocks * block_size,
    }


def cost(server: pg.Server, duckdb_path: Path, database: str = DATABASE) -> dict:
    """What each answerable question scans in PostgreSQL and reads in DuckDB, and the time of each.

    PostgreSQL is measured first and its connection closed; DuckDB's `cold` then runs with no
    other connection to the file open.
    """
    asked = [q for q in yaml.safe_load(QUESTIONS.read_text()) if q["expected"] != "refuse"]
    sqls = [(q["id"], _on(q["sql"], ON_PG), _on(q["sql"], ON_DUCKDB)) for q in asked]
    on_pg = {}
    with psycopg.connect(server.uri_for(database), autocommit=True) as conn:
        [pg_version] = conn.execute("SHOW server_version").fetchone()
        for name, sql_pg, _ in sqls:
            try:
                on_pg[name] = _pg_cost(conn, name, sql_pg)
            except psycopg.Error as e:
                raise DiffError(f"question {name} failed in PostgreSQL: {e}") from e
    questions = []
    for name, _, sql_duckdb in sqls:
        try:
            cold = cost_module.cold(duckdb_path, sql_duckdb)
            warm = cost_module._warm(duckdb_path, sql_duckdb)
        except (cost_module.CostError, duckdb.Error, OSError, KeyError, ValueError) as e:
            # What `sano.cost.measure` catches around the same calls: a profile may lack a measure.
            raise DiffError(f"question {name} failed in DuckDB: {e}") from e
        questions.append(
            {
                "id": name,
                "pg": on_pg[name],
                "duckdb": {**cold, "time_ms": warm["time_ms"], "times_ms": warm["times_ms"]},
            }
        )
    totals = {
        side: {m: sum(q[side][m] for q in questions) for m in measures}
        for side, measures in (("pg", PG_MEASURES), ("duckdb", DUCKDB_MEASURES))
    }
    return {
        "measured_at": date.today().isoformat(),
        "duckdb_version": duckdb.__version__,
        "pg_version": pg_version,
        "explain_parallel": False,
        "questions": questions,
        "totals": totals,
    }


def same_value(left, right) -> bool:
    """Counts exactly; floating or numeric answers within COST_RELATIVE, relative to `left`."""
    if isinstance(left, int) and isinstance(right, int):
        return left == right
    if isinstance(left, int | float) and isinstance(right, int | float):
        if left == right:
            return True
        return abs(left - right) <= abs(left) * COST_RELATIVE
    return left == right


def disagreements(measured: dict, committed: dict) -> list[str]:
    """The ids of the questions whose values differ from those of an answers file, in order."""
    by_id = {q["id"]: q for q in committed["questions"]}
    found = []
    for q in measured["questions"]:
        other = by_id.get(q["id"])
        if (
            other is None
            or not same_value(q["pg"]["value"], other["pg"])
            or not same_value(q["duckdb"]["value"], other["duckdb"])
        ):
            found.append(q["id"])
    return found


def run_cost(pg_data: Path, duckdb_path: Path, out: Path, answers_path: Path) -> None:
    if not answers_path.exists():
        raise DiffError(f"{answers_path} does not exist")
    try:
        committed = json.loads(answers_path.read_text())
    except ValueError as e:
        raise DiffError(f"cannot read {answers_path}: {e}") from e
    server = _started(pg_data, duckdb_path)
    try:
        results = cost(server, duckdb_path, DATABASE)
    finally:
        pg.stop(server)
    found = disagreements(results, committed)
    if found:
        raise DiffError(f"answers differ from {answers_path}: {', '.join(found)}")
    _write(results, out)


def _started(pg_data: Path, duckdb_path: Path) -> pg.Server:
    # Both would be created empty when missing; the commands only read them.
    if not (pg_data / "PG_VERSION").exists():
        raise DiffError(f"{pg_data} holds no PostgreSQL cluster")
    if not duckdb_path.exists():
        raise DiffError(f"{duckdb_path} does not exist")
    return pg.start(pg_data)


def run(pg_data: Path, duckdb_path: Path, out: Path, manifest: Path) -> int:
    """Write the diff; 1 when tlc.trips and the checked copy differ, else 0."""
    server = _started(pg_data, duckdb_path)
    try:
        results = diff(server, duckdb_path, DATABASE, manifest)
        _write(results, out)
    finally:
        pg.stop(server)
    agent = results["agent_table"]
    if agent["only_in_agent_table"] or agent["only_in_copy"]:
        print(
            f"{agent['relation']} differs from the clean rows of audit.trips_flagged: "
            f"{agent['only_in_agent_table']} rows only in {agent['relation']}, "
            f"{agent['only_in_copy']} only in the checked copy",
            file=sys.stderr,
        )
        return 1
    return 0


def run_answers(pg_data: Path, duckdb_path: Path, out: Path) -> int:
    """Write the answers; the number of answers no rule explains."""
    server = _started(pg_data, duckdb_path)
    try:
        results = answers(server, duckdb_path, DATABASE)
        _write(results, out)
    finally:
        pg.stop(server)
    for q in results["questions"]:
        if q["kind"] == "unexplained":
            print(
                f"unexplained: {q['id']}: {q['pg']} ({q['pg_type']}) in PostgreSQL, "
                f"{q['duckdb']} ({q['duckdb_type']}) in DuckDB",
                file=sys.stderr,
            )
    return results["questions_unexplained"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sano.migrate")
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("diff", help="compare PostgreSQL with its DuckDB copy")
    one.add_argument("--pg", type=Path, default=Path("data/pg"), help="the cluster's folder")
    one.add_argument("--duckdb", type=Path, default=Path("data/warehouse.duckdb"))
    one.add_argument("--out", type=Path, default=Path("results/migration/diff.json"))
    one.add_argument("--manifest", type=Path, default=Path("tests/fixtures") / tlc.MANIFEST_NAME)
    two = commands.add_parser("answers", help="the agent's questions, in both engines")
    two.add_argument("--pg", type=Path, default=Path("data/pg"), help="the cluster's folder")
    two.add_argument("--duckdb", type=Path, default=Path("data/warehouse.duckdb"))
    two.add_argument("--out", type=Path, default=Path("results/migration/answers.json"))
    three = commands.add_parser("cost", help="what the questions read and take, in both engines")
    three.add_argument("--pg", type=Path, default=Path("data/pg"), help="the cluster's folder")
    three.add_argument("--duckdb", type=Path, default=Path("data/warehouse.duckdb"))
    three.add_argument("--out", type=Path, default=Path("results/migration/cost.json"))
    three.add_argument("--answers", type=Path, default=Path("results/migration/answers.json"))
    args = parser.parse_args(argv)
    try:
        if args.command == "cost":
            run_cost(args.pg, args.duckdb, args.out, args.answers)
            return 0
        if args.command == "answers":
            return 1 if run_answers(args.pg, args.duckdb, args.out) else 0
        return run(args.pg, args.duckdb, args.out, args.manifest)
    except (DiffError, LoadError, OSError, RuntimeError, psycopg.Error, duckdb.Error) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
