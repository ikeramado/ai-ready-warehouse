"""Governed metrics: one definition each, and the SQL is built from it.

The agent asks for metrics by name, grouped by dimensions by name, within a date range. Names
are checked against `METRICS` and `DIMENSIONS` before any SQL is built; the only values that
reach the statement as data are the two dates, passed as parameters. The query runs on the
caller's connection, so row-level security applies as it does for any other statement.
"""

from dataclasses import dataclass
from datetime import date, datetime, time
from typing import Any

import psycopg
from psycopg import sql

from safe_data_agent import security

DAILY = "daily"
DAILY_COMMENTS: dict[str, Any] = {
    "table": "The governed metrics' source: tlc.trips summed per company, pickup day and "
    "pickup zone, rebuilt whenever the trips change through M.",
    "columns": {
        "hvfhs_license_num": "The TLC licence of the company, as in tlc.trips.",
        "pickup_date": "The pickup date, New York local time.",
        "pu_location_id": "The pickup taxi zone; matches tlc.zones.location_id.",
        "trips": "Number of trips in the group.",
        "passenger_fares": "Sum of the base passenger fare of the group.",
        "driver_pay": "Sum of driver pay of the group.",
        "tips": "Sum of tips of the group.",
        "miles_sum": "Sum of trip miles over the trips that have a value.",
        "miles_n": "Number of trips in the group with a trip miles value.",
        "seconds_sum": "Sum of trip time in seconds over the trips that have a value.",
        "seconds_n": "Number of trips in the group with a trip time value.",
    },
}


class MetricError(ValueError):
    """The request names an unknown metric or dimension, or is malformed; no SQL ran."""


@dataclass(frozen=True)
class Metric:
    name: str
    expression: str  # SQL aggregate over tlc.trips (alias t)
    description: str
    unit: str
    daily: str = ""  # the same aggregate over tlc.daily (alias t)
    snowflake: str = ""  # replaces `expression` on Snowflake when Snowflake does not take it
    snowflake_daily: str = ""  # replaces `daily` on Snowflake, likewise


@dataclass(frozen=True)
class Dimension:
    name: str
    expression: str  # SQL over tlc.trips (alias t) and tlc.zones (alias z)
    description: str
    needs_zones: bool = False
    daily: str = ""  # the same over tlc.daily (alias t) and tlc.zones (alias z)
    snowflake: str = ""  # replaces `expression` on Snowflake when Snowflake does not take it
    snowflake_daily: str = ""  # replaces `daily` on Snowflake, likewise


METRICS: dict[str, Metric] = {
    m.name: m
    for m in (
        Metric("trips", "count(*)", "Number of trips.", "trips", "sum(t.trips)::bigint"),
        Metric(
            "passenger_fares",
            "sum(t.base_passenger_fare)",
            "Sum of the base passenger fare, before tolls, tips, taxes and fees.",
            "USD",
            "sum(t.passenger_fares)::double precision",
        ),
        Metric(
            "driver_pay",
            "sum(t.driver_pay)",
            "Sum of driver pay, not including tolls or tips, net of commission, "
            "surcharges and taxes.",
            "USD",
            "sum(t.driver_pay)::double precision",
        ),
        Metric(
            "tips",
            "sum(t.tips)",
            "Sum of tips received from passengers.",
            "USD",
            "sum(t.tips)::double precision",
        ),
        Metric(
            "avg_trip_miles",
            "avg(t.trip_miles)",
            "Average total miles of a passenger trip.",
            "miles",
            "(sum(t.miles_sum) / NULLIF(sum(t.miles_n), 0))::double precision",
        ),
        Metric(
            "avg_trip_minutes",
            "avg(t.trip_time / 60.0)",
            "Average total time of a passenger trip (trip_time is in seconds).",
            "minutes",
            "sum(t.seconds_sum) / NULLIF(sum(t.seconds_n), 0) / 60.0",
        ),
    )
}

DIMENSIONS: dict[str, Dimension] = {
    d.name: d
    for d in (
        Dimension(
            "company",
            "t.hvfhs_license_num",
            "The TLC licence of the company: HV0002 Juno, HV0003 Uber, HV0004 Via, HV0005 Lyft.",
            daily="t.hvfhs_license_num",
        ),
        Dimension(
            "pickup_date",
            "t.pickup_datetime::date",
            "The pickup date, New York local time.",
            daily="t.pickup_date",
        ),
        Dimension(
            "pickup_borough",
            "z.borough",
            "The borough of the pickup zone; NULL when the zone is not in the lookup.",
            needs_zones=True,
            daily="z.borough",
        ),
        Dimension(
            "pickup_zone",
            "z.zone",
            "The name of the pickup zone; NULL when the zone is not in the lookup.",
            needs_zones=True,
            daily="z.zone",
        ),
    )
}


def list_metrics() -> list[dict[str, Any]]:
    """Each metric with its description, unit and the dimensions it can be grouped by."""
    return [
        {
            "name": m.name,
            "description": m.description,
            "unit": m.unit,
            "dimensions": list(DIMENSIONS),
        }
        for m in METRICS.values()
    ]


def _check(kind: str, names: list[str], valid: dict[str, Any]) -> None:
    for name in names:
        if name not in valid:
            raise MetricError(f"unknown {kind} {name!r}; valid: {', '.join(valid)}")


def build(
    metrics: list[str],
    group_by: list[str] | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    source: str = "trips",
) -> tuple[sql.Composed, list[datetime] | list[date]]:
    """The statement and its parameters; raises MetricError before building on unknown names.

    `source` is "trips" or "daily": the table the statement reads.
    """
    if source not in ("trips", DAILY):
        raise MetricError(f"unknown source {source!r}")
    daily = source == DAILY
    group_by = list(group_by or [])
    if not metrics:
        raise MetricError(f"no metric asked for; valid: {', '.join(METRICS)}")
    _check("metric", metrics, METRICS)
    _check("dimension", group_by, DIMENSIONS)

    dims = [DIMENSIONS[n] for n in dict.fromkeys(group_by)]
    names = list(dict.fromkeys(metrics))
    select = [
        sql.SQL("{} AS {}").format(
            sql.SQL(d.daily if daily else d.expression), sql.Identifier(d.name)
        )
        for d in dims
    ]
    select += [
        sql.SQL("{} AS {}").format(
            sql.SQL(METRICS[n].daily if daily else METRICS[n].expression), sql.Identifier(n)
        )
        for n in names
    ]
    query = sql.SQL("SELECT {} FROM {} t").format(
        sql.SQL(", ").join(select), sql.Identifier("tlc", source)
    )
    if any(d.needs_zones for d in dims):
        query += sql.SQL(" LEFT JOIN tlc.zones z ON t.pu_location_id = z.location_id")

    params: list[Any] = []
    where = []
    column = "t.pickup_date" if daily else "t.pickup_datetime"
    if date_from is not None:
        where.append(sql.SQL(column + " >= %s"))
        params.append(date_from if daily else datetime.combine(date_from, time.min))
    if date_to is not None:
        where.append(sql.SQL(column + " < %s"))
        params.append(date_to if daily else datetime.combine(date_to, time.min))
    if where:
        query += sql.SQL(" WHERE ") + sql.SQL(" AND ").join(where)
    position = sql.SQL(", ").join(sql.SQL(str(i + 1)) for i in range(len(dims)))
    if dims:
        query += sql.SQL(" GROUP BY {}").format(position)
    # Without GROUP BY an aggregate answers one row even over no trips: an empty range
    # returns no row, never a row of NULLs.
    query += sql.SQL(" HAVING count(*) > 0")
    if dims:
        query += sql.SQL(" ORDER BY {}").format(position)
    return query, params


def query(
    conn: psycopg.Connection,
    metrics: list[str],
    group_by: list[str] | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
) -> tuple[str, list[tuple[Any, ...]]]:
    """Run the metrics on the caller's connection; returns the SQL text and the rows.

    `date_from` is inclusive and `date_to` exclusive, both as midnight of the naive New York
    local `pickup_datetime`.
    """
    build(metrics, group_by, date_from, date_to)  # refuses unknown names before any SQL runs
    source = DAILY if daily_exists(conn) else "trips"
    statement, params = build(metrics, group_by, date_from, date_to, source)
    text = statement.as_string(conn)
    rows = conn.execute(statement, params).fetchall()
    return text, rows


def build_snowflake(
    metrics: list[str],
    group_by: list[str] | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    source: str = "trips",
) -> tuple[str, list[Any]]:
    """The same statement as `build`, as plain text for Snowflake, with the dates as `%s`.

    Names are unquoted (Snowflake stores them upper case). An expression Snowflake does not
    take is replaced in the `snowflake` fields of `Metric` and `Dimension`.
    """
    if source not in ("trips", DAILY):
        raise MetricError(f"unknown source {source!r}")
    daily = source == DAILY
    group_by = list(group_by or [])
    if not metrics:
        raise MetricError(f"no metric asked for; valid: {', '.join(METRICS)}")
    _check("metric", metrics, METRICS)
    _check("dimension", group_by, DIMENSIONS)

    def pick(item: Metric | Dimension) -> str:
        if daily:
            return item.snowflake_daily or item.daily
        return item.snowflake or item.expression

    dims = [DIMENSIONS[n] for n in dict.fromkeys(group_by)]
    names = list(dict.fromkeys(metrics))
    select = [f"{pick(d)} AS {d.name}" for d in dims]
    select += [f"{pick(METRICS[n])} AS {n}" for n in names]
    text = f"SELECT {', '.join(select)} FROM tlc.{source} t"
    if any(d.needs_zones for d in dims):
        text += " LEFT JOIN tlc.zones z ON t.pu_location_id = z.location_id"

    params: list[Any] = []
    where = []
    column = "t.pickup_date" if daily else "t.pickup_datetime"
    if date_from is not None:
        where.append(column + " >= %s")
        params.append(date_from if daily else datetime.combine(date_from, time.min))
    if date_to is not None:
        where.append(column + " < %s")
        params.append(date_to if daily else datetime.combine(date_to, time.min))
    if where:
        text += " WHERE " + " AND ".join(where)
    position = ", ".join(str(i + 1) for i in range(len(dims)))
    if dims:
        text += f" GROUP BY {position}"
    text += " HAVING count(*) > 0"
    if dims:
        text += f" ORDER BY {position}"
    return text, params


def query_snowflake(
    conn: Any,
    metrics: list[str],
    group_by: list[str] | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
) -> tuple[str, list[tuple[Any, ...]], str]:
    """Run the metrics on a Snowflake connection; returns the text, the rows and the query id.

    Reads tlc.daily when it exists, else tlc.trips. Unknown names raise MetricError first.
    """
    from safe_data_agent import warehouse  # warehouse imports this module

    build_snowflake(metrics, group_by, date_from, date_to)  # refuses unknown names first
    source = DAILY if warehouse.daily_exists(conn) else "trips"
    text, params = build_snowflake(metrics, group_by, date_from, date_to, source)
    cur = conn.cursor()
    cur.execute(text, params)
    rows = cur.fetchall()
    return text, rows, cur.sfqid


def daily_exists(conn: psycopg.Connection) -> bool:
    """True when table tlc.daily exists (to_regclass needs no privilege on it)."""
    row = conn.execute("SELECT to_regclass(%s)", (f"tlc.{DAILY}",)).fetchone()
    return row is not None and row[0] is not None


def _may_read_every_row(conn: psycopg.Connection) -> bool:
    row = conn.execute(
        "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user"
    ).fetchone()
    return bool(row and row[0])


def refresh_daily(conn: psycopg.Connection) -> None:
    """Rebuild tlc.daily from tlc.trips on the given connection (the owner's superuser).

    Creates the table, with row security forced and no access for PUBLIC, only when missing;
    otherwise TRUNCATE and refill, so the grant, row security and policy stay. Runs in the
    connection's open transaction, or in its own. Raises MetricError for a role that is neither
    superuser nor BYPASSRLS: row security would hide trips from it and the table would be partial.
    """
    if not _may_read_every_row(conn):
        raise MetricError("refresh_daily needs a superuser or BYPASSRLS connection")
    table = sql.Identifier("tlc", DAILY)
    with conn.transaction():
        if not daily_exists(conn):
            conn.execute(
                sql.SQL(
                    "CREATE TABLE {} (hvfhs_license_num text, pickup_date date, "
                    "pu_location_id integer, trips bigint, passenger_fares numeric, "
                    "driver_pay numeric, tips numeric, miles_sum numeric, miles_n bigint, "
                    "seconds_sum numeric, seconds_n bigint)"
                ).format(table)
            )
            conn.execute(sql.SQL("REVOKE ALL ON {} FROM PUBLIC").format(table))
            security.protect(conn, DAILY)
            conn.execute(
                sql.SQL("COMMENT ON TABLE {} IS {}").format(
                    table, sql.Literal(DAILY_COMMENTS["table"])
                )
            )
            for column, text in DAILY_COMMENTS["columns"].items():
                conn.execute(
                    sql.SQL("COMMENT ON COLUMN {}.{} IS {}").format(
                        table, sql.Identifier(column), sql.Literal(text)
                    )
                )
        else:
            conn.execute(sql.SQL("TRUNCATE {}").format(table))
        conn.execute(
            sql.SQL(
                "INSERT INTO {} SELECT hvfhs_license_num, pickup_datetime::date, pu_location_id, "
                "count(*), sum(base_passenger_fare::numeric), sum(driver_pay::numeric), "
                "sum(tips::numeric), sum(trip_miles::numeric), count(trip_miles), "
                "sum(trip_time::numeric), count(trip_time) "
                "FROM tlc.trips GROUP BY 1, 2, 3"
            ).format(table)
        )
        conn.execute(sql.SQL("ANALYZE {}").format(table))


def refresh_if_present(conn: psycopg.Connection) -> None:
    """After a change to tlc.trips: refresh tlc.daily when it exists.

    When trips is gone (dropped or renamed) tlc.daily is emptied, keeping its grant and policy,
    so the metrics never answer from trips that no longer exist.
    """
    if not daily_exists(conn):
        return
    trips = conn.execute("SELECT to_regclass('tlc.trips')").fetchone()
    if trips is not None and trips[0] is not None:
        refresh_daily(conn)
    else:
        conn.execute(sql.SQL("TRUNCATE {}").format(sql.Identifier("tlc", DAILY)))
