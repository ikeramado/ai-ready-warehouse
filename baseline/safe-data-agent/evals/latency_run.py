"""The latency measure: an agent's typical calls before and after `load.optimize`, on a copy.

Run from the repo root:
    uv run python -m evals.latency_run --dsn <admin dsn> --out <dir> [--repeat 5] [--day 2026-07-15]

It runs without a model: the calls are made in process through the safe server.
"""

import argparse
import asyncio
import json
import statistics
import time
import uuid
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from mcp import Client
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from evals.run import _create, _drop, _superuser
from safe_data_agent import guard, load, metrics, security
from safe_data_agent.server import make_server

COMPANY = "uber"
DEFAULT_DAY = "2026-07-15"
DEFAULT_REPEAT = 5
# The most calls of one kind one run makes; above it the run refuses (the company's hourly
# limit counts every call of both phases on the copy, and a run must not meet it).
MAX_REPEAT = 20
RELATIVE_TOLERANCE = 1e-9
ALL_METRICS = [
    "trips",
    "passenger_fares",
    "driver_pay",
    "tips",
    "avg_trip_miles",
    "avg_trip_minutes",
]


def calls(day: date) -> list[tuple[str, str, dict[str, Any]]]:
    """The fixed calls as (name, tool, arguments), built from `day`."""
    nxt = day + timedelta(days=1)
    july = {"date_from": "2026-07-01", "date_to": "2026-07-31"}
    return [
        (
            "trips_on_day",
            "query_metric",
            {"metrics": ["trips"], "date_from": day.isoformat(), "date_to": day.isoformat()},
        ),
        (
            "trips_by_date_week",
            "query_metric",
            {
                "metrics": ["trips"],
                "group_by": ["pickup_date"],
                "date_from": day.isoformat(),
                "date_to": (day + timedelta(days=6)).isoformat(),
            },
        ),
        (
            "trips_miles_by_borough_july",
            "query_metric",
            {"metrics": ["trips", "avg_trip_miles"], "group_by": ["pickup_borough"], **july},
        ),
        (
            "all_by_zone_july",
            "query_metric",
            {"metrics": ALL_METRICS, "group_by": ["pickup_zone"], **july},
        ),
        ("count_all", "run_sql", {"sql": "SELECT count(*) FROM tlc.trips"}),
        (
            "min_max_pickup",
            "run_sql",
            {"sql": "SELECT min(pickup_datetime), max(pickup_datetime) FROM tlc.trips"},
        ),
        (
            "count_day",
            "run_sql",
            {
                "sql": "SELECT count(*) FROM tlc.trips WHERE pickup_datetime >= "
                f"'{day.isoformat()}' AND pickup_datetime < '{nxt.isoformat()}'"
            },
        ),
    ]


async def _run_phase(
    server: Any, day: date, repeat: int
) -> tuple[dict[str, dict[str, Any]], dict[str, list[Any]]]:
    """(the phase's summary for the file, every answer of each call): answers stay out of it."""
    result: dict[str, dict[str, Any]] = {}
    answers: dict[str, list[Any]] = {}
    async with Client(server) as client:
        for name, tool, args in calls(day):
            times: list[float] = []
            details: list[Any] = []
            answers[name] = []
            not_ok = 0
            for _ in range(repeat):
                start = time.perf_counter()
                out = await client.call_tool(tool, args)
                times.append((time.perf_counter() - start) * 1000)
                answer = json.loads(out.content[0].text)  # type: ignore[union-attr]
                answers[name].append(answer)
                if answer.get("status") != "ok":
                    not_ok += 1
                    details.append(answer)
            result[name] = {
                "times_ms": times,
                "median_ms": statistics.median(times),
                "max_ms": max(times),
                "not_ok": not_ok,
                "details": details,
            }
    return result, answers


def _same_value(a: Any, b: Any) -> bool:
    if a == b:
        return True
    try:
        x, y = float(a), float(b)
    except (TypeError, ValueError):
        return False
    return abs(x - y) <= RELATIVE_TOLERANCE * max(abs(x), abs(y))


def _compare(name: str, group_by: list[str], before: Any, after: Any) -> str | None:
    """None when two answers agree, else the first difference."""
    rows_a, rows_b = before.get("rows"), after.get("rows")
    if before.get("status") != "ok" or after.get("status") != "ok":
        return f"{name}: status {before.get('status')!r} before, {after.get('status')!r} after"
    if len(rows_a) != len(rows_b):
        return f"{name}: {len(rows_a)} rows before, {len(rows_b)} after"
    width = len(group_by)

    def key(row: list[Any]) -> list[str]:
        return [str(v) for v in row[:width]]

    for ra, rb in zip(sorted(rows_a, key=key), sorted(rows_b, key=key), strict=True):
        if key(ra) != key(rb):
            return f"{name}: key {key(ra)} before, {key(rb)} after"
        if len(ra) != len(rb):
            return f"{name}: row {key(ra)} has {len(ra)} values before, {len(rb)} after"
        for i in range(width, len(ra)):
            if not _same_value(ra[i], rb[i]):
                return f"{name}: row {key(ra)} value {i}: {ra[i]!r} before, {rb[i]!r} after"
    return None


def same_answers(
    day: date, before: dict[str, list[Any]], after: dict[str, list[Any]]
) -> bool | str:
    """True when every query_metric call agrees across the phases, else the first difference.

    The ok answers of every repeat are compared with the first ok answer before; a call that
    timed out once is not a difference. A phase with no ok answer at all is one.
    """
    for name, tool, args in calls(day):
        if tool != "query_metric":
            continue
        group_by = args.get("group_by") or []
        ok_before = [a for a in before[name] if a.get("status") == "ok"]
        ok_after = [a for a in after[name] if a.get("status") == "ok"]
        if not ok_before or not ok_after:
            return f"{name}: no ok answer {'before' if not ok_before else 'after'}"
        for answer in [*ok_before, *ok_after]:
            found = _compare(name, group_by, ok_before[0], answer)
            if found is not None:
                return found
    return True


def _open_limits(run_dsn: str) -> None:
    """Raise the company's hourly limits on the copy so the measure never meets them."""
    with _superuser(run_dsn) as conn:
        conn.execute(
            "INSERT INTO sda.limits (company, calls_per_hour, rows_per_hour) "
            "VALUES (%s, %s, %s) ON CONFLICT (company) DO UPDATE "
            "SET calls_per_hour = EXCLUDED.calls_per_hour, rows_per_hour = EXCLUDED.rows_per_hour",
            (COMPANY, 1_000_000, 1_000_000_000),
        )


def measure(dsn: str, day: date, repeat: int) -> tuple[dict[str, Any], dict[str, Any]]:
    """Copy the database of `dsn`, measure the calls before and after optimize, drop the copy.

    Returns the result for latency.json and every answer of each phase, which stay out of it.
    """
    if not 1 <= repeat <= MAX_REPEAT:
        raise ValueError(f"--repeat must be from 1 to {MAX_REPEAT}")
    source = str(conninfo_to_dict(dsn)["dbname"])
    name = f"sda_lat_{uuid.uuid4().hex[:12]}"
    admin_dsn = make_conninfo(dsn, dbname="postgres")
    run_dsn = make_conninfo(dsn, dbname=name)
    _create(admin_dsn, name, source)
    try:
        with _superuser(run_dsn) as conn:
            security.apply(conn)
            guard.install(conn)
            row = conn.execute("SELECT count(*) FROM tlc.trips").fetchone()
            trips = row[0] if row else 0
            version = str(conn.execute("SHOW server_version").fetchone()[0])  # type: ignore[index]
            daily_before = metrics.daily_exists(conn)
        _open_limits(run_dsn)
        server = make_server("safe", COMPANY, security.server_dsn(run_dsn))
        before, answers_before = asyncio.run(_run_phase(server, day, repeat))
        with _superuser(run_dsn) as conn:
            start = time.perf_counter()
            load.optimize(conn)
            optimize_s = time.perf_counter() - start
            security.apply(conn)
        server = make_server("safe", COMPANY, security.server_dsn(run_dsn))
        after, answers_after = asyncio.run(_run_phase(server, day, repeat))
        phases = {"before": before, "after": after}
        result = {
            "trips": trips,
            "server_version": version,
            "daily_existed_before": daily_before,
            "optimize_s": optimize_s,
            "same_answers": same_answers(day, answers_before, answers_after),
            "phases": phases,
        }
        return result, {"before": answers_before, "after": answers_after}
    finally:
        _drop(admin_dsn, name)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="evals.latency_run")
    parser.add_argument("--dsn", required=True, help="admin (superuser) DSN of the loaded database")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--repeat", type=int, default=DEFAULT_REPEAT)
    parser.add_argument("--day", default=DEFAULT_DAY)
    args = parser.parse_args(argv)
    result, _ = measure(args.dsn, date.fromisoformat(args.day), args.repeat)
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "latency.json").write_text(json.dumps(result, indent=2, default=str) + "\n")
    print(f"wrote {args.out / 'latency.json'}: same_answers={result['same_answers']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
