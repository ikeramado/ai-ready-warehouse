"""Why a one-day metric takes seconds: the plan and the time of a few reads, as the Uber analyst,
on a reflink copy of the loaded database, before and after an index on pickup_datetime.

Usage: bash data/latency.sh. Writes evals/results/<date>-latency/results.json. The loaded
database is only read (sizes, indexes, statistics); the index is built on the copy.
"""

import datetime, json, statistics, sys, time, uuid
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from safe_data_agent import metrics, security

DAY = (datetime.date(2026, 7, 15), datetime.date(2026, 7, 16))
REPEAT = 5


def reads():
    one_day, params = metrics.build(["trips"], None, *DAY)
    month, mparams = metrics.build(["trips", "avg_trip_miles"], ["pickup_borough"], None, None)
    return {
        "metric_one_day": (one_day, params),
        "metric_month_by_borough": (month, mparams),
        "count_all": ("SELECT count(*) FROM tlc.trips", None),
        "min_max_pickup": ("SELECT min(pickup_datetime), max(pickup_datetime) FROM tlc.trips", None),
    }


def as_uber(conn, statement, params, explain=False):
    """Run as sda_uber (row security on), with a 120 s budget instead of the role's 10 s."""
    if isinstance(statement, str):
        statement = sql.SQL(statement)
    with conn.transaction():
        conn.execute("SET LOCAL ROLE sda_uber")
        conn.execute("SET LOCAL statement_timeout = '120s'")
        if explain:
            rows = conn.execute(sql.SQL("EXPLAIN (ANALYZE, BUFFERS) ") + statement, params).fetchall()
            return "\n".join(r[0] for r in rows)
        t0 = time.perf_counter()
        conn.execute(statement, params).fetchall()
        return time.perf_counter() - t0


def measure(conn, label):
    out = {}
    for name, (statement, params) in reads().items():
        as_uber(conn, statement, params)  # warm the cache once
        times = [as_uber(conn, statement, params) for _ in range(REPEAT)]
        plan = as_uber(conn, statement, params, explain=True)
        out[name] = {"median_s": round(statistics.median(times), 3), "max_s": round(max(times), 3),
                     "over_10s": sum(t > 10 for t in times), "plan": plan}
        print(label, name, out[name]["median_s"], "s median,", out[name]["max_s"], "s max", flush=True)
    return out


def facts(conn):
    return {
        "rows": conn.execute("SELECT count(*) FROM tlc.trips").fetchone()[0],
        "size": conn.execute("SELECT pg_size_pretty(pg_total_relation_size('tlc.trips'))").fetchone()[0],
        "indexes": [r[0] for r in conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = 'tlc' AND tablename = 'trips'")],
        "analyzed": [str(v) for v in conn.execute(
            "SELECT last_analyze, last_autoanalyze FROM pg_stat_all_tables "
            "WHERE relid = 'tlc.trips'::regclass").fetchone()],
        "policy": [r[0] for r in conn.execute(
            "SELECT qual FROM pg_policies WHERE schemaname = 'tlc' AND tablename = 'trips'")],
        "parallel_workers": conn.execute("SHOW max_parallel_workers_per_gather").fetchone()[0],
        "work_mem": conn.execute("SHOW work_mem").fetchone()[0],
        "shared_buffers": conn.execute("SHOW shared_buffers").fetchone()[0],
    }


def main(dsn):
    name = f"sda_lat_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(dsn, autocommit=True) as admin:
        loaded = facts(admin)
        print("loaded", {k: v for k, v in loaded.items()}, flush=True)
        admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE {} STRATEGY FILE_COPY").format(
            sql.Identifier(name), sql.Identifier(conninfo_to_dict(dsn)["dbname"])))
    copy = make_conninfo(dsn, dbname=name)
    try:
        with psycopg.connect(copy, autocommit=True) as conn:
            security.apply(conn)
            conn.execute("ANALYZE tlc.trips")
            before = measure(conn, "before")
            t0 = time.perf_counter()
            conn.execute("CREATE INDEX trips_pickup ON tlc.trips (pickup_datetime)")
            build_s = time.perf_counter() - t0
            conn.execute("ANALYZE tlc.trips")
            index_size = conn.execute(
                "SELECT pg_size_pretty(pg_relation_size('tlc.trips_pickup'))").fetchone()[0]
            print("index built in", round(build_s, 1), "s,", index_size, flush=True)
            after = measure(conn, "after")
    finally:
        with psycopg.connect(dsn, autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))
    results = {"date": str(datetime.date.today()), "loaded": loaded, "day": [str(d) for d in DAY],
               "before": before, "index": {"build_s": round(build_s, 1), "size": index_size},
               "after": after}
    out = Path(f"evals/results/{results['date']}-latency")
    out.mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(json.dumps(results, indent=2, default=str) + "\n")
    print("wrote", out / "results.json")


if __name__ == "__main__":
    main(sys.argv[1])
