"""Do the governed metrics give the same answers from tlc.daily as from tlc.trips, on the real data?

On a reflink copy: optimize, then run each query_metric call of evals.latency_run as sda_uber from
both sources with a 300 s budget, and compare them as latency_run does. Usage: bash data/compare_daily.sh
"""
import json, sys, time, uuid
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))  # evals lives at the repo root
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from evals.latency_run import _compare, calls
from evals.run import _create, _drop, _superuser
from safe_data_agent import guard, load, metrics, security

DAY = date(2026, 7, 15)


def run(conn, args, source):
    d = lambda s: date.fromisoformat(s) if s else None  # noqa: E731
    end = d(args.get("date_to"))
    end = date.fromordinal(end.toordinal() + 1) if end else None  # the tool's date_to is inclusive
    statement, params = metrics.build(args["metrics"], args.get("group_by"), d(args.get("date_from")), end, source)
    with conn.transaction():
        conn.execute("SET LOCAL ROLE sda_uber")
        conn.execute("SET LOCAL statement_timeout = '300s'")
        t0 = time.perf_counter()
        rows = conn.execute(statement, params).fetchall()
        return {"status": "ok", "rows": [list(r) for r in rows]}, time.perf_counter() - t0


def main(dsn):
    name = f"sda_cmp_{uuid.uuid4().hex[:10]}"
    admin = make_conninfo(dsn, dbname="postgres")
    copy = make_conninfo(dsn, dbname=name)
    _create(admin, name, str(conninfo_to_dict(dsn)["dbname"]))
    out = {"day": str(DAY), "calls": {}}
    try:
        with _superuser(copy) as conn:
            security.apply(conn)
            guard.install(conn)
            load.optimize(conn)
            security.apply(conn)
            for cname, tool, args in calls(DAY):
                if tool != "query_metric":
                    continue
                a, ta = run(conn, args, "trips")
                b, tb = run(conn, args, "daily")
                diff = _compare(cname, args.get("group_by") or [], a, b)
                out["calls"][cname] = {"rows": len(a["rows"]), "trips_s": round(ta, 2), "daily_s": round(tb, 3),
                                       "same": diff is None, "difference": diff}
                print(cname, out["calls"][cname], flush=True)
    finally:
        _drop(admin, name)
    out["all_same"] = all(c["same"] for c in out["calls"].values())
    path = Path("evals/results/2026-12-04-latency5/compare_daily.json")
    path.write_text(json.dumps(out, indent=2) + "\n")
    print("wrote", path, "all_same =", out["all_same"])


if __name__ == "__main__":
    main(sys.argv[1])
