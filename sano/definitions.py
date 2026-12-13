"""Measure July 2026: how far an answer moves when the definition of its measure does.

    uv run --no-sync python -m sano.definitions

Ten readings of eight of safe-data-agent's questions are measured on the raw rows: each compares
`base`, from the question's own SQL, with `other`, a second reading of the same words. The two
average-duration questions have two readings each. The files are read directly into an in-memory
DuckDB, with no PostgreSQL and no dbt build. The results file is written only when every step
succeeded. docs/definitions.md explains each reading.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import yaml

from sano import tlc
from sano.load import LoadError, snake_case
from sano.quality import QUESTIONS, QualityError, _value, _write, change, check_sources

COMPANIES = {"uber": "HV0003", "lyft": "HV0005"}
# The shared flag the question's own SQL does not read.
_OTHER_FLAG = {"uber": "shared_request_flag", "lyft": "shared_match_flag"}
# A trip that begins or ends in one of these zones; a missing zone id is not one of them.
_OUTSIDE_IDS = (
    "(SELECT location_id FROM tlc.zones WHERE borough = 'Unknown' OR zone = 'Outside of NYC')"
)
_OUTSIDE = (
    f"(coalesce(t.pu_location_id IN {_OUTSIDE_IDS}, false) "
    f"OR coalesce(t.do_location_id IN {_OUTSIDE_IDS}, false))"
)
_CLOCK_SECONDS = "(date_diff('microsecond', t.pickup_datetime, t.dropoff_datetime) / 1000000.0)"


def _shared(company: str) -> str:
    flag = _OTHER_FLAG[company]
    return f"SELECT count(*) FROM tlc.trips t WHERE {_of(company)} AND t.{flag} = 'Y'"


def _of(company: str) -> str:
    return f"t.hvfhs_license_num = '{COMPANIES[company]}'"


def _miles_in_city(company: str) -> str:
    return f"SELECT avg(t.trip_miles) FROM tlc.trips t WHERE {_of(company)} AND NOT {_OUTSIDE}"


def _minutes_in_city(company: str) -> str:
    return (
        f"SELECT avg(t.trip_time / 60.0) FROM tlc.trips t WHERE {_of(company)} AND NOT {_OUTSIDE}"
    )


def _minutes_by_clock(company: str) -> str:
    return f"SELECT avg({_CLOCK_SECONDS} / 60.0) FROM tlc.trips t WHERE {_of(company)}"


def _pay_by_dropoff_day(company: str) -> str:
    return (
        f"SELECT sum(t.driver_pay) FROM tlc.trips t WHERE {_of(company)} "
        "AND t.dropoff_datetime >= '2026-07-15' AND t.dropoff_datetime < '2026-07-16'"
    )


# (reading, the question it reads after the company's name, its SQL, the question's words that
# choose the base reading for each company; None when they leave both readings open).
_READINGS = (
    (
        "shared",
        "shared_trips",
        _shared,
        {"uber": "matched with another passenger", "lyft": "requested a shared ride"},
    ),
    ("miles_in_city", "avg_trip_miles", _miles_in_city, {}),
    ("minutes_in_city", "avg_trip_minutes", _minutes_in_city, {}),
    ("minutes_by_clock", "avg_trip_minutes", _minutes_by_clock, {}),
    (
        "pay_by_dropoff_day",
        "driver_pay_july_15",
        _pay_by_dropoff_day,
        {"uber": "picked up on 15 July", "lyft": "picked up on 15 July"},
    ),
)


def connect(trips: Path, zones: Path) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB with `tlc.trips`, a view on the parquet, and `tlc.zones`."""
    columns = ", ".join(f'"{name}" AS "{snake_case(name)}"' for name in pq.read_schema(trips).names)
    con = duckdb.connect()
    try:
        con.execute("CREATE SCHEMA tlc")
        # A view takes no parameters, so the path is quoted into the statement.
        quoted = str(trips).replace("'", "''")
        con.execute(f"CREATE VIEW tlc.trips AS SELECT {columns} FROM read_parquet('{quoted}')")
        con.execute(
            "CREATE TABLE tlc.zones AS SELECT CAST(LocationID AS INTEGER) AS location_id, "
            "Borough AS borough, Zone AS zone, service_zone "
            "FROM read_csv(?, header = true, all_varchar = true)",
            [str(zones)],
        )
    except BaseException:
        con.close()
        raise
    return con


def _reading(con: duckdb.DuckDBPyConnection, company: str, reading: tuple, asked: dict) -> dict:
    name, suffix, other_of, settled_by = reading
    question = asked[f"{company}_{suffix}"]
    other_sql = other_of(company)
    base = _value(con, question["sql"])
    other = _value(con, other_sql)
    change_pct, changed = change(base, other, question["tolerance_pct"])
    return {
        "id": f"{company}_{name}",
        "question": question["id"],
        "tolerance_pct": question["tolerance_pct"],
        "base_sql": question["sql"],
        "base": base,
        "other_sql": other_sql,
        "other": other,
        "change_pct": change_pct,
        "changed": changed,
        "settled_by": settled_by.get(company),
    }


def _counts(con: duckdb.DuckDBPyConnection, company: str) -> dict[str, int]:
    conditions = {
        "trips": "true",
        "outside_city": _OUTSIDE,
        "matched_not_requested": (
            "t.shared_match_flag = 'Y' AND t.shared_request_flag IS DISTINCT FROM 'Y'"
        ),
        "clock_differs": f"abs(t.trip_time - {_CLOCK_SECONDS}) > 60",
    }
    return {
        name: _value(con, f"SELECT count(*) FROM tlc.trips t WHERE {_of(company)} AND {condition}")
        for name, condition in conditions.items()
    }


def measure(con: duckdb.DuckDBPyConnection) -> dict:
    """`rows_raw`, the ten `readings` and each company's `counts`, from `tlc.trips` and `zones`."""
    asked = {question["id"]: question for question in yaml.safe_load(QUESTIONS.read_text())}
    return {
        "rows_raw": _value(con, "SELECT count(*) FROM tlc.trips"),
        "readings": [
            _reading(con, company, reading, asked) for reading in _READINGS for company in COMPANIES
        ],
        "counts": {company: _counts(con, company) for company in COMPANIES},
    }


def run(trips: Path, zones: Path, manifest: Path, out: Path) -> None:
    digests = check_sources(trips, zones, manifest)
    con = connect(trips, zones)
    try:
        measured = measure(con)
    finally:
        con.close()
    source = {
        key: {"file": path.name, "sha256": digests[path.name]}
        for key, path in (("trips", trips), ("zones", zones))
    }
    _write({"measured_at": date.today().isoformat(), "source": source, **measured}, out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sano.definitions")
    parser.add_argument("--trips", type=Path, default=Path("data/tlc") / tlc.TRIPS_NAME)
    parser.add_argument("--zones", type=Path, default=Path("data/tlc") / tlc.ZONES_NAME)
    parser.add_argument("--manifest", type=Path, default=Path("tests/fixtures") / tlc.MANIFEST_NAME)
    parser.add_argument("--out", type=Path, default=Path("results/definitions/definitions.json"))
    args = parser.parse_args(argv)
    try:
        run(args.trips, args.zones, args.manifest, args.out)
    except (QualityError, LoadError, OSError, ValueError, KeyError, duckdb.Error) as e:
        # One line: DuckDB's messages run over several.
        print(f"error: {' '.join(str(e).split())}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
