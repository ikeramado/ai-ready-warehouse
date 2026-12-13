"""What DuckDB reads to answer the agent's 12 answerable questions, and how long it takes.

    .venv/bin/python -m sano.cost --duckdb data/warehouse.duckdb --trips tlc.trips \
        --layout table --out results/cost/before.json
    .venv/bin/python -m sano.cost export --duckdb data/warehouse.duckdb --to data/parquet/trips

`export` writes tlc.trips as parquet files, one folder per pickup day; with `--layout parquet`
and that folder as `--trips`, the questions are measured on the files.

    .venv/bin/python -m sano.cost estimate --in results/cost/before.json \
        --in results/cost/sorted.json --in results/cost/parquet.json \
        --out results/cost/estimate.json

`estimate` reads results files only and prices their bytes on BigQuery's public price list.
The DuckDB file is only read. The results file is written only when every question succeeded.
Linux only: the bytes read come from /proc/self/io. docs/cost.md explains each measure.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import shutil
import statistics
import sys
import tempfile
import time
import uuid
from datetime import date, timedelta
from pathlib import Path

import duckdb
import yaml

from sano.quality import QUESTIONS, _on, _value, _write

LAYOUTS = ("table", "parquet")
TIMED_RUNS = 5
# The column an export is partitioned by, and so how its folders start.
PARTITION = "pickup_date"
# The questions' filter of one day: from the day, to before the next one.
DAY_FILTER = re.compile(
    r"t\.pickup_datetime >= '(\d{4}-\d\d-\d\d)'\s+"
    r"AND\s+t\.pickup_datetime < '(\d{4}-\d\d-\d\d)'"
)
# Linux's count of what this process has read and written.
PROC_IO = Path("/proc/self/io")
# Each measure of a question that `totals` sums.
SUMMED = (
    "bytes_read",
    "duckdb_bytes_read",
    "row_groups_scanned",
    "row_groups_total",
    "rows_scanned",
    "time_ms",
)


# The keys of a results file and of each of its questions.
RESULT_KEYS = (
    "measured_at",
    "duckdb_version",
    "layout",
    "trips",
    "trips_rows",
    "questions",
    "totals",
)
QUESTION_KEYS = ("id", "sql", "value", *SUMMED, "files_read", "times_ms")
# BigQuery's public price list, as read on that day; nothing fetches it.
PRICE = {
    "provider": "BigQuery on-demand",
    "url": "https://cloud.google.com/bigquery/pricing",
    "read_on": "2026-12-11",
    "usd_per_tib": 6.25,
    "quotes": [
        "1 tebibyte and above $6.25 / 1 tebibyte, per 1 month / account "
        "The first 1 TiB per month is free.",
        "Charges are rounded up to the nearest MB, with a minimum 10 MB data processed per "
        "table referenced by the query, and with a minimum 10 MB data processed per query.",
    ],
}
MB = 2**20
TIB = 2**40
# The least billed per table a query references, and per query.
MINIMUM_BYTES = 10 * MB
NOTE = (
    "This is an estimate from a public price list, not a bill, and the bytes DuckDB read stand "
    "in for the bytes BigQuery would process."
)
NOT_PRICED = {
    "provider": "Snowflake",
    "reason": (
        "Snowflake bills warehouse time, not bytes, and local DuckDB times say nothing about a "
        "Snowflake warehouse."
    ),
}


class CostError(Exception):
    """The measurement or the estimate could not be made."""


def _rchar() -> int:
    """The bytes this process has asked for through read calls, page cache and disk alike."""
    try:
        text = PROC_IO.read_text()
    except OSError as e:
        raise CostError(f"cannot read {PROC_IO}, which only Linux has: {e}") from e
    return int(dict(line.split(":") for line in text.splitlines())["rchar"])


def _scans(node: dict) -> list[dict]:
    """Every TABLE_SCAN operator at or under `node` that does not read the zones."""
    found = [s for child in node.get("children", []) for s in _scans(child)]
    if node.get("type") == "TABLE_SCAN":
        # A table's scan names it as catalog.schema.table; a parquet scan names no table.
        table = node["extra_info"].get("Table", "")
        if table.split(".")[-2:] != ["tlc", "zones"]:
            found.append(node)
    return found


def cold(duckdb_path: Path, sql: str) -> dict:
    """The answer and what was read for it, on a database instance that has read nothing yet.

    The caller holds no connection to the file: DuckDB would share its instance and its blocks.
    `files_read` is null when no scan of the trips reads files.
    """
    with tempfile.TemporaryDirectory() as folder:
        profile = Path(folder) / "profile.json"
        output = str(profile).replace("'", "''")
        with duckdb.connect(str(duckdb_path), read_only=True) as con:
            con.execute("SET tracked_metrics = ['*']")
            con.execute("SET enable_profiling = 'json'")
            con.execute(f"SET profiling_output = '{output}'")
            before = _rchar()
            value = _value(con, sql)
            bytes_read = _rchar() - before
        # DuckDB writes the profile when the query's result is closed, here with the connection.
        found = json.loads(profile.read_text())
    scans = [s for root in found["operator"] for s in _scans(root)]
    files = [
        int(s["extra_info"]["Total Files Read"])
        for s in scans
        if "Total Files Read" in s["extra_info"]
    ]
    return {
        "value": value,
        "bytes_read": bytes_read,
        "duckdb_bytes_read": found["io"]["total_bytes_read"],
        "row_groups_scanned": sum(s["row_groups_scanned"] for s in scans),
        "row_groups_total": sum(s["total_row_groups_to_scan"] for s in scans),
        "rows_scanned": sum(s["rows_scanned"] for s in scans),
        "files_read": sum(files) if files else None,
    }


def _warm(path: Path, sql: str) -> dict:
    """The wall-clock times of the query once it has already run in the same connection."""
    times = []
    with duckdb.connect(str(path), read_only=True) as con:
        con.execute(sql).fetchall()
        for _ in range(TIMED_RUNS):
            started = time.perf_counter()
            con.execute(sql).fetchall()
            times.append((time.perf_counter() - started) * 1000)
    return {"time_ms": statistics.median(times), "times_ms": times}


def _quoted(text: object) -> str:
    return "'" + str(text).replace("'", "''") + "'"


def _is_export(folder: Path) -> bool:
    return folder.is_dir() and any(
        child.is_dir() and child.name.startswith(f"{PARTITION}=") for child in folder.iterdir()
    )


def _day_added(match: re.Match) -> str:
    first, end = match.groups()
    if date.fromisoformat(end) - date.fromisoformat(first) != timedelta(days=1):
        return match[0]
    return f"{match[0]} AND t.{PARTITION} = '{first}'"


def _on_export(sql: str, relation: str) -> str:
    """`sql` reading the export, with a filter of one day repeated on the folders' column."""
    # DuckDB prunes folders only by their own column; it derives nothing from pickup_datetime.
    return _on(DAY_FILTER.sub(_day_added, sql), {"tlc.trips": relation})


def _copy(duckdb_path: Path, folder: Path) -> None:
    """tlc.trips as parquet files under `folder`, one folder per pickup day."""
    # One thread, so the rows reach each file in the query's order.
    with duckdb.connect(str(duckdb_path), read_only=True, config={"threads": 1}) as con:
        con.execute(
            f"COPY (SELECT *, CAST(pickup_datetime AS DATE) AS {PARTITION} FROM tlc.trips "
            "ORDER BY hvfhs_license_num, pickup_datetime) "
            f"TO {_quoted(folder)} (FORMAT parquet, PARTITION_BY ({PARTITION}))"
        )


def export(duckdb_path: Path, to: Path) -> None:
    """Replace `to` with a new export, written beside it first.

    A failure leaves `to` as it was. Only an export or an empty folder is replaced.
    """
    if to.exists() and not (_is_export(to) or (to.is_dir() and not any(to.iterdir()))):
        raise CostError(f"{to} is not an earlier export, so it is not replaced")
    to.parent.mkdir(parents=True, exist_ok=True)
    mark = uuid.uuid4().hex[:8]
    new = to.with_name(f"{to.name}.new-{mark}")
    old = to.with_name(f"{to.name}.old-{mark}")
    new.mkdir()
    try:
        _copy(duckdb_path, new)
        if to.exists():
            to.rename(old)
        try:
            new.rename(to)
        except OSError:
            if old.exists():
                old.rename(to)
            raise
    finally:
        shutil.rmtree(new, ignore_errors=True)
    shutil.rmtree(old, ignore_errors=True)


def measure(path: Path, trips: str, layout: str) -> dict:
    """The results of every answerable question, `tlc.trips` read from `trips` instead."""
    _rchar()  # Fail before any work where there is no /proc/self/io.
    exported = layout == "parquet" and _is_export(Path(trips))
    relation = trips
    if exported:
        # The path stays as given: a relative one is read from the working directory.
        files = _quoted(f"{trips}/*/*.parquet")
        relation = f"read_parquet({files}, hive_partitioning = true)"
    try:
        with duckdb.connect(str(path), read_only=True) as con:
            trips_rows = _value(con, f"SELECT count(*) FROM {relation}")
    except duckdb.Error as e:
        raise CostError(f"cannot read the relation {trips} of {path}: {e}") from e
    questions = []
    for question in yaml.safe_load(QUESTIONS.read_text()):
        if question["expected"] == "refuse":
            continue
        if exported:
            sql = _on_export(question["sql"], relation)
        else:
            sql = _on(question["sql"], {"tlc.trips": trips})
        try:
            read = cold(path, sql)
            warm = _warm(path, sql)
        except (CostError, duckdb.Error, OSError, KeyError, ValueError) as e:
            raise CostError(f"question {question['id']} failed: {e}") from e
        # A parquet scan DuckDB drops reads no file; a table has none to count.
        read["files_read"] = (read["files_read"] or 0) if layout == "parquet" else None
        questions.append({"id": question["id"], "sql": sql, **read, **warm})
    return {
        "measured_at": date.today().isoformat(),
        "duckdb_version": duckdb.__version__,
        "layout": layout,
        "trips": trips,
        "trips_rows": trips_rows,
        "questions": questions,
        "totals": {key: sum(q[key] for q in questions) for key in SUMMED},
    }


def _same(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, int) and isinstance(b, int):
        return a == b
    return math.isclose(a, b, rel_tol=1e-9)


def same_answers(a: dict, b: dict) -> list[str]:
    """The ids whose `value` differs between two results files, or that only one of them has."""
    first = {q["id"]: q["value"] for q in a["questions"]}
    second = {q["id"]: q["value"] for q in b["questions"]}
    return [
        name
        for name in {**first, **second}
        if name not in first or name not in second or not _same(first[name], second[name])
    ]


def billed_bytes(bytes_read: int, tables: int) -> int:
    """The bytes charged for a query that read `bytes_read` and references `tables` tables."""
    rounded = -(-bytes_read // MB) * MB
    return max(rounded, MINIMUM_BYTES * tables, MINIMUM_BYTES)


def _tables(sql: str, trips: str) -> int:
    """How many of the trips and the zones `sql` references."""
    # A layout's trips are named by its `trips`: a relation, or the folder its files are in.
    has_trips = "tlc.trips" in sql or trips in sql
    return has_trips + ("tlc.zones" in sql)


def _results(path: str) -> dict:
    """The results file at `path`, with every key of a measurement."""
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError) as e:
        raise CostError(f"cannot read {path}: {e}") from e
    if not isinstance(data, dict):
        raise CostError(f"{path} is not a results file")
    missing = [key for key in RESULT_KEYS if key not in data]
    if missing:
        raise CostError(f"{path} lacks {', '.join(missing)}")
    if not isinstance(data["trips"], str) or not isinstance(data["questions"], list):
        raise CostError(f"{path} is not a results file")
    for number, question in enumerate(data["questions"], 1):
        if not isinstance(question, dict):
            raise CostError(f"{path} is not a results file")
        missing = [key for key in QUESTION_KEYS if key not in question]
        if missing:
            raise CostError(f"{path} lacks {', '.join(missing)} in question {number}")
        if not isinstance(question["bytes_read"], int) or not isinstance(question["sql"], str):
            raise CostError(f"{path} has no bytes_read or sql to price in question {number}")
    return data


def _priced(path: str) -> dict:
    data = _results(path)
    questions = []
    for question in data["questions"]:
        billed = billed_bytes(question["bytes_read"], _tables(question["sql"], data["trips"]))
        questions.append(
            {
                "id": question["id"],
                "bytes_read": question["bytes_read"],
                "billed_bytes": billed,
                "usd": billed / TIB * PRICE["usd_per_tib"],
            }
        )
    totals = {key: sum(q[key] for q in questions) for key in ("bytes_read", "billed_bytes", "usd")}
    return {"file": path, "layout": data["layout"], "questions": questions, "totals": totals}


def estimate(paths: list[str]) -> dict:
    """The estimated on-demand charge of each results file, in the order given."""
    layouts = [_priced(path) for path in paths]
    return {
        "estimate": True,
        "note": NOTE,
        "price": PRICE,
        "not_priced": NOT_PRICED,
        "layouts": layouts,
        "per_1000_runs_usd": {x["file"]: x["totals"]["usd"] * 1000 for x in layouts},
    }


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    command = argv[0] if argv[:1] in (["export"], ["measure"], ["estimate"]) else None
    others = "`export` writes the trips as parquet, `estimate` prices results files; see --help."
    parser = argparse.ArgumentParser(
        prog=f"python -m sano.cost {command or ''}".strip(),
        epilog=None if command else others,
    )
    if command != "estimate":
        parser.add_argument("--duckdb", type=Path, default=Path("data/warehouse.duckdb"))
    if command == "estimate":
        # The paths stay strings: the estimate names each file as it was given.
        parser.add_argument(
            "--in", dest="inputs", action="append", required=True, help="a results file; repeat"
        )
        parser.add_argument("--out", type=Path, default=Path("results/cost/estimate.json"))
    elif command == "export":
        parser.add_argument("--to", type=Path, default=Path("data/parquet/trips"))
    else:
        parser.add_argument(
            "--trips",
            default="tlc.trips",
            help="the relation read as tlc.trips, or with --layout parquet an export's folder",
        )
        parser.add_argument("--layout", choices=LAYOUTS, default="table")
        parser.add_argument("--out", type=Path, default=Path("results/cost/before.json"))
    args = parser.parse_args(argv[1:] if command else argv)
    try:
        if command == "export":
            export(args.duckdb, args.to)
        elif command == "estimate":
            _write(estimate(args.inputs), args.out)
        else:
            _write(measure(args.duckdb, args.trips, args.layout), args.out)
    except (CostError, OSError, ValueError, duckdb.Error) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
