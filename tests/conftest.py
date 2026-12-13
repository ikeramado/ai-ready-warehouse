from collections import Counter
from contextlib import contextmanager
from datetime import timedelta
from functools import wraps
from pathlib import Path

import psycopg
import pyarrow.parquet as pq
import pytest
from psycopg import sql

from sano import dbt, pg, tlc
from sano.load import load, snake_case

FIXTURES = Path(__file__).resolve().parent / "fixtures"

# Calls made in this process, by function name; a command a test runs as a subprocess is not seen.
CALLS: Counter = Counter()


def _counted(function):
    @wraps(function)
    def wrapper(*args, **kwargs):
        CALLS[function.__name__] += 1
        return function(*args, **kwargs)

    return wrapper


@pytest.fixture(scope="session", autouse=True)
def calls():
    """`CALLS`, with `dbt.run_dbt` and `pg.start` counted for the whole session."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(dbt, "run_dbt", _counted(dbt.run_dbt))
        patch.setattr(pg, "start", _counted(pg.start))
        yield CALLS


def pytest_terminal_summary(terminalreporter):
    terminalreporter.write_line(
        f"sano.dbt.run_dbt calls: {CALLS['run_dbt']}, sano.pg.start calls: {CALLS['start']}"
    )


@contextmanager
def loaded_server(data: Path):
    """A server with the committed slice loaded in database `tlc`; stopped on the way out."""
    server = pg.start(data)
    try:
        load(
            server,
            FIXTURES / tlc.SLICE_NAME,
            FIXTURES / tlc.ZONES_NAME,
            FIXTURES / tlc.MANIFEST_NAME,
        )
        yield server
    finally:
        pg.stop(server)


@pytest.fixture(scope="session")
def pg_slice(tmp_path_factory):
    """The session's server, the committed slice loaded in database `tlc`; stopped at its end."""
    with loaded_server(tmp_path_factory.mktemp("pg_slice") / "data") as server:
        yield server


def _slice():
    return pq.read_table(FIXTURES / tlc.SLICE_NAME)


def _classified(table):
    return tlc.classify(table, tlc.load_zone_ids(FIXTURES / tlc.ZONES_NAME))


def _by_name(outcome: dict) -> dict:
    return {r["name"]: r for r in outcome["results"]}


def _build(duckdb_path, server, database: str = "tlc") -> dict:
    """`dbt build` that must succeed; its results by node name."""
    outcome = dbt.run_dbt(["build"], duckdb_path, server.uri_for(database))
    assert outcome["success"], outcome["results"]
    return _by_name(outcome)


def _clean_row(nth: int = 0) -> dict:
    """The slice's `nth` row (from 0) that shows no class, with the source's column names."""
    table = _slice()
    shown = set().union(*_classified(table).values())
    position = [p for p in range(table.num_rows) if p not in shown][nth]
    [row] = table.slice(position, 1).to_pylist()
    return row


def _insert(server: pg.Server, row: dict, times: int = 1, database: str = "tlc") -> None:
    query = sql.SQL("INSERT INTO raw.trips ({}) VALUES ({})").format(
        sql.SQL(", ").join(sql.Identifier(snake_case(name)) for name in row),
        sql.SQL(", ").join(sql.Placeholder() for _ in row),
    )
    with psycopg.connect(server.uri_for(database)) as conn:
        for _ in range(times):
            conn.execute(query, list(row.values()))


def _matching(con, relation: str, row: dict, select: str = "1") -> list[tuple]:
    """`select` from the rows of `relation` equal to `row` in every raw column."""
    where = " AND ".join(f'"{snake_case(name)}" IS NOT DISTINCT FROM ?' for name in row)
    return con.execute(
        f"SELECT {select} FROM {relation} WHERE {where}", list(row.values())
    ).fetchall()


# (class, column altered, its new value from the clean row): one case per value a rule reads, at
# the rule's boundary, so that loosening any part of a test shows.
ALTERED = [
    *(("negative_amount", c, lambda row: -0.01) for c in tlc.AMOUNT_COLUMNS),
    ("non_positive_miles", "trip_miles", lambda row: 0.0),
    ("non_positive_time", "trip_time", lambda row: 0),
    (
        "pickup_outside_month",
        "pickup_datetime",
        lambda row: tlc.MONTH_START - timedelta(microseconds=1),
    ),
    ("pickup_outside_month", "pickup_datetime", lambda row: tlc.MONTH_END),
    (
        "dropoff_before_pickup",
        "dropoff_datetime",
        lambda row: row["pickup_datetime"] - timedelta(seconds=1),
    ),
    ("unknown_zone", "PULocationID", lambda row: 266),
    ("unknown_zone", "DOLocationID", lambda row: 266),
    *(("missing_required", c, lambda row: None) for c in tlc.REQUIRED_COLUMNS),
]


ALTERED_IDS = [f"{name}-{column}-{i}" for i, (name, column, _) in enumerate(ALTERED)]

# The extra copies in `altered_build`: how many more copies -> which clean row gets them.
# Clean row 0 is the one the `ALTERED` cases start from.
DUPLICATED = {1: 1, 2: 2}


def _expected_classes(name: str, altered: dict) -> list[str]:
    """The classes the altered row of an `ALTERED` case shows."""
    # A pickup moved to August is also after the row's July drop-off.
    if altered["pickup_datetime"] == tlc.MONTH_END:
        return [name, "dropoff_before_pickup"]
    return [name]


def _added_failures(name: str) -> int:
    """How many failures of class `name` the rows of `altered_build` add to the slice's."""
    row = _clean_row()
    added = sum(
        _expected_classes(case, {**row, column: value(row)}).count(name)
        for case, column, value in ALTERED
    )
    return added + (sum(DUPLICATED) if name == "duplicate_row" else 0)


@pytest.fixture(scope="session")
def altered_build(tmp_path_factory, pg_slice):
    """One `dbt build` on the slice plus every altered row and extra copy at once.

    The rows live in database `altered` of the session's server, so `tlc` keeps the slice alone.
    Yields the DuckDB file and the results by node name.
    """
    load(
        pg_slice,
        FIXTURES / tlc.SLICE_NAME,
        FIXTURES / tlc.ZONES_NAME,
        FIXTURES / tlc.MANIFEST_NAME,
        database="altered",
    )
    row = _clean_row()
    for _, column, value in ALTERED:
        _insert(pg_slice, {**row, column: value(row)}, database="altered")
    for copies, nth in DUPLICATED.items():
        _insert(pg_slice, _clean_row(nth), times=copies, database="altered")
    path = tmp_path_factory.mktemp("altered") / "sano.duckdb"
    return path, _build(path, pg_slice, "altered")
