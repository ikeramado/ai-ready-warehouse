"""Load the TLC trips and zones into PostgreSQL schema `raw`, every row and column unchanged.

    uv run --no-sync python -m sano.load

The files' SHA-256 are checked against the manifest first. The schema is dropped and recreated in
one transaction: after a failed load, what was there before is still there.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from sano import pg, tlc

BATCH_ROWS = 50_000  # parquet rows read and copied at a time

# The column naming of safe-data-agent's loader, so the agent's SQL runs unchanged.
_RENAMED = {"PULocationID": "pu_location_id", "DOLocationID": "do_location_id"}
_ZONE_COLUMNS = {
    "LocationID": "location_id",
    "Borough": "borough",
    "Zone": "zone",
    "service_zone": "service_zone",
}


class LoadError(Exception):
    """The load was refused."""


def snake_case(name: str) -> str:
    """A TLC column name in snake_case: PULocationID -> pu_location_id."""
    if name in _RENAMED:
        return _RENAMED[name]
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", name)
    return name.lower()


def _pg_type(t: pa.DataType) -> str:
    if pa.types.is_timestamp(t):
        return "timestamp without time zone"
    if pa.types.is_int64(t):
        return "bigint"
    if pa.types.is_int32(t):
        return "integer"
    if pa.types.is_float64(t):
        return "double precision"
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "text"
    raise LoadError(f"parquet type {t} has no Postgres type that holds it without loss")


def _match(path: Path, manifest: Path) -> tuple[dict, str]:
    """The manifest entry a file's name points to, and the SHA-256 the file must have."""
    entries = json.loads(manifest.read_text())["files"]
    for entry in entries:
        if path.name == entry["file"]:
            return entry, entry["sha256"]
    for entry in entries:
        if path.name == entry["source_url"].rsplit("/", 1)[-1]:
            return entry, entry["source_sha256"]
    raise LoadError(f"{path.name} is not in the manifest {manifest}")


def expected_sha256(path: Path, manifest: Path) -> str:
    """The SHA-256 `path` must have: a slice file's, or the full source file's."""
    return _match(path, manifest)[1]


def _check(path: Path, manifest: Path) -> tuple[dict, str]:
    """The file's entry and its own SHA-256, or LoadError when that is not the expected one."""
    entry = _match(path, manifest)[0]
    expected = expected_sha256(path, manifest)
    actual = tlc.sha256_file(path)
    if actual != expected:
        raise LoadError(f"{path.name}: SHA-256 {actual} does not match the manifest's {expected}")
    return entry, actual


def _create_database(server: pg.Server, database: str) -> None:
    # CREATE DATABASE cannot run inside a transaction, so it has its own connection.
    with psycopg.connect(server.uri_for("postgres"), autocommit=True) as conn:
        found = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,))
        if found.fetchone() is None:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))


def _create_schema(conn: psycopg.Connection, columns: list[tuple[str, str]]) -> None:
    conn.execute("DROP SCHEMA IF EXISTS raw CASCADE")
    conn.execute("CREATE SCHEMA raw")
    trips = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(kind)) for name, kind in columns
    )
    conn.execute(sql.SQL("CREATE TABLE raw.trips ({})").format(trips))
    conn.execute(
        "CREATE TABLE raw.zones (location_id integer, borough text, zone text, service_zone text)"
    )
    conn.execute(
        "CREATE TABLE raw.sources "
        "(file text PRIMARY KEY, url text, sha256 text, rows bigint, license text)"
    )


def _copy_trips(conn: psycopg.Connection, parquet: pq.ParquetFile) -> int:
    rows = 0
    with conn.cursor() as cursor, cursor.copy("COPY raw.trips FROM STDIN") as copy:
        for batch in parquet.iter_batches(batch_size=BATCH_ROWS):
            for row in zip(*(column.to_pylist() for column in batch.columns), strict=True):
                copy.write_row(row)
            rows += batch.num_rows
    return rows


def _copy_zones(conn: psycopg.Connection, zones: Path) -> int:
    rows = 0
    with zones.open(newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header != list(_ZONE_COLUMNS):
            raise LoadError(f"{zones.name}: unexpected columns {header}")
        with conn.cursor() as cursor, cursor.copy("COPY raw.zones FROM STDIN") as copy:
            for row in reader:
                copy.write_row(row)
                rows += 1
    return rows


def load(
    server: pg.Server, trips: Path, zones: Path, manifest: Path, database: str = "tlc"
) -> dict[str, int]:
    """Replace schema `raw` of `database` with both files; return the rows loaded per table."""
    trips_entry, trips_sha256 = _check(trips, manifest)
    zones_entry, zones_sha256 = _check(zones, manifest)
    parquet = pq.ParquetFile(trips)
    columns = [(snake_case(f.name), _pg_type(f.type)) for f in parquet.schema_arrow]

    _create_database(server, database)
    # One transaction: the connection commits when the block ends, and rolls back on an error.
    with psycopg.connect(server.uri_for(database)) as conn:
        _create_schema(conn, columns)
        trip_rows = _copy_trips(conn, parquet)
        zone_rows = _copy_zones(conn, zones)
        for path, entry, digest, rows in (
            (trips, trips_entry, trips_sha256, trip_rows),
            (zones, zones_entry, zones_sha256, zone_rows),
        ):
            conn.execute(
                "INSERT INTO raw.sources VALUES (%s, %s, %s, %s, %s)",
                (path.name, entry["source_url"], digest, rows, entry["license_name"]),
            )
    return {"trips": trip_rows, "zones": zone_rows}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sano.load")
    parser.add_argument("--data", type=Path, default=Path("data/pg"), help="the cluster's folder")
    parser.add_argument("--trips", type=Path, default=Path("data/tlc") / tlc.TRIPS_NAME)
    parser.add_argument("--zones", type=Path, default=Path("data/tlc") / tlc.ZONES_NAME)
    parser.add_argument("--manifest", type=Path, default=Path("tests/fixtures") / tlc.MANIFEST_NAME)
    args = parser.parse_args(argv)
    server = pg.start(args.data)
    try:
        counts = load(server, args.trips, args.zones, args.manifest)
    except (LoadError, OSError) as e:  # OSError: a file that is missing or unreadable
        print(f"error: {e}", file=sys.stderr)
        return 1
    finally:
        pg.stop(server)
    print(f"trips={counts['trips']} zones={counts['zones']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
