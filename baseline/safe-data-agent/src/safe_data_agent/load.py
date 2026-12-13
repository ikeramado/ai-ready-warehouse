"""Load the TLC trip parquet and zone CSV into schema `tlc`, described and counted.

One call, one transaction: either the schema, both tables, the sources rows and every comment
exist afterwards, or nothing does. Types follow the parquet schema with no conversion; the
timestamps stay `timestamp without time zone`, the file's New York local time as is.
Roles and row-level security are not here; the caller passes the superuser's connection.
"""

import csv
import hashlib
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from safe_data_agent import metrics

SCHEMA = "tlc"
BATCH_ROWS = 50_000  # parquet rows read and copied at a time

# TLC spellings that the generic rule would not turn into the column names used here.
_RENAMED = {"PULocationID": "pu_location_id", "DOLocationID": "do_location_id"}

_ZONE_COLUMNS = {"LocationID": "location_id", "Borough": "borough", "Zone": "zone",
                 "service_zone": "service_zone"}  # fmt: skip

COMMENTS: dict[str, dict[str, Any]] = {
    "tlc.trips": {
        "table": "High-volume for-hire vehicle (Uber, Lyft and others) trips of one month, "
        "one row per trip, as published by the NYC TLC; values are the file's, unconverted.",
        "columns": {
            "hvfhs_license_num": "The TLC license number of the HVFHS base or business: "
            "HV0002 Juno, HV0003 Uber, HV0004 Via, HV0005 Lyft.",
            "dispatching_base_num": "The TLC base license number of the base that "
            "dispatched the trip.",
            "originating_base_num": "The base number of the base that received the original "
            "trip request.",
            "request_datetime": "Date and time when the passenger requested to be picked up "
            "(New York local time).",
            "on_scene_datetime": "Date and time when the driver arrived at the pick-up "
            "location (accessible vehicles only; New York local time).",
            "pickup_datetime": "Date and time of the trip pick-up (New York local time).",
            "dropoff_datetime": "Date and time of the trip drop-off (New York local time).",
            "pu_location_id": "TLC taxi zone in which the trip began; matches "
            "tlc.zones.location_id.",
            "do_location_id": "TLC taxi zone in which the trip ended; matches "
            "tlc.zones.location_id.",
            "trip_miles": "Total miles for the passenger trip.",
            "trip_time": "Total time in seconds for the passenger trip.",
            "base_passenger_fare": "Base passenger fare before tolls, tips, taxes and fees.",
            "tolls": "Total amount of all tolls paid in the trip.",
            "bcf": "Total amount collected in the trip for the Black Car Fund.",
            "sales_tax": "Total amount collected in the trip for New York State sales tax.",
            "congestion_surcharge": "Total amount collected in the trip for the NYS "
            "congestion surcharge.",
            "airport_fee": "$2.50 for both drop-off and pick-up at LaGuardia, Newark, and "
            "John F. Kennedy airports.",
            "tips": "Total amount of tips received from the passenger.",
            "driver_pay": "Total driver pay (not including tolls or tips and net of "
            "commission, surcharges, or taxes).",
            "shared_request_flag": "Whether the passenger agreed to a shared/pooled ride, "
            "whether or not they were matched (Y/N).",
            "shared_match_flag": "Whether the passenger shared the vehicle with another "
            "passenger who booked separately at any point during the trip (Y/N).",
            "access_a_ride_flag": "Whether the trip was administered on behalf of the "
            "Metropolitan Transportation Authority (Y/N).",
            "wav_request_flag": "Whether the passenger requested a wheelchair-accessible "
            "vehicle (Y/N).",
            "wav_match_flag": "Whether the trip occurred in a wheelchair-accessible vehicle (Y/N).",
            "cbd_congestion_fee": "Per-trip charge for travelling in the Congestion Relief "
            "Zone (Manhattan below 60th Street).",
        },
    },
    "tlc.zones": {
        "table": "The TLC taxi zone lookup: one row per taxi zone, as published by the TLC.",
        "columns": {
            "location_id": "The taxi zone number, matching pu_location_id and "
            "do_location_id of tlc.trips.",
            "borough": "The borough the zone lies in.",
            "zone": "The zone's name.",
            "service_zone": "The TLC service area the zone belongs to "
            "(Boro Zone, Yellow Zone, Airports, EWR).",
        },
    },
    "tlc.sources": {
        "table": "One row per loaded file: where it came from, its hash, its licence, how "
        "many rows were loaded and when.",
        "columns": {
            "file": "The loaded file's name.",
            "url": "The URL the full source file was downloaded from.",
            "sha256": "SHA-256 of the loaded file, checked before any row was written.",
            "source_sha256": "SHA-256 of the full source file the loaded file was taken from.",
            "licence_name": "The licence the data is published under.",
            "licence_url": "The page that states the licence.",
            "row_count": "Number of rows loaded from the file.",
            "loaded_at": "When the file was loaded.",
        },
    },
}


class LoadError(Exception):
    """The load was refused or failed; nothing it wrote remains."""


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


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def _entry(manifest: dict[str, Any], path: Path) -> dict[str, Any]:
    for entry in manifest.get("files", []):
        if entry["file"] == path.name:
            return entry
    raise LoadError(f"{path.name} is not in the manifest")


def _check_hash(entry: dict[str, Any], path: Path) -> None:
    actual = _sha256(path)
    if actual != entry["sha256"]:
        raise LoadError(
            f"{path.name}: SHA-256 {actual} does not match the manifest's {entry['sha256']}"
        )


def _comment(conn: psycopg.Connection, kind: str, name: sql.Composable, text: str) -> None:
    conn.execute(sql.SQL("COMMENT ON {} {} IS {}").format(sql.SQL(kind), name, sql.Literal(text)))


def _describe(conn: psycopg.Connection, table: str, columns: list[str]) -> None:
    comments = COMMENTS[f"{SCHEMA}.{table}"]
    missing = [c for c in columns if c not in comments["columns"]]
    if missing or set(comments["columns"]) != set(columns):
        raise LoadError(f"COMMENTS for {SCHEMA}.{table} do not match its columns {columns}")
    ident = sql.Identifier(SCHEMA, table)
    _comment(conn, "TABLE", ident, comments["table"])
    for column in columns:
        _comment(conn, "COLUMN", sql.SQL("{}.{}").format(ident, sql.Identifier(column)),
                 comments["columns"][column])  # fmt: skip


INDEX = "trips_company_pickup"


def optimize(conn: psycopg.Connection) -> None:
    """Index tlc.trips on company and pickup time, then ANALYZE every table of schema tlc.

    Safe to run again. An invalid index a failed build left is dropped first. Raises LoadError
    when schema tlc has no trips table.
    """
    if conn.execute("SELECT to_regclass(%s)", (f"{SCHEMA}.trips",)).fetchone() == (None,):
        raise LoadError(f"table {SCHEMA}.trips does not exist: load the data first")
    index = sql.Identifier(SCHEMA, INDEX)
    invalid = conn.execute(
        "SELECT 1 FROM pg_index WHERE indexrelid = to_regclass(%s) AND NOT indisvalid",
        (f"{SCHEMA}.{INDEX}",),
    ).fetchone()
    if invalid:
        conn.execute(sql.SQL("DROP INDEX {}").format(index))
    conn.execute(
        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (hvfhs_license_num, pickup_datetime)").format(
            sql.Identifier(INDEX), sql.Identifier(SCHEMA, "trips")
        )
    )
    metrics.refresh_daily(conn)
    tables = conn.execute(
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') ORDER BY c.relname",
        (SCHEMA,),
    ).fetchall()
    for (name,) in tables:
        conn.execute(sql.SQL("ANALYZE {}").format(sql.Identifier(SCHEMA, name)))


def load(
    conn: psycopg.Connection,
    trips_parquet: str | Path,
    zones_csv: str | Path,
    manifest: str | Path | dict[str, Any],
) -> dict[str, int]:
    """Load both files into schema `tlc` in one transaction; return the row count per table.

    Raises LoadError, with nothing written, when a file's SHA-256 differs from the manifest's or
    when schema `tlc` already exists (a second load never touches the first).
    """
    trips_path, zones_path = Path(trips_parquet), Path(zones_csv)
    if not isinstance(manifest, dict):
        manifest = json.loads(Path(manifest).read_text())
    trips_entry, zones_entry = _entry(manifest, trips_path), _entry(manifest, zones_path)
    _check_hash(trips_entry, trips_path)
    _check_hash(zones_entry, zones_path)

    pf = pq.ParquetFile(trips_path)
    trip_columns = [(snake_case(f.name), _pg_type(f.type)) for f in pf.schema_arrow]
    names = [n for n, _ in trip_columns]

    try:
        with conn.transaction():
            exists = conn.execute(
                "SELECT 1 FROM pg_namespace WHERE nspname = %s", (SCHEMA,)
            ).fetchone()
            if exists:
                raise LoadError(f"schema {SCHEMA} already exists: the data is already loaded")
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(SCHEMA)))
            cols = sql.SQL(", ").join(
                sql.SQL("{} {}").format(sql.Identifier(n), sql.SQL(t)) for n, t in trip_columns
            )
            conn.execute(
                sql.SQL("CREATE TABLE {} ({})").format(sql.Identifier(SCHEMA, "trips"), cols)
            )
            conn.execute(
                sql.SQL(
                    "CREATE TABLE {} (location_id integer, borough text, zone text, "
                    "service_zone text)"
                ).format(sql.Identifier(SCHEMA, "zones"))
            )
            conn.execute(
                sql.SQL(
                    "CREATE TABLE {} (file text PRIMARY KEY, url text NOT NULL, "
                    "sha256 text NOT NULL, source_sha256 text NOT NULL, "
                    "licence_name text NOT NULL, licence_url text NOT NULL, "
                    "row_count bigint NOT NULL, loaded_at timestamptz NOT NULL)"
                ).format(sql.Identifier(SCHEMA, "sources"))
            )

            trip_rows = 0
            copy_trips = sql.SQL("COPY {} ({}) FROM STDIN").format(
                sql.Identifier(SCHEMA, "trips"), sql.SQL(", ").join(map(sql.Identifier, names))
            )
            with conn.cursor() as cur, cur.copy(copy_trips) as copy:
                for batch in pf.iter_batches(batch_size=BATCH_ROWS):
                    for row in zip(*(c.to_pylist() for c in batch.columns), strict=True):
                        copy.write_row(row)
                    trip_rows += batch.num_rows

            zone_rows = 0
            with zones_path.open(newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                if reader.fieldnames != list(_ZONE_COLUMNS):
                    raise LoadError(f"{zones_path.name}: unexpected columns {reader.fieldnames}")
                with (
                    conn.cursor() as cur,
                    cur.copy(
                        sql.SQL("COPY {} ({}) FROM STDIN").format(
                            sql.Identifier(SCHEMA, "zones"),
                            sql.SQL(", ").join(map(sql.Identifier, _ZONE_COLUMNS.values())),
                        )
                    ) as copy,
                ):
                    for rec in reader:
                        copy.write_row([rec[c] for c in _ZONE_COLUMNS])
                        zone_rows += 1

            now = datetime.now(UTC)
            for entry, count in ((trips_entry, trip_rows), (zones_entry, zone_rows)):
                conn.execute(
                    sql.SQL("INSERT INTO {} VALUES (%s, %s, %s, %s, %s, %s, %s, %s)").format(
                        sql.Identifier(SCHEMA, "sources")
                    ),
                    (
                        entry["file"],
                        entry["source_url"],
                        entry["sha256"],
                        entry["source_sha256"],
                        entry["license_name"],
                        entry["license_url"],
                        count,
                        now,
                    ),
                )

            _describe(conn, "trips", names)
            _describe(conn, "zones", list(_ZONE_COLUMNS.values()))
            _describe(
                conn,
                "sources",
                [
                    "file",
                    "url",
                    "sha256",
                    "source_sha256",
                    "licence_name",
                    "licence_url",
                    "row_count",
                    "loaded_at",
                ],  # fmt: skip
            )
    except psycopg.errors.DuplicateSchema as e:
        raise LoadError(f"schema {SCHEMA} already exists: the data is already loaded") from e
    return {"trips": trip_rows, "zones": zone_rows}
