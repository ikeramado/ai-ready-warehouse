"""The TLC's July 2026 files: fetch them verified, classify their rows, cut the test slice.

    uv run --no-sync python -m sano.tlc fetch --out data/tlc
    uv run --no-sync python -m sano.tlc slice --src data/tlc --out tests/fixtures

Real rows only: nothing is invented or edited.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile
import time
import urllib.request
from collections.abc import Sequence
from datetime import datetime
from http.client import HTTPException
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

TRIPS_NAME = "fhvhv_tripdata_2026-07.parquet"
ZONES_NAME = "taxi_zone_lookup.csv"
SLICE_NAME = "fhvhv_2026-07_slice.parquet"
MANIFEST_NAME = "SOURCES.json"

SOURCES = (
    {
        "name": TRIPS_NAME,
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2026-07.parquet",
        "size": 511176663,
        "sha256": "8da280d9d23813aae02a6e1d1d1caa8b96eb5e8d38efcbc9a570faf1e418f5a8",
    },
    {
        "name": ZONES_NAME,
        "url": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
        "size": 12331,
        "sha256": "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed",
    },
)

LICENCE_NAME = "NYC Open Data Law (NYC Administrative Code, Title 23, Chapter 5)"
LICENCE_URL = "https://www.nyc.gov/opendata/get-started/what-is-open-data-"
LICENCES = ("HV0003", "HV0005")
PER_LICENCE = 500
PER_CLASS = 20

AMOUNT_COLUMNS = (
    "base_passenger_fare",
    "tolls",
    "bcf",
    "sales_tax",
    "congestion_surcharge",
    "airport_fee",
    "tips",
    "driver_pay",
    "cbd_congestion_fee",
)
REQUIRED_COLUMNS = (
    "hvfhs_license_num",
    "pickup_datetime",
    "dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_miles",
    "trip_time",
    "base_passenger_fare",
    "driver_pay",
)
CLASSES = (
    "negative_amount",
    "non_positive_miles",
    "non_positive_time",
    "pickup_outside_month",
    "dropoff_before_pickup",
    "unknown_zone",
    "duplicate_row",
    "missing_required",
)
MONTH_START = datetime(2026, 7, 1)
MONTH_END = datetime(2026, 8, 1)

USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64)"
# A download has no retry: past any limit it fails, and the command is run again. Besides these
# two, the source's size is a limit: not one byte more is written.
DOWNLOAD_TIMEOUT_SECONDS = 60  # per socket read: a stalled download
DOWNLOAD_TOTAL_SECONDS = 3600  # the whole body: a download that only trickles
CHUNK = 1 << 20
DUPLICATE_MEMORY_LIMIT = "2GB"  # DuckDB spills to a temporary directory beyond this


class SourceError(Exception):
    pass


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def check_file(path: Path, source: dict) -> None:
    """Raise SourceError naming the file unless it is there with the source's SHA-256."""
    if not path.is_file():
        raise SourceError(f"{source['name']}: no file at {path}")
    _check_digest(path, source)


def _check_digest(path: Path, source: dict) -> None:
    got = sha256_file(path)
    if got != source["sha256"]:
        raise SourceError(
            f"{source['name']}: SHA-256 of {path} is {got} ({path.stat().st_size} bytes), "
            f"expected {source['sha256']} ({source['size']} bytes)"
        )


def _download(source: dict, dest: Path) -> None:
    """Download to a temporary name; rename to dest only when the SHA-256 matches."""
    part = dest.with_name(dest.name + ".part")
    request = urllib.request.Request(source["url"], headers={"User-Agent": USER_AGENT})
    try:
        try:
            with urllib.request.urlopen(request, timeout=DOWNLOAD_TIMEOUT_SECONDS) as response:
                deadline = time.monotonic() + DOWNLOAD_TOTAL_SECONDS
                got = 0
                with part.open("wb") as f:
                    # read1 returns what has arrived; read would wait for a whole CHUNK.
                    while chunk := response.read1(CHUNK):
                        got += len(chunk)
                        if got > source["size"]:
                            raise OSError(f"more than the expected {source['size']} bytes")
                        if time.monotonic() > deadline:
                            raise OSError(f"not done after {DOWNLOAD_TOTAL_SECONDS} seconds")
                        f.write(chunk)
                length = response.headers.get("Content-Length")
                # A dropped connection ends the reads quietly: say so, not "wrong SHA-256".
                if length is not None and got < int(length):
                    raise OSError(f"cut short: got {got} of {length} bytes")
        except (OSError, HTTPException, ValueError) as e:
            raise SourceError(f"{source['name']}: download of {source['url']} failed: {e}") from e
        _check_digest(part, source)
        part.replace(dest)
    finally:
        part.unlink(missing_ok=True)


def fetch(out: Path, sources: Sequence[dict] = SOURCES) -> None:
    """Keep each file that matches its SHA-256, download each missing one, refuse the rest."""
    out.mkdir(parents=True, exist_ok=True)
    for source in sources:
        dest = out / source["name"]
        if dest.exists():
            check_file(dest, source)
        else:
            _download(source, dest)


def load_zone_ids(path: Path) -> set[int]:
    return set(pacsv.read_csv(path)["LocationID"].to_pylist())


def _positions(mask: pa.ChunkedArray) -> list[int]:
    """Positions where the mask is true; a null (a rule on a null value) counts as false."""
    return pc.indices_nonzero(pc.fill_null(mask, False)).to_pylist()


def _any(masks: list) -> pa.ChunkedArray:
    result = pc.fill_null(masks[0], False)
    for mask in masks[1:]:
        result = pc.or_(result, pc.fill_null(mask, False))
    return result


def _first_copies(table: pa.Table) -> dict[int, int]:
    """For each row equal to an earlier one (nulls equal nulls): its position -> the first's."""
    if table.num_rows == 0:
        return {}
    columns = ", ".join('"' + name.replace('"', '""') + '"' for name in table.column_names)
    positions = pc.cumulative_sum(pa.repeat(pa.scalar(1, pa.int64()), table.num_rows))
    numbered = table.append_column("__pos", pc.subtract(positions, 1))
    with tempfile.TemporaryDirectory() as spill:
        config = {"memory_limit": DUPLICATE_MEMORY_LIMIT, "temp_directory": spill}
        with duckdb.connect(config=config) as con:
            con.register("t", numbered)
            # Hashes narrow the rows; only those candidates are compared column by column.
            con.execute(f"CREATE TEMP TABLE h AS SELECT __pos, hash({columns}) AS k FROM t")
            con.execute(
                "CREATE TEMP TABLE c AS SELECT __pos FROM h WHERE k IN "
                "(SELECT k FROM h GROUP BY k HAVING count(*) > 1)"
            )
            rows = con.execute(
                f"SELECT __pos, min(__pos) OVER (PARTITION BY {columns}) AS first "
                "FROM t WHERE __pos IN (SELECT __pos FROM c) "
                "QUALIFY __pos > first ORDER BY __pos"
            ).fetchall()
    return dict(rows)


def _classify(table: pa.Table, zone_ids: set[int], copies: dict[int, int]) -> dict:
    pickup, dropoff = table["pickup_datetime"], table["dropoff_datetime"]
    start = pa.scalar(MONTH_START, type=pickup.type)
    end = pa.scalar(MONTH_END, type=pickup.type)
    unknown = []
    for name in ("PULocationID", "DOLocationID"):
        column = table[name]
        known = pc.is_in(column, value_set=pa.array(sorted(zone_ids), type=column.type))
        unknown.append(pc.and_(pc.is_valid(column), pc.invert(known)))
    return {
        "negative_amount": _positions(_any([pc.less(table[c], 0) for c in AMOUNT_COLUMNS])),
        "non_positive_miles": _positions(pc.less_equal(table["trip_miles"], 0)),
        "non_positive_time": _positions(pc.less_equal(table["trip_time"], 0)),
        "pickup_outside_month": _positions(
            _any([pc.less(pickup, start), pc.greater_equal(pickup, end)])
        ),
        "dropoff_before_pickup": _positions(pc.less(dropoff, pickup)),
        "unknown_zone": _positions(_any(unknown)),
        "duplicate_row": list(copies),
        "missing_required": _positions(_any([pc.is_null(table[c]) for c in REQUIRED_COLUMNS])),
    }


def classify(table: pa.Table, zone_ids: set[int]) -> dict[str, list[int]]:
    """Per class of CLASSES, the ascending positions of the rows that show it."""
    return _classify(table, zone_ids, _first_copies(table))


def _select(
    table: pa.Table,
    found: dict[str, list[int]],
    copies: dict[int, int],
    per_licence: int,
    per_class: int,
) -> list[int]:
    picked: set[int] = set()
    for licence in LICENCES:
        picked.update(_positions(pc.equal(table["hvfhs_license_num"], licence))[:per_licence])
    for name in CLASSES:
        picked.update(found[name][:per_class])
    picked.update([copies[position] for position in picked if position in copies])
    return sorted(picked)


def select(
    table: pa.Table,
    zone_ids: set[int],
    per_licence: int = PER_LICENCE,
    per_class: int = PER_CLASS,
) -> list[int]:
    """The ascending positions of the slice, chosen by selection_rule()."""
    copies = _first_copies(table)
    return _select(table, _classify(table, zone_ids, copies), copies, per_licence, per_class)


def selection_rule(per_licence: int = PER_LICENCE, per_class: int = PER_CLASS) -> str:
    return (
        f"The first {per_licence} rows of each licence {' and '.join(LICENCES)} "
        f"(hvfhs_license_num), plus the first {per_class} rows that show each class "
        f"({', '.join(CLASSES)}), plus, for each duplicate_row picked, the earlier copy it "
        "equals; each row once, in the source file's order, every column and type kept."
    )


def _entry(name: str, source: dict, origin: Path, written: Path, rule: str, rows: int) -> dict:
    return {
        "file": name,
        "source_url": source["url"],
        "source_sha256": sha256_file(origin),
        "source_size_bytes": origin.stat().st_size,
        "license_name": LICENCE_NAME,
        "license_url": LICENCE_URL,
        "selection_rule": rule,
        "sha256": sha256_file(written),
        "rows": rows,
    }


def write_slice(
    trips: Path,
    zones: Path,
    out: Path,
    per_licence: int = PER_LICENCE,
    per_class: int = PER_CLASS,
) -> None:
    """Write the slice, the unchanged zone lookup and SOURCES.json into out."""
    out.mkdir(parents=True, exist_ok=True)
    table = pq.read_table(trips)
    zone_ids = load_zone_ids(zones)
    copies = _first_copies(table)
    full = _classify(table, zone_ids, copies)
    chosen = table.take(pa.array(_select(table, full, copies, per_licence, per_class), pa.int64()))
    pq.write_table(chosen, out / SLICE_NAME, compression="zstd")
    (out / ZONES_NAME).write_bytes(zones.read_bytes())

    sliced = classify(chosen, zone_ids)
    trips_source, zones_source = SOURCES
    trips_entry = _entry(
        SLICE_NAME,
        trips_source,
        trips,
        out / SLICE_NAME,
        selection_rule(per_licence, per_class),
        chosen.num_rows,
    )
    trips_entry["classes"] = {
        name: {"full_file_rows": len(full[name]), "slice_rows": len(sliced[name])}
        for name in CLASSES
    }
    zones_entry = _entry(
        ZONES_NAME,
        zones_source,
        zones,
        out / ZONES_NAME,
        "The whole file, copied unchanged.",
        pacsv.read_csv(out / ZONES_NAME).num_rows,
    )
    manifest = {"files": [trips_entry, zones_entry]}
    (out / MANIFEST_NAME).write_text(json.dumps(manifest, indent=2) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sano.tlc")
    commands = parser.add_subparsers(dest="command", required=True)
    fetching = commands.add_parser("fetch", help="download and verify both files")
    fetching.add_argument("--out", type=Path, required=True)
    slicing = commands.add_parser("slice", help="write the test slice from verified files")
    slicing.add_argument("--src", type=Path, required=True)
    slicing.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "fetch":
            fetch(args.out)
        else:
            for source in SOURCES:
                check_file(args.src / source["name"], source)
            write_slice(args.src / TRIPS_NAME, args.src / ZONES_NAME, args.out)
    except SourceError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
