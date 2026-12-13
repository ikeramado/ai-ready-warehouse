import csv
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sano import load as loader
from sano import pg

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
TRIPS = FIXTURES / "fhvhv_2026-07_slice.parquet"
ZONES = FIXTURES / "taxi_zone_lookup.csv"
MANIFEST = FIXTURES / "SOURCES.json"

TEXT, TIME, DOUBLE = "text", "timestamp without time zone", "double precision"
TRIP_COLUMNS = [
    ("hvfhs_license_num", TEXT),
    ("dispatching_base_num", TEXT),
    ("originating_base_num", TEXT),
    ("request_datetime", TIME),
    ("on_scene_datetime", TIME),
    ("pickup_datetime", TIME),
    ("dropoff_datetime", TIME),
    ("pu_location_id", "integer"),
    ("do_location_id", "integer"),
    ("trip_miles", DOUBLE),
    ("trip_time", "bigint"),
    ("base_passenger_fare", DOUBLE),
    ("tolls", DOUBLE),
    ("bcf", DOUBLE),
    ("sales_tax", DOUBLE),
    ("congestion_surcharge", DOUBLE),
    ("airport_fee", DOUBLE),
    ("tips", DOUBLE),
    ("driver_pay", DOUBLE),
    ("shared_request_flag", TEXT),
    ("shared_match_flag", TEXT),
    ("access_a_ride_flag", TEXT),
    ("wav_request_flag", TEXT),
    ("wav_match_flag", TEXT),
    ("cbd_congestion_fee", DOUBLE),
]


def query(server, statement, database="tlc"):
    with psycopg.connect(server.uri_for(database)) as conn:
        return conn.execute(statement).fetchall()


def parquet_rows(path):
    return [tuple(row.values()) for row in pq.read_table(path).to_pylist()]


def ordered(rows):
    """Full rows sorted, nulls last in each column (None does not compare with a value)."""
    return sorted(rows, key=lambda row: [(v is None, v) for v in row])


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def entries():
    return json.loads(MANIFEST.read_text())["files"]


def counts(server, database):
    return [
        query(server, f"SELECT count(*) FROM raw.{table}", database)[0][0]
        for table in ("trips", "zones", "sources")
    ]


def test_trips_are_the_parquet_rows_nulls_included(pg_slice):
    expected = parquet_rows(TRIPS)
    assert len(expected) == entries()[0]["rows"] > 0
    assert any(None in row for row in expected)

    got = query(pg_slice, "SELECT * FROM raw.trips")

    assert len(got) == len(expected)
    assert ordered(got) == ordered(expected)


def test_duplicate_rows_are_all_loaded(pg_slice, tmp_path):
    # The real slice has no duplicate row, so this file repeats one of its rows.
    table = pq.read_table(TRIPS)
    repeated = tmp_path / "repeated.parquet"
    pq.write_table(pa.concat_tables([table.slice(0, 3), table.slice(0, 1)]), repeated)
    manifest = json.loads(MANIFEST.read_text())
    manifest["files"][0].update(file=repeated.name, sha256=sha256(repeated))
    (tmp_path / "SOURCES.json").write_text(json.dumps(manifest))

    loader.load(pg_slice, repeated, ZONES, tmp_path / "SOURCES.json", database="repeated")

    got = query(pg_slice, "SELECT * FROM raw.trips", "repeated")
    assert len(got) == 4
    assert ordered(got) == ordered(parquet_rows(repeated))


def test_trips_columns_are_snake_case_in_order_with_mapped_types(pg_slice):
    got = query(
        pg_slice,
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'raw' AND table_name = 'trips' ORDER BY ordinal_position",
    )

    assert len(got) == len(pq.read_schema(TRIPS).names) == 25
    assert got == TRIP_COLUMNS


def test_zones_are_the_csv(pg_slice):
    with ZONES.open(newline="", encoding="utf-8") as f:
        expected = [(int(r[0]), *r[1:]) for r in list(csv.reader(f))[1:]]
    assert len(expected) == 265

    assert sorted(query(pg_slice, "SELECT * FROM raw.zones")) == sorted(expected)
    assert query(
        pg_slice,
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'raw' AND table_name = 'zones' ORDER BY ordinal_position",
    ) == [("location_id", "integer"), ("borough", TEXT), ("zone", TEXT), ("service_zone", TEXT)]


def test_sources_hold_each_file_s_provenance(pg_slice):
    trips_entry, zones_entry = entries()

    got = query(pg_slice, "SELECT file, url, sha256, rows, license FROM raw.sources ORDER BY file")

    assert got == [
        (
            TRIPS.name,
            trips_entry["source_url"],
            sha256(TRIPS),
            pq.read_table(TRIPS).num_rows,
            trips_entry["license_name"],
        ),
        (ZONES.name, zones_entry["source_url"], sha256(ZONES), 265, zones_entry["license_name"]),
    ]


def test_load_returns_the_tables_counts(pg_slice):
    returned = loader.load(pg_slice, TRIPS, ZONES, MANIFEST, database="counted")

    trips, zones, sources = counts(pg_slice, "counted")
    assert returned == {"trips": trips, "zones": zones}
    assert (trips, zones, sources) == (pq.read_table(TRIPS).num_rows, 265, 2)


@pytest.mark.parametrize("changed", [TRIPS, ZONES], ids=["trips", "zones"])
def test_a_changed_byte_is_refused_and_leaves_no_raw_schema(pg_slice, tmp_path, changed):
    copy = tmp_path / changed.name
    content = bytearray(changed.read_bytes())
    content[len(content) // 2] ^= 1
    copy.write_bytes(content)
    database = f"refused_{changed.suffix[1:]}"
    with psycopg.connect(pg_slice.uri_for("postgres"), autocommit=True) as conn:
        conn.execute(f"CREATE DATABASE {database}")
    files = [copy if path == changed else path for path in (TRIPS, ZONES)]

    with pytest.raises(loader.LoadError, match="SHA-256"):
        loader.load(pg_slice, *files, MANIFEST, database=database)

    schemas = query(pg_slice, "SELECT nspname FROM pg_namespace", database)
    assert ("public",) in schemas
    assert ("raw",) not in schemas


def test_expected_sha256_by_the_file_s_name(tmp_path):
    trips_entry = entries()[0]
    full = tmp_path / "fhvhv_tripdata_2026-07.parquet"
    sliced = tmp_path / trips_entry["file"]
    other = tmp_path / "other.parquet"
    for path in (full, sliced, other):
        path.write_bytes(b"")
    assert trips_entry["sha256"] != trips_entry["source_sha256"]

    assert loader.expected_sha256(full, MANIFEST) == trips_entry["source_sha256"]
    assert loader.expected_sha256(sliced, MANIFEST) == trips_entry["sha256"]
    with pytest.raises(loader.LoadError, match="other.parquet"):
        loader.expected_sha256(other, MANIFEST)


def test_a_failed_second_load_keeps_the_first(pg_slice, monkeypatch):
    loader.load(pg_slice, TRIPS, ZONES, MANIFEST, database="kept")
    before = counts(pg_slice, "kept")
    assert before == [pq.read_table(TRIPS).num_rows, 265, 2]
    reached = []

    def fail(conn, zones):
        # `raw` is already the new one here: its sources table is still empty.
        reached.append(conn.execute("SELECT count(*) FROM raw.sources").fetchone()[0])
        raise RuntimeError("zones failed")

    monkeypatch.setattr(loader, "_copy_zones", fail)

    with pytest.raises(RuntimeError, match="zones failed"):
        loader.load(pg_slice, TRIPS, ZONES, MANIFEST, database="kept")

    assert reached == [0]
    assert counts(pg_slice, "kept") == before


def run_command(data, trips=TRIPS):
    return subprocess.run(
        [sys.executable, "-m", "sano.load", "--data", data, "--trips", trips]
        + ["--zones", ZONES, "--manifest", MANIFEST],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=300,
    )


def assert_stopped(data):
    port = re.search(r'"-p" "(\d+)"', (data / "postmaster.opts").read_text()).group(1)
    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(
            f"postgresql://postgres@127.0.0.1:{port}/postgres", connect_timeout=5
        ).close()


def test_the_command_loads_twice_the_same_and_stops_its_cluster(tmp_path):
    data = tmp_path / "data"
    expected = f"trips={pq.read_table(TRIPS).num_rows} zones=265\n"

    for _ in range(2):
        run = run_command(data)
        assert run.returncode == 0, run.stderr
        assert run.stdout == expected
        assert_stopped(data)

    server = pg.start(data)
    try:
        assert counts(server, "tlc") == [pq.read_table(TRIPS).num_rows, 265, 2]
    finally:
        pg.stop(server)


def test_the_command_refuses_a_file_and_still_stops_its_cluster(tmp_path):
    changed = tmp_path / TRIPS.name
    changed.write_bytes(TRIPS.read_bytes() + b"x")
    data = tmp_path / "data"

    run = run_command(data, trips=changed)

    assert run.returncode == 1
    assert "SHA-256" in run.stderr
    assert run.stdout == ""
    assert_stopped(data)


def test_the_command_s_defaults(monkeypatch):
    seen = []
    server = pg.Server(Path("unused"), 1)
    monkeypatch.setattr(loader.pg, "start", lambda data: seen.append(data) or server)
    monkeypatch.setattr(loader.pg, "stop", lambda stopped: None)
    monkeypatch.setattr(
        loader, "load", lambda _, *files: seen.extend(files) or {"trips": 0, "zones": 0}
    )

    assert loader.main([]) == 0

    assert seen == [
        Path("data/pg"),
        Path("data/tlc/fhvhv_tripdata_2026-07.parquet"),
        Path("data/tlc/taxi_zone_lookup.csv"),
        Path("tests/fixtures/SOURCES.json"),
    ]
