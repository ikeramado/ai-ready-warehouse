"""The row diff of sano.migrate: PostgreSQL against its DuckDB copy, on rows altered in memory."""

import json
import math
import re
import shutil
import socket
import subprocess
import sys
from datetime import timedelta

import duckdb
import psycopg
import pyarrow.parquet as pq
import pytest
import yaml
from conftest import FIXTURES, _build, loaded_server

from sano import cost, dbt, migrate, pg, quality, tlc
from sano.load import load, snake_case

COMMITTED = dbt.ROOT / "results" / "migration" / "diff.json"
COMMAND = (
    ".venv/bin/python -m sano.migrate diff --pg data/pg --duckdb data/warehouse.duckdb "
    "--out results/migration/diff.json"
)
KEYS = {
    "measured_at",
    "sources",
    "split",
    "agent_table",
    "tables",
    "time_zones",
    "differences",
}
AGENT_KEYS = {"relation", "rows", "only_in_agent_table", "only_in_copy"}
PARTITION_KEYS = {
    "key",
    "rows_pg",
    "rows_duckdb",
    "checksum_pg",
    "checksum_duckdb",
    "only_in_pg",
    "only_in_duckdb",
    "samples",
}
DAYS_LATER = 14


# ---- the slice, spread over two days, built once ------------------------------------------------


@pytest.fixture(scope="module")
def moved(tmp_path_factory, pg_slice):
    """Database `migration` of the session's server: the slice, HV0005's rows 14 days later."""
    load(
        pg_slice,
        FIXTURES / tlc.SLICE_NAME,
        FIXTURES / tlc.ZONES_NAME,
        FIXTURES / tlc.MANIFEST_NAME,
        database="migration",
    )
    with psycopg.connect(pg_slice.uri_for("migration")) as conn:
        conn.execute(
            "UPDATE raw.trips SET pickup_datetime = pickup_datetime + %s, "
            "dropoff_datetime = dropoff_datetime + %s WHERE hvfhs_license_num = 'HV0005'",
            (timedelta(days=DAYS_LATER), timedelta(days=DAYS_LATER)),
        )
    path = tmp_path_factory.mktemp("migration") / "sano.duckdb"
    _build(path, pg_slice, "migration")
    return path


@pytest.fixture(scope="module")
def baseline(pg_slice, moved):
    return migrate.diff(pg_slice, moved, "migration")


def _partition(result: dict, key, table: str = "trips") -> dict:
    [found] = [p for p in result["tables"][table]["partitions"] if p["key"] == key]
    return found


def test_the_slice_over_two_days_agrees_everywhere(baseline):
    slice_rows = pq.read_table(FIXTURES / tlc.SLICE_NAME).num_rows
    trips = baseline["tables"]["trips"]
    assert set(baseline) == KEYS
    assert len(trips["partitions"]) >= 2
    assert trips["rows_pg"] == trips["rows_duckdb"] == slice_rows
    assert sum(p["rows_pg"] for p in trips["partitions"]) == slice_rows
    for partition in trips["partitions"]:
        assert set(partition) == PARTITION_KEYS
        assert partition["rows_pg"] == partition["rows_duckdb"] > 0
        assert partition["checksum_pg"] == partition["checksum_duckdb"]
        assert partition["only_in_pg"] == partition["only_in_duckdb"] == 0
    assert baseline["differences"] == []
    assert trips["rows_only_in_pg"] == trips["rows_only_in_duckdb"] == 0
    assert baseline["time_zones"] == {"checked": ["UTC", "America/New_York"], "same": True}
    names = [snake_case(n) for n in pq.read_schema(FIXTURES / tlc.SLICE_NAME).names]
    assert len(names) > 10
    assert [c["name"] for c in trips["columns"]] == names
    assert baseline["tables"]["zones"]["partitions"][0]["key"] == "all"
    assert baseline["tables"]["zones"]["rows_pg"] == 265


def test_the_split_and_the_sources_are_those_of_the_slice(baseline):
    trips = baseline["tables"]["trips"]
    split = baseline["split"]
    assert split["rows_clean"] + split["rows_quarantined"] == trips["rows_duckdb"]
    assert split["rows_quarantined"] > 0
    assert baseline["sources"]["trips"]["rows"] == trips["rows_pg"]
    assert baseline["sources"]["zones"]["file"] == tlc.ZONES_NAME


def test_the_agent_table_is_the_clean_rows_of_the_checked_copy(baseline):
    agent = baseline["agent_table"]
    assert set(agent) == AGENT_KEYS
    assert agent["relation"] == "tlc.trips"
    assert agent["rows"] == baseline["split"]["rows_clean"]
    assert agent["rows"] > 0
    assert agent["only_in_agent_table"] == agent["only_in_copy"] == 0


# ---- one change in a copy of the DuckDB file ----------------------------------------------------


def _copy(moved, tmp_path):
    path = tmp_path / "copy.duckdb"
    shutil.copy(moved, path)
    return path


def _edit(path, statements: list[tuple]) -> None:
    con = duckdb.connect(str(path))
    try:
        for statement, parameters in statements:
            con.execute(statement, parameters)
    finally:
        con.close()


DAY = "strftime(CAST(pickup_datetime AS DATE), '%Y-%m-%d')"


def _row(path, where: str, columns: str = f"row_id, {DAY}"):
    con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute(
            f"SELECT {columns} FROM audit.trips_flagged WHERE {where} ORDER BY row_id LIMIT 1"
        ).fetchone()
    finally:
        con.close()


def _assert_only(result: dict, baseline: dict, key: str, only_in_pg: int, only_in_duckdb: int):
    """`differences` names exactly `key`; its checksums disagree and the others' agree."""
    assert result["differences"] == [
        {"table": "trips", "key": key, "only_in_pg": only_in_pg, "only_in_duckdb": only_in_duckdb}
    ]
    partitions = result["tables"]["trips"]["partitions"]
    assert len(partitions) >= 2
    for partition in partitions:
        same = partition["checksum_pg"] == partition["checksum_duckdb"]
        assert same == (partition["key"] != key), partition["key"]
    changed = _partition(result, key)
    assert changed["only_in_pg"] == only_in_pg
    assert changed["only_in_duckdb"] == only_in_duckdb
    assert changed["checksum_pg"] == _partition(baseline, key)["checksum_pg"]
    assert changed["checksum_duckdb"] != _partition(baseline, key)["checksum_duckdb"]
    assert len(changed["samples"]) == only_in_pg + only_in_duckdb
    sides = {"only_in_pg": only_in_pg, "only_in_duckdb": only_in_duckdb}
    assert {s["side"] for s in changed["samples"]} == {s for s, n in sides.items() if n}
    json.dumps(result, allow_nan=False)


def test_one_double_moved_one_ulp_is_found_in_its_day(pg_slice, moved, baseline, tmp_path):
    path = _copy(moved, tmp_path)
    row_id, key, miles = _row(
        path, "trip_miles IS NOT NULL AND trip_miles > 0", f"row_id, {DAY}, trip_miles"
    )
    assert math.isfinite(miles)
    _edit(
        path,
        [
            (
                "UPDATE audit.trips_flagged SET trip_miles = ? WHERE row_id = ?",
                [math.nextafter(miles, math.inf), row_id],
            )
        ],
    )
    result = migrate.diff(pg_slice, path, "migration")
    _assert_only(result, baseline, key, 1, 1)
    assert _partition(result, key)["samples"][0]["row"]["trip_miles"] in (
        miles,
        math.nextafter(miles, math.inf),
    )


def _move_one_mile(path) -> None:
    """One row of tlc.trips gets its trip_miles one ulp up; no count changes."""
    con = duckdb.connect(str(path))
    try:
        found = con.execute(
            "SELECT rowid, trip_miles FROM tlc.trips WHERE trip_miles IS NOT NULL "
            "AND trip_miles > 0 ORDER BY rowid LIMIT 1"
        ).fetchall()
        assert len(found) == 1
        [[rowid, miles]] = found
        assert math.isfinite(miles)
        con.execute(
            "UPDATE tlc.trips SET trip_miles = ? WHERE rowid = ?",
            [math.nextafter(miles, math.inf), rowid],
        )
        [moved_rows] = con.execute(
            "SELECT count(*) FROM tlc.trips WHERE rowid = ? AND trip_miles = ?",
            [rowid, math.nextafter(miles, math.inf)],
        ).fetchone()
        assert moved_rows == 1
    finally:
        con.close()


def test_one_double_moved_in_the_agent_table_is_found_by_value(
    pg_slice, moved, baseline, tmp_path
):
    path = _copy(moved, tmp_path)
    _move_one_mile(path)
    result = migrate.diff(pg_slice, path, "migration")
    assert result["split"] == baseline["split"]
    assert result["agent_table"]["rows"] == baseline["agent_table"]["rows"]
    assert result["agent_table"]["only_in_agent_table"] == 1
    assert result["agent_table"]["only_in_copy"] == 1
    assert result["differences"] == []


def test_a_row_swapped_for_a_quarantined_one_in_the_agent_table_is_found(
    pg_slice, moved, baseline, tmp_path
):
    path = _copy(moved, tmp_path)
    names = ", ".join(f'"{c["name"]}"' for c in baseline["tables"]["trips"]["columns"])
    con = duckdb.connect(str(path))
    try:
        gone = con.execute("SELECT rowid FROM tlc.trips ORDER BY rowid LIMIT 1").fetchall()
        assert len(gone) == 1
        quarantined = con.execute(
            f"SELECT count(*) FROM (SELECT {names} FROM audit.trips_flagged "
            "WHERE len(reasons) > 0 LIMIT 1)"
        ).fetchone()
        assert quarantined == (1,)
        con.execute("DELETE FROM tlc.trips WHERE rowid = ?", [gone[0][0]])
        con.execute(
            f"INSERT INTO tlc.trips SELECT {names} FROM audit.trips_flagged "
            "WHERE len(reasons) > 0 LIMIT 1"
        )
        [after] = con.execute("SELECT count(*) FROM tlc.trips").fetchone()
        assert after == baseline["agent_table"]["rows"]
    finally:
        con.close()
    result = migrate.diff(pg_slice, path, "migration")
    assert result["split"] == baseline["split"]
    assert result["agent_table"]["only_in_agent_table"] == 1
    assert result["agent_table"]["only_in_copy"] == 1
    assert result["differences"] == []


def test_one_microsecond_moved_is_found_in_its_day(pg_slice, moved, baseline, tmp_path):
    path = _copy(moved, tmp_path)
    row_id, key, pickup = _row(
        path,
        "CAST(pickup_datetime AS TIME) < TIME '23:59:59'",
        f"row_id, {DAY}, pickup_datetime",
    )
    assert pickup is not None
    _edit(
        path,
        [
            (
                "UPDATE audit.trips_flagged SET pickup_datetime = pickup_datetime + "
                "INTERVAL 1 MICROSECOND WHERE row_id = ?",
                [row_id],
            )
        ],
    )
    result = migrate.diff(pg_slice, path, "migration")
    _assert_only(result, baseline, key, 1, 1)
    texts = {s["side"]: s["row"]["pickup_datetime"] for s in _partition(result, key)["samples"]}
    assert texts["only_in_pg"] != texts["only_in_duckdb"]
    assert texts["only_in_pg"] == pickup.strftime(migrate.TIMESTAMP_FORMAT)


def _null_text_column(path) -> tuple[str, str, str]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        names = [
            name
            for name, kind in migrate._duckdb_columns(con, "audit.trips_flagged")
            if kind == "VARCHAR" and name != "row_id"
        ]
        for name in names:
            found = con.execute(
                f"SELECT row_id, strftime(CAST(pickup_datetime AS DATE), '%Y-%m-%d') "
                f'FROM audit.trips_flagged WHERE "{name}" IS NULL ORDER BY row_id LIMIT 1'
            ).fetchone()
            if found:
                return name, *found
    finally:
        con.close()
    pytest.fail("the slice has no null text value")


def test_a_null_turned_empty_is_found_in_its_day(pg_slice, moved, baseline, tmp_path):
    path = _copy(moved, tmp_path)
    name, row_id, key = _null_text_column(path)
    _edit(path, [(f"UPDATE audit.trips_flagged SET \"{name}\" = '' WHERE row_id = ?", [row_id])])
    result = migrate.diff(pg_slice, path, "migration")
    _assert_only(result, baseline, key, 1, 1)


def test_extra_copies_of_a_row_are_found_and_change_the_sum(pg_slice, moved, baseline, tmp_path):
    path = _copy(moved, tmp_path)
    row_id, key = _row(path, "len(reasons) = 0")
    copies = "SELECT * EXCLUDE (row_id, reasons, suspect) FROM audit.trips_flagged WHERE row_id = ?"
    # The clean copies go to tlc.trips too, so that the split of the file still adds up.
    _edit(
        path,
        [
            (
                "INSERT INTO audit.trips_flagged SELECT * FROM audit.trips_flagged "
                "WHERE row_id = ? LIMIT 1",
                [row_id],
            ),
            (
                "INSERT INTO audit.trips_flagged SELECT * FROM audit.trips_flagged "
                "WHERE row_id = ? LIMIT 1",
                [row_id],
            ),
            (f"INSERT INTO tlc.trips {copies} LIMIT 1", [row_id]),
            (f"INSERT INTO tlc.trips {copies} LIMIT 1", [row_id]),
        ],
    )
    result = migrate.diff(pg_slice, path, "migration")
    _assert_only(result, baseline, key, 0, 2)
    changed = _partition(result, key)
    assert changed["rows_duckdb"] == _partition(baseline, key)["rows_duckdb"] + 2
    assert changed["checksum_duckdb"] != _partition(baseline, key)["checksum_duckdb"]


# ---- the command refuses what it cannot compare ------------------------------------------------


def test_a_column_that_differs_makes_the_diff_raise_naming_it(pg_slice, moved, tmp_path):
    path = _copy(moved, tmp_path)
    _edit(path, [("ALTER TABLE audit.trips_flagged RENAME COLUMN trip_miles TO miles", [])])
    with pytest.raises(migrate.DiffError, match="trip_miles"):
        migrate.diff(pg_slice, path, "migration")


def test_a_type_pair_outside_the_list_raises_naming_the_column(pg_slice, moved, tmp_path):
    path = _copy(moved, tmp_path)
    _edit(path, [("ALTER TABLE audit.trips_flagged ALTER trip_miles TYPE FLOAT", [])])
    with pytest.raises(migrate.DiffError, match="trip_miles"):
        migrate.diff(pg_slice, path, "migration")


def test_a_file_without_zones_raises_naming_the_table(pg_slice, moved, tmp_path):
    path = _copy(moved, tmp_path)
    _edit(path, [("DROP TABLE tlc.zones", [])])
    with pytest.raises(migrate.DiffError, match="tlc.zones"):
        migrate.diff(pg_slice, path, "migration")


def test_a_missing_quarantined_row_makes_the_diff_raise_naming_split(pg_slice, moved, tmp_path):
    path = _copy(moved, tmp_path)
    row_id, _ = _row(path, "len(reasons) > 0")
    assert row_id is not None  # a quarantined row exists
    _edit(path, [("DELETE FROM audit.trips_quarantine WHERE row_id = ?", [row_id])])
    with pytest.raises(migrate.DiffError, match="split"):
        migrate.diff(pg_slice, path, "migration")


# ---- the command, on a cluster of its own ------------------------------------------------------


@pytest.fixture(scope="module")
def own(tmp_path_factory):
    """A cluster folder with the slice loaded and a DuckDB file built on it; the server stopped."""
    base = tmp_path_factory.mktemp("own")
    with loaded_server(base / "pg") as server:
        _build(base / "warehouse.duckdb", server)
    return base


def _command(base, out, duckdb_file=None) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "sano.migrate",
            "diff",
            "--pg",
            base / "pg",
            "--duckdb",
            duckdb_file or base / "warehouse.duckdb",
            "--out",
            out,
        ],
        cwd=dbt.ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )


def test_a_missing_cluster_or_file_is_refused_and_not_created(own, tmp_path, capsys):
    out = tmp_path / "diff.json"
    absent_pg, absent_file = tmp_path / "pg", tmp_path / "absent.duckdb"
    for cluster, file, absent in (
        (absent_pg, own / "warehouse.duckdb", absent_pg),
        (own / "pg", absent_file, absent_file),
    ):
        arguments = ["diff", "--pg", str(cluster), "--duckdb", str(file), "--out", str(out)]
        assert migrate.main(arguments) == 1
        assert str(absent) in capsys.readouterr().err
        assert not absent.exists()
        assert not out.exists()


def _assert_stopped(base) -> None:
    log = (base / "pg" / "server.log").read_text()
    port = int(re.findall(r'listening on IPv4 address "127\.0\.0\.1", port (\d+)', log)[-1])
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", port), timeout=5).close()


def test_the_command_writes_the_results_and_stops_postgresql(own, tmp_path):
    out = tmp_path / "out" / "diff.json"
    done = _command(own, out)
    assert done.returncode == 0, done.stderr
    result = json.loads(out.read_text())
    manifest = json.loads((FIXTURES / tlc.MANIFEST_NAME).read_text())["files"]
    [slice_entry] = [f for f in manifest if f["file"] == tlc.SLICE_NAME]
    assert set(result) == KEYS
    assert result["sources"]["trips"]["sha256"] == slice_entry["sha256"]
    assert result["differences"] == []
    assert result["time_zones"]["same"] is True
    _assert_stopped(own)


def test_a_changed_agent_table_makes_the_command_write_and_exit_1(own, tmp_path):
    changed = tmp_path / "changed.duckdb"
    shutil.copy(own / "warehouse.duckdb", changed)
    _move_one_mile(changed)
    out = tmp_path / "diff.json"
    done = _command(own, out, changed)
    assert done.returncode == 1
    assert "tlc.trips" in done.stderr
    result = json.loads(out.read_text())
    assert result["agent_table"]["only_in_agent_table"] == 1
    assert result["agent_table"]["only_in_copy"] == 1
    _assert_stopped(own)


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE raw.sources SET sha256 = '0' || substr(sha256, 2) WHERE file = %s",
        "UPDATE raw.sources SET rows = rows + 1 WHERE file = %s",
    ],
    ids=["sha256", "rows"],
)
def test_a_source_that_does_not_match_stops_the_command(own, tmp_path, statement):
    original = None
    server = pg.start(own / "pg")
    try:
        with psycopg.connect(server.uri_for("tlc")) as conn:
            original = conn.execute(
                "SELECT sha256, rows FROM raw.sources WHERE file = %s", (tlc.SLICE_NAME,)
            ).fetchone()
            conn.execute(statement, (tlc.SLICE_NAME,))
            changed = conn.execute(
                "SELECT sha256, rows FROM raw.sources WHERE file = %s", (tlc.SLICE_NAME,)
            ).fetchone()
        assert changed != original
    finally:
        pg.stop(server)
    out = tmp_path / "diff.json"
    try:
        done = _command(own, out)
        assert done.returncode != 0
        assert "sources" in done.stderr
        assert not out.exists()
        assert not out.with_name("diff.json.part").exists()
        _assert_stopped(own)
    finally:
        server = pg.start(own / "pg")
        try:
            with psycopg.connect(server.uri_for("tlc")) as conn:
                conn.execute(
                    "UPDATE raw.sources SET sha256 = %s, rows = %s WHERE file = %s",
                    (*original, tlc.SLICE_NAME),
                )
        finally:
            pg.stop(server)


# ---- the text form ------------------------------------------------------------------------------


def test_the_text_of_a_timestamp_does_not_depend_on_the_session_time_zone(pg_slice):
    plain = migrate._pg_value("pickup_datetime", "timestamp without time zone")
    fixed = "to_char(pickup_datetime AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')"
    texts: dict = {}
    with psycopg.connect(pg_slice.uri_for("tlc")) as conn:
        for name, expression in (("plain", plain), ("fixed", fixed)):
            for zone in migrate.TIME_ZONES:
                conn.execute("SELECT set_config('TimeZone', %s, false)", (zone,))
                rows = conn.execute(f"SELECT {expression} FROM raw.trips ORDER BY ctid").fetchall()
                texts[name, zone] = rows
    assert len(texts["plain", "UTC"]) == pq.read_table(FIXTURES / tlc.SLICE_NAME).num_rows
    assert texts["plain", "UTC"] == texts["plain", "America/New_York"]
    assert texts["fixed", "UTC"] != texts["fixed", "America/New_York"]


def test_same_is_false_when_the_text_depends_on_the_zone(pg_slice, moved, monkeypatch):
    plain = migrate._pg_value

    def in_the_session_zone(name, kind):
        if name != "pickup_datetime":
            return plain(name, kind)
        return "to_char(pickup_datetime AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')"

    monkeypatch.setattr(migrate, "_pg_value", in_the_session_zone)
    result = migrate.diff(pg_slice, moved, "migration")
    assert result["time_zones"] == {"checked": ["UTC", "America/New_York"], "same": False}
    assert result["differences"] == []  # checksum_pg is the UTC one, which still agrees


def test_a_double_has_one_text_in_both_engines_and_another_for_the_next_one(pg_slice):
    values: set[float] = set()
    with psycopg.connect(pg_slice.uri_for("tlc")) as conn:
        names = [
            n
            for (n,) in conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'raw' "
                "AND table_name = 'trips' AND data_type = 'double precision'"
            ).fetchall()
        ]
        assert names
        for name in names:
            values |= {
                v
                for (v,) in conn.execute(f'SELECT DISTINCT "{name}" FROM raw.trips').fetchall()
                if v is not None
            }
        assert len(values) > 50
        ordered = sorted(values)
        following = [math.nextafter(v, math.inf) for v in ordered]
        in_pg = migrate._pg_value("v", "double precision")
        in_duckdb = migrate._duckdb_value("v", "double precision")

        def pg_texts(numbers):
            return [
                t
                for (t,) in conn.execute(
                    f"SELECT {in_pg} FROM unnest(%s::float8[]) WITH ORDINALITY AS u(v, n) "
                    "ORDER BY n",
                    (numbers,),
                ).fetchall()
            ]

        local = duckdb.connect()

        def duckdb_texts(numbers):
            return [
                t
                for (t,) in local.execute(
                    f"SELECT {in_duckdb} FROM (SELECT unnest(?::DOUBLE[]) AS v, "
                    "generate_subscripts(?::DOUBLE[], 1) AS n) ORDER BY n",
                    [numbers, numbers],
                ).fetchall()
            ]

        assert pg_texts(ordered) == duckdb_texts(ordered)
        assert pg_texts(following) == duckdb_texts(following)
        assert all(a != b for a, b in zip(pg_texts(ordered), pg_texts(following), strict=True))
        assert len(set(pg_texts(ordered))) == len(ordered)


# ---- the committed results and the document ----------------------------------------------------


def _row_diff_section() -> str:
    text = (dbt.ROOT / "docs" / "migration.md").read_text()
    [section] = re.findall(r"^## Row diff\n(.*?)(?=^## |\Z)", text, re.S | re.M)
    return section


def test_the_committed_results_are_the_full_month_and_agree_with_themselves():
    data = json.loads(COMMITTED.read_text())
    quality = json.loads((dbt.ROOT / "results" / "quality" / "quality.json").read_text())
    manifest = {
        entry["file"]: entry["source_sha256"]
        for entry in json.loads((FIXTURES / tlc.MANIFEST_NAME).read_text())["files"]
    }
    assert set(data) == KEYS
    trips, zones = data["tables"]["trips"], data["tables"]["zones"]
    assert trips["rows_pg"] == quality["rows_raw"]
    assert trips["rows_duckdb"] == quality["rows_raw"]
    assert data["sources"]["trips"]["sha256"] == manifest["fhvhv_2026-07_slice.parquet"]
    assert data["sources"]["zones"]["sha256"] == manifest["taxi_zone_lookup.csv"]
    assert data["split"] == {
        "rows_clean": quality["rows_clean"],
        "rows_quarantined": quality["rows_quarantined"],
    }
    assert zones["rows_pg"] == 265
    assert data["time_zones"]["same"] is True
    assert data["differences"] == []
    assert set(data["agent_table"]) == AGENT_KEYS
    assert data["agent_table"]["relation"] == "tlc.trips"
    assert data["agent_table"]["rows"] == quality["rows_clean"] > 0
    assert data["agent_table"]["only_in_agent_table"] == 0
    assert data["agent_table"]["only_in_copy"] == 0
    days = [p["key"] for p in trips["partitions"]]
    assert days == [f"2026-07-{d:02d}" for d in range(1, 32)]
    for name, table in data["tables"].items():
        assert sum(p["rows_pg"] for p in table["partitions"]) == table["rows_pg"], name
        assert sum(p["rows_duckdb"] for p in table["partitions"]) == table["rows_duckdb"], name
        for partition in table["partitions"]:
            assert partition["rows_pg"] == partition["rows_duckdb"]
            assert partition["checksum_pg"] == partition["checksum_duckdb"]


def test_the_document_opening_says_which_table_is_which():
    text = (dbt.ROOT / "docs" / "migration.md").read_text()
    opening = text.split("\n## ")[0]
    assert "tlc.trips" in opening
    assert "audit.trips_flagged" in opening
    assert "copy the agent reads" not in opening


def test_the_document_gives_the_command_the_types_and_the_totals():
    data = json.loads(COMMITTED.read_text())
    section = _row_diff_section()
    assert COMMAND in section.replace("\\\n", "")
    assert f"```sh\n{COMMAND}\n```" in section
    table_lines = [
        f"| {name} | {c['name']} | {c['pg_type']} | {c['duckdb_type']} |"
        for name, table in data["tables"].items()
        for c in table["columns"]
    ]
    assert len(table_lines) > 4
    block = "\n".join(
        ["| Table | Column | PostgreSQL | DuckDB |", "|---|---|---|---|", *table_lines]
    )
    assert block + "\n" in section
    tables = data["tables"]
    partitions = sum(len(t["partitions"]) for t in tables.values())
    totals = [
        "- Rows in PostgreSQL: " + ", ".join(f"{n} {t['rows_pg']}" for n, t in tables.items()),
        "- Rows in DuckDB: " + ", ".join(f"{n} {t['rows_duckdb']}" for n, t in tables.items()),
        f"- Partitions compared: {partitions}",
        f"- Partitions that differ: {len(data['differences'])}",
        f"- Rows of tlc.trips, the table the agent reads: {data['agent_table']['rows']}; "
        f"only there {data['agent_table']['only_in_agent_table']}, "
        f"only in the checked copy {data['agent_table']['only_in_copy']}",
    ]
    for line in totals:
        assert line + "\n" in section, line
    assert "17 significant digits" in section


# ---- the agent's questions in both engines -----------------------------------------------------

ANSWERS = dbt.ROOT / "results" / "migration" / "answers.json"
ANSWERS_COMMAND = (
    ".venv/bin/python -m sano.migrate answers --pg data/pg --duckdb data/warehouse.duckdb "
    "--out results/migration/answers.json"
)
ANSWERS_KEYS = {
    "measured_at",
    "time_zones",
    "questions",
    "questions_equal",
    "questions_within_tolerance",
    "questions_unexplained",
}
QUESTION_KEYS = {
    "id",
    "sql_pg",
    "sql_duckdb",
    "pg",
    "duckdb",
    "pg_type",
    "duckdb_type",
    "equal",
    "difference_pct",
    "tolerance_pct",
    "within_tolerance",
    "kind",
}


def _answerable_ids() -> list[str]:
    asked = yaml.safe_load(quality.QUESTIONS.read_text())
    return [q["id"] for q in asked if q["expected"] != "refuse"]


def _kind(pg_value, duckdb_value, pg_type, duckdb_type):
    return migrate.classify(pg_value, duckdb_value, pg_type, duckdb_type, 1.0)["kind"]


def test_two_floats_a_hair_apart_are_rounding():
    assert _kind(100.0, 100.0 * (1 + 1e-14), "double precision", "DOUBLE") == "rounding"


def test_the_rounding_bound_is_1e_minus_9_percent():
    just_inside = 100.0 * (1 + 5e-12)  # about 5e-10 percent apart
    just_outside = 100.0 * (1 + 2e-11)  # about 2e-9 percent apart
    inside = migrate.classify(100.0, just_inside, "double precision", "DOUBLE", 1.0)
    outside = migrate.classify(100.0, just_outside, "double precision", "DOUBLE", 1.0)
    assert 1e-10 < inside["difference_pct"] < 1e-9 < outside["difference_pct"] < 1e-8
    assert inside["kind"] == "rounding"
    assert outside["kind"] == "unexplained"


def test_a_numeric_and_a_double_one_percent_apart_are_a_type_difference():
    assert _kind(100.0, 101.0, "numeric", "DOUBLE") == "type"


def test_two_floats_one_percent_apart_are_unexplained():
    assert _kind(100.0, 101.0, "double precision", "DOUBLE") == "unexplained"


def test_equal_values_have_no_kind():
    found = migrate.classify(5, 5, "bigint", "BIGINT", 1.0)
    assert found["kind"] is None
    assert found["equal"] is True
    assert found["within_tolerance"] is True


def test_the_questions_run_on_each_engines_own_tables(pg_slice, moved):
    result = migrate.answers(pg_slice, moved, "migration")
    ids = _answerable_ids()
    assert len(ids) == 12
    assert set(result) == ANSWERS_KEYS
    assert [q["id"] for q in result["questions"]] == ids
    assert all(set(q) == QUESTION_KEYS for q in result["questions"])
    assert result["questions_unexplained"] == 0
    assert all(q["within_tolerance"] for q in result["questions"])
    assert result["time_zones"] == {"checked": ["UTC", "America/New_York"], "same": True}
    by_id = {q["id"]: q for q in result["questions"]}
    minutes = by_id["uber_avg_trip_minutes"]
    assert minutes["pg_type"] == "numeric"
    assert minutes["duckdb_type"] in ("DOUBLE", "FLOAT")
    if not minutes["equal"]:
        assert minutes["kind"] == "type"
    for q in result["questions"]:
        assert "raw.trips" in q["sql_pg"]
        assert "tlc.trips" not in q["sql_pg"]
        assert "audit.trips_flagged" in q["sql_duckdb"]
        assert "pg." not in q["sql_duckdb"]
    assert by_id["uber_trips"]["pg"] > 0


def test_a_failing_question_raises_naming_it(pg_slice, moved, tmp_path, monkeypatch):
    broken = {"id": "broken_one", "sql": "SELECT nothing FROM tlc.trips", "expected": 1}
    path = tmp_path / "questions.yaml"
    path.write_text(yaml.safe_dump([{**broken, "tolerance_pct": 1.0}]))
    monkeypatch.setattr(migrate, "QUESTIONS", path)
    with pytest.raises(migrate.DiffError, match="broken_one"):
        migrate.answers(pg_slice, moved, "migration")


@pytest.fixture(scope="module")
def own_moved(tmp_path_factory):
    """A cluster of its own, HV0005's rows 14 days later, a DuckDB file built on it; stopped."""
    base = tmp_path_factory.mktemp("own_moved")
    with loaded_server(base / "pg") as server:
        with psycopg.connect(server.uri_for("tlc")) as conn:
            conn.execute(
                "UPDATE raw.trips SET pickup_datetime = pickup_datetime + %s, "
                "dropoff_datetime = dropoff_datetime + %s WHERE hvfhs_license_num = 'HV0005'",
                (timedelta(days=DAYS_LATER), timedelta(days=DAYS_LATER)),
            )
        _build(base / "warehouse.duckdb", server)
    return base


def test_a_row_missing_in_duckdb_is_unexplained_and_the_command_fails(own_moved, tmp_path):
    copy = tmp_path / "copy.duckdb"
    shutil.copy(own_moved / "warehouse.duckdb", copy)
    with duckdb.connect(str(copy)) as con:
        found = con.execute(
            "SELECT row_id FROM audit.trips_flagged f JOIN tlc.zones z "
            "ON f.pu_location_id = z.location_id WHERE f.hvfhs_license_num = 'HV0003' "
            "AND z.borough = 'Manhattan' ORDER BY f.tips DESC LIMIT 1"
        ).fetchall()
        assert len(found) == 1
        con.execute("DELETE FROM audit.trips_flagged WHERE row_id = ?", [found[0][0]])
    out = tmp_path / "answers.json"
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "sano.migrate",
            "answers",
            "--pg",
            own_moved / "pg",
            "--duckdb",
            copy,
            "--out",
            out,
        ],
        cwd=dbt.ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert done.returncode != 0, done.stderr
    result = json.loads(out.read_text())
    by_id = {q["id"]: q for q in result["questions"]}
    assert by_id["uber_tips_manhattan"]["kind"] == "unexplained"
    unexplained = [q["id"] for q in result["questions"] if q["kind"] == "unexplained"]
    assert result["questions_unexplained"] == len(unexplained) >= 1
    assert not [i for i in unexplained if i.startswith("lyft_")]
    _assert_stopped(own_moved)


def test_the_committed_answers_agree_with_the_quality_results():
    data = json.loads(ANSWERS.read_text())
    results = json.loads((dbt.ROOT / "results" / "quality" / "quality.json").read_text())
    assert set(data) == ANSWERS_KEYS
    assert len(data["questions"]) == 12
    assert data["questions_unexplained"] == 0
    assert all(q["within_tolerance"] for q in data["questions"])
    assert data["time_zones"]["same"] is True
    raw = {q["id"]: q for q in results["questions"]}
    for q in data["questions"]:
        expected = raw[q["id"]]
        assert q["tolerance_pct"] == expected["tolerance_pct"]
        assert not quality.change(expected["raw"], q["duckdb"], q["tolerance_pct"])[1], q["id"]
    assert data["questions_equal"] == sum(q["equal"] for q in data["questions"])


def _same_answers_section() -> str:
    text = (dbt.ROOT / "docs" / "migration.md").read_text()
    [section] = re.findall(r"^## Same answers\n(.*?)(?=^## |\Z)", text, re.S | re.M)
    return section


def test_the_document_table_is_the_committed_answers():
    data = json.loads(ANSWERS.read_text())
    section = _same_answers_section()
    assert f"```sh\n{ANSWERS_COMMAND}\n```" in section
    rows = {}
    for line in section.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if line.startswith("|") and len(cells) == 6:
            rows[cells[0]] = cells[1:]
    assert len(data["questions"]) == 12
    for q in data["questions"]:
        assert q["id"] in rows, q["id"]
        pct = "" if q["difference_pct"] is None else f"{q['difference_pct']:.3g}"
        assert rows[q["id"]] == [
            repr(q["pg"]),
            repr(q["duckdb"]),
            "yes" if q["equal"] else "no",
            pct,
            q["kind"] or "",
        ], q["id"]
    assert "`type`" in section and "`rounding`" in section
    assert "numeric" in section and "order" in section


# ---- what the questions read and take, before and after ----------------------------------------

COST = dbt.ROOT / "results" / "migration" / "cost.json"
COST_COMMAND = (
    ".venv/bin/python -m sano.migrate cost --pg data/pg --duckdb data/warehouse.duckdb "
    "--out results/migration/cost.json"
)
COST_KEYS = {
    "measured_at",
    "duckdb_version",
    "pg_version",
    "explain_parallel",
    "questions",
    "totals",
}
PG_COST_KEYS = {"value", "time_ms", "times_ms", "rows_scanned", "blocks_touched", "bytes_touched"}
PG_MEASURES = ("time_ms", "rows_scanned", "blocks_touched", "bytes_touched")
DUCKDB_MEASURES = (
    "time_ms",
    "bytes_read",
    "duckdb_bytes_read",
    "row_groups_scanned",
    "row_groups_total",
    "rows_scanned",
)


def test_a_float_moved_1e_minus_12_is_accepted_1e_minus_6_and_a_count_by_one_refused():
    assert migrate.same_value(123456.789, 123456.789 * (1 + 1e-12))
    assert not migrate.same_value(123456.789, 123456.789 * (1 + 1e-6))
    assert migrate.same_value(15215374, 15215374)
    assert not migrate.same_value(15215374, 15215375)


def test_a_question_beyond_the_tolerance_is_named_by_disagreements():
    measured = {
        "questions": [
            {"id": "a", "pg": {"value": 10}, "duckdb": {"value": 10}},
            {"id": "b", "pg": {"value": 2.0}, "duckdb": {"value": 2.0}},
        ]
    }
    committed = {
        "questions": [
            {"id": "a", "pg": 11, "duckdb": 10},
            {"id": "b", "pg": 2.0, "duckdb": 2.0 * (1 + 1e-6)},
        ]
    }
    assert migrate.disagreements(measured, committed) == ["a", "b"]
    committed["questions"][0]["pg"] = 10
    committed["questions"][1]["duckdb"] = 2.0 * (1 + 1e-12)
    assert migrate.disagreements(measured, committed) == []


def _assert_cost_shape(result: dict, ids: list[str]) -> None:
    assert set(result) == COST_KEYS
    assert result["explain_parallel"] is False
    assert [q["id"] for q in result["questions"]] == ids
    for q in result["questions"]:
        assert set(q) == {"id", "pg", "duckdb"}
        assert set(q["pg"]) == PG_COST_KEYS
        assert len(q["pg"]["times_ms"]) == len(q["duckdb"]["times_ms"]) == cost.TIMED_RUNS
    for side, measures in (("pg", PG_MEASURES), ("duckdb", DUCKDB_MEASURES)):
        for measure in measures:
            total = sum(q[side][measure] for q in result["questions"])
            assert result["totals"][side][measure] == pytest.approx(total), (side, measure)


def test_the_cost_of_the_questions_on_the_slice(pg_slice, moved):
    answered = migrate.answers(pg_slice, moved, "migration")
    result = migrate.cost(pg_slice, moved, "migration")
    ids = _answerable_ids()
    assert len(ids) == 12
    _assert_cost_shape(result, ids)
    assert migrate.disagreements(result, answered) == []
    with psycopg.connect(pg_slice.uri_for("migration")) as conn:
        [rows] = conn.execute("SELECT count(*) FROM raw.trips").fetchone()
        [block] = conn.execute("SELECT current_setting('block_size')::int").fetchone()
    assert rows > 0
    by_id = {q["id"]: q for q in result["questions"]}
    for name in ("uber_trips", "lyft_trips"):
        # The filter keeps a part of the rows; the scan looked at all of them.
        assert by_id[name]["pg"]["value"] < rows
        assert by_id[name]["pg"]["rows_scanned"] == rows, name
    for q in result["questions"]:
        assert q["pg"]["blocks_touched"] > 0
        assert q["pg"]["bytes_touched"] == q["pg"]["blocks_touched"] * block > 0
        assert q["duckdb"]["rows_scanned"] > 0, q["id"]


def test_the_cost_opens_no_duckdb_connection_while_cold_runs(pg_slice, moved, monkeypatch):
    checked = []
    real = cost.cold

    def watching(path, sql):
        # DuckDB refuses a read-write open of a file that this process holds open read-only.
        duckdb.connect(str(path)).close()
        checked.append(sql)
        return real(path, sql)

    monkeypatch.setattr(cost, "cold", watching)
    migrate.cost(pg_slice, moved, "migration")
    assert len(checked) == 12


def test_a_failing_question_in_the_cost_raises_naming_it(pg_slice, moved, tmp_path, monkeypatch):
    broken = {"id": "broken_one", "sql": "SELECT nothing FROM tlc.trips", "expected": 1}
    path = tmp_path / "questions.yaml"
    path.write_text(yaml.safe_dump([{**broken, "tolerance_pct": 1.0}]))
    monkeypatch.setattr(migrate, "QUESTIONS", path)
    with pytest.raises(migrate.DiffError, match="broken_one"):
        migrate.cost(pg_slice, moved, "migration")


@pytest.mark.parametrize("step", ["cold", "_warm"])
@pytest.mark.parametrize(
    "error",
    [
        cost.CostError("no /proc/self/io"),
        duckdb.Error("broken"),
        OSError("no space"),
        KeyError("io"),
        ValueError("not JSON"),
    ],
    ids=lambda e: type(e).__name__,
)
def test_any_failure_in_duckdb_stops_the_command_naming_the_question(
    own, answered, tmp_path, monkeypatch, capsys, step, error
):
    question = yaml.safe_load(quality.QUESTIONS.read_text())[0]
    assert question["id"] == "uber_trips"
    path = tmp_path / "questions.yaml"
    path.write_text(yaml.safe_dump([question]))
    monkeypatch.setattr(migrate, "QUESTIONS", path)

    def failing(path, sql):
        raise error

    monkeypatch.setattr(cost, step, failing)
    out = tmp_path / "cost.json"
    arguments = ["cost", "--pg", str(own / "pg"), "--duckdb", str(own / "warehouse.duckdb")]
    assert migrate.main([*arguments, "--out", str(out), "--answers", str(answered)]) == 1
    assert "question uber_trips failed in DuckDB" in capsys.readouterr().err
    assert not out.exists()
    _assert_stopped(own)


def test_an_answers_file_that_is_not_json_is_refused_naming_it(own, tmp_path, capsys):
    broken, out = tmp_path / "answers.json", tmp_path / "cost.json"
    broken.write_text("{")
    arguments = ["cost", "--pg", str(own / "pg"), "--duckdb", str(own / "warehouse.duckdb")]
    assert migrate.main([*arguments, "--out", str(out), "--answers", str(broken)]) == 1
    assert str(broken) in capsys.readouterr().err
    assert not out.exists()


def test_a_scan_the_rule_does_not_count_raises_quoting_the_plan():
    plan = {"Node Type": "Index Scan", "Relation Name": "trips", "Actual Rows": 1}
    with pytest.raises(migrate.DiffError, match="Index Scan"):
        migrate._pg_rows_scanned(plan, "q")


def test_rows_scanned_adds_the_filtered_rows_and_multiplies_by_the_loops():
    scan = {
        "Node Type": "Seq Scan",
        "Relation Name": "trips",
        "Actual Rows": 10,
        "Rows Removed by Filter": 5,
        "Actual Loops": 2,
    }
    zones = {
        "Node Type": "Seq Scan",
        "Relation Name": "zones",
        "Actual Rows": 99,
        "Actual Loops": 1,
    }
    plan = {"Node Type": "Nested Loop", "Plans": [scan, zones]}
    assert migrate._pg_rows_scanned(plan, "q") == 30


@pytest.fixture(scope="module")
def answered(own, tmp_path_factory):
    """The slice's `answers` file, written by the command on the module's own cluster."""
    path = tmp_path_factory.mktemp("answered") / "answers.json"
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "sano.migrate",
            "answers",
            "--pg",
            own / "pg",
            "--duckdb",
            own / "warehouse.duckdb",
            "--out",
            path,
        ],
        cwd=dbt.ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert done.returncode == 0, done.stderr
    return path


def _cost_command(base, out, answers) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "sano.migrate",
            "cost",
            "--pg",
            base / "pg",
            "--duckdb",
            base / "warehouse.duckdb",
            "--out",
            out,
            "--answers",
            answers,
        ],
        cwd=dbt.ROOT,
        capture_output=True,
        text=True,
        timeout=900,
    )


def test_the_cost_command_writes_the_file_and_stops_postgresql(own, answered, tmp_path):
    out = tmp_path / "out" / "cost.json"
    done = _cost_command(own, out, answered)
    assert done.returncode == 0, done.stderr
    result = json.loads(out.read_text())
    _assert_cost_shape(result, _answerable_ids())
    committed = {q["id"]: q for q in json.loads(answered.read_text())["questions"]}
    for q in result["questions"]:
        assert migrate.same_value(q["pg"]["value"], committed[q["id"]]["pg"]), q["id"]
        assert migrate.same_value(q["duckdb"]["value"], committed[q["id"]]["duckdb"]), q["id"]
    _assert_stopped(own)


def test_an_answer_changed_by_one_stops_the_cost_command_naming_it(own, answered, tmp_path):
    data = json.loads(answered.read_text())
    [uber] = [q for q in data["questions"] if q["id"] == "uber_trips"]
    uber["pg"] += 1
    changed = tmp_path / "answers.json"
    changed.write_text(json.dumps(data))
    out = tmp_path / "cost.json"
    done = _cost_command(own, out, changed)
    assert done.returncode != 0
    assert "uber_trips" in done.stderr
    assert not out.exists()
    _assert_stopped(own)


def test_a_missing_answers_file_stops_the_cost_command_naming_it(own, tmp_path):
    absent = tmp_path / "absent.json"
    out = tmp_path / "cost.json"
    done = _cost_command(own, out, absent)
    assert done.returncode != 0
    assert str(absent) in done.stderr
    assert not out.exists()


def test_the_committed_cost_is_the_full_month_and_agrees_with_the_answers():
    data = json.loads(COST.read_text())
    answers = json.loads(ANSWERS.read_text())
    _assert_cost_shape(data, [q["id"] for q in answers["questions"]])
    assert len(data["questions"]) == 12
    for q, a in zip(data["questions"], answers["questions"], strict=True):
        assert migrate.same_value(q["pg"]["value"], a["pg"]), q["id"]
        assert migrate.same_value(q["duckdb"]["value"], a["duckdb"]), q["id"]
    assert data["questions"][0]["pg"]["rows_scanned"] == 20921249


def _cost_section() -> str:
    text = (dbt.ROOT / "docs" / "migration.md").read_text()
    [section] = re.findall(r"^## Cost of the change\n(.*?)(?=^## |\Z)", text, re.S | re.M)
    return section


def test_the_document_table_is_the_committed_cost():
    data = json.loads(COST.read_text())
    section = _cost_section()
    assert f"```sh\n{COST_COMMAND}\n```" in section
    rows = {}
    for line in section.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if line.startswith("|") and len(cells) == 7:
            rows[cells[0]] = cells[1:]

    def shown(pg_side, duckdb_side):
        return [
            f"{pg_side['time_ms']:.1f}",
            str(pg_side["rows_scanned"]),
            str(pg_side["bytes_touched"]),
            f"{duckdb_side['time_ms']:.1f}",
            str(duckdb_side["rows_scanned"]),
            str(duckdb_side["bytes_read"]),
        ]

    assert len(data["questions"]) == 12
    for q in data["questions"]:
        assert rows[q["id"]] == shown(q["pg"], q["duckdb"]), q["id"]
    assert rows["total"] == shown(data["totals"]["pg"], data["totals"]["duckdb"])
    for words in ("`bytes_touched`", "not the same measure", "estimate.json"):
        assert words in section, words


NO_DOLLAR_SENTENCE = re.compile(r"There is no dollar figure.*?\.(?=\s)", re.S)


def test_no_dollar_figure_is_in_the_document_or_the_results():
    section = _cost_section()
    [sentence] = NO_DOLLAR_SENTENCE.findall(section)
    assert "estimate.json" in sentence
    # The sentence may say the word, but holds no figure either.
    assert "$" not in sentence and "usd" not in sentence.lower()
    assert not re.search(r"\d", sentence)
    paths = [
        dbt.ROOT / "docs" / "migration.md",
        *sorted((dbt.ROOT / "results" / "migration").iterdir()),
    ]
    assert len(paths) >= 4  # the document, diff.json, answers.json and cost.json
    for path in paths:
        text = path.read_text().replace(sentence, "")
        for word in ("$", "usd", "dollar"):
            assert word not in text.lower(), (path.name, word)
