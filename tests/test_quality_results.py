"""The measurement of sano.quality: the committed results, a run on the slice, the document."""

import copy
import json
import math
import re
import shutil
import socket
import subprocess
import sys
from datetime import date
from decimal import Decimal

import psycopg
import pytest
import yaml
from conftest import FIXTURES

from sano import dbt, pg, quality, tlc

COMMITTED = dbt.ROOT / "results" / "quality" / "quality.json"
SUSPECT = ("negative_amount", "non_positive_miles")
REASONS = (
    "non_positive_time",
    "pickup_outside_month",
    "dropoff_before_pickup",
    "unknown_zone",
    "duplicate_row",
    "missing_required",
)
KEYS = {
    "measured_at",
    "source",
    "rows_raw",
    "rows_clean",
    "rows_quarantined",
    "rows_suspect",
    "reason_sets",
    "by_reason",
    "by_suspect",
    "dbt_tests",
    "questions",
    "questions_changed",
    "questions_strict_changed",
}
QUESTION_KEYS = {
    "id",
    "kind",
    "sql",
    "tolerance_pct",
    "expected",
    "raw",
    "clean",
    "strict",
    "change_pct",
    "changed",
    "strict_change_pct",
    "strict_changed",
}


def _asked() -> list[dict]:
    path = dbt.ROOT / "baseline" / "safe-data-agent" / "evals" / "questions.yaml"
    return [q for q in yaml.safe_load(path.read_text()) if q["expected"] != "refuse"]


def _recomputed(raw, other, tolerance) -> tuple:
    if raw is not None and raw != 0 and other is not None:
        pct = abs(other - raw) / abs(raw) * 100
        return pct, pct > tolerance
    return None, other != raw


def _check_results(data: dict, trips_sha256: str) -> None:
    """The invariants any results file holds, on the full month or on the slice."""
    assert set(data) == KEYS
    date.fromisoformat(data["measured_at"])
    source = data["source"]
    assert set(source) == {"trips", "zones"}
    for entry in source.values():
        assert set(entry) == {"file", "sha256", "rows"}
    assert source["trips"]["sha256"] == trips_sha256
    assert source["zones"]["rows"] == 265
    assert data["rows_raw"] == data["rows_clean"] + data["rows_quarantined"]
    assert data["rows_raw"] == source["trips"]["rows"]
    assert data["rows_suspect"] <= data["rows_clean"]

    sets = data["reason_sets"]
    for name in sets:
        parts = name.split("+")
        assert parts == sorted(set(parts)) and set(parts) <= set(REASONS), name
    assert sum(sets.values()) == data["rows_quarantined"]
    assert set(data["by_reason"]) == set(REASONS)
    assert set(data["by_suspect"]) == set(SUSPECT)
    for reason, rows in data["by_reason"].items():
        assert rows == sum(n for name, n in sets.items() if reason in name.split("+")), reason
    assert set(data["dbt_tests"]) == {*tlc.CLASSES, "month_complete", "month_fresh"}
    for name, rows in {**data["by_reason"], **data["by_suspect"]}.items():
        assert data["dbt_tests"][name] == rows, name

    questions, asked = data["questions"], _asked()
    assert len(questions) == 12
    assert [q["id"] for q in questions] == [q["id"] for q in asked]
    for question, original in zip(questions, asked, strict=True):
        name = question["id"]
        assert set(question) == QUESTION_KEYS, name
        for key in ("kind", "sql", "tolerance_pct", "expected"):
            assert question[key] == original[key], (name, key)
        for value, pct_key, changed_key in (
            ("clean", "change_pct", "changed"),
            ("strict", "strict_change_pct", "strict_changed"),
        ):
            pct, changed = _recomputed(question["raw"], question[value], question["tolerance_pct"])
            if pct is None:
                assert question[pct_key] is None, (name, pct_key)
            else:
                assert math.isclose(question[pct_key], pct, rel_tol=1e-9, abs_tol=1e-12), (
                    name,
                    pct_key,
                )
            assert question[changed_key] is changed, (name, changed_key)
    assert data["questions_changed"] == sum(q["changed"] is True for q in questions)
    assert data["questions_strict_changed"] == sum(q["strict_changed"] is True for q in questions)


def _check_committed(data: dict) -> None:
    manifest = json.loads((FIXTURES / tlc.MANIFEST_NAME).read_text())
    [full] = [f["source_sha256"] for f in manifest["files"] if f["file"] == tlc.SLICE_NAME]
    _check_results(data, full)
    for question in data["questions"]:
        expected = question["expected"]
        off = abs(question["raw"] - expected) / abs(expected) * 100
        assert off <= question["tolerance_pct"], question["id"]


def test_the_committed_results_hold_together():
    _check_committed(json.loads(COMMITTED.read_text()))


def _paths(data: dict) -> list[tuple]:
    """The path of every number and flag that criterion 4 ties to another one."""
    paths = [("rows_raw",), ("rows_clean",), ("rows_quarantined",)]
    paths += [("source", "trips", "rows"), ("source", "zones", "rows")]
    for key in ("reason_sets", "by_reason", "by_suspect"):
        paths += [(key, name) for name in data[key]]
    paths += [("dbt_tests", name) for name in tlc.CLASSES]
    for i in range(len(data["questions"])):
        for key in ("raw", "change_pct", "changed", "strict_change_pct", "strict_changed"):
            paths.append(("questions", i, key))
    return [*paths, ("questions_changed",), ("questions_strict_changed",)]


def test_editing_any_number_of_the_committed_results_alone_fails():
    data = json.loads(COMMITTED.read_text())
    paths = _paths(data)
    assert len(paths) > 80
    for path in [*paths, ("rows_suspect",)]:
        edited = copy.deepcopy(data)
        holder = edited
        for key in path[:-1]:
            holder = holder[key]
        value = holder[path[-1]]
        if path == ("rows_suspect",):
            holder[path[-1]] = edited["rows_clean"] + 1
        elif isinstance(value, bool):
            holder[path[-1]] = not value
        else:
            holder[path[-1]] = 1.0 if value is None else value * 2 + 1
        with pytest.raises(AssertionError):
            _check_committed(edited)


@pytest.mark.parametrize(
    ("raw", "other", "expected"),
    [
        (200, 190, (5.0, True)),
        (200, 198, (1.0, False)),
        (-200, -190, (5.0, True)),
        (0, 0, (None, False)),
        (0, 1, (None, True)),
        (None, None, (None, False)),
        (None, 3, (None, True)),
        (3, None, (None, True)),
    ],
)
def test_a_change_counts_only_beyond_the_tolerance(raw, other, expected):
    assert quality.change(raw, other, 1.0) == expected


def _command(tmp_path, out, trips=FIXTURES / tlc.SLICE_NAME) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "sano.quality",
            "--trips",
            trips,
            "--zones",
            FIXTURES / tlc.ZONES_NAME,
            "--manifest",
            FIXTURES / tlc.MANIFEST_NAME,
            "--pg",
            tmp_path / "pg",
            "--duckdb",
            tmp_path / "warehouse.duckdb",
            "--out",
            out,
        ],
        cwd=dbt.ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )


def _assert_stopped(tmp_path) -> None:
    """The last port the cluster listened on refuses connections."""
    log = (tmp_path / "pg" / "server.log").read_text()
    port = int(re.findall(r'listening on IPv4 address "127\.0\.0\.1", port (\d+)', log)[-1])
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", port), timeout=5).close()


def _own_answers(tmp_path) -> dict:
    """Each question's three answers, run by this test on the run's own warehouse."""
    answers = {}
    server = pg.start(tmp_path / "pg")
    try:
        with dbt.connect(tmp_path / "warehouse.duckdb", server.uri_for("tlc")) as con:
            for question in _asked():
                sql = question["sql"]
                variants = (
                    sql.replace("tlc.trips", "staging.stg_trips").replace(
                        "tlc.zones", "staging.stg_zones"
                    ),
                    sql,
                    sql.replace("tlc.trips", "audit.trips_strict"),
                )
                values = [con.execute(variant).fetchone()[0] for variant in variants]
                answers[question["id"]] = [
                    float(v) if isinstance(v, Decimal) else v for v in values
                ]
    finally:
        pg.stop(server)
    return answers


def _trips_table(tmp_path, statement: str | None = None) -> int:
    """The oid of raw.trips, which a load replaces; `statement` runs first."""
    server = pg.start(tmp_path / "pg")
    try:
        with psycopg.connect(server.uri_for("tlc")) as conn:
            if statement:
                conn.execute(statement)
            return conn.execute("SELECT 'raw.trips'::regclass::oid").fetchone()[0]
    finally:
        pg.stop(server)


def test_the_command_measures_the_slice_and_stops_postgresql(tmp_path):
    out = tmp_path / "quality.json"
    done = _command(tmp_path, out)
    assert done.returncode == 0, done.stderr
    _assert_stopped(tmp_path)
    data = json.loads(out.read_text())
    manifest = json.loads((FIXTURES / tlc.MANIFEST_NAME).read_text())
    _check_results(data, manifest["files"][0]["sha256"])
    assert data["rows_quarantined"] > 0 and data["rows_suspect"] > 0

    answers = _own_answers(tmp_path)
    assert len(answers) == 12
    # The three variants differ on the slice, so a variant run on the wrong table shows.
    assert any(raw != clean for raw, clean, _ in answers.values())
    assert any(clean != strict for _, clean, strict in answers.values())
    for question in data["questions"]:
        got = [question["raw"], question["clean"], question["strict"]]
        for value, own in zip(got, answers[question["id"]], strict=True):
            # A sum over no row is null (the slice has no pickup on 15 July).
            if own is None:
                assert value is None, question["id"]
            else:
                assert value == pytest.approx(own, rel=1e-9), question["id"]

    # A loaded cluster is reused; one that records another SHA-256 is loaded again.
    loaded = _trips_table(tmp_path)
    again = _command(tmp_path, out)
    assert again.returncode == 0, again.stderr
    assert _trips_table(tmp_path) == loaded
    _trips_table(tmp_path, "UPDATE raw.sources SET sha256 = 'other'")
    reloaded = _command(tmp_path, out)
    assert reloaded.returncode == 0, reloaded.stderr
    assert _trips_table(tmp_path) != loaded

    # One changed byte: refused before PostgreSQL starts, even though it is already loaded.
    changed = tmp_path / "changed" / tlc.SLICE_NAME
    changed.parent.mkdir()
    shutil.copy(FIXTURES / tlc.SLICE_NAME, changed)
    content = bytearray(changed.read_bytes())
    content[len(content) // 2] ^= 1
    changed.write_bytes(content)
    log = (tmp_path / "pg" / "server.log").read_text()
    refused_out = tmp_path / "refused.json"
    refused = _command(tmp_path, refused_out, trips=changed)
    assert refused.returncode != 0
    assert tlc.SLICE_NAME in refused.stderr
    assert not refused_out.exists()
    assert (tmp_path / "pg" / "server.log").read_text() == log
    _assert_stopped(tmp_path)


def test_a_failed_build_writes_nothing_and_stops_postgresql(tmp_path):
    # A folder where the DuckDB file should be: PostgreSQL loads, then dbt cannot open it.
    (tmp_path / "warehouse.duckdb").mkdir()
    out = tmp_path / "quality.json"
    done = _command(tmp_path, out)
    assert done.returncode != 0
    assert "dbt build failed" in done.stderr
    assert not out.exists()
    _assert_stopped(tmp_path)


def test_the_pipeline_document_gives_the_command():
    text = (dbt.ROOT / "docs" / "pipeline.md").read_text()
    [section] = [
        part for part in re.split(r"^## ", text, flags=re.MULTILINE) if part.startswith("Reproduce")
    ]
    command = (
        "uv run --no-sync python -m sano.quality --trips data/tlc/fhvhv_tripdata_2026-07.parquet "
        "--zones data/tlc/taxi_zone_lookup.csv --manifest tests/fixtures/SOURCES.json "
        "--pg data/pg --duckdb data/warehouse.duckdb --out results/quality/quality.json"
    )
    assert command in section.splitlines()
    before = text.split("\n## Reproduce")[0]
    for term in ("TLC files", "PostgreSQL `raw`", "dbt on DuckDB", "`staging`", "`tlc`", "`audit`"):
        assert term in before, term
    assert "## The two levels" in before
