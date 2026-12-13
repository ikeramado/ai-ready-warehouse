"""The measurement of sano.cost: a run on the slice, the committed baseline, the document."""

import json
import re
import shutil
import statistics
import subprocess
import sys
from datetime import date
from decimal import Decimal

import duckdb
import pytest
import yaml
from conftest import FIXTURES

from sano import cost, dbt, tlc

COMMITTED = dbt.ROOT / "results" / "cost" / "before.json"
SORTED = dbt.ROOT / "results" / "cost" / "sorted.json"
PARQUET = dbt.ROOT / "results" / "cost" / "parquet.json"
QUALITY = dbt.ROOT / "results" / "quality" / "quality.json"
KEYS = {
    "measured_at",
    "duckdb_version",
    "layout",
    "trips",
    "trips_rows",
    "questions",
    "totals",
}
QUESTION_KEYS = {
    "id",
    "sql",
    "value",
    "bytes_read",
    "duckdb_bytes_read",
    "row_groups_scanned",
    "row_groups_total",
    "rows_scanned",
    "files_read",
    "time_ms",
    "times_ms",
}
# The slice's pickups are all on 1 July.
PRUNED = ("uber_driver_pay_july_15", "lyft_driver_pay_july_15")
SUMMED = {
    "bytes_read",
    "duckdb_bytes_read",
    "row_groups_scanned",
    "row_groups_total",
    "rows_scanned",
    "time_ms",
}


def _asked() -> list[dict]:
    path = dbt.ROOT / "baseline" / "safe-data-agent" / "evals" / "questions.yaml"
    return [q for q in yaml.safe_load(path.read_text()) if q["expected"] != "refuse"]


def _check_shape(data: dict, trips: str, layout: str) -> None:
    assert set(data) == KEYS
    date.fromisoformat(data["measured_at"])
    assert data["duckdb_version"] == duckdb.__version__
    assert (data["trips"], data["layout"]) == (trips, layout)
    asked = _asked()
    assert len(data["questions"]) == 12
    assert [q["id"] for q in data["questions"]] == [q["id"] for q in asked]
    for question, original in zip(data["questions"], asked, strict=True):
        assert set(question) == QUESTION_KEYS, question["id"]
        assert question["sql"] == original["sql"].replace("tlc.trips", trips)
        assert len(question["times_ms"]) == 5
        assert question["time_ms"] == statistics.median(question["times_ms"])
    assert set(data["totals"]) == SUMMED
    for key in SUMMED:
        assert data["totals"][key] == pytest.approx(sum(q[key] for q in data["questions"])), key


def _run(*arguments) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", *arguments],
        cwd=dbt.ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    """The slice's warehouse, built by sano.quality, which stops PostgreSQL when it ends."""
    folder = tmp_path_factory.mktemp("cost")
    path = folder / "warehouse.duckdb"
    done = _run(
        "sano.quality",
        "--trips",
        FIXTURES / tlc.SLICE_NAME,
        "--zones",
        FIXTURES / tlc.ZONES_NAME,
        "--manifest",
        FIXTURES / tlc.MANIFEST_NAME,
        "--pg",
        folder / "pg",
        "--duckdb",
        path,
        "--out",
        folder / "quality.json",
    )
    assert done.returncode == 0, done.stderr
    return path


def _direct(path, sql: str):
    with duckdb.connect(str(path), read_only=True) as con:
        value = con.execute(sql).fetchone()[0]
    return float(value) if isinstance(value, Decimal) else value


def test_the_command_measures_each_question(warehouse, tmp_path):
    out = tmp_path / "cost.json"
    before = warehouse.read_bytes()
    done = _run("sano.cost", "--duckdb", warehouse, "--out", out)
    assert done.returncode == 0, done.stderr
    assert warehouse.read_bytes() == before
    data = json.loads(out.read_text())
    _check_shape(data, "tlc.trips", "table")
    assert data["trips_rows"] == _direct(warehouse, "SELECT count(*) FROM tlc.trips")
    assert [q["id"] for q in data["questions"] if q["row_groups_total"] == 0] == list(PRUNED)
    for question, original in zip(data["questions"], _asked(), strict=True):
        name = question["id"]
        own = _direct(warehouse, original["sql"])
        assert question["value"] == (own if own is None else pytest.approx(own, rel=1e-9)), name
        # One scan of the trips per question; the zones' rows would go over the bound or add up.
        assert original["sql"].count("tlc.trips") == 1, name
        assert question["files_read"] is None, name
        scanned = (question["row_groups_scanned"], question["row_groups_total"])
        if name in PRUNED:
            # DuckDB drops the scan: its statistics hold no pickup on 15 July.
            assert (*scanned, question["rows_scanned"]) == (0, 0, 0), name
        else:
            assert question["bytes_read"] > 0, name
            assert 0 < scanned[0] <= scanned[1], name
            assert 0 < question["rows_scanned"] <= data["trips_rows"], name


def _cold_alone(path, sql: str) -> dict:
    """sano.cost.cold in a process that has never opened the file."""
    code = "import json, sys; from sano import cost; "
    code += "print(json.dumps(cost.cold(sys.argv[1], sys.argv[2])))"
    done = subprocess.run(
        [sys.executable, "-c", code, str(path), sql],
        cwd=dbt.ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def test_each_cold_run_reads_from_a_fresh_instance(warehouse, tmp_path):
    out = tmp_path / "cost.json"
    done = _run("sano.cost", "--duckdb", warehouse, "--out", out)
    assert done.returncode == 0, done.stderr
    scanned = [q for q in json.loads(out.read_text())["questions"] if q["id"] not in PRUNED]
    assert len(scanned) == 10
    for question in scanned:
        alone = _cold_alone(warehouse, question["sql"])
        assert question["bytes_read"] >= 0.9 * alone["bytes_read"], question["id"]
    assert scanned[0]["id"] == "uber_trips"
    first = cost.cold(warehouse, scanned[0]["sql"])
    second = cost.cold(warehouse, scanned[0]["sql"])
    assert second["bytes_read"] >= 0.9 * first["bytes_read"]


def test_without_arguments_the_defaults_are_used(warehouse, tmp_path, monkeypatch):
    (tmp_path / "data").mkdir()
    shutil.copy(warehouse, tmp_path / "data" / "warehouse.duckdb")
    monkeypatch.chdir(tmp_path)
    assert cost.main([]) == 0
    data = json.loads((tmp_path / "results" / "cost" / "before.json").read_text())
    _check_shape(data, "tlc.trips", "table")


def test_a_system_without_proc_self_io_is_refused(warehouse, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(cost, "PROC_IO", tmp_path / "no-proc-io")
    out = tmp_path / "cost.json"
    assert cost.main(["--duckdb", str(warehouse), "--out", str(out)]) == 1
    assert "no-proc-io, which only Linux has" in capsys.readouterr().err
    assert not out.exists()


def test_a_parquet_layout_is_read_through_trips_and_counts_its_files(warehouse, tmp_path):
    copy = tmp_path / "warehouse.duckdb"
    shutil.copy(warehouse, copy)
    parquet = tmp_path / "trips.parquet"
    with duckdb.connect(str(copy)) as con:
        con.execute(f"COPY tlc.trips TO '{parquet}' (FORMAT parquet)")
        con.execute("CREATE SCHEMA lay")
        con.execute(f"CREATE VIEW lay.trips AS SELECT * FROM read_parquet('{parquet}')")
    out = tmp_path / "cost.json"
    done = _run(
        "sano.cost", "--duckdb", copy, "--trips", "lay.trips", "--layout", "parquet", "--out", out
    )
    assert done.returncode == 0, done.stderr
    data = json.loads(out.read_text())
    _check_shape(data, "lay.trips", "parquet")
    for question in data["questions"]:
        # The zones stay a table, and every question that joins them still reads tlc.zones.
        assert "lay.zones" not in question["sql"]
        scans = 0 if question["id"] in PRUNED else 1
        assert question["files_read"] == scans, question["id"]
        assert question["row_groups_total"] == scans, question["id"]
    assert any("tlc.zones" in q["sql"] for q in data["questions"])


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (("--trips", "tlc.nope"), "tlc.nope"),
        (("--layout", "csv"), "--layout"),
        # A relation without the questions' columns: the first question fails.
        (("--trips", "tlc.zones"), "uber_trips"),
    ],
)
def test_a_refused_or_failed_run_writes_no_file(warehouse, tmp_path, arguments, message):
    out = tmp_path / "cost.json"
    done = _run("sano.cost", "--duckdb", warehouse, "--out", out, *arguments)
    assert done.returncode != 0
    assert message in done.stderr
    assert not out.exists()


def _file(**values) -> dict:
    return {"questions": [{"id": name, "value": value} for name, value in values.items()]}


@pytest.mark.parametrize(
    ("a", "b", "expected"),
    [
        (_file(n=7, x=2.5, z=None), _file(n=7, x=2.5, z=None), []),
        # Off by one in 10^10 is inside 1e-9 relative: only the integer rule catches it.
        (_file(n=10**10), _file(n=10**10 + 1), ["n"]),
        (_file(x=1000.0), _file(x=1000.0 * (1 + 1e-6)), ["x"]),
        (_file(x=1000.0), _file(x=1000.0 * (1 + 1e-12)), []),
        (_file(z=None), _file(z=0), ["z"]),
        (_file(z=0), _file(z=None), ["z"]),
        (_file(n=1, only_a=2), _file(n=1, only_b=3), ["only_a", "only_b"]),
    ],
)
def test_same_answers_names_the_ids_that_differ(a, b, expected):
    assert cost.same_answers(a, b) == expected


def _check_full_month(path) -> dict:
    data = json.loads(path.read_text())
    quality = json.loads(QUALITY.read_text())
    manifest = json.loads((FIXTURES / tlc.MANIFEST_NAME).read_text())
    [full] = [f["source_sha256"] for f in manifest["files"] if f["file"] == tlc.SLICE_NAME]
    assert quality["source"]["trips"]["sha256"] == full
    _check_shape(data, "tlc.trips", "table")
    assert data["trips_rows"] == quality["rows_clean"]
    clean = _file(**{q["id"]: q["clean"] for q in quality["questions"]})
    assert cost.same_answers(data, clean) == []
    for question in data["questions"]:
        assert question["bytes_read"] > 0, question["id"]
        assert 0 < question["row_groups_scanned"] <= question["row_groups_total"], question["id"]
        assert question["rows_scanned"] > 0, question["id"]
    return data


def test_the_committed_baseline_is_the_full_month_with_slice_1s_answers():
    _check_full_month(COMMITTED)


def test_the_sorted_trips_answer_the_same_and_read_less():
    before = json.loads(COMMITTED.read_text())
    after = _check_full_month(SORTED)
    assert cost.same_answers(before, after) == []
    assert after["trips_rows"] == before["trips_rows"]
    for key in ("row_groups_scanned", "bytes_read"):
        assert after["totals"][key] < before["totals"][key], key


def test_the_trips_are_stored_by_company_and_pickup_time(warehouse):
    with duckdb.connect(str(warehouse), read_only=True, config={"threads": 1}) as con:
        rows = con.execute("SELECT hvfhs_license_num, pickup_datetime FROM tlc.trips").fetchall()
    assert len({company for company, _ in rows}) == 2
    assert rows == sorted(rows)


def test_the_sorted_section_has_the_numbers_of_both_files():
    section = _section("Sorted")
    assert "order by hvfhs_license_num, pickup_datetime" in section
    files = [json.loads(path.read_text()) for path in (COMMITTED, SORTED)]
    measures = ("row_groups_scanned", "row_groups_total", "bytes_read")
    expected = {}
    for question, other in zip(files[0]["questions"], files[1]["questions"], strict=True):
        expected[f"`{question['id']}`"] = [f[key] for key in measures for f in (question, other)]
    expected["total"] = [data["totals"][key] for key in measures for data in files]
    # The table's rows, without its header and the line under it.
    lines = [line for line in section.splitlines() if line.startswith("|")][2:]
    found = {}
    for line in lines:
        name, *numbers = [cell.strip() for cell in line.strip("|").split("|")]
        assert name not in found, name
        found[name] = [int(number.replace(",", "")) for number in numbers]
    assert len(expected) == 13
    assert found == expected


def test_the_pipeline_document_says_how_the_trips_are_ordered():
    text = (dbt.ROOT / "docs" / "pipeline.md").read_text()
    [section] = [
        part
        for part in re.split(r"^## ", text, flags=re.MULTILINE)[1:]
        if part.splitlines()[0] == "The pipeline"
    ]
    for term in ("hvfhs_license_num", "pickup_datetime", "cost.md"):
        assert term in section, term


def _section(title: str) -> str:
    text = (dbt.ROOT / "docs" / "cost.md").read_text()
    [section] = [
        part
        for part in re.split(r"^## ", text, flags=re.MULTILINE)[1:]
        if part.splitlines()[0] == title
    ]
    return section


@pytest.mark.parametrize(
    ("title", "terms"),
    [
        (
            "Measures",
            (
                "`bytes_read`",
                "`duckdb_bytes_read`",
                "rchar",
                "/proc/self/io",
                "`row_groups_scanned`",
                "`row_groups_total`",
                "`rows_scanned`",
                "`files_read`",
                "`time_ms`",
                "cold",
                "warm",
                "fresh",
            ),
        ),
        ("Baseline", ("results/cost/before.json", "daily summary")),
        (
            "Reproduce",
            (
                ".venv/bin/python -m sano.cost --duckdb data/warehouse.duckdb --trips tlc.trips "
                "--layout table --out results/cost/before.json",
            ),
        ),
    ],
)
def test_the_cost_document_has_each_section(title, terms):
    section = _section(title)
    for term in terms:
        assert term in section, term


def _export_sql(sql: str, folder: str) -> str:
    """What the card says is run on an export, written apart from the code under test."""
    day = re.compile(
        r"t\.pickup_datetime >= '2026-07-15'\s+AND\s+t\.pickup_datetime < '2026-07-16'"
    )
    sql = day.sub(lambda m: f"{m[0]} AND t.pickup_date = '2026-07-15'", sql)
    relation = f"read_parquet('{folder}/*/*.parquet', hive_partitioning = true)"
    return sql.replace("tlc.trips", relation)


def _check_export_shape(data: dict, folder: str) -> None:
    """The shape of a cost results file, with the export's own `trips` and `sql`."""
    asked = _asked()
    assert sum("2026-07-15" in q["sql"] for q in asked) == 2
    assert data["trips"] == folder
    for question, original in zip(data["questions"], asked, strict=True):
        assert question["sql"] == _export_sql(original["sql"], folder), question["id"]
    # The rest of the shape is the table's, so it is checked as one.
    questions = [{**q, "sql": a["sql"]} for q, a in zip(data["questions"], asked, strict=True)]
    _check_shape({**data, "trips": "tlc.trips", "questions": questions}, "tlc.trips", "parquet")


def _files(folder) -> dict:
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


@pytest.fixture(scope="module")
def exported(warehouse, tmp_path_factory):
    to = tmp_path_factory.mktemp("export") / "export"
    done = _run("sano.cost", "export", "--duckdb", warehouse, "--to", to)
    assert done.returncode == 0, done.stderr
    return to


def test_the_export_has_one_ordered_folder_per_pickup_day(warehouse, exported):
    with duckdb.connect(str(warehouse), read_only=True) as con:
        days = con.execute("SELECT DISTINCT CAST(pickup_datetime AS DATE) FROM tlc.trips")
        expected = sorted(f"pickup_date={day}" for [day] in days.fetchall())
        total = con.execute("SELECT count(*) FROM tlc.trips").fetchone()[0]
    assert sorted(p.name for p in exported.iterdir()) == expected
    files = sorted(exported.glob("*/*.parquet"))
    assert len(files) >= len(expected)
    count = 0
    with duckdb.connect(config={"threads": 1}) as con:
        for file in files:
            rows = con.execute(
                "SELECT hvfhs_license_num, pickup_datetime "
                f"FROM read_parquet('{file}', hive_partitioning = false)"
            ).fetchall()
            assert len({company for company, _ in rows}) == 2
            assert rows == sorted(rows), file
            count += len(rows)
    assert count == total
    assert [p.name for p in exported.parent.iterdir()] == [exported.name]


def test_a_failed_export_leaves_the_earlier_one_whole(warehouse, tmp_path, monkeypatch, capsys):
    to = tmp_path / "out" / "trips"
    assert cost.main(["export", "--duckdb", str(warehouse), "--to", str(to)]) == 0
    before = _files(to)
    assert before
    # Other rows, so that anything written into the earlier export would show.
    other = tmp_path / "other.duckdb"
    shutil.copy(warehouse, other)
    with duckdb.connect(str(other)) as con:
        con.execute("DELETE FROM tlc.trips WHERE hvfhs_license_num = 'HV0005'")
    real = cost._copy
    written = []

    def copy_then_fail(path, folder):
        real(path, folder)
        written.append((folder, _files(folder)))
        raise duckdb.IOException("the disk is full")

    monkeypatch.setattr(cost, "_copy", copy_then_fail)
    assert cost.main(["export", "--duckdb", str(other), "--to", str(to)]) == 1
    assert "the disk is full" in capsys.readouterr().err
    [(folder, files)] = written
    assert files
    assert folder.parent == to.parent
    assert _files(to) == before
    assert [p.name for p in to.parent.iterdir()] == ["trips"]


def test_an_export_replaces_the_earlier_one_at_the_default_paths(warehouse, tmp_path, monkeypatch):
    (tmp_path / "data").mkdir()
    shutil.copy(warehouse, tmp_path / "data" / "warehouse.duckdb")
    stale = tmp_path / "data" / "parquet" / "trips" / "pickup_date=1999-01-01"
    stale.mkdir(parents=True)
    monkeypatch.chdir(tmp_path)
    assert cost.main(["export"]) == 0
    assert not stale.exists()
    assert list((tmp_path / "data" / "parquet" / "trips").glob("*/*.parquet"))
    assert [p.name for p in (tmp_path / "data" / "parquet").iterdir()] == ["trips"]
    assert cost.main(["measure"]) == 0
    data = json.loads((tmp_path / "results" / "cost" / "before.json").read_text())
    _check_shape(data, "tlc.trips", "table")


def test_an_export_does_not_replace_a_folder_it_did_not_write(warehouse, tmp_path, capsys):
    (tmp_path / "keep.txt").write_text("mine")
    assert cost.main(["export", "--duckdb", str(warehouse), "--to", str(tmp_path)]) == 1
    assert "not an earlier export" in capsys.readouterr().err
    assert (tmp_path / "keep.txt").read_text() == "mine"


def _measured(duckdb_path, trips, layout: str, out, cwd=dbt.ROOT) -> dict:
    command = [sys.executable, "-m", "sano.cost", "--duckdb", str(duckdb_path)]
    command += ["--trips", str(trips), "--layout", layout, "--out", str(out)]
    done = subprocess.run(command, cwd=cwd, capture_output=True, text=True, timeout=600)
    assert done.returncode == 0, done.stderr
    return json.loads(out.read_text())


def test_an_export_is_measured_with_the_same_answers(warehouse, exported, tmp_path):
    data = _measured(warehouse, exported, "parquet", tmp_path / "parquet.json")
    table = _measured(warehouse, "tlc.trips", "table", tmp_path / "table.json")
    _check_export_shape(data, str(exported))
    assert cost.same_answers(table, data) == []
    assert data["trips_rows"] == table["trips_rows"]
    for question in data["questions"]:
        name = question["id"]
        scanned = (question["row_groups_scanned"], question["row_groups_total"])
        if name in PRUNED:
            assert (*scanned, question["rows_scanned"], question["files_read"]) == (0,) * 4, name
        else:
            assert question["bytes_read"] > 0, name
            assert 0 < scanned[0] <= scanned[1], name
            # A parquet scan counts the rows that pass its filters: none where the slice's
            # answer is 0, as no Lyft trip of it asked to share.
            if question["value"] == 0:
                assert (name, question["rows_scanned"]) == ("lyft_shared_trips", 0)
            else:
                assert 0 < question["rows_scanned"] <= data["trips_rows"], name
            assert question["files_read"] == 1, name


def test_a_relative_export_folder_is_recorded_as_given(warehouse, exported, tmp_path, monkeypatch):
    monkeypatch.setenv("PYTHONPATH", str(dbt.ROOT))
    out = tmp_path / "parquet.json"
    data = _measured(warehouse, "export", "parquet", out, cwd=exported.parent)
    assert data["trips"] == "export"
    assert len(data["questions"]) == 12
    for question in data["questions"]:
        assert "read_parquet('export/*/*.parquet'" in question["sql"], question["id"]
        assert str(exported) not in question["sql"], question["id"]


def test_the_one_day_filter_prunes_the_other_days_folders(warehouse, tmp_path):
    spread = tmp_path / "spread.duckdb"
    with duckdb.connect(str(spread)) as con:
        con.execute(f"ATTACH '{warehouse}' AS slice (READ_ONLY)")
        con.execute("CREATE SCHEMA tlc")
        con.execute("CREATE TABLE tlc.zones AS SELECT * FROM slice.tlc.zones")
        moved = " UNION ALL ".join(
            "SELECT * REPLACE ("
            f"pickup_datetime + INTERVAL {days} DAY AS pickup_datetime, "
            f"dropoff_datetime + INTERVAL {days} DAY AS dropoff_datetime) FROM slice.tlc.trips"
            for days in (0, 14, 15)
        )
        con.execute(f"CREATE TABLE tlc.trips AS {moved}")
    to = tmp_path / "export"
    done = _run("sano.cost", "export", "--duckdb", spread, "--to", to)
    assert done.returncode == 0, done.stderr
    assert sorted(p.name for p in to.iterdir()) == [
        f"pickup_date=2026-07-{day}" for day in ("01", "15", "16")
    ]
    data = _measured(spread, to, "parquet", tmp_path / "parquet.json")
    table = _measured(spread, "tlc.trips", "table", tmp_path / "table.json")
    [question] = [q for q in data["questions"] if q["id"] == "uber_driver_pay_july_15"]
    [same] = [q for q in table["questions"] if q["id"] == "uber_driver_pay_july_15"]
    assert same["value"] > 0
    assert question["value"] == pytest.approx(same["value"], rel=1e-9)
    assert question["files_read"] == 1
    added = " AND t.pickup_date = '2026-07-15'"
    assert question["sql"].count(added) == 1
    unfiltered = _cold_alone(spread, question["sql"].replace(added, ""))
    assert unfiltered["files_read"] > 1, unfiltered


def test_the_committed_parquet_file_answers_as_before():
    before = json.loads(COMMITTED.read_text())
    data = json.loads(PARQUET.read_text())
    _check_export_shape(data, "data/parquet/trips")
    assert data["trips_rows"] == json.loads(QUALITY.read_text())["rows_clean"]
    assert cost.same_answers(before, data) == []
    one_day = [q for q in data["questions"] if q["id"] in PRUNED]
    assert [q["files_read"] for q in one_day] == [1, 1]


def test_the_parquet_section_has_the_numbers_of_the_three_files():
    section = _section("Partitioned Parquet")
    command = (
        ".venv/bin/python -m sano.cost export --duckdb data/warehouse.duckdb "
        "--to data/parquet/trips"
    )
    assert command in section
    sentences = re.split(r"(?<=\.)\s+", " ".join(section.split()))
    assert any("pickup_date" in s and "BigQuery" in s and "added" in s for s in sentences)
    files = [json.loads(path.read_text()) for path in (COMMITTED, SORTED, PARQUET)]
    measures = ("files_read", "row_groups_scanned", "bytes_read")
    expected = {}
    for questions in zip(*(data["questions"] for data in files), strict=True):
        assert len({q["id"] for q in questions}) == 1
        expected[f"`{questions[0]['id']}`"] = [q[key] for key in measures for q in questions]
    totals = [None, None, sum(q["files_read"] for q in files[2]["questions"])]
    expected["total"] = totals + [d["totals"][key] for key in measures[1:] for d in files]
    # The table's rows, without its header and the line under it.
    lines = [line for line in section.splitlines() if line.startswith("|")][2:]
    found = {}
    for line in lines:
        name, *cells = [cell.strip() for cell in line.strip("|").split("|")]
        assert name not in found, name
        found[name] = [None if c == "-" else int(c.replace(",", "")) for c in cells]
    assert len(expected) == 13
    assert found == expected


ESTIMATE = dbt.ROOT / "results" / "cost" / "estimate.json"
INPUTS = [f"results/cost/{name}.json" for name in ("before", "sorted", "parquet")]
PRICE_URL = "https://cloud.google.com/bigquery/pricing"
MB = 1048576


def _estimate_command(inputs, out) -> subprocess.CompletedProcess:
    arguments = [part for path in inputs for part in ("--in", path)]
    return _run("sano.cost", "estimate", *arguments, "--out", out)


def test_the_estimate_command_writes_the_committed_file(tmp_path):
    out = tmp_path / "estimate.json"
    done = _estimate_command(INPUTS, out)
    assert done.returncode == 0, done.stderr
    assert out.read_text() == ESTIMATE.read_text()


@pytest.mark.parametrize(
    "broken",
    ["no file", "not json", "layout", "questions", "bytes_read", "sql", "files_read", "null"],
)
def test_the_estimate_names_a_bad_input_and_writes_nothing(tmp_path, broken):
    bad = tmp_path / "bad-input.json"
    data = json.loads(COMMITTED.read_text())
    if broken in ("layout", "questions"):
        del data[broken]
    elif broken == "null":
        data["questions"][-1]["bytes_read"] = None
    elif broken in ("bytes_read", "sql", "files_read"):
        del data["questions"][-1][broken]
    if broken != "no file":
        bad.write_text("{" if broken == "not json" else json.dumps(data))
    out = tmp_path / "estimate.json"
    done = _estimate_command([INPUTS[0], str(bad)], out)
    assert done.returncode == 1, done.stderr
    assert "bad-input.json" in done.stderr
    assert not out.exists()


@pytest.mark.parametrize(
    ("bytes_read", "one_table", "two_tables"),
    [
        (0, 10, 20),
        (1, 10, 20),
        (10 * MB, 10, 20),
        (10 * MB + 1, 11, 20),
        (20 * MB + 1, 21, 21),
    ],
)
def test_the_billed_bytes_are_rounded_up_and_have_minimums(
    tmp_path, bytes_read, one_table, two_tables
):
    data = json.loads(PARQUET.read_text())
    [one] = [q for q in data["questions"] if q["id"] == "uber_trips"]
    [two] = [q for q in data["questions"] if q["id"] == "uber_tips_manhattan"]
    assert "tlc.zones" not in one["sql"]
    assert "tlc.zones" in two["sql"]
    # The export's trips are a read_parquet of its folder, and no `tlc.trips`.
    assert "tlc.trips" not in one["sql"] + two["sql"]
    data["questions"] = [{**q, "bytes_read": bytes_read} for q in (one, two)]
    path = tmp_path / "input.json"
    path.write_text(json.dumps(data))
    out = tmp_path / "estimate.json"
    done = _estimate_command([str(path)], out)
    assert done.returncode == 0, done.stderr
    [layout] = json.loads(out.read_text())["layouts"]
    billed = [one_table * MB, two_tables * MB]
    assert [q["billed_bytes"] for q in layout["questions"]] == billed
    assert [q["usd"] for q in layout["questions"]] == [b / 2**40 * 6.25 for b in billed]


def test_a_query_of_no_known_table_is_billed_the_query_minimum():
    assert cost.billed_bytes(0, 0) == 10 * MB


def test_the_committed_estimate_follows_the_rule_from_the_three_files():
    data = json.loads(ESTIMATE.read_text())
    keys = {"estimate", "note", "price", "not_priced", "layouts", "per_1000_runs_usd"}
    assert set(data) == keys
    assert data["estimate"] is True
    assert "estimate" in data["note"]
    assert "not a bill" in data["note"]
    assert data["price"] == {
        "provider": "BigQuery on-demand",
        "url": PRICE_URL,
        "read_on": "2026-12-11",
        "usd_per_tib": 6.25,
        "quotes": [
            "1 tebibyte and above $6.25 / 1 tebibyte, per 1 month / account The first 1 TiB "
            "per month is free.",
            "Charges are rounded up to the nearest MB, with a minimum 10 MB data processed per "
            "table referenced by the query, and with a minimum 10 MB data processed per query.",
        ],
    }
    assert set(data["not_priced"]) == {"provider", "reason"}
    assert data["not_priced"]["provider"] == "Snowflake"
    assert data["not_priced"]["reason"].strip()
    layouts = []
    for file in INPUTS:
        source = json.loads((dbt.ROOT / file).read_text())
        questions = []
        for question in source["questions"]:
            # Each question reads the trips, and some also the zones.
            tables = 2 if "tlc.zones" in question["sql"] else 1
            billed = max((question["bytes_read"] + MB - 1) // MB, 10 * tables) * MB
            questions.append(
                {
                    "id": question["id"],
                    "bytes_read": question["bytes_read"],
                    "billed_bytes": billed,
                    "usd": billed / 2**40 * 6.25,
                }
            )
        assert len(questions) == 12
        totals = {k: sum(q[k] for q in questions) for k in ("bytes_read", "billed_bytes", "usd")}
        layouts.append(
            {"file": file, "layout": source["layout"], "questions": questions, "totals": totals}
        )
    assert data["layouts"] == layouts
    assert data["per_1000_runs_usd"] == {x["file"]: x["totals"]["usd"] * 1000 for x in layouts}


def test_the_estimate_section_has_the_price_the_rule_and_the_files_numbers():
    body = _section("Estimate").split("\n", 1)[1]
    text = " ".join(body.split())
    for term in (PRICE_URL, "2026-12-11", "$6.25", "10 MB", "is an estimate"):
        assert term in text, term
    sentences = re.split(r"(?<=\.)\s+", text)
    [why] = [s for s in sentences if "not priced" in s]
    assert "Snowflake" in why
    assert "warehouse time, not bytes" in why
    for phrase in ("reduced bill", "bill reduced", "lower bill", "save", "saving"):
        assert phrase not in text.lower(), phrase
    data = json.loads(ESTIMATE.read_text())
    expected = [
        [f"`{x['file']}`", x["layout"], x["totals"]["usd"], data["per_1000_runs_usd"][x["file"]]]
        for x in data["layouts"]
    ]
    assert len(expected) == 3
    [table] = re.findall(r"(?:^\|.*\n)+", body, flags=re.MULTILINE)
    header, _, *rows = [
        [cell.strip() for cell in line.strip("|").split("|")] for line in table.splitlines()
    ]
    assert header[2:] == ["estimated USD per run", "estimated USD per 1000 runs"]
    assert [[f, layout, float(a), float(b)] for f, layout, a, b in rows] == expected
