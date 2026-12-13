"""The dbt project on DuckDB: its profile, staging views and tests of the raw data."""

import os
import time
from datetime import date, datetime, timedelta

import duckdb
import pyarrow.compute as pc
import pytest
import yaml
from conftest import (
    ALTERED,
    ALTERED_IDS,
    DUPLICATED,
    _added_failures,
    _build,
    _by_name,
    _classified,
    _clean_row,
    _insert,
    _matching,
    _slice,
    loaded_server,
)
from dbt.cli.main import dbtRunner
from dbt.parser.manifest import ManifestLoader

from sano import dbt, pg, tlc

DBT_TESTS = (*tlc.CLASSES, "month_complete", "month_fresh")


@pytest.fixture(scope="module")
def built(tmp_path_factory, pg_slice):
    """One `dbt build` on the slice: the DuckDB file and the results by node name."""
    path = tmp_path_factory.mktemp("dbt") / "sano.duckdb"
    return path, _build(path, pg_slice)


@pytest.fixture
def own_server(tmp_path):
    """A throwaway server with the slice loaded, for tests that change the data."""
    with loaded_server(tmp_path / "data") as server:
        yield server


def test_profile_has_one_target_configured_from_the_environment(tmp_path, pg_slice):
    profile = yaml.safe_load((dbt.PROJECT / "profiles.yml").read_text())["sano"]
    assert profile["target"] == "duckdb"
    assert list(profile["outputs"]) == ["duckdb"]
    target = profile["outputs"]["duckdb"]
    assert target["path"] == "{{ env_var('SANO_DUCKDB') }}"
    assert "extensions" not in target  # dbt-duckdb calls INSTALL for each one listed
    [attach] = target["attach"]
    assert attach["path"] == "{{ env_var('SANO_PG_URI') }}"
    assert (attach["alias"], attach["type"], attach["read_only"]) == ("pg", "postgres", True)

    before = os.environ.get("SANO_DUCKDB_EXTENSIONS")
    with dbt.connect(tmp_path / "sano.duckdb", pg_slice.uri_for("tlc")) as con:
        directory, autoinstall = con.execute(
            "SELECT current_setting('extension_directory'), "
            "current_setting('autoinstall_known_extensions')"
        ).fetchone()
    assert directory == str(dbt.ROOT / ".duckdb" / "extensions")
    assert autoinstall is False
    assert os.environ.get("SANO_DUCKDB_EXTENSIONS") == before


def test_a_missing_extension_is_not_installed(tmp_path, pg_slice, monkeypatch):
    empty = tmp_path / "extensions"
    empty.mkdir()
    monkeypatch.setattr(dbt, "EXTENSIONS", empty)
    outcome = dbt.run_dbt(["build"], tmp_path / "sano.duckdb", pg_slice.uri_for("tlc"))
    assert not outcome["success"]
    assert outcome["results"]
    assert not list(empty.rglob("*.duckdb_extension"))


def test_models_land_in_their_schema_exactly(built):
    path, _ = built
    with duckdb.connect(str(path), read_only=True) as con:
        found = con.execute(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_name LIKE 'stg%' ORDER BY table_name"
        ).fetchall()
    assert found == [("staging", "stg_trips"), ("staging", "stg_zones")]


def test_run_dbt_returns_every_node_with_its_status(built):
    _, results = built
    marts = ("trips", "zones", "trips_flagged", "trips_quarantine", "trips_suspect", "trips_strict")
    assert set(results) == {"stg_trips", "stg_zones", *marts, *DBT_TESTS}
    for name in DBT_TESTS:
        expected = "warn" if results[name]["failures"] else "pass"
        assert results[name]["status"] == expected, name


def test_run_dbt_reports_failing_nodes(tmp_path, pg_slice):
    # The server's `postgres` database has no schema `raw`, so the staging models fail.
    outcome = dbt.run_dbt(["build"], tmp_path / "sano.duckdb", pg_slice.uri_for("postgres"))
    assert outcome["success"] is False
    assert _by_name(outcome)["stg_trips"]["status"] == "error"


def test_run_dbt_reports_an_error_before_any_node(tmp_path):
    outcome = dbt.run_dbt(
        ["build"], tmp_path / "sano.duckdb", "postgresql://postgres@127.0.0.1:1/tlc"
    )
    assert outcome["success"] is False
    assert outcome["results"]


def test_failures_on_the_slice_equal_the_counts_from_its_parquet(built):
    path, results = built
    table = _slice()
    found = _classified(table)
    for name in tlc.CLASSES:
        assert results[name]["failures"] == len(found[name]), name

    days = pc.cast(table["pickup_datetime"], "date32").to_pylist()
    present = set(zip(table["hvfhs_license_num"].to_pylist(), days, strict=True))
    missing = [
        (licence, day)
        for licence in ("HV0003", "HV0005")
        for day in (date(2026, 7, 1) + timedelta(n) for n in range(31))
        if (licence, day) not in present
    ]
    assert results["month_complete"]["failures"] == len(missing)
    latest = pc.max(table["pickup_datetime"]).as_py()
    assert results["month_fresh"]["failures"] == int(latest.date() != date(2026, 7, 31))

    # Severity and stored failures: each test left its rows in a table.
    with duckdb.connect(str(path), read_only=True) as con:
        for name in DBT_TESTS:
            [rows] = con.execute(f"SELECT count(*) FROM dbt_test__audit.{name}").fetchone()
            assert rows == results[name]["failures"], name


def _audited(path, name: str, row: dict) -> int:
    """How many rows the class's test stored that equal `row` in every raw column."""
    with duckdb.connect(str(path), read_only=True) as con:
        return len(_matching(con, f"dbt_test__audit.{name}", row))


@pytest.mark.parametrize(("name", "column", "value"), ALTERED, ids=ALTERED_IDS)
def test_an_altered_row_is_one_more_failure(altered_build, name, column, value):
    path, results = altered_build
    row = _clean_row()
    assert column in row
    altered = {**row, column: value(row)}
    assert altered[column] != row[column]
    assert _audited(path, name, altered) == 1
    assert results[name]["failures"] == len(_classified(_slice())[name]) + _added_failures(name)


@pytest.mark.parametrize("copies", [1, 2])
def test_each_later_copy_is_one_more_duplicate(altered_build, copies):
    path, results = altered_build
    assert _audited(path, "duplicate_row", _clean_row(DUPLICATED[copies])) == copies
    slice_count = len(_classified(_slice())["duplicate_row"])
    assert results["duplicate_row"]["failures"] == slice_count + 3


def test_a_trip_on_the_last_day_makes_the_month_fresh(tmp_path, own_server, built):
    _, before = built
    assert before["month_fresh"]["failures"] == 1
    row = _clean_row()
    row["pickup_datetime"] = datetime(2026, 7, 31, 23, 59, 59)
    row["dropoff_datetime"] = datetime(2026, 8, 1, 0, 10)
    _insert(own_server, row)
    results = _build(tmp_path / "sano.duckdb", own_server)
    assert results["month_fresh"]["failures"] == 0
    assert results["month_complete"]["failures"] == before["month_complete"]["failures"] - 1


def test_staging_views_keep_every_column_type_and_row(built, pg_slice):
    path, _ = built
    columns = (
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ? "
        "ORDER BY ordinal_position"
    )
    with dbt.connect(path, pg_slice.uri_for("tlc")) as con:
        for table in ("trips", "zones"):
            kind = con.execute(
                "SELECT table_type FROM information_schema.tables "
                "WHERE table_schema = 'staging' AND table_name = ?",
                [f"stg_{table}"],
            ).fetchone()
            assert kind == ("VIEW",)
            source = con.execute(columns, ["pg", "raw", table]).fetchall()
            assert source
            assert con.execute(columns, [path.stem, "staging", f"stg_{table}"]).fetchall() == source
            counts = con.execute(
                f"SELECT (SELECT count(*) FROM staging.stg_{table}), "
                f"(SELECT count(*) FROM pg.raw.{table})"
            ).fetchone()
            assert counts[0] == counts[1] > 0


def test_the_source_is_attached_read_only(tmp_path, pg_slice):
    with dbt.connect(tmp_path / "sano.duckdb", pg_slice.uri_for("tlc")) as con:
        with pytest.raises(duckdb.Error, match="read-only"):
            con.execute("CREATE TABLE pg.raw.probe (x int)")
    profile = yaml.safe_load((dbt.PROJECT / "profiles.yml").read_text())["sano"]
    [attach] = profile["outputs"]["duckdb"]["attach"]
    assert attach["read_only"] is True


def test_the_session_counts_its_dbt_runs_and_server_starts(tmp_path, calls):
    before = calls.copy()
    server = pg.start(tmp_path / "data")
    try:
        dbt.run_dbt(["parse"], tmp_path / "sano.duckdb", server.uri_for("tlc"))
    finally:
        pg.stop(server)
    assert calls["start"] == before["start"] + 1
    assert calls["run_dbt"] == before["run_dbt"] + 1


def _count_invocations(monkeypatch, clock_back_in=()) -> list[list[str]]:
    """The arguments of each dbt invocation from here on.

    In the invocations numbered in `clock_back_in` (from 1), `time.time` is set back by 1 second
    after `ManifestLoader.__init__`, and put back when the invocation ends.
    """
    invocations: list[list[str]] = []
    invoke = dbtRunner.invoke
    init = ManifestLoader.__init__
    now = time.time

    def counted(runner, args):
        invocations.append(args)
        with monkeypatch.context() as clock:
            if len(invocations) in clock_back_in:

                def init_then_step_back(*a, **kwargs):
                    init(*a, **kwargs)
                    clock.setattr(time, "time", lambda: now() - 1)

                clock.setattr(ManifestLoader, "__init__", init_then_step_back)
            return invoke(runner, args)

    monkeypatch.setattr(dbtRunner, "invoke", counted)
    return invocations


def test_a_clock_step_back_is_built_by_a_second_run(tmp_path, pg_slice, monkeypatch, capsys):
    now = time.time
    invocations = _count_invocations(monkeypatch, clock_back_in=(1,))
    outcome = dbt.run_dbt(["build"], tmp_path / "sano.duckdb", pg_slice.uri_for("tlc"))
    assert outcome["success"], outcome["results"]
    assert len(invocations) == 2
    assert "running dbt again: dbt was unable to infer all dependencies" in capsys.readouterr().err
    assert time.time is now


def test_a_clock_step_back_in_both_runs_fails_after_two(tmp_path, pg_slice, monkeypatch):
    now = time.time
    invocations = _count_invocations(monkeypatch, clock_back_in=(1, 2))
    outcome = dbt.run_dbt(["build"], tmp_path / "sano.duckdb", pg_slice.uri_for("tlc"))
    assert outcome["success"] is False
    assert any(r["status"] == "error" for r in outcome["results"])
    assert len(invocations) == 2
    assert time.time is now


@pytest.mark.parametrize(("database", "success"), [("postgres", False), ("tlc", True)])
def test_any_other_outcome_takes_one_run(tmp_path, pg_slice, monkeypatch, database, success):
    invocations = _count_invocations(monkeypatch)
    outcome = dbt.run_dbt(["build"], tmp_path / "sano.duckdb", pg_slice.uri_for(database))
    assert outcome["success"] is success, outcome["results"]
    assert len(invocations) == 1
