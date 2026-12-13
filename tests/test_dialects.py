"""The translation of every model, data test and question to three dialects, read back and run."""

import json
import math
import subprocess
from collections import defaultdict
from decimal import Decimal

import duckdb
import pytest
from conftest import _build, loaded_server

from sano import dbt, dialects, pg
from sano.dbt import ROOT

COMMITTED = ROOT / "results" / "dialects" / "dialects.json"
DOC = ROOT / "docs" / "dialects.md"
COMMAND = (
    ".venv/bin/python -m sano.dialects --pg data/pg --duckdb data/warehouse.duckdb "
    "--out results/dialects/dialects.json"
)
TOLERANCE = 1e-9
# The form dbt/tests/duplicate_row.sql had: SQLGlot cannot translate it to BigQuery.
LATERAL_RANGE = (
    "select g.* from (select 1 as copies) as g "
    "cross join lateral range(g.copies - 1) as later (copy_number)"
)


@pytest.fixture(scope="module")
def compiled(tmp_path_factory, pg_slice):
    """The DuckDB file of a build of the slice, and the nodes `dbt compile` gives on it.

    The file is named as the default `data/warehouse.duckdb`, so that the compiled SQL is the same.
    Yields (path, uri, nodes), the nodes with the questions.
    """
    path = tmp_path_factory.mktemp("dialects") / "warehouse.duckdb"
    _build(path, pg_slice)
    uri = pg_slice.uri_for("tlc")
    nodes = dialects.compile_nodes(path, uri)
    return path, uri, {**nodes, **dialects.questions()}


@pytest.fixture(scope="module")
def results(compiled):
    return dialects.translate(compiled[2])


def _numeric(value) -> bool:
    return isinstance(value, float | Decimal)


def _close(a, b) -> bool:
    if _numeric(a) and _numeric(b):
        a, b = float(a), float(b)
        if math.isnan(a) or math.isnan(b):
            return math.isnan(a) and math.isnan(b)
        return math.isclose(a, b, rel_tol=TOLERANCE, abs_tol=0.0)
    return a == b


def _split(row: tuple) -> tuple[tuple, tuple]:
    """The row's values that compare exactly, and those that compare within the tolerance."""
    exact = tuple(repr(v) for v in row if not _numeric(v))
    return exact, tuple(v for v in row if _numeric(v))


def same_rows(left: list[tuple], right: list[tuple]) -> bool:
    """Whether both hold the same rows as a multiset, a float within 1e-9 relative."""
    if len(left) != len(right):
        return False
    pending = defaultdict(list)
    for row in right:
        exact, floats = _split(row)
        pending[exact].append(floats)
    for row in left:
        exact, floats = _split(row)
        candidates = pending[exact]
        for position, other in enumerate(candidates):
            if len(other) == len(floats) and all(
                _close(a, b) for a, b in zip(floats, other, strict=True)
            ):
                del candidates[position]
                break
        else:
            return False
    return True


def test_the_comparison_of_rows_is_a_multiset_within_the_tolerance():
    assert same_rows([(1, 2.0), (1, 2.0), (3, None)], [(3, None), (1, 2.0 + 1e-12), (1, 2.0)])
    assert not same_rows([(1, 2.0), (1, 2.0)], [(1, 2.0), (1, 2.1)])
    assert not same_rows([(1, 2.0), (1, 2.0)], [(1, 2.0)])
    assert not same_rows([(1, 2.0), (2, 2.0)], [(1, 2.0), (1, 2.0)])
    assert not same_rows([(1.0,)], [(1.0 + 1e-6,)])


def _rows(con, sql: str) -> list[tuple]:
    return con.execute(sql).fetchall()


def test_every_translation_runs_to_the_same_rows_on_the_slice(compiled, results):
    path, uri, nodes = compiled
    manifest = json.loads(dialects.MANIFEST.read_text())["nodes"]
    expected = sum(
        1
        for n in manifest.values()
        if n["resource_type"] in ("model", "test") and n["package_name"] == "sano"
    )
    assert expected > 0
    assert len(nodes) == expected + 12
    assert len(results["nodes"]) == len(nodes)
    different = []
    compared = 0
    with dbt.connect(path, uri) as con:
        for name, node in results["nodes"].items():
            original = _rows(con, node["duckdb_sql"])
            for dialect, entry in node["translations"].items():
                compared += 1
                try:
                    rows = _rows(con, entry["round_trip_sql"])
                except duckdb.Error as e:
                    different.append(f"{name} {dialect}: {e}")
                    continue
                if not same_rows(original, rows):
                    different.append(f"{name} {dialect}")
    assert compared == len(nodes) * len(dialects.DIALECTS)
    assert not different, "\n".join(different)


def test_the_nodes_are_every_model_and_data_test_and_the_12_questions(compiled):
    names = list(compiled[2])
    kinds = [name.split(".", 1)[0] for name in names]
    assert kinds.count("question") == 12
    assert kinds.count("model") == 8
    assert kinds.count("test") == len(names) - 20
    assert "test.duplicate_row" in names and "model.trips_flagged" in names


def test_every_node_translates_to_the_three_dialects(results):
    assert results["failures"] == []
    for name, node in results["nodes"].items():
        assert node["kind"] == name.split(".", 1)[0]
        assert list(node["translations"]) == dialects.DIALECTS
        assert all(dialects.is_ok(entry) for entry in node["translations"].values()), name


def test_a_statement_sqlglot_cannot_translate_to_bigquery_is_a_failure():
    out = dialects.translate({"test.old_form": LATERAL_RANGE})
    [failure] = out["failures"]
    assert (failure["name"], failure["dialect"], failure["step"]) == (
        "test.old_form",
        "bigquery",
        "translate",
    )
    assert "table alias" in failure["error"]
    translations = out["nodes"]["test.old_form"]["translations"]
    assert translations["bigquery"] == {"sql": None, "read_back": False, "round_trip_sql": None}
    for dialect in ("snowflake", "databricks"):
        assert isinstance(translations[dialect]["sql"], str)
    assert not dialects.is_ok(translations["bigquery"])


def test_a_step_that_fails_nulls_itself_and_the_steps_after_it(monkeypatch):
    import sqlglot

    real = sqlglot.parse_one

    def parse(sql, read=None, **kwargs):
        if read == "snowflake":
            raise sqlglot.ParseError("no read back")
        return real(sql, read=read, **kwargs)

    monkeypatch.setattr(sqlglot, "parse_one", parse)
    out = dialects.translate({"model.x": "select 1 as a"})
    [failure] = out["failures"]
    assert (failure["dialect"], failure["step"]) == ("snowflake", "read_back")
    snowflake = out["nodes"]["model.x"]["translations"]["snowflake"]
    assert isinstance(snowflake["sql"], str)
    assert snowflake["read_back"] is False and snowflake["round_trip_sql"] is None
    assert all(
        dialects.is_ok(out["nodes"]["model.x"]["translations"][d])
        for d in ("bigquery", "databricks")
    )


def test_duplicate_row_is_the_same_test_without_a_range_function(compiled):
    sql = compiled[2]["test.duplicate_row"]
    assert "range" not in sql.lower()
    assert dialects.translate({"test.duplicate_row": sql})["failures"] == []


def test_the_committed_file_is_the_translation_of_the_compiled_nodes(compiled):
    committed = json.loads(COMMITTED.read_text())
    assert list(committed) == ["sqlglot_version", "dialects", "nodes", "failures"]
    assert committed["dialects"] == ["snowflake", "bigquery", "databricks"]
    assert committed["failures"] == []
    nodes = compiled[2]
    assert sorted(committed["nodes"]) == sorted(nodes)
    for name, node in committed["nodes"].items():
        assert set(node) == {"kind", "duckdb_sql", "translations"}
        assert node["duckdb_sql"] == nodes[name], name
        assert list(node["translations"]) == committed["dialects"]
        for entry in node["translations"].values():
            assert dialects.is_ok(entry) and entry["read_back"] is True
    # A model that changed and a file that did not is a mismatch.
    assert committed == dialects.translate(nodes)
    changed = {**nodes, "model.trips": nodes["model.trips"] + " "}
    assert committed != dialects.translate(changed)


def _cut_table(text: str) -> list[str]:
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("| node |"))
    rows = []
    for line in lines[start:]:
        if not line.startswith("|"):
            break
        rows.append(line)
    return rows


def test_the_document_has_the_command_the_table_and_the_caveats():
    text = DOC.read_text()
    assert COMMAND in text
    head, *rows = _cut_table(text)
    committed = json.loads(COMMITTED.read_text())
    assert [c.strip() for c in head.strip("|").split("|")] == ["node", *committed["dialects"]]
    cells = {}
    for row in rows[1:]:
        name, *values = [c.strip() for c in row.strip("|").split("|")]
        cells[name] = values
    failed = {(f["name"], f["dialect"]): f["step"] for f in committed["failures"]}
    assert len(cells) == len(committed["nodes"]) > 0
    for name in committed["nodes"]:
        assert cells[name] == [failed.get((name, d), "ok") for d in committed["dialects"]]
    without_table = text.replace("\n".join([head, *rows]), "")
    sentence = next(s for s in without_table.split(". ") if "not a run" in s)
    assert "SQLGlot" in sentence
    assert "Snowflake, BigQuery or Databricks" in sentence
    assert "row_id" in without_table and "trips_flagged" in without_table
    assert "len(" in without_table and "array_length" in without_table


def _stopped(data) -> bool:
    status = subprocess.run([pg._bin_dir() / "pg_ctl", "-D", data, "status"], capture_output=True)
    return status.returncode == pg.PG_CTL_NOT_RUNNING


def test_the_command_writes_the_file_and_stops_the_cluster(tmp_path, compiled):
    data = tmp_path / "pg"
    with loaded_server(data):
        pass
    out = tmp_path / "out" / "dialects.json"
    code = dialects.main(["--pg", str(data), "--duckdb", str(compiled[0]), "--out", str(out)])
    assert code == 0
    assert json.loads(out.read_text()) == dialects.translate(compiled[2])
    assert _stopped(data)


def test_a_failed_compile_writes_nothing_and_stops_the_cluster(tmp_path, capsys):
    data = tmp_path / "pg"
    out = tmp_path / "dialects.json"
    code = dialects.main(
        ["--pg", str(data), "--duckdb", str(tmp_path / "warehouse.duckdb"), "--out", str(out)]
    )
    assert code == 1
    assert "error:" in capsys.readouterr().err
    assert not out.exists()
    assert _stopped(data)


def test_a_manifest_without_nodes_of_the_package_is_refused(tmp_path):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps({"nodes": {"model.other.m": {"resource_type": "model", "package_name": "o"}}})
    )
    with pytest.raises(dialects.DialectsError, match="no model or test"):
        dialects.manifest_nodes(manifest)


def test_a_failing_translation_makes_the_command_exit_non_zero(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(dialects, "compile_nodes", lambda *a: {"test.old_form": LATERAL_RANGE})
    monkeypatch.setattr(dialects, "questions", lambda: {})
    data = tmp_path / "pg"
    out = tmp_path / "dialects.json"
    code = dialects.main(
        ["--pg", str(data), "--duckdb", str(tmp_path / "w.duckdb"), "--out", str(out)]
    )
    assert code == 1
    assert json.loads(out.read_text())["failures"][0]["step"] == "translate"
    assert "test.old_form bigquery translate" in capsys.readouterr().err
    assert _stopped(data)
