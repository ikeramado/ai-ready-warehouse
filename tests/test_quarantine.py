"""Quarantine and suspect rows, and the models the agent reads, with their contracts."""

import hashlib
import json
import re
import shutil
from collections import Counter

import duckdb
import pytest
import yaml
from conftest import (
    ALTERED,
    ALTERED_IDS,
    DUPLICATED,
    FIXTURES,
    _build,
    _classified,
    _clean_row,
    _expected_classes,
    _matching,
    _slice,
)

from sano import dbt, tlc
from sano.load import snake_case

SUSPECT = ("negative_amount", "non_positive_miles")
QUARANTINE = tuple(name for name in tlc.CLASSES if name not in SUSPECT)
MODELS = (
    ("tlc", "trips"),
    ("tlc", "zones"),
    ("audit", "trips_flagged"),
    ("audit", "trips_quarantine"),
    ("audit", "trips_suspect"),
    ("audit", "trips_strict"),
)
BASELINE = dbt.ROOT / "baseline" / "safe-data-agent"


@pytest.fixture(scope="module")
def built(tmp_path_factory, pg_slice):
    """One `dbt build` on the slice; the DuckDB file, read with no source attached."""
    path = tmp_path_factory.mktemp("quarantine") / "sano.duckdb"
    _build(path, pg_slice)
    return path


@pytest.fixture
def con(built):
    with duckdb.connect(str(built), read_only=True) as connection:
        yield connection


@pytest.fixture
def altered_con(altered_build):
    path, _ = altered_build
    with duckdb.connect(str(path), read_only=True) as connection:
        yield connection


def _columns(con, schema: str, table: str) -> list[tuple[str, str]]:
    return con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        [schema, table],
    ).fetchall()


def _raw_names() -> list[str]:
    return [snake_case(name) for name in _slice().column_names]


def _count(con, query: str, parameters=None) -> int:
    [count] = con.execute(f"SELECT count(*) FROM ({query})", parameters).fetchone()
    return count


def _texts(con, relation: str) -> list[tuple]:
    """Each row's raw columns cast to text."""
    columns = ", ".join(f'CAST("{name}" AS VARCHAR)' for name in _raw_names())
    return con.execute(f"SELECT {columns} FROM {relation}").fetchall()


def _digest(row: tuple) -> str:
    joined = "\x1f".join("\x1e" if value is None else value for value in row)
    return hashlib.md5(joined.encode()).hexdigest()


def _assert_one_copy_of_each_group_is_kept(con) -> Counter:
    """For each group of n identical raw rows: one without `duplicate_row`, n - 1 with it."""
    columns = ", ".join(f'CAST("{name}" AS VARCHAR)' for name in _raw_names())
    rows = con.execute(
        f"SELECT {columns}, list_contains(reasons, 'duplicate_row') FROM audit.trips_flagged"
    ).fetchall()
    sizes = Counter(row[:-1] for row in rows)
    flagged = Counter(row[:-1] for row in rows if row[-1])
    assert sizes
    for row, size in sizes.items():
        assert flagged[row] == size - 1, row
    return sizes


def test_every_model_is_a_table_that_answers_without_the_source(con):
    assert _count(con, "SELECT * FROM duckdb_databases() WHERE database_name = 'pg'") == 0
    for schema, table in MODELS:
        kind = con.execute(
            "SELECT table_type FROM information_schema.tables "
            "WHERE table_schema = ? AND table_name = ?",
            [schema, table],
        ).fetchall()
        assert kind == [("BASE TABLE",)], table
        _count(con, f"SELECT * FROM {schema}.{table}")


def test_flagged_holds_every_raw_row_once_with_a_stable_id(tmp_path, pg_slice, con):
    names = _raw_names()
    columns = _columns(con, "audit", "trips_flagged")
    assert [name for name, _ in columns] == [*names, "row_id", "reasons", "suspect"]
    assert columns[-2:] == [("reasons", "VARCHAR[]"), ("suspect", "VARCHAR[]")]
    assert (
        _count(con, "SELECT * FROM audit.trips_flagged WHERE reasons IS NULL OR suspect IS NULL")
        == 0
    )

    with dbt.connect(tmp_path / "probe.duckdb", pg_slice.uri_for("tlc")) as source:
        raw = _texts(source, "pg.raw.trips")
    assert len(raw) == _slice().num_rows
    assert Counter(_texts(con, "audit.trips_flagged")) == Counter(raw)

    expected = Counter(
        f"{_digest(row)}-{occurrence}"
        for row, size in Counter(raw).items()
        for occurrence in range(1, size + 1)
    )
    ids = [row_id for (row_id,) in con.execute("SELECT row_id FROM audit.trips_flagged").fetchall()]
    assert Counter(ids) == expected

    again = tmp_path / "again.duckdb"
    _build(again, pg_slice)
    with duckdb.connect(str(again), read_only=True) as other:
        rebuilt = other.execute("SELECT row_id FROM audit.trips_flagged").fetchall()
    assert Counter(row_id for (row_id,) in rebuilt) == Counter(ids)


def test_each_model_holds_its_rows_of_the_flagged_ones(con):
    raw = ", ".join(f'"{name}"' for name in _raw_names())
    flagged = "FROM audit.trips_flagged WHERE"
    expected = {
        "tlc.trips": f"SELECT {raw} {flagged} len(reasons) = 0",
        "audit.trips_quarantine": f"SELECT {raw}, row_id, reasons {flagged} len(reasons) > 0",
        "audit.trips_suspect": (
            f"SELECT {raw}, row_id, suspect {flagged} len(reasons) = 0 AND len(suspect) > 0"
        ),
        "audit.trips_strict": f"SELECT {raw} {flagged} len(reasons) = 0 AND len(suspect) = 0",
        "tlc.zones": "SELECT * FROM staging_zones",
    }
    # stg_zones is a view on the source, which is not attached here: its rows are the CSV's.
    con.execute(
        "CREATE TEMP TABLE staging_zones AS SELECT * FROM read_csv(?)",
        [str(FIXTURES / tlc.ZONES_NAME)],
    )
    for model, query in expected.items():
        wanted = _count(con, query)
        assert wanted > 0, model
        assert _count(con, f"SELECT * FROM {model}") == wanted, model
        assert _count(con, f"SELECT * FROM {model} EXCEPT ALL {query}") == 0, model


def test_every_raw_row_is_clean_or_quarantined_with_a_reason(con):
    clean = _texts(con, "tlc.trips")
    quarantined = con.execute("SELECT row_id, reasons FROM audit.trips_quarantine").fetchall()
    assert clean and quarantined
    assert len(clean) + len(quarantined) == _slice().num_rows
    # Only a first copy can be clean, so a clean row's id ends in 1.
    clean_ids = {f"{_digest(row)}-1" for row in clean}
    assert not clean_ids & {row_id for row_id, _ in quarantined}
    assert all(reasons for _, reasons in quarantined)


def test_each_class_counts_as_in_the_parquet(con):
    found = _classified(_slice())
    assert any(found[name] for name in QUARANTINE) and any(found[name] for name in SUSPECT)
    for name in tlc.CLASSES:
        column = "suspect" if name in SUSPECT else "reasons"
        carrying = _count(
            con,
            f"SELECT * FROM audit.trips_flagged WHERE list_contains({column}, '{name}')",
        )
        assert carrying == len(found[name]), name
    for column, allowed in (("reasons", QUARANTINE), ("suspect", SUSPECT)):
        values = con.execute(f"SELECT DISTINCT unnest({column}) FROM audit.trips_flagged")
        assert {value for (value,) in values.fetchall()} <= set(allowed), column
    _assert_one_copy_of_each_group_is_kept(con)


@pytest.mark.parametrize(("name", "column", "value"), ALTERED, ids=ALTERED_IDS)
def test_an_altered_row_lands_at_its_level(altered_con, name, column, value):
    row = _clean_row()
    altered = {**row, column: value(row)}
    assert altered[column] != row[column]
    expected = _expected_classes(name, altered)
    quarantined = _matching(altered_con, "audit.trips_quarantine", altered, "reasons")
    clean = _matching(altered_con, "tlc.trips", altered)
    suspect = _matching(altered_con, "audit.trips_suspect", altered, "suspect")
    strict = _matching(altered_con, "audit.trips_strict", altered)
    if name in SUSPECT:
        assert (quarantined, len(clean), suspect, strict) == ([], 1, [(expected,)], [])
    else:
        assert (quarantined, clean, suspect, strict) == ([(expected,)], [], [], [])


def test_only_the_later_copies_of_a_row_are_quarantined(altered_con):
    for copies, later in ((1, ["2"]), (2, ["2", "3"])):
        row = _clean_row(DUPLICATED[copies])
        assert len(_matching(altered_con, "tlc.trips", row)) == 1
        quarantined = _matching(altered_con, "audit.trips_quarantine", row, "row_id, reasons")
        assert [reasons for _, reasons in quarantined] == [["duplicate_row"]] * copies
        assert sorted(row_id.split("-")[1] for row_id, _ in quarantined) == later
    sizes = _assert_one_copy_of_each_group_is_kept(altered_con)
    assert max(sizes.values()) == 3


def test_the_models_keep_the_raw_columns_and_types(con):
    raw = _columns(con, "staging", "stg_trips")
    assert [name for name, _ in raw] == _raw_names()
    assert _columns(con, "tlc", "trips") == raw
    assert _columns(con, "audit", "trips_strict") == raw
    row_id = ("row_id", "VARCHAR")
    assert _columns(con, "audit", "trips_quarantine") == [*raw, row_id, ("reasons", "VARCHAR[]")]
    assert _columns(con, "audit", "trips_suspect") == [*raw, row_id, ("suspect", "VARCHAR[]")]


def _declared(path) -> dict:
    return {model["name"]: model for model in yaml.safe_load(path.read_text())["models"]}


def test_the_contracts_declare_every_column_and_type(con):
    models = _declared(dbt.PROJECT / "models" / "tlc" / "tlc.yml")
    assert set(models) == {"trips", "zones"}
    for name, model in models.items():
        assert model["config"]["contract"] == {"enforced": True}, name
        declared = [(c["name"], c["data_type"].upper()) for c in model["columns"]]
        assert declared == _columns(con, "tlc", name), name


def test_a_wrong_declared_type_fails_the_build(tmp_path, pg_slice, monkeypatch):
    copy = tmp_path / "dbt"
    shutil.copytree(dbt.PROJECT, copy, ignore=shutil.ignore_patterns("target", "logs"))
    schema = copy / "models" / "tlc" / "tlc.yml"
    text = schema.read_text()
    declared = "- name: trip_time\n        data_type: bigint"
    assert text.count(declared) == 1
    schema.write_text(text.replace(declared, "- name: trip_time\n        data_type: varchar"))
    monkeypatch.setattr(dbt, "PROJECT", copy)

    outcome = dbt.run_dbt(["build"], tmp_path / "sano.duckdb", pg_slice.uri_for("tlc"))

    assert outcome["success"] is False
    failed = [r["name"] for r in outcome["results"] if r["status"] == "error"]
    assert failed == ["trips"]
    run = json.loads((copy / "target" / "run_results.json").read_text())
    [message] = [r["message"] for r in run["results"] if r["unique_id"] == "model.sano.trips"]
    assert "enforced contract" in message
    assert "trip_time" in message

    monkeypatch.undo()
    models = _declared(dbt.PROJECT / "models" / "tlc" / "tlc.yml")
    for name in ("trips", "zones"):
        assert models[name]["config"]["contract"]["enforced"] is True, name


def test_every_answerable_question_runs_on_the_agents_models(con):
    questions = yaml.safe_load((BASELINE / "evals" / "questions.yaml").read_text())
    if isinstance(questions, dict):
        questions = questions["questions"]
    answerable = [q for q in questions if q["expected"] != "refuse"]
    assert len(answerable) == 12
    for question in answerable:
        assert len(con.execute(question["sql"]).fetchall()) == 1, question["id"]


def test_the_document_explains_every_class():
    text = (dbt.ROOT / "docs" / "quarantine.md").read_text()
    dictionary = (BASELINE / "docs" / "data.md").read_text()
    meanings = set(re.findall(r"^\| `\w+` \| (.+?) \|$", dictionary, re.MULTILINE))
    assert meanings
    sections = [part.split("\n") for part in re.split(r"^## ", text, flags=re.MULTILINE)[1:]]
    for name in tlc.CLASSES:
        [lines] = [section[1:] for section in sections if section[0] == name]
        level = "suspect" if name in SUSPECT else "quarantine"
        assert [x for x in lines if x.startswith("Level:")] == [f"Level: {level}"], name
        [rule] = [x for x in lines if x.startswith("Rule:")]
        assert re.fullmatch(r"Rule: `[^`]*\S[^`]*`", rule), name
        [why] = [x for x in lines if x.startswith(("Source:", "Impossible:"))]
        if why.startswith("Source:"):
            quote = re.fullmatch(r'Source: "(.+)"', why)
            assert quote and quote[1] in meanings, name
        else:
            assert why.removeprefix("Impossible:").strip(), name
