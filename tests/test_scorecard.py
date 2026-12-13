import json
import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest
import yaml

from sano import scorecard
from sano.cost import same_answers
from sano.dbt import ROOT

QUALITY = "results/quality/quality.json"
BEFORE = "results/cost/before.json"
SORTED = "results/cost/sorted.json"
PARQUET = "results/cost/parquet.json"
MODELS = "dbt/models/tlc/tlc.yml"
DIFF = "results/migration/diff.json"
ANSWERS = "results/migration/answers.json"
SOURCES = (QUALITY, BEFORE, SORTED, PARQUET, DIFF, ANSWERS, MODELS)
COMMITTED = ROOT / "results" / "scorecard" / "scorecard.json"
DOC = ROOT / "docs" / "scorecard.md"


def _json(path: Path) -> dict:
    return json.loads(path.read_text())


def _copy(to: Path) -> Path:
    for name in SOURCES:
        (to / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / name, to / name)
    return to


def _edit_json(path: Path, edit) -> None:
    data = _json(path)
    edit(data)
    path.write_text(json.dumps(data))


def _recomputed(root: Path) -> dict:
    """The `scores` of criterion 2, written here apart from the code under test."""
    quality = _json(root / QUALITY)
    before = _json(root / BEFORE)
    differing = set(same_answers(before, _json(root / SORTED)))
    differing |= set(same_answers(before, _json(root / PARQUET)))
    partitions = [
        p for t in _json(root / DIFF)["tables"].values() for p in t["partitions"]
    ]
    agreeing = [
        p
        for p in partitions
        if p["rows_pg"] == p["rows_duckdb"]
        and p["checksum_pg"] == p["checksum_duckdb"]
        and p["only_in_pg"] == p["only_in_duckdb"] == 0
    ]
    unexplained = [
        q
        for q in _json(root / ANSWERS)["questions"]
        if not q["within_tolerance"] or q["kind"] == "unexplained"
    ]
    models = yaml.safe_load((root / MODELS).read_text())["models"]
    contracted = [
        m
        for m in models
        if m.get("config", {}).get("contract") == {"enforced": True}
        and all("data_type" in c for c in m["columns"])
    ]
    fresh = quality["dbt_tests"]["month_fresh"] == 0
    complete = quality["dbt_tests"]["month_complete"] == 0
    return {
        "completeness": {
            "score": round(100 * quality["rows_clean"] / quality["rows_raw"], 2),
            "rule": "100 * rows_clean / rows_raw, from results/quality/quality.json.",
            "from": [QUALITY],
        },
        "freshness": {
            "score": 100 if fresh and complete else 0,
            "rule": (
                '100 when dbt_tests["month_fresh"] and dbt_tests["month_complete"] are both 0, '
                "else 0, from results/quality/quality.json."
            ),
            "from": [QUALITY],
        },
        "consistency": {
            "score": round(
                min(
                    100 * (12 - quality["questions_changed"]) / 12,
                    100 * (12 - len(differing)) / 12,
                    100 * len(agreeing) / len(partitions),
                    100 * (12 - len(unexplained)) / 12,
                ),
                2,
            ),
            "rule": (
                "The lowest of four terms: 100 * (12 - questions_changed) / 12 from "
                "results/quality/quality.json; 100 * (12 - n) / 12, where n is the number of ids "
                "same_answers returns for results/cost/before.json against "
                "results/cost/sorted.json or against results/cost/parquet.json (the union); "
                "100 * p / P, where P is the partitions of every table in "
                "results/migration/diff.json and p those with equal rows, equal checksums and 0 "
                "rows only on either side; and 100 * (12 - m) / 12, where m is the questions of "
                "results/migration/answers.json with within_tolerance false or kind "
                "unexplained."
            ),
            "from": [QUALITY, BEFORE, SORTED, PARQUET, DIFF, ANSWERS],
        },
        "governance": {
            "score": round(100 * len(contracted) / len(models), 2),
            "rule": (
                "100 * m / k, where k is the models of dbt/models/tlc/tlc.yml and m those with "
                "contract: {enforced: true} and a data_type on every column listed."
            ),
            "from": [MODELS],
        },
        "access": {
            "score": None,
            "reason": (
                "T has no users or roles of its own: the agent's access controls belong to "
                "safe-data-agent and are not measured here."
            ),
            "from": [],
        },
    }


def _compare(file: dict, root: Path) -> None:
    assert set(file) == {"measured_at", "scores"}
    date.fromisoformat(file["measured_at"])
    assert file["scores"] == _recomputed(root)


def _run(root: Path, out: Path) -> dict:
    assert scorecard.main(["--root", str(root), "--out", str(out)]) == 0
    return _json(out)


def _command(cwd: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "sano.scorecard", *args],
        cwd=cwd,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        capture_output=True,
        text=True,
    )


def test_command_reads_under_root_and_writes_under_the_current_directory(tmp_path):
    root = _copy(tmp_path / "root")
    _edit_json(root / QUALITY, lambda q: q["dbt_tests"].update(month_complete=1))
    cwd = tmp_path / "elsewhere"
    cwd.mkdir()

    done = _command(cwd, "--root", str(root), "--out", "results/scorecard/scorecard.json")
    assert done.returncode == 0, done.stderr
    written = _json(cwd / "results" / "scorecard" / "scorecard.json")
    assert written["scores"]["freshness"]["score"] == 0
    _compare(written, root)

    # Without --root the repository's own files are read.
    done = _command(cwd, "--out", "default.json")
    assert done.returncode == 0, done.stderr
    _compare(_json(cwd / "default.json"), ROOT)


@pytest.mark.parametrize("name", SOURCES)
def test_command_names_a_missing_file_and_writes_nothing(tmp_path, name):
    root = _copy(tmp_path / "root")
    (root / name).unlink()

    done = _command(tmp_path, "--root", str(root), "--out", "out.json")

    assert done.returncode != 0
    assert f"cannot read {name}" in done.stderr
    assert not (tmp_path / "out.json").exists()


@pytest.mark.parametrize(
    "key", ["rows_raw", "rows_clean", "dbt_tests", "questions_changed", "month_fresh"]
)
def test_refuses_quality_without_a_key_it_reads(tmp_path, capsys, key):
    root = _copy(tmp_path)
    _edit_json(root / QUALITY, lambda q: (q["dbt_tests"] if key == "month_fresh" else q).pop(key))

    assert scorecard.main(["--root", str(root), "--out", str(tmp_path / "out.json")]) == 1

    assert key in capsys.readouterr().err
    assert not (tmp_path / "out.json").exists()


PARTITION_KEYS = (
    "rows_pg",
    "rows_duckdb",
    "checksum_pg",
    "checksum_duckdb",
    "only_in_pg",
    "only_in_duckdb",
)


def _diff_without(key):
    def edit(diff):
        partition = diff["tables"]["trips"]["partitions"][0]
        if key == "tables":
            del diff["tables"]
        elif key == "partitions":
            del diff["tables"]["trips"]["partitions"]
        else:
            # An unequal partition that also lacks the key: the key must still be read.
            partition["rows_duckdb"] = partition["rows_pg"] + 1
            partition.pop(key, None)
            if key == "rows_duckdb":
                partition["checksum_duckdb"] = "x"

    return DIFF, edit


def _answers_without(key, unequal):
    def edit(answers):
        if key == "questions":
            del answers["questions"]
            return
        question = answers["questions"][0]
        if unequal:
            question["within_tolerance"] = False
        question.pop(key)

    return ANSWERS, edit


@pytest.mark.parametrize(
    ("name", "edit", "key"),
    [
        *[(*_diff_without(k), k) for k in ("tables", "partitions", *PARTITION_KEYS)],
        *[(*_answers_without(k, u), k) for k in ("questions", "within_tolerance", "kind")
          for u in (False, True)],
    ],
)  # fmt: skip
def test_refuses_a_migration_file_without_a_key_it_reads(tmp_path, capsys, name, edit, key):
    root = _copy(tmp_path)
    _edit_json(root / name, edit)

    assert scorecard.main(["--root", str(root), "--out", str(tmp_path / "out.json")]) == 1

    assert key in capsys.readouterr().err
    assert not (tmp_path / "out.json").exists()


@pytest.mark.parametrize("count", [0, 11, 13])
def test_refuses_an_answers_file_without_12_questions(tmp_path, capsys, count):
    root = _copy(tmp_path)
    _edit_json(
        root / ANSWERS,
        lambda a: a.update(questions=[dict(a["questions"][0]) for _ in range(count)]),
    )

    assert scorecard.main(["--root", str(root), "--out", str(tmp_path / "out.json")]) == 1

    assert ANSWERS in capsys.readouterr().err
    assert not (tmp_path / "out.json").exists()


def test_writes_through_quality_write(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(scorecard, "_write", lambda results, out: calls.append((results, out)))

    assert scorecard.main(["--out", str(tmp_path / "out.json")]) == 0

    [(results, out)] = calls
    assert out == tmp_path / "out.json"
    _compare(results, ROOT)
    # Nothing else wrote the file.
    assert not out.exists()


def test_committed_file_is_recomputed_from_the_committed_files(tmp_path):
    committed = _json(COMMITTED)
    _compare(committed, ROOT)
    # And it is what the command writes, but for the day.
    assert _run(ROOT, tmp_path / "out.json")["scores"] == committed["scores"]


def _lower_rows_clean(root: Path) -> None:
    _edit_json(
        root / QUALITY, lambda q: q.update(rows_clean=q["rows_clean"] - q["rows_raw"] // 100)
    )


def _stale(root: Path) -> None:
    _edit_json(root / QUALITY, lambda q: q["dbt_tests"].update(month_fresh=1))


def _double_a_value(root: Path) -> None:
    def edit(results):
        question = results["questions"][0]
        question["value"] = question["value"] * 2

    _edit_json(root / SORTED, edit)


def _change_a_checksum(root: Path) -> None:
    def edit(diff):
        diff["tables"]["trips"]["partitions"][0]["checksum_duckdb"] = "0"

    _edit_json(root / DIFF, edit)


def _leave_tolerance(root: Path) -> None:
    _edit_json(root / ANSWERS, lambda a: a["questions"][0].update(within_tolerance=False))


def _drop_a_contract(root: Path) -> None:
    path = root / MODELS
    schema = yaml.safe_load(path.read_text())
    del schema["models"][0]["config"]["contract"]
    path.write_text(yaml.safe_dump(schema))


@pytest.mark.parametrize(
    ("edit", "name", "expected"),
    [
        (_lower_rows_clean, "completeness", 99.0),
        (_stale, "freshness", 0),
        (_double_a_value, "consistency", 91.67),
        (_change_a_checksum, "consistency", None),
        (_leave_tolerance, "consistency", 91.67),
        (_drop_a_contract, "governance", 50.0),
    ],
)
def test_an_edited_source_changes_its_score(tmp_path, edit, name, expected):
    committed = _json(COMMITTED)
    root = _copy(tmp_path / "root")
    _compare(committed, root)

    edit(root)
    scores = _run(root, tmp_path / "out.json")["scores"]

    if expected is None:
        partitions = [p for t in _json(root / DIFF)["tables"].values() for p in t["partitions"]]
        expected = round(100 * (len(partitions) - 1) / len(partitions), 2)
        assert expected < 100
    assert scores[name]["score"] == expected
    assert [n for n in scores if scores[n] != committed["scores"][n]] == [name]
    with pytest.raises(AssertionError):
        _compare(committed, root)


def _results(**values) -> dict:
    return {"questions": [{"id": key, "value": value} for key, value in values.items()]}


def _diff(count: int) -> dict:
    partition = {
        "rows_pg": 5,
        "rows_duckdb": 5,
        "checksum_pg": "a",
        "checksum_duckdb": "a",
        "only_in_pg": 0,
        "only_in_duckdb": 0,
    }
    return {"tables": {"t": {"partitions": [dict(partition) for _ in range(count)]}}}


def _answers() -> dict:
    question = {"within_tolerance": True, "kind": None}
    return {"questions": [dict(question) for _ in range(12)]}


def test_a_diff_without_partitions_is_refused_naming_the_file(tmp_path, capsys):
    for tables in ({}, {"t": {"partitions": []}}):
        with pytest.raises(scorecard.ScorecardError, match=DIFF):
            scorecard.consistency(
                {"questions_changed": 0}, _results(a=1), _results(a=1), _results(a=1),
                {"tables": tables}, _answers(),
            )  # fmt: skip

    root = _copy(tmp_path / "root")
    _edit_json(root / DIFF, lambda d: d.update(tables={"t": {"partitions": []}}))
    out = tmp_path / "out.json"

    assert scorecard.main(["--root", str(root), "--out", str(out)]) == 1
    assert DIFF in capsys.readouterr().err
    assert not out.exists()

    done = _command(tmp_path, "--root", str(root), "--out", "out.json")
    assert done.returncode != 0
    assert DIFF in done.stderr
    assert "ZeroDivisionError" not in done.stderr
    assert not (tmp_path / "out.json").exists()


def test_each_rule_on_small_dictionaries():
    quality = {
        "rows_raw": 3,
        "rows_clean": 2,
        "dbt_tests": {"month_fresh": 0, "month_complete": 0},
        "questions_changed": 0,
    }
    assert scorecard.completeness(quality) == 66.67
    assert scorecard.freshness(quality) == 100
    for stale in ("month_fresh", "month_complete"):
        tests = {**quality["dbt_tests"], stale: 1}
        assert scorecard.freshness({**quality, "dbt_tests": tests}) == 0

    same = _results(a=1, b=2)
    one = _results(a=1, b=3)
    other = _results(a=5, b=2)
    diff, answers = _diff(4), _answers()

    def consistency(q, b, s, p, d=diff, a=answers):
        return scorecard.consistency(q, b, s, p, d, a)

    assert consistency(quality, same, same, same) == 100
    assert consistency(quality, same, one, same) == 91.67
    assert consistency(quality, same, same, one) == 91.67
    # The union counts an id once, and two different ids twice.
    assert consistency(quality, same, one, one) == 91.67
    assert consistency(quality, same, one, other) == 83.33
    # The lower of the measures wins.
    assert consistency({**quality, "questions_changed": 1}, same, same, same) == 91.67
    assert consistency({**quality, "questions_changed": 3}, same, one, same) == 75

    # One partition of four with unequal checksums.
    unequal = _diff(4)
    unequal["tables"]["t"]["partitions"][0]["checksum_duckdb"] = "x"
    assert consistency(quality, same, same, same, unequal) == 75
    # Unequal rows, and rows only on either side, count the same.
    for edit in ({"rows_duckdb": 9}, {"only_in_pg": 1}, {"only_in_duckdb": 1}):
        bad = _diff(4)
        bad["tables"]["t"]["partitions"][0].update(edit)
        assert consistency(quality, same, same, same, bad) == 75
    # Partitions of every table count.
    two = _diff(2)
    two["tables"]["u"] = _diff(2)["tables"]["t"]
    two["tables"]["u"]["partitions"][1]["checksum_pg"] = "x"
    assert consistency(quality, same, same, same, two) == 75

    # One question of 12 unexplained while within tolerance.
    unexplained = _answers()
    unexplained["questions"][0]["kind"] = "unexplained"
    assert consistency(quality, same, same, same, diff, unexplained) == 91.67
    # One beyond tolerance with an explained kind.
    beyond = _answers()
    beyond["questions"][0].update(within_tolerance=False, kind="rounding")
    assert consistency(quality, same, same, same, diff, beyond) == 91.67
    # An explained difference within tolerance costs nothing.
    explained = _answers()
    explained["questions"][0]["kind"] = "rounding"
    assert consistency(quality, same, same, same, diff, explained) == 100

    # The lowest term wins when several are below 100.
    beyond["questions"][1].update(within_tolerance=False)
    assert consistency(quality, same, same, same, unequal, beyond) == 75
    assert consistency(quality, same, same, same, diff, beyond) == 83.33
    assert consistency({**quality, "questions_changed": 6}, same, same, same, unequal, beyond) == 50

    contract = {"contract": {"enforced": True}}
    good = {"config": contract, "columns": [{"name": "a", "data_type": "integer"}]}
    assert scorecard.governance({"models": [good, good]}) == 100
    for bad in (
        {"columns": good["columns"]},
        {"config": {"contract": {"enforced": False}}, "columns": good["columns"]},
        {"config": contract, "columns": [*good["columns"], {"name": "b"}]},
    ):
        assert scorecard.governance({"models": [good, bad]}) == 50


def test_document_table_matches_the_file():
    scores = _json(COMMITTED)["scores"]
    lines = DOC.read_text().splitlines()
    start = lines.index("| Dimension | Score | Rule | Source file |")
    end = next((i for i in range(start, len(lines)) if not lines[i].startswith("|")), len(lines))

    expected = []
    for name, entry in scores.items():
        if entry["score"] is None:
            expected.append(f"| {name} | not rated | {entry['reason']} | none |")
        else:
            files = ", ".join(f"`{path}`" for path in entry["from"])
            expected.append(f"| {name} | {entry['score']:.2f} | {entry['rule']} | {files} |")

    assert len(expected) == 5
    assert lines[start + 2 : end] == expected
