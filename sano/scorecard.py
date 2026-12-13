"""Score the warehouse from 0 to 100, each score computed from committed files.

    .venv/bin/python -m sano.scorecard --root <repository root> \
        --out results/scorecard/scorecard.json

The sources are read at their repository paths under `--root`; `--out` is relative to the current
directory and is written only when every source was read. docs/scorecard.md shows the table.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

import yaml

from sano import dbt
from sano.cost import same_answers
from sano.quality import _write

QUALITY = "results/quality/quality.json"
BEFORE = "results/cost/before.json"
SORTED = "results/cost/sorted.json"
PARQUET = "results/cost/parquet.json"
MODELS = "dbt/models/tlc/tlc.yml"
DIFF = "results/migration/diff.json"
ANSWERS = "results/migration/answers.json"
# The agent's answerable questions.
QUESTION_COUNT = 12

RULES = {
    "completeness": "100 * rows_clean / rows_raw, from results/quality/quality.json.",
    "freshness": (
        '100 when dbt_tests["month_fresh"] and dbt_tests["month_complete"] are both 0, else 0, '
        "from results/quality/quality.json."
    ),
    "consistency": (
        "The lowest of four terms: 100 * (12 - questions_changed) / 12 from "
        "results/quality/quality.json; 100 * (12 - n) / 12, where n is the number of ids "
        "same_answers returns for results/cost/before.json against results/cost/sorted.json or "
        "against results/cost/parquet.json (the union); 100 * p / P, where P is the partitions "
        "of every table in results/migration/diff.json and p those with equal rows, equal "
        "checksums and 0 rows only on either side; and 100 * (12 - m) / 12, where m is the "
        "questions of results/migration/answers.json with within_tolerance false or kind "
        "unexplained."
    ),
    "governance": (
        "100 * m / k, where k is the models of dbt/models/tlc/tlc.yml and m those with "
        "contract: {enforced: true} and a data_type on every column listed."
    ),
}
SOURCES = {
    "completeness": [QUALITY],
    "freshness": [QUALITY],
    "consistency": [QUALITY, BEFORE, SORTED, PARQUET, DIFF, ANSWERS],
    "governance": [MODELS],
}
ACCESS_REASON = (
    "T has no users or roles of its own: the agent's access controls belong to safe-data-agent "
    "and are not measured here."
)


class ScorecardError(Exception):
    """A score could not be computed."""


def completeness(quality: dict) -> float:
    return round(100 * quality["rows_clean"] / quality["rows_raw"], 2)


def freshness(quality: dict) -> float:
    tests = quality["dbt_tests"]
    # Both are read before either is judged, so a missing one is never passed over.
    failures = [tests["month_fresh"], tests["month_complete"]]
    return 100.0 if failures == [0, 0] else 0.0


def _agrees(partition: dict) -> bool:
    # Every key is read before any is judged, so a missing one is never passed over.
    rows = partition["rows_pg"], partition["rows_duckdb"]
    checksums = partition["checksum_pg"], partition["checksum_duckdb"]
    only = partition["only_in_pg"], partition["only_in_duckdb"]
    return rows[0] == rows[1] and checksums[0] == checksums[1] and only == (0, 0)


def _partitions_agreeing(diff: dict) -> float:
    partitions = [p for table in diff["tables"].values() for p in table["partitions"]]
    if not partitions:
        raise ScorecardError(f"{DIFF} holds no partitions")
    return 100 * sum(map(_agrees, partitions)) / len(partitions)


def _answers_explained(answers: dict) -> float:
    questions = answers["questions"]
    if len(questions) != QUESTION_COUNT:
        raise ScorecardError(f"{ANSWERS} holds {len(questions)} questions, not {QUESTION_COUNT}")
    # Both keys are read before either is judged, so a missing one is never passed over.
    judged = [(q["within_tolerance"], q["kind"]) for q in questions]
    unexplained = [1 for within, kind in judged if within is not True or kind == "unexplained"]
    return 100 * (QUESTION_COUNT - len(unexplained)) / QUESTION_COUNT


def consistency(
    quality: dict, before: dict, sorted_: dict, parquet: dict, diff: dict, answers: dict
) -> float:
    differing = {*same_answers(before, sorted_), *same_answers(before, parquet)}
    changed = max(quality["questions_changed"], len(differing))
    if changed > QUESTION_COUNT:
        raise ScorecardError(f"{changed} answers changed, of {QUESTION_COUNT} questions")
    return round(
        min(
            100 * (QUESTION_COUNT - changed) / QUESTION_COUNT,
            _partitions_agreeing(diff),
            _answers_explained(answers),
        ),
        2,
    )


def _contracted(model: dict) -> bool:
    contract = (model.get("config") or {}).get("contract") or {}
    columns = model.get("columns") or []
    return contract.get("enforced") is True and all(c.get("data_type") for c in columns)


def governance(schema: dict) -> float:
    models = schema["models"]
    if not models:
        raise ScorecardError(f"{MODELS} lists no model")
    return round(100 * sum(map(_contracted, models)) / len(models), 2)


def _read(root: Path, name: str) -> dict:
    """The source at repository path `name` under `root`."""
    parse = yaml.safe_load if name.endswith(".yml") else json.loads
    try:
        data = parse((root / name).read_text())
    except (OSError, ValueError, yaml.YAMLError) as e:
        raise ScorecardError(f"cannot read {name}: {e}") from e
    if not isinstance(data, dict):
        raise ScorecardError(f"cannot read {name}: it is not a mapping")
    return data


def scorecard(root: Path) -> dict:
    quality, before, sorted_, parquet, diff, answers, schema = (
        _read(root, name) for name in (QUALITY, BEFORE, SORTED, PARQUET, DIFF, ANSWERS, MODELS)
    )
    try:
        scores = {
            "completeness": completeness(quality),
            "freshness": freshness(quality),
            "consistency": consistency(quality, before, sorted_, parquet, diff, answers),
            "governance": governance(schema),
        }
    except KeyError as e:
        raise ScorecardError(f"a source lacks the key {e}") from e
    except (TypeError, AttributeError, ZeroDivisionError) as e:
        raise ScorecardError(f"a source holds a value no rule can use: {e}") from e
    return {
        "measured_at": date.today().isoformat(),
        "scores": {
            **{
                name: {"score": score, "rule": RULES[name], "from": SOURCES[name]}
                for name, score in scores.items()
            },
            "access": {"score": None, "reason": ACCESS_REASON, "from": []},
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sano.scorecard")
    parser.add_argument("--root", type=Path, default=dbt.ROOT, help="the repository root")
    parser.add_argument("--out", type=Path, default=Path("results/scorecard/scorecard.json"))
    args = parser.parse_args(argv)
    try:
        _write(scorecard(args.root), args.out)
    except (ScorecardError, OSError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
