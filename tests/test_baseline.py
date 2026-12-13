"""The copy of safe-data-agent stays the one its PROVENANCE names."""

from pathlib import Path

import yaml

BASE = Path(__file__).resolve().parent.parent / "baseline" / "safe-data-agent"
PINNED = "0d4b50832b40516dd7ba5efb6605dc2412e49dfa"


def test_commit_is_the_pinned_one():
    assert (BASE / "COMMIT").read_text().strip() == PINNED
    assert PINNED in (BASE / "PROVENANCE.md").read_text()


def test_runs_t_does_not_cite_are_gone_and_the_cited_ones_stay():
    results = BASE / "evals" / "results"
    for gone in ("2026-12-03-attacks", "2026-12-03-injections", "2026-12-04-governance"):
        assert not (results / gone).exists(), gone
    for kept in ("2026-12-02", "2026-12-04-latency5", "2026-12-05-snowflake"):
        assert any((results / kept).iterdir()), kept


def test_agent_questions_are_twelve_answerable_and_three_refusals():
    questions = yaml.safe_load((BASE / "evals" / "questions.yaml").read_text())
    answerable = [q for q in questions if q["kind"] != "refusal"]
    refusals = [q for q in questions if q["kind"] == "refusal"]
    assert len(answerable) == 12
    assert len(refusals) == 3
    assert all(q["sql"] for q in answerable)
