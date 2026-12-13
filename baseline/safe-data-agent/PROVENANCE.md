# Provenance of this folder

A read-only copy of part of safe-data-agent, the sister project whose AI agent reads this
warehouse. Nothing here is edited; T only reads it.

- Commit: the full hash is in `COMMIT` (0d4b50832b40516dd7ba5efb6605dc2412e49dfa).
- Copied with `git archive` of that commit, limited to: `LICENSE.md`, `pyproject.toml`,
  `docs/data.md`, `docs/numbers.md`, `scripts/fetch_tlc.py`, `scripts/reconcile.py`,
  `src/safe_data_agent/{load,pg,warehouse,metrics,snapshot,readiness}.py`,
  `evals/{questions.yaml,tlc_figures.json,latency_run.py,run.py,score.py}`, `evals/results/`,
  `tests/fixtures/{SOURCES.json,taxi_zone_lookup.csv}`.
- Then removed, because T never cites them: `evals/results/2026-12-03-attacks`,
  `evals/results/2026-12-03-injections`, `evals/results/2026-12-04-governance`.
- `HISTORY.patch`: `git log -p 0d4b508 -- src/safe_data_agent/{load,pg,warehouse,metrics}.py
  docs/numbers.md`, the history of the warehouse code and its numbers.
- Licence: PolyForm Noncommercial 1.0.0, `LICENSE.md` here, the same as T's.

T's cost section starts from this commit, after safe-data-agent's own speed fix (the daily
summary table, commit 9c2fc69). That fix and its numbers belong to safe-data-agent; T measures
only gains on top of it.
