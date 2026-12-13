# The warehouse's scorecard

A score from 0 to 100 for each dimension, computed by a stated rule from committed files. The
table repeats `results/scorecard/scorecard.json`, and `tests/test_scorecard.py` checks both. To
write the file again, from the repository root:

    .venv/bin/python -m sano.scorecard --out results/scorecard/scorecard.json

| Dimension | Score | Rule | Source file |
| --- | --- | --- | --- |
| completeness | 100.00 | 100 * rows_clean / rows_raw, from results/quality/quality.json. | `results/quality/quality.json` |
| freshness | 100.00 | 100 when dbt_tests["month_fresh"] and dbt_tests["month_complete"] are both 0, else 0, from results/quality/quality.json. | `results/quality/quality.json` |
| consistency | 100.00 | The lowest of four terms: 100 * (12 - questions_changed) / 12 from results/quality/quality.json; 100 * (12 - n) / 12, where n is the number of ids same_answers returns for results/cost/before.json against results/cost/sorted.json or against results/cost/parquet.json (the union); 100 * p / P, where P is the partitions of every table in results/migration/diff.json and p those with equal rows, equal checksums and 0 rows only on either side; and 100 * (12 - m) / 12, where m is the questions of results/migration/answers.json with within_tolerance false or kind unexplained. | `results/quality/quality.json`, `results/cost/before.json`, `results/cost/sorted.json`, `results/cost/parquet.json`, `results/migration/diff.json`, `results/migration/answers.json` |
| governance | 100.00 | 100 * m / k, where k is the models of dbt/models/tlc/tlc.yml and m those with contract: {enforced: true} and a data_type on every column listed. | `dbt/models/tlc/tlc.yml` |
| access | not rated | T has no users or roles of its own: the agent's access controls belong to safe-data-agent and are not measured here. | none |

## What a score does not say

- Scores are rounded to two decimals, so a very small share of rows left out of `tlc.trips` does
  not show in completeness. The counts are in `results/quality/quality.json`.
- The scores read results already committed. They say nothing about data loaded since those
  files were measured.
