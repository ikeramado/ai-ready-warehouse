# AI-Ready Warehouse: the results in detail

An AI agent is only as reliable as the warehouse it reads. This one holds
[20,921,249 real trips](../results/quality/quality.json) published by New York City's Taxi and
Limousine Commission (TLC), the high-volume for-hire trips of July 2026. Every row was checked, the
agent's questions [read](../results/cost/before.json) up to
[87.8% fewer bytes](../results/cost/parquet.json), and moving from PostgreSQL to DuckDB left
[0 rows different](../results/migration/diff.json). The load is the agent's own questions, taken from
the sister project [safe-data-agent](../baseline/safe-data-agent/PROVENANCE.md).

## Results

| Question | Result | Source |
| --- | --- | --- |
| Quality: do the answers hold on checked data? | Of 20,921,249 raw trips, 30 rows were quarantined and 0 of the agent's answers changed beyond tolerance. | [quality](../results/quality/quality.json) |
| Cost: how much less is read? | 64.1% fewer bytes read with the table sorted, 87.8% fewer as Parquet. | [before](../results/cost/before.json), [sorted](../results/cost/sorted.json), [Parquet](../results/cost/parquet.json) |
| Migration: did anything change? | 20,921,249 trips compared and 0 partitions differ; 4 answers identical, 8 differing only in the last digits. | [rows](../results/migration/diff.json), [answers](../results/migration/answers.json) |

There is also a [sample audit of this warehouse as first loaded](sample-audit.md).

## Quality

The TLC's data was already almost clean. The result is therefore a validation: the agent's answers
are shown to hold on checked data.

- Checked: 20,921,249 raw trips ([results](../results/quality/quality.json)).
- Stopped: 30 rows quarantined, each with a named reason, and left out of the table the agent reads
  ([results](../results/quality/quality.json), [rules](quarantine.md)).
- Doubtful: 6,202 rows kept but flagged as doubtful ([results](../results/quality/quality.json)).
- Tests: 10 data tests check the raw data ([`dbt/tests/`](../dbt/tests/)).
- Contracts: the agent reads 2 models under contract ([`tlc.yml`](../dbt/models/tlc/tlc.yml)).
- Answers: the agent's 12 questions were run on raw and on clean data, and
  0 of them changed beyond their tolerance; the largest change on clean data was 0.00061%
  ([results](../results/quality/quality.json)).

## Cost

This section measures bytes read, and the times of each layout are in
[docs/cost.md](cost.md).

Bytes read by the agent's 12 questions ([before](../results/cost/before.json)), on each layout of
the same trips: the table as first built, the table stored in order, and Parquet files split by day.

- Before: 1,286,866,246 bytes ([results](../results/cost/before.json)).
- Sorted: 462,161,304 bytes ([results](../results/cost/sorted.json)), which is
  64.1% less than before when sorted ([before](../results/cost/before.json)).
- Parquet: 156,372,874 bytes ([results](../results/cost/parquet.json)), which is
  87.8% less than before as Parquet ([before](../results/cost/before.json)).

What BigQuery on-demand would charge for those bytes is an estimate from its public price list,
<https://cloud.google.com/bigquery/pricing>, read on 2026-12-11
([estimate](../results/cost/estimate.json)). A run is every question asked once.

- Before: an estimated USD 7.36 per 1000 runs ([estimate](../results/cost/estimate.json)).
- Sorted: an estimated USD 2.74 per 1000 runs ([estimate](../results/cost/estimate.json)).
- Parquet: an estimated USD 1.24 per 1000 runs ([estimate](../results/cost/estimate.json)).

## Migration

PostgreSQL is the source and DuckDB the copy ([method](migration.md)).

- Rows: 20,921,249 trips and 265 zones compared in both engines
  ([row diff](../results/migration/diff.json)).
- Partitions: 32 partitions compared, by counts, checksums and a row diff, and
  0 partitions differ ([row diff](../results/migration/diff.json)).
- The table the agent reads is the checked copy without the 30 quarantined rows.
  It holds 20,921,219 rows; 0 rows are only in the agent's table and 0 only in the checked copy
  ([`agent_table`](../results/migration/diff.json)).
- Answers: Of the 12 answers, 4 are identical and 8 differ; the largest difference is less than a
  billionth of one percent ([answers](../results/migration/answers.json),
  [exact figures](migration.md)).
- Causes: 6 come from the order of floating-point sums and 2 from `numeric` against `DOUBLE`
  ([answers](../results/migration/answers.json)).
- Time for all the questions on this machine: 16.8 seconds in PostgreSQL and 0.27 seconds in DuckDB
  ([measures](../results/migration/cost.json)).
- Translation: 8 models, 10 data tests and 12 questions translate to Snowflake, BigQuery and
  Databricks SQL and read back ([results](../results/dialects/dialects.json),
  [method](dialects.md)).

## Scorecard

Scores go from zero to a hundred, each computed by a stated rule from committed files
([scorecard](../results/scorecard/scorecard.json), [rules](scorecard.md)).

| Dimension | Score |
| --- | --- |
| completeness | 100.00 |
| freshness | 100.00 |
| consistency | 100.00 |
| governance | 100.00 |
| access | not rated |

Access is not rated, for this reason: This warehouse has no users or roles of its own: the agent's
access controls belong to safe-data-agent and are not measured here.

## What this does not show

- The data was already almost clean, so the scores are high and no answer needed correcting.
- Nothing ran on Snowflake, BigQuery or Databricks, and a translation that compiles and reads back
  may still differ there.
- The estimate is not a bill, and Snowflake is not priced.
- PostgreSQL's bytes touched and DuckDB's bytes read are different measures, so no ratio of them is
  given.
- Times are of one machine.
- The AI agent was not run again; its SQL is the load.

## Reproduce

You need Linux, uv and a download of about 511 MB
([sources](../tests/fixtures/SOURCES.json), [the data](data.md)). Run from the repository root.

The file `results/cost/before.json` cannot be made again from the present models, because the table
is now stored in order. The commands below leave it as committed. Measuring again can change the
other results files, and the tests then fail until this page states the new numbers.

The dependencies, the DuckDB extension and the download:

```sh
uv sync
sh scripts/duckdb_extensions.sh
uv run --no-sync python -m sano.tlc fetch --out data/tlc
```

The build, with the quality measure ([pipeline](pipeline.md)):

```sh
uv run --no-sync python -m sano.quality --trips data/tlc/fhvhv_tripdata_2026-07.parquet \
  --zones data/tlc/taxi_zone_lookup.csv --manifest tests/fixtures/SOURCES.json \
  --pg data/pg --duckdb data/warehouse.duckdb --out results/quality/quality.json
```

The sorted table, the Parquet export and its measure ([cost](cost.md)):

```sh
.venv/bin/python -m sano.cost --duckdb data/warehouse.duckdb --trips tlc.trips --layout table \
  --out results/cost/sorted.json
.venv/bin/python -m sano.cost export --duckdb data/warehouse.duckdb --to data/parquet/trips
.venv/bin/python -m sano.cost --duckdb data/warehouse.duckdb --trips data/parquet/trips \
  --layout parquet --out results/cost/parquet.json
```

The migration, the dialects, the estimate and the scorecard:

```sh
.venv/bin/python -m sano.migrate diff --pg data/pg --duckdb data/warehouse.duckdb \
  --out results/migration/diff.json
.venv/bin/python -m sano.migrate answers --pg data/pg --duckdb data/warehouse.duckdb \
  --out results/migration/answers.json
.venv/bin/python -m sano.migrate cost --pg data/pg --duckdb data/warehouse.duckdb \
  --out results/migration/cost.json
.venv/bin/python -m sano.dialects --pg data/pg --duckdb data/warehouse.duckdb \
  --out results/dialects/dialects.json
.venv/bin/python -m sano.cost estimate --in results/cost/before.json \
  --in results/cost/sorted.json --in results/cost/parquet.json --out results/cost/estimate.json
.venv/bin/python -m sano.scorecard --out results/scorecard/scorecard.json
```

The tests:

```sh
.venv/bin/pytest
.venv/bin/ruff check .
```

## Licence

The code is under PolyForm Noncommercial 1.0.0 ([licence](../LICENSE.md)). The trip and zone data are
the TLC's, under the NYC Open Data Law ([sources](data.md)).
