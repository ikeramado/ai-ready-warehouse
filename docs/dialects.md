# Dialects

Every model, every data test and each of the agent's 12 questions, translated from DuckDB SQL to
Snowflake, BigQuery and Databricks SQL with SQLGlot.

## Command

```
.venv/bin/python -m sano.dialects --pg data/pg --duckdb data/warehouse.duckdb --out results/dialects/dialects.json
```

It starts the cluster, runs `dbt compile`, reads the compiled SQL of every model and data test of
the manifest, translates each with the 12 questions, and stops the cluster. It exits non-zero when a
translation fails, after writing the file. `results/dialects/dialects.json` was made on the full
month built by `sano.quality`; the compiled SQL is the same on the slice.

## What this shows

The check is SQLGlot's translation read back into DuckDB and run on the slice, not a run on
Snowflake, BigQuery or Databricks. For each node and dialect, SQLGlot translates the SQL (`translate`),
parses the translation in its own dialect (`read_back`) and writes that parse as DuckDB SQL
(`round_trip`); the test suite runs the original and the round trip on the slice and compares the rows.
It does not show that the translated SQL runs on those engines or gives the same rows there.

## Where a translation that compiles may still differ

`row_id` of `trips_flagged` is built from `cast(<column> as varchar)` of every column. Each engine
prints a double in its own way, so a translation that compiles can still give another `row_id`
on the engine itself; the round trip back to DuckDB does not show it.

## Two forms that gave other rows

- `len(reasons)` and `len(suspect)` (in `trips`, `trips_quarantine`, `trips_strict` and
  `trips_suspect`): SQLGlot writes `LENGTH(...)` for Snowflake and BigQuery, a text length, which
  comes back as the length of the text `'[]'` (2, never 0), so `trips` gave 0 rows instead of 1040.
  They are now `array_length(reasons)` and `array_length(suspect)`, which translate to `ARRAY_SIZE`,
  `ARRAY_LENGTH` and `SIZE` and round-trip to the same rows.
- `generate_series(...) as days (day)` in `month_complete`: for BigQuery and Databricks it came
  back as `UNNEST(GENERATE_SERIES(...)) AS _t0(days)` and `days.day` failed to bind. It is now a
  recursive CTE (`with recursive days as (select date '2026-07-01' as day union all select
  cast(day + interval 1 day as date) from days where day < date '2026-07-31')`), which round-trips
  to the same 62 rows in all three.

`duplicate_row` used `cross join lateral range(...) as later (copy_number)`, which SQLGlot cannot
translate to BigQuery; it now takes its copy numbers from a `row_number`.

## Result

Each cell is `ok` or the step that failed.

| node | snowflake | bigquery | databricks |
|---|---|---|---|
| model.trips | ok | ok | ok |
| model.zones | ok | ok | ok |
| model.stg_trips | ok | ok | ok |
| model.stg_zones | ok | ok | ok |
| model.trips_strict | ok | ok | ok |
| model.trips_suspect | ok | ok | ok |
| model.trips_quarantine | ok | ok | ok |
| model.trips_flagged | ok | ok | ok |
| test.duplicate_row | ok | ok | ok |
| test.missing_required | ok | ok | ok |
| test.negative_amount | ok | ok | ok |
| test.non_positive_time | ok | ok | ok |
| test.month_complete | ok | ok | ok |
| test.non_positive_miles | ok | ok | ok |
| test.pickup_outside_month | ok | ok | ok |
| test.month_fresh | ok | ok | ok |
| test.unknown_zone | ok | ok | ok |
| test.dropoff_before_pickup | ok | ok | ok |
| question.uber_trips | ok | ok | ok |
| question.uber_shared_trips | ok | ok | ok |
| question.lyft_trips | ok | ok | ok |
| question.lyft_shared_trips | ok | ok | ok |
| question.uber_tips_manhattan | ok | ok | ok |
| question.uber_avg_trip_miles | ok | ok | ok |
| question.uber_driver_pay_july_15 | ok | ok | ok |
| question.uber_avg_trip_minutes | ok | ok | ok |
| question.lyft_tips_manhattan | ok | ok | ok |
| question.lyft_avg_trip_miles | ok | ok | ok |
| question.lyft_driver_pay_july_15 | ok | ok | ok |
| question.lyft_avg_trip_minutes | ok | ok | ok |
