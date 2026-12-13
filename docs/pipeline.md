## The pipeline

The TLC's July 2026 files go through four steps. No step edits or fills in a value.

1. **TLC files.** The trips (parquet) and the zone lookup (CSV), downloaded and verified by their
   SHA-256 with `uv run --no-sync python -m sano.tlc fetch --out data/tlc`.
2. **PostgreSQL `raw`.** The source database. `sano.load` puts every row and column of both files
   in `raw.trips` and `raw.zones`, and records each file's SHA-256 and rows in `raw.sources`.
3. **dbt on DuckDB.** DuckDB attaches PostgreSQL read-only, and `dbt build` runs the models and
   the tests of the raw data. A test reports what it finds and does not stop the build.
4. **The schemas in DuckDB.**
   - `staging`: `stg_trips` and `stg_zones`, views that show `raw` as it is.
   - `tlc`: `trips` and `zones`, the tables the agent reads. `tlc.trips` is stored ordered by
     `hvfhs_license_num, pickup_datetime`, so a question reads less of it
     ([cost.md](cost.md)).
   - `audit`: `trips_flagged` (every raw row with its lists), `trips_quarantine`,
     `trips_suspect` and `trips_strict`.

## The two levels

Each rule is in [quarantine.md](quarantine.md).

- **quarantine**: the row is impossible. It is left out of `tlc.trips` and kept in
  `audit.trips_quarantine` with every reason.
- **suspect**: the row is only doubtful. It stays in `tlc.trips`; `audit.trips_strict` is
  `tlc.trips` without it.

## The measurement

`sano.quality` runs the whole pipeline and writes `results/quality/quality.json`: the rows each
dbt test found, each quarantine reason stopped and each suspect flag marked, and the answer to
each of the agent's 12 answerable questions three ways:

- `raw`: on `staging`, before any check.
- `clean`: on `tlc`, without the impossible rows. **This is the firm number.**
- `strict`: on `audit.trips_strict`, without the suspect rows too. It is reported apart: those
  rows are only doubtful.

An answer counts as changed only beyond the question's own `tolerance_pct`.

`by_suspect` and `dbt_tests` count every raw row, quarantined ones included; `rows_suspect`
counts only the rows of `tlc.trips` with a flag.

## Reproduce

With the files fetched (step 1) and the DuckDB extension installed
(`scripts/duckdb_extensions.sh`):

```sh
uv run --no-sync python -m sano.quality --trips data/tlc/fhvhv_tripdata_2026-07.parquet --zones data/tlc/taxi_zone_lookup.csv --manifest tests/fixtures/SOURCES.json --pg data/pg --duckdb data/warehouse.duckdb --out results/quality/quality.json
```

A PostgreSQL in `data/pg` that already holds both files is not loaded again.
