# Data: sources, licence, slice

Only real TLC rows are used: no row is invented or edited. The full files are downloaded into
`data/tlc/` (git-ignored); the check uses the slice committed in `tests/fixtures/`, described by
`tests/fixtures/SOURCES.json`.

## Sources

| File | URL | Size (bytes) | SHA-256 |
|---|---|---|---|
| `fhvhv_tripdata_2026-07.parquet` | https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2026-07.parquet | 511176663 | `8da280d9d23813aae02a6e1d1d1caa8b96eb5e8d38efcbc9a570faf1e418f5a8` |
| `taxi_zone_lookup.csv` | https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv | 12331 | `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed` |

## Licence

Both files: NYC Open Data Law (NYC Administrative Code, Title 23, Chapter 5), named on
https://www.nyc.gov/opendata/get-started/what-is-open-data-, which says:

> New York City’s Open Data Law requires that data created by government agencies be ‘open by default.’

## Slice

`tests/fixtures/fhvhv_2026-07_slice.parquet` holds 1061 rows chosen by this rule:

> The first 500 rows of each licence HV0003 and HV0005 (hvfhs_license_num), plus the first 20 rows that show each class (negative_amount, non_positive_miles, non_positive_time, pickup_outside_month, dropoff_before_pickup, unknown_zone, duplicate_row, missing_required), plus, for each duplicate_row picked, the earlier copy it equals; each row once, in the source file's order, every column and type kept.

Rows that show each class (a row may show more than one; a class with 0 in the full file is not
in July 2026's data, and nothing is filled in):

| Class | Full file rows | Slice rows |
|---|---|---|
| `negative_amount` | 4331 | 21 |
| `non_positive_miles` | 1987 | 40 |
| `non_positive_time` | 29 | 20 |
| `pickup_outside_month` | 0 | 0 |
| `dropoff_before_pickup` | 1 | 1 |
| `unknown_zone` | 0 | 0 |
| `duplicate_row` | 0 | 0 |
| `missing_required` | 0 | 0 |

`tests/fixtures/taxi_zone_lookup.csv` is the whole zone lookup, unchanged.

## Commands

```
uv run --no-sync python -m sano.tlc fetch --out data/tlc
uv run --no-sync python -m sano.tlc slice --src data/tlc --out tests/fixtures
```
