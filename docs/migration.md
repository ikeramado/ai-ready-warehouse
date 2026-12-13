# Migration: PostgreSQL against its DuckDB copy

`sano.migrate` compares the source (`raw.trips`, `raw.zones`) with the copy compared with
PostgreSQL: `audit.trips_flagged`, which holds every raw row (without `row_id`, `reasons` and
`suspect`), and `tlc.zones`. The agent reads `tlc.trips`, the same rows without the quarantined
ones; the command also compares it, value by value, with the clean rows of `audit.trips_flagged`.
No step edits a row; the command only reads.

## Row diff

```sh
.venv/bin/python -m sano.migrate diff --pg data/pg --duckdb data/warehouse.duckdb --out results/migration/diff.json
```

Before anything, it checks that PostgreSQL holds the TLC's files (each `raw.sources` SHA-256 is
the manifest's, each `rows` is the table's count) and that every DuckDB row is clean or
quarantined. Then, for each pickup day of `trips` (one partition `all` for `zones`):

- **counts**: the rows of each engine.
- **checksum**: each engine computes it itself over the same text form of every row. A row's text
  is its values in table order joined by `chr(31)`, a null as `chr(30)`; a timestamp as
  `YYYY-MM-DD HH:MM:SS.ffffff`; an integer in decimal digits; text as it is. The row's hash is
  the integer of the first 15 hex digits of `md5(text)`; the partition's checksum is the exact
  sum of the hashes (a sum, so that two extra copies of a row change it; an exclusive or would
  not).
- **row diff**: inside DuckDB with PostgreSQL attached, `EXCEPT ALL` both ways.

`time_zones` shows that PostgreSQL's session `TimeZone` (`UTC` and `America/New_York`) does not
change a checksum: a `timestamp without time zone` is printed as it is stored.

### The text of a double

A double is printed with 17 significant digits in scientific form, `%.16e`
(`1.0000000000000001e-01`): `to_char(v, '9.9999999999999999EEEE')` in PostgreSQL and
`printf('%.16e', v)` in DuckDB, with `NaN`, `Infinity` and `-Infinity` spelled out. The engines'
default text differs (`1` and `1.0`, and `1e+15` against `1000000000000000.0`), and 17 digits tell
two doubles one ulp apart.

### The columns

| Table | Column | PostgreSQL | DuckDB |
|---|---|---|---|
| trips | hvfhs_license_num | text | VARCHAR |
| trips | dispatching_base_num | text | VARCHAR |
| trips | originating_base_num | text | VARCHAR |
| trips | request_datetime | timestamp without time zone | TIMESTAMP |
| trips | on_scene_datetime | timestamp without time zone | TIMESTAMP |
| trips | pickup_datetime | timestamp without time zone | TIMESTAMP |
| trips | dropoff_datetime | timestamp without time zone | TIMESTAMP |
| trips | pu_location_id | integer | INTEGER |
| trips | do_location_id | integer | INTEGER |
| trips | trip_miles | double precision | DOUBLE |
| trips | trip_time | bigint | BIGINT |
| trips | base_passenger_fare | double precision | DOUBLE |
| trips | tolls | double precision | DOUBLE |
| trips | bcf | double precision | DOUBLE |
| trips | sales_tax | double precision | DOUBLE |
| trips | congestion_surcharge | double precision | DOUBLE |
| trips | airport_fee | double precision | DOUBLE |
| trips | tips | double precision | DOUBLE |
| trips | driver_pay | double precision | DOUBLE |
| trips | shared_request_flag | text | VARCHAR |
| trips | shared_match_flag | text | VARCHAR |
| trips | access_a_ride_flag | text | VARCHAR |
| trips | wav_request_flag | text | VARCHAR |
| trips | wav_match_flag | text | VARCHAR |
| trips | cbd_congestion_fee | double precision | DOUBLE |
| zones | location_id | integer | INTEGER |
| zones | borough | text | VARCHAR |
| zones | zone | text | VARCHAR |
| zones | service_zone | text | VARCHAR |

### The totals

- Rows in PostgreSQL: trips 20921249, zones 265
- Rows in DuckDB: trips 20921249, zones 265
- Partitions compared: 32
- Partitions that differ: 0
- Rows of tlc.trips, the table the agent reads: 20921219; only there 0, only in the checked copy 0

These are the figures of `results/migration/diff.json`: the command above, run on the full month
of July 2026 (31 pickup days of `trips`, and `zones` as one partition) as `sano.quality` builds
it ([pipeline.md](pipeline.md), Reproduce).

## Same answers

The agent's 12 answerable questions, run natively in PostgreSQL (on `raw.trips` and `raw.zones`)
and in DuckDB (on `audit.trips_flagged` without `row_id`, `reasons` and `suspect`, and on
`tlc.zones`, never through the attach):

```sh
.venv/bin/python -m sano.migrate answers --pg data/pg --duckdb data/warehouse.duckdb --out results/migration/answers.json
```

Each difference has a kind, found by a rule. `type`: the two result types differ and one is
`numeric`/`DECIMAL`; `avg(t.trip_time / 60.0)` divides a `bigint` by a numeric constant, which
PostgreSQL computes in exact `numeric` and DuckDB in `DOUBLE`. `rounding`: both are floating point
and at most `1e-9` percent apart; the sum or average of a `double precision` column depends on the
order the rows are added. Any other difference is `unexplained`, and the command exits non-zero.

PostgreSQL runs without parallel workers, so its answer does not change with the session's time
zone: every answer is the same under `UTC` and `America/New_York` (`time_zones.same`). DuckDB adds
in parallel, so the last digits of its sums and averages can change from one run to the next; the
table is the committed `results/migration/answers.json`.

| question | PostgreSQL | DuckDB | equal | difference % | kind |
|---|---|---|---|---|---|
| uber_trips | 15215374 | 15215374 | yes | 0 |  |
| uber_shared_trips | 163473 | 163473 | yes | 0 |  |
| lyft_trips | 5705875 | 5705875 | yes | 0 |  |
| lyft_shared_trips | 2545 | 2545 | yes | 0 |  |
| uber_tips_manhattan | 9612893.32000043 | 9612893.319999028 | no | 1.46e-11 | rounding |
| uber_avg_trip_miles | 5.033571152441167 | 5.0335711524409374 | no | 4.55e-12 | rounding |
| uber_driver_pay_july_15 | 11198393.340000521 | 11198393.340000015 | no | 4.52e-12 | rounding |
| uber_avg_trip_minutes | 19.75529594167934 | 19.755295941679602 | no | 1.33e-12 | type |
| lyft_tips_manhattan | 3513113.640002933 | 3513113.6399999894 | no | 8.38e-11 | rounding |
| lyft_avg_trip_miles | 4.74262091633561 | 4.742620916336295 | no | 1.45e-11 | rounding |
| lyft_driver_pay_july_15 | 3346701.0899999626 | 3346701.090000005 | no | 1.27e-12 | rounding |
| lyft_avg_trip_minutes | 18.7865495213267 | 18.78654952132674 | no | 2.08e-13 | type |

## Cost of the change

The migration is one more change the cost slice measures: for each of the 12 answerable questions,
what PostgreSQL scanned and how long it took (before), and what DuckDB read and how long it took
on the migrated copy (after). Each side answers the same question as in `results/migration/answers.json`,
and the command refuses to write the file when an answer differs from it.

```sh
.venv/bin/python -m sano.migrate cost --pg data/pg --duckdb data/warehouse.duckdb --out results/migration/cost.json
```

| question | PostgreSQL time (ms) | PostgreSQL rows scanned | PostgreSQL bytes touched | DuckDB time (ms) | DuckDB rows scanned | DuckDB bytes read |
|---|---|---|---|---|---|---|
| uber_trips | 1335.0 | 20921249 | 4180279296 | 19.0 | 20921249 | 7340146 |
| uber_shared_trips | 1441.3 | 20921249 | 4180279296 | 18.7 | 20921249 | 14680180 |
| lyft_trips | 978.1 | 20921249 | 4180279296 | 12.4 | 20921249 | 7340151 |
| lyft_shared_trips | 1673.2 | 20921249 | 4180279296 | 19.1 | 20921249 | 14680185 |
| uber_tips_manhattan | 1788.4 | 20921249 | 4180303872 | 36.5 | 20921249 | 96469113 |
| uber_avg_trip_miles | 1442.3 | 20921249 | 4180279296 | 23.7 | 20921249 | 52953210 |
| uber_driver_pay_july_15 | 920.0 | 20921249 | 4180279296 | 35.5 | 20804235 | 137887866 |
| uber_avg_trip_minutes | 2315.0 | 20921249 | 4180279296 | 32.9 | 20921249 | 51904634 |
| lyft_tips_manhattan | 1474.5 | 20921249 | 4180303872 | 21.3 | 20921249 | 96469114 |
| lyft_avg_trip_miles | 1247.7 | 20921249 | 4180279296 | 16.7 | 20921249 | 52953211 |
| lyft_driver_pay_july_15 | 854.8 | 20921249 | 4180279296 | 13.1 | 20771467 | 140771451 |
| lyft_avg_trip_minutes | 1311.3 | 20921249 | 4180279296 | 18.3 | 20921249 | 51904635 |
| total | 16781.5 | 251054988 | 50163400704 | 267.4 | 250788192 | 725353896 |

PostgreSQL: `time_ms` is the median of 5 runs after one untimed run, in one connection with the
default settings. `rows_scanned` and `bytes_touched` come from one `EXPLAIN (ANALYZE, BUFFERS)` run
without parallel workers: the rows of `trips` its scans looked at (kept and filtered out), and the
pages it touched times the block size. `bytes_touched` counts PostgreSQL pages from its cache or the
disk, so it is not the same measure as DuckDB's `bytes_read`, the bytes the process asked the
operating system for. Times depend on the machine.

There is no dollar figure for the migration: the PostgreSQL here runs on this machine with no public
per-byte price, and `results/cost/estimate.json` already prices DuckDB's bytes on BigQuery's list.
