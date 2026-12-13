# The cost of the agent's load

The load is the SQL of safe-data-agent's 12 answerable questions. `sano.cost` runs them on a
built warehouse ([pipeline.md](pipeline.md)) and writes what DuckDB read for each one, how long
it took and its answer. Later layouts of the same trips are measured with the same command, and
their answers must be the same (`sano.cost.same_answers`).

## Measures

Each question is measured twice. The cold run happens once, in a fresh connection opened after
every other connection to the file is closed, with DuckDB's profiling on. It has to be fresh:
DuckDB keeps the blocks it has read, so a second query on the same instance reads nothing from
the file.

- `bytes_read`: how much `rchar` in `/proc/self/io` grew across the cold query, zones included:
  the bytes the process asked of its files through read calls, from the page cache or the disk
  alike. Opening the file is not counted. It includes about 100 bytes of reading the counter
  itself. Linux only: without `/proc/self/io` the command fails.
- `duckdb_bytes_read`: DuckDB's own figure (`io.total_bytes_read` of its profile), kept for
  reference only. It is not the measure because on DuckDB 2.0.1 and the full month it reports 0
  for the trip counts while the process reads about 45 MB for `uber_trips`.
- `row_groups_scanned`: the row groups of the trips that the cold run scanned.
- `row_groups_total`: the row groups of the trips there were to scan.
- `rows_scanned`: the rows scanned of the trips, as DuckDB's profile reports them.
- `files_read`: the parquet files read for the trips; null for the `table` layout.
- `time_ms`: the median of 5 warm runs' wall-clock times (`times_ms`), after 1 untimed run in
  the same connection. Times depend on the machine.

`totals` sums each measure but `files_read` over the 12 questions.

## Baseline

`results/cost/before.json` is the full month in `tlc.trips` as `sano.quality` builds it, before
any cost change. It starts after safe-data-agent's own speed fix, its daily summary table: that
table is not ported here, and only gains on top of it are measured.

## Sorted

`dbt/models/tlc/trips.sql` now ends with `order by hvfhs_license_num, pickup_datetime`, the
columns of safe-data-agent's index. The rows, columns and types are the same. DuckDB keeps each
row group's minimum and maximum, so a question skips the row groups of the other company and, for
the one-day questions, of the other days. `results/cost/sorted.json` is the same command on the
rebuilt full month, with `--out results/cost/sorted.json`. All 12 answers equal those of
`before.json`.

| question | row groups scanned before | row groups scanned sorted | row groups total before | row groups total sorted | bytes before | bytes sorted |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `uber_trips` | 174 | 124 | 175 | 171 | 45,351,019 | 32,768,118 |
| `uber_shared_trips` | 174 | 124 | 175 | 171 | 90,439,791 | 63,438,966 |
| `lyft_trips` | 173 | 48 | 175 | 171 | 45,351,023 | 12,845,175 |
| `lyft_shared_trips` | 173 | 48 | 175 | 171 | 90,439,792 | 25,165,943 |
| `uber_tips_manhattan` | 174 | 124 | 175 | 171 | 132,382,832 | 96,206,967 |
| `uber_avg_trip_miles` | 174 | 124 | 175 | 171 | 91,750,512 | 65,273,975 |
| `uber_driver_pay_july_15` | 174 | 7 | 175 | 171 | 194,248,817 | 6,029,431 |
| `uber_avg_trip_minutes` | 174 | 124 | 175 | 171 | 89,915,505 | 65,273,976 |
| `lyft_tips_manhattan` | 173 | 48 | 175 | 171 | 132,382,834 | 37,748,856 |
| `lyft_avg_trip_miles` | 173 | 48 | 175 | 171 | 91,488,371 | 29,098,104 |
| `lyft_driver_pay_july_15` | 173 | 3 | 175 | 171 | 193,200,243 | 2,883,704 |
| `lyft_avg_trip_minutes` | 173 | 48 | 175 | 171 | 89,915,507 | 25,428,089 |
| total | 2,082 | 870 | 2,100 | 2,052 | 1,286,866,246 | 462,161,304 |

The sorted table also packs into fewer row groups: 171, against 175 before. The total row sums
them over the 12 questions.

## Partitioned Parquet

`export` writes `tlc.trips` as parquet files, one folder per pickup day (`pickup_date=<day>/`),
the way BigQuery partitions a table by date, with each file ordered by
`hvfhs_license_num, pickup_datetime`, the way it clusters one:

```sh
.venv/bin/python -m sano.cost export --duckdb data/warehouse.duckdb --to data/parquet/trips
```

It writes a new folder beside `--to` and only then replaces `--to`, so a failed export leaves the
earlier one whole. It replaces only an earlier export or an empty folder.

`results/cost/parquet.json` is the questions measured on those files:

```sh
.venv/bin/python -m sano.cost --duckdb data/warehouse.duckdb --trips data/parquet/trips --layout parquet --out results/cost/parquet.json
```

The two one-day questions filter on `pickup_datetime`, and `AND t.pickup_date = '2026-07-15'` was
added to their SQL because DuckDB skips folders only for a filter on `pickup_date` itself, while
a BigQuery table partitioned on `DATE(pickup_datetime)` would derive it. All 12 answers equal
those of `before.json`.

The month's export has 31 folders, 31 files and 185 row groups. A question skips 31 minus its
files read, and 185 minus its row groups scanned: only the one-day questions skip files (30 each).
`before.json` and `sorted.json` read a table, so they count no files (`-`).

| question | files read before | files read sorted | files read parquet | row groups scanned before | row groups scanned sorted | row groups scanned parquet | bytes before | bytes sorted | bytes parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `uber_trips` | - | - | 31 | 174 | 124 | 136 | 45,351,019 | 32,768,118 | 1,025,830 |
| `uber_shared_trips` | - | - | 31 | 174 | 124 | 136 | 90,439,791 | 63,438,966 | 1,520,542 |
| `lyft_trips` | - | - | 31 | 173 | 48 | 80 | 45,351,023 | 12,845,175 | 1,022,517 |
| `lyft_shared_trips` | - | - | 31 | 173 | 48 | 79 | 90,439,792 | 25,165,943 | 1,163,354 |
| `uber_tips_manhattan` | - | - | 31 | 174 | 124 | 136 | 132,382,832 | 96,206,967 | 32,301,306 |
| `uber_avg_trip_miles` | - | - | 31 | 174 | 124 | 136 | 91,750,512 | 65,273,975 | 30,902,813 |
| `uber_driver_pay_july_15` | - | - | 1 | 174 | 7 | 5 | 194,248,817 | 6,029,431 | 2,607,359 |
| `uber_avg_trip_minutes` | - | - | 31 | 174 | 124 | 136 | 89,915,505 | 65,273,976 | 30,692,811 |
| `lyft_tips_manhattan` | - | - | 31 | 173 | 48 | 80 | 132,382,834 | 37,748,856 | 16,476,130 |
| `lyft_avg_trip_miles` | - | - | 31 | 173 | 48 | 80 | 91,488,371 | 29,098,104 | 22,185,102 |
| `lyft_driver_pay_july_15` | - | - | 1 | 173 | 3 | 2 | 193,200,243 | 2,883,704 | 1,026,459 |
| `lyft_avg_trip_minutes` | - | - | 31 | 173 | 48 | 80 | 89,915,507 | 25,428,089 | 15,448,651 |
| total | - | - | 312 | 2,082 | 870 | 1,086 | 1,286,866,246 | 462,161,304 | 156,372,874 |

The files cost fewer bytes than either table, but more row groups than the sorted table for the
questions on the whole month, and the warm times total more: about 231 ms against 86 ms for the
sorted table on the machine that measured them. For a parquet scan DuckDB's `rows_scanned` counts
only the rows that pass the filters it applies in the scan.

## Estimate

What the 12 questions would be charged on BigQuery on-demand. Each figure is an estimate from a
public price list, not a bill: nothing ran on BigQuery, and the bytes DuckDB read
(`bytes_read`) stand in for the bytes BigQuery would process, which it counts its own way.

The price is $6.25 per TiB (2^40 bytes), from <https://cloud.google.com/bigquery/pricing>, read
on 2026-12-11. The page's free first TiB per month is not subtracted.

The rule, for each question: `bytes_read` is rounded up to a whole MB (1 MB = 2^20 bytes), then
raised to at least 10 MB for each table the SQL references (the layout's trips and `tlc.zones`),
and at least 10 MB for the query. A run is the 12 questions asked once.

| results file | layout | estimated USD per run | estimated USD per 1000 runs |
| --- | --- | ---: | ---: |
| `results/cost/before.json` | table | 0.007361173629760742 | 7.361173629760742 |
| `results/cost/sorted.json` | table | 0.0027358531951904297 | 2.7358531951904297 |
| `results/cost/parquet.json` | parquet | 0.001239776611328125 | 1.239776611328125 |

Snowflake is not priced: it bills warehouse time, not bytes, and local DuckDB times say nothing
about a Snowflake warehouse.

`results/cost/estimate.json` has each question's billed bytes and USD. This command writes it
from the three results files, without a network:

```sh
.venv/bin/python -m sano.cost estimate --in results/cost/before.json --in results/cost/sorted.json --in results/cost/parquet.json --out results/cost/estimate.json
```

## Reproduce

With the warehouse built (pipeline.md, Reproduce):

```sh
.venv/bin/python -m sano.cost --duckdb data/warehouse.duckdb --trips tlc.trips --layout table --out results/cost/before.json
```

That command made the baseline, with the trips not yet ordered. On a warehouse built now, pass
`--out results/cost/sorted.json`, so that `before.json` is not rewritten.
