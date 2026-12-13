# An agent's typical calls before and after slice 5's optimize

`latency.json`: `python -m evals.latency_run --dsn <superuser dsn> --out <this folder> --repeat 5`,
run 2026-12-04 on a reflink copy of the loaded data. "Before" is the database as M loaded it until
slice 5 (no index, no statistics, no daily table), with JIT already off for the agent roles, since
`security.apply` sets that before the first phase. "After" is the same copy after `load.optimize`.
The project's tests were running on the same machine during part of the "before" phase.

- Before: 24 of 35 calls hit the 10 s statement timeout, all 20 `query_metric` calls among them.
- After: 0 of 35; medians from 25 ms (a one-day metric) to 407 ms (a count of all the company's trips).
- `optimize` took 224 s, most of it building `tlc.daily`. Each approved change now rebuilds it, so
  running an approved change takes minutes on this data.

`same_answers` in `latency.json` reads `trips_on_day: no ok answer before`: no metric answered before,
so the file could not compare them. `compare_daily.json` does, with `compare_daily.py` (this folder):
each of the four `query_metric` calls computed from `tlc.trips` (300 s budget) and from `tlc.daily`
gave the same rows, keys exactly and values within a relative 1e-9. From the trips they took 4 to 78 s
even with the index and statistics; from the daily table 0.02 to 0.07 s.
