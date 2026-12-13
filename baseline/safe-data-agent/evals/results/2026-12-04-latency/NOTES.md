# Why the agent's reads were slow: a diagnosis

Run 2026-12-04, before slice 5, with `diagnose.py` (this folder). On a reflink copy of the loaded data,
it ran four reads as `sda_uber` with a 120 s budget, after an `ANALYZE` it added itself, then built an
index on `pickup_datetime` and ran them again. Plans are in `results.json`.

Found: `tlc.trips` (3988 MB) had no index and had never been analyzed; Postgres ran with its default
128 MB of shared buffers, so each read went through the whole table; JIT took 0.3 to 1.1 s of each
plan. Reads that do not use the index (the whole-table count, the month by borough) varied from about
1 to 4 s between runs with the cache and JIT, not because of the index. Slice 5 followed from this.
