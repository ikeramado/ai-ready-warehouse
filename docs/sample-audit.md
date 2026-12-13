# Sample audit: can an AI agent trust this warehouse?

## Summary

Not yet: the rows are almost clean, but some averages depend on a definition nobody has written down.
The audit ran the agent's 12 questions on the raw and on the checked rows, and 0 of them changed beyond tolerance because of impossible rows
([quality results](../results/quality/quality.json)).
With the same rows, 6 change under another reading of their measure, and 4 of those have a reading the question's words leave open
([definition results](../results/definitions/definitions.json)).
This is a sample on public data and the author's own project, not a client's.

## What was audited

The data is the high-volume for-hire trips of July 2026 published by New York City's Taxi and
Limousine Commission (TLC): 20,921,249 raw rows ([quality results](../results/quality/quality.json)).

The load is the SQL of the 12 answerable questions of safe-data-agent, the sister project's agent
([provenance](../baseline/safe-data-agent/PROVENANCE.md),
[quality results](../results/quality/quality.json)).

The starting point is the TLC's raw rows as loaded, and for the bytes read the first DuckDB table,
before it was sorted ([before](../results/cost/before.json)).

Each finding has a severity:

- `High`: at least one of the agent's answers changes beyond its own tolerance.
- `Medium`: no answer changes, and the questions read bytes they do not need: the total bytes read
  by the 12 questions (`totals.bytes_read`) is lower in at least one other layout of the same trips
  that gives the same answers ([before](../results/cost/before.json)).
- `Low`: neither.

## Findings

| Finding | Severity | Status | Source |
| --- | --- | --- | --- |
| F1 Trips outside the city are inside the averages | High | Open | [definitions](../results/definitions/definitions.json) |
| F2 Lyft's trip time is not its clock | High | Open | [definitions](../results/definitions/definitions.json) |
| F3 Two flags can mean a shared trip | High | Open | [definitions](../results/definitions/definitions.json) |
| F4 Every question reads far more than it needs | Medium | Fixed here | [before](../results/cost/before.json), [sorted](../results/cost/sorted.json), [Parquet](../results/cost/parquet.json) |
| F5 Impossible rows reach the agent | Low | Fixed here | [quality](../results/quality/quality.json) |
| F6 Doubtful rows are not marked | Low | Fixed here | [quality](../results/quality/quality.json) |

### F1 Trips outside the city are inside the averages

Severity: `High`.

- Evidence: A trip that begins or ends in the TLC's unknown zone, or in its zone named
  `Outside of NYC`, is averaged with the rest. Uber has 693,826 such trips and Lyft has 285,374
  such trips. Without them, Uber's average miles fall from 5.03 to 4.46 (11.4%) and Lyft's average
  miles fall from 4.74 to 4.10 (13.5%). Without them, Uber's average minutes fall from 19.76 to
  18.86 (4.6%) and Lyft's average minutes fall from 18.79 to 17.77 (5.4%)
  ([definition results](../results/definitions/definitions.json)). Newark Airport is
  outside the city but has its own zone, so trips to or from it are counted as in the city here,
  both in the counts and in the averages without the others ([definitions](definitions.md)).
- Why it matters: A question about the average trip does not say whether trips that leave the city
  count, so either figure could be given as the answer.
- Fix: The data's owner chooses whether these trips count, and the chosen definition is written in
  the column's description, where the agent reads it. Here no reading is called the right one.
- Status: Open

### F2 Lyft's trip time is not its clock

Severity: `High`.

- Evidence: The recorded trip time is more than a minute away from drop-off minus pick-up in
  553 Uber trips and in 621,708 Lyft trips. By the clock, Uber's average minutes stay at 19.76
  (less than 0.1%) and Lyft's average minutes fall from 18.79 to 18.44 (1.8%)
  ([definition results](../results/definitions/definitions.json)).
- Why it matters: A trip's duration can be taken from either field, and for Lyft the answer
  depends on which. Which of the two fields is wrong is not known.
- Fix: The data's owner chooses the field that means duration, and writes it in the column's
  description, where the agent reads it. Here no reading is called the right one.
- Status: Open

### F3 Two flags can mean a shared trip

Severity: `High`.

- Evidence: One flag says the passenger asked for a shared trip, the other that the trip was matched
  with another passenger. Uber counts 163,473 trips by the match flag and 286,905 by the request
  flag. Lyft counts 2,545 trips by the request flag and 2,340 by the match flag, and
  2,255 Lyft trips have the match flag without the request flag
  ([definition results](../results/definitions/definitions.json)).
- Why it matters: The agent's own questions say which flag they mean, so the risk is a question
  that only says "shared".
- Fix: The data's owner chooses what "shared" means on its own, and writes it in the column's
  description of each flag. Here no reading is called the right one.
- Status: Open

### F4 Every question reads far more than it needs

Severity: `Medium`.

- Evidence: On the first table the agent's questions read 1,286,866,246 bytes before
  ([before](../results/cost/before.json)). With the table stored in order they read
  462,161,304 bytes sorted ([sorted](../results/cost/sorted.json)), which is 64.1% less when sorted
  ([before](../results/cost/before.json)). As Parquet files split by day they read
  156,372,874 bytes as Parquet ([Parquet](../results/cost/parquet.json)), which is
  87.8% less as Parquet ([before](../results/cost/before.json)). The answers are the same.
- Why it matters: The same answers can be had while reading much less of the data.
- Fix: Store the table in order, or as Parquet split by day.
- Status: Fixed here

### F5 Impossible rows reach the agent

Severity: `Low`.

- Evidence: The checks stop 30 rows as impossible: 29 with no positive trip time and
  1 with a drop-off before its pick-up. Taking them out changes 0 of the agent's answers beyond
  tolerance ([quality results](../results/quality/quality.json)).
- Why it matters: No answer moves today, but nothing in the raw table stops a later load from
  bringing rows that do move one.
- Fix: Impossible rows are quarantined with their reason and left out of the table the agent reads
  ([rules](quarantine.md)).
- Status: Fixed here

### F6 Doubtful rows are not marked

Severity: `Low`.

- Evidence: The checks find 6,202 doubtful rows, such as negative amounts or trips of no distance.
  Leaving them out as well changes 0 answers beyond tolerance
  ([quality results](../results/quality/quality.json)).
- Why it matters: Without a mark, a reader cannot tell a doubtful row from a sound one.
- Fix: Doubtful rows stay in the table, are flagged with their reason and can be left out
  ([rules](quarantine.md)).
- Status: Fixed here

## What was sound

- Zones: 0 trips name a zone that is not in the lookup
  ([quality results](../results/quality/quality.json)).
- Repeats: 0 rows are repeated ([quality results](../results/quality/quality.json)).
- Required values: 0 rows miss a required value
  ([quality results](../results/quality/quality.json)).
- Month: 0 pickups fall outside the month ([quality results](../results/quality/quality.json)).
- Published figures: 4 anchored questions equal the TLC's published figures on raw data
  ([quality results](../results/quality/quality.json)).
- Driver pay: counting it by drop-off day instead of pick-up day, 0 pay answers change beyond
  tolerance. On the day the questions ask about, Uber's pay falls from 11,198,393 dollars to
  11,141,948 dollars (0.5%) and Lyft's pay falls from 3,346,701 dollars to 3,321,259 dollars (0.8%)
  ([definition results](../results/definitions/definitions.json)).

## What to do first

1. Choose the definitions and write them where the agent reads them (F1, F2, F3).

2. Store the table in order, or as Parquet split by day (F4).

3. Keep the checks running on each load (F5, F6).

## What this audit does not cover

- One month and one source: other months and other data may hold other problems.
- Who can read what (access) belongs to safe-data-agent and was not audited here.
- Nothing ran on Snowflake, BigQuery or Databricks, and nothing here is a claim about a bill.
- The agent was not run again: its SQL is the load.
- The 1% tolerance is the questions' own ([quality results](../results/quality/quality.json)), and
  another tolerance gives another list.
