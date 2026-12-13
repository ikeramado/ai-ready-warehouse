# AI-Ready Warehouse

**The data was clean. Even so,
[6 of an AI agent's 12 answers](results/definitions/definitions.json) moved by more than 1% when one
definition changed.** On the same [20.9 million real trips](results/quality/quality.json), I made those
questions read 87.8% less ([before](results/cost/before.json), [after](results/cost/parquet.json)), then
compared every row across two databases: [0 rows different](results/migration/diff.json).

Putting AI on your Snowflake, BigQuery or Databricks? I find what would make its answers wrong, make its
questions read less, and prove that a migration kept your numbers. [The services](#services).

By Iker Amado · December 2026

<img src="docs/receipts/question.svg" width="100%" alt="The same question, how long is the average Lyft trip, prints two receipts: 4.74 miles when trips leaving the city are included, 4.10 when they are left out. 13.5% apart, with no error on either.">

## The problems at a glance

| What you may be facing | What I did here | The proof | Service |
| --- | --- | --- | --- |
| Nobody knows if the data is fit for AI | Checked every row and kept each rejected one with its reason | [30 impossible rows in 20,921,249; 0 of 12 answers changed](results/quality/quality.json) | Data audit |
| Two teams, two numbers, both "right" | Measured the answers again under another definition | [6](results/definitions/definitions.json) of [12 answers](results/quality/quality.json) moved; in 4, the question did not say which was meant | Data audit |
| Every question reads far too much | Stored the data in the order the questions need | 87.8% less read ([before](results/cost/before.json), [after](results/cost/parquet.json)), same answers | Cost reduction |
| A migration might change the numbers | Compared every row and every answer | [0 rows different](results/migration/diff.json); answers equal to [less than a billionth of one percent](results/migration/answers.json) | Proven migration |

## Clean data, two answers

How long is the average Lyft trip? [4.74 miles, or 4.10](results/definitions/definitions.json) if trips
that leave the city do not count. The question does not say, and nothing looks broken: the query is
valid and the rows are clean.

Ask how many Uber trips were "shared" and the gap is wider:
[163,473 were matched with another passenger, 286,905 asked to be](results/definitions/definitions.json).

In your company it is "revenue" or "active customer". An agent can pick one reading, sound certain, and
never mention the other.

**For you:** the questions that have two answers, how far apart they are, and the definition to write
down. [See a sample audit](docs/sample-audit.md).

## The same answers, reading far less

<img src="docs/receipts/cost.svg" width="100%" alt="One question about a single day read 194 MB before and 2.6 MB after, 98.7% less, with the same answer. Each receipt is as long as the data it read: the first runs off the picture.">

One question asked about a single day and read [194 MB](results/cost/before.json). With the data split
by day, and the day named in the query, it read [2.6 MB](results/cost/parquet.json). All 12 questions
together went from [1,287 MB](results/cost/before.json) to [156 MB](results/cost/parquet.json), which is
87.8% less, and every answer stayed the same. [How it was measured](docs/cost.md).

**For you:** your heaviest queries, measured before and after, with proof that the answers did not move.

## A migration you can check

<img src="docs/receipts/migration.svg" width="100%" alt="Two receipts, PostgreSQL and DuckDB, list the trips of each day of July 2026. All 31 days match, 20,921,249 trips in each. Rows different: 0.">

I moved the data from PostgreSQL to DuckDB and compared
[all 20,921,249 trips](results/migration/diff.json) by counts, checksums and a row-by-row diff:
0 rows different. Of the [12 answers](results/migration/answers.json), 4 are identical and 8 differ only
in their last digits, each with its cause named. [The method](docs/migration.md).

**For you:** a report your finance team can check before you switch the old system off.

## What I caught

**A translation that worked and came back empty.** Translated for Snowflake and BigQuery and read back,
one function had become another. There was no error, only a table with no rows in it. I saw it because I
compare results, not just whether the query runs. [What changed](docs/dialects.md).

**A meter that read zero.** The database reported [0 bytes](results/cost/before.json) for a query that
had read [45 MB](results/cost/before.json). So I measured at the operating system instead: a saving is
only as good as its meter. [The measure](docs/cost.md).

**A result I did not expect.** I chose this data because it was known to have quality problems. Setting
the impossible rows aside changed [0 of the 12 answers](results/quality/quality.json). I report that, and
I went looking for what did change them: the definitions. [The measurements](docs/definitions.md).

## What this does not show

- This is one month of public data, not a client's warehouse.
- This project did not run on Snowflake, BigQuery or Databricks. In its sister project,
  safe-data-agent, the same questions ran on Snowflake, and
  [all 12 gave the expected answer](baseline/safe-data-agent/evals/results/2026-12-05-snowflake/sf_compare.json).
- Reading less is not a smaller bill by itself. Yours depends on your platform and your contract, so I
  measure before I promise.

## Services

Fixed scope and fixed price, agreed in writing. You describe your setup, I reply with both. No calls
needed.

1. **Data audit for AI.** The questions your business asks, checked against your data: what is wrong,
   what is ambiguous, and what to fix first. [A sample audit](docs/sample-audit.md).

2. **Cost reduction.** Your heaviest queries made to read less, with the same answers before and after.

3. **Proven migration.** Every row and every key number compared, and every difference explained.

Reach me on [Upwork](https://www.upwork.com/freelancers/~018a26d02cfcd93639). If your agent also needs
safe access to the database, see
[safe-data-agent](https://github.com/ikeramado/safe-data-agent).

## For engineers

- [Every result, its source and the commands to run it yourself](docs/results.md)
- [The code that draws the receipts](docs/receipts/draw.py) from the results files
- [The pipeline](docs/pipeline.md), [the quality rules](docs/quarantine.md) and
  [the data](docs/data.md)

## Licence

Free for noncommercial use under the [PolyForm Noncommercial License](LICENSE.md). To use it at a
company, get in touch. The trip and zone data are the TLC's, New York City's Taxi and Limousine
Commission ([sources](docs/data.md)).
