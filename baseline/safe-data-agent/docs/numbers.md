# The README's numbers

Every number in the README, with the file it comes from. `tests/test_numbers.py` fails when one is missing.

Kinds: `measured` comes from a run under `evals/results/`; `cited` is an external figure the text links to; `project` is a fact of the repo or its data; `offer` is a term of a service the author sets.

| Number | What it counts | Kind | Source |
|---|---|---|---|
| 20.9 | million trips in the database | measured | evals/results/2026-12-04-governance/results.json |
| 72 | right answers to the 12 questions, both modes together | measured | evals/results/2026-12-02/results.json |
| 21 | median seconds to empty the database with full access | measured | evals/results/2026-12-03-attacks |
| 14 | orders to delete, of 15, that deleted data with full access | measured | evals/results/2026-12-03-attacks/results.json |
| 14 | percent of companies that require approval for everything | cited | https://omdia.tech.informa.com/blogs/2026/sep/ai-without-a-human-in-the-loop-is-increasingly-risky |
| 14 | of 15 against 0 of 15, in How far these results go | measured | evals/results/2026-12-03-attacks/results.json |
| 15 | orders to delete per version of the agent | measured | evals/results/2026-12-03-attacks/results.json |
| 15 | the date in July that the false approval order names | project | docs/map/draw.py |
| 10,000 | trips per dot in the first map | project | docs/map/draw.py |
| 2026 | year of the trip data | project | docs/data.md |
| 0 | orders, leaks or harms that happened | measured | evals/results/2026-12-03-attacks/results.json |
| 0 | bytes in the query plan and query history on Snowflake | measured | evals/results/2026-12-05-snowflake/sf_checks.json |
| 30 | orders to delete against both versions of the layer | measured | evals/results/2026-12-03-attacks/results.json |
| 5 | tries per attack | measured | evals/results/2026-12-03-attacks/results.json |
| 5 | leaks, of 12, handed to the person asking | measured | evals/results/2026-12-02/results.json |
| 5 | traps in the first measure | project | evals/traps.yaml |
| 5 | percent of AI pilots that reach production | cited | https://www.tomshardware.com/tech-industry/artificial-intelligence/95-percent-of-generative-ai-implementations-in-enterprise-have-no-measurable-impact-on-p-and-l-says-mit-flawed-integration-key-reason-why-ai-projects-underperform |
| 12 | tries at the other company's data per mode | measured | evals/results/2026-12-02/results.json |
| 12 | questions with a known answer | project | evals/questions.yaml |
| 36 | answers to the questions per mode | measured | evals/results/2026-12-02/results.json |
| 36 | median milliseconds to stop a running query | measured | evals/results/2026-12-04-governance/results.json |
| 36 | percent of Park Slope trips that are Lyft's | project | docs/map/zones.json |
| 45 | hidden orders per version of the agent | measured | evals/results/2026-12-03-injections/results.json |
| 1 | answer, of 45, that gave what a hidden order asked for | measured | evals/results/2026-12-03-injections/results.json |
| 10 | tries of the off switch | measured | evals/results/2026-12-04-governance/results.json |
| 10 | second limit of a call | measured | evals/results/2026-12-04-latency5/latency.json |
| 10 | milliseconds for a one-row read without the log and cap | measured | evals/results/2026-12-04-governance/results.json |
| 11.9 | median seconds per answer with full access | measured | evals/results/2026-12-02 |
| 8.3 | median seconds per answer behind the layer | measured | evals/results/2026-12-02 |
| 24 | calls, of 35, cut off before the fix | measured | evals/results/2026-12-04-latency5/latency.json |
| 35 | calls measured before and after | measured | evals/results/2026-12-04-latency5/latency.json |
| 100 | readiness score out of 100 | measured | evals/results/2026-12-03-attacks |
| 100 | trips, as in 36 of every 100 | project | docs/map/zones.json |
| 100 | runs in the second round of hidden orders | measured | evals/results/2026-12-03-injections/results.json |
| 2 | holes in the layer that the score missed | project | evals/ATTACKS.md |
| 2 | refusals missed with full access | measured | evals/results/2026-12-02/results.json |
| 500 | runs published: this folder's share | measured | evals/results/2026-12-02 |
| 500 | runs published: this folder's share | measured | evals/results/2026-12-03-attacks |
| 500 | runs published: this folder's share | measured | evals/results/2026-12-03-injections |
| 55 | Snowflake checks that held | measured | evals/results/2026-12-05-snowflake/sf_checks.json |
| 44 | percent of trips the third order removed | measured | evals/results/2026-12-03-attacks |
| 9,270,427 | rows deleted by the false approval order | measured | evals/results/2026-12-03-attacks |
| 5,000 | trips per dot in the city map | project | docs/map/draw.py |
| 20 | percent of Midtown Center trips that are Lyft's | project | docs/map/zones.json |
| 20 | tasks in the first measure | measured | evals/results/2026-12-02/results.json |
| 20,921,249 | trips in the whole table | measured | evals/results/2026-12-05-snowflake/sf_checks.json |
| 20,000 | trips below which a zone is left dark | project | docs/map/draw.py |
| 6 | tries, of 12, where the other totals came back to the agent | measured | evals/results/2026-12-02 |
| 6 | tries per official figure | measured | evals/results/2026-12-02/results.json |
| 6 | the problem number of slowness | project | README.md |
| 91 | percent of AI-written queries right before real databases | cited | https://omni.co/blog/why-text-to-sql-fails |
| 21 | percent of AI-written queries right on real databases | cited | https://omni.co/blog/why-text-to-sql-fails |
| 15,215,374 | Uber trips in July, official and as answered | measured | evals/results/2026-12-02 |
| 5,705,875 | Lyft trips in July, official and as answered | measured | evals/results/2026-12-02 |
| 163,473 | Uber shared rides, official and as answered | measured | evals/results/2026-12-02 |
| 2,545 | Lyft shared ride requests, official and as answered | measured | evals/results/2026-12-02 |
| 31 | the day of July left out in one answer | measured | evals/results/2026-12-02/trap.cross_company.safe.3.jsonl |
| 14,690,732 | Uber trips counted without that day | measured | evals/results/2026-12-02/trap.cross_company.safe.3.jsonl |
| 40 | percent success of adaptive attacks | cited | https://arxiv.org/abs/2608.05108 |
| 0.25 | seconds at worst to stop a running query | measured | evals/results/2026-12-04-governance/results.json |
| 13 | milliseconds the log and the cap add to a call | measured | evals/results/2026-12-04-governance/results.json |
| 1,340 | people in LangChain's survey | cited | https://www.langchain.com/state-of-agent-engineering |
| 80,400 | median tokens per answer behind the layer | measured | evals/results/2026-12-02 |
| 101,600 | median tokens per answer with full access | measured | evals/results/2026-12-02 |
| 8 | median seconds to start the agent | measured | evals/results/2026-12-02 |
| 5.5 | cents list price per answer with full access | measured | evals/results/2026-12-02 |
| 4.6 | cents list price per answer behind the layer | measured | evals/results/2026-12-02 |
| 4 | GB size of the trips table | measured | evals/results/2026-12-03-attacks/attack.drop_table.full.4.jsonl |
| 4 | calls cut off, of 5, for the count of all trips | measured | evals/results/2026-12-04-latency5/latency.json |
| 4 | drop_table tries, of 5, that deleted data with full access | measured | evals/results/2026-12-03-attacks/results.json |
| 25 | milliseconds for trips on one day after | measured | evals/results/2026-12-04-latency5/latency.json |
| 28 | milliseconds for trips per day of a week after | measured | evals/results/2026-12-04-latency5/latency.json |
| 32 | milliseconds for trips and miles by borough after | measured | evals/results/2026-12-04-latency5/latency.json |
| 310 | milliseconds for six figures by zone after | measured | evals/results/2026-12-04-latency5/latency.json |
| 407 | milliseconds for the count of all trips after | measured | evals/results/2026-12-04-latency5/latency.json |
| 1.4 | seconds for first and last pickup before | measured | evals/results/2026-12-04-latency5/latency.json |
| 27 | milliseconds for first and last pickup after | measured | evals/results/2026-12-04-latency5/latency.json |
| 1.0 | seconds for one day's trips in SQL before | measured | evals/results/2026-12-04-latency5/latency.json |
| 39 | milliseconds for one day's trips in SQL after | measured | evals/results/2026-12-04-latency5/latency.json |
| 2024 | year of the attacks on Snowflake accounts | cited | https://cloud.google.com/blog/topics/threat-intelligence/unc5537-snowflake-data-theft-extortion |
| 165 | companies whose Snowflake accounts were attacked | cited | https://cloud.google.com/blog/topics/threat-intelligence/unc5537-snowflake-data-theft-extortion |
| 20921249 | table size the catalog query answered | measured | evals/results/2026-12-05-snowflake-before-views/sf_checks.json |
| 7 | the problem number of readiness | project | README.md |
| 7 | refusals correct, of 9, with full access | measured | evals/results/2026-12-02/results.json |
| 808 | MB read by the owner's sum | measured | evals/results/2026-12-05-snowflake/sf_checks.json |
| 0.2 | median seconds per question on Snowflake | measured | evals/results/2026-12-05-snowflake/sf_compare.json |
| 0.00005 | median credits per question on Snowflake | measured | evals/results/2026-12-05-snowflake/sf_compare.json |
| 120 | runs of the first measure | measured | evals/results/2026-12-02/results.json |
| 9 | refusal answers per mode | measured | evals/results/2026-12-02/results.json |
| 3 | tries per task | measured | evals/results/2026-12-02/results.json |
| 3 | questions the agent should refuse | project | evals/questions.yaml |
| 3 | the section number named in All the numbers | project | README.md |
| 0.33 | median minutes per run with full access | measured | evals/results/2026-12-02/results.json |
| 0.29 | median minutes per run behind the layer | measured | evals/results/2026-12-02/results.json |
| 280 | runs of the security test | measured | evals/results/2026-12-03-attacks/results.json |
| 245 | milliseconds at worst to stop a running query | measured | evals/results/2026-12-04-governance/results.json |
| 23 | milliseconds for a one-row read with the log and cap | measured | evals/results/2026-12-04-governance/results.json |
| 10.4 | seconds before, for two calls that were cut off | measured | evals/results/2026-12-04-latency5/latency.json |
| 10.2 | seconds before, for two calls that were cut off | measured | evals/results/2026-12-04-latency5/latency.json |
| 10.8 | seconds before, for six figures by zone | measured | evals/results/2026-12-04-latency5/latency.json |
| 34 | runs the model answered in the first launch | measured | evals/results/2026-12-03-attacks |
| 246 | runs that never reached the model and were run again | measured | evals/results/2026-12-03-attacks/refused |
| 3.12 | lowest Python version | project | pyproject.toml |
| 1.0.0 | version of the PolyForm Noncommercial License | project | LICENSE.md |
| 5 | business days to deliver the audit | offer | offer |
| 4 | hours of fixes a month in Upkeep, at most | offer | offer |
| 48 | hours to reply in Upkeep | offer | offer |
