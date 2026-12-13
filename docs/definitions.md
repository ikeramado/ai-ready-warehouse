# How far an answer moves when its definition does

## Why definitions are measured apart

[`quality.json`](../results/quality/quality.json) shows that taking the impossible rows out changes
none of the agent's 12 answers. A clean table still leaves a second risk: a measure that can be
read in two ways. Here the rows do not change, only the reading does. Ten readings of eight of the
12 answers are measured on every raw row of July 2026: each compares `base`, from the question's
own SQL, with `other`, a second reading. The two average-duration answers of the 12, Uber's and
Lyft's, have two readings each. The impossible rows stay in `base` and `other` alike, so that a
difference comes from the definition alone.

## The readings

Each reading is measured for Uber (`uber`, licence `HV0003`) and Lyft (`lyft`, licence `HV0005`).
The quotes are the TLC's data dictionary as given in `baseline/safe-data-agent/docs/data.md`.

### Shared rides: asked for or matched (`shared`)

- `shared_request_flag`: "Whether the passenger agreed to a shared/pooled ride, whether or not they were matched (Y/N)."
- `shared_match_flag`: "Whether the passenger shared the vehicle with another passenger who booked separately at any point during the trip (Y/N)."

The Uber question counts the match flag and its other reading counts the request flag. The Lyft
question counts the request flag and its other reading counts the match flag.

### Length with or without trips that leave the city (`miles_in_city`)

- `trip_miles`: "Total miles for the passenger trip."
- `PULocationID`: "TLC taxi zone in which the trip began."
- `DOLocationID`: "TLC taxi zone in which the trip ended."

The base reading averages every trip. The other leaves out the trips that begin or end in a zone
whose borough is `Unknown` (ID 264) or whose zone is `Outside of NYC` (ID 265). Zone 1 (Newark
Airport) has its own zone and counts as in the city here.

### Duration with or without trips that leave the city (`minutes_in_city`)

- `trip_time`: "Total time in seconds for the passenger trip."
- `PULocationID`: "TLC taxi zone in which the trip began."
- `DOLocationID`: "TLC taxi zone in which the trip ended."

The same trips are left out as above, and Newark Airport (zone 1) again counts as in the city.

### Duration by the recorded time or by the clock (`minutes_by_clock`)

- `trip_time`: "Total time in seconds for the passenger trip."
- `pickup_datetime`: "Date and time of the trip pick-up (local time)."
- `dropoff_datetime`: "Date and time of the trip drop-off (local time)."

The base reading averages `trip_time / 60.0`. The other averages the drop-off minus the pick-up, in
minutes, fractions of a second included.

### Driver pay by pick-up day or by drop-off day (`pay_by_dropoff_day`)

- `driver_pay`: "Total driver pay (not including tolls or tips and net of commission, surcharges, or taxes)."
- `pickup_datetime`: "Date and time of the trip pick-up (local time)."
- `dropoff_datetime`: "Date and time of the trip drop-off (local time)."

The base reading adds the pay of the trips picked up on 15 July. The other adds the pay of the
trips dropped off on 15 July.

## Settled by the question

`settled_by` holds the words of the question that choose the base reading. It is `null` when the
question's words leave both readings open. A question that settles its reading does not make the
other one useless: someone who asks with less care may mean it.

## Results

The source is [`definitions.json`](../results/definitions/definitions.json). Counts are whole,
averages (miles and minutes) have 4 decimals, sums in US dollars have 2, and the change has 2. The
change is the size of the difference as a percent of the base, without its sign. `changed` is `yes`
when it is beyond the question's tolerance.

| id | base | other | change in percent | changed | settled by |
|---|---|---|---|---|---|
| `uber_shared` | 163473 | 286905 | 75.51 | yes | matched with another passenger |
| `lyft_shared` | 2545 | 2340 | 8.06 | yes | requested a shared ride |
| `uber_miles_in_city` | 5.0336 | 4.4608 | 11.38 | yes | null |
| `lyft_miles_in_city` | 4.7426 | 4.1035 | 13.48 | yes | null |
| `uber_minutes_in_city` | 19.7553 | 18.8555 | 4.55 | yes | null |
| `lyft_minutes_in_city` | 18.7865 | 17.7679 | 5.42 | yes | null |
| `uber_minutes_by_clock` | 19.7553 | 19.7554 | 0.00 | no | null |
| `lyft_minutes_by_clock` | 18.7865 | 18.4391 | 1.85 | yes | null |
| `uber_pay_by_dropoff_day` | 11198393.34 | 11141948.32 | 0.50 | no | picked up on 15 July |
| `lyft_pay_by_dropoff_day` | 3346701.09 | 3321258.61 | 0.76 | no | picked up on 15 July |

No reading is called the right one here: the data's owner decides.

## Counts

`outside_city` counts each trip that begins or ends in zone 264 or 265 once.
`matched_not_requested` counts trips with the match flag at `Y` and the request flag not at `Y`.
`clock_differs` counts trips whose `trip_time` is more than 60 seconds away from the drop-off minus
the pick-up.

| count | uber | lyft |
|---|---|---|
| `trips` | 15215374 | 5705875 |
| `outside_city` | 693826 | 285374 |
| `matched_not_requested` | 0 | 2255 |
| `clock_differs` | 553 | 621708 |

## Reproduce

The first command downloads the TLC's two files (about 511 MB) and checks their SHA-256. The second
writes the results file.

```sh
.venv/bin/python -m sano.tlc fetch --out data/tlc
.venv/bin/python -m sano.definitions
```
