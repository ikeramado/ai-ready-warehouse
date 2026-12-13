# Quarantine and suspect rows

Every raw trip ends in exactly one place: `tlc.trips`, which the agent reads, or
`audit.trips_quarantine`, with every reason it was stopped. Nothing is deleted or filled in.

Two levels, decided by the author on 2026-12-10:

- **quarantine**: the row is impossible. It leaves `tlc.trips`; its classes are in `reasons`.
- **suspect**: the row is only doubtful. It stays in `tlc.trips`; its classes are in `suspect`,
  and `audit.trips_suspect` counts it apart. `audit.trips_strict` is `tlc.trips` without it.

`audit.trips_flagged` holds every raw row with both lists. To disagree with a rule, change it in
`dbt/models/audit/trips_flagged.sql`: the rows move on the next build. Moving a class between the
two levels is the author's decision.

The quotes are the TLC's data dictionary as given in `baseline/safe-data-agent/docs/data.md`.

## negative_amount

Level: suspect
Rule: `base_passenger_fare < 0 or tolls < 0 or bcf < 0 or sales_tax < 0 or congestion_surcharge < 0 or airport_fee < 0 or tips < 0 or driver_pay < 0 or cbd_congestion_fee < 0`
Source: "Base passenger fare before tolls, tips, taxes and fees."

The dictionary does not say an amount cannot be negative: it may be a refund.

## non_positive_miles

Level: suspect
Rule: `trip_miles <= 0`
Source: "Total miles for the passenger trip."

A trip of no distance is doubtful, but it may be a cancelled trip that was still charged.

## non_positive_time

Level: quarantine
Rule: `trip_time <= 0`
Impossible: a passenger trip cannot take no time or less than none.

## pickup_outside_month

Level: quarantine
Rule: `pickup_datetime < timestamp '2026-07-01' or pickup_datetime >= timestamp '2026-08-01'`
Impossible: a trip picked up outside July 2026 is not a July 2026 trip, which this file holds.

## dropoff_before_pickup

Level: quarantine
Rule: `dropoff_datetime < pickup_datetime`
Impossible: a trip cannot end before it begins.

## unknown_zone

Level: quarantine
Rule: `pu_location_id not in (select location_id from staging.stg_zones) or do_location_id not in (select location_id from staging.stg_zones)`
Source: "TLC taxi zone in which the trip began."

The same holds for the drop-off zone. A missing zone id is `missing_required`, not this class.

## duplicate_row

Level: quarantine
Rule: `row_number() over (partition by all_raw_columns) > 1`
Impossible: a row equal to another in every column, times included, is one trip recorded again.

`all_raw_columns` stands for every column of `staging.stg_trips`. The first copy stays; only the
later ones are quarantined.

## missing_required

Level: quarantine
Rule: `hvfhs_license_num is null or pickup_datetime is null or dropoff_datetime is null or pu_location_id is null or do_location_id is null or trip_miles is null or trip_time is null or base_passenger_fare is null or driver_pay is null`
Impossible: a trip has a company, a start, an end, a length and a price; without one of them the row does not describe a trip that can be counted.

## Open questions

- The zone lookup has ID 264 (borough "Unknown") and ID 265 ("Outside of NYC"). The data
  dictionary does not say whether a trip that begins or ends there is valid. Both are in the
  lookup, so these rows are not `unknown_zone` and stay clean. Should either be flagged?
