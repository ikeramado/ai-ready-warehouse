-- Completeness: a row without a value the trip cannot be read without.
select *
from {{ ref('stg_trips') }}
where
    hvfhs_license_num is null
    or pickup_datetime is null
    or dropoff_datetime is null
    or pu_location_id is null
    or do_location_id is null
    or trip_miles is null
    or trip_time is null
    or base_passenger_fare is null
    or driver_pay is null
