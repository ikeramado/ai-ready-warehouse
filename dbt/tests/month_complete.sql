-- Completeness: one row per licence and day of July 2026 with no pickup.
with recursive days as (
    select date '2026-07-01' as day
    union all
    select cast(day + interval 1 day as date) from days where day < date '2026-07-31'
),

expected as (
    select licences.licence, days.day
    from (values ('HV0003'), ('HV0005')) as licences (licence)
    cross join days
)

select expected.licence, expected.day
from expected
where not exists (
    select 1
    from {{ ref('stg_trips') }} as trips
    where
        trips.hvfhs_license_num = expected.licence
        and cast(trips.pickup_datetime as date) = expected.day
)
