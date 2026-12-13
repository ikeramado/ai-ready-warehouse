-- Zone integrity: a pickup or drop-off zone that the zone lookup does not have.
-- A missing zone id is missing_required's, not this test's.
select *
from {{ ref('stg_trips') }} as trips
where
    (
        trips.pu_location_id is not null
        and not exists (
            select 1 from {{ ref('stg_zones') }} as zones
            where zones.location_id = trips.pu_location_id
        )
    )
    or (
        trips.do_location_id is not null
        and not exists (
            select 1 from {{ ref('stg_zones') }} as zones
            where zones.location_id = trips.do_location_id
        )
    )
