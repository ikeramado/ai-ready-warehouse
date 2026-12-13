-- Freshness of a closed month: one row when the latest pickup is not on its last day (or there
-- is no pickup at all). No clock is read.
select max(pickup_datetime) as latest_pickup
from {{ ref('stg_trips') }}
having cast(max(pickup_datetime) as date) is distinct from date '2026-07-31'
