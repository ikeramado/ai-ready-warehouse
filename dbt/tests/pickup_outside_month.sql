-- Valid ranges: a pickup outside July 2026.
select *
from {{ ref('stg_trips') }}
where
    pickup_datetime < timestamp '2026-07-01'
    or pickup_datetime >= timestamp '2026-08-01'
