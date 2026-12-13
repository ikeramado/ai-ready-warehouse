-- Valid ranges: a drop-off before its pickup.
select *
from {{ ref('stg_trips') }}
where dropoff_datetime < pickup_datetime
