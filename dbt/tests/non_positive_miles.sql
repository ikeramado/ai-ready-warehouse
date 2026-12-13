-- Valid ranges: a trip of no distance or less.
select *
from {{ ref('stg_trips') }}
where trip_miles <= 0
