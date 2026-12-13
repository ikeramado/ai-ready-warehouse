-- Valid ranges: a trip that took no time or less.
select *
from {{ ref('stg_trips') }}
where trip_time <= 0
