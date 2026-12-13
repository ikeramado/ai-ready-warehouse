-- The clean rows that are doubtful: they are in tlc.trips too.
select * exclude (reasons)
from {{ ref('trips_flagged') }}
where array_length(reasons) = 0 and array_length(suspect) > 0
