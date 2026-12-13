-- The strict variant of tlc.trips: no impossible row and no doubtful one.
select * exclude (row_id, reasons, suspect)
from {{ ref('trips_flagged') }}
where array_length(reasons) = 0 and array_length(suspect) = 0
