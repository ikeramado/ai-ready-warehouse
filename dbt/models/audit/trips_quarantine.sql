-- The impossible rows, with every reason each was stopped.
select * exclude (suspect)
from {{ ref('trips_flagged') }}
where array_length(reasons) > 0
