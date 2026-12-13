-- The trips the agent reads: every row that is not impossible, suspect ones included.
select * exclude (row_id, reasons, suspect)
from {{ ref('trips_flagged') }}
where array_length(reasons) = 0
order by hvfhs_license_num, pickup_datetime
