-- Valid ranges: a money amount below zero.
select *
from {{ ref('stg_trips') }}
where
    base_passenger_fare < 0
    or tolls < 0
    or bcf < 0
    or sales_tax < 0
    or congestion_surcharge < 0
    or airport_fee < 0
    or tips < 0
    or driver_pay < 0
    or cbd_congestion_fee < 0
