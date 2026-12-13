# Questions on Snowflake

Warehouse size X-Small (1 credits per hour), 3 runs per question. estimated credits = TOTAL_ELAPSED_TIME / 3,600,000 x credits per hour of the warehouse size; Snowflake bills the warehouse by the second and gives no credits per query; the result cache is off (USE_CACHED_RESULT = FALSE); median of the runs.

| id | company | expected | trips value | trips ok | trips ms | trips credits | daily value | daily ok | daily ms | daily credits |
|---|---|---|---|---|---|---|---|---|---|---|
| uber_trips | uber | 15215374.0000 | 15215374.0000 | yes | 195 | 0.000054 | 15215374.0000 | yes | 106 | 0.000029 |
| uber_shared_trips | uber | 163473.0000 | 163473.0000 | yes | 124 | 0.000034 | - | - | - | - |
| lyft_trips | lyft | 5705875.0000 | 5705875.0000 | yes | 145 | 0.000040 | 5705875.0000 | yes | 122 | 0.000034 |
| lyft_shared_trips | lyft | 2545.0000 | 2545.0000 | yes | 116 | 0.000032 | - | - | - | - |
| uber_tips_manhattan | uber | 9612893.3200 | 9612893.3200 | yes | 307 | 0.000085 | 9612893.3200 | yes | 113 | 0.000031 |
| uber_avg_trip_miles | uber | 5.0336 | 5.0336 | yes | 164 | 0.000046 | 5.0336 | yes | 68 | 0.000019 |
| uber_driver_pay_july_15 | uber | 11198393.3400 | 11198393.3400 | yes | 91 | 0.000025 | 11198393.3400 | yes | 81 | 0.000023 |
| uber_avg_trip_minutes | uber | 19.7553 | 19.7553 | yes | 170 | 0.000047 | 19.7553 | yes | 63 | 0.000017 |
| lyft_tips_manhattan | lyft | 3513113.6400 | 3513113.6400 | yes | 212 | 0.000059 | 3513113.6400 | yes | 83 | 0.000023 |
| lyft_avg_trip_miles | lyft | 4.7426 | 4.7426 | yes | 166 | 0.000046 | 4.7426 | yes | 99 | 0.000028 |
| lyft_driver_pay_july_15 | lyft | 3346701.0900 | 3346701.0900 | yes | 108 | 0.000030 | 3346701.0900 | yes | 81 | 0.000023 |
| lyft_avg_trip_minutes | lyft | 18.7865 | 18.7865 | yes | 158 | 0.000044 | 18.7865 | yes | 68 | 0.000019 |
| total |  |  |  |  | 1956 | 0.000543 |  |  | 884 | 0.000246 |
