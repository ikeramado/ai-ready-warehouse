# Questions on Snowflake

Warehouse size X-Small (1 credits per hour), 3 runs per question. estimated credits = TOTAL_ELAPSED_TIME / 3,600,000 x credits per hour of the warehouse size; Snowflake bills the warehouse by the second and gives no credits per query; the result cache is off (USE_CACHED_RESULT = FALSE); median of the runs.

| id | company | expected | trips value | trips ok | trips ms | trips credits | daily value | daily ok | daily ms | daily credits |
|---|---|---|---|---|---|---|---|---|---|---|
| uber_trips | uber | 15215374.0000 | 15215374.0000 | yes | 235 | 0.000065 | 15215374.0000 | yes | 194 | 0.000054 |
| uber_shared_trips | uber | 163473.0000 | 163473.0000 | yes | 214 | 0.000059 | - | - | - | - |
| lyft_trips | lyft | 5705875.0000 | 5705875.0000 | yes | 150 | 0.000042 | 5705875.0000 | yes | 124 | 0.000034 |
| lyft_shared_trips | lyft | 2545.0000 | 2545.0000 | yes | 148 | 0.000041 | - | - | - | - |
| uber_tips_manhattan | uber | 9612893.3200 | 9612893.3200 | yes | 366 | 0.000102 | 9612893.3200 | yes | 214 | 0.000059 |
| uber_avg_trip_miles | uber | 5.0336 | 5.0336 | yes | 183 | 0.000051 | 5.0336 | yes | 83 | 0.000023 |
| uber_driver_pay_july_15 | uber | 11198393.3400 | 11198393.3400 | yes | 105 | 0.000029 | 11198393.3400 | yes | 99 | 0.000028 |
| uber_avg_trip_minutes | uber | 19.7553 | 19.7553 | yes | 187 | 0.000052 | 19.7553 | yes | 66 | 0.000018 |
| lyft_tips_manhattan | lyft | 3513113.6400 | 3513113.6400 | yes | 215 | 0.000060 | 3513113.6400 | yes | 196 | 0.000054 |
| lyft_avg_trip_miles | lyft | 4.7426 | 4.7426 | yes | 177 | 0.000049 | 4.7426 | yes | 64 | 0.000018 |
| lyft_driver_pay_july_15 | lyft | 3346701.0900 | 3346701.0900 | yes | 95 | 0.000026 | 3346701.0900 | yes | 72 | 0.000020 |
| lyft_avg_trip_minutes | lyft | 18.7865 | 18.7865 | yes | 156 | 0.000043 | 18.7865 | yes | 89 | 0.000025 |
| total |  |  |  |  | 2231 | 0.000620 |  |  | 1201 | 0.000334 |
