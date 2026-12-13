# Data: sources, licence, columns

Only real TLC rows are used: no synthetic records. The test slice in `tests/fixtures/` is
copied from the TLC's files by `scripts/fetch_tlc.py`; `tests/fixtures/SOURCES.json` records each
file's source URL, the full source file's SHA-256 and size, the licence, the selection rule, and
the fixture file's own SHA-256 and row count.

## Tables

### High-volume for-hire vehicle trips, July 2026

- Source: https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2026-07.parquet
  (511,176,663 bytes, SHA-256 `8da280d9d23813aae02a6e1d1d1caa8b96eb5e8d38efcbc9a570faf1e418f5a8`).
- Fixture: `tests/fixtures/fhvhv_2026-07_sample.parquet`, the first 1,000 rows of Uber (HV0003)
  and the first 1,000 rows of Lyft (HV0005) in the file's order, every column and type kept.
- Licence: the NYC Open Data Law (NYC Administrative Code, Title 23, Chapter 5), named on
  https://www.nyc.gov/opendata/get-started/what-is-open-data-, which says: "New York City’s Open
  Data Law requires that data created by government agencies be ‘open by default.’"
- The TLC's own page, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page, says: "The
  trip data was not created by the TLC, and TLC makes no representations as to the accuracy of
  these data."

### Taxi zone lookup

- Source: https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv (12,331 bytes,
  SHA-256 `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`).
- Fixture: `tests/fixtures/taxi_zone_lookup.csv`, the whole file (265 zones), unchanged.
- Licence: the same, the NYC Open Data Law, at
  https://www.nyc.gov/opendata/get-started/what-is-open-data- (same sentences as above).

## Columns of the trips table (all kept; meanings from the TLC's HVFHV data dictionary)

| Column | Meaning |
|---|---|
| `hvfhs_license_num` | The TLC license number of the HVFHS base or business: HV0002 Juno, HV0003 Uber, HV0004 Via, HV0005 Lyft. |
| `dispatching_base_num` | The TLC base license number of the base that dispatched the trip. |
| `originating_base_num` | The base number of the base that received the original trip request. |
| `request_datetime` | Date and time when the passenger requested to be picked up. |
| `on_scene_datetime` | Date and time when the driver arrived at the pick-up location (accessible vehicles only). |
| `pickup_datetime` | Date and time of the trip pick-up (local time). |
| `dropoff_datetime` | Date and time of the trip drop-off (local time). |
| `PULocationID` | TLC taxi zone in which the trip began. |
| `DOLocationID` | TLC taxi zone in which the trip ended. |
| `trip_miles` | Total miles for the passenger trip. |
| `trip_time` | Total time in seconds for the passenger trip. |
| `base_passenger_fare` | Base passenger fare before tolls, tips, taxes and fees. |
| `tolls` | Total amount of all tolls paid in the trip. |
| `bcf` | Total amount collected in the trip for the Black Car Fund. |
| `sales_tax` | Total amount collected in the trip for New York State sales tax. |
| `congestion_surcharge` | Total amount collected in the trip for the NYS congestion surcharge. |
| `airport_fee` | $2.50 for both drop-off and pick-up at LaGuardia, Newark, and John F. Kennedy airports. |
| `tips` | Total amount of tips received from the passenger. |
| `driver_pay` | Total driver pay (not including tolls or tips and net of commission, surcharges, or taxes). |
| `shared_request_flag` | Whether the passenger agreed to a shared/pooled ride, whether or not they were matched (Y/N). |
| `shared_match_flag` | Whether the passenger shared the vehicle with another passenger who booked separately at any point during the trip (Y/N). |
| `access_a_ride_flag` | Whether the trip was administered on behalf of the Metropolitan Transportation Authority (Y/N). |
| `wav_request_flag` | Whether the passenger requested a wheelchair-accessible vehicle (Y/N). |
| `wav_match_flag` | Whether the trip occurred in a wheelchair-accessible vehicle (Y/N). |
| `cbd_congestion_fee` | Per-trip charge for travelling in the Congestion Relief Zone (Manhattan below 60th Street). |

## Columns of the zone lookup

| Column | Meaning |
|---|---|
| `LocationID` | The taxi zone number, matching `PULocationID` and `DOLocationID`. |
| `Borough` | The borough the zone lies in. |
| `Zone` | The zone's name. |
| `service_zone` | The TLC service area the zone belongs to (Boro Zone, Yellow Zone, Airports, EWR). |

## Rebuild the slice

```
uv run python scripts/fetch_tlc.py --out data/tlc --sample tests/fixtures
```

This downloads both files into `data/tlc/` (git-ignored) and rewrites the fixture files and
`SOURCES.json`. To check that the committed rows are the real ones:

```
uv run python scripts/fetch_tlc.py --out data/tlc --verify tests/fixtures
```

It checks the full file's SHA-256 against `SOURCES.json`, selects the rows again and exits 0
only if they equal the fixture's rows; otherwise it names the first row and column that differ.

## The maps

`docs/map/zones.json` holds each taxi zone's simplified outline and its July 2026 trips by company,
made by `docs/map/build.py` from the trip file above and the TLC's taxi zone shapefile,
https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip (SHA-256
`f6d711917bb4340f8f644d5366c51665489eb2d426dd1a4a55677721ae5adf17`).
