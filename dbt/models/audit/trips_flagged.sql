-- Every raw row once, with its id, the reasons it is impossible and the flags that make it
-- doubtful. The rules are those of sano.tlc.CLASSES, explained in docs/quarantine.md.
{% set columns = adapter.get_columns_in_relation(ref('stg_trips')) | map(attribute='quoted') | list %}
{% set amounts = [
    'base_passenger_fare', 'tolls', 'bcf', 'sales_tax', 'congestion_surcharge', 'airport_fee',
    'tips', 'driver_pay', 'cbd_congestion_fee',
] %}
{% set required = [
    'hvfhs_license_num', 'pickup_datetime', 'dropoff_datetime', 'pu_location_id',
    'do_location_id', 'trip_miles', 'trip_time', 'base_passenger_fare', 'driver_pay',
] %}

with numbered as (
    -- Identical rows (nulls equal nulls) are interchangeable, so any of them may be the first.
    select
        *,
        row_number() over (partition by {{ columns | join(', ') }}) as occurrence
    from {{ ref('stg_trips') }}
),

known_zones as (
    select location_id from {{ ref('stg_zones') }} where location_id is not null
)

select
    {{ columns | join(', ') }},
    -- chr(31) separates the columns and chr(30) marks a null: neither is in the TLC's text.
    md5(concat_ws(
        chr(31)
        {% for column in columns %}
        , coalesce(cast({{ column }} as varchar), chr(30))
        {% endfor %}
    )) || '-' || occurrence as row_id,
    list_filter([
        case when trip_time <= 0 then 'non_positive_time' end,
        case
            when
                pickup_datetime < timestamp '2026-07-01'
                or pickup_datetime >= timestamp '2026-08-01'
                then 'pickup_outside_month'
        end,
        case when dropoff_datetime < pickup_datetime then 'dropoff_before_pickup' end,
        case
            when
                pu_location_id not in (select location_id from known_zones)
                or do_location_id not in (select location_id from known_zones)
                then 'unknown_zone'
        end,
        case when occurrence > 1 then 'duplicate_row' end,
        case
            when {{ required | join(' is null or ') }} is null then 'missing_required'
        end
    ], lambda reason: reason is not null)::varchar[] as reasons,
    list_filter([
        case when {{ amounts | join(' < 0 or ') }} < 0 then 'negative_amount' end,
        case when trip_miles <= 0 then 'non_positive_miles' end
    ], lambda flag: flag is not null)::varchar[] as suspect
from numbered
