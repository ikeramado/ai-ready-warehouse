-- Uniqueness: one row per later copy of a row equal in every column (nulls equal nulls);
-- the first copy is not counted. The copy numbers come from a plain row_number, not from a
-- table function, so that the SQL translates to Snowflake, BigQuery and Databricks SQL.
with grouped as (
    select *, count(*) as copies
    from {{ ref('stg_trips') }}
    group by all
    having count(*) > 1
),

numbers as (
    select n
    from (
        select row_number() over () as n
        from {{ ref('stg_trips') }}
    ) as counted
    where n < (select max(copies) from grouped)
)

select grouped.*
from grouped
inner join numbers on numbers.n < grouped.copies
