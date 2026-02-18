/*
PURPOSE: Extract year, month, and day parts from the staged timestamp.
SOURCE:  astro.staging.stg_dates       (load_ts timestamp_ntz)
TARGET:  astro.intermediate.int_dates  (load_ts, year, month, day)

POINTS OF FAILURE:
    - staging task not yet complete  → enforced by DAG dependency
    - null load_ts values            → date_part returns null — check raw source
    - target schema missing          → handled by create schema if not exists
*/

create schema if not exists astro.intermediate;

create or replace table astro.intermediate.int_dates as

select
    load_ts,
    date_part('year',  load_ts) as year,
    date_part('month', load_ts) as month,
    date_part('day',   load_ts) as day
from astro.staging.stg_dates;