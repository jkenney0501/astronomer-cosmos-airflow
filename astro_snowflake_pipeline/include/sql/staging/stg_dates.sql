/*
PURPOSE: Cast load_ts from varchar to timestamp_ntz.
SOURCE:  astro.raw_date.raw_dates   (load_ts varchar)
TARGET:  astro.staging.stg_dates    (load_ts timestamp_ntz)

POINTS OF FAILURE:
    - load_ts format is invalid   → wrap in try_cast() to surface bad rows
    - source table missing        → verify astro.raw_date.raw_dates exists
    - target schema missing       → handled by create schema if not exists
*/

create schema if not exists astro.staging;

create or replace table astro.staging.stg_dates as

select
    cast(load_ts as timestamp_ntz) as load_ts
from astro.raw_date.raw_dates;