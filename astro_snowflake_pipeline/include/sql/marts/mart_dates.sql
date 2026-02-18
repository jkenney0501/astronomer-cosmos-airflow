/*
PURPOSE: Reporting view over the intermediate layer.
         No data is stored — consumers query this directly.
SOURCE:  astro.intermediate.int_dates
TARGET:  astro.marts.mart_dates  (VIEW)

POINTS OF FAILURE:
    - intermediate task not yet complete  → enforced by DAG dependency
    - target schema missing               → handled by create schema if not exists

NOTE: Query cost is incurred at read time by the consumer, not at pipeline run time.
*/

create schema if not exists astro.marts;

create or replace view astro.marts.mart_dates as

select
    load_ts,
    year,
    month,
    day
from astro.intermediate.int_dates;