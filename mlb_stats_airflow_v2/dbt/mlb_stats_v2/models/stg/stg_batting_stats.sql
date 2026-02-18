
/* ============================================================================
stg_batting_stats.sql - Staging Model for Raw Batting Statistics
============================================================================
Purpose: Cleans, aliases, and casts raw batting stats from source
Source: {{ source('raw_stage', 'raw_batting_stats') }}
 
 Transformations:
   - Aliases abbreviated columns to readable names
   - Casts numeric strings to appropriate types
   - Casts metadata timestamps
   - Quotes reserved word columns (2b, 3b)

 ============================================================================*/

with source as (

    select * from {{ source('raw_stage', 'raw_batting_stats') }}

),

renamed as (

    select
        -- player info
        player                          as player_name,
        team                            as team_code,
        pos                             as position,
        age::int                        as player_age,

        -- counting stats
        g::int                          as games,
        ab::int                         as at_bats,
        r::int                          as runs,
        h::int                          as hits,
        "2B"::int                       as doubles,
        "3B"::int                       as triples,
        hr::int                         as home_runs,
        rbi::int                        as runs_batted_in,
        sb::int                         as stolen_bases,
        cs::int                         as caught_stealing,
        bb::int                         as walks,
        so::int                         as strikeouts,
        sh::int                         as sacrifice_hits,
        sf::int                         as sacrifice_flies,
        hbp::int                        as hit_by_pitch,

        -- rate stats
        avg::decimal(4,3)               as batting_avg,
        obp::decimal(4,3)               as on_base_pct,
        slg::decimal(4,3)               as slugging_pct,
        ops::decimal(5,3)               as on_base_plus_slugging,

        -- season
        year::int                       as season_year,

        -- metadata
        filename                        as source_filename,
        load_ts::timestamp_ntz          as loaded_at,
        scan_time::timestamp_ntz        as scanned_at

    from source

)

select * from renamed