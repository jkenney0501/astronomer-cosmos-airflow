-- ============================================================================
-- int_batting_stats.sql - Intermediate Batting Statistics
-- ============================================================================
-- Purpose: Adds surrogate key and derived calculations to staged batting stats
-- Source: stg_batting_stats
-- Grain: One row per player/team/season/position
-- 
-- Transformations:
--   - Generates surrogate key from grain columns (MD5 hash)
--   - Calculates plate appearances
--   - Calculates total bases
--   - Extracts singles from hits
--   - Recalculates batting avg for validation
--   - Calculates isolated power (ISO)
--   - Calculates stolen base percentage
-- 
-- Potential Failures:
--   - Division by zero handled with nullif()
--   - Null values in key columns will produce inconsistent hashes
--   - batting_avg_calc may differ from source due to rounding
-- ============================================================================

with staged as (

    select * from {{ ref('stg_batting_stats') }}

),

calculated as (

    select
        -- surrogate key
        {{ dbt_utils.generate_surrogate_key([
            'player_name',
            'team_code',
            'season_year',
            'position'
        ]) }} as batting_stats_key,

        -- identifiers
        player_name,
        team_code,
        position,
        season_year,
        player_age,

        -- counting stats (passthrough)
        games,
        at_bats,
        runs,
        hits,
        doubles,
        triples,
        home_runs,
        runs_batted_in,
        stolen_bases,
        caught_stealing,
        walks,
        strikeouts,
        sacrifice_hits,
        sacrifice_flies,
        hit_by_pitch,

        -- calculated counting stats
        hits - doubles - triples - home_runs as singles,
        
        at_bats + walks + hit_by_pitch + sacrifice_hits + sacrifice_flies as plate_appearances,
        
        hits + doubles + (2 * triples) + (3 * home_runs) as total_bases,

        -- rate stats (passthrough)
        batting_avg,
        on_base_pct,
        slugging_pct,
        on_base_plus_slugging,

        -- calculated rate stats
        round(hits / nullif(at_bats, 0), 3) as batting_avg_calc,
        
        round(slugging_pct - batting_avg, 3) as isolated_power,
        
        round(stolen_bases / nullif(stolen_bases + caught_stealing, 0), 3) as stolen_base_pct,

        -- metadata
        source_filename,
        loaded_at,

    from staged

)

select * 
from calculated