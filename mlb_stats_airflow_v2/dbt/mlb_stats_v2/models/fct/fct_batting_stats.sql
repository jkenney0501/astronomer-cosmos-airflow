-- ============================================================================
-- fct_batting_stats.sql - Fact Table for Batting Statistics
-- ============================================================================
-- Purpose: Presentation layer for batting stats analysis
-- Source: int_batting_stats
-- Grain: One row per player/team/season/position
-- 
-- Audience: Downstream analysts, BI tools, ad-hoc reporting
-- Access: Users without int schema access
-- 
-- Notes:
--   - No transformations, passthrough from intermediate
--   - Metadata columns excluded (not needed for analysis)
--   - Column order optimized for usability
-- ============================================================================

with batting as (

    select * from {{ ref('int_batting_stats') }}

)

select
    -- keys
    batting_stats_key,

    -- dimensions
    player_name,
    team_code,
    position,
    season_year,
    player_age,

    -- counting stats
    games,
    plate_appearances,
    at_bats,
    runs,
    hits,
    singles,
    doubles,
    triples,
    home_runs,
    total_bases,
    runs_batted_in,
    stolen_bases,
    caught_stealing,
    walks,
    strikeouts,
    sacrifice_hits,
    sacrifice_flies,
    hit_by_pitch,

    -- rate stats
    batting_avg,
    on_base_pct,
    slugging_pct,
    on_base_plus_slugging,
    isolated_power,
    stolen_base_pct

from batting