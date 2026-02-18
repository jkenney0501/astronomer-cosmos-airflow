-- =============================================================================
-- generate_schema_name.sql
-- =============================================================================
-- Purpose: Override default schema naming behavior
--
-- Default behavior: target_schema + custom_schema → "astro_dev_stage"
-- Our behavior: Just use custom_schema → "astro_stage"
--
-- Tradeoff: Cleaner names, but dev/prod share schemas
--           (consider adding environment prefix if you need isolation)
-- =============================================================================

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name }}
    {%- endif -%}
{%- endmacro %}