{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['program_metadata_id', 'jour'], 'unique': True},
        ],
    )
}}

{#- Ad minutes of each monitored program of public.program_metadata and each day (ad_airtime_intervals cut
    to the program slot): subtracted from program_metadata.duration_minutes, the airtime analysed, in the
    denominator of core_query_environmental_shares, core_query_thematics_keywords (and so
    core_query_keywords_macro_category) and homepage_environment_by_media_by_month. jour: the day whose weekday is
    program_metadata.weekday, the slot running from its start to its end (the day after for a program ending
    after midnight), as the join of these models on CAST(keywords.start AS date) and the weekday. Only the
    programs and days with ads. -#}
{% set no_grid_end = "'2100-01-01'::date" %}

WITH slots AS (
    SELECT
        id AS program_metadata_id,
        channel_name,
        weekday,
        CAST(program_grid_start AS date) AS grid_start,
        COALESCE(CAST(program_grid_end AS date), {{ no_grid_end }}) AS grid_end,
        start_minute,
        -- minutes since the start of the day, beyond 1440 when ending after midnight
        end_minute_of_day + CASE WHEN end_minute_of_day <= start_minute THEN 1440 ELSE 0 END AS end_minute
    FROM (
        SELECT
            *,
            SPLIT_PART(start::text, ':', 1)::int * 60 + SPLIT_PART(start::text, ':', 2)::int AS start_minute,
            SPLIT_PART("end"::text, ':', 1)::int * 60 + SPLIT_PART("end"::text, ':', 2)::int AS end_minute_of_day
        FROM {{ source('public', 'program_metadata') }}
        WHERE channel_name IN (SELECT DISTINCT channel_name FROM {{ ref('ad_airtime_intervals') }})
    ) pm
),
-- program days an interval may fall in: the day before (program ending after midnight), the same day and the
-- day after (interval crossing midnight)
candidates AS (
    SELECT i.channel_name, i.start_paris, i.end_paris, (i.start_paris::date + d.offset_days) AS jour
    FROM {{ ref('ad_airtime_intervals') }} i
    CROSS JOIN (VALUES (-1), (0), (1)) AS d(offset_days)
)
SELECT
    s.program_metadata_id,
    c.jour,
    s.channel_name,
    (SUM(EXTRACT(EPOCH FROM
        LEAST(c.end_paris, c.jour + make_interval(mins => s.end_minute))
        - GREATEST(c.start_paris, c.jour + make_interval(mins => s.start_minute))
    )) / 60.0)::double precision AS ad_minutes
FROM candidates c
JOIN slots s
  ON s.channel_name = c.channel_name
 AND s.weekday = EXTRACT(ISODOW FROM c.jour)
 AND c.jour BETWEEN s.grid_start AND s.grid_end
WHERE c.start_paris < c.jour + make_interval(mins => s.end_minute)
  AND c.end_paris > c.jour + make_interval(mins => s.start_minute)
GROUP BY s.program_metadata_id, c.jour, s.channel_name
