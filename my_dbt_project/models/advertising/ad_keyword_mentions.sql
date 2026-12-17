{{
    config(
        materialized='ephemeral',
    )
}}

{#- Keyword mentions of public.keywords, one per element of keywords_with_timestamp, on the channels with ad
    detection (advertising.ad_occurrence), from ad_keyword_start_date (Paris time), France only. Read by
    ad_keyword_overlap and ad_keyword_overlap_channel_week, which compare them with the ad occurrences. -#}
{% set start_date = var('ad_keyword_start_date', '2026-01-01') %}
{% set occurrence_tz = var('ad_occurrence_timezone', 'UTC') %}

WITH ad_channels AS (
    SELECT DISTINCT channel_name
    FROM {{ source('advertising', 'ad_occurrence') }}
    WHERE deleted_at IS NULL
)
SELECT
    k.id || ':' || e.ordinality AS mention_id,
    k.id AS keywords_id,
    k.channel_name,
    e.value ->> 'keyword' AS keyword,
    e.value ->> 'theme' AS theme,
    e.value ->> 'category' AS category,
    LOWER(e.value ->> 'theme') LIKE '%indirect%' AS is_indirect,
    -- the timestamp of the subtitle word (epoch in milliseconds), in the time zone of the ad occurrences
    to_timestamp((e.value ->> 'timestamp')::bigint / 1000.0) AT TIME ZONE '{{ occurrence_tz }}' AS keyword_date
FROM {{ source('public', 'keywords') }} k
CROSS JOIN LATERAL json_array_elements(k.keywords_with_timestamp::json) WITH ORDINALITY AS e(value, ordinality)
-- k.start >= the day before start_date lets Postgres skip the partitions of public.keywords (partitioned by start)
-- before the year; the Paris time below keeps the exact bound
WHERE k.start >= '{{ start_date }}'::date - 1
  AND k.country = 'france'
  AND k.channel_name IN (SELECT channel_name FROM ad_channels)
  AND {{ keywords_paris_time('k') }} >= '{{ start_date }}'::timestamp
  -- 0 when the keyword was not found in the subtitles: no position to compare with the ads
  AND (e.value ->> 'timestamp')::bigint > 0
