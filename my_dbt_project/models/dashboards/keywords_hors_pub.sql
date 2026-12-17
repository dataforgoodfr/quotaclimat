{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['id']},
        ],
    )
}}

{#- Keyword counts of public.keywords without the keywords said during a classified ad (ad_airtime_intervals): one
    row per segment (id, start) with at least one keyword said during an ad, French channels, from
    ad_keyword_start_date. A segment without such a keyword keeps its counts: the models read
    COALESCE(keywords_hors_pub.<count>, keywords.<count>) for their "hors pub" columns, next to the historical ones.
    Rebuilt in full at each run: an ad classified or corrected late changes its segments at the next run (the
    incremental models that read this table only recompute their window, a full refresh brings the older weeks).

    The counts are recomputed from keywords_with_timestamp as detect_keywords.get_themes_keywords_duration does: the
    windows of {{ var('keyword_window_sec', 20) }} s from the start of the segment holding a direct keyword (theme
    without "indirect"), the window of a keyword being floor((timestamp - start) / window), from 0 to the last window
    of the 2 minutes. A keyword turned direct (hrfp: an indirect keyword next to a direct one of its subject) stays
    direct only if another direct keyword of its subject is left within one window: the one that turned it may have
    been said during the ad. The stored count is then lowered by the windows lost (recomputed with all the keywords
    minus recomputed without the ones said during an ad), so that a segment keeps its count when the ad changes
    nothing. -#}
{% set start_date = var('ad_keyword_start_date', '2026-01-01') %}
{% set window_ms = var('keyword_window_sec', 20) * 1000 %}
{% set last_window = (120 // var('keyword_window_sec', 20)) - 1 %}
{%- set climat = ['changement_climatique_constat', 'changement_climatique_causes', 'changement_climatique_consequences', 'attenuation_climatique_solutions', 'adaptation_climatique_solutions'] -%}
{%- set biodiversite = ['biodiversite_concepts_generaux', 'biodiversite_causes', 'biodiversite_consequences', 'biodiversite_solutions'] -%}
{%- set ressources = ['ressources', 'ressources_solutions'] -%}
{#- count column of public.keywords -> themes of keywords_with_timestamp (detect_keywords.py) -#}
{%- set counts = [
    ('number_of_keywords', none),
    ('number_of_keywords_climat', climat),
    ('number_of_keywords_biodiversite', biodiversite),
    ('number_of_keywords_ressources', ressources),
    ('number_of_changement_climatique_constat', ['changement_climatique_constat']),
    ('number_of_changement_climatique_causes_directes', ['changement_climatique_causes']),
    ('number_of_changement_climatique_consequences', ['changement_climatique_consequences']),
    ('number_of_attenuation_climatique_solutions_directes', ['attenuation_climatique_solutions']),
    ('number_of_adaptation_climatique_solutions_directes', ['adaptation_climatique_solutions']),
    ('number_of_biodiversite_concepts_generaux', ['biodiversite_concepts_generaux']),
    ('number_of_biodiversite_causes_directes', ['biodiversite_causes']),
    ('number_of_biodiversite_consequences', ['biodiversite_consequences']),
    ('number_of_biodiversite_solutions_directes', ['biodiversite_solutions']),
    ('number_of_ressources', ['ressources']),
    ('number_of_ressources_solutions', ['ressources_solutions']),
] -%}

WITH intervals AS (
    SELECT channel_name, start_ms, end_ms
    FROM {{ ref('ad_airtime_intervals') }}
),
-- the minutes covered by each interval: an equality join on the channel and the minute instead of a range join
interval_minutes AS (
    SELECT i.channel_name, i.start_ms, i.end_ms, m AS minute_ms
    FROM intervals i
    CROSS JOIN LATERAL generate_series((i.start_ms / 60000) * 60000, (i.end_ms / 60000) * 60000, 60000) m
),
ad_minutes AS (
    SELECT DISTINCT channel_name, minute_ms FROM interval_minutes
),
-- the segments in scope, without their keywords: k.start >= the day before start_date lets Postgres skip the
-- partitions of public.keywords (partitioned by start) before the year, the Paris time keeps the exact bound
segments_scope AS NOT MATERIALIZED (
    SELECT
        k.id,
        k.start,
        k.channel_name,
        (({{ keywords_start_epoch_ms('k') }})::bigint / 60000) * 60000 AS start_minute_ms
    FROM {{ source('public', 'keywords') }} k
    WHERE k.start >= '{{ start_date }}'::date - 1
      AND k.country = 'france'
      AND k.number_of_keywords > 0
      AND k.channel_name IN (SELECT channel_name FROM ad_minutes)
      AND {{ keywords_paris_time('k') }} >= '{{ start_date }}'::timestamp
),
-- the segments whose 2 minutes (one minute of margin on each side) cross an ad minute: only their keywords are
-- read, the JSON of the other segments is never parsed
candidates AS (
    SELECT DISTINCT s.id, s.start, s.channel_name
    FROM segments_scope s
    CROSS JOIN generate_series(-1, 3) AS d(offset_minutes)
    JOIN ad_minutes am
      ON am.channel_name = s.channel_name
     AND am.minute_ms = s.start_minute_ms + d.offset_minutes * 60000
),
-- keywords said during an ad (timestamp 0: not found in the subtitles, never during an ad)
in_ad AS (
    SELECT DISTINCT c.id, c.start, e.ordinality
    FROM candidates c
    JOIN {{ source('public', 'keywords') }} k
      ON k.id = c.id
     AND k.start = c.start
     AND k.start >= '{{ start_date }}'::date - 1
    CROSS JOIN LATERAL json_array_elements(k.keywords_with_timestamp::json) WITH ORDINALITY AS e(value, ordinality)
    JOIN interval_minutes im
      ON im.channel_name = c.channel_name
     AND im.minute_ms = ((e.value ->> 'timestamp')::bigint / 60000) * 60000
    WHERE (e.value ->> 'timestamp')::bigint > 0
      AND (e.value ->> 'timestamp')::bigint BETWEEN im.start_ms AND im.end_ms
),
segments AS (
    SELECT DISTINCT id, start FROM in_ad
),
-- the keywords of these segments, with their window and subject, and whether they were said during an ad
kept AS (
    SELECT
        k.id,
        k.start,
        e.ordinality,
        e.value ->> 'theme' AS theme,
        COALESCE((e.value ->> 'hrfp')::boolean, FALSE) AS hrfp,
        ia.id IS NOT NULL AS is_in_ad,
        LEAST(GREATEST(FLOOR(
            ((e.value ->> 'timestamp')::bigint - {{ keywords_start_epoch_ms('k') }}) / {{ window_ms }}
        ), 0), {{ last_window }})::int AS window_number,
        CASE
            WHEN e.value ->> 'theme' LIKE '%climatique%' THEN 'climat'
            WHEN e.value ->> 'theme' LIKE '%biodiversite%' THEN 'biodiversite'
            WHEN e.value ->> 'theme' LIKE '%ressources%' THEN 'ressources'
        END AS subject
    FROM {{ source('public', 'keywords') }} k
    JOIN segments s ON s.id = k.id AND s.start = k.start AND k.start >= '{{ start_date }}'::date - 1
    CROSS JOIN LATERAL json_array_elements(k.keywords_with_timestamp::json) WITH ORDINALITY AS e(value, ordinality)
    LEFT JOIN in_ad ia ON ia.id = k.id AND ia.start = k.start AND ia.ordinality = e.ordinality
    WHERE e.value ->> 'theme' NOT LIKE '%indirect%'
),
-- the direct keywords recomputed with all the keywords (with_ads) and without the ones said during an ad
direct AS (
    SELECT k.*, TRUE AS with_ads
    FROM kept k
    WHERE NOT k.hrfp
       OR EXISTS (
            SELECT 1 FROM kept n
            WHERE n.id = k.id AND n.start = k.start AND n.ordinality <> k.ordinality
              AND n.subject = k.subject AND ABS(n.window_number - k.window_number) <= 1
       )
    UNION ALL
    SELECT k.*, FALSE AS with_ads
    FROM kept k
    WHERE NOT k.is_in_ad
      AND (NOT k.hrfp
       OR EXISTS (
            SELECT 1 FROM kept n
            WHERE n.id = k.id AND n.start = k.start AND n.ordinality <> k.ordinality AND NOT n.is_in_ad
              AND n.subject = k.subject AND ABS(n.window_number - k.window_number) <= 1
       ))
),
recomputed AS (
    SELECT
        s.id,
        s.start,
{%- for column, themes in counts %}
        COUNT(DISTINCT d.window_number) FILTER (WHERE d.with_ads{% if themes is not none %} AND d.theme IN ({{ "'" ~ themes | join("', '") ~ "'" }}){% endif %}) AS {{ column }}_with_ads,
        COUNT(DISTINCT d.window_number) FILTER (WHERE NOT d.with_ads{% if themes is not none %} AND d.theme IN ({{ "'" ~ themes | join("', '") ~ "'" }}){% endif %}) AS {{ column }}_without_ads{{ "," if not loop.last }}
{%- endfor %}
    FROM segments s
    LEFT JOIN direct d ON d.id = s.id AND d.start = s.start
    GROUP BY s.id, s.start
)
-- the stored count minus the windows lost without the ads: the count of public.keywords when the ads change nothing
-- (the recomputation can differ from it on a few segments, e.g. keywords merged at the same timestamp before saving)
SELECT
    r.id,
    r.start,
{%- for column, themes in counts %}
    GREATEST(COALESCE(k.{{ column }}, 0) - (r.{{ column }}_with_ads - r.{{ column }}_without_ads), 0)::int AS {{ column }}{{ "," if not loop.last }}
{%- endfor %}
FROM recomputed r
JOIN {{ source('public', 'keywords') }} k ON k.id = r.id AND k.start = r.start AND k.start >= '{{ start_date }}'::date - 1
