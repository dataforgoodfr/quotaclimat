{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['channel_name', 'start_paris']},
        ],
    )
}}

{#- Ad breaks left out of the "hors pub" columns of the barometer (airtime and keywords): one row per
    interval of a channel covered by ad occurrences (advertising.ad_occurrence) of the content types
    ad_keyword_content_types (the classified ads), overlapping occurrences merged, in Paris time,
    from ad_keyword_start_date. Any channel with ad detection, radios included. Empty when the advertising
    tables are missing from this database or when the var ad_airtime_excluded is false. Read by
    ad_airtime_program_day (dashboards models), keywords_hors_pub and emission_jour: the "hors pub" columns, next to
    the historical ones. -#}
{% set content_types = var('ad_keyword_content_types') %}
{% set start_date = var('ad_keyword_start_date', '2026-01-01') %}
{% set occurrence_tz = var('ad_occurrence_timezone', 'UTC') %}
{%- set occurrence_relation = load_relation(source('advertising', 'ad_occurrence')) if execute else none -%}
{%- set ad_relation = load_relation(source('advertising', 'ad')) if execute else none -%}

{%- if not execute or (occurrence_relation is not none and ad_relation is not none and var('ad_airtime_excluded', true)) %}
WITH occ AS (
    -- occurrence times as timestamps with time zone: merged on the real time (no ambiguous Paris hour)
    SELECT
        o.channel_name,
        o.occurrence_date AT TIME ZONE '{{ occurrence_tz }}' AS start_at,
        (o.occurrence_date + make_interval(secs => a.duration_sec)) AT TIME ZONE '{{ occurrence_tz }}' AS end_at
    FROM {{ source('advertising', 'ad_occurrence') }} o
    JOIN {{ source('advertising', 'ad') }} a ON a.id = o.ad_id
    WHERE o.deleted_at IS NULL
      AND a.deleted_at IS NULL
      AND a.duration_sec > 0
      AND a.fragment_type IN ({{ "'" ~ content_types | join("', '") ~ "'" }})
      AND o.occurrence_date >= '{{ start_date }}'::timestamp - interval '1 day'
),
-- an occurrence starting before the end of the previous ones of the channel continues their interval
flagged AS (
    SELECT
        *,
        CASE WHEN start_at <= MAX(end_at) OVER (
            PARTITION BY channel_name ORDER BY start_at, end_at
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) THEN 0 ELSE 1 END AS is_new_interval
    FROM occ
),
numbered AS (
    SELECT
        *,
        SUM(is_new_interval) OVER (
            PARTITION BY channel_name ORDER BY start_at, end_at ROWS UNBOUNDED PRECEDING
        ) AS interval_number
    FROM flagged
),
merged AS (
    SELECT
        channel_name,
        MIN(start_at) AS start_at,
        MAX(end_at) AS end_at,
        COUNT(*) AS nb_occurrences
    FROM numbered
    GROUP BY channel_name, interval_number
)
SELECT
    channel_name,
    start_at AT TIME ZONE 'Europe/Paris' AS start_paris,
    end_at AT TIME ZONE 'Europe/Paris' AS end_paris,
    -- epoch in milliseconds, like the timestamps of keywords_with_timestamp
    (EXTRACT(EPOCH FROM start_at) * 1000)::bigint AS start_ms,
    (EXTRACT(EPOCH FROM end_at) * 1000)::bigint AS end_ms,
    nb_occurrences
FROM merged
WHERE start_at AT TIME ZONE 'Europe/Paris' >= '{{ start_date }}'::timestamp
{%- else %}
{{ log(model.name ~ ": no advertising tables or ad_airtime_excluded false, no ad interval", info=True) }}
SELECT NULL::text AS channel_name, NULL::timestamp AS start_paris, NULL::timestamp AS end_paris,
    NULL::bigint AS start_ms, NULL::bigint AS end_ms, NULL::bigint AS nb_occurrences
WHERE FALSE
{%- endif %}
