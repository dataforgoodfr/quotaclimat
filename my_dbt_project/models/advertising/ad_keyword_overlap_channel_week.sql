{{
    config(
        materialized='table',
    )
}}

{% set margin_sec = var('ad_keyword_margin_sec', 10) %}
{% set content_types = var('ad_keyword_content_types') %}
{% set unclassified_types = var('ad_keyword_unclassified_types') %}

-- One row per channel and week (Paris time, from Monday) where the ad detection found occurrences: the
-- direct keyword mentions (themes without "indirect", the ones counted in the environmental shares) and how
-- many of them were said during an ad, i.e. missed by the stop words. A week without any occurrence on a
-- channel is left out: the weekly ad detection may not have processed it yet.
WITH occ_weeks AS (
    SELECT
        o.channel_name,
        date_trunc('week', (o.occurrence_date AT TIME ZONE '{{ var("ad_occurrence_timezone", "UTC") }}') AT TIME ZONE 'Europe/Paris')::date AS week,
        COUNT(*) AS nb_occurrences,
        COUNT(*) FILTER (WHERE a.fragment_type IN ({{ "'" ~ content_types | join("', '") ~ "'" }})) AS nb_occurrences_classified
    FROM {{ source('advertising', 'ad_occurrence') }} o
    JOIN {{ source('advertising', 'ad') }} a ON a.id = o.ad_id
    WHERE o.deleted_at IS NULL
      AND a.deleted_at IS NULL
      AND a.fragment_type IN ({{ "'" ~ (content_types + unclassified_types) | join("', '") ~ "'" }})
      AND o.occurrence_date >= '{{ var("ad_keyword_start_date", "2026-01-01") }}'::timestamp - interval '1 day'
    GROUP BY 1, 2
),
mentions AS (
    SELECT
        m.channel_name,
        date_trunc('week', (m.keyword_date AT TIME ZONE '{{ var("ad_occurrence_timezone", "UTC") }}') AT TIME ZONE 'Europe/Paris')::date AS week,
        COUNT(*) AS nb_mentions
    FROM {{ ref('ad_keyword_mentions') }} m
    WHERE NOT m.is_indirect
    GROUP BY 1, 2
),
overlap AS (
    SELECT
        ov.channel_name,
        date_trunc('week', (ov.keyword_date AT TIME ZONE '{{ var("ad_occurrence_timezone", "UTC") }}') AT TIME ZONE 'Europe/Paris')::date AS week,
        COUNT(*) FILTER (WHERE ov.distance_sec = 0) AS nb_mentions_in_ad,
        COUNT(*) FILTER (WHERE ov.distance_sec = 0 AND ov.is_classified) AS nb_mentions_in_classified_ad,
        COUNT(*) FILTER (WHERE ov.distance_sec <= 5) AS nb_mentions_within_5_sec,
        COUNT(*) FILTER (WHERE ov.distance_sec <= {{ margin_sec }}) AS nb_mentions_within_margin
    FROM {{ ref('ad_keyword_overlap') }} ov
    WHERE NOT ov.is_indirect
    GROUP BY 1, 2
)
SELECT
    ow.channel_name,
    ow.week,
    ow.nb_occurrences,
    ow.nb_occurrences_classified,
    COALESCE(m.nb_mentions, 0) AS nb_mentions,
    COALESCE(ov.nb_mentions_in_ad, 0) AS nb_mentions_in_ad,
    COALESCE(ov.nb_mentions_in_classified_ad, 0) AS nb_mentions_in_classified_ad,
    COALESCE(ov.nb_mentions_within_5_sec, 0) AS nb_mentions_within_5_sec,
    COALESCE(ov.nb_mentions_within_margin, 0) AS nb_mentions_within_margin,
    (100.0 * COALESCE(ov.nb_mentions_in_ad, 0) / NULLIF(m.nb_mentions, 0))::double precision AS share_mentions_in_ad_pct,
    (100.0 * COALESCE(ov.nb_mentions_in_classified_ad, 0) / NULLIF(m.nb_mentions, 0))::double precision AS share_mentions_in_classified_ad_pct,
    -- the week is before the end of the classification of the channel (see ad_coverage)
    COALESCE(ow.week + 6 <= cov.classified_until, false) AS is_week_classified
FROM occ_weeks ow
LEFT JOIN mentions m ON m.channel_name = ow.channel_name AND m.week = ow.week
LEFT JOIN overlap ov ON ov.channel_name = ow.channel_name AND ov.week = ow.week
LEFT JOIN {{ ref('ad_coverage') }} cov ON cov.channel_name = ow.channel_name
-- the weeks from ad_keyword_start_date (the occurrences were read from the day before)
WHERE ow.week >= date_trunc('week', '{{ var("ad_keyword_start_date", "2026-01-01") }}'::timestamp)::date
