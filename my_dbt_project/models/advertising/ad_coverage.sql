{{
    config(
        materialized='table',
    )
}}

{% set min_pct = var('ad_classified_min_pct', 90) %}
{% set classification_types = var('ad_classification_content_types') %}
{% set occurrence_tz = var('ad_occurrence_timezone', 'UTC') %}

-- One row per channel with ad occurrences: until when the ads are detected and until when they are classified.
-- The detection runs by channel and week, so a week with occurrences is a detected week. A week is classified
-- when at least {{ min_pct }} % of its occurrences are of an ad with a content type of the classification
-- (OTHER included): never 100 %, some ads are left without one (video missing, children of the split by period).
WITH occ AS (
    SELECT
        o.channel_name,
        (o.occurrence_date AT TIME ZONE '{{ occurrence_tz }}') AT TIME ZONE 'Europe/Paris' AS occurrence_paris,
        a.fragment_type IN ({{ "'" ~ classification_types | join("', '") ~ "'" }}) AS is_classified
    FROM {{ source('advertising', 'ad_occurrence') }} o
    JOIN {{ source('advertising', 'ad') }} a ON a.id = o.ad_id
    WHERE o.deleted_at IS NULL
      AND a.deleted_at IS NULL
),
weeks AS (
    SELECT
        channel_name,
        date_trunc('week', occurrence_paris)::date AS week,
        MIN(occurrence_paris) AS first_occurrence_paris,
        MAX(occurrence_paris) AS last_occurrence_paris,
        COUNT(*) AS nb_occurrences,
        COUNT(*) FILTER (WHERE is_classified) AS nb_classified
    FROM occ
    GROUP BY 1, 2
),
channels AS (
    SELECT
        channel_name,
        MIN(first_occurrence_paris) AS first_occurrence_paris,
        MAX(last_occurrence_paris) AS last_occurrence_paris,
        MAX(week) AS last_detected_week,
        MAX(week) FILTER (WHERE 100.0 * nb_classified / nb_occurrences >= {{ min_pct }}) AS last_classified_week,
        SUM(nb_occurrences) AS nb_occurrences
    FROM weeks
    GROUP BY 1
)
SELECT
    c.channel_name,
    c.first_occurrence_paris,
    c.last_occurrence_paris,
    -- Sunday of the last week with occurrences
    c.last_detected_week + 6 AS detected_until,
    -- Sunday of the last classified week, empty when no week is
    c.last_classified_week + 6 AS classified_until,
    c.nb_occurrences,
    -- occurrences without a content type after classified_until (all of them when no week is classified)
    COALESCE(SUM(w.nb_occurrences - w.nb_classified), 0) AS nb_unclassified_after_classified_until,
    -- share of the occurrences classified on the last classified week
    (100.0 * MAX(lw.nb_classified) / MAX(lw.nb_occurrences))::double precision AS classified_pct_last_classified_week
FROM channels c
LEFT JOIN weeks w
  ON w.channel_name = c.channel_name
 AND w.week > COALESCE(c.last_classified_week, '-infinity'::date)
LEFT JOIN weeks lw
  ON lw.channel_name = c.channel_name
 AND lw.week = c.last_classified_week
GROUP BY
    c.channel_name,
    c.first_occurrence_paris,
    c.last_occurrence_paris,
    c.last_detected_week,
    c.last_classified_week,
    c.nb_occurrences
