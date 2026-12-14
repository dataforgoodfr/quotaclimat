{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['keyword_date']},
        ],
    )
}}

{% set margin_sec = var('ad_keyword_margin_sec', 10) %}
{% set content_types = var('ad_keyword_content_types') %}
{% set unclassified_types = var('ad_keyword_unclassified_types') %}

-- One row per keyword mention (see ad_keyword_mentions) said during an ad occurrence, or at most
-- {{ margin_sec }} seconds before or after it, on the same channel: the nearest occurrence. The stop words are
-- removed from the text before the keywords are detected, so these mentions are the ones they missed.
-- Ads: the content types of ad_keyword_content_types, and the ads not classified yet
-- (ad_keyword_unclassified_types, is_classified false), whose content type is not known.
WITH occ AS (
    SELECT
        o.id AS occurrence_id,
        o.ad_id,
        o.channel_name,
        a.fragment_type,
        a.predicted_brand,
        o.occurrence_date AS start_date,
        o.occurrence_date + make_interval(secs => a.duration_sec) AS end_date
    FROM {{ source('advertising', 'ad_occurrence') }} o
    JOIN {{ source('advertising', 'ad') }} a ON a.id = o.ad_id
    WHERE o.deleted_at IS NULL
      AND a.deleted_at IS NULL
      AND a.fragment_type IN ({{ "'" ~ (content_types + unclassified_types) | join("', '") ~ "'" }})
      AND o.occurrence_date >= '{{ var("ad_keyword_start_date", "2026-01-01") }}'::timestamp - interval '1 day'
),
-- the minutes covered by each occurrence and its margin: an equality join on the channel and the minute
-- instead of a range join on the whole period
occ_minutes AS (
    SELECT
        occ.*,
        m AS minute
    FROM occ
    CROSS JOIN LATERAL generate_series(
        date_trunc('minute', occ.start_date - interval '{{ margin_sec }} seconds'),
        date_trunc('minute', occ.end_date + interval '{{ margin_sec }} seconds'),
        interval '1 minute'
    ) m
),
mentions AS (
    SELECT * FROM {{ ref('ad_keyword_mentions') }}
)
SELECT DISTINCT ON (k.mention_id)
    k.mention_id,
    k.keywords_id,
    k.channel_name,
    k.keyword,
    k.theme,
    k.category,
    k.is_indirect,
    k.keyword_date,
    om.occurrence_id,
    om.ad_id,
    om.fragment_type,
    om.fragment_type IN ({{ "'" ~ content_types | join("', '") ~ "'" }}) AS is_classified,
    om.predicted_brand,
    -- seconds from the occurrence start, negative before it
    EXTRACT(EPOCH FROM (k.keyword_date - om.start_date))::double precision AS position_sec,
    -- 0 inside the occurrence, else the seconds to its nearest edge
    GREATEST(
        EXTRACT(EPOCH FROM (om.start_date - k.keyword_date)),
        EXTRACT(EPOCH FROM (k.keyword_date - om.end_date)),
        0
    )::double precision AS distance_sec
FROM mentions k
JOIN occ_minutes om
  ON om.channel_name = k.channel_name
 AND om.minute = date_trunc('minute', k.keyword_date)
WHERE k.keyword_date BETWEEN om.start_date - interval '{{ margin_sec }} seconds'
                         AND om.end_date + interval '{{ margin_sec }} seconds'
-- nearest occurrence, a classified one first when two are as near (overlapping occurrences)
ORDER BY
    k.mention_id,
    distance_sec,
    is_classified DESC,
    om.occurrence_id
