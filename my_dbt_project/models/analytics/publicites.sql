{{
    config(
        materialized='table',
        schema='analytics',
        indexes=[
            {'columns': ['occurrence_date']},
        ],
    )
}}

{#- One row per occurrence of a classified ad (formerly advertising.ad_occurrences_classified), built in
    the analytics schema after the advertising models it reads (see entrypoints/dbt.sh). The classification
    reference tables are the ref_ome_* seeds, downloaded from the private Google Sheet
    before dbt runs (see my_dbt_project/external_sources.yml): where they are missing (e.g. extended perimeter),
    labels are left empty instead of failing the run.
    Programs before / after the tunnel of the occurrence (see ad_tunnel_programs): id in analytics.program
    (monitored programs, split into their emissions when known), label and gap.
    Product (product_name) and product type (product_type): the product or service, and its type, named by the
    classification model (stage ad_type of advertising.ad.prediction, fields of its raw_response), kept as
    written by the model. product_type is only given by the prompt the ads of 2026 are classified with (from 2026-01-01).
    Index on occurrence_date for the queries on a period (Metabase). -#}
WITH sector_ref AS (
  {{ source_or_empty('advertising', 'ad_sectors', ['sector_code', 'sector_label_fr']) }}
),
cat_ref AS (
  {{ source_or_empty('advertising', 'ad_categories', ['cat_code', 'product_category_fr']) }}
),
ad_product AS (
  -- one parse of the prediction per ad, not per occurrence. prediction is a list of stage entries (a few old
  -- rows are not a list: no product). A merged ad keeps the ad_type entry of its longest piece.
  SELECT
    a.id AS ad_id,
    CASE WHEN lower(btrim(pn.product_name)) NOT IN ('', 'null', 'none')
      THEN btrim(pn.product_name)
    END AS product_name,
    CASE WHEN lower(btrim(pn.product_type)) NOT IN ('', 'null', 'none')
      THEN btrim(pn.product_type)
    END AS product_type
  FROM {{ source('advertising', 'ad') }} a
  CROSS JOIN LATERAL (
    SELECT
      e -> 'raw_response' ->> 'product_name' AS product_name,
      e -> 'raw_response' ->> 'product_type' AS product_type
    FROM json_array_elements(
      CASE WHEN json_typeof(a.prediction) = 'array' THEN a.prediction ELSE '[]'::json END
    ) e
    WHERE e ->> 'stage' = 'ad_type'
    LIMIT 1
  ) pn
  WHERE a.prediction_status IN ({{ final_prediction_statuses() }})
    AND a.fragment_type = 'AD'
),
channel_ref AS (
  SELECT DISTINCT
    channel_name,
    channel_title,
    infocontinue,
    radio,
    public,
    country
  FROM {{ source('public', 'program_metadata') }}
)
SELECT
  occ.id AS occurrence_id,
  occ.occurrence_date,
  occ.channel_name,
  ch.channel_title,
  ch.infocontinue,
  ch.radio,
  ch.public,
  ch.country,
  occ.ad_id,
  t.tunnel_id,
  a.duration_sec,
  a.predicted_sector,
  a.predicted_product_category,
  a.predicted_brand,
  -- brand as spelled in ad_brands (one spelling per name_key), the predicted brand itself when not listed
  COALESCE(br.brand, a.predicted_brand) AS brand_name,
  -- company / ultimate parent company of the brand (see ad_brands), the predicted brand itself when not listed
  COALESCE(br.brand_company, a.predicted_brand) AS brand_company,
  COALESCE(br.brand_ultimate_parent, a.predicted_brand) AS brand_ultimate_parent,
  pr.product_name,
  pr.product_type,
  a.prediction_status,
  a.prediction_confidence,
  s.sector_label_fr,
  c.product_category_fr,
  COALESCE(c.product_category_fr, s.sector_label_fr) AS label_final,
  mi.mesinfo_distance_sec,
  mi.nearest_mesinfo_task_aggregate_id,
  tp.inside_program,
  tp.program_before_id,
  tp.program_before,
  tp.program_before_gap_sec,
  tp.program_after_id,
  tp.program_after,
  tp.program_after_gap_sec
FROM {{ source('advertising', 'ad_occurrence') }} occ
JOIN {{ source('advertising', 'ad') }} a ON occ.ad_id = a.id
LEFT JOIN sector_ref  s  ON s.sector_code  = a.predicted_sector
LEFT JOIN cat_ref     c  ON c.cat_code     = a.predicted_product_category
LEFT JOIN channel_ref ch ON ch.channel_name = occ.channel_name
LEFT JOIN ad_product pr ON pr.ad_id = a.id
LEFT JOIN {{ ref('ad_brands') }} br ON br.brand_key = {{ name_key('a.predicted_brand') }}
-- inner join: the ad detection keeps inserting occurrences while dbt runs, so an occurrence inserted after
-- ad_occurrence_tunnels was built would have no tunnel (nor tunnel programs). It is left out until the next build.
JOIN {{ ref('ad_occurrence_tunnels') }} t ON t.occurrence_id = occ.id
LEFT JOIN {{ ref('ad_occurrence_mesinfo') }} mi ON mi.occurrence_id = occ.id
LEFT JOIN {{ ref('ad_tunnel_programs') }} tp ON tp.tunnel_id = t.tunnel_id
-- final statuses: the classification gives a brand and a sector (see macros/final_prediction_statuses.sql),
-- of an advertising (a manual correction can change the content type of a classified ad, e.g. to BUMPER)
WHERE a.prediction_status IN ({{ final_prediction_statuses() }})
  AND a.fragment_type = 'AD'
  -- sponsorships labelled AD: occurrences on a channel and at an hour without advertising (ad_sponsorship_rules,
  -- listed by ad_occurrence_sponsorship)
  AND NOT {{ sponsorship_slot('occ.channel_name', 'occ.occurrence_date') }}
  AND occ.deleted_at IS NULL
  -- first day of the ads analysed (occurrence_date is stored in UTC)
  AND occ.occurrence_date >= '{{ var("ad_analysis_start_date", "2025-09-29") }}'::timestamp
