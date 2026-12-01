{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['week','channel_name'],
    on_schema_change='append_new_columns'
  )
}}

-- Belgium: number of segments (2 minutes) where a keyword was detected, by channel, week and macro-category (sector),
-- one row per active macro-category of the keyword (long format of the BBIE dashboards "Analyse sectorielle").
--
-- A keyword counts once per segment, whatever its themes and categories (see core_query_keywords_macro_category for
-- why summing core_query_thematics_keywords_be over a keyword overcounts).
--
-- Same scope and denominators as core_query_thematics_keywords_be: segments of the grid channels inside a program of
-- the grid, all segments of the other channels, themes without "indirect", LN24 / LATROIS / CANALZ excluded (absent
-- from core_query_thematics_keywords_be, so dropped by the join on it).

WITH segment_keywords AS (
  SELECT DISTINCT
    k.channel_name,
    k.country,
    DATE_TRUNC('week', k.start)::date AS week,
    k.start,
    kw ->> 'keyword' AS keyword,
    {{ channel_language('k.country', 'ccb.communaute') }} AS language
  FROM "public"."keywords" k
  LEFT JOIN {{ ref('chaine_communaute_belgique') }} ccb
         ON ccb.channel_name = k.channel_name,
       json_array_elements(k.keywords_with_timestamp::json) AS kw
  WHERE k.country = 'belgium'
    AND {{ in_window('k.start') }}
    AND LOWER(kw ->> 'theme') NOT LIKE '%indirect%'
    AND (k.channel_name NOT IN ({{ belgium_grid_channels() }}) OR {{ belgium_segment_in_grid('k') }})
),
keyword_weeks AS (
  SELECT channel_name, country, week, keyword, language, COUNT(*) AS count
  FROM segment_keywords
  GROUP BY channel_name, country, week, keyword, language
),
-- one value per channel and week in the thematics table
channel_weeks AS (
  SELECT DISTINCT channel_name, channel_title, week, sum_duration_minutes
  FROM {{ ref('core_query_thematics_keywords_be') }}
  WHERE {{ in_window('week') }}
)
SELECT
  cw.channel_title,
  kwk.channel_name,
  kwk.country,
  kwk.week,
  kwk.keyword,
  kwk.count,
  cw.sum_duration_minutes,
  c.categorie,
  c.actif
FROM keyword_weeks kwk
JOIN channel_weeks cw
  ON cw.channel_name = kwk.channel_name
 AND cw.week = kwk.week
-- the row of the channel's language only (keyword_macro_category has one row per keyword and language)
JOIN "public"."keyword_macro_category" kmc
  ON kmc.keyword = kwk.keyword
 AND kmc.language = kwk.language
CROSS JOIN LATERAL {{ macro_category_values('kmc') }} AS c(categorie, actif)
WHERE c.actif
ORDER BY cw.channel_title, kwk.week, c.categorie, kwk.keyword
