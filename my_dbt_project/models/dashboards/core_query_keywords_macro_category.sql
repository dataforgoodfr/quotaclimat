{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['week','channel_title'],
    on_schema_change='append_new_columns'
  )
}}

-- France: number of segments (2 minutes) where a keyword was detected, by channel, week and macro-category (sector),
-- one row per active macro-category of the keyword (long format of the Metabase dashboards "Secteurs d'activité").
--
-- A keyword counts once per segment, whatever its themes and categories. core_query_thematics_keywords has one row
-- per theme and category of a keyword: summing its count over a keyword counts it once per theme (and per category
-- inside a theme), and a max over its rows misses the segments where the keyword was only promoted in another
-- theme (an indirect keyword is kept in a theme only next to a direct keyword of the same crisis).
--
-- Same scope as core_query_thematics_keywords: France, themes without "indirect", channel title from the program grid,
-- and its weekly program duration as denominator (sum_duration_minutes).

WITH segment_keywords AS (
  SELECT DISTINCT
    COALESCE(pm.channel_title, k.channel_title) AS channel_title,
    DATE_TRUNC('week', k.start)::date AS week,
    k.start,
    kw ->> 'keyword' AS keyword
  FROM public.keywords k
  LEFT JOIN public.program_metadata pm
    ON k.channel_program = pm.channel_program
   AND k.channel_name = pm.channel_name
   AND COALESCE(NULLIF(((EXTRACT(DOW FROM k.start)::int + 1 + 6) % 7), 0), 7) = pm.weekday
   AND CAST(k.start AS date) BETWEEN CAST(pm.program_grid_start AS date)
   AND CAST(pm.program_grid_end AS date)
  , json_array_elements(k.keywords_with_timestamp::json) AS kw
  WHERE
    LOWER(kw ->> 'theme') NOT LIKE '%indirect%'
    AND k.country = 'france'
    AND {{ in_window('k.start') }}
),
keyword_weeks AS (
  SELECT channel_title, week, keyword, COUNT(*) AS count
  FROM segment_keywords
  GROUP BY channel_title, week, keyword
),
-- one value per channel and week in the thematics table
durations AS (
  SELECT DISTINCT channel_title, week, sum_duration_minutes
  FROM {{ ref('core_query_thematics_keywords') }}
  WHERE {{ in_window('week') }}
)
SELECT
  kwk.channel_title,
  'france'::text AS country,
  kwk.week,
  kwk.keyword,
  kwk.count,
  COALESCE(d.sum_duration_minutes, 0) AS sum_duration_minutes,
  c.categorie,
  c.actif
FROM keyword_weeks kwk
-- the French row only (keyword_macro_category has one row per keyword and language)
JOIN public.keyword_macro_category kmc
  ON kmc.keyword = kwk.keyword
 AND kmc.language = 'french'
CROSS JOIN LATERAL {{ macro_category_values('kmc') }} AS c(categorie, actif)
LEFT JOIN durations d
  ON d.channel_title = kwk.channel_title
 AND d.week = kwk.week
WHERE c.actif
ORDER BY kwk.channel_title, kwk.week, c.categorie, kwk.keyword
