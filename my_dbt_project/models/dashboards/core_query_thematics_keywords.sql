{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['week','channel_title'],
    on_schema_change='append_new_columns'
  )
}}

-- Core Query Thematics Keywords makes only sense when looking for keywords,theme, and category together (otherwise duplicates
-- as a keyword inside keyword_with_timestamp is present 4 times, if the keyword has 4 themes).
-- count = number of segments (2 minutes) where the keyword was detected with this theme and category. To count a
-- keyword once per segment whatever its themes (e.g. by sector), use core_query_keywords_macro_category.

WITH program_durations AS (
  SELECT
    pm.channel_title,
    pm.channel_program,
    pm.weekday,
    CAST(pm.program_grid_start AS date) AS program_start,
    CAST(pm.program_grid_end AS date) AS program_end,
    pm.duration_minutes
  FROM public.program_metadata pm
  WHERE pm.country = 'france'
),
program_weeks AS (
  SELECT
    pd.channel_title,
    pd.channel_program,
    pd.duration_minutes,
    pd.weekday,
    generate_series(
      date_trunc('week', pd.program_start),
      date_trunc('week', pd.program_end),
      interval '1 week'
    )::date AS week_start
  FROM program_durations pd
),
program_airings AS (
  SELECT
    channel_title,
    channel_program,
    duration_minutes,
    -- calculate actual airing date per week + weekday offset
    (week_start + (weekday - 1) * INTERVAL '1 day')::date AS airing_date,
    week_start
  FROM program_weeks
),
-- ad minutes of the monitored programs (ad_airtime_program_day), removed from the airtime analysed
weekly_ad_minutes AS (
  SELECT
    pm.channel_title,
    date_trunc('week', ad.jour)::date AS week,
    SUM(ad.ad_minutes) AS weekly_ad_minutes
  FROM {{ ref('ad_airtime_program_day') }} ad
  JOIN public.program_metadata pm ON pm.id = ad.program_metadata_id
  WHERE pm.country = 'france'
  GROUP BY 1, 2
),
weekly_program_durations AS (
  SELECT
    d.channel_title,
    d.week,
    d.weekly_duration_minutes - COALESCE(a.weekly_ad_minutes, 0) AS weekly_duration_minutes
  FROM (
    SELECT
      channel_title,
      week_start AS week,
      SUM(duration_minutes) AS weekly_duration_minutes
    FROM program_airings
    GROUP BY channel_title, week_start
  ) d
  LEFT JOIN weekly_ad_minutes a ON a.channel_title = d.channel_title AND a.week = d.week
),
keyword_occurrences AS (
  SELECT DISTINCT
    COALESCE(pm.channel_title, k.channel_title) AS channel_title,
    DATE_TRUNC('week', k.start)::date AS week,
    k.start AS occurrence_time,
    -- Semantic tags
    CASE WHEN LOWER(kw ->> 'theme') LIKE '%solution%' THEN TRUE ELSE FALSE END AS is_solution,
    CASE WHEN LOWER(kw ->> 'theme') LIKE '%consequence%' THEN TRUE ELSE FALSE END AS is_consequence,
    CASE WHEN LOWER(kw ->> 'theme') LIKE '%cause%' THEN TRUE ELSE FALSE END AS is_cause,
    CASE WHEN LOWER(kw ->> 'theme') LIKE '%concepts_generaux%' THEN TRUE ELSE FALSE END AS is_general_concepts,
    CASE WHEN LOWER(kw ->> 'theme') LIKE '%constat%' THEN TRUE ELSE FALSE END AS is_statement,
    -- Crisis type
    CASE
      WHEN LOWER(kw ->> 'theme') LIKE '%climat%' THEN 'Crise climatique'
      WHEN LOWER(kw ->> 'theme') LIKE '%biodiversite%' THEN 'Crise de la biodiversité'
      WHEN LOWER(kw ->> 'theme') LIKE '%ressource%' THEN 'Crise des ressources'
      ELSE 'Autre'
    END AS crise_type,
    kw ->> 'theme' AS theme,
    kw ->> 'keyword' AS keyword,
    {{ kw_is_promoted('kw') }} AS is_promoted,
    'french'::text AS language
  FROM public.keywords k
  LEFT JOIN public.program_metadata pm
    ON k.channel_program = pm.channel_program
   AND k.channel_name = pm.channel_name
   AND (
      (
        CASE
          WHEN ((EXTRACT(DOW FROM k.start)::int + 1 + 6) % 7) = 0 THEN 7
          ELSE ((EXTRACT(DOW FROM k.start)::int + 1 + 6) % 7)
        END = pm.weekday
      )
    )
   AND CAST(k.start AS date) BETWEEN CAST(pm.program_grid_start AS date)
   AND CAST(pm.program_grid_end AS date)
  , json_array_elements(k.keywords_with_timestamp::json) AS kw
  WHERE
    LOWER(kw ->> 'theme') NOT LIKE '%indirect%'
    AND k.country = 'france'
    AND {{ in_window('k.start') }}
),
-- current dictionary by keyword, language and theme (see macros/thematics_keywords.sql)
dictionary_by_theme AS (
  {{ dictionary_by_theme() }}
)
SELECT
  ko.channel_title,
  ko.week,
  COALESCE(d.category, 'Transversal') AS category,
  d.high_risk_of_false_positive,
  ko.is_solution,
  ko.is_consequence,
  ko.is_cause,
  ko.is_general_concepts,
  ko.is_statement,
  ko.crise_type,
  ko.theme,
  ko.keyword,
  kmc.general,
  kmc.agriculture,
  kmc.transport,
  kmc.batiments,
  kmc.energie,
  kmc.industrie,
  kmc.eau,
  kmc.ecosysteme,
  kmc.economie_ressources,
  COUNT(*) AS count,
  COALESCE(wpd.weekly_duration_minutes, 0) AS sum_duration_minutes
FROM keyword_occurrences ko
-- the French entries only, otherwise a homograph (cop31, ademe) counts once per language
LEFT JOIN dictionary_by_theme d
  ON {{ dictionary_join('d', 'ko') }}
LEFT JOIN weekly_program_durations wpd
  ON wpd.channel_title = ko.channel_title AND wpd.week = ko.week
-- one row per keyword and language: the French one only, otherwise a homograph (cop31, co2) counts twice
LEFT JOIN public.keyword_macro_category kmc
  ON kmc.keyword = ko.keyword
 AND kmc.language = ko.language
GROUP BY
  ko.channel_title,
  ko.week,
  d.high_risk_of_false_positive,
  COALESCE(d.category, 'Transversal'),
  ko.is_solution,
  ko.is_consequence,
  ko.is_cause,
  ko.is_general_concepts,
  ko.is_statement,
  ko.crise_type,
  ko.theme,
  ko.keyword,
  kmc.general,
  kmc.agriculture,
  kmc.transport,
  kmc.batiments,
  kmc.energie,
  kmc.industrie,
  kmc.eau,
  kmc.ecosysteme,
  kmc.economie_ressources,
  wpd.weekly_duration_minutes
ORDER BY
  ko.channel_title, ko.week, ko.crise_type