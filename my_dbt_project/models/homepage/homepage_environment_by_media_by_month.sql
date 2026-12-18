{{ config(
    materialized='incremental'
    ,incremental_strategy='delete+insert'
    ,unique_key=['start','channel_title']
    ,on_schema_change='append_new_columns'
  )
}}

{#- avg_hors_pub: the same share without the classified ads (from ad_keyword_start_date), their airtime left out
    of the denominator (ad_airtime_program_day) and the keywords said during them of the numerator
    (keywords_hors_pub). avg keeps the historical method.
    avg_provisional, avg_nominal: the same share with the two new methods (keywords_occurrence_program_day, see
    core_query_environmental_shares), avg_nominal empty unless every week of the month has its ads classified. -#}


WITH grouped_data AS (
  SELECT
    DATE_TRUNC('month', CAST("source"."start" AS timestamp)) AS "start",
    "Program Metadata - Channel Name__channel_title" AS "channel_title",
    AVG("% environnement total") AS "avg",
    AVG("% environnement total hors pub") AS "avg_hors_pub"
  FROM
    (
      SELECT
        DATE_TRUNC('week', CAST("source"."start" AS timestamp)) AS "start",
        "source"."Program Metadata - Channel Name__channel_title" AS "Program Metadata - Channel Name__channel_title",
        CAST(100 * SUM("source"."sum") AS float) / NULLIF(
          SUM(
            "source"."Program Metadata - Channel Name__duration_minutes"
          ),
          0
        ) AS "% environnement total",
        CAST(100 * SUM("source"."sum_hors_pub") AS float) / NULLIF(
          SUM("source"."duration_minutes_hors_pub"),
          0
        ) AS "% environnement total hors pub"
      FROM
        (
          SELECT
            CAST("source"."start" AS date) AS "start",
            "source"."Program Metadata - Channel Name__channel_program" AS "Program Metadata - Channel Name__channel_program",
            "source"."Program Metadata - Channel Name__channel_title" AS "Program Metadata - Channel Name__channel_title",
            "source"."Program Metadata - Channel Name__duration_minutes" AS "Program Metadata - Channel Name__duration_minutes",
            SUM("source"."crise_env_minutes") AS "sum",
            -- one program day per group: its airtime without the ads is the same on every segment
            MAX("source"."duration_minutes_hors_pub") AS "duration_minutes_hors_pub",
            SUM("source"."crise_env_minutes_hors_pub") AS "sum_hors_pub"
          FROM
            (
              SELECT
                "public"."keywords"."id" AS "id",
                "public"."keywords"."start" AS "start",
                "public"."keywords"."plaintext" AS "plaintext",
                "public"."keywords"."theme" AS "theme",
                "public"."keywords"."keywords_with_timestamp" AS "keywords_with_timestamp",
                "public"."keywords"."number_of_keywords" AS "number_of_keywords",
                "public"."keywords"."number_of_changement_climatique_constat" AS "number_of_changement_climatique_constat",
                "public"."keywords"."number_of_changement_climatique_causes_directes" AS "number_of_changement_climatique_causes_directes",
                "public"."keywords"."number_of_changement_climatique_consequences" AS "number_of_changement_climatique_consequences",
                "public"."keywords"."number_of_adaptation_climatique_solutions_directes" AS "number_of_adaptation_climatique_solutions_directes",
                "public"."keywords"."number_of_attenuation_climatique_solutions_directes" AS "number_of_attenuation_climatique_solutions_directes",
                "public"."keywords"."number_of_biodiversite_concepts_generaux" AS "number_of_biodiversite_concepts_generaux",
                "public"."keywords"."number_of_biodiversite_causes_directes" AS "number_of_biodiversite_causes_directes",
                "public"."keywords"."number_of_biodiversite_consequences" AS "number_of_biodiversite_consequences",
                "public"."keywords"."number_of_biodiversite_solutions_directes" AS "number_of_biodiversite_solutions_directes",
                "public"."keywords"."number_of_ressources" AS "number_of_ressources",
                "public"."keywords"."number_of_ressources_solutions" AS "number_of_ressources_solutions",
                CAST(
                  "public"."keywords"."number_of_keywords" * 20 AS float
                ) / 60.0 AS "crise_env_minutes",
                CAST(
                  "public"."keywords"."number_of_changement_climatique_constat" * 20 AS float
                ) / 60.0 AS "climat_constat_minutes",
                CAST(
                  "public"."keywords"."number_of_changement_climatique_causes_directes" * 20 AS float
                ) / 60.0 AS "climat_cause_minutes",
                CAST(
                  "public"."keywords"."number_of_changement_climatique_consequences" * 20 AS float
                ) / 60.0 AS "climat_consequence_minutes",
                CAST(
                  "public"."keywords"."number_of_biodiversite_concepts_generaux" * 20 AS float
                ) / 60.0 AS "biodiversite_concept_minutes",
                CAST(
                  "public"."keywords"."number_of_biodiversite_causes_directes" * 20 AS float
                ) / 60.0 AS "biodiversite_cause_minutes",
                CAST(
                  "public"."keywords"."number_of_biodiversite_consequences" * 20 AS float
                ) / 60.0 AS "biodiversite_consequence_minutes",
                CAST(
                  "public"."keywords"."number_of_biodiversite_solutions_directes" * 20 AS float
                ) / 60.0 AS "biodiversite_solution_minutes",
                CAST(
                  "public"."keywords"."number_of_attenuation_climatique_solutions_directes" * 20 AS float
                ) / 60.0 AS "climat_attenuation_minutes",
                CAST(
                  "public"."keywords"."number_of_adaptation_climatique_solutions_directes" * 20 AS float
                ) / 60.0 AS "climat_adaptation_minutes",
                CAST(
                  "public"."keywords"."number_of_ressources" * 20 AS float
                ) / 60.0 AS "ressource_minutes",
                CAST(
                  "public"."keywords"."number_of_ressources_solutions" * 20 AS float
                ) / 60.0 AS "ressource_solution_minute",
                CAST(
                  "public"."keywords"."number_of_keywords_climat" * 20 AS float
                ) / 60.0 AS "climat_total_minutes",
                CAST(
                  "public"."keywords"."number_of_keywords_biodiversite" * 20 AS float
                ) / 60.0 AS "biodiversite_total_minutes",
                CAST(
                  "public"."keywords"."number_of_keywords_ressources" * 20 AS float
                ) / 60.0 AS "ressource_total_minutes",
                CAST(
                  COALESCE("Keywords Hors Pub"."number_of_keywords", "public"."keywords"."number_of_keywords") * 20 AS float
                ) / 60.0 AS "crise_env_minutes_hors_pub",
                -- airtime analysed without the ad breaks
                "Program Metadata - Channel Name"."duration_minutes" - COALESCE("Ad Airtime"."ad_minutes", 0) AS "duration_minutes_hors_pub",
                "public"."keywords"."channel_name" AS "channel_name",
                "Program Metadata - Channel Name"."duration_minutes" AS "Program Metadata - Channel Name__duration_minutes",
                "Program Metadata - Channel Name"."weekday" AS "Program Metadata - Channel Name__weekday",
                "Program Metadata - Channel Name"."public" AS "Program Metadata - Channel Name__public",
                "Program Metadata - Channel Name"."infocontinue" AS "Program Metadata - Channel Name__infocontinue",
                "Program Metadata - Channel Name"."radio" AS "Program Metadata - Channel Name__radio",
                "Program Metadata - Channel Name"."start" AS "Program Metadata - Channel Name__start",
                "Program Metadata - Channel Name"."end" AS "Program Metadata - Channel Name__end",
                "Program Metadata - Channel Name"."channel_title" AS "Program Metadata - Channel Name__channel_title",
                "Program Metadata - Channel Name"."channel_program" AS "Program Metadata - Channel Name__channel_program",
                "Program Metadata - Channel Name"."channel_program_type" AS "Program Metadata - Channel Name__channel_program_type"
              FROM
                "public"."keywords"
                INNER JOIN "public"."program_metadata" AS "Program Metadata - Channel Name" ON (
                  "public"."keywords"."channel_name" = "Program Metadata - Channel Name"."channel_name"
                )
              
                AND (
                  "public"."keywords"."channel_program" = "Program Metadata - Channel Name"."channel_program"
                )
                AND (
                  "public"."keywords"."channel_program_type" = "Program Metadata - Channel Name"."channel_program_type"
                )
                AND (
                  COALESCE(
                    NULLIF(
                      (
                        (
                          (
                            CAST(
                              extract(
                                dow
                                from
                                  "public"."keywords"."start"
                              ) AS integer
                            ) + 1
                          ) + 6
                        ) % 7
                      ),
                      0
                    ),
                    7
                  ) = "Program Metadata - Channel Name"."weekday"
                )
                AND (
                  CAST("public"."keywords"."start" AS date) >= CAST(
                    "Program Metadata - Channel Name"."program_grid_start" AS date
                  )
                )
                AND (
                  CAST("public"."keywords"."start" AS date) <= CAST(
                    "Program Metadata - Channel Name"."program_grid_end" AS date
                  )
                )
                LEFT JOIN {{ ref('ad_airtime_program_day') }} AS "Ad Airtime" ON (
                  "Ad Airtime"."program_metadata_id" = "Program Metadata - Channel Name"."id"
                  AND "Ad Airtime"."jour" = CAST("public"."keywords"."start" AS date)
                )
                LEFT JOIN {{ ref('keywords_hors_pub') }} AS "Keywords Hors Pub" ON (
                  "Keywords Hors Pub"."id" = "public"."keywords"."id"
                  AND "Keywords Hors Pub"."start" = "public"."keywords"."start"
                )
            WHERE "public"."keywords"."country" = 'france' AND  "Program Metadata - Channel Name"."country" = 'france'
            -- a month is the average of its weekly shares: the window starts on the first Monday of a month
            AND {{ in_window('"public"."keywords"."start"', align='month') }}
            ) AS "source"
        
  GROUP BY
            CAST("source"."start" AS date),
            "source"."Program Metadata - Channel Name__channel_program",
            "source"."Program Metadata - Channel Name__channel_title",
            "source"."Program Metadata - Channel Name__duration_minutes"
        
  ORDER BY
            CAST("source"."start" AS date) ASC,
            "source"."Program Metadata - Channel Name__channel_program" ASC,
            "source"."Program Metadata - Channel Name__channel_title" ASC,
            "source"."Program Metadata - Channel Name__duration_minutes" ASC
        ) AS "source"
      GROUP BY
        DATE_TRUNC('week', CAST("source"."start" AS timestamp)),
        "source"."Program Metadata - Channel Name__channel_title"
      ORDER BY
        DATE_TRUNC('week', CAST("source"."start" AS timestamp)) ASC,
        "source"."Program Metadata - Channel Name__channel_title" ASC
    ) AS "source"
  GROUP BY
    DATE_TRUNC('month', CAST("source"."start" AS timestamp)), "Program Metadata - Channel Name__channel_title"
  ORDER BY
    DATE_TRUNC('month', CAST("source"."start" AS timestamp)) ASC
)

, methods_week AS (
  SELECT
    DATE_TRUNC('week', CAST(p.jour AS timestamp)) AS "week",
    p.channel_title,
    CAST(100 * SUM(p.crise_env_minutes) FILTER (WHERE p.method = 'provisional') AS float)
      / NULLIF(SUM(p.duration_minutes - p.ad_minutes) FILTER (WHERE p.method = 'provisional'), 0) AS "share_provisional",
    CAST(100 * SUM(p.crise_env_minutes) FILTER (WHERE p.method = 'nominal') AS float)
      / NULLIF(SUM(p.duration_minutes - p.ad_minutes) FILTER (WHERE p.method = 'nominal'), 0) AS "share_nominal",
    COALESCE(BOOL_AND(p.is_ad_classified) FILTER (WHERE p.method = 'nominal'), FALSE) AS is_ad_classified
  FROM {{ ref('keywords_occurrence_program_day') }} p
  GROUP BY 1, 2
)
, methods_month AS (
  SELECT
    DATE_TRUNC('month', "week") AS "start",
    channel_title,
    AVG("share_provisional") AS "avg_provisional",
    CASE WHEN BOOL_AND(is_ad_classified) THEN AVG("share_nominal") END AS "avg_nominal"
  FROM methods_week
  WHERE {{ in_window('"week"', align='month') }}
  GROUP BY 1, 2
)
, with_methods AS (
  SELECT g.*, m."avg_provisional", m."avg_nominal"
  FROM grouped_data g
  LEFT JOIN methods_month m ON m."start" = g."start" AND m.channel_title = g."channel_title"
)

SELECT 
    "start",
    "channel_title",
    "avg",
    "avg_hors_pub",
    "avg_provisional",
    "avg_nominal"
FROM with_methods

UNION ALL

SELECT 
    "start",
    'Aucun' AS "channel_title",
    AVG("avg") AS "avg_per_channel",
    AVG("avg_hors_pub") AS "avg_hors_pub",
    AVG("avg_provisional") AS "avg_provisional",
    -- every channel of the month needs its nominal share, else the average would mix channels
    CASE WHEN COUNT("avg_nominal") = COUNT(*) THEN AVG("avg_nominal") END AS "avg_nominal"
FROM with_methods
GROUP BY "start"

ORDER BY "start", "channel_title"