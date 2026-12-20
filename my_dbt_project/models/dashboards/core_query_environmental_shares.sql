{{ config(
    materialized='incremental'
    ,incremental_strategy='delete+insert'
    ,unique_key=['start','"Program Metadata - Channel Name__channel_title"']
    ,on_schema_change='append_new_columns'
  )
}}

{#- The "hors pub" columns (last ones) leave out the classified ads (ad_airtime_intervals, from
    ad_keyword_start_date): their airtime from the denominator (ad_airtime_program_day) and the keywords said during
    them from the numerator (keywords_hors_pub). The other columns keep the historical method, to compare with the
    years before.
    The "provisional" and "nominal" columns (from occurrences_start_date) are the two new methods, computed from
    public.keywords_occurrences (keywords_occurrence_program_day): provisional, the occurrences outside the stop words
    with an estimated ad airtime left out of the denominator; nominal, every occurrence except those said during a
    classified ad, the real ad airtime left out, empty unless the ads of every program day of the week are classified.
    Same weeks and channels as the historical rows (left join): they are not read before the catch-up of 2026 is
    done. -#}

WITH legacy AS (
SELECT
  DATE_TRUNC('week', CAST("source"."start" AS timestamp)) AS "start",
  "source"."Program Metadata - Channel Name__channel_title" AS "Program Metadata - Channel Name__channel_title",
  "source"."Program Metadata - Channel Name__public" AS "Program Metadata - Channel Name__public",
  "source"."Program Metadata - Channel Name__infocontinue" AS "Program Metadata - Channel Name__infocontinue",
  "source"."Program Metadata - Channel Name__radio" AS "Program Metadata - Channel Name__radio",
  SUM("source"."Program Metadata - Channel Name__duration_minutes") AS "sum_duration_minutes",
  CAST(SUM("source"."sum") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% environnement total",
  CAST(SUM("source"."sum_2") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% climat",
  CAST(SUM("source"."sum_8") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% climat cause",
  CAST(SUM("source"."sum_5") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% climat solutions adaptation ",
  CAST(SUM("source"."sum_7") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% climat consequences",
  CAST(SUM("source"."sum_6") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% climat solutions attenuation",
  CAST(SUM("source"."sum_9") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% climat constat",
  CAST(SUM("source"."sum_3") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% biodiversite",
  CAST(SUM("source"."sum_13") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% biodiversité constat",
  CAST(SUM("source"."sum_10") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% biodiversité solutions",
  CAST(SUM("source"."sum_11") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% biodiversité conséquences",
  CAST(SUM("source"."sum_12") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% biodiversité causes",
  CAST(SUM("source"."sum_4") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% ressources",
  CAST(SUM("source"."sum_15") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% ressources constat",
  CAST(SUM("source"."sum_14") AS float) / NULLIF(
    SUM(
      "source"."Program Metadata - Channel Name__duration_minutes"
    ),
    0
  ) AS "% ressources solutions",
  SUM("source"."duration_minutes_hors_pub") AS "sum_duration_minutes_hors_pub",
  CAST(SUM("source"."sum_hors_pub") AS float) / NULLIF(SUM("source"."duration_minutes_hors_pub"), 0) AS "% environnement total hors pub",
  CAST(SUM("source"."sum_2_hors_pub") AS float) / NULLIF(SUM("source"."duration_minutes_hors_pub"), 0) AS "% climat hors pub",
  CAST(SUM("source"."sum_3_hors_pub") AS float) / NULLIF(SUM("source"."duration_minutes_hors_pub"), 0) AS "% biodiversite hors pub",
  CAST(SUM("source"."sum_4_hors_pub") AS float) / NULLIF(SUM("source"."duration_minutes_hors_pub"), 0) AS "% ressources hors pub"
FROM
  (
    SELECT
      CAST("source"."start" AS date) AS "start",
      "source"."Program Metadata - Channel Name__channel_program" AS "Program Metadata - Channel Name__channel_program",
      "source"."Program Metadata - Channel Name__channel_title" AS "Program Metadata - Channel Name__channel_title",
      "source"."Program Metadata - Channel Name__duration_minutes" AS "Program Metadata - Channel Name__duration_minutes",
      "source"."Program Metadata - Channel Name__channel_program_type" AS "Program Metadata - Channel Name__channel_program_type",
      "source"."Program Metadata - Channel Name__public" AS "Program Metadata - Channel Name__public",
      "source"."Program Metadata - Channel Name__infocontinue" AS "Program Metadata - Channel Name__infocontinue",
      "source"."Program Metadata - Channel Name__radio" AS "Program Metadata - Channel Name__radio",
      SUM("source"."crise_env_minutes") AS "sum",
      SUM("source"."climat_total_minutes") AS "sum_2",
      SUM("source"."biodiversite_total_minutes") AS "sum_3",
      SUM("source"."ressource_total_minutes") AS "sum_4",
      SUM("source"."climat_adaptation_minutes") AS "sum_5",
      SUM("source"."climat_attenuation_minutes") AS "sum_6",
      SUM("source"."climat_consequence_minutes") AS "sum_7",
      SUM("source"."climat_cause_minutes") AS "sum_8",
      SUM("source"."climat_constat_minutes") AS "sum_9",
      SUM("source"."biodiversite_solution_minutes") AS "sum_10",
      SUM("source"."biodiversite_consequence_minutes") AS "sum_11",
      SUM("source"."biodiversite_cause_minutes") AS "sum_12",
      SUM("source"."biodiversite_concept_minutes") AS "sum_13",
      SUM("source"."ressource_solution_minute") AS "sum_14",
      SUM("source"."ressource_minutes") AS "sum_15",
      -- one program day per group: its airtime without the ads is the same on every segment
      MAX("source"."duration_minutes_hors_pub") AS "duration_minutes_hors_pub",
      SUM("source"."crise_env_minutes_hors_pub") AS "sum_hors_pub",
      SUM("source"."climat_total_minutes_hors_pub") AS "sum_2_hors_pub",
      SUM("source"."biodiversite_total_minutes_hors_pub") AS "sum_3_hors_pub",
      SUM("source"."ressource_total_minutes_hors_pub") AS "sum_4_hors_pub"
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
          {%- for column, alias in [('number_of_keywords', 'crise_env_minutes'), ('number_of_keywords_climat', 'climat_total_minutes'), ('number_of_keywords_biodiversite', 'biodiversite_total_minutes'), ('number_of_keywords_ressources', 'ressource_total_minutes')] %}
          CAST(
            COALESCE("Keywords Hors Pub"."{{ column }}", "public"."keywords"."{{ column }}") * 20 AS float
          ) / 60.0 AS "{{ alias }}_hors_pub",
          {%- endfor %}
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
            CAST(
              CAST("public"."keywords"."start" AS date) AS timestamptz
            ) >= CAST(
              CAST(
                "Program Metadata - Channel Name"."program_grid_start" AS date
              ) AS timestamp
            )
          )
          AND (
            CAST(
              CAST("public"."keywords"."start" AS date) AS timestamptz
            ) <= CAST(
              CAST(
                "Program Metadata - Channel Name"."program_grid_end" AS date
              ) AS timestamp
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
          WHERE "public"."keywords"."country" = 'france'
            AND {{ in_window('"public"."keywords"."start"') }}
      ) AS "source"
   
GROUP BY
      CAST("source"."start" AS date),
      "source"."Program Metadata - Channel Name__channel_program",
      "source"."Program Metadata - Channel Name__channel_title",
      "source"."Program Metadata - Channel Name__duration_minutes",
      "source"."Program Metadata - Channel Name__channel_program_type",
      "source"."Program Metadata - Channel Name__public",
      "source"."Program Metadata - Channel Name__infocontinue",
      "source"."Program Metadata - Channel Name__radio"
   
ORDER BY
      CAST("source"."start" AS date) ASC,
      "source"."Program Metadata - Channel Name__channel_program" ASC,
      "source"."Program Metadata - Channel Name__channel_title" ASC,
      "source"."Program Metadata - Channel Name__duration_minutes" ASC,
      "source"."Program Metadata - Channel Name__channel_program_type" ASC,
      "source"."Program Metadata - Channel Name__public" ASC,
      "source"."Program Metadata - Channel Name__infocontinue" ASC,
      "source"."Program Metadata - Channel Name__radio" ASC
  ) AS "source"
GROUP BY
  DATE_TRUNC('week', CAST("source"."start" AS timestamp)),
  "source"."Program Metadata - Channel Name__channel_title",
  "source"."Program Metadata - Channel Name__public",
  "source"."Program Metadata - Channel Name__infocontinue",
  "source"."Program Metadata - Channel Name__radio"
ORDER BY
  DATE_TRUNC('week', CAST("source"."start" AS timestamp)) ASC,
  "source"."Program Metadata - Channel Name__channel_title" ASC,
  "source"."Program Metadata - Channel Name__public" ASC,
  "source"."Program Metadata - Channel Name__infocontinue" ASC,
  "source"."Program Metadata - Channel Name__radio" ASC

),
methods AS (
  SELECT
    DATE_TRUNC('week', CAST(p.jour AS timestamp)) AS "start",
    p.channel_title,
{%- for method in ['provisional', 'nominal'] %}
    SUM(p.duration_minutes - p.ad_minutes) FILTER (WHERE p.method = '{{ method }}') AS duration_{{ method }},
    SUM(p.crise_env_minutes) FILTER (WHERE p.method = '{{ method }}') AS env_{{ method }},
    SUM(p.climat_total_minutes) FILTER (WHERE p.method = '{{ method }}') AS climat_{{ method }},
    SUM(p.biodiversite_total_minutes) FILTER (WHERE p.method = '{{ method }}') AS biodiversite_{{ method }},
    SUM(p.ressource_total_minutes) FILTER (WHERE p.method = '{{ method }}') AS ressources_{{ method }},
{%- endfor %}
    COALESCE(BOOL_AND(p.is_ad_classified) FILTER (WHERE p.method = 'nominal'), FALSE) AS is_ad_classified
  FROM {{ ref('keywords_occurrence_program_day') }} p
  WHERE {{ in_window('p.jour') }}
  GROUP BY 1, 2
)
SELECT
  legacy.*,
{%- for method in ['provisional', 'nominal'] %}
  {%- set classified = "" if method == 'provisional' else "CASE WHEN m.is_ad_classified THEN " %}
  {%- set classified_end = "" if method == 'provisional' else " END" %}
  {{ classified }}m.duration_{{ method }}{{ classified_end }} AS "sum_duration_minutes_{{ method }}",
  {{ classified }}CAST(m.env_{{ method }} AS float) / NULLIF(m.duration_{{ method }}, 0){{ classified_end }} AS "% environnement total {{ method }}",
  {{ classified }}CAST(m.climat_{{ method }} AS float) / NULLIF(m.duration_{{ method }}, 0){{ classified_end }} AS "% climat {{ method }}",
  {{ classified }}CAST(m.biodiversite_{{ method }} AS float) / NULLIF(m.duration_{{ method }}, 0){{ classified_end }} AS "% biodiversite {{ method }}",
  {{ classified }}CAST(m.ressources_{{ method }} AS float) / NULLIF(m.duration_{{ method }}, 0){{ classified_end }} AS "% ressources {{ method }}"{{ "," if not loop.last }}
{%- endfor %}
FROM legacy
LEFT JOIN methods m
  ON m."start" = legacy."start"
 AND m.channel_title = legacy."Program Metadata - Channel Name__channel_title"
ORDER BY legacy."start", legacy."Program Metadata - Channel Name__channel_title"
