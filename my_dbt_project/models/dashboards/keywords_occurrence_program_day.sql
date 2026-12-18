{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['method', 'jour']},
        ],
    )
}}

{#- Program days of the two new methods (keywords_occurrence_counts): one row per method, monitored program of
    program_metadata and day (Paris) with at least one segment kept by the method, as the historical dashboards count a
    program day only when it has a keyword segment.
    - minutes columns: the windows of 20 s of the counts of keywords_occurrence_counts, in minutes.
    - ad_minutes: airtime of the ads, subtracted from duration_minutes for the share. nominal: the classified ads of
      that day (ad_airtime_program_day). provisional: an estimate, the average of ad_airtime_program_day on the same
      program (same weekday) over the last occurrences_ad_estimate_weeks classified days before it (a classified day
      without ad counts 0), 0 without any (nb_weeks_ad_estimate 0). The share of a program day then keeps the same
      definition when it goes from provisional to nominal; to check against the nominal on classified weeks (backtest).
    - is_ad_classified: every segment of the day is on a day whose ads are classified (ad_coverage): the nominal value
      is meaningful. -#}
{% set start_date = var('occurrences_start_date', '2026-01-01') %}
{% set estimate_weeks = var('occurrences_ad_estimate_weeks', 8) %}
{#- ad_coverage: build of the previous run (see keywords_occurrence_counts), none on a new database: no estimate -#}
{%- set coverage_ref = ref('ad_coverage') -%}
{%- set coverage_relation = load_relation(coverage_ref) if execute else none -%}
{%- set counts = [
    ('number_of_keywords', 'crise_env_minutes'),
    ('number_of_keywords_climat', 'climat_total_minutes'),
    ('number_of_keywords_biodiversite', 'biodiversite_total_minutes'),
    ('number_of_keywords_ressources', 'ressource_total_minutes'),
    ('number_of_changement_climatique_constat', 'climat_constat_minutes'),
    ('number_of_changement_climatique_causes_directes', 'climat_cause_minutes'),
    ('number_of_changement_climatique_consequences', 'climat_consequence_minutes'),
    ('number_of_attenuation_climatique_solutions_directes', 'climat_attenuation_minutes'),
    ('number_of_adaptation_climatique_solutions_directes', 'climat_adaptation_minutes'),
    ('number_of_biodiversite_concepts_generaux', 'biodiversite_concept_minutes'),
    ('number_of_biodiversite_causes_directes', 'biodiversite_cause_minutes'),
    ('number_of_biodiversite_consequences', 'biodiversite_consequence_minutes'),
    ('number_of_biodiversite_solutions_directes', 'biodiversite_solution_minutes'),
    ('number_of_ressources', 'ressource_minutes'),
    ('number_of_ressources_solutions', 'ressource_solution_minutes'),
] -%}

WITH program_days AS (
    SELECT
        method,
        program_metadata_id,
        jour,
        channel_name,
        channel_title,
        channel_program,
        duration_minutes,
        public,
        infocontinue,
        radio,
        BOOL_AND(is_ad_classified) AS is_ad_classified,
{%- for column, minutes in counts %}
        SUM({{ column }}) * {{ var('keyword_window_sec', 20) }} / 60.0 AS {{ minutes }}{{ "," if not loop.last }}
{%- endfor %}
    FROM {{ ref('keywords_occurrence_counts') }}
    WHERE program_metadata_id IS NOT NULL
    GROUP BY method, program_metadata_id, jour, channel_name, channel_title, channel_program, duration_minutes, public,
        infocontinue, radio
),
-- the classified days of the same program before each provisional day, most recent first
past_days AS (
    SELECT
        p.program_metadata_id,
        p.jour,
        (p.jour - 7 * k)::date AS past_jour,
        ROW_NUMBER() OVER (PARTITION BY p.program_metadata_id, p.jour ORDER BY k) AS rank_week
    FROM (SELECT DISTINCT program_metadata_id, jour, channel_name FROM program_days WHERE method = 'provisional') p
    CROSS JOIN generate_series(1, 52) AS k
{%- if coverage_relation is not none %}
    JOIN {{ coverage_relation }} cov
      ON cov.channel_name = p.channel_name
     AND (p.jour - 7 * k)::date <= cov.classified_until
    WHERE (p.jour - 7 * k)::date >= '{{ start_date }}'::date
{%- else %}
    WHERE FALSE
{%- endif %}
),
estimated AS (
    SELECT
        d.program_metadata_id,
        d.jour,
        AVG(COALESCE(a.ad_minutes, 0)) AS ad_minutes,
        COUNT(*) AS nb_weeks
    FROM past_days d
    LEFT JOIN {{ ref('ad_airtime_program_day') }} a
      ON a.program_metadata_id = d.program_metadata_id
     AND a.jour = d.past_jour
    WHERE d.rank_week <= {{ estimate_weeks }}
    GROUP BY d.program_metadata_id, d.jour
)
SELECT
    p.method,
    p.program_metadata_id,
    p.jour,
    p.channel_name,
    p.channel_title,
    p.channel_program,
    p.duration_minutes,
    p.public,
    p.infocontinue,
    p.radio,
    p.is_ad_classified,
    (CASE
        WHEN p.method = 'nominal' THEN COALESCE(a.ad_minutes, 0)
        ELSE COALESCE(e.ad_minutes, 0)
    END)::double precision AS ad_minutes,
    COALESCE(e.nb_weeks, 0)::int AS nb_weeks_ad_estimate,
{%- for column, minutes in counts %}
    p.{{ minutes }}::double precision AS {{ minutes }}{{ "," if not loop.last }}
{%- endfor %}
FROM program_days p
LEFT JOIN {{ ref('ad_airtime_program_day') }} a
  ON p.method = 'nominal'
 AND a.program_metadata_id = p.program_metadata_id
 AND a.jour = p.jour
LEFT JOIN estimated e
  ON p.method = 'provisional'
 AND e.program_metadata_id = p.program_metadata_id
 AND e.jour = p.jour
