{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['segment_start']},
            {'columns': ['method', 'channel_name', 'segment_start']},
        ],
    )
}}

{#- Keyword counts of the two new methods, recomputed from public.keywords_occurrences (one row per occurrence in the
    raw transcript, repetitions included, each with the time of its own subtitle word): one row per segment and per
    method, French segments from occurrences_start_date, with at least one occurrence kept by the method.
    - provisional: the occurrences outside the stop words (is_in_stop_word false, every source of stop words, the ad
      detection included).
    - nominal: every occurrence (no stop word), those said during a classified ad (ad_airtime_intervals) left out.
      Meaningful only where the ads of the channel are classified: is_ad_classified (day up to
      ad_coverage.classified_until).
    Same counts as detect_keywords.get_themes_keywords_duration, from the occurrences: windows of
    {{ var('keyword_window_sec', 20) }} s from the start of the segment, from 0 to the last window of the 2 minutes;
    a count is the number of windows holding a direct occurrence of its themes. An indirect occurrence counts as
    direct (hrfp) when a direct occurrence of its subject (climat, biodiversite, ressources) is kept by the method in
    the same or a neighbouring window. Unlike the historical method, every repetition has its own window (bias of the
    repetitions) and its own timestamp (bias of the timestamps); the hard-coded rules of remove_stopwords (groupe
    verlaine...) are not applied.
    Program: the row of program_metadata of the segment, joined as in core_query_environmental_shares (channel, program,
    type, weekday, grid dates). Rebuilt in full at each run. Empty when keywords_occurrences does not exist. -#}
{% set start_date = var('occurrences_start_date', '2026-01-01') %}
{% set window_ms = var('keyword_window_sec', 20) * 1000 %}
{% set last_window = (120 // var('keyword_window_sec', 20)) - 1 %}
{%- set climat = ['changement_climatique_constat', 'changement_climatique_causes', 'changement_climatique_consequences', 'attenuation_climatique_solutions', 'adaptation_climatique_solutions'] -%}
{%- set biodiversite = ['biodiversite_concepts_generaux', 'biodiversite_causes', 'biodiversite_consequences', 'biodiversite_solutions'] -%}
{%- set ressources = ['ressources', 'ressources_solutions'] -%}
{#- count column of public.keywords -> direct themes (detect_keywords.py), as in keywords_hors_pub -#}
{%- set counts = [
    ('number_of_keywords', none),
    ('number_of_keywords_climat', climat),
    ('number_of_keywords_biodiversite', biodiversite),
    ('number_of_keywords_ressources', ressources),
    ('number_of_changement_climatique_constat', ['changement_climatique_constat']),
    ('number_of_changement_climatique_causes_directes', ['changement_climatique_causes']),
    ('number_of_changement_climatique_consequences', ['changement_climatique_consequences']),
    ('number_of_attenuation_climatique_solutions_directes', ['attenuation_climatique_solutions']),
    ('number_of_adaptation_climatique_solutions_directes', ['adaptation_climatique_solutions']),
    ('number_of_biodiversite_concepts_generaux', ['biodiversite_concepts_generaux']),
    ('number_of_biodiversite_causes_directes', ['biodiversite_causes']),
    ('number_of_biodiversite_consequences', ['biodiversite_consequences']),
    ('number_of_biodiversite_solutions_directes', ['biodiversite_solutions']),
    ('number_of_ressources', ['ressources']),
    ('number_of_ressources_solutions', ['ressources_solutions']),
] -%}
{%- set occurrences_relation = load_relation(source('public', 'keywords_occurrences')) if execute else none -%}
{#- ad_coverage is built by the advertising run, after this one (entrypoints/dbt.sh): the build of the previous run is
    read, none on a new database (no day classified) -#}
{%- set coverage_ref = ref('ad_coverage') -%}
{%- set coverage_relation = load_relation(coverage_ref) if execute else none -%}

{%- if not execute or occurrences_relation is not none %}
WITH occ AS (
    SELECT
        o.id,
        o.segment_id,
        o.segment_start,
        o.channel_name,
        o.channel_program,
        o.channel_program_type,
        o.is_in_stop_word,
        o.timestamp_ms,
        REPLACE(o.theme, '_indirectes', '') AS direct_theme,
        o.theme LIKE '%indirect%' AS is_indirect,
        CASE
            WHEN o.theme LIKE '%climatique%' THEN 'climat'
            WHEN o.theme LIKE '%biodiversite%' THEN 'biodiversite'
            WHEN o.theme LIKE '%ressources%' THEN 'ressources'
        END AS subject,
        LEAST(GREATEST(FLOOR(
            (o.timestamp_ms - EXTRACT(EPOCH FROM o.segment_start) * 1000) / {{ window_ms }}
        ), 0), {{ last_window }})::int AS window_number
    FROM {{ source('public', 'keywords_occurrences') }} o
    WHERE o.country = 'france'
      AND (o.segment_start AT TIME ZONE 'Europe/Paris') >= '{{ start_date }}'::timestamp
),
intervals AS (
    SELECT channel_name, start_ms, end_ms
    FROM {{ ref('ad_airtime_intervals') }}
),
-- the minutes covered by each interval: an equality join on the channel and the minute instead of a range join
interval_minutes AS (
    SELECT i.channel_name, i.start_ms, i.end_ms, m AS minute_ms
    FROM intervals i
    CROSS JOIN LATERAL generate_series((i.start_ms / 60000) * 60000, (i.end_ms / 60000) * 60000, 60000) m
),
in_ad AS (
    SELECT DISTINCT o.id
    FROM occ o
    JOIN interval_minutes im
      ON im.channel_name = o.channel_name
     AND im.minute_ms = (o.timestamp_ms / 60000) * 60000
    WHERE o.timestamp_ms BETWEEN im.start_ms AND im.end_ms
),
kept AS (
    SELECT o.*, 'provisional' AS method
    FROM occ o
    WHERE NOT o.is_in_stop_word
    UNION ALL
    SELECT o.*, 'nominal' AS method
    FROM occ o
    LEFT JOIN in_ad ia ON ia.id = o.id
    WHERE ia.id IS NULL
),
direct_windows AS (
    SELECT DISTINCT method, segment_id, segment_start, subject, window_number
    FROM kept
    WHERE NOT is_indirect
),
-- the direct occurrences, and the indirect ones next to a direct occurrence of their subject (hrfp)
direct AS (
    SELECT k.method, k.segment_id, k.segment_start, k.direct_theme, k.window_number
    FROM kept k
    WHERE NOT k.is_indirect
    UNION ALL
    SELECT DISTINCT k.method, k.segment_id, k.segment_start, k.direct_theme, k.window_number
    FROM kept k
    JOIN direct_windows d
      ON d.method = k.method
     AND d.segment_id = k.segment_id
     AND d.segment_start = k.segment_start
     AND d.subject = k.subject
     AND d.window_number BETWEEN k.window_number - 1 AND k.window_number + 1
    WHERE k.is_indirect
),
segments AS (
    SELECT DISTINCT method, segment_id, segment_start, channel_name, channel_program, channel_program_type
    FROM kept
),
counted AS (
    SELECT
        s.method,
        s.segment_id,
        s.segment_start,
{%- for column, themes in counts %}
        COUNT(DISTINCT d.window_number){% if themes is not none %} FILTER (WHERE d.direct_theme IN ({{ "'" ~ themes | join("', '") ~ "'" }})){% endif %} AS {{ column }}{{ "," if not loop.last }}
{%- endfor %}
    FROM segments s
    LEFT JOIN direct d
      ON d.method = s.method AND d.segment_id = s.segment_id AND d.segment_start = s.segment_start
    GROUP BY s.method, s.segment_id, s.segment_start
)
SELECT
    s.method,
    s.segment_id,
    s.segment_start,
    (s.segment_start AT TIME ZONE 'Europe/Paris')::date AS jour,
    s.channel_name,
    s.channel_program,
    s.channel_program_type,
    pm.id AS program_metadata_id,
    pm.channel_title,
    pm.duration_minutes,
    pm.public,
    pm.infocontinue,
    pm.radio,
    -- the ads of the channel are classified up to this day: nominal is meaningful
{%- if coverage_relation is not none %}
    COALESCE((s.segment_start AT TIME ZONE 'Europe/Paris')::date <= cov.classified_until, FALSE) AS is_ad_classified,
{%- else %}
    FALSE AS is_ad_classified,
{%- endif %}
{%- for column, themes in counts %}
    c.{{ column }}::int AS {{ column }}{{ "," if not loop.last }}
{%- endfor %}
FROM segments s
JOIN counted c ON c.method = s.method AND c.segment_id = s.segment_id AND c.segment_start = s.segment_start
LEFT JOIN {{ source('public', 'program_metadata') }} pm
  ON pm.channel_name = s.channel_name
 AND pm.channel_program = s.channel_program
 AND pm.channel_program_type = s.channel_program_type
 AND pm.weekday = EXTRACT(ISODOW FROM (s.segment_start AT TIME ZONE 'Europe/Paris'))
 AND (s.segment_start AT TIME ZONE 'Europe/Paris')::date >= CAST(pm.program_grid_start AS date)
 AND (s.segment_start AT TIME ZONE 'Europe/Paris')::date <= COALESCE(CAST(pm.program_grid_end AS date), '2100-01-01'::date)
 AND pm.country = 'france'
{%- if coverage_relation is not none %}
LEFT JOIN {{ coverage_relation }} cov ON cov.channel_name = s.channel_name
{%- endif %}
{%- else %}
{{ log(model.name ~ ": no public.keywords_occurrences, no row", info=True) }}
SELECT NULL::text AS method, NULL::text AS segment_id, NULL::timestamptz AS segment_start, NULL::date AS jour,
    NULL::text AS channel_name, NULL::text AS channel_program, NULL::text AS channel_program_type,
    NULL::text AS program_metadata_id, NULL::text AS channel_title, NULL::int AS duration_minutes,
    NULL::boolean AS public, NULL::boolean AS infocontinue, NULL::boolean AS radio, NULL::boolean AS is_ad_classified,
{%- for column, themes in counts %}
    NULL::int AS {{ column }}{{ "," if not loop.last }}
{%- endfor %}
WHERE FALSE
{%- endif %}
