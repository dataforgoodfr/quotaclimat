{{
    config(
        materialized='table',
    )
}}

{#- One row per classified ad (advertising.ad): its content type as predicted (fragment_type) and as used by the
    analyses (content_type), corrected by the rules of the var ad_sponsorship_rules.
    The classification labels as AD the sponsorships of the channels that broadcast no advertising at all
    (franceinfotv, france24) or none at some hours (france2 and fr3-idf from 20:00 to 06:00, Paris time): an ad
    broadcast at least once on such a channel and hour is a sponsorship, on every channel (decision of 2026-12-15:
    the content type belongs to the spot, and the sponsorships are not told apart well yet). Only the AD ads are
    corrected; the raw tables are not changed.
    Rule: channel_name, with from_hour / to_hour (hours of Paris time, from_hour included, to_hour excluded, the
    window can cross midnight) when the channel has advertising at other hours. -#}
{% set rules = var('ad_sponsorship_rules', []) %}

WITH matched AS (
    SELECT DISTINCT o.ad_id
    FROM {{ source('advertising', 'ad_occurrence') }} o
    JOIN {{ source('advertising', 'ad') }} a ON a.id = o.ad_id
    WHERE a.fragment_type = 'AD'
      AND o.deleted_at IS NULL
      AND (
        {%- for rule in rules %}
        {% if not loop.first %}OR {% endif %}(
            o.channel_name = '{{ rule['channel_name'] }}'
            {%- if rule.get('from_hour') is not none and rule.get('to_hour') is not none %}
            {%- set hour = "EXTRACT(HOUR FROM (o.occurrence_date AT TIME ZONE 'UTC') AT TIME ZONE 'Europe/Paris')" %}
            {%- if rule['from_hour'] < rule['to_hour'] %}
            AND {{ hour }} >= {{ rule['from_hour'] }} AND {{ hour }} < {{ rule['to_hour'] }}
            {%- else %}
            AND ({{ hour }} >= {{ rule['from_hour'] }} OR {{ hour }} < {{ rule['to_hour'] }})
            {%- endif %}
            {%- endif %}
        )
        {%- else %}
        FALSE
        {%- endfor %}
      )
)
SELECT
    a.id AS ad_id,
    a.fragment_type,
    CASE WHEN m.ad_id IS NOT NULL THEN 'SPONSORSHIP' ELSE a.fragment_type END AS content_type,
    m.ad_id IS NOT NULL AS is_corrected_sponsorship
FROM {{ source('advertising', 'ad') }} a
LEFT JOIN matched m ON m.ad_id = a.id
