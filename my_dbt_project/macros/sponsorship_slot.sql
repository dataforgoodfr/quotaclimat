{#- True when an occurrence broadcast on channel_column at occurrence_column (timestamp in UTC) falls in a slot of
    the dbt var ad_sponsorship_rules: a channel and hour (Paris time) without advertising, where what the
    classification labels AD is a sponsorship. Applied to the occurrence, not to the ad: the same spot elsewhere
    stays an ad. Rule: channel_name, with from_hour / to_hour (from_hour included, to_hour excluded, the window can
    cross midnight) when the channel has advertising at other hours. FALSE without any rule. -#}
{% macro sponsorship_slot(channel_column, occurrence_column) %}
{%- set rules = var('ad_sponsorship_rules', []) -%}
{%- set hour = "EXTRACT(HOUR FROM (" ~ occurrence_column ~ " AT TIME ZONE 'UTC') AT TIME ZONE 'Europe/Paris')" -%}
(
{%- for rule in rules %}
  {% if not loop.first %}OR {% endif %}({{ channel_column }} = '{{ rule['channel_name'] }}'
  {%- if rule.get('from_hour') is not none and rule.get('to_hour') is not none %}
    {%- if rule['from_hour'] < rule['to_hour'] %}
    AND {{ hour }} >= {{ rule['from_hour'] }} AND {{ hour }} < {{ rule['to_hour'] }}
    {%- else %}
    AND ({{ hour }} >= {{ rule['from_hour'] }} OR {{ hour }} < {{ rule['to_hour'] }})
    {%- endif %}
  {%- endif %})
{%- else %}
  FALSE
{%- endfor %}
)
{%- endmacro %}
