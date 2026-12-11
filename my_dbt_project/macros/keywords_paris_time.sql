{#- Paris local time of public.keywords.start: a timestamp with time zone in production, converted to Paris
    time; a timestamp without time zone in the dbt seed of the tests, whose values are already Paris times (the
    +01:00 / +02:00 offsets of the CSV are ignored by Postgres when loading a timestamp without time zone). -#}
{% macro keywords_paris_time(alias) %}
  {%- set ns = namespace(start_type=none) -%}
  {%- if execute -%}
    {%- set relation = adapter.get_relation(database=target.database, schema='public', identifier='keywords') -%}
    {%- if relation is not none -%}
      {%- for column in adapter.get_columns_in_relation(relation) if column.name == 'start' -%}
        {%- set ns.start_type = column.data_type -%}
      {%- endfor -%}
    {%- endif -%}
  {%- endif -%}
  {%- if ns.start_type is not none and 'with time zone' in ns.start_type -%}
    ({{ alias }}.start AT TIME ZONE 'Europe/Paris')
  {%- else -%}
    {{ alias }}.start::timestamp
  {%- endif -%}
{% endmacro %}

{#- Epoch in milliseconds of public.keywords.start, the origin of the 20 s windows of the keyword counts
    (detect_keywords.get_window_number): the real instant for a timestamp with time zone (production); for a
    timestamp without time zone (dbt seed of the tests), the value read as UTC, the time zone in which dbt seed
    writes the +01:00 / +02:00 times of the CSV (20:50+01:00 is stored 19:50). -#}
{% macro keywords_start_epoch_ms(alias) %}
  {%- set ns = namespace(start_type=none) -%}
  {%- if execute -%}
    {%- set relation = adapter.get_relation(database=target.database, schema='public', identifier='keywords') -%}
    {%- if relation is not none -%}
      {%- for column in adapter.get_columns_in_relation(relation) if column.name == 'start' -%}
        {%- set ns.start_type = column.data_type -%}
      {%- endfor -%}
    {%- endif -%}
  {%- endif -%}
  {%- if ns.start_type is not none and 'with time zone' in ns.start_type -%}
    (EXTRACT(EPOCH FROM {{ alias }}.start) * 1000)
  {%- else -%}
    (EXTRACT(EPOCH FROM ({{ alias }}.start::timestamp AT TIME ZONE 'UTC')) * 1000)
  {%- endif -%}
{% endmacro %}
