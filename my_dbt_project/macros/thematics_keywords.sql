{#
  Shared pieces of the thematics keyword models (models/dashboards/core_query_thematics_keywords*.sql and
  core_query_keywords_macro_category*.sql).

  keywords_with_timestamp (public.keywords) holds one entry per detected keyword, theme and category, e.g.
    {"keyword": "zinc", "theme": "biodiversite_causes", "category": "Pollution", "hrfp": true, ...}
  The category and high_risk_of_false_positive of the models come from the current dictionary (public.dictionary,
  rewritten from keyword.json at each import), so that a change of the dictionary applies to the past weeks without
  reprocessing them (the category of the entry is the one of the dictionary at detection time).

  "hrfp": true marks an indirect keyword (theme "..._indirectes") promoted to its direct theme because a direct
  keyword of the same crisis was said next to it (transform_false_positive_keywords_to_positive in
  quotaclimat/data_processing/mediatree/detect_keywords.py). The entries still in an "..._indirectes" theme are
  filtered out by the models.
#}

{% macro kw_is_promoted(kw) -%}
  COALESCE(({{ kw }} ->> 'hrfp')::boolean, FALSE)
{%- endmacro %}

{#
  Current dictionary, one row per keyword (lowercase, as detected), language, direct theme, indirect or not,
  category and high_risk_of_false_positive. Join it with dictionary_join(): the former join
  (d.keyword = ko.keyword AND d.theme LIKE ko.theme || '%') counted a homograph once per language ("ademe" in 11
  languages, "cop31" in French and Dutch), missed the keywords stored with capitals ("GIEC", "COP21") and matched
  ressources_solutions for the theme ressources.
#}
{% macro dictionary_by_theme() -%}
  SELECT
    keyword,
    language,
    direct_theme,
    is_indirect,
    category,
    high_risk_of_false_positive,
    -- the keyword is both direct and indirect in this theme (35 keywords in 2026): the detection says which one
    BOOL_OR(is_indirect) OVER (PARTITION BY keyword, language, direct_theme)
      AND NOT BOOL_AND(is_indirect) OVER (PARTITION BY keyword, language, direct_theme) AS direct_and_indirect
  FROM (
    SELECT DISTINCT
      LOWER(d.keyword) AS keyword,
      d.language,
      REPLACE(d.theme, '_indirectes', '') AS direct_theme,
      d.theme LIKE '%_indirectes' AS is_indirect,
      COALESCE(NULLIF(d.category, ''), 'Transversal') AS category,
      d.high_risk_of_false_positive
    FROM public.dictionary d
  ) AS dictionary_lowercase
{%- endmacro %}

{# Join condition between an occurrence ko (keyword, theme, language, is_promoted) and dictionary_by_theme() d #}
{% macro dictionary_join(d, ko) -%}
  {{ d }}.keyword = {{ ko }}.keyword
  AND {{ d }}.language = {{ ko }}.language
  AND {{ d }}.direct_theme = {{ ko }}.theme
  AND (NOT {{ d }}.direct_and_indirect OR {{ d }}.is_indirect = {{ ko }}.is_promoted)
{%- endmacro %}

{#
  Language of the keyword dictionary used for a channel, as in quotaclimat/data_processing/mediatree/i8n/country.py:
  public.dictionary and public.keyword_macro_category have one row per keyword and language, so their joins must be
  filtered on it (a homograph would otherwise count once per language). The Belgian channels are French- or
  Dutch-speaking, from the seed chaine_communaute_belgique (`communaute` column, NULL for a channel missing from the
  seed: French, as BELGIUM_LANGUAGE). A country missing here gets NULL: no category nor macro-category.
#}
{% macro channel_language(country, communaute) -%}
  CASE {{ country }}
    WHEN 'france'  THEN 'french'
    WHEN 'belgium' THEN CASE WHEN {{ communaute }} = 'néerlandophone' THEN 'dutch' ELSE 'french' END
    WHEN 'germany' THEN 'german'
    WHEN 'brazil'  THEN 'portuguese'
    WHEN 'spain'   THEN 'spanish'
    WHEN 'poland'  THEN 'polish'
  END
{%- endmacro %}

{#
  Belgian channels with an editorial grid in program_metadata: only their segments inside a program of the grid
  are kept (core_query_thematics_keywords_be and core_query_keywords_macro_category_be). Quoted list, for
  ARRAY[...] or IN (...).
#}
{% macro belgium_grid_channels() -%}
  'vtm','stu-bru','la-premiere','canvas','qmusic','radio-1',
  'ln-radio','radio-2','play','vivacite','bel-rtl','vrt1'
{%- endmacro %}

{% macro belgium_segment_in_grid(k) -%}
  EXISTS (
      SELECT 1 FROM "public"."program_metadata" pm
      WHERE pm.country      = 'belgium'
        AND pm.channel_name = {{ k }}.channel_name
        AND pm.channel_program = {{ k }}.channel_program
        AND COALESCE(pm.channel_program_type,'') = COALESCE({{ k }}.channel_program_type,'')
        AND COALESCE(NULLIF(((EXTRACT(DOW FROM {{ k }}.start)::int + 1 + 6) % 7), 0), 7) = pm.weekday
        AND CAST({{ k }}.start AS date) BETWEEN CAST(pm.program_grid_start AS date)
                                          AND CAST(pm.program_grid_end   AS date)
  )
{%- endmacro %}

{#
  Macro-categories (sectors) of a keyword, one row per sector, with the labels of the Metabase dashboards.
  Usage: CROSS JOIN LATERAL {{ macro_category_values('kmc') }} AS c(categorie, actif) ... WHERE c.actif
#}
{% macro macro_category_values(kmc) -%}
  (VALUES
    ('General',                 {{ kmc }}.general),
    ('Agriculture',             {{ kmc }}.agriculture),
    ('Transport',               {{ kmc }}.transport),
    ('Bâtiments',               {{ kmc }}.batiments),
    ('Energie',                 {{ kmc }}.energie),
    ('Industrie',               {{ kmc }}.industrie),
    ('Eau',                     {{ kmc }}.eau),
    ('Ecosystème',              {{ kmc }}.ecosysteme),
    ('Economie des ressources', {{ kmc }}.economie_ressources)
  )
{%- endmacro %}
