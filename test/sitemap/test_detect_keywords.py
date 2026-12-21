import logging
from datetime import datetime, timezone

import modin.pandas as pd
import pytest
from test_utils import compare_unordered_lists_of_dicts, debug_df, get_localhost

from quotaclimat.data_processing.mediatree.detect_keywords import (
    ANY_SOLUTION_THEMES,
    get_themes_keywords_duration,
    remove_stopwords,
    filter_and_tag_by_theme,
    is_word_in_sentence_fr,
    filter_keyword_with_same_timestamp,
    get_keywords_with_timestamp_with_false_positive,
    count_keywords_duration_overlap,
    tag_wanted_duration_second_window_number,
    filter_high_risk_false_positive,
    get_cts_in_ms_for_keywords,
    build_keyword_automaton,
    format_word_regex,
    get_words_in_sentence_i18n,
    filter_indirect_words,
    count_different_window_number,
    transform_false_positive_keywords_to_positive
)
from quotaclimat.data_processing.mediatree.keyword.stop_words import STOP_WORDS
from quotaclimat.data_processing.mediatree.utils import get_keyword_time_separation_ms
from quotaclimat.data_processing.mediatree.i8n.country import BELGIUM_FLANDERS, FRANCE

localhost = get_localhost()
original_timestamp = 1706437079004
start = datetime.fromtimestamp(original_timestamp / 1000, timezone.utc)

array_of_none = [None] * 34

subtitles = [{
        "duration_ms": 34,
        "cts_in_ms": original_timestamp,
        "text": "gilets"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 6,
        "text": "solaires"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 38,
        "text": "jaunes"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 72,
        "text": "économie"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 76,
        "text": "circulaire"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 76,
        "text": "abusive"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 98,
        "text": "barrage"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 1000,
        "text": "record"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 1100,
        "text": "de"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 1200,
        "text": "température"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 1000,
        "text": "adaptation"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 1212,
        "text": "réchauffement"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 1300,
        "text": "planétaire"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 1500,
        "text": "recyclage"
    },
    {
        "duration_ms": 34,
        "cts_in_ms": original_timestamp + 1800,
        "text": "climatique"
    }
]
keywords =  [{
            'category': 'General',
            'keyword': 'réchauffement planétaire',
            'theme': 'changement_climatique_constat',
            'timestamp': 1706437080216,
            }
        ]
@pytest.mark.parametrize("plaintext,reason", [
    ("cheese pizza", "no climate keywords"),
    ("abusive", "partial word 'bus' must not match"),
    ("vingt", "partial word 'ngt' must not match"),
])
def test_no_match_get_themes_keywords_duration(plaintext, reason):
    assert get_themes_keywords_duration(plaintext, subtitles, start) == array_of_none
   
def test_two_themes_one_hrfp_get_themes_keywords_duration():
    plaintext_climat = "pizza recyclage climatique pizza"
    original_timestamp = 1706437080216
    keywords_with_timestamp = [
        {
         'keyword': 'recyclage',
         'timestamp': original_timestamp,
         'theme': 'attenuation_climatique_solutions_indirectes'  # should be transformed to direct
        },
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat'
        }
    ]
    themes = ['changement_climatique_constat', 'biodiversite_solutions', 'attenuation_climatique_solutions', 'ressources_solutions']

    (themes_output, keywords_output, 
        number_of_keywords,
        number_of_changement_climatique_constat,
        number_of_changement_climatique_causes_directes,
        number_of_changement_climatique_consequences,
        number_of_attenuation_climatique_solutions_directes,
        number_of_adaptation_climatique_solutions_directes,
        number_of_ressources,
        number_of_ressources_solutions,
        number_of_biodiversite_concepts_generaux,
        number_of_biodiversite_causes_directes,
        number_of_biodiversite_consequences,
        number_of_biodiversite_solutions_directes
        , number_of_keywords_climat,
        number_of_keywords_biodiversite,
        number_of_keywords_ressources
        , number_of_changement_climatique_constat_no_hrfp,
        number_of_changement_climatique_causes_no_hrfp,
        number_of_changement_climatique_consequences_no_hrfp,
        number_of_attenuation_climatique_solutions_no_hrfp,
        number_of_adaptation_climatique_solutions_no_hrfp,
        number_of_ressources_no_hrfp,
        number_of_ressources_solutions_no_hrfp,
        number_of_biodiversite_concepts_generaux_no_hrfp,
        number_of_biodiversite_causes_no_hrfp,
        number_of_biodiversite_consequences_no_hrfp,
        number_of_biodiversite_solutions_no_hrfp,
        number_of_any_constat,
        number_of_any_cause,
        number_of_any_consequence,
        number_of_any_solution,
        number_of_changement_climatique_solutions, country) = get_themes_keywords_duration(plaintext_climat, subtitles, start)
    
    logging.info(f"Test got keywords_output: {keywords_output}")
    assert set(themes_output) == set(themes)
    # assert compare_unordered_lists_of_dicts(keywords_output, keywords)

    assert number_of_keywords == 1
    assert number_of_keywords_climat == 1
    assert number_of_keywords_biodiversite == 1
    assert number_of_keywords_ressources == 1
    assert number_of_changement_climatique_constat == 1
    assert number_of_changement_climatique_causes_directes == 0
    assert number_of_changement_climatique_consequences == 0
    assert number_of_attenuation_climatique_solutions_directes == 1
    assert number_of_adaptation_climatique_solutions_directes == 0
    assert number_of_ressources == 0
    assert number_of_ressources_solutions == 1
    assert number_of_biodiversite_concepts_generaux == 0
    assert number_of_biodiversite_causes_directes == 0
    assert number_of_biodiversite_consequences == 0
    assert number_of_biodiversite_solutions_directes == 1
    assert number_of_changement_climatique_constat_no_hrfp == 1
    assert number_of_changement_climatique_causes_no_hrfp == 0
    assert number_of_changement_climatique_consequences_no_hrfp == 0
    assert number_of_attenuation_climatique_solutions_no_hrfp == 1
    assert number_of_adaptation_climatique_solutions_no_hrfp == 0
    assert number_of_ressources_no_hrfp == 0
    assert number_of_ressources_solutions_no_hrfp == 1
    assert number_of_biodiversite_concepts_generaux_no_hrfp == 0
    assert number_of_biodiversite_causes_no_hrfp == 0
    assert number_of_biodiversite_consequences_no_hrfp == 0
    assert number_of_biodiversite_solutions_no_hrfp == 1
    # 3 solution themes (climate, biodiversity, resources) in the same 20-second window: counted once
    assert number_of_any_solution == 1


def test_long_sentence_theme_get_themes_keywords_duration():
    conditions_ts = original_timestamp + 15000
    habitabilite_ts = original_timestamp + 6
    subtitles = [{
            "duration_ms": 34,
            "cts_in_ms": habitabilite_ts,
            "text": "habitabilité"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": habitabilite_ts + 10,
            "text": "de"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": habitabilite_ts + 11,
            "text": "la"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": habitabilite_ts + 12,
            "text": "planète"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": conditions_ts,
            "text": "conditions"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": conditions_ts + 50,
            "text": "de"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": conditions_ts + 100,
            "text": "vie"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": conditions_ts + 150,
            "text": "sur"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": conditions_ts + 200,
            "text": "terre"
            },
            {
            "duration_ms": 34,
            "cts_in_ms": original_timestamp + 32000,
            "text": "digue"
            }
    ]
    plaintext_climat = "cheese pizza habitabilité de la planète conditions de vie sur terre animal digue"
    keywords = [
        {
        'category': 'Ecosystème',
        'keyword': 'conditions de vie sur terre',
        'theme': 'changement_climatique_constat',
        'timestamp': conditions_ts,
        },
        {
        'category': 'Ecosystème',
        'keyword': 'habitabilité de la planète',
        'theme': 'changement_climatique_constat',
        'timestamp': habitabilite_ts,
        },
        {
        'category': 'General',
        'keyword': 'digue',
        'theme': 'adaptation_climatique_solutions',
        'timestamp': original_timestamp + 32000,
        },
        ]
    themes = ['adaptation_climatique_solutions','changement_climatique_constat']

    (themes_output, keywords_output, 
        number_of_keywords,
        number_of_changement_climatique_constat,
        number_of_changement_climatique_causes_directes,
        number_of_changement_climatique_consequences,
        number_of_attenuation_climatique_solutions_directes,
        number_of_adaptation_climatique_solutions_directes,
        number_of_ressources,
        number_of_ressources_solutions,
        number_of_biodiversite_concepts_generaux,
        number_of_biodiversite_causes_directes,
        number_of_biodiversite_consequences,
        number_of_biodiversite_solutions_directes
        , number_of_keywords_climat,
        number_of_keywords_biodiversite,
        number_of_keywords_ressources
        , number_of_changement_climatique_constat_no_hrfp,
        number_of_changement_climatique_causes_no_hrfp,
        number_of_changement_climatique_consequences_no_hrfp,
        number_of_attenuation_climatique_solutions_no_hrfp,
        number_of_adaptation_climatique_solutions_no_hrfp,
        number_of_ressources_no_hrfp,
        number_of_ressources_solutions_no_hrfp,
        number_of_biodiversite_concepts_generaux_no_hrfp,
        number_of_biodiversite_causes_no_hrfp,
        number_of_biodiversite_consequences_no_hrfp,
        number_of_biodiversite_solutions_no_hrfp,
        number_of_any_constat,
        number_of_any_cause,
        number_of_any_consequence,
        number_of_any_solution,
        number_of_changement_climatique_solutions, country) = get_themes_keywords_duration(plaintext_climat, subtitles, start)

    assert set(themes_output) == set(themes)
    # assert compare_unordered_lists_of_dicts(keywords_output, keywords)
    assert number_of_keywords == 2
    assert number_of_keywords_climat == 2
    assert number_of_changement_climatique_constat == 1
    assert number_of_changement_climatique_causes_directes == 0
    assert number_of_changement_climatique_consequences == 0
    assert number_of_attenuation_climatique_solutions_directes == 0
    assert number_of_adaptation_climatique_solutions_directes == 1
    assert number_of_ressources == 0
    assert number_of_ressources_solutions == 0
    assert number_of_biodiversite_concepts_generaux == 0
    assert number_of_biodiversite_causes_directes == 0
    assert number_of_biodiversite_consequences == 0
    assert number_of_biodiversite_solutions_directes == 0
    assert number_of_changement_climatique_constat_no_hrfp == 1
    assert number_of_changement_climatique_causes_no_hrfp == 0
    assert number_of_changement_climatique_consequences_no_hrfp == 0
    assert number_of_attenuation_climatique_solutions_no_hrfp == 0
    assert number_of_adaptation_climatique_solutions_no_hrfp == 0
    assert number_of_ressources_no_hrfp == 0
    assert number_of_ressources_solutions_no_hrfp == 0
    assert number_of_biodiversite_concepts_generaux_no_hrfp == 0
    assert number_of_biodiversite_causes_no_hrfp == 0
    assert number_of_biodiversite_consequences_no_hrfp == 0
    assert number_of_biodiversite_solutions_no_hrfp == 0


def test_filter_high_risk_false_positive_without_hrfp():
    result = filter_high_risk_false_positive(keywords_with_timestamp=keywords)
    assert result == keywords

    
def test_filter_high_risk_false_positive_with_hrfp():
    keywords = keywords =  [{
            'category': 'General',
            'keyword': 'réchauffement planétaire',
            'theme': 'changement_climatique_constat',
            'timestamp': 1706437080216,
            'hrfp': True
            }
        ]

    result = filter_high_risk_false_positive(keywords_with_timestamp=keywords)
    assert result == []

def test_three_get_themes_keywords_duration():
    # "dérèglement climatique" (changement_climatique_constat) is not filtered by "adaptation au dérèglement climatique":
    # "dérèglement" is not in the test subtitles, so its timestamp falls back to 0 (same window as the others)
    themes = set([
     "adaptation_climatique_solutions", 'changement_climatique_consequences', 'changement_climatique_constat'
    ])

    (themes_output, keywords_output, 
        number_of_keywords,
        number_of_changement_climatique_constat,
        number_of_changement_climatique_causes_directes,
        number_of_changement_climatique_consequences,
        number_of_attenuation_climatique_solutions_directes,
        number_of_adaptation_climatique_solutions_directes,
        number_of_ressources,
        number_of_ressources_solutions,
        number_of_biodiversite_concepts_generaux,
        number_of_biodiversite_causes_directes,
        number_of_biodiversite_consequences,
        number_of_biodiversite_solutions_directes
        ,number_of_keywords_climat,
        number_of_keywords_biodiversite,
        number_of_keywords_ressources
        ,number_of_changement_climatique_constat_no_hrfp,
        number_of_changement_climatique_causes_no_hrfp,
        number_of_changement_climatique_consequences_no_hrfp,
        number_of_attenuation_climatique_solutions_no_hrfp,
        number_of_adaptation_climatique_solutions_no_hrfp,
        number_of_ressources_no_hrfp,
        number_of_ressources_solutions_no_hrfp,
        number_of_biodiversite_concepts_generaux_no_hrfp,
        number_of_biodiversite_causes_no_hrfp,
        number_of_biodiversite_consequences_no_hrfp,
        number_of_biodiversite_solutions_no_hrfp,
        number_of_any_constat,
        number_of_any_cause,
        number_of_any_consequence,
        number_of_any_solution,
        number_of_changement_climatique_solutions, country) = get_themes_keywords_duration("record de température pizza adaptation au dérèglement climatique", subtitles, start)

    assert set(themes_output)== themes
    logging.info(f"Got keywords:  {keywords_output}")
    assert number_of_keywords == 1
    assert number_of_changement_climatique_constat == 1
    assert number_of_changement_climatique_causes_directes == 0
    assert number_of_changement_climatique_consequences == 1
    assert number_of_attenuation_climatique_solutions_directes == 0
    assert number_of_adaptation_climatique_solutions_directes == 1
    assert number_of_ressources == 0
    assert number_of_ressources_solutions == 0
    assert number_of_biodiversite_concepts_generaux == 0
    assert number_of_biodiversite_causes_directes == 0
    assert number_of_biodiversite_consequences == 0
    assert number_of_biodiversite_solutions_directes == 0
    assert number_of_changement_climatique_constat_no_hrfp == 1
    assert number_of_changement_climatique_causes_no_hrfp == 0
    assert number_of_changement_climatique_consequences_no_hrfp == 1
    assert number_of_attenuation_climatique_solutions_no_hrfp == 0
    assert number_of_adaptation_climatique_solutions_no_hrfp == 1
    assert number_of_ressources_no_hrfp == 0
    assert number_of_ressources_solutions_no_hrfp == 0
    assert number_of_biodiversite_concepts_generaux_no_hrfp == 0
    assert number_of_biodiversite_causes_no_hrfp == 0
    assert number_of_biodiversite_consequences_no_hrfp == 0
    assert number_of_biodiversite_solutions_no_hrfp == 0

def test_long_get_themes_keywords_duration():
    themes= set([
        'adaptation_climatique_solutions_indirectes',
        'biodiversite_causes_indirectes',
        'biodiversite_consequences_indirectes',
        'ressources_indirectes',
        'ressources_solutions_indirectes',
    ])


    (themes_output, keywords_output, 
        number_of_keywords,
        number_of_changement_climatique_constat,
        number_of_changement_climatique_causes_directes,
        number_of_changement_climatique_consequences,
        number_of_attenuation_climatique_solutions_directes,
        number_of_adaptation_climatique_solutions_directes,
        number_of_ressources,
        number_of_ressources_solutions,
        number_of_biodiversite_concepts_generaux,
        number_of_biodiversite_causes_directes,
        number_of_biodiversite_consequences,
        number_of_biodiversite_solutions_directes
        ,number_of_keywords_climat,
        number_of_keywords_biodiversite,
        number_of_keywords_ressources
        ,number_of_changement_climatique_constat_no_hrfp,
        number_of_changement_climatique_causes_no_hrfp,
        number_of_changement_climatique_consequences_no_hrfp,
        number_of_attenuation_climatique_solutions_no_hrfp,
        number_of_adaptation_climatique_solutions_no_hrfp,
        number_of_ressources_no_hrfp,
        number_of_ressources_solutions_no_hrfp,
        number_of_biodiversite_concepts_generaux_no_hrfp,
        number_of_biodiversite_causes_no_hrfp,
        number_of_biodiversite_consequences_no_hrfp,
        number_of_biodiversite_solutions_no_hrfp,
        number_of_any_constat,
        number_of_any_cause,
        number_of_any_consequence,
        number_of_any_solution,
        number_of_changement_climatique_solutions, country) = get_themes_keywords_duration("il rencontre aussi une crise majeure de la pénurie de l' offre laetitia jaoude des barrages sauvages", subtitles, start)
    
    assert set(themes_output) == set(themes)
    assert number_of_keywords == 0
    assert number_of_changement_climatique_constat == 0
    assert number_of_changement_climatique_causes_directes == 0
    assert number_of_changement_climatique_consequences == 0
    assert number_of_attenuation_climatique_solutions_directes == 0
    assert number_of_adaptation_climatique_solutions_directes == 0
    assert number_of_ressources == 0
    assert number_of_ressources_solutions == 0
    assert number_of_biodiversite_concepts_generaux == 0
    assert number_of_biodiversite_causes_directes == 0
    assert number_of_biodiversite_consequences == 0
    assert number_of_biodiversite_solutions_directes == 0
    assert number_of_changement_climatique_constat_no_hrfp == 0
    assert number_of_changement_climatique_causes_no_hrfp == 0
    assert number_of_changement_climatique_consequences_no_hrfp == 0
    assert number_of_attenuation_climatique_solutions_no_hrfp == 0
    assert number_of_adaptation_climatique_solutions_no_hrfp == 0
    assert number_of_ressources_no_hrfp == 0
    assert number_of_ressources_solutions_no_hrfp == 0
    assert number_of_biodiversite_concepts_generaux_no_hrfp == 0
    assert number_of_biodiversite_causes_no_hrfp == 0
    assert number_of_biodiversite_consequences_no_hrfp == 0
    assert number_of_biodiversite_solutions_no_hrfp == 0


def test_stop_word_get_themes_keywords_duration():
    plaintext = "haute isolation thermique fabriqué en france pizza"
    assert get_themes_keywords_duration(plaintext, subtitles, start, stop_words=STOP_WORDS) == array_of_none
   
def test_train_stop_word_get_themes_keywords_duration():
    plaintext = "en train de fabrique en france pizza"
    assert get_themes_keywords_duration(plaintext, subtitles, start, stop_words=STOP_WORDS) == array_of_none
   

def test_get_cts_in_ms_for_keywords():
    srt = [{
          "duration_ms": 34,
          "cts_in_ms": original_timestamp + 79004,
          "text": "gilets"
        },
        {
          "duration_ms": 34,
          "cts_in_ms": original_timestamp + 80036,
          "text": "panneaux"
        },
        {
          "duration_ms": 34,
          "cts_in_ms": original_timestamp + 80006,
          "text": "Solaires"
        },
        {
          "duration_ms": 34,
          "cts_in_ms": original_timestamp + 79038,
          "text": "jaunes"
        },
        {
          "duration_ms": 34,
          "cts_in_ms": original_timestamp + 79072,
          "text": "économie"
        },
        {
          "duration_ms": 34,
          "cts_in_ms": original_timestamp + 79076,
          "text": "circulaire"
        }
    ]

    my_category = 'my_category'
    keywords = [
        {'keyword':'économie circulaire', 'category':my_category},
        {'keyword':'panneaux solaires', 'category':my_category},
    ]
    theme = "changement_climatique_constat"
    expected = [
        {
            "keyword":'économie circulaire',
            "timestamp" : original_timestamp + 79072,
            "theme": theme,
            "category":my_category
        },
        {
            "keyword":'panneaux solaires',
            "timestamp" : original_timestamp + 80036,
            "theme": theme,
            "category":my_category
        },
    ]
    assert get_cts_in_ms_for_keywords(srt, keywords, theme) == expected

def test_complex_hyphen_get_cts_in_ms_for_keywords():
    srt = [
        {
          "duration_ms": 34,
          "cts_in_ms": original_timestamp + 80006,
          "text": "vagues-submersion"
        }
    ]

    my_category = "test category"
    keywords = [{'keyword': 'submersion', 'category': my_category}]
    theme = "changement_climatique_consequences"
    expected = [
        {
            "keyword":'submersion',
            "timestamp" : original_timestamp + 80006,
            "theme": theme,
            "category": my_category
        }
    ]
    assert get_cts_in_ms_for_keywords(srt, keywords, theme) == expected


def _words_to_srt(text):
    return [{"duration_ms": 34, "cts_in_ms": 1000 * i, "text": w} for i, w in enumerate(text.split())]


def _i18n_cts(text, keyword):
    theme = "changement_climatique_consequences"
    result = get_cts_in_ms_for_keywords(_words_to_srt(text), [{"keyword": keyword, "category": "c"}], theme, BELGIUM_FLANDERS)
    return result[0]["timestamp"]


def test_i18n_cts_exact_and_punctuation():
    assert _i18n_cts("dit is een tekst over klimaat, en meer", "klimaat") == 5000


def test_i18n_cts_multi_word_keyword_uses_first_word():
    assert _i18n_cts("de circulaire economie is belangrijk", "circulaire economie") == 1000


def test_i18n_cts_lemma_match():
    assert _i18n_cts("de overstromingen worden erger", "overstroming") == 1000


def test_i18n_cts_apostrophe_keyword():
    assert _i18n_cts("c'est l' eau qui monte", "l'eau") == 1000


def test_i18n_cts_hyphenated_and_inside_hyphen():
    assert _i18n_cts("een zeer anti-klimaat idee", "anti-klimaat") == 2000
    assert _i18n_cts("een zeer anti-klimaat idee", "klimaat") == 2000


def test_i18n_cts_compound_word():
    assert _i18n_cts("het klimaatakkoord is gesloten", "klimaatakkoord") == 1000


def test_i18n_cts_not_found_defaults_to_zero():
    assert _i18n_cts("niets over dit onderwerp", "klimaat") == 0


def test_i18n_cts_keyword_beyond_subtitle_count_does_not_raise():
    # the old index-based lookup raised IndexError when the text had more tokens than subtitles
    assert _i18n_cts("klimaat", "klimaat") == 0


def test_none_theme_filter_and_tag_by_theme():
    df1 = pd.DataFrame([{
        "start": start,
        "plaintext": "cheese pizza",
        "channel_name": "m6",
        "channel_radio": False,
        "srt": []
        }])

    # List of words to filter on
    df = filter_and_tag_by_theme(df1)

    assert len(df) == 0

def test_lower_case_filter_and_tag_by_theme():
    srt = [{
                "duration_ms": 34,
                "cts_in_ms": original_timestamp,
                "text": "méthane"
                }
    ]
    df1 = pd.DataFrame([{
            "start": start,
            "plaintext": "méthane BOVIN Anthropocène",
            "channel_name": "m6",
            "channel_radio": False,
            "srt": srt,
    }])

    expected_result = pd.DataFrame([{
        "start": start,
        "plaintext":  "méthane BOVIN Anthropocène",
        "channel_name": "m6",
        "channel_radio": False,
        "srt": srt,
        "theme": [
            "changement_climatique_causes", "changement_climatique_constat", "ressource"
        ],
        "keywords_with_timestamp": [
            {
                "keyword" :"méthane",
                "timestamp": original_timestamp,
                "theme": "changement_climatique_causes",
                'category': 'General'
        }],
        "number_of_keywords": 1,
        "number_of_changement_climatique_constat": 1,
        "number_of_changement_climatique_causes_directes": 1,
        "number_of_changement_climatique_consequences": 0,
        "number_of_attenuation_climatique_solutions_directes": 0,
        "number_of_adaptation_climatique_solutions_directes": 0,
        "number_of_ressources": 1,
        "number_of_ressources_solutions": 0,
        "number_of_biodiversite_concepts_generaux": 0,
        "number_of_biodiversite_causes_directes": 0,
        "number_of_biodiversite_consequences": 0,
        "number_of_biodiversite_solutions_directes" :0
        ,'number_of_keywords_climat':1,
        'number_of_keywords_biodiversite':0,
        'number_of_keywords_ressources':1
        ,"number_of_changement_climatique_constat_no_hrfp": 1
        ,"number_of_changement_climatique_causes_no_hrfp": 1
        ,"number_of_changement_climatique_consequences_no_hrfp": 0
        ,"number_of_attenuation_climatique_solutions_no_hrfp": 0
        ,"number_of_adaptation_climatique_solutions_no_hrfp": 0
        ,"number_of_ressources_no_hrfp": 1
        ,"number_of_ressources_solutions_no_hrfp": 0
        ,"number_of_biodiversite_concepts_generaux_no_hrfp": 0
        ,"number_of_biodiversite_causes_no_hrfp": 0
        ,"number_of_biodiversite_consequences_no_hrfp": 0
        ,"number_of_biodiversite_solutions_no_hrfp":0
        ,"number_of_any_constat": 1
        ,"number_of_any_cause": 1
        ,"number_of_any_consequence": 0
        ,"number_of_any_solution": 0
        ,"number_of_changement_climatique_solutions": 0
        ,"country": "france"
    }])

    # List of words to filter on
    df = filter_and_tag_by_theme(df1)
    debug_df(df)
    df.drop(columns=['theme'], inplace=True)
    expected_result.drop(columns=['theme'], inplace=True)
    expected_result.drop(columns=['keywords_with_timestamp'], inplace=True)
    df.drop(columns=['keywords_with_timestamp'], inplace=True)
    pd.testing.assert_frame_equal(df._to_pandas().reset_index(drop=True), expected_result._to_pandas().reset_index(drop=True))

def test_singular_plural_case_filter_and_tag_by_theme():
    srt = [{
                "duration_ms": 34,
                "cts_in_ms": original_timestamp,
                "text": "méthane"
                }
    ]
    df1 = pd.DataFrame([{
            "start": start,
            "plaintext": "méthane BOVIN Anthropocène",
            "channel_name": "m6",
            "channel_radio": False,
            "srt": srt,
    }])

    expected_result = pd.DataFrame([{
        "start": start,
        "plaintext":  "méthane BOVIN Anthropocène",
        "channel_name": "m6",
        "channel_radio": False,
        "srt": srt,
        "theme": ['ressources', 'changement_climatique_causes', 'changement_climatique_constat'],
        "keywords_with_timestamp": [
            {
                "keyword" :"méthane",
                "timestamp": original_timestamp,
                "theme": "changement_climatique_causes",
                'category': 'General'
        }],
        "number_of_keywords": 1,
        "number_of_changement_climatique_constat": 1,
        "number_of_changement_climatique_causes_directes": 1,
        "number_of_changement_climatique_consequences": 0,
        "number_of_attenuation_climatique_solutions_directes": 0,
        "number_of_adaptation_climatique_solutions_directes": 0,
        "number_of_ressources": 1,
        "number_of_ressources_solutions": 0,
        "number_of_biodiversite_concepts_generaux": 0,
        "number_of_biodiversite_causes_directes": 0,
        "number_of_biodiversite_consequences": 0,
        "number_of_biodiversite_solutions_directes" :0
        ,'number_of_keywords_climat':1,
        'number_of_keywords_biodiversite':0,
        'number_of_keywords_ressources':1
        ,"number_of_changement_climatique_constat_no_hrfp": 1
        ,"number_of_changement_climatique_causes_no_hrfp": 1
        ,"number_of_changement_climatique_consequences_no_hrfp": 0
        ,"number_of_attenuation_climatique_solutions_no_hrfp": 0
        ,"number_of_adaptation_climatique_solutions_no_hrfp": 0
        ,"number_of_ressources_no_hrfp": 1
        ,"number_of_ressources_solutions_no_hrfp": 0
        ,"number_of_biodiversite_concepts_generaux_no_hrfp": 0
        ,"number_of_biodiversite_causes_no_hrfp": 0
        ,"number_of_biodiversite_consequences_no_hrfp": 0
        ,"number_of_biodiversite_solutions_no_hrfp":0
        ,"number_of_any_constat": 1
        ,"number_of_any_cause": 1
        ,"number_of_any_consequence": 0
        ,"number_of_any_solution": 0
        ,"number_of_changement_climatique_solutions": 0
        ,"country": "france"
    }])

    # List of words to filter on
    df = filter_and_tag_by_theme(df1)
    debug_df(df)
    # depend on dictionary evolution, hard to maintain
    df.drop(columns=['theme'], inplace=True)
    expected_result.drop(columns=['theme'], inplace=True)
    df.drop(columns=['keywords_with_timestamp'], inplace=True)
    expected_result.drop(columns=['keywords_with_timestamp'], inplace=True)


    pd.testing.assert_frame_equal(df._to_pandas().reset_index(drop=True), expected_result._to_pandas().reset_index(drop=True))

def test_complexe_filter_and_tag_by_theme():
    original_timestamp_first_keyword = original_timestamp + 6
    srt = [{
            "duration_ms": 34,
            "cts_in_ms": original_timestamp,
            "text": "cheese"
            },{
            "duration_ms": 34,
            "cts_in_ms":original_timestamp + 5,
            "text": "pizza"
            },{
            "duration_ms": 34,
            "cts_in_ms": original_timestamp_first_keyword,
            "text": "dépolluer"
            },{
            "duration_ms": 34,
            "cts_in_ms": original_timestamp + get_keyword_time_separation_ms(15),
            "text": "conditions"
            },{
            "duration_ms": 34,
            "cts_in_ms":original_timestamp + 11,
            "text": "de"
            },{
            "duration_ms": 34,
            "cts_in_ms":original_timestamp + 11,
            "text": "vie"
            },{
            "duration_ms": 34,
            "cts_in_ms":original_timestamp + 11,
            "text": "sur"
            },{
            "duration_ms": 34,
            "cts_in_ms": original_timestamp_first_keyword + get_keyword_time_separation_ms(15),
            "text": "terre"
            },{
            "duration_ms": 34,
            "cts_in_ms": original_timestamp + 12,
            "text": "animal"
            },
    ]
   
    plaintext= "cheese pizza dépolluer conditions de vie sur terre animal"
    df1 = pd.DataFrame([{
        "start": start,
        "plaintext": plaintext,
        "channel_name": "m6",
        "channel_radio": False,
        "srt": srt,
    }])
    
    expected_result = pd.DataFrame([{
        "start": start,
        "plaintext": plaintext,
        "channel_name": "m6",
        "channel_radio": False,
        "srt": srt,
        "theme": [
            "attenuation_climatique_solutions",
            'biodiversite_solutions',
            "changement_climatique_constat"
        ],
        "keywords_with_timestamp": [
            {
                'category': 'Ecosystème',
                'keyword': 'conditions de vie sur terre',
                'theme': 'changement_climatique_constat',
                'timestamp': 1706437094004,
            },
            {
                'category': 'General',
                "keyword" : 'dépolluer',
                "timestamp": original_timestamp_first_keyword, # count for one
                "theme":"changement_climatique_constat",
            }
        ],
        "number_of_keywords": 1,
        "number_of_changement_climatique_constat": 1,
        "number_of_changement_climatique_causes_directes": 0,
        "number_of_changement_climatique_consequences": 0,
        "number_of_attenuation_climatique_solutions_directes": 1,
        "number_of_adaptation_climatique_solutions_directes": 0,
        "number_of_ressources": 0,
        "number_of_ressources_solutions": 0,
        "number_of_biodiversite_concepts_generaux": 0,
        "number_of_biodiversite_causes_directes": 0,
        "number_of_biodiversite_consequences": 0,
        "number_of_biodiversite_solutions_directes" :1
        ,'number_of_keywords_climat':1,
        'number_of_keywords_biodiversite':0,
        'number_of_keywords_ressources':0
        ,"number_of_changement_climatique_constat_no_hrfp": 0
        ,"number_of_changement_climatique_causes_no_hrfp": 0
        ,"number_of_changement_climatique_consequences_no_hrfp": 0
        ,"number_of_attenuation_climatique_solutions_no_hrfp": 0
        ,"number_of_adaptation_climatique_solutions_no_hrfp": 0
        ,"number_of_ressources_no_hrfp": 0
        ,"number_of_ressources_solutions_no_hrfp": 0
        ,"number_of_biodiversite_concepts_generaux_no_hrfp": 0
        ,"number_of_biodiversite_causes_no_hrfp": 0
        ,"number_of_biodiversite_consequences_no_hrfp": 0
        ,"number_of_biodiversite_solutions_no_hrfp":0
        ,"number_of_any_constat": 1
        ,"number_of_any_cause": 0
        ,"number_of_any_consequence": 0
        ,"number_of_any_solution": 1
        ,"number_of_changement_climatique_solutions": 1
        ,"country": "france"
    }])

    # List of words to filter on
    df = filter_and_tag_by_theme(df1)
    assert df["channel_name"].head(1)[0] == expected_result["channel_name"].head(1)[0]
    assert set(df["theme"].head(1)[0]) == set(expected_result["theme"].head(1)[0])
    # too hard to maintain
    #assert compare_unordered_lists_of_dicts(df["keywords_with_timestamp"].head(1)[0], expected_result["keywords_with_timestamp"].head(1)[0])
    assert df["number_of_keywords"].head(1)[0] == expected_result["number_of_keywords"].head(1)[0]
    assert df["number_of_changement_climatique_constat"].head(1)[0] == expected_result["number_of_changement_climatique_constat"].head(1)[0]
    assert df["number_of_changement_climatique_causes_directes"].head(1)[0] == expected_result["number_of_changement_climatique_causes_directes"].head(1)[0]
    assert df["number_of_changement_climatique_consequences"].head(1)[0] == expected_result["number_of_changement_climatique_consequences"].head(1)[0]
    assert df["number_of_attenuation_climatique_solutions_directes"].head(1)[0] == expected_result["number_of_attenuation_climatique_solutions_directes"].head(1)[0]
    assert df["number_of_adaptation_climatique_solutions_directes"].head(1)[0] == expected_result["number_of_adaptation_climatique_solutions_directes"].head(1)[0]
    assert df["number_of_ressources"].head(1)[0] == expected_result["number_of_ressources"].head(1)[0]
    assert df["number_of_ressources_solutions"].head(1)[0] == expected_result["number_of_ressources_solutions"].head(1)[0]
    assert df["number_of_biodiversite_concepts_generaux"].head(1)[0] == expected_result["number_of_biodiversite_concepts_generaux"].head(1)[0]
    assert df["number_of_biodiversite_causes_directes"].head(1)[0] == expected_result["number_of_biodiversite_causes_directes"].head(1)[0]
    assert df["number_of_biodiversite_consequences"].head(1)[0] == expected_result["number_of_biodiversite_consequences"].head(1)[0]
    assert df["number_of_biodiversite_solutions_directes"].head(1)[0] == expected_result["number_of_biodiversite_solutions_directes"].head(1)[0]


def test_is_word_in_sentence_fr():
    assert is_word_in_sentence_fr("bus", "abusive") == False
    assert is_word_in_sentence_fr("bus", "le bus est à l'heure") == True
    assert is_word_in_sentence_fr("bus électrique", "le bus est à l'heure") == False
    assert is_word_in_sentence_fr("bus électrique", "le bus électrique est à l'heure") == True
    assert is_word_in_sentence_fr("bus électrique", "bus électrique est à l'heure") == True
    assert is_word_in_sentence_fr("bus électrique", "le village se déplace en bus électrique") == True

    assert is_word_in_sentence_fr("bus électriques", "les bus électriques sont à l'heure") == True
    
    assert is_word_in_sentence_fr("Voitures électriques", "le village se déplace en voitures électriques") == True
    assert is_word_in_sentence_fr("Voitures électriques", "le village se déplace en voiture électrique") == True
    assert is_word_in_sentence_fr("$-BreakingReg!-\\fezz$'", "le bus électrique est à l'heure") == False

    assert is_word_in_sentence_fr("terre", "la région de terre-neuve se déplace") == False
    assert is_word_in_sentence_fr("submersion", 'vagues-submersion') == True


def test_get_words_in_sentence_i18n():
    keywords_dict = [
        {"keyword": "bus électrique"},
        {"keyword": "Voitures électriques"},
        {"keyword": "terre"}
    ]
    keywords = [keyword_dict["keyword"].lower() for keyword_dict in keywords_dict]
    automaton = build_keyword_automaton(keywords)
    assert not get_words_in_sentence_i18n(automaton, "le bus est à l'heure", FRANCE)
    assert get_words_in_sentence_i18n(automaton, "le bus électrique est à l'heure", FRANCE)
    
    assert not get_words_in_sentence_i18n(automaton, "le village se déplace en voiture", FRANCE)
    assert get_words_in_sentence_i18n(automaton, "le village se déplace en voiture électrique", FRANCE)


def test_format_word_regex():
    assert format_word_regex("voitures") == "voitures?"
    assert format_word_regex("voiture") == "voitures?"
    assert format_word_regex("coraux") == "coraux?"
    assert format_word_regex("d'eau") == "d' ?eaus?"
    assert format_word_regex("réseaux") == "réseaux?"

def test_overlap_count_keywords_duration_overlap():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp + 1,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + 2,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'planète',
                "timestamp": original_timestamp + 3,
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + 4,
                "theme":"ressources",
            }
    ]
    
    assert count_keywords_duration_overlap(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 1
  
def test_20_seconds_no_overlap_count_keywords_duration_overlap():
    duration = 20
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp, 
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + 1 * get_keyword_time_separation_ms(duration),
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'planète',
                "timestamp": original_timestamp + 2 * get_keyword_time_separation_ms(duration),
                "theme":"ressources", # resources does count now
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + 3 * get_keyword_time_separation_ms(duration),
                "theme":"ressources", # resources does count now
            },
            {
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp + 4 * get_keyword_time_separation_ms(duration), 
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + 5 * get_keyword_time_separation_ms(duration),
                "theme":"changement_climatique_constat",
            },
    ]
    
    assert count_keywords_duration_overlap(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration),start) == 6

def test_with_a_mix_of_overlap_count_keywords_duration_overlap():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp, # count for one
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) / 2,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'planète',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15), # count for one
                "theme":"ressources", # resources does count now
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) + 2000,
                "theme":"ressources",  # resources does count now
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) + 10000,
                "theme":"ressources",  # resources does count now
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 2, 
                "theme":"ressources", # resources does not count because of 'conditions de vie sur terre'
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 2,
                "theme":"changement_climatique_constat",
            },
    ]
    
    assert count_keywords_duration_overlap(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15),start) == 3

def test_with_15second_window_count_keywords_duration_overlap():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp, # count for one
                "theme":"changement_climatique_constat",
            }, # window 0
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) / 2,
                "theme":"changement_climatique_constat",
            }, # window 0 # does not count as 2nd in the window
            {
                "keyword" : 'planète',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15), # count for one
                "theme":"ressources", # does count now ressources
            }, # window 1
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) + 2000,
                "theme":"ressources", # does count now ressources
            }, # window 1 # does not count as 2nd in the window
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) + 10000,
                "theme":"ressources", # does count now ressources
            }, # window 1 # does not count as 2nd in the window
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 2 + 10000,  # count for one
                "theme":"ressources", # does count now ressources
            },  # window 2
            { 
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 3,  # count for one
                "theme":"ressources", # does count now ressources
            } # window 3
    ]
    
    assert count_keywords_duration_overlap(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15),start) == 4

def test_only_one_count_keywords_duration_overlap():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp, # count for one
                "theme":"changement_climatique_constat",
            }
    ]
    
    assert count_keywords_duration_overlap(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 1

def test_only_one_count_keywords_duration_overlap_no_hrfp():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp, # count for one
                "theme":"changement_climatique_constat",
            }
    ]
    
    assert count_keywords_duration_overlap(\
        tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15),\
             start, count_high_risk_false_positive=False) == 1

def test_only_one_hrfp_count_keywords_duration_overlap_no_hrfp():
    keywords_with_timestamp = [{
                "keyword" : 'abeille',
                "timestamp": original_timestamp,
                "theme":"biodiversite_concepts_generaux_indirectes", # transform to direct via solutions biodiv
            },
            {
                "keyword" : 'agriculture bio',
                "timestamp": original_timestamp + 1000,
                "theme":"biodiversite_solutions",
            }
    ]

    tag = tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15)
    tag = get_keywords_with_timestamp_with_false_positive(tag, start, duration_seconds=15)

    expected = [{'keyword': 'abeille', 'timestamp': 1706437079004, 'theme': 'biodiversite_concepts_generaux', 'window_number': 0, 'hrfp': True}, 
                {'keyword': 'agriculture bio', 'timestamp': 1706437080004, 'theme': 'biodiversite_solutions', 'window_number': 0}
    ]
    assert expected == tag
    assert count_keywords_duration_overlap(tag, start, count_high_risk_false_positive=False) == 1
    
def test_indirect_count_keywords_duration_overlap():
    keywords_with_timestamp = [{
                "keyword" : 'digue',
                "timestamp": original_timestamp,
                "theme":"adaptation_climatique_solutions_indirectes",
            }
    ]
    
    assert count_keywords_duration_overlap(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 1

def test_resources_count_keywords_duration_overlap():
    keywords_with_timestamp = [{
                "keyword" : 'lithium',
                "timestamp": original_timestamp,
                "theme":"ressources", # should count now
            }
    ]
    
    assert count_keywords_duration_overlap(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15),start) == 1

def test_any_solution_two_keywords_same_window_count_keywords_duration_overlap():
    keywords_with_timestamp = [{
                "keyword" : 'recyclage',
                "timestamp": original_timestamp, # count for one
                "theme":"attenuation_climatique_solutions",
            }, # window 0
            {
                "keyword" : 'agriculture bio',
                "timestamp": original_timestamp + 1000,
                "theme":"biodiversite_solutions",
            } # window 0 # does not count as 2nd in the window
    ]

    assert count_keywords_duration_overlap(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 20), start, theme=ANY_SOLUTION_THEMES) == 1

def test_filter_indirect_words():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp + 1,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + 2,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'planète',
                "timestamp": original_timestamp + 3,
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + 4,
                "theme":"ressources",
            },
            {
                "keyword" : 'malbouffe', # should be removed
                "timestamp": original_timestamp + 4,
                "theme":"changement_climatique_causes_indirectes",
            }
    ]

    expected = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp + 1,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + 2,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'planète',
                "timestamp": original_timestamp + 3,
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + 4,
                "theme":"ressources",
            }
    ]
    output = filter_indirect_words(keywords_with_timestamp)
    assert output == expected

def test_keyword_inside_keyword_filter_keyword_with_same_timestamp():
    keywords_with_timestamp = [{
                "keyword" : 'pénurie',
                "timestamp": original_timestamp, 
                "theme":"changement_climatique_consequences",
            },
            {
                "keyword" : 'pénurie de neige',
                "timestamp": original_timestamp, # same timestamp, so we take longest keyword
                "theme":"changement_climatique_consequences",
            }
    ]

    expected = [{
                "keyword" : 'pénurie de neige',
                "timestamp": original_timestamp, 
                "theme":"changement_climatique_consequences",
            }
    ]
    
    assert compare_unordered_lists_of_dicts(filter_keyword_with_same_timestamp(keywords_with_timestamp), expected)

def test_keyword_different_theme_keyword_filter_keyword_with_same_timestamp():
    keywords_with_timestamp = [
        {'keyword': 'climatique', 'timestamp': 1693757470012, 'theme': 'changement_climatique_constat'},
        {'keyword': 'sécheresse', 'timestamp': 1693757450073, 'theme': 'changement_climatique_consequences'},
        {'keyword': 'sécheresse', 'timestamp': 1693757450073, 'theme': 'ressources'}
    ]
        
    assert compare_unordered_lists_of_dicts(filter_keyword_with_same_timestamp(keywords_with_timestamp), keywords_with_timestamp)

def test_keyword_2words_inside_keyword_filter_keyword_with_same_timestamp():
    keywords_with_timestamp = [{
                "keyword" : 'agriculture',
                "timestamp": original_timestamp,
                "theme":"changement_climatique_causes_indirectes",
            },
            {
                "keyword" : 'agriculture industrielle',
                "timestamp": original_timestamp, # same timestamp, so we take longest keyword
                "theme":"biodiversite_causes", # different theme, keep this one
            }
    ]

    expected = [{
                "keyword" : 'agriculture industrielle',
                "timestamp": original_timestamp, # same timestamp, so we take longest keyword
                "theme":"biodiversite_causes", # different theme, keep this one
            }
    ]

    assert compare_unordered_lists_of_dicts(filter_keyword_with_same_timestamp(keywords_with_timestamp), expected)

# we should keep the longest keyword, even it's come before the first one
def test_keyword_second_word_a_bit_later_inside_keyword_filter_keyword_with_same_timestamp():
    later_timestamp = original_timestamp + 960 # from real data
    keywords_with_timestamp = [{
                "keyword" : 'carbone',
                "timestamp": later_timestamp,
                "theme":"changement_climatique_causes",
            },
            {
                "keyword" : 'béton bas carbone',
                "timestamp": original_timestamp, # same timestamp, so we take longest keyword
                "theme":"attenuation_climatique_solutions", # different theme, keep this one
            }
    ]

    expected = [{
                "keyword" : 'béton bas carbone',
                "timestamp": original_timestamp, # same timestamp, so we take longest keyword
                "theme":"attenuation_climatique_solutions", # different theme, keep this one
            }
    ]

    assert filter_keyword_with_same_timestamp(keywords_with_timestamp) == expected

# we should keep the longest keyword, even it's come before the first one
def test_keyword_second_word_to_keep_inside_keyword_filter_keyword_with_same_timestamp():
    keywords_with_timestamp = [{
                    "theme": "changement_climatique_consequences",
                    "timestamp": 1707627703040,
                    "keyword": "pénurie"
            },
            {
                "theme":"attenuation_climatique_solutions", # different theme, keep this one
                "timestamp": 1707627708051,
                "keyword": "barrages"
            },
    ]

    expected = [
        {
                "keyword": "pénurie",
                "timestamp": 1707627703040,
                "theme": "changement_climatique_consequences",
        },
        {
            "keyword" : 'barrages',
            "timestamp": 1707627708051, # same timestamp, so we take longest keyword
            "theme":"attenuation_climatique_solutions", # different theme, keep this one
        }
    ]

    assert filter_keyword_with_same_timestamp(keywords_with_timestamp) == expected

def test_filter_keyword_with_same_timestamp():
    keywords_with_timestamp = [{ #nothing to filter
                "keyword" : "période la plus chaude",
                "timestamp": original_timestamp, 
                "theme":"changement_climatique_consequences",
            },
            {
                "keyword" : "élévation du niveau de la mer",
                "timestamp": original_timestamp + 1200, # margin superior to 1000ms
                "theme":"changement_climatique_consequences",
            }
    ]
    
    assert filter_keyword_with_same_timestamp(keywords_with_timestamp) == keywords_with_timestamp

def test_get_keyword_by_twenty_second_window():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp, # count for one
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) / 2,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'planète',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15), # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) + 2000,
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) + 10000,
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 2 + 10000,  # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 3,  # count for one
                "theme":"ressources",
            }
    ]
    
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 4

def test_full_house_get_keyword_by_fifteen_second_window():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp, # count for one
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) / 2,
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'planète',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15), # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) + 2000,
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) + 10000,
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 2 + 10000,  # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 3,  # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 4,  # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 5,  # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 6,  # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 7,  # count for one
                "theme":"ressources",
            },
            {
                "keyword" : 'terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 8 - 100,  # count for one
                "theme":"ressources",
            }
    ]
    
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 8


def test_simple_get_keyword_by_fifteen_second_window():
    keywords_with_timestamp = [{
                "keyword" : 'habitabilité de la planète',
                "timestamp": original_timestamp, # count for one
                "theme":"changement_climatique_constat",
            },
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) / 2,
                "theme":"changement_climatique_constat",
            }
    ]
    
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 1

def test_edge_out_of_bound_get_keyword_by_fifteen_second_window():
    keywords_with_timestamp = [
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 8 + 10, # edge case - still counting for one
                "theme":"changement_climatique_constat",
            }
    ]
    
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 1



def test_get_keyword_by_twenty_second_window_early_keyword():
    start =  datetime.fromtimestamp(1747073880)
    keywords_with_timestamp = [{"keyword":"jardin","timestamp":1747073977089,"theme":"adaptation_climatique_solutions_indirectes","category":"Ecosystème"},{"keyword":"prairie","timestamp":1747073949000,"theme":"attenuation_climatique_solutions_indirectes","category":"Ecosystème"},{"keyword":"agriculture conventionnelle","timestamp":1747073904043,"theme":"biodiversite_causes","category":"General"},{"keyword":"pesticide","timestamp":1747073968032,"theme":"biodiversite_causes","category":"Pollution"},{"keyword":"intrants","timestamp":1747073907033,"theme":"biodiversite_causes","category":"Pollution","hrfp":True},{"keyword":"biodiversité","timestamp":1747073891072,"theme":"biodiversite_concepts_generaux","category":""},{"keyword":"espèce locale","timestamp":1747073980053,"theme":"biodiversite_concepts_generaux","category":""},{"keyword":"milieux naturels","timestamp":1747073915006,"theme":"biodiversite_concepts_generaux","category":""},{"keyword":"ver de terre","timestamp":1747073885068,"theme":"biodiversite_concepts_generaux","category":""},{"keyword":"bactérie","timestamp":1747073879080,"theme":"biodiversite_concepts_generaux","category":"","hrfp":True},{"keyword":"habitat","timestamp":1747073925029,"theme":"biodiversite_concepts_generaux","category":"","hrfp":True},{"keyword":"insecte","timestamp":1747073882060,"theme":"biodiversite_concepts_generaux","category":"","hrfp":True},{"keyword":"pelouse","timestamp":1747073944000,"theme":"biodiversite_concepts_generaux","category":"","hrfp":True},{"keyword":"jardin","timestamp":1747073977089,"theme":"biodiversite_solutions","category":"Ecosystème","hrfp":True},{"keyword":"prairie","timestamp":1747073949000,"theme":"biodiversite_solutions","category":"Ecosystème","hrfp":True},{"keyword":"agriculture conventionnelle","timestamp":1747073904043,"theme":"changement_climatique_causes","category":"Agriculture"},{"keyword":"climat","timestamp":1747073920033,"theme":"changement_climatique_constat","category":"","hrfp":True},{"keyword":"agriculture conventionnelle","timestamp":1747073904043,"theme":"ressources","category":"Air"},{"keyword":"agriculture conventionnelle","timestamp":1747073904043,"theme":"ressources","category":"Eau"},{"keyword":"agriculture conventionnelle","timestamp":1747073904043,"theme":"ressources","category":"Sols"},{"keyword":"pesticide","timestamp":1747073968032,"theme":"ressources","category":"Air"},{"keyword":"pesticide","timestamp":1747073968032,"theme":"ressources","category":"Eau"},{"keyword":"pesticide","timestamp":1747073968032,"theme":"ressources","category":"Sols"},{"keyword":"intrants","timestamp":1747073907033,"theme":"ressources","category":"Eau","hrfp":True},{"keyword":"intrants","timestamp":1747073907033,"theme":"ressources","category":"Sols","hrfp":True},{"keyword":"bio","timestamp":1747073958040,"theme":"ressources_solutions","category":"Concepts généraux","hrfp":True},{"keyword":"bio","timestamp":1747073958040,"theme":"ressources_solutions","category":"Concepts généraux","hrfp":True}]
    
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 20), start) == 6


def test_get_keyword_by_twenty_second_window_late_keywird():
    start =  datetime.fromtimestamp(1744209960)
    keywords_with_timestamp = [{"keyword":"barrage","timestamp":1744210038033,"theme":"adaptation_climatique_solutions","category":"Eau","hrfp":True},{"keyword":"parc","timestamp":1744209987074,"theme":"adaptation_climatique_solutions","category":"Ecosystème","hrfp":True},{"keyword":"verdure","timestamp":1744210064094,"theme":"adaptation_climatique_solutions_indirectes","category":""},{"keyword":"éolienne","timestamp":1744209959072,"theme":"attenuation_climatique_solutions","category":"Energie"},{"keyword":"parc","timestamp":1744209987074,"theme":"attenuation_climatique_solutions","category":"Ecosystème","hrfp":True},{"keyword":"responsable","timestamp":1744209960006,"theme":"attenuation_climatique_solutions","category":"General","hrfp":True},{"keyword":"restriction","timestamp":1744210026030,"theme":"attenuation_climatique_solutions","category":"General","hrfp":True},{"keyword":"verdure","timestamp":1744210064094,"theme":"attenuation_climatique_solutions_indirectes","category":""},{"keyword":"barrage","timestamp":1744210038033,"theme":"biodiversite_causes_indirectes","category":"Destruction des habitats"},{"keyword":"sécheresse","timestamp":1744210015073,"theme":"biodiversite_causes_indirectes","category":"General"},{"keyword":"eau","timestamp":1744210009061,"theme":"biodiversite_concepts_generaux_indirectes","category":""},{"keyword":"montagne","timestamp":1744210003049,"theme":"biodiversite_concepts_generaux_indirectes","category":""},{"keyword":"rivière","timestamp":1744210035083,"theme":"biodiversite_concepts_generaux_indirectes","category":""},{"keyword":"terre","timestamp":1744210061056,"theme":"biodiversite_concepts_generaux_indirectes","category":""},{"keyword":"restriction","timestamp":1744210026030,"theme":"biodiversite_consequences_indirectes","category":""},{"keyword":"espèce protégée","timestamp":1744209964014,"theme":"biodiversite_solutions","category":"Ecosystème"},{"keyword":"parc","timestamp":1744209987074,"theme":"biodiversite_solutions","category":"Ecosystème","hrfp":True},{"keyword":"responsable","timestamp":1744209960006,"theme":"biodiversite_solutions","category":"General","hrfp":True},{"keyword":"restriction","timestamp":1744210026030,"theme":"biodiversite_solutions_indirectes","category":"General"},{"keyword":"verdure","timestamp":1744210064094,"theme":"biodiversite_solutions_indirectes","category":""},{"keyword":"sécheresse","timestamp":1744210015073,"theme":"changement_climatique_consequences","category":""},{"keyword":"restriction","timestamp":1744210026030,"theme":"changement_climatique_consequences","category":"General","hrfp":True},{"keyword":"eau","timestamp":1744210009061,"theme":"changement_climatique_constat","category":"","hrfp":True},{"keyword":"terre","timestamp":1744210061056,"theme":"changement_climatique_constat_indirectes","category":""},{"keyword":"réserve d'eau","timestamp":1744210043008,"theme":"ressources","category":"Eau"},{"keyword":"sécheresse","timestamp":1744210015073,"theme":"ressources","category":"Eau"},{"keyword":"barrage","timestamp":1744210038033,"theme":"ressources","category":"Energie","hrfp":True},{"keyword":"restriction","timestamp":1744210026030,"theme":"ressources","category":"Concepts généraux","hrfp":True},{"keyword":"terre","timestamp":1744210061056,"theme":"ressources","category":"Concepts généraux","hrfp":True},{"keyword":"terre","timestamp":1744210061056,"theme":"ressources","category":"Sols","hrfp":True},{"keyword":"barrage","timestamp":1744210038033,"theme":"ressources_solutions","category":"Eau","hrfp":True},{"keyword":"barrage","timestamp":1744210038033,"theme":"ressources_solutions","category":"Eau","hrfp":True},{"keyword":"responsable","timestamp":1744209960006,"theme":"ressources_solutions","category":"Concepts généraux","hrfp":True},{"keyword":"responsable","timestamp":1744209960006,"theme":"ressources_solutions","category":"Concepts généraux","hrfp":True},{"keyword":"restriction","timestamp":1744210026030,"theme":"ressources_solutions","category":"Concepts généraux","hrfp":True},{"keyword":"restriction","timestamp":1744210026030,"theme":"ressources_solutions","category":"Concepts généraux","hrfp":True},{"keyword":"éolienne","timestamp":1744209959072,"theme":"ressources_solutions","category":"Energie"}]
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 20), start) == 6


def test_really_out_of_bound_get_keyword_by_fifteen_second_window():
    keywords_with_timestamp = [
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 15 + 10, # edge case - still counting for one
                "theme":"changement_climatique_constat",
            }
    ]
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 1

def test_almost_out_of_bound_get_keyword_by_fifteen_second_window():
    keywords_with_timestamp = [
            {
                "keyword" : 'conditions de vie sur terre',
                "timestamp": original_timestamp + get_keyword_time_separation_ms(15) * 8 - 10,
                "theme":"changement_climatique_constat",
            }
    ]
    
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15), start) == 1

def test_tag_wanted_duration_second_window_number():
    keywords_with_timestamp = [
        {'keyword': 'recyclage',
         'timestamp': original_timestamp,
         'theme': 'attenuation_climatique_solutions_indirectes' # should be transformed to direct
        },
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat'
        },
        {'keyword': 'covoiturage',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) + 10000, # should be transformed to direct
         'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 ,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be transformed to direct
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 6 ,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be transformed to direct
        }
    ]   
    
    expected = [
        {'keyword': 'recyclage',
         'timestamp': original_timestamp,
         'window_number': 0,
         'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'window_number': 0,
         'theme': 'changement_climatique_constat'
        },
        {'keyword': 'covoiturage',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) + 10000,
         'window_number': 1,
         'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 ,
          'window_number': 2,
          'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 6 ,
          'window_number': 6,
          'theme': 'attenuation_climatique_solutions_indirectes'
        }
    ]
    assert tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds=15) == expected

def test_transform_false_positive_keywords_to_positive():
    keywords_with_timestamp = [
        {
         'keyword': 'recyclage',
         'timestamp': original_timestamp,
         'theme': 'attenuation_climatique_solutions_indirectes' # should be transformed to direct
        },
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat'
        },
        {
         'keyword': 'covoiturage',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) + 10000, # should be transformed to direct
         'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {
         'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 ,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be transformed to direct
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 ,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be stayed to indirect
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 5 ,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be stayed to indirect
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 7,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be stayed to indirect
        }
    ]

    expected_output = [
        {
         'hrfp': True, 
         'keyword': 'recyclage',
         'timestamp': original_timestamp,
         'theme': 'attenuation_climatique_solutions' # was indirect
         ,'window_number': 0
        },
        {
         'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat' # our positive keyword that transform false positive
         ,'window_number': 0
        },
        {
        'hrfp': True,
         'keyword': 'covoiturage',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) + 10000, # should be transformed to direct
         'theme': 'attenuation_climatique_solutions'
         ,'window_number': 1
        },
        {
         'hrfp': True,
         'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 ,
          'theme': 'attenuation_climatique_solutions' # should be transformed to direct
         ,'window_number': 2
        },
        {
         'hrfp': True,   
         'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 ,
          'theme': 'attenuation_climatique_solutions'# should be transformed to direct
         ,'window_number': 3
        },
        {
         'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 5 ,
          'theme': 'attenuation_climatique_solutions_indirectes' # should stay to indirect
         ,'window_number': 5
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 7,
          'theme': 'attenuation_climatique_solutions_indirectes' # should stay to indirect
         ,'window_number': 7
        }
    ]
    
    assert transform_false_positive_keywords_to_positive(tag_wanted_duration_second_window_number(keywords_with_timestamp,start, duration_seconds=15), start) == expected_output

def test_different_steps_transform_false_positive_keywords_to_positive():
    keywords_with_timestamp = [
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 1 + 150,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be transformed to direct
        },
        {'keyword': 'agroforesterie',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 + 150,
          'theme': 'attenuation_climatique_solutions_indirectes' # should stay indirect
        },
        {'keyword': 'alternative durable',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 + 150,
          'theme': 'attenuation_climatique_solutions_indirectes' # should stay indirect
        },
        {'keyword': 'planification écologique',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 4 + 150,
          'theme': 'attenuation_climatique_solutions_indirectes' # should stay indirect
        },
        {'keyword': 'nucléaire',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 6 + 150,
          'theme': 'attenuation_climatique_solutions_indirectes' # should stay indirect
        }
    ]

    expected_output = [
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'window_number': 0,
         'theme': 'changement_climatique_constat'
        },
        {'hrfp': True,   
         'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 1 + 150,
          'window_number': 1,
          'theme': 'attenuation_climatique_solutions' # should be transformed to direct
        },
        {'hrfp': True,   
         'keyword': 'agroforesterie',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 + 150,
          'window_number': 2,
          'theme': 'attenuation_climatique_solutions' # should be transformed to direct
        },
        {'hrfp': True,   
         'keyword': 'alternative durable',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 + 150,
          'window_number': 3,
          'theme': 'attenuation_climatique_solutions' # should be transformed to direct
        },
        {'hrfp': True,   
         'keyword': 'planification écologique',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 4 + 150,
          'window_number': 4,
          'theme': 'attenuation_climatique_solutions' # should be transformed to direct
        },
        {'keyword': 'nucléaire',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 6 + 150,
          'window_number': 6,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be stayed to indirect
        }
    ]
    
    assert transform_false_positive_keywords_to_positive(tag_wanted_duration_second_window_number(keywords_with_timestamp,start, duration_seconds=15), start) == expected_output

def test_transform_false_positive_keywords_to_positive_different_and_same_subject():
    keywords_with_timestamp = [
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat'
        },
        { 
         'keyword': "activisme climatique",
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 1 + 151,
          'theme': 'attenuation_climatique_solutions_indirectes' # should be transformed to direct
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 1 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'agroforesterie',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'alternative durable',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'planification écologique',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 4 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'nucléaire',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 6 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        }
    ]

    expected_output = [
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'window_number': 0,
         'theme': 'changement_climatique_constat'
        },
        {
         'hrfp': True,
         'keyword': "activisme climatique",
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 1 + 151,
         'window_number': 1,
         'theme': 'attenuation_climatique_solutions' # should be transformed to direct
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 1 + 150,
          'window_number': 1,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'agroforesterie',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 + 150,
          'window_number': 2,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'alternative durable',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 + 150,
          'window_number': 3,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'planification écologique',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 4 + 150,
          'window_number': 4,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'nucléaire',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 6 + 150,
          'window_number': 6,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        }
    ]
    
    assert transform_false_positive_keywords_to_positive(tag_wanted_duration_second_window_number(keywords_with_timestamp,start, duration_seconds=15), start) == expected_output



def test_transform_false_positive_keywords_to_positive_different_subject():
    keywords_with_timestamp = [
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 1 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'agroforesterie',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'alternative durable',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'planification écologique',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 4 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'nucléaire',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 6 + 150,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        }
    ]

    expected_output = [
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'window_number': 0,
         'theme': 'changement_climatique_constat'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 1 + 150,
          'window_number': 1,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'agroforesterie',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 + 150,
          'window_number': 2,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'alternative durable',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 + 150,
          'window_number': 3,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'planification écologique',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 4 + 150,
          'window_number': 4,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        },
        {'keyword': 'nucléaire',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 6 + 150,
          'window_number': 6,
          'theme': 'biodiversite_concepts_generaux_indirectes' # should stay indirect
        }
    ]
    
    assert transform_false_positive_keywords_to_positive(tag_wanted_duration_second_window_number(keywords_with_timestamp,start, duration_seconds=15), start) == expected_output


def test_count_different_window_number():
    keywords_with_timestamp = [
        {'keyword': 'recyclage',
         'timestamp': original_timestamp, # count
         'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat'
        },
        {'keyword': 'covoiturage',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) + 10000,
         'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 , # count
          'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 , # count
          'theme': 'attenuation_climatique_solutions_indirectes' 
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 5 , # count
          'theme': 'attenuation_climatique_solutions_indirectes' 
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 7, # count
          'theme': 'attenuation_climatique_solutions_indirectes' 
        }
    ]
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, duration_seconds = 15),start) == 6

def test_count_different_window_number_40():
    keywords_with_timestamp = [
        {'keyword': 'recyclage',
         'timestamp': original_timestamp, # count
         'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'climatique',
         'timestamp': original_timestamp + 150,
         'theme': 'changement_climatique_constat'
        },
        {'keyword': 'covoiturage',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) + 10000,
         'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 2 , # count
          'theme': 'attenuation_climatique_solutions_indirectes'
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 3 , # count
          'theme': 'attenuation_climatique_solutions_indirectes' 
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 5 , # count
          'theme': 'attenuation_climatique_solutions_indirectes' 
        },
        {'keyword': 'industrie verte',
         'timestamp': original_timestamp + get_keyword_time_separation_ms(15) * 7, # count
          'theme': 'attenuation_climatique_solutions_indirectes' 
        }
    ]
    assert count_different_window_number(tag_wanted_duration_second_window_number(keywords_with_timestamp, start, 40),start) == 3