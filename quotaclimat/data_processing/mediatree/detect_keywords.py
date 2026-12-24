import json
import logging
import os
import subprocess
import sys
from datetime import datetime
from time import time as get_time


import ahocorasick
from quotaclimat.data_processing.mediatree.utils import (
    get_keyword_time_separation_ms,
    get_chunk_duration_api,
)

from postgres.schemas.models import keywords_table
from quotaclimat.data_processing.mediatree.keyword.keyword import THEME_KEYWORDS
from typing import Dict, List, Optional, Set
from quotaclimat.data_ingestion.scrap_sitemap import get_consistent_hash
from quotaclimat.data_processing.mediatree.i8n.country import (
    CountryMediaTree,
    FRANCE,
)
import re
import spacy
import spacy.util
from itertools import groupby
from functools import lru_cache
import sentry_sdk
import modin.pandas as pd
import copy
from quotaclimat.utils.logger import getLogger
from collections import defaultdict
logging.getLogger('modin.logger.default').setLevel(logging.ERROR)

indirectes = 'indirectes'
MEDIATREE_TRANSCRIPTION_PROBLEM = "<unk> "
DEFAULT_WINDOW_DURATION = int(os.environ.get("DEFAULT_WINDOW_DURATION", 20))

LANGUAGE_CODES = {
    "french": "fr",
    "dutch": "nl",
    "spanish": "es",
    "german": "de",
    "english": "en",
    "portuguese": "pt",
    "polish": "pl",
    "italian": "it",
    "danish": "da",
    "greek": "el",
    # "latvian": "lv", # need to use stanza as it is not supported in spacy (stanza is slower)
}

# cache pipelines so they load only once
PIPELINES = {}

def get_pipeline(lang):
    if lang not in PIPELINES:
        model_name = f"{lang}_core_news_sm"
        if not spacy.util.is_package(model_name):
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "spacy",
                    "download",
                    model_name,
                ],
                check=True,
            )
        PIPELINES[lang] = spacy.load(
            model_name,
            disable=["parser", "ner", "tagger"]
        )
    return PIPELINES[lang]


def get_keyword_with_timestamp(theme: str, category: str, keyword : str, cts_in_ms: int):
    return {
            "keyword" : keyword,
            "timestamp" : cts_in_ms,
            "theme" : theme,
            "category": category
    }


def find_matching_subtitle(subtitles, keyword, country: CountryMediaTree=FRANCE):
    if isinstance(subtitles, str):
        subtitles = json.loads(subtitles)
    if country.language=='french':
        logging.info(f"Matching subtitles using the old way")
        return find_matching_subtitle_fr(subtitles, keyword.split()[0])
    else:
        return find_matching_subtitle_i18n(subtitles, keyword, country)

def find_matching_subtitle_fr(subtitles, keyword):
    for item in subtitles:
        logging.debug("Testing %s with %s full subtitle is %s", item, keyword, subtitles)
        try:
            if is_word_in_sentence_fr(keyword, item.get("text", "")):
                logging.debug(f"match found {item} with {keyword}")
                return item
        except Exception as e: 
            logging.error(f"Error in find_matching_subtitle for keyword {keyword} - item {item} - subtitles {subtitles} - {e}")
            raise e

    logging.warning(f"SRT match not found - default timestamp is now 0, possible error inside srt which is acceptable - {keyword} - {subtitles}")
    return None


def split_words_on_apostrophes(text: str) -> List[str]:
    # same rule as i8n/srt-to-mediatree-format.py, which builds the subtitle words
    split_words = []
    for word in text.split():
        if "'" in word and not word.startswith("'"):
            left, right = word.split("'", 1)
            split_words.append(f"{left}'")
            split_words.append(right)
        else:
            split_words.append(word)
    return split_words


def _to_units(words: List[str], split_hyphens: bool) -> List[tuple]:
    """(normalised word, index of the source word); words made only of punctuation are dropped"""
    units = []
    for i, word in enumerate(words):
        for part in (word.split("-") if split_hyphens else [word]):
            normalised = re.sub(r"^\W+|\W+$", "", part.lower())
            if normalised:
                units.append((normalised, i))
    return units


@lru_cache(maxsize=64)
def _lemmatize_words(words: tuple, lang: str) -> tuple:
    # pretokenized Doc: exactly one lemma per word, whatever spaCy's own tokenizer would do
    nlp = get_pipeline(lang)
    doc = nlp(spacy.tokens.Doc(nlp.vocab, words=list(words)))
    return tuple(token.lemma_.lower() for token in doc)


def find_matching_subtitle_i18n(subtitles, keyword, country: CountryMediaTree=FRANCE):
    """First subtitle of the first run of subtitle words equal (or with the same lemma) to the keyword words"""
    lang = LANGUAGE_CODES[country.language]
    words = [item.get("text", "") for item in subtitles]
    # second pass with hyphens split, for a keyword detected inside a hyphenated word
    for split_hyphens in (False, True):
        subtitle_units = _to_units(words, split_hyphens)
        keyword_units = _to_units(split_words_on_apostrophes(keyword), split_hyphens)
        n = len(keyword_units)
        if n == 0 or n > len(subtitle_units):
            continue
        subtitle_words = tuple(unit[0] for unit in subtitle_units)
        keyword_words = tuple(unit[0] for unit in keyword_units)
        subtitle_lemmas = _lemmatize_words(subtitle_words, lang)
        keyword_lemmas = _lemmatize_words(keyword_words, lang)
        for start in range(len(subtitle_units) - n + 1):
            if all(
                subtitle_words[start + k] == keyword_words[k] or subtitle_lemmas[start + k] == keyword_lemmas[k]
                for k in range(n)
            ):
                return subtitles[subtitle_units[start][1]]

    logging.warning(f"SRT match not found - default timestamp is now 0, possible error inside srt which is acceptable - {keyword} - {subtitles}")
    return None

def get_cts_in_ms_for_keywords(subtitle_duration: List[dict], keywords: List[dict], theme: str, country: CountryMediaTree=FRANCE) -> List[dict]:
    result = []

    logging.debug("Looking for timecode for %s inside subtitle_duration %s", keywords, subtitle_duration)
    for multiple_keyword in keywords: # case with multiple words such as 'economie circulaire'
        category = multiple_keyword["category"]

        match = find_matching_subtitle(subtitle_duration, multiple_keyword["keyword"], country)
        if match is not None:
            cts_in_ms = match['cts_in_ms']
        else:
            cts_in_ms = 0

        result.append(get_keyword_with_timestamp(theme=theme,
                                                category=category, 
                                                keyword=multiple_keyword["keyword"].lower(),
                                                cts_in_ms=cts_in_ms)
        )
    logging.debug(f"Timecode found {result}")
    return result

# be able to detect singular or plural for a word
def format_word_regex(word: str) -> str:
    word = word.replace('\'', '\' ?') # case for d'eau -> d' eau
    if not word.endswith('s') and not word.endswith('x') and not word.endswith('à'):
        return word + "s?"
    elif word.endswith('s') or word.endswith('x'):
        # Making the trailing letter optional only makes sense when the
        # remaining stem is long enough to still be a meaningful word
        # (e.g. "crises" -> "crise?s"). For short words/acronyms like "ets",
        # dropping the last letter yields an unrelated, very common word
        # ("et"), causing massive false positives - so keep those literal.
        if len(word) <= 3:
            return word
        return word + '?'
    else:
        return word


def is_word_in_sentence_fr(words: str, sentence: str) -> bool :
    logging.debug("Running french regex for plurals")
    # words can contain plurals and several words
    words = ' '.join(list(map(( lambda x: format_word_regex(x)), words.split(" "))))

    #  test https://regex101.com/r/ilvs9G/1/
    res = re.search(rf"\b{words}(?![\w-])", sentence, re.IGNORECASE)
    if res:
        logging.debug(f"words {words} found in {sentence}")
        return True
    else:
        return False


def get_lemmas(text, lang):
    nlp = get_pipeline(lang)
    doc = nlp(text)
    return [
        token.lemma_.lower()
        for token in doc
        if not token.is_punct
    ]

def build_keyword_automaton(keywords, country: CountryMediaTree=FRANCE):
    lang = LANGUAGE_CODES[country.language]
    automaton = ahocorasick.Automaton()
    for idx, kw in enumerate(keywords):
        lemmas = get_lemmas(kw, lang)
        key = " " + " ".join(lemmas) + " "
        automaton.add_word(key, (idx, key))

    automaton.make_automaton()
    return automaton


def get_words_in_sentence_i18n(automaton: ahocorasick.Automaton, text: str, country: CountryMediaTree=FRANCE) -> Set[str]:
    logging.info("Running lemmatization matching with ahocorasick.Automaton for i18n languages")
    lang = LANGUAGE_CODES[country.language]
    text_lemmas = get_lemmas(text, lang)
    lemmatised_text = " " + " ".join(text_lemmas) + " "

    found = set()
    keywords = set()

    for _, (idx, kw) in automaton.iter(lemmatised_text):
        found.add(idx)
        keywords.add(kw)

    return found

def is_keyword_in_text(keyword: str, text: str) -> bool:
    """
    Checks if a specific keyword is present in a text.
    Replicates the logic of is_word_in_sentence from the original file.

    Args:
        keyword: The keyword to search for
        text: The text to search in

    Returns:
        True if the keyword is found, False otherwise
    """
    if not keyword or not text:
        return False

    # Create the regex pattern with case-insensitivity and line start
    pattern = f"(?i)(?:^|\\b){keyword}(?![\\w-])"

    # Search (case-insensitivity already in the pattern)
    return bool(re.search(pattern, text))

@lru_cache(maxsize=None)
def _compile_fr_keyword_patterns(keywords_tuple: tuple) -> dict:
    compiled = {}
    for idx, kw in enumerate(keywords_tuple):
        pattern_str = " ".join(format_word_regex(w) for w in kw.split(" "))
        compiled[idx] = re.compile(rf"\b{pattern_str}(?![\w-])", re.IGNORECASE)
    return compiled


@lru_cache(maxsize=None)
def _lemmatize_keywords(keywords_tuple: tuple, lang: str):
    kw_lemmas = {}
    kw_originals = {}
    for idx, kw in enumerate(keywords_tuple):
        lemmas = get_lemmas(kw, lang)
        kw_lemmas[idx] = " ".join(lemmas)
        kw_originals[idx] = kw
    return kw_lemmas, kw_originals


@lru_cache(maxsize=None)
def _compile_keyword_pattern(kw_items: tuple):
    kw_to_indices = defaultdict(list)
    for idx, kw in kw_items:
        kw_to_indices[kw].append(idx)
    sorted_kws = sorted(kw_to_indices.keys(), key=len, reverse=True)
    compiled = re.compile(
        r"(?:^|\b)(" + "|".join(re.escape(kw) for kw in sorted_kws) + r")(?![\w-])",
        re.IGNORECASE,
    )
    return compiled, kw_to_indices


def get_words_in_sentence_regex_i18n(keywords_lemmas, text: str) -> Set[str]:
    logging.info("Running regex matching with lemmas for i18n languages")
    if not keywords_lemmas:
        return set()

    kw_items = tuple(sorted(keywords_lemmas.items()))
    combined, kw_to_indices = _compile_keyword_pattern(kw_items)

    found = set()
    for m in combined.finditer(text):
        found.update(kw_to_indices[m.group(1).lower()])
    return found

def filter_already_contained_keyword(keywords_with_timestamp: List[dict]) -> List[dict]:
    number_of_keywords = len(keywords_with_timestamp)

    if number_of_keywords > 1:
        keywords_to_remove = [] # get keyword that are in another keyword
        for item in keywords_with_timestamp:
            logging.debug("filtered_list testing item %s inside keywords_with_timestamp:\n%s", item, keywords_with_timestamp)
            keywords_with_timestamp_without_current_item = list(filter(lambda x: x != item, keywords_with_timestamp))
            for x in keywords_with_timestamp_without_current_item:
                keyword_match = (x.get('keyword') in item.get('keyword')) and x.get('keyword') != item.get('keyword')
                timestamp_match = abs(x.get('timestamp') - item.get('timestamp')) < 1000
                if keyword_match and timestamp_match and x not in keywords_to_remove:
                    logging.debug(f"Element to filter : {x.get('keyword')} because inside {item.get('keyword')}")
                    keywords_to_remove.append(x)

        logging.debug(f"keywords_to_remove: {keywords_to_remove}")
        # we want to remove all keywords of keywords_to_remove from keywords_with_timestamp
        if(len(keywords_to_remove) > 0):
            for i in keywords_to_remove:
                keywords_with_timestamp.remove(i)

    return keywords_with_timestamp

# some keywords are contained inside other keywords, we need to filter them
# some keyword are tagged with the same timestamp and different theme
def filter_keyword_with_same_timestamp(keywords_with_timestamp: List[dict])-> List[dict]:
    logging.debug(f"Filtering keywords with same timestamp with a margin of one second")
    number_of_keywords = len(keywords_with_timestamp)

    keywords_with_timestamp = filter_already_contained_keyword(keywords_with_timestamp)

    final_result = len(keywords_with_timestamp)

    if final_result < number_of_keywords:
        logging.debug("Filtering keywords %s out of %s | %s with final result", final_result, number_of_keywords, keywords_with_timestamp)

    return keywords_with_timestamp

def replace_word_with_context(text: str, word = "groupe verlaine", length_to_remove= 50) -> str:
    replacement = ""
    pattern = f".{{0,{length_to_remove}}}{re.escape(word)}.{{0,{length_to_remove}}}"
    
    # Replace the matched word along with its surrounding context
    result = re.sub(pattern, replacement, text)
    
    return result

def remove_stopwords(plaintext: str, stopwords: list[str], country = FRANCE) -> str:
    logging.debug(f"Removing stopwords {plaintext}")
    plaintext = plaintext.lower()
    if len(stopwords) == 0:
        if country == FRANCE:
            logging.warning(f"Stop words list empty for {country.name}")
        return plaintext

    # TODO: should be remove and only rely on stop words list, was added due to S2T issues
    if country == FRANCE:
        if "groupe verlaine" in plaintext:
            logging.info(f"special groupe verlaine case")
            plaintext = replace_word_with_context(plaintext, word="groupe verlaine")

        if "industries point com" in plaintext:
            logging.info(f"special industries point com case")
            plaintext = replace_word_with_context(plaintext, word="industries point com", length_to_remove=150)

        if "fleuron industrie" in plaintext:
            logging.info(f"special fleuron industrie com case")
            plaintext = replace_word_with_context(plaintext, word="fleuron industrie", length_to_remove=150)

    for word in stopwords:
        plaintext = remove_stopword(plaintext, word)

    return plaintext

# Non-word characters between two words of a stop word: spaces, punctuation, apostrophes
STOPWORD_SEPARATOR = r"\W+"

@lru_cache(maxsize=None)
def get_stopword_pattern(stopword: str):
    """Pattern of a stop word that ignores its case and the punctuation, spaces and apostrophes between its
    words: the transcriptions changed format in August 2026 (capitals, punctuation, "l 'isolation" instead of
    "l' isolation"), the stop words extracted from one format must still match the other. The first and last
    words may be cut (a stop word is a fixed-length extract), so they match the start or the end of a word,
    as a plain substring did. None when the stop word has no word."""
    words = re.findall(r"\w+", stopword.lower())
    if len(words) == 0:
        return None
    longest_word = max(words, key=len)
    pattern = re.compile(STOPWORD_SEPARATOR.join(map(re.escape, words)), flags=re.IGNORECASE)
    return longest_word, pattern

def remove_stopword(plaintext: str, stopword: str) -> str:
    compiled = get_stopword_pattern(stopword)
    if compiled is None:
        return plaintext
    longest_word, pattern = compiled
    # cheap check first: most stop words are not in the text
    if longest_word not in plaintext:
        return plaintext
    return pattern.sub('', plaintext)

def get_keyword_matching_json(keyword_dict: List[dict], country=FRANCE) -> dict:
    return {
            "keyword": keyword_dict["keyword"],
            "category": keyword_dict["category"]
    }

# def get_words_in_sentence(automaton: ahocorasick.Automaton, keywords_dict: Dict[str, str], text: str, country: CountryMediaTree=FRANCE) -> Set[str]:
def get_words_in_sentence(keywords_dict: Dict[str, str], text: str, country: CountryMediaTree=FRANCE) -> Set[str]:
    if country.language=='french':
        logging.info("Using regex for france")
        keywords_tuple = tuple(kw["keyword"] for kw in keywords_dict)
        compiled_patterns = _compile_fr_keyword_patterns(keywords_tuple)
        words = set(idx for idx, pattern in compiled_patterns.items() if pattern.search(text))
        return words
    else:
        lang = LANGUAGE_CODES[country.language]
        keywords_tuple = tuple(keyword_dict["keyword"].lower() for keyword_dict in keywords_dict)
        kw_lemmas, kw_originals = _lemmatize_keywords(keywords_tuple, lang)

        text_lemmas = get_lemmas(text, lang)
        lemmatised_text = " " + " ".join(text_lemmas) + " "
        # Normalise punctuation to spaces so the space-padding word-boundary trick works for prose
        original_text = " " + re.sub(r"[^\w\s]", " ", text.lower()) + " "

        lemma_found = get_words_in_sentence_regex_i18n(kw_lemmas, lemmatised_text)
        exact_found = get_words_in_sentence_regex_i18n(kw_originals, original_text)

        # Union: exact match adds indices not caught by lemmatization
        return lemma_found | exact_found


# def get_detected_keywords(automaton: ahocorasick.Automaton, plaintext_without_stopwords: str, keywords_dict, country=FRANCE):
def get_detected_keywords(plaintext_without_stopwords: str, keywords_dict, country=FRANCE):
    found_idx = get_words_in_sentence(keywords_dict, plaintext_without_stopwords, country)
    logging.debug(f"found: {found_idx}")
    # found_idx = get_words_in_sentence(automaton, keywords_dict, plaintext_without_stopwords, country)
    matching_words = [get_keyword_matching_json(keywords_dict[idx], country=country) for idx in found_idx]
    if matching_words:
        logging.info(f"found following matching words: {matching_words}")
    else:
        logging.info(f"Found no matching keywords")
    return matching_words

@sentry_sdk.trace
def get_themes_keywords_duration(plaintext: str, subtitle_duration: List[str], start: datetime,
                                stop_words: List[str] = [], country=FRANCE):
    keywords_with_timestamp = []
    number_of_elements_in_array = 29
    default_window_in_seconds = DEFAULT_WINDOW_DURATION
    plaintext = replace_word_with_context(text=plaintext, word=MEDIATREE_TRANSCRIPTION_PROBLEM, length_to_remove=0)
    plaitext_without_stopwords = remove_stopwords(plaintext=plaintext, stopwords=stop_words, country=country)
    logging.debug(f"display datetime start {start}")

    logging.info(f"Keeping only {country.language} keywords...")
    try:
        for theme, keywords_dict in THEME_KEYWORDS.items():
            logging.debug(f"searching theme: {theme}")
            logging.info(f"Keeping only {country.language} keywords... ")
            keywords_dict = list(filter(lambda x: x["language"] == country.language, keywords_dict))
            if len(keywords_dict) == 0:
                matching_words = []
            else:
                # keywords = [keyword_dict["keyword"].lower() for keyword_dict in keywords_dict]
                # automaton = build_keyword_automaton(keywords, country)
                matching_words = get_detected_keywords(plaitext_without_stopwords, keywords_dict, country=country)
                # matching_words = get_detected_keywords(automaton, plaitext_without_stopwords, keywords_dict, country=country)
        
            if matching_words:
                logging.info(f"theme found : {theme} with word {matching_words}")
                try:
                    # look for cts_in_ms inside matching_words (['keyword':'economie circulaire', 'category':'air'}] from subtitle_duration 
                    keywords_to_add = get_cts_in_ms_for_keywords(subtitle_duration, matching_words, theme, country)
                    if(len(keywords_to_add) == 0):
                        logging.debug("Check regex - Empty keywords but themes is there %s - matching_words %s - %s", theme, matching_words, subtitle_duration)
                    keywords_with_timestamp.extend(keywords_to_add)
                except Exception as e: 
                    logging.error(f"Error in get_cts_in_ms_for_keywords for theme {theme} - matching_words {matching_words} - subtitle_duration {subtitle_duration} - {e}")
                    raise e
        if len(keywords_with_timestamp) > 0:
            # count false positive near of default_window_in_seconds of positive keywords
            keywords_with_timestamp_default = get_keywords_with_timestamp_with_false_positive(keywords_with_timestamp, start, duration_seconds=default_window_in_seconds)
            filtered_keywords_with_timestamp = filter_indirect_words(keywords_with_timestamp_default)
            logging.info(f"Found the following keywords w/ timestamps: {filtered_keywords_with_timestamp}")
            theme= get_themes(keywords_with_timestamp_default)
            keywords_with_timestamp= clean_metadata(keywords_with_timestamp_default)
            number_of_keywords= count_keywords_duration_overlap(filtered_keywords_with_timestamp, start)
            
            themes_climat = ["changement_climatique_constat",
                            "changement_climatique_causes",
                            "changement_climatique_consequences",
                            "attenuation_climatique_solutions",
                            "adaptation_climatique_solutions"
            ]
            number_of_keywords_climat= count_keywords_duration_overlap(filtered_keywords_with_timestamp, start, theme=themes_climat)
            themes_biodiversite = [
                "biodiversite_concepts_generaux",
                "biodiversite_causes",
                "biodiversite_consequences",
                "biodiversite_solutions",
            ]
            number_of_keywords_biodiversite= count_keywords_duration_overlap(filtered_keywords_with_timestamp, start, themes_biodiversite)

            themes_ressources = ["ressources",
                    "ressources_solutions",
            ]
            number_of_keywords_ressources= count_keywords_duration_overlap(filtered_keywords_with_timestamp, start, themes_ressources)

            number_of_changement_climatique_constat = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["changement_climatique_constat"])
            number_of_changement_climatique_causes = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["changement_climatique_causes"])
            number_of_changement_climatique_consequences = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["changement_climatique_consequences"])
            number_of_attenuation_climatique_solutions = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["attenuation_climatique_solutions"])
            number_of_adaptation_climatique_solutions = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["adaptation_climatique_solutions"])
            number_of_ressources = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["ressources"])
            number_of_ressources_solutions = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["ressources_solutions"])
            number_of_biodiversite_concepts_generaux = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["biodiversite_concepts_generaux"])
            number_of_biodiversite_causes = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["biodiversite_causes"])
            number_of_biodiversite_consequences = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["biodiversite_consequences"])
            number_of_biodiversite_solutions = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["biodiversite_solutions"])
            
            # No high risk of false positive counters
            number_of_changement_climatique_constat_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["changement_climatique_constat"], \
                count_high_risk_false_positive=False)
            number_of_changement_climatique_causes_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["changement_climatique_causes"], \
                count_high_risk_false_positive=False)
            number_of_changement_climatique_consequences_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["changement_climatique_consequences"], \
                count_high_risk_false_positive=False)
            number_of_attenuation_climatique_solutions_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["attenuation_climatique_solutions"], \
                count_high_risk_false_positive=False)
            number_of_adaptation_climatique_solutions_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["adaptation_climatique_solutions"], \
                count_high_risk_false_positive=False)
            number_of_ressources_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["ressources"], \
                count_high_risk_false_positive=False)
            number_of_ressources_solutions_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["ressources_solutions"], \
                count_high_risk_false_positive=False)
            number_of_biodiversite_concepts_generaux_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["biodiversite_concepts_generaux"], \
                count_high_risk_false_positive=False)
            number_of_biodiversite_causes_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["biodiversite_causes"], \
                count_high_risk_false_positive=False)
            number_of_biodiversite_consequences_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["biodiversite_consequences"], \
                count_high_risk_false_positive=False)
            number_of_biodiversite_solutions_no_hrfp = count_keywords_duration_overlap(filtered_keywords_with_timestamp, start,theme=["biodiversite_solutions"], \
                count_high_risk_false_positive=False)

            return [ # Change number_of_elements_in_array if a new element is added here
                theme
                ,keywords_with_timestamp 
                ,number_of_keywords
                ,number_of_changement_climatique_constat
                ,number_of_changement_climatique_causes
                ,number_of_changement_climatique_consequences
                ,number_of_attenuation_climatique_solutions
                ,number_of_adaptation_climatique_solutions
                ,number_of_ressources
                ,number_of_ressources_solutions
                ,number_of_biodiversite_concepts_generaux
                ,number_of_biodiversite_causes
                ,number_of_biodiversite_consequences
                ,number_of_biodiversite_solutions
                ,number_of_keywords_climat
                ,number_of_keywords_biodiversite
                ,number_of_keywords_ressources
                ,number_of_changement_climatique_constat_no_hrfp
                ,number_of_changement_climatique_causes_no_hrfp
                ,number_of_changement_climatique_consequences_no_hrfp
                ,number_of_attenuation_climatique_solutions_no_hrfp
                ,number_of_adaptation_climatique_solutions_no_hrfp
                ,number_of_ressources_no_hrfp
                ,number_of_ressources_solutions_no_hrfp
                ,number_of_biodiversite_concepts_generaux_no_hrfp
                ,number_of_biodiversite_causes_no_hrfp
                ,number_of_biodiversite_consequences_no_hrfp
                ,number_of_biodiversite_solutions_no_hrfp
                ,country.name
            ]
        else:
            logging.debug("Empty keywords")
            return [None] * number_of_elements_in_array
    except Exception as e:
        logging.error(f"Error in get_themes_keywords_duration: {e} - plaintext: {plaintext} - start: {start}")
        raise e

# Characters kept on each side of an occurrence (keywords_occurrences.context): is_in_stop_word is recomputed from
# them when the stop words change. A stop word overlapping the occurrence fits in it: the longest one is about
# 110 characters, the margin covers the spaces and punctuation its pattern skips (STOPWORD_SEPARATOR).
OCCURRENCE_CONTEXT_CHARS = int(os.environ.get("OCCURRENCE_CONTEXT_CHARS", 150))
SEGMENT_DURATION_MS = 120 * 1000


def get_text_for_occurrences(plaintext: str) -> str:
    """The text where the occurrences are searched and their positions counted: the plaintext without the
    transcription problems of mediatree, lowercased, as the historical detection reads it (stop words aside)."""
    if plaintext is None:
        return ""
    text = replace_word_with_context(text=plaintext, word=MEDIATREE_TRANSCRIPTION_PROBLEM, length_to_remove=0)
    return text.lower()


def get_srt_word_offsets(text: str, srt) -> List[tuple]:
    """(position in text, cts_in_ms) of the subtitle words found in text, in order. plaintext is the subtitle words
    joined by spaces: each word is looked for after the previous one; a word not found close by is skipped."""
    if srt is None:
        return []
    if isinstance(srt, str):
        srt = json.loads(srt)
    offsets = []
    cursor = 0
    for item in list(srt):
        word = str(item.get("text", "") or "").lower().strip()
        cts_in_ms = item.get("cts_in_ms")
        if not word or cts_in_ms is None:
            continue
        position = text.find(word, cursor)
        if position == -1 or position - cursor > 200:
            continue
        offsets.append((position, int(cts_in_ms)))
        cursor = position + len(word)
    return offsets


def get_occurrence_timestamp(char_start: int, offsets: List[tuple], text_length: int, start: datetime) -> tuple:
    """(timestamp in ms, estimated): the time of the subtitle word where the occurrence starts (the last word
    starting at or before it). Without any aligned word: the position in the text over the 2 minutes."""
    if offsets:
        timestamp = offsets[0][1]
        for position, cts_in_ms in offsets:
            if position > char_start:
                break
            timestamp = cts_in_ms
        return timestamp, False
    start_ms = int(start.timestamp() * 1000)
    return start_ms + int(SEGMENT_DURATION_MS * char_start / max(text_length, 1)), True


class StopWordMatcher:
    """Finds the stop words of a list in a text in one pass: an Aho-Corasick automaton of the longest word of each
    stop word (the cheap check of remove_stopword) gives the candidates, and only their patterns are run. With
    thousands of stop words (the ones of the ad detection), testing each stop word in turn took hours for a year."""

    def __init__(self, stop_words: List[str]):
        self.stop_words = stop_words
        self.size = len(stop_words)
        patterns_by_word = defaultdict(list)
        for stop_word in stop_words:
            compiled = get_stopword_pattern(stop_word)
            if compiled is None:
                continue
            longest_word, pattern = compiled
            patterns_by_word[longest_word].append(pattern)
        self.automaton = None
        if patterns_by_word:
            self.automaton = ahocorasick.Automaton()
            for longest_word, patterns in patterns_by_word.items():
                self.automaton.add_word(longest_word, patterns)
            self.automaton.make_automaton()

    def candidate_patterns(self, text: str) -> list:
        """Patterns of the stop words whose longest word is in text, each once, in the order they were found."""
        if self.automaton is None:
            return []
        seen = set()
        candidates = []
        for _, patterns in self.automaton.iter(text):
            for pattern in patterns:
                if id(pattern) not in seen:
                    seen.add(id(pattern))
                    candidates.append(pattern)
        return candidates


_last_stop_word_matcher: Optional[StopWordMatcher] = None


def get_stop_word_matcher(stop_words: List[str]) -> StopWordMatcher:
    """The matcher of this list of stop words, built once while the same list is passed (one list per import or
    update run, one copy per Ray worker)."""
    global _last_stop_word_matcher
    matcher = _last_stop_word_matcher
    if matcher is None or matcher.stop_words is not stop_words or matcher.size != len(stop_words):
        matcher = StopWordMatcher(stop_words)
        _last_stop_word_matcher = matcher
    return matcher


def is_occurrence_in_stop_word(context: str, keyword_start: int, keyword_end: int, stop_words: List[str]) -> bool:
    """True when a stop word matched in context (same rule as remove_stopword: no case, no punctuation) overlaps
    the occurrence at [keyword_start, keyword_end[ of context. Each stop word is matched on the raw text: unlike
    remove_stopwords, a stop word is not matched across the text left by the removal of another one.
    context is lowercased (get_text_for_occurrences), as the longest word of each stop word."""
    if not stop_words:
        return False
    for pattern in get_stop_word_matcher(stop_words).candidate_patterns(context):
        for match in pattern.finditer(context):
            if match.start() < keyword_end and match.end() > keyword_start:
                return True
    return False


def filter_contained_occurrences(occurrences: List[dict]) -> List[dict]:
    """Drops an occurrence inside the span of an occurrence of another keyword ("énergie" in "énergie
    renouvelable", "crise" and "crises" on the same word), like filter_already_contained_keyword. The same keyword
    in two themes stays twice."""
    kept = []
    for occurrence in occurrences:
        start, end = occurrence["char_start"], occurrence["char_end"]
        contained = any(
            other["keyword"] != occurrence["keyword"]
            and other["char_start"] <= start
            and end <= other["char_end"]
            and (other["char_end"] - other["char_start"] > end - start or occurrence["keyword"] in other["keyword"])
            for other in occurrences
        )
        if not contained:
            kept.append(occurrence)
    return kept


def get_keyword_occurrences(plaintext: str, srt, start: datetime, stop_words: List[str] = [],
                            country: CountryMediaTree = FRANCE) -> List[dict]:
    """Every occurrence of a keyword of the dictionary in the raw transcript (stop words not removed),
    repetitions included, with the time of its own subtitle word and whether it is inside a stop word.
    Rows of keywords_occurrences (without the segment columns). French language only: the other languages
    are matched on lemmas, whose positions are not those of the text."""
    if country.language != "french":
        return []
    text = get_text_for_occurrences(plaintext)
    if not text:
        return []

    occurrences = []
    for theme, keywords_dict in THEME_KEYWORDS.items():
        keywords_dict = [keyword for keyword in keywords_dict if keyword["language"] == country.language]
        if len(keywords_dict) == 0:
            continue
        patterns = _compile_fr_keyword_patterns(tuple(keyword["keyword"] for keyword in keywords_dict))
        for idx, pattern in patterns.items():
            for match in pattern.finditer(text):
                occurrences.append({
                    "keyword": keywords_dict[idx]["keyword"].lower(),
                    "theme": theme,
                    "category": keywords_dict[idx]["category"],
                    "char_start": match.start(),
                    "char_end": match.end(),
                })
    if not occurrences:
        return []

    occurrences = filter_contained_occurrences(occurrences)
    offsets = get_srt_word_offsets(text, srt)
    result = []
    for occurrence in sorted(occurrences, key=lambda o: (o["char_start"], o["theme"])):
        char_start, char_end = occurrence.pop("char_start"), occurrence.pop("char_end")
        context_start = max(0, char_start - OCCURRENCE_CONTEXT_CHARS)
        context = text[context_start:char_end + OCCURRENCE_CONTEXT_CHARS]
        keyword_start = char_start - context_start
        timestamp_ms, is_estimated = get_occurrence_timestamp(char_start, offsets, len(text), start)
        result.append({
            **occurrence,
            "char_start": char_start,
            "matched_text": text[char_start:char_end],
            "context": context,
            "context_keyword_start": keyword_start,
            "timestamp_ms": timestamp_ms,
            "is_timestamp_estimated": is_estimated,
            "is_in_stop_word": is_occurrence_in_stop_word(
                context, keyword_start, keyword_start + (char_end - char_start), stop_words
            ),
        })
    return result


def get_keywords_with_timestamp_with_false_positive(keywords_with_timestamp, start, duration_seconds: int = 20):
    logging.debug(f"Using duration_seconds {duration_seconds}")
    try:
    # Shallow copy to avoid unnecessary deep copying (wip: for memory leak)
        keywords_with_timestamp_copy = [item.copy() for item in keywords_with_timestamp]

        keywords_with_timestamp_copy = tag_wanted_duration_second_window_number(keywords_with_timestamp_copy, start, duration_seconds=duration_seconds)
        keywords_with_timestamp_copy = transform_false_positive_keywords_to_positive(keywords_with_timestamp_copy, start)
        keywords_with_timestamp_copy = filter_keyword_with_same_timestamp(keywords_with_timestamp_copy)

        return keywords_with_timestamp_copy
    except Exception as e:
        logging.error(f"Error in get_keywords_with_timestamp_with_false_positive: {e} - keywords_with_timestamp: {keywords_with_timestamp} - start: {start}")
        raise e

def get_themes(keywords_with_timestamp: List[dict]) -> List[str]:
    return list(set([kw['theme'] for kw in keywords_with_timestamp]))

def clean_metadata(keywords_with_timestamp):
    if not keywords_with_timestamp:
        return keywords_with_timestamp

    # Shallow copy instead of deep copy (wip: for memory leak)
    keywords_with_timestamp_copy = [item.copy() for item in keywords_with_timestamp]

    for item in keywords_with_timestamp_copy:
        item.pop('window_number', None)

    return keywords_with_timestamp_copy

def log_min_max_date(df):
    max_date = max(df['start'])
    min_date = min(df['start'])
    logging.info(f"Date min : {min_date}, max : {max_date}")


def filter_and_tag_by_theme(df: pd.DataFrame, stop_words: list[str] = [], country=FRANCE) -> pd.DataFrame :
        with sentry_sdk.start_transaction(op="task", name="filter_and_tag_by_theme"):
            count_before_filtering = len(df)
            logging.info(f"{count_before_filtering} subtitles to filter by keywords and tag with themes")
            log_min_max_date(df)
            logging.info(f"Running fo country = {country.code}")
            logging.info(f'tagging plaintext subtitle with keywords and theme : regexp - search taking time...')
            t = get_time()
            # modin parallelizes .apply() via Ray — no need for swifter/Dask on top
            df[
                ['theme',
                 u'keywords_with_timestamp',
                 'number_of_keywords',
                 'number_of_changement_climatique_constat',
                 'number_of_changement_climatique_causes_directes',
                 'number_of_changement_climatique_consequences',
                 'number_of_attenuation_climatique_solutions_directes',
                 'number_of_adaptation_climatique_solutions_directes',
                 'number_of_ressources',
                 'number_of_ressources_solutions',
                 'number_of_biodiversite_concepts_generaux',
                 'number_of_biodiversite_causes_directes',
                 'number_of_biodiversite_consequences',
                 'number_of_biodiversite_solutions_directes'
                 ,"number_of_keywords_climat"
                 ,"number_of_keywords_biodiversite"
                 ,"number_of_keywords_ressources"
                 ,"number_of_changement_climatique_constat_no_hrfp"
                 ,"number_of_changement_climatique_causes_no_hrfp"
                 ,"number_of_changement_climatique_consequences_no_hrfp"
                 ,"number_of_attenuation_climatique_solutions_no_hrfp"
                 ,"number_of_adaptation_climatique_solutions_no_hrfp"
                 ,"number_of_ressources_no_hrfp"
                 ,"number_of_ressources_solutions_no_hrfp"
                 ,"number_of_biodiversite_concepts_generaux_no_hrfp"
                 ,"number_of_biodiversite_causes_no_hrfp"
                 ,"number_of_biodiversite_consequences_no_hrfp"
                 ,"number_of_biodiversite_solutions_no_hrfp"
                 ,'country'
                ]
            ] = df[['plaintext','srt', 'start']]\
                .apply(
                    lambda row: get_themes_keywords_duration(*row, stop_words=stop_words, country=country),
                    axis=1,
                    result_type='expand'
                )
            t_end = get_time()
            logging.info(f"Search took: {t_end - t}s, {(t_end - t) / len(df)}")
            # remove all rows that does not have themes
            df = df.dropna(subset=['theme'], how='any') # any is for None values
            logging.info(f"After filtering with out keywords, we have {len(df)} out of {count_before_filtering} subtitles left that are insteresting for us")

            return df

def add_primary_key(row):
    try:
        if str(row['start'].tzinfo) == 'Europe/Paris':
            # legacy
            row['start'] = row['start'].tz_convert('UTC')
        hash_id = get_consistent_hash(str(row["start"]) + row["channel_name"])
        return hash_id

    except (Exception) as error:
        logging.error(f"{error} with row: start: {row['start']} - channel_name:{row['channel_name']}")
        raise Exception

def filter_indirect_words(keywords_with_timestamp: List[dict]) -> List[dict]:
    return list(filter(lambda kw: indirectes not in kw['theme'], keywords_with_timestamp))

def filter_high_risk_false_positive(keywords_with_timestamp: List[dict]) -> List[dict]:
    return list(filter(lambda kw: 'hrfp' not in kw, keywords_with_timestamp))

def count_keywords_duration_overlap(keywords_with_timestamp: List[dict], start: datetime, theme: List[str] = None, count_high_risk_false_positive: bool = True) -> int:
    total_keywords = len(keywords_with_timestamp)
    if(total_keywords) == 0:
        return 0
    else:
        logging.debug(f"keywords_with_timestamp is {keywords_with_timestamp}")
        if theme is not None:
            logging.debug(f"filter theme {theme}")
            keywords_with_timestamp = list(filter(lambda kw: kw['theme'] in theme, keywords_with_timestamp))
        if count_high_risk_false_positive is False:
            keywords_with_timestamp = filter_high_risk_false_positive(keywords_with_timestamp)
        logging.debug(f"keywords_with_timestamp is after filtering {keywords_with_timestamp}")
        length_filtered_items = len(keywords_with_timestamp)

        if length_filtered_items > 0:
            return count_different_window_number(keywords_with_timestamp, start)
        else:
            return 0

def count_different_window_number(keywords_with_timestamp: List[dict], start: datetime) -> int:
    window_numbers = [item['window_number'] for item in keywords_with_timestamp if 'window_number' in item]
    final_count = len(set(window_numbers))
    logging.debug(f"Count with {DEFAULT_WINDOW_DURATION} second logic: {final_count} keywords")

    return final_count

def get_subject_from_theme(theme: str) -> str:
    if 'climatique' in theme:
        return 'climat'
    elif 'biodiversite' in theme:
        return 'biodiversite'
    elif 'ressources' in theme:
        return 'ressources'
    else:
        return 'unknown'

# only of the same subject (climate/biodiv/ressources) 
def contains_direct_keywords_same_suject(keywords_with_timestamp: List[dict], theme: str) -> bool:
    subject = get_subject_from_theme(theme)
    logging.debug(f"subject {subject}")
    # keep only keywords with timestamp from the same subject
    keywords_with_timestamp = list(filter(lambda kw: get_subject_from_theme(kw['theme']) == subject, keywords_with_timestamp))
    return any(indirectes not in kw['theme'] for kw in keywords_with_timestamp)

# we want to count false positive near of 15" of positive keywords
def transform_false_positive_keywords_to_positive(keywords_with_timestamp: List[dict], start) -> List[dict]:
    for keyword_info in keywords_with_timestamp:
        # get 15-second neighbouring keywords
        neighbour_keywords = list(
            filter(
                lambda kw:
                            1 == abs(keyword_info['window_number'] - kw['window_number']) or
                            0 == abs(keyword_info['window_number'] - kw['window_number']) and kw != keyword_info
            , keywords_with_timestamp)
        )

        if( contains_direct_keywords_same_suject(neighbour_keywords, keyword_info['theme']) ) :
            logging.debug(f"Transforming false positive to positive { keyword_info['keyword']} { keyword_info['theme']}")
            if indirectes in keyword_info['theme']:
                keyword_info['theme'] = remove_indirect(keyword_info['theme'])
                keyword_info['hrfp'] = True # to store if a keyword was a transformed to a direct keyword

    return keywords_with_timestamp

def get_window_number(keyword_timestamp_ms: int, start: datetime, window_size_seconds: int, max_number_of_windows : int) -> int:
    try:
        start_ms = int(start.timestamp() * 1000)
        if keyword_timestamp_ms < start_ms:
            logging.warning(f"Keyword timestamp {keyword_timestamp_ms} is before start {start_ms} - changing to start")
            keyword_timestamp_ms = start_ms

        window_size_ms = window_size_seconds * 1000
        window_number = int ((keyword_timestamp_ms - start_ms) // window_size_ms)

        # security nets in case we have a timestamp after 2 min of the start
        if window_number > max_number_of_windows:
            logging.error(f"window_number {window_number} is greater than max_number_of_windows {max_number_of_windows} - kwtimestamp {keyword_timestamp_ms} - return max window_number {max_number_of_windows}")
            window_number = max_number_of_windows

        return window_number
    except Exception as e:
        logging.error(f"Error in get_window_number {e} - kwtimestamp {keyword_timestamp_ms} - start {start}")
        raise e

def tag_wanted_duration_second_window_number(keywords_with_timestamp: List[dict], start, duration_seconds: int = 20) -> List[dict]:
    window_size_seconds = get_keyword_time_separation_ms(duration_seconds=duration_seconds)
    total_seconds_in_window = get_chunk_duration_api()
    number_of_windows = int(total_seconds_in_window // window_size_seconds)
    logging.debug(f"number_of_windows { number_of_windows} - window_size_seconds {window_size_seconds} using duration_seconds {duration_seconds}")
    for keyword_info in keywords_with_timestamp:

        window_number = get_window_number(keyword_info['timestamp'], start, duration_seconds, number_of_windows)
        logging.info(f"Window number {window_number} out of {number_of_windows} - kwtimestamp {keyword_info['timestamp']} - start {start.timestamp() * 1000}")
        if window_number >= number_of_windows and window_number >= 0:
            if(window_number == number_of_windows): # give some slack to mediatree subtitle edge case
                logging.warning(f"Edge cases around 2 minutes - still counting for one - kwtimestamp {keyword_info['timestamp']} - start {start.timestamp() * 1000}")
                window_number = number_of_windows - 1
                keyword_info['window_number'] = window_number
            else:
                logging.error(f"Window number {window_number} is out of range - kwtimestamp {keyword_info['timestamp']} - start {start.timestamp() * 1000} - {keyword_info['keyword']} - {keyword_info['theme']}")
                raise Exception
        else:
            keyword_info['window_number'] = window_number

    return keywords_with_timestamp

def remove_indirect(theme: str) -> str:
    return theme.replace(f'_{indirectes}', '')