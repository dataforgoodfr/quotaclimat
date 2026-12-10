### Functions only used by thematic_s3.py (the ones shared with thematic_keywords.py are in thematic_utils.py)

import logging
import re
from datetime import date

import duckdb
import pandas as pd

import quotaclimat.data_processing.thematic_extracts.thematic_utils as utils
from quotaclimat.data_processing.mediatree.i8n.country import BELGIUM, BELGIUM_FLANDERS, FRANCE

KEYWORDS_TABLE = "public.keywords"
# channel titles of each country (the S3 transcripts only have channel_name)
CHANNEL_TITLES = {"france": FRANCE.titles, "belgiumfr": BELGIUM.titles, "belgiumnl": BELGIUM_FLANDERS.titles}


def find_thematic_chunks(con: duckdb.DuckDBPyConnection, s3_day_df: pd.DataFrame,
                         keywords: list[str], exclusions: list[str],
                         channel_titles: dict[str, str]) -> tuple[pd.DataFrame, int]:
    """Keeps the S3 chunks of the day whose normalized plaintext contains a keyword, as a whole expression,
    outside the exclusions (same search as read_factiva_articles).
    Returns them with the columns expected by add_adjacent_plaintexts_day (id, channel_name, channel_title,
    start, plaintext, keywords_found, themes), and the number of chunks dropped by the exclusions.
    keywords_found: distinct matches outside exclusions, normalized, sorted, separated by ','. themes: NULL."""
    if not keywords:
        raise ValueError("keywords is empty")
    pattern = utils.expressions_pattern(keywords)
    # copy of the text with the exclusions replaced by MASK, only used to drop the chunks without
    # any keyword outside exclusions and to list keywords_found
    txt_searched = (utils.mask_exclusions_sql("txt", utils.expressions_pattern(exclusions))
                    if exclusions else "txt")
    out = con.sql(f"""
        WITH searched AS (
            SELECT channel_name, start, plaintext, {utils.normalize_sql("plaintext")} AS txt
            FROM s3_day_df
            WHERE regexp_matches({utils.normalize_sql("plaintext")}, '{pattern}')
        ),
        masked AS (
            SELECT *, {txt_searched} AS txt_searched FROM searched
        )
        SELECT
            -- same id as public.keywords: sha256 of str(start in UTC) + channel_name
            sha256(strftime(start AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M:%S') || '+00:00' || channel_name) AS id,
            channel_name, start, plaintext,
            array_to_string(list_sort(list_distinct(regexp_extract_all(txt_searched, '{pattern}'))), ',')
                AS keywords_found,
            NULL::VARCHAR AS themes,
            NOT regexp_matches(txt_searched, '{pattern}') AS only_exclusions
        FROM masked
        ORDER BY start, channel_name
    """).df()
    n_excluded = int(out["only_exclusions"].sum())
    out = out[~out["only_exclusions"]].drop(columns="only_exclusions").reset_index(drop=True)
    # Legacy name, as in read_barometre_keywords
    out["channel_title"] = out["channel_name"].map(channel_titles).replace("France Info", "France Info TV")
    return out, n_excluded



### ADVERTISING FLAG ###
# The S3 transcripts keep the ads. Home version of the stop words of the barometre (stop_word/main.py, no code
# reused), with its thresholds, by fixed blocks of 7 days from the start of the period:
# 1. the AD_TOP_KEYWORDS terms said the most in the block, all channels together (the barometre: per channel);
# 2. the context of each of their occurrences (from 35 characters before the term, cut to 79 characters, as
#    SUBSTRING(context, 0, 80)), taken on the normalized plaintext (the transcription format changed in August 2026);
# 3. a context said in at least 15 chunks of a block is an ad in the whole period (a stop word of the barometre is
#    kept once found);
# 4. a chunk is an ad when every occurrence of its terms is in an ad context.
# Nothing is written to the stop_word table of the barometre.
AD_TOP_KEYWORDS = 5
AD_BEFORE_CONTEXT = 35
AD_AFTER_CONTEXT = 140
AD_CONTEXT_LENGTH = 79
AD_MIN_LENGTH_CONTEXT = 20
AD_MIN_REPETITION = 15
AD_WINDOW_DAYS = 7
AD_BOUNDARY_SHORT_WORDS = re.compile(r"^\w{1,2}\s+|\s+\w{1,2}\s*$")
# as detect_keywords.MEDIATREE_TRANSCRIPTION_PROBLEM (not imported: it loads spacy and modin)
MEDIATREE_TRANSCRIPTION_PROBLEM = "<unk> "


def keyword_contexts(text_normalized: str, keywords_regex: str) -> list[tuple[str, str | None]]:
    """(term found, its context) for each occurrence of a term. The context is None when it is too short
    (too generic to be an ad)."""
    text = text_normalized.replace(MEDIATREE_TRANSCRIPTION_PROBLEM, "")
    contexts = []
    for match in re.finditer(keywords_regex, text):
        keyword = match.group(0)
        start = max(match.start() - AD_BEFORE_CONTEXT, 0)
        window = text[start:start + AD_AFTER_CONTEXT + len(keyword)]
        context = AD_BOUNDARY_SHORT_WORDS.sub("", window).strip()[:AD_CONTEXT_LENGTH]
        contexts.append((keyword, context.strip() if len(context) > len(keyword) + AD_MIN_LENGTH_CONTEXT else None))
    return contexts


def flag_ads(chunks: pd.DataFrame, period_start: date,
             keywords: list[str]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """chunks: rows of one period of the table (id, start in Paris time, plaintext_normalized). See ADVERTISING FLAG.
    Returns (id, is_ad, ad_context: first ad context of the chunk, even when another occurrence is not an ad),
    the top terms (week, keyword, n_occurrences) and the ad contexts (week, context, n_chunks), to review."""
    keywords_regex = utils.expressions_pattern(keywords)
    occurrences = pd.DataFrame(
        [(row.id, (row.start.date() - period_start).days // AD_WINDOW_DAYS, keyword, context)
         for row in chunks.itertuples()
         for keyword, context in keyword_contexts(row.plaintext_normalized, keywords_regex)],
        columns=["id", "week", "keyword", "context"],
    )
    # 1. top terms of each block, all channels together
    top_keywords = (occurrences.groupby(["week", "keyword"]).size().rename("n_occurrences").reset_index()
                    .sort_values(["week", "n_occurrences", "keyword"], ascending=[True, False, True])
                    .groupby("week").head(AD_TOP_KEYWORDS).reset_index(drop=True))
    in_top = occurrences.merge(top_keywords[["week", "keyword"]], on=["week", "keyword"], how="inner")
    # 2-3. contexts of the top terms said in at least AD_MIN_REPETITION chunks of the block
    counts = (in_top.dropna(subset=["context"])
              .groupby(["week", "context"])["id"].nunique().rename("n_chunks").reset_index())
    ad_contexts = (counts[counts["n_chunks"] >= AD_MIN_REPETITION]
                   .sort_values(["week", "n_chunks"], ascending=[True, False]).reset_index(drop=True))
    # 4. an occurrence is an ad when its context is an ad context of any block of the period
    occurrences["is_ad"] = occurrences["context"].isin(ad_contexts["context"])
    occurrences["ad_context"] = occurrences["context"].where(occurrences["is_ad"])

    flags = occurrences.groupby("id", sort=False).agg(is_ad=("is_ad", "all"), ad_context=("ad_context", "first"))
    # a chunk without any occurrence found here (should not happen) is not an ad
    flags = flags.reindex(chunks["id"]).reset_index()
    flags["is_ad"] = flags["is_ad"].eq(True)
    return flags, top_keywords, ad_contexts


def write_ad_flags(con: duckdb.DuckDBPyConnection, postgres_db: str, schema: str, destination_table: str,
                   flags: pd.DataFrame) -> None:
    """Adds the columns is_ad and ad_context to the table if needed, then writes the flags of these ids."""
    con.execute(f"""CALL postgres_execute('{postgres_db}',
        'ALTER TABLE {schema}.{destination_table}
            ADD COLUMN IF NOT EXISTS is_ad BOOLEAN, ADD COLUMN IF NOT EXISTS ad_context VARCHAR')""")
    con.execute("CALL pg_clear_cache()")
    con.execute(f"""
        UPDATE {postgres_db}.{schema}.{destination_table} AS t
        SET is_ad = f.is_ad, ad_context = f.ad_context
        FROM flags AS f
        WHERE t.id = f.id
    """)


def flag_ads_in_table(con: duckdb.DuckDBPyConnection, dry_run: bool, postgres_db: str, schema: str,
                      destination_table: str, periods: list[dict], keywords: list[str]) -> None:
    """Flags the ads of every period of the table (all its rows: a resumed run recomputes the whole period)."""
    for period in periods:
        chunks = con.execute(f"""
            SELECT id, start, plaintext_normalized
            FROM {postgres_db}.{schema}.{destination_table}
            WHERE period = '{period['id']}'
        """).df()
        if chunks.empty:
            logging.info(f"[ADS] Period {period['id']}: no chunk in {destination_table}")
            continue
        n_days = (period["end"] - period["start"]).days
        if n_days % AD_WINDOW_DAYS:
            logging.warning(f"[ADS] Period {period['id']}: {n_days} days, its last block is shorter than "
                            f"{AD_WINDOW_DAYS} days and reaches {AD_MIN_REPETITION} repetitions less easily")
        flags, top_keywords, ad_contexts = flag_ads(chunks, period["start"], keywords)
        logging.info(f"[ADS] Period {period['id']}: top {AD_TOP_KEYWORDS} terms of each block of "
                     f"{AD_WINDOW_DAYS} days:\n" + top_keywords.to_string(index=False))
        logging.info(f"[ADS] Period {period['id']}: {int(flags['is_ad'].sum())} of {len(flags)} chunks are ads, "
                     f"{len(ad_contexts)} ad contexts:\n" + ad_contexts.to_string(index=False))
        if not dry_run:
            write_ad_flags(con, postgres_db, schema, destination_table, flags)
            logging.info(f"[ADS] Period {period['id']}: flags written to {destination_table}")
