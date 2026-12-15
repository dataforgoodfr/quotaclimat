### Functions only used by thematic_s3.py (the ones shared with thematic_keywords.py are in thematic_utils.py)

import hashlib
import logging
import re
from datetime import date, timedelta

import duckdb
import numpy as np
import pandas as pd

import quotaclimat.data_processing.thematic_extracts.thematic_utils as utils
from quotaclimat.data_processing.mediatree.i8n.country import BELGIUM, BELGIUM_FLANDERS, FRANCE

# channel titles of each country (the S3 transcripts only have channel_name)
CHANNEL_TITLES = {"france": FRANCE.titles, "belgiumfr": BELGIUM.titles, "belgiumnl": BELGIUM_FLANDERS.titles}


def create_thematic_s3_table(con: duckdb.DuckDBPyConnection, dry_run: bool, destination_table: str,
                             postgres_db: str, schema: str, users_to_grant: list[str] | None = None) -> None:
    """Same table as thematic_keywords_utils.create_thematic_keywords_table, without themes (only known in public.keywords).
    The database is already attached by configure_barometre_source."""
    if dry_run:
        return
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {postgres_db}.{schema}.{destination_table} (
            id VARCHAR NOT NULL,
            channel_name VARCHAR NOT NULL,
            channel_title VARCHAR,
            period VARCHAR NOT NULL,
            start TIMESTAMPTZ NOT NULL,
            keywords_found VARCHAR,
            plaintext_normalized VARCHAR NOT NULL,
            plaintext_normalized_prev VARCHAR,
            plaintext_normalized_next VARCHAR,
            start_prev TIMESTAMPTZ,
            start_next TIMESTAMPTZ,
            country VARCHAR NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (id)
        )
    """)
    logging.info(f"[{destination_table}] TABLE CREATED OR ALREADY EXISTED")
    if users_to_grant:
        con.execute(f"CALL postgres_execute('{postgres_db}', "
                    f"'GRANT SELECT ON {schema}.{destination_table} TO {', '.join(users_to_grant)}')")
        logging.info(f"[{destination_table}] SELECT GRANTED TO {', '.join(users_to_grant)}")


def find_thematic_chunks_and_adjacent(con: duckdb.DuckDBPyConnection, day: date, country_conf: dict,
                                      s3_bucket_name: str, keywords: list[str], exclusions: list[str],
                                      channel_titles: dict[str, str],
                                      is_margin: bool = False) -> tuple[pd.DataFrame, int]:
    """Thematic chunks of a day (core terms outside the exclusions), with the previous and the next chunk of the
    same channel (within GAP, None / NaT otherwise; the neighbours are not filtered by the terms).
    A day of a period missing in S3 raises; a margin day (is_margin, see ADS) gives no chunk, with a warning.
    Returns the rows to ingest and the number of chunks dropped by the exclusions."""
    if not keywords:
        raise ValueError("keywords is empty")
    keywords_regex = utils.terms_to_regex(keywords)
    # the exclusions replaced by ' # ', as utils.mask_exclusions
    outside_exclusions = (f"regexp_replace(plaintext_normalized, '{utils.terms_to_regex(exclusions)}', ' # ', 'g')"
                          if exclusions else "plaintext_normalized")
    try:
        # read by its name in the SQL below
        s3_day_df = utils.read_day_from_s3(con, day, country_conf["channels"], country_conf["country"],  # noqa: F841
                                           s3_bucket_name)
    except FileNotFoundError:
        if not is_margin:
            raise
        logging.warning(f"[S3] Margin day {day} missing in S3: skipped, fewer repetitions to find the ads")
        return pd.DataFrame(), 0
    gap = f"INTERVAL '{int(utils.GAP.total_seconds())} seconds'"
    chunks = con.sql(f"""
        WITH normalized AS (
            -- every chunk of the day, normalized with its neighbours taken
            -- before keeping the thematic ones
            SELECT channel_name, start, {utils.normalize_sql("plaintext")} AS plaintext_normalized,
                LAG(start) OVER w AS start_prev, LAG(plaintext) OVER w AS plaintext_prev,
                LEAD(start) OVER w AS start_next, LEAD(plaintext) OVER w AS plaintext_next
            FROM s3_day_df
            WINDOW w AS (PARTITION BY channel_name ORDER BY start)
        ), with_core_term AS (
            -- chunks with a core term, exclusions included; exclusions masked by ' # '
            SELECT *, {outside_exclusions} AS text_outside_exclusions
            FROM normalized
            WHERE regexp_matches(plaintext_normalized, '{keywords_regex}')
        )
        SELECT
            -- same id as public.keywords: sha256 of str(start in UTC) + channel_name
            sha256(strftime(start AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M:%S') || '+00:00' || channel_name) AS id,
            channel_name, start, plaintext_normalized,
            -- false: core terms only inside exclusions, the chunk is dropped
            regexp_matches(text_outside_exclusions, '{keywords_regex}') AS outside_exclusions,
            -- distinct core terms outside the exclusions, sorted, separated by ','
            array_to_string(list_sort(list_distinct(
                regexp_extract_all(text_outside_exclusions, '{keywords_regex}'))), ',') AS keywords_found,
            -- a neighbour further than GAP is not adjacent
            CASE WHEN start - start_prev <= {gap} THEN start_prev END AS start_prev,
            CASE WHEN start - start_prev <= {gap} THEN {utils.normalize_sql("plaintext_prev")} END
                AS plaintext_normalized_prev,
            CASE WHEN start_next - start <= {gap} THEN start_next END AS start_next,
            CASE WHEN start_next - start <= {gap} THEN {utils.normalize_sql("plaintext_next")} END
                AS plaintext_normalized_next
        FROM with_core_term
    """).df()
    n_excluded = int((~chunks["outside_exclusions"]).sum())
    chunks = chunks[chunks["outside_exclusions"]].drop(columns="outside_exclusions")
    # Legacy name, as in read_barometre_keywords
    chunks["channel_title"] = chunks["channel_name"].map(channel_titles).replace("France Info", "France Info TV")
    return chunks, n_excluded


def ingest_day(con: duckdb.DuckDBPyConnection, day_to_ingest_df: pd.DataFrame, day: date, table: str) -> int:
    """Inserts the chunks of a day in the table (rows already present ignored), in one transaction, rolled back if
    a statement fails or if the table does not hold every chunk of the day after the insertion.
    Returns the number of chunks of the day in the table."""
    n_expected = day_to_ingest_df["id"].nunique()
    # day_to_ingest_df is read by DuckDB from the local DataFrame of the same name
    con.begin()
    try:
        con.execute(f"""
            INSERT INTO {table} BY NAME
            SELECT *, now() AS created_at
            FROM day_to_ingest_df
            ON CONFLICT (id) DO NOTHING
        """)
        n_in_table = con.execute(f"""
            SELECT count(*) FROM {table}
            WHERE start >= TIMESTAMP '{day}' AT TIME ZONE 'Europe/Paris'
                AND start <  TIMESTAMP '{day + timedelta(days=1)}' AT TIME ZONE 'Europe/Paris'
                AND id IN (SELECT id FROM day_to_ingest_df)
        """).fetchone()[0]
        if n_in_table != n_expected:
            raise RuntimeError(f"{day}: {n_in_table} chunks found in the table after ingestion, {n_expected} expected")
        con.commit()
    except Exception:
        con.rollback()
        raise
    return n_in_table


### ADS ###
# The S3 transcripts keep the ads. Home version of the stop words of the barometre (stop_word/main.py, no code
# reused), with its context of 79 characters (SUBSTRING(context, 0, 80)) and its thresholds, but with a context
# starting at every word instead of around its top terms only, on the period of the yaml plus AD_MARGIN_DAYS before
# and after it (a short period gives too few repetitions), week by week (week_nb: number of the week of 7 days from
# the start of this window, 0 for the first one):
# 1. the context of each word: the AD_CONTEXT_LENGTH characters from its first letter (ignored when shorter than
#    AD_MIN_LENGTH_CONTEXT, at the end of the text), taken on the normalized plaintext without <unk> of every
#    distinct chunk of the week: the thematic chunks of the period and of its margins, and their neighbours (a
#    neighbour that is a thematic chunk is counted once). Each context is kept as a 64-bit hash, not as text: a
#    week of every chunk would take gigabytes of text (one context per word, each character in about 14 of them);
# 2. a context said in at least AD_MIN_REPETITION chunks of a week, on all channels together (15, as the
#    barometre), is an ad in the whole period (the barometre removes a stop word only from the days imported after
#    it is found: no ad of the last week would be removed);
# 3. the ads are removed from plaintext_normalized and from the neighbours, reading the words from left to right:
#    the first word whose context is an ad has this context removed and the reading goes on after it, so a context
#    is removed whole or not at all, as a stop word; the rest of a long ad is removed only if one of its own
#    contexts is an ad too. keywords_found is recomputed and a chunk without any term left outside the exclusions
#    is deleted, as the barometre.
# The margins are read and ingested as the periods (find_thematic_chunks_and_adjacent, neighbours included), used
# to find the ads, then deleted, except the chunks inside a period of the yaml; a margin day missing in S3 is
# logged and skipped.
# Nothing is written to the stop_word table of the barometre.
AD_CONTEXT_LENGTH = 79
AD_MIN_LENGTH_CONTEXT = 20
AD_MIN_REPETITION = 15
AD_WINDOW_DAYS = 7
AD_MARGIN_DAYS = 7
WORD_START = re.compile(r"\b\w")  # first letter of every word
# as detect_keywords.MEDIATREE_TRANSCRIPTION_PROBLEM (not imported: it loads spacy and modin)
MEDIATREE_TRANSCRIPTION_PROBLEM = "<unk> "


def context_hash(context: str) -> int:
    """64-bit hash of a context: the same text always gives the same number (also from one run to another)."""
    return int.from_bytes(hashlib.blake2b(context.encode(), digest_size=8).digest(), "little", signed=True)


def word_contexts(text: str) -> list[tuple[int, int, int]]:
    """(start, end, hash) of the context of each word of a text without <unk>: the AD_CONTEXT_LENGTH characters
    from its first letter, ignored when shorter than AD_MIN_LENGTH_CONTEXT (end of the text)."""
    contexts = []
    for match in WORD_START.finditer(text):
        context = text[match.start():match.start() + AD_CONTEXT_LENGTH].strip()
        if len(context) >= AD_MIN_LENGTH_CONTEXT:
            contexts.append((match.start(), match.start() + len(context), context_hash(context)))
    return contexts


def find_ad_hashes(chunks: pd.DataFrame, first_day: date) -> set[int]:
    """chunks: start (Paris time), plaintext_normalized, one row per distinct chunk.
    Returns the hashes of the contexts said in at least AD_MIN_REPETITION chunks of a week."""
    week_nb = chunks["start"].map(lambda s: (s.date() - first_day).days // AD_WINDOW_DAYS)
    ad_hashes = set()
    for _, texts in chunks["plaintext_normalized"].groupby(week_nb):
        # each chunk adds each of its contexts once: the number of copies of a hash is its number of chunks
        hashes = np.fromiter(
            (h for text in texts
             for h in {h for _, _, h in word_contexts(text.replace(MEDIATREE_TRANSCRIPTION_PROBLEM, ""))}),
            dtype=np.int64)
        values, n_chunks = np.unique(hashes, return_counts=True)
        ad_hashes.update(values[n_chunks >= AD_MIN_REPETITION].tolist())
        # freed before the next week: only the hashes of the ads are kept
        del hashes, values, n_chunks
    return ad_hashes


def remove_ads(text_normalized: str, ad_hashes: set[int]) -> str:
    """Removes the ads from the text, reading its words from left to right (see ADS, 3.). The text is returned
    unchanged without any ad, otherwise without its <unk> tokens too (the contexts are taken without them)."""
    text = text_normalized.replace(MEDIATREE_TRANSCRIPTION_PROBLEM, "")
    kept, end_of_removed = [], 0
    for start, end, h in word_contexts(text):
        if start >= end_of_removed and h in ad_hashes:
            kept.append(text[end_of_removed:start])
            end_of_removed = end
    if not kept:
        return text_normalized
    return "".join(kept) + text[end_of_removed:]


def remove_ads_in_table(con: duckdb.DuckDBPyConnection, postgres_db: str, schema: str, destination_table: str,
                        periods: list[dict], keywords: list[str], exclusions: list[str]) -> None:
    """Removes the ads of every period of the table, then the margins outside every period of the yaml.
    For each period: 1. reads from the table the chunks of the period and its margins, with their neighbours,
    2. finds the ad contexts on all of them, 3. removes these contexts from the texts of the table,
    4. updates the rows with an ad, deletes the ones without any term left.
    Then 5. deletes the margin chunks, except the ones inside a period of the yaml."""
    table = f"{postgres_db}.{schema}.{destination_table}"
    keywords_regex = utils.terms_to_regex(keywords)
    exclusions_regex = utils.terms_to_regex(exclusions) if exclusions else None #to clean up keywords found
    columns = ["channel_name", "start", "plaintext_normalized"]
    text_columns = ["plaintext_normalized", "plaintext_normalized_prev", "plaintext_normalized_next"]
    for period in periods:
        ### 1. Chunks of the period and its margins (by their start: a margin day inside another period
        # keeps the id of that period), with their neighbours
        # first_day: start of the first week (week_nb 0)
        first_day = period["start"] - timedelta(days=AD_MARGIN_DAYS)
        last_day = period["end"] + timedelta(days=AD_MARGIN_DAYS)  # excluded
        chunks = con.execute(f"""
            SELECT id, channel_name, start, start_prev, start_next, {', '.join(text_columns)}
            FROM {table}
            WHERE start >= TIMESTAMP '{first_day}' AT TIME ZONE 'Europe/Paris'
                AND start < TIMESTAMP '{last_day}' AT TIME ZONE 'Europe/Paris'
        """).df()
        if chunks.empty:
            logging.info(f"[ADS] Period {period['id']}: no chunk in {destination_table}")
            continue
        n_days = (period["end"] - period["start"]).days
        if n_days % AD_WINDOW_DAYS:
            logging.warning(f"[ADS] Period {period['id']}: {n_days} days, its last week is shorter than "
                            f"{AD_WINDOW_DAYS} days and reaches {AD_MIN_REPETITION} repetitions less easily")

        ### 2. Ads found on every distinct chunk once: the thematic chunks (margins included) and their
        # neighbours (a neighbour can itself be a thematic chunk), all as (channel_name, start, text)
        distinct_chunks = pd.concat([
            chunks[columns],
            chunks[["channel_name", "start_prev", "plaintext_normalized_prev"]].set_axis(columns, axis=1),
            chunks[["channel_name", "start_next", "plaintext_normalized_next"]].set_axis(columns, axis=1),
        ]).dropna(subset=["plaintext_normalized"]).drop_duplicates(subset=["channel_name", "start"])
        # a context that is an ad in one week is removed from the whole period
        ad_hashes = find_ad_hashes(distinct_chunks, first_day)
        logging.info(f"[ADS] Period {period['id']}: {len(ad_hashes)} ad contexts")

        ### 3. Texts of the table without the ads
        # the chunk and its neighbours without the ads (a missing neighbour stays None)
        cleaned = chunks[["id"] + text_columns].copy()
        for col in text_columns:
            cleaned[col] = cleaned[col].map(lambda t: remove_ads(t, ad_hashes) if isinstance(t, str) else t)
        # only the rows where an ad was removed from the chunk or one of its neighbours, are written
        changed = (cleaned[text_columns].fillna("") != chunks[text_columns].fillna("")).any(axis=1)
        # keywords_found recomputed on the chunk without its ads (the neighbours do not count)
        with_ads = cleaned[changed].assign(keywords_found=lambda d: d["plaintext_normalized"].map(
            lambda t: utils.keywords_found(t, keywords_regex, exclusions_regex)))
        # a chunk without any term left outside the exclusions is deleted, as the barometre would not keep it
        to_update = with_ads[with_ads["keywords_found"] != ""]
        to_delete = with_ads[with_ads["keywords_found"] == ""]

        ### 4. Writing, in one transaction per period (nothing written if one statement fails)
        # to_update and to_delete are read by DuckDB from the local DataFrames of the same name
        con.begin()
        try:
            if not to_update.empty:
                con.execute(f"""
                    UPDATE {table} AS t
                    SET plaintext_normalized = u.plaintext_normalized,
                        plaintext_normalized_prev = u.plaintext_normalized_prev,
                        plaintext_normalized_next = u.plaintext_normalized_next,
                        keywords_found = u.keywords_found
                    FROM to_update AS u
                    WHERE t.id = u.id
                """)
            if not to_delete.empty:
                con.execute(f"DELETE FROM {table} WHERE id IN (SELECT id FROM to_delete)")
            con.commit()
        except Exception:
            con.rollback()
            raise

    ### 5. Margins deleted, except the chunks inside a period of the yaml
    in_a_period = " OR ".join(
        f"(start >= TIMESTAMP '{p['start']}' AT TIME ZONE 'Europe/Paris' "
        f"AND start < TIMESTAMP '{p['end']}' AT TIME ZONE 'Europe/Paris')"
        for p in periods)
    n_margins = con.execute(f"SELECT count(*) FROM {table} WHERE NOT ({in_a_period})").fetchone()[0]
    con.execute(f"DELETE FROM {table} WHERE NOT ({in_a_period})")
    logging.info(f"[ADS] {n_margins} margin chunks deleted")