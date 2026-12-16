### Functions only used by thematic_s3.py (the shared ones are in thematic_utils.py)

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
# timedelta that defines the range in which a s3 chunk is considered adjacent to a thematic chunk
GAP = timedelta(minutes=2, seconds=30)
# channel_name written differently by the Mediatree API in S3: {name in S3: name of public.keywords}, applied by
# read_day_from_s3 before deduplicating the chunks
S3_CHANNEL_NAMES = {"sudradio": "sud-radio"}


### S3 ###
def _configure_s3(con: duckdb.DuckDBPyConnection,
                  s3_endpoint_url: str, s3_region: str,
                  s3_access_key: str, s3_secret_key: str) -> None:
    endpoint = s3_endpoint_url.removeprefix("https://").removeprefix("http://")
    try:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(f"""
            SET s3_region='{s3_region}';
            SET s3_endpoint='{endpoint}';
            SET s3_access_key_id='{s3_access_key}';
            SET s3_secret_access_key='{s3_secret_key}';
            SET s3_url_style='path';
        """)
        logging.info("[S3] CONFIGURATION OK")

    except Exception as e:
        logging.error("[S3] CONFIGURATION ERROR:")
        logging.error(e)
        raise e


def read_day_from_s3(con: duckdb.DuckDBPyConnection, day: date, channels: list[str], country: str,
                     s3_bucket_name: str) -> pd.DataFrame:
    """Read parquet files for a specific day and channels: channel_name, start, plaintext.
    The bucket is hive partitioned ([country=/]year=/month=/day=/channel=): the partitions are read as columns.
    The day is written in the path (with day=*, DuckDB lists the whole bucket before pruning the partitions:
    minutes instead of seconds), the channels are filtered in the WHERE (only their files are read)."""
    country_prefix = "" if country == "france" else f"country={country}/"
    day_glob = (f"s3://{s3_bucket_name}/{country_prefix}"
                f"year={day.year}/month={day.month}/day={day.day}/channel=*/*.parquet")
    channels_sql = ", ".join("'" + c.replace("'", "''") + "'" for c in channels)
    try:
        try:
            df = con.sql(f"""
                SELECT channel, channel_name, start, plaintext
                FROM read_parquet('{day_glob}', hive_partitioning = true, union_by_name = true)
                WHERE channel IN ({channels_sql})
            """).df()
        except duckdb.IOException as e:
            if "No files found" in str(e):
                raise FileNotFoundError(f"No parquet found on S3 for {day}") from e
            raise
        # Channels without any chunk on that day (no file, or empty files)
        missing = [ch for ch in channels if ch not in set(df["channel"])]
        if missing:
            logging.warning(f"[S3] No S3 data for {day}: {', '.join(missing)}")
        df = df.drop(columns="channel")

        # channel names standardized before deduplicating (see S3_CHANNEL_NAMES)
        df["channel_name"] = df["channel_name"].replace(S3_CHANNEL_NAMES)

        if df.empty:
            logging.warning(f"[S3] No S3 chunks for {day}")
            raise FileNotFoundError(f"No S3 chunks for {day}")
        else:
            logging.info(f"[S3] {day}: {len(df)} chunks read from S3")

    except Exception as e:
        logging.error(f"[S3] ERROR READING S3 FOR {day}: {e}")
        raise e
    df = df.drop_duplicates(subset=["channel_name", "start"], keep="last").reset_index(drop=True)

    df["start"] = df["start"].dt.tz_convert("Europe/Paris")

    return df


### EXCLUSIONS ###
# An exclusion expression (e.g. "cessez le feu") is replaced by " # " in the normalized text before
# searching the terms again: a chunk whose terms only appear inside exclusions is dropped.
# " # " is not a space: no term can be formed by the words around the removed expression.


def mask_exclusions(text_normalized: str | None, exclusions_regex: str) -> str | None:
    """Replaces every exclusion of a normalized text by " # " (None stays None)."""
    if text_normalized is None:
        return None
    return re.sub(exclusions_regex, " # ", text_normalized)


def keywords_found(text_normalized: str, keywords_regex: str, exclusions_regex: str | None) -> str:
    """Distinct terms found outside the exclusions, sorted, separated by ','."""
    if exclusions_regex:
        text_normalized = mask_exclusions(text_normalized, exclusions_regex)
    return ",".join(sorted(set(re.findall(keywords_regex, text_normalized))))


def create_thematic_s3_table(con: duckdb.DuckDBPyConnection, dry_run: bool, destination_table: str,
                             postgres_db: str, schema: str, users_to_grant: list[str] | None = None) -> None:
    """Table of the thematic chunks: one row per chunk with its terms found, its text and its neighbours' cleaned of
    their ads, the texts as read in S3 (*_with_ads, the ads are found on them at each run) and is_ad (see ADS).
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
            plaintext_normalized_with_ads VARCHAR NOT NULL,
            plaintext_normalized_prev_with_ads VARCHAR,
            plaintext_normalized_next_with_ads VARCHAR,
            -- true: no term left in the chunk once its ads removed, false: a term left, NULL: ads not searched yet
            is_ad BOOLEAN,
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


# <unk>: word mediatree could not transcribe, removed from every text read in S3 (chunks and neighbours), the
# stored ones included, so that a text differs from its *_with_ads only by its ads: each one with the space after it,
# those that end the text with the space before them (the last one has no space after it)
UNK_REGEX = "( <unk>)+$|<unk>( |$)"


def normalize_without_unk_sql(col: str) -> str:
    """The duckdb expression that normalizes a text column (utils.normalize_sql) and removes its <unk>."""
    return f"regexp_replace({utils.normalize_sql(col)}, '{UNK_REGEX}', '', 'g')"


def find_thematic_chunks_and_adjacent(con: duckdb.DuckDBPyConnection, day: date, country_conf: dict,
                                      s3_bucket_name: str, keywords: list[str], exclusions: list[str],
                                      channel_titles: dict[str, str],
                                      is_margin: bool = False) -> tuple[pd.DataFrame, int]:
    """Thematic chunks of a day (core terms outside the exclusions), with the previous and the next chunk of the
    same channel (within GAP, None / NaT otherwise; the neighbours are not filtered by the terms), every text
    normalized and without <unk> (UNK_REGEX).
    A day of a period missing in S3 raises; a margin day (is_margin, see ADS) gives no chunk, with a warning.
    Returns the rows to ingest and the number of chunks dropped by the exclusions."""
    if not keywords:
        raise ValueError("keywords is empty")
    keywords_regex = utils.terms_to_regex(keywords)
    # the exclusions replaced by ' # ', as mask_exclusions
    outside_exclusions = (f"regexp_replace(plaintext_normalized, '{utils.terms_to_regex(exclusions)}', ' # ', 'g')"
                          if exclusions else "plaintext_normalized")
    try:
        # read by its name in the SQL below
        s3_day_df = read_day_from_s3(con, day, country_conf["channels"], country_conf["country"],  # noqa: F841
                                     s3_bucket_name)
    except FileNotFoundError:
        if not is_margin:
            raise
        logging.warning(f"[S3] Margin day {day} missing in S3: skipped, fewer repetitions to find the ads")
        return pd.DataFrame(), 0
    gap = f"INTERVAL '{int(GAP.total_seconds())} seconds'"
    chunks = con.sql(f"""
        WITH normalized AS (
            -- every chunk of the day, normalized with its neighbours taken
            -- before keeping the thematic ones
            SELECT channel_name, start, {normalize_without_unk_sql("plaintext")} AS plaintext_normalized,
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
            CASE WHEN start - start_prev <= {gap} THEN {normalize_without_unk_sql("plaintext_prev")} END
                AS plaintext_normalized_prev,
            CASE WHEN start_next - start <= {gap} THEN start_next END AS start_next,
            CASE WHEN start_next - start <= {gap} THEN {normalize_without_unk_sql("plaintext_next")} END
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
    a statement fails or if the table does not hold every chunk of the day after the insertion. The texts are
    written twice, as read in S3 (*_with_ads) and to be cleaned of their ads, with is_ad NULL (ads not removed yet).
    Returns the number of chunks of the day in the table."""
    n_expected = day_to_ingest_df["id"].nunique()
    # day_to_ingest_df is read by DuckDB from the local DataFrame of the same name
    con.begin()
    try:
        con.execute(f"""
            INSERT INTO {table} BY NAME
            SELECT *,
                plaintext_normalized AS plaintext_normalized_with_ads,
                plaintext_normalized_prev AS plaintext_normalized_prev_with_ads,
                plaintext_normalized_next AS plaintext_normalized_next_with_ads,
                NULL::BOOLEAN AS is_ad, now() AS created_at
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


def days_in_table(con: duckdb.DuckDBPyConnection, table: str) -> set[date]:
    """Days (Paris time) with at least one chunk in the table: the days already ingested, skipped by MODE=resume
    (a day is ingested whole or not at all, see ingest_day)."""
    rows = con.execute(f"SELECT DISTINCT CAST(start AT TIME ZONE 'Europe/Paris' AS DATE) FROM {table}").fetchall()
    return {row[0] for row in rows}


### ADS ###
# The S3 transcripts keep the ads. Home version of the stop words of the barometre (stop_word/main.py, no code
# reused), with its context of 79 characters (SUBSTRING(context, 0, 80)) and its thresholds, but with a context
# starting at every word instead of around its top terms only, on the period of the yaml plus AD_MARGIN_DAYS before
# and after it (a short period gives too few repetitions), week by week (week_nb: number of the week of 7 days from
# the start of this window, 0 for the first one):
# 1. the context of each word: the AD_CONTEXT_LENGTH characters from its first letter (ignored when shorter than
#    AD_MIN_LENGTH_CONTEXT, at the end of the text), taken on the normalized plaintext (without <unk>) of every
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
#    is kept with is_ad = true (the barometre would not keep it: the queries keep only the rows NOT is_ad); with
#    HIGH_RISK_OF_ADS, so is a chunk whose own text lost an ad, even with a term left.
# The texts as read in S3 stay in the table (*_with_ads): the ads are found again on them, and on the margins, at
# each run, for every period with new chunks (is_ad NULL), so that a resumed run gives the same table as a full one.
# The margins are never written to the table: read again in S3 at each run (find_thematic_chunks_and_adjacent,
# neighbours included), only kept in memory to find the ads; a margin day missing in S3 is logged and skipped.
# Nothing is written to the stop_word table of the barometre.
AD_CONTEXT_LENGTH = 79
AD_MIN_LENGTH_CONTEXT = 20
AD_MIN_REPETITION = 15
AD_WINDOW_DAYS = 7
AD_MARGIN_DAYS = 7
WORD_START = re.compile(r"\b\w")  # first letter of every word


def context_hash(context: str) -> int:
    """64-bit hash of a context: the same text always gives the same number (also from one run to another)."""
    return int.from_bytes(hashlib.blake2b(context.encode(), digest_size=8).digest(), "little", signed=True)


def word_contexts(text: str) -> list[tuple[int, int, int]]:
    """(start, end, hash) of the context of each word of a text: the AD_CONTEXT_LENGTH characters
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
            (h for text in texts for h in {h for _, _, h in word_contexts(text)}),
            dtype=np.int64)
        values, n_chunks = np.unique(hashes, return_counts=True)
        ad_hashes.update(values[n_chunks >= AD_MIN_REPETITION].tolist())
        # freed before the next week: only the hashes of the ads are kept
        del hashes, values, n_chunks
    return ad_hashes


def remove_ads(text: str, ad_hashes: set[int]) -> str:
    """Removes the ads from the text, reading its words from left to right (see ADS, 3.). The text is returned
    unchanged without any ad."""
    kept, end_of_removed = [], 0
    for start, end, h in word_contexts(text):
        if start >= end_of_removed and h in ad_hashes:
            kept.append(text[end_of_removed:start])
            end_of_removed = end
    return "".join(kept) + text[end_of_removed:]


TEXT_COLUMNS = ["plaintext_normalized", "plaintext_normalized_prev", "plaintext_normalized_next"]
CHUNK_COLUMNS = ["channel_name", "start", "start_prev", "start_next"] + TEXT_COLUMNS


def periods_with_new_chunks(con: duckdb.DuckDBPyConnection, table: str, periods: list[dict]) -> list[dict]:
    """Periods with chunks ingested since their ads were last removed (is_ad NULL): every row of these periods is
    recomputed by remove_ads_in_period."""
    return [p for p in periods if con.execute(f"""
        SELECT count(*) FROM {table}
        WHERE is_ad IS NULL
            AND start >= TIMESTAMP '{p['start']}' AT TIME ZONE 'Europe/Paris'
            AND start < TIMESTAMP '{p['end']}' AT TIME ZONE 'Europe/Paris'
    """).fetchone()[0]]


def read_margin_chunks(con: duckdb.DuckDBPyConnection, period: dict, country_conf: dict, s3_bucket_name: str,
                       keywords: list[str], exclusions: list[str], channel_titles: dict[str, str]) -> pd.DataFrame:
    """Thematic chunks of the AD_MARGIN_DAYS before and after the period, with their neighbours, read in S3 and
    only kept in memory (CHUNK_COLUMNS) to find the ads; a margin day missing in S3 is skipped."""
    margin = timedelta(days=AD_MARGIN_DAYS)
    days = [d + timedelta(days=i) for d in (period["start"] - margin, period["end"]) for i in range(AD_MARGIN_DAYS)]
    logging.info(f"[ADS] Period {period['id']}: reading its margins in S3 ({days[0]} to {days[AD_MARGIN_DAYS - 1]} "
                 f"and {days[AD_MARGIN_DAYS]} to {days[-1]})")
    frames = [find_thematic_chunks_and_adjacent(con, day, country_conf, s3_bucket_name, keywords, exclusions,
                                                channel_titles, is_margin=True)[0] for day in days]
    frames = [f[CHUNK_COLUMNS] for f in frames if not f.empty]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=CHUNK_COLUMNS)


def distinct_chunks(chunks: pd.DataFrame) -> pd.DataFrame:
    """Every distinct chunk (channel_name, start, plaintext_normalized) of chunks (CHUNK_COLUMNS): the chunks and
    their neighbours, a neighbour that is itself one of the chunks counted once."""
    columns = ["channel_name", "start", "plaintext_normalized"]
    return pd.concat([
        chunks[columns],
        chunks[["channel_name", "start_prev", "plaintext_normalized_prev"]].set_axis(columns, axis=1),
        chunks[["channel_name", "start_next", "plaintext_normalized_next"]].set_axis(columns, axis=1),
    ]).dropna(subset=["plaintext_normalized"]).drop_duplicates(subset=["channel_name", "start"])


def remove_ads_in_period(con: duckdb.DuckDBPyConnection, table: str, period: dict, margin_chunks: pd.DataFrame,
                         keywords: list[str], exclusions: list[str], high_risk_of_ads: bool = False) -> None:
    """Removes the ads of a period (see ADS), all its rows recomputed from their texts as read in S3:
    1. reads the rows of the period, 2. finds the ads on them and on the margin chunks (read_margin_chunks),
    3. cleans the texts of every row, recomputes keywords_found and is_ad, 4. writes the rows that changed.
    high_risk_of_ads: a chunk whose own text lost an ad is is_ad too, even with a term left (thematics whose ads
    are hard to remove whole, e.g. black friday)."""
    keywords_regex = utils.terms_to_regex(keywords)
    exclusions_regex = utils.terms_to_regex(exclusions) if exclusions else None
    with_ads_columns = [f"{col}_with_ads" for col in TEXT_COLUMNS]
    compared = TEXT_COLUMNS + ["keywords_found", "is_ad"]
    ### 1. Rows of the period: their texts as read in S3, and their current values
    rows = con.execute(f"""
        SELECT id, channel_name, start, start_prev, start_next, keywords_found, is_ad,
            {', '.join(TEXT_COLUMNS + with_ads_columns)}
        FROM {table}
        WHERE start >= TIMESTAMP '{period['start']}' AT TIME ZONE 'Europe/Paris'
            AND start < TIMESTAMP '{period['end']}' AT TIME ZONE 'Europe/Paris'
    """).df()
    if rows.empty:
        logging.info(f"[ADS] Period {period['id']}: no chunk in {table}")
        return
    n_days = (period["end"] - period["start"]).days
    if n_days % AD_WINDOW_DAYS:
        logging.warning(f"[ADS] Period {period['id']}: {n_days} days, its last week is shorter than "
                        f"{AD_WINDOW_DAYS} days and reaches {AD_MIN_REPETITION} repetitions less easily")

    ### 2. Ads found on every distinct chunk of the period (texts with ads) and of its margins
    period_chunks = rows[CHUNK_COLUMNS[:4] + with_ads_columns].set_axis(CHUNK_COLUMNS, axis=1)
    chunks = distinct_chunks(pd.concat([c for c in (period_chunks, margin_chunks) if not c.empty]))
    logging.info(f"[ADS] Period {period['id']}: counting the contexts of {len(chunks)} distinct chunks "
                 f"(period and margins, neighbours included) to find the ads")
    # first_day: start of the first week (week_nb 0), the first margin day
    ad_hashes = find_ad_hashes(chunks, period["start"] - timedelta(days=AD_MARGIN_DAYS))

    ### 3. Every row cleaned from its texts with ads (a missing neighbour stays None); keywords_found
    # recomputed on the chunk only, is_ad: no term left outside the exclusions (high_risk_of_ads: or an ad removed
    # from the chunk itself, its neighbours not counted)
    logging.info(f"[ADS] Period {period['id']}: removing {len(ad_hashes)} ad contexts from the {len(rows)} rows "
                 f"of the period and their neighbours")
    new = rows[["id"]].copy()
    for col in TEXT_COLUMNS:
        new[col] = rows[f"{col}_with_ads"].map(lambda t: remove_ads(t, ad_hashes) if isinstance(t, str) else t)
    new["keywords_found"] = new["plaintext_normalized"].map(
        lambda t: keywords_found(t, keywords_regex, exclusions_regex))
    new["is_ad"] = new["keywords_found"] == ""
    if high_risk_of_ads:
        new["is_ad"] |= new["plaintext_normalized"] != rows["plaintext_normalized_with_ads"]

    ### 4. Only the rows that changed are written (new ads, or is_ad NULL: not cleaned yet); to_update is read by
    # DuckDB from the local DataFrame of the same name
    to_update = new[(new[compared].astype(str) != rows[compared].astype(str)).any(axis=1)]
    if not to_update.empty:
        con.execute(f"""
            UPDATE {table} AS t
            SET plaintext_normalized = u.plaintext_normalized,
                plaintext_normalized_prev = u.plaintext_normalized_prev,
                plaintext_normalized_next = u.plaintext_normalized_next,
                keywords_found = u.keywords_found,
                is_ad = u.is_ad
            FROM to_update AS u
            WHERE t.id = u.id
        """)
    logging.info(f"[ADS] Period {period['id']}: {len(ad_hashes)} ad contexts, {len(to_update)} rows updated, "
                 f"{int(new['is_ad'].sum())} rows is_ad (no term left without the ads"
                 f"{', or an ad removed from the chunk: HIGH_RISK_OF_ADS' if high_risk_of_ads else ''})")


### CHECKING RESULTS
def check_thematic_s3(con: duckdb.DuckDBPyConnection, table: str, dry_run: bool,
                      n_excluded: int = 0) -> pd.DataFrame | None:
    """Per channel report on the whole destination table (every run, resumed ones included):
    - n_chunks: rows of the table, n_is_ad: rows without any term left once the ads removed (left out by the queries),
      n_kept: the other ones (is_ad false)
    - n_ad_removed: kept rows whose own text lost an ad (plaintext_normalized differs from the text read in S3)
    - missing_prev / missing_next: kept rows without previous / next chunk plaintext (no S3 chunk within gap, program
      edges included), pct_missing_adj out of the 2 sides of every kept row
    n_excluded (chunks of this run dropped by the exclusions) is logged with the totals; the table report is skipped
    in dry run (returns None)"""
    if dry_run:
        logging.info(f"[CHECK] DRY_RUN: nothing ingested, no check on {table}")
        return None
    report = con.sql(f"""
        WITH per_channel AS (
            SELECT channel_name,
                count(*) AS n_chunks,
                count(*) FILTER (WHERE is_ad) AS n_is_ad,
                count(*) FILTER (WHERE NOT is_ad) AS n_kept,
                count(*) FILTER (WHERE NOT is_ad AND plaintext_normalized <> plaintext_normalized_with_ads)
                    AS n_ad_removed,
                count(*) FILTER (WHERE NOT is_ad AND plaintext_normalized_prev IS NULL) AS missing_prev,
                count(*) FILTER (WHERE NOT is_ad AND plaintext_normalized_next IS NULL) AS missing_next
            FROM {table}
            GROUP BY channel_name
        )
        SELECT *, round(100.0 * (missing_prev + missing_next) / nullif(2 * n_kept, 0), 2) AS pct_missing_adj
        FROM per_channel
        ORDER BY n_chunks DESC, channel_name
    """).df()
    total = report.drop(columns=["channel_name", "pct_missing_adj"]).sum()
    pct_total = round(100 * (total["missing_prev"] + total["missing_next"]) / (2 * total["n_kept"]), 2) \
        if total["n_kept"] else None
    logging.info(
        f"[CHECK] {table}: {total['n_chunks']} thematic chunks on {len(report)} channels\n"
        f"is_ad, no term left once the ads removed, or with HIGH_RISK_OF_ADS an ad removed from the chunk "
        f"(left out by the queries): {total['n_is_ad']}\n"
        f"kept: {total['n_kept']}, of which {total['n_ad_removed']} lost an ad in their own text\n"
        f"kept chunks without neighbour plaintext: {total['missing_prev']} before, {total['missing_next']} after "
        f"({pct_total} % of the sides), program edges included\n"
        f"thematic chunks dropped, keywords only inside exclusions (this run): {n_excluded}"
    )
    logging.info(f"[CHECK] per channel:\n{report.to_string(index=False)}")
    return report