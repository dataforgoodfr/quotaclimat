import logging
from datetime import date, timedelta

import duckdb
import pandas as pd
import re
import yaml

from quotaclimat.data_processing.mediatree.i8n.country import BELGIUM, BELGIUM_FLANDERS, FRANCE

### AUDIOVISUAL JOBS (thematic_keywords.py and thematic_s3.py) ###
# timedelta that defines the range in which a s3 chunk is considered adjacent to a thematic chunk
GAP = timedelta(minutes=2, seconds=30)
DESTINATION_SCHEMA = "thematic_extracts"
# Postgres users granted SELECT on the destination table at its creation (quoted: names contain hyphens)
USERS_TO_GRANT = ['"climateguard-reader-user"', '"metabase-analytics-prod"']

# key: COUNTRY env variable of the jobs and periodes key in thematic_jobs_config.yml
# - country: value of the country column in public.keywords and of the country partition in s3
# - country_short: suffix of the destination table name
# - language: keywords key in thematic_jobs_config.yml
# - channels: channels to scan in public.keywords
COUNTRIES = {
    "france": {"country": "france", "country_short": "fr", "language": "french", 
                "channels": FRANCE.channels},  # d8 (C8) excluded
    # LN24, LATROIS and CANALZ are legacy channels
    "belgiumfr": {"country": "belgium", "country_short": "befr", "language": "french",
                  "channels": [c for c in BELGIUM.channels if c not in ("LN24", "LATROIS", "CANALZ")]},
    "belgiumnl": {"country": "belgium", "country_short": "benl", "language": "dutch",
                  "channels": BELGIUM_FLANDERS.channels + ["atv", "tvl"]},
}

POSTGRES_MAX_IDENTIFIER_BYTES = 63
# audiovisuel_s3: thematic_s3.py, chunks searched in the S3 transcripts instead of public.keywords
MEDIA_TYPE_SHORT = {"audiovisuel": "keywords", "presse": "articles", "audiovisuel_s3": "s3"}
# format produced by make_destination_table_name: only these tables can be cleared
DESTINATION_TABLE_PATTERN = (
    r"[a-z0-9_]+_(?:" + "|".join(MEDIA_TYPE_SHORT.values()) + r")_[a-z]+"
)


### TEXT NORMALIZATION ###
# lower, œ/æ -> oe/ae, French accents -> plain letter, apostrophes and hyphen -> space.
# normalize_text (python, for keywords) and normalize_sql (duckdb, for texts) must stay identical.
ACCENTS_FROM, ACCENTS_TO = "àâäéèêëîïôöùûüÿç", "aaaeeeeiioouuuyc"
SEPARATORS = "'’‘‛ʼʹ´`′＇-"

def normalize_text(s: str) -> str:
    """Normalizes a python string (keywords, keywords plaintext). None stays None, as in normalize_sql."""
    if s is None:
        return None
    s = s.lower().replace("œ", "oe").replace("æ", "ae").translate(str.maketrans(ACCENTS_FROM, ACCENTS_TO))
    return re.sub(f"[{SEPARATORS}]", " ", s)


def normalize_sql(col: str) -> str:
    """Returns the duckdb expression that normalizes a text column (NULL stays NULL)."""
    separators_sql = SEPARATORS.replace("'", "''")
    return f"""regexp_replace(
                        translate(
                            replace(replace(lower({col}), 'œ', 'oe'), 'æ', 'ae'),
                            '{ACCENTS_FROM}',
                            '{ACCENTS_TO}'
                        ),
                        '[{separators_sql}]', ' ', 'g'
                    )"""


def terms_to_regex(expressions: list[str]) -> str:
    """Turns the terms of a yaml list into a regex."""
    normalized = {normalize_text(e) for e in expressions}
    # special characters of regex searched as is: "c.o.p" must not match "cxoxp"
    escaped = [re.sub(r"([.^$*+?()\[\]{}|\\])", r"\\\1", e) for e in normalized]
    # longest first: the regex keeps the first term that matches, "crue" would hide "crue centennale"
    escaped = sorted(escaped, key=lambda e: (-len(e), e))
    return r"(?i)\b(?:" + "|".join(escaped) + r")\b"


### EXCLUSIONS ###
# An exclusion expression (e.g. "cessez le feu") is replaced by " # " in the normalized text before
# searching the keywords again: a chunk or an article whose keywords only appear inside exclusions is dropped.
# " # " is not a space: no keyword can be formed by the words around the removed expression.


def mask_exclusions(text_normalized: str | None, exclusions_regex: str) -> str | None:
    """Replaces every exclusion of a normalized text by " # " (None stays None)."""
    if text_normalized is None:
        return None
    return re.sub(exclusions_regex, " # ", text_normalized)


def has_keyword_outside_exclusions(text: str | None, keywords_regex: str, exclusions_regex: str | None) -> bool:
    """Keep or not: True if a keyword is still found once the exclusions are masked in the normalized text.
    A text without any exclusion is kept as is (a chunk of public.keywords can be found by another form
    of the keyword, e.g. "crues" for "crue")."""
    text = normalize_text(text)
    if text is None or not exclusions_regex or not re.search(exclusions_regex, text):
        return True
    return bool(re.search(keywords_regex, mask_exclusions(text, exclusions_regex)))


def keywords_found(text_normalized: str, keywords_regex: str, exclusions_regex: str | None) -> str:
    """Distinct keywords found outside the exclusions, sorted, separated by ','."""
    if exclusions_regex:
        text_normalized = mask_exclusions(text_normalized, exclusions_regex)
    return ",".join(sorted(set(re.findall(keywords_regex, text_normalized))))


### YAML CONFIG ###
### CORE TERMS ###
def get_core_terms(yml_file: str, thematic: str, language: str) -> list[str]:
    """Returns the core terms of a thematic, as declared under [thematic]["keywords"][language]["core_terms"]
    (read by thematic_keywords.py, thematic_articles.py and thematic_s3.py)."""
    with open(yml_file, "r", encoding="utf-8") as f:
        kw = yaml.safe_load(f)
        
    if kw is None:
        raise ValueError(f"Empty file : {yml_file}")
    if thematic not in kw:
        raise KeyError(
            f"Missing theme '{thematic}' {yml_file}. "
            f"Available keys : {list(kw.keys())}"
        )
    keywords_by_language = kw[thematic].get("keywords") or {}
    if language not in keywords_by_language:
        raise KeyError(
            f"Missing language '{language}' in '{thematic}' / keywords {yml_file}. "
            f"Available keys : {list(keywords_by_language.keys())}"
        )
    if "core_terms" not in (keywords_by_language[language] or {}):
        raise KeyError(
            f"Missing 'core_terms' in '{thematic}' / keywords / '{language}' {yml_file}. "
            f"Available keys : {list((keywords_by_language[language] or {}).keys())}"
        )
    return keywords_by_language[language]["core_terms"]

### EXCLUSIONS ###
def get_exclusions(yml_file: str, thematic: str, language: str) -> list[str]:
    """Returns [thematic]["keywords"][language]["exclusions"], optional: [] without it."""
    with open(yml_file, "r", encoding="utf-8") as f:
        exclusions = yaml.safe_load(f)[thematic]["keywords"][language].get("exclusions") or []
    if not isinstance(exclusions, list) or not all(isinstance(e, str) for e in exclusions):
        raise ValueError(f"Exclusions of '{thematic}' / '{language}' must be a list of terms")
    return exclusions


### SCOPE ###
# job allowed to run a thematic: ome (terms of the OME dictionary) for thematic_keywords.py and
# thematic_articles.py, s3 for thematic_s3.py
SCOPES = ("ome", "s3")

def get_scope(yml_file: str, thematic: str) -> str:
    """Returns [thematic]["scope"], raises if it is not one of SCOPES."""
    with open(yml_file, "r", encoding="utf-8") as f:
        scope = yaml.safe_load(f)[thematic].get("scope")
    if scope not in SCOPES:
        raise ValueError(f"Scope of '{thematic}' must be one of {list(SCOPES)}, got: {scope!r}")
    return scope


### PERIODS ###
PERIOD_KEYS = {"id", "start", "end"}

def get_periods(yml_file: str, thematic: str, country: str) -> list[dict]:
    """Returns the periods of a thematic for a country, as declared under
    [thematic]["periodes"][country]: a list of {"id": str, "start": date, "end": date}.

    Raises if a period has missing or extra keys, an id outside [a-z0-9_], start >= end (end is excluded)
    or if two periods overlap (a chunk or an article can only belong to one period).
    """
    with open(yml_file, "r", encoding="utf-8") as f:
        kw = yaml.safe_load(f)

    if kw is None:
        raise ValueError(f"Empty file : {yml_file}")
    if thematic not in kw:
        raise KeyError(
            f"Missing theme '{thematic}' {yml_file}. "
            f"Available keys : {list(kw.keys())}"
        )
    periods_by_country = kw[thematic].get("periodes") or {}
    if country not in periods_by_country:
        raise KeyError(
            f"No periods for '{thematic}' / '{country}' in {yml_file}. "
            f"Available countries : {list(periods_by_country.keys())}"
        )
    periods = periods_by_country[country]
    if not periods:
        raise ValueError(f"Empty period list for '{thematic}' / '{country}' in {yml_file}")

    for p in periods:
        if not isinstance(p, dict) or set(p) != PERIOD_KEYS:
            raise ValueError(f"Period {p} of '{thematic}' / '{country}' must have exactly the keys {sorted(PERIOD_KEYS)}")
        if not re.fullmatch(r"[a-z0-9_]+", str(p["id"])):
            raise ValueError(f"Invalid period id '{p['id']}': only [a-z0-9_] allowed")
        if p["start"] >= p["end"]:
            raise ValueError(f"Period '{p['id']}': start {p['start']} is not before end {p['end']}")

    # end is excluded: a period may start on the end of the previous one
    by_start = sorted(periods, key=lambda p: p["start"])
    for prev, p in zip(by_start, by_start[1:]):
        if p["start"] < prev["end"]:
            raise ValueError(f"Periods '{prev['id']}' and '{p['id']}' of '{thematic}' / '{country}' overlap")
    return periods

    
### SOURCE ###
def configure_barometre_source(con: duckdb.DuckDBPyConnection, source_table: str,
                               postgres_user: str, postgres_password: str, 
                               postgres_host: str, postgres_port: str, 
                               postgres_db: str, use_ctid_scan: bool = True) -> None:
    """Attach the Barometre database (once: serves both as source and destination).

    use_ctid_scan=False: by default duckdb splits a Postgres scan into ctid ranges of
    pg_pages_per_task pages, so a filtered read goes through every page of the table and
    Postgres cannot use an index on the filtered column. Without it, duckdb sends one query
    with the filters, which uses the index (scan on one connection only)."""
    barometre_dsn=f"postgresql://{postgres_user}:{postgres_password}@{postgres_host}:{postgres_port}/{postgres_db}"
    try:
        # Install and load the Postgres extension for DuckDB
        con.execute("INSTALL postgres; LOAD postgres;")
        if not use_ctid_scan:
            con.execute("SET pg_use_ctid_scan = false")
        con.execute(f"ATTACH '{barometre_dsn}' AS {postgres_db} (TYPE POSTGRES);")
        logging.info(f"[{source_table}] CONNECTION OK")

    except Exception as e:
        logging.error(f"[{source_table}] CONNECTION ERROR:")
        logging.error(e)
        raise e
    
    
def clear_destination_table(con, dry_run, destination_table, postgres_db, schema):
    """Empties the destination table (MODE=reset only). The table must already exist and its name
    must match the make_destination_table_name format, so that no other table can be cleared."""
    if not re.fullmatch(DESTINATION_TABLE_PATTERN, destination_table):
        raise ValueError(
            f"Refusing to clear '{destination_table}': name does not match {DESTINATION_TABLE_PATTERN}"
        )
    try:
        if dry_run:
            logging.warning(f"[{destination_table}] DRY_RUN: table would be cleared")
            return
        n_before = con.execute(
            f"SELECT count(*) FROM {postgres_db}.{schema}.{destination_table}"
        ).fetchone()[0]

        con.execute(f"DELETE FROM {postgres_db}.{schema}.{destination_table}")

        logging.warning(f"[{destination_table}] CLEARED: {n_before} rows deleted")

    except Exception as e:
        logging.error(f"[{destination_table}] ERROR CLEARING:")
        logging.error(e)
        raise
    
    
def destination_table_exists(con: duckdb.DuckDBPyConnection,
                             destination_table: str,
                             postgres_db: str, schema: str) -> bool:
    """Returns True if the destination table exists in the attached database."""
    n = con.execute("""
        SELECT count(*)
        FROM information_schema.tables
        WHERE table_catalog = ?
          AND table_schema = ?
          AND table_name = ?
    """, [postgres_db, schema, destination_table]).fetchone()[0]

    return n > 0


def make_destination_table_name(thematic: str, media_type: str,  country_short: str) -> str:
    """{thematic}_{media_type_code}_{country}, e.g. incendies_keywords_fr: one table gathers
    all the periods of the thematic (column period).
    Raises instead of letting Postgres silently truncate a name over 63 bytes."""

    if media_type not in MEDIA_TYPE_SHORT:
        raise ValueError(f"Media type not in {MEDIA_TYPE_SHORT.keys()}")

    table_name = f"{thematic}_{MEDIA_TYPE_SHORT[media_type]}_{country_short}"
    if not re.fullmatch(r"[a-z0-9_]+", table_name):
        raise ValueError(f"Invalid table name '{table_name}': only [a-z0-9_] allowed")
    n_bytes = len(table_name.encode("utf-8"))
    if n_bytes > POSTGRES_MAX_IDENTIFIER_BYTES:
        raise ValueError(
            f"Table name '{table_name}' is {n_bytes} bytes, Postgres max is {POSTGRES_MAX_IDENTIFIER_BYTES}"
        )
    return table_name


### DESTINATION ### 
def get_max_start_from_thematic_keywords(con: duckdb.DuckDBPyConnection, 
                                        postgres_db: str, 
                                        destination_table: str,
                                        schema: str, period: str) -> date:
    """Get the maximum start date of a period in the destination table, or None if it has no rows."""
    try:
        result = con.sql(
            f"SELECT CAST(MAX(start) AT TIME ZONE 'Europe/Paris' AS DATE) "
            f"FROM {postgres_db}.{schema}.{destination_table} WHERE period = '{period}'"
        ).fetchone()
        return result[0] if result and result[0] else None
    except Exception as e:
        logging.error(f"[{destination_table}] ERROR GETTING MAX START DATE: {e}")
        raise e
    

def create_thematic_keywords_table(con: duckdb.DuckDBPyConnection, 
                                    dry_run: bool,
                                    destination_table: str, 
                                    postgres_db: str, schema: str,
                                    users_to_grant: list[str] | None = None) -> None:
    """The database is already attached by configure_barometre_source: we only prepare the table."""
    try:
        logging.info(f"[{destination_table}] CONFIGURATION: Using {postgres_db}")
        if not dry_run:
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS {postgres_db}.{schema}.{destination_table} (
                    id VARCHAR NOT NULL,
                    channel_name VARCHAR NOT NULL,
                    channel_title VARCHAR,
                    period VARCHAR NOT NULL,
                    start TIMESTAMPTZ NOT NULL,
                    keywords_found VARCHAR,
                    themes VARCHAR,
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
                con.execute(f"CALL postgres_execute('{postgres_db}', 'GRANT SELECT ON {schema}.{destination_table} TO {', '.join(users_to_grant)}')")
                logging.info(f"[{destination_table}] SELECT GRANTED TO {', '.join(users_to_grant)}")

    except Exception as e:
        logging.error(f"[{destination_table}] ERROR CONNECTING:")
        logging.error(e)
        raise e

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

        # Mediatree API uses sud-radio or sudradio: standardize before deduplicating
        df["channel_name"] = df["channel_name"].replace("sudradio", "sud-radio")
        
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

### ADDING ADJACENT PLAINTEXTS ###
def _normalize_or_none(text) -> str | None:
    """normalize_text, with None for a missing neighbour (NaN after a merge)."""
    return normalize_text(text) if isinstance(text, str) else None


def add_adjacent_plaintexts_day(keywords_day_df: pd.DataFrame, s3_day_df: pd.DataFrame,
                                gap: pd.Timedelta) -> tuple[pd.DataFrame, dict[str, int], dict[str, int]]:
    """One row per thematic chunk (from the keywords table), with the normalized plaintext of the previous
    and the next chunk of the same channel fetched from S3: the closest one within gap, None if there is none.
    A neighbour is filled even when it is itself a thematic chunk. start_prev / start_next give the start of
    that neighbour (NaT if none): they tell which neighbour texts are the same chunk, to count each chunk once.
    Also returns, per channel, the number of thematic chunks whose plaintext differs from S3
    and the number of thematic chunks missing from S3."""
    try:
        keys = ["channel_name", "start"]
        # Paris time, same unit on both sides: needed to compare starts and by merge_asof
        keywords_day_df = keywords_day_df.assign(
            start=pd.to_datetime(keywords_day_df["start"]).dt.tz_convert("Europe/Paris").dt.as_unit("ns"))
        s3_day_df = s3_day_df.assign(
            start=pd.to_datetime(s3_day_df["start"]).dt.tz_convert("Europe/Paris").dt.as_unit("ns"))
        s3 = s3_day_df[keys + ["plaintext"]].drop_duplicates(subset=keys, keep="last").sort_values("start")

        # id of the keywords table is a hash of channel + start: one row per chunk
        kw = (keywords_day_df[["id", "channel_title", "plaintext", "keywords_found", "themes"] + keys]
              .drop_duplicates(subset="id")
              .sort_values("start"))

        # Previous / next S3 chunk of the same channel, strictly before / after, within gap (bounds included),
        # with its plaintext and its start (merge_asof keeps only the left start: copied before the merge)
        for side, direction in (("prev", "backward"), ("next", "forward")):
            neighbour = pd.merge_asof(
                kw[["id"] + keys],
                s3.rename(columns={"plaintext": f"plaintext_{side}"}).assign(**{f"start_{side}": s3["start"]}),
                on="start", by="channel_name", tolerance=pd.Timedelta(gap),
                direction=direction, allow_exact_matches=False,
            ).set_index("id")
            kw[f"plaintext_{side}"] = kw["id"].map(neighbour[f"plaintext_{side}"])
            kw[f"start_{side}"] = kw["id"].map(neighbour[f"start_{side}"])

        # Thematic chunks should be in S3. On old days, the keywords table was filled before S3 was written,
        # with another program window (e.g. fr3-idf JT 12h on 2024-01-07): counted per channel and logged,
        # kept with the source table plaintext
        check = kw.merge(s3, on=keys, how="left", suffixes=("_kw", "_s3"), indicator=True)
        missing_s3 = check[check["_merge"] == "left_only"]
        if len(missing_s3) == len(kw) and kw["plaintext_prev"].isna().all() and kw["plaintext_next"].isna().all():
            raise ValueError(
                f"No chunk in S3 found on {len(kw)} thematic chunks, nor any neighbour: "
                f"missing channels in S3 or timezone shifting?"
            )
        n_missing_s3 = missing_s3["channel_name"].value_counts().to_dict()
        if missing_s3.empty:
            logging.info("[ADJACENT_PLAINTEXTS] 0 thematic chunk missing from S3")
        else:
            logging.warning(
                f"[ADJACENT_PLAINTEXTS] {len(missing_s3)} thematic chunks missing from S3, "
                f"source table plaintext kept. First 5:\n"
                + "\n".join(f"{row['channel_name']} {row['start']} (source id {row['id']})"
                            for _, row in missing_s3.head(5).iterrows())
            )

        # For the same channel and start time, source plaintext should match S3 plaintext.
        # Mediatree can deliver two versions of the same chunk (a different 30 s segment missing in each):
        # counted and logged, the source table plaintext is kept
        found = check[check["_merge"] == "both"]
        mismatch = found[found["plaintext_kw"] != found["plaintext_s3"]]
        if mismatch.empty:
            logging.info("[ADJACENT_PLAINTEXTS] 0 plaintext mismatch between source table and S3")
        else:
            examples = []
            for _, row in mismatch.head(5).iterrows():
                kw_text, s3_text = row["plaintext_kw"] or "", row["plaintext_s3"] or ""
                # first character where both plaintexts differ
                diverge = next((i for i, (a, b) in enumerate(zip(kw_text, s3_text)) if a != b),
                               min(len(kw_text), len(s3_text)))
                examples.append(
                    f"{row['channel_name']} {row['start']} (source id {row['id']}): "
                    f"diverge at char {diverge}\n"
                    f"  source table: {kw_text[max(0, diverge - 50):diverge + 100]!r}\n"
                    f"  S3:           {s3_text[max(0, diverge - 50):diverge + 100]!r}"
                )
            logging.warning(
                f"[ADJACENT_PLAINTEXTS] {len(mismatch)} plaintext mismatch between source table and S3 "
                f"at the same channel and start time, source table plaintext kept. First 5:\n"
                + "\n".join(examples)
            )

        # plaintexts were only needed to compare the source with S3: only the normalized forms are ingested,
        # like title / snippet / body of the articles
        out = kw.assign(
            plaintext_normalized=kw["plaintext"].map(normalize_text),
            plaintext_normalized_prev=kw["plaintext_prev"].map(_normalize_or_none),
            plaintext_normalized_next=kw["plaintext_next"].map(_normalize_or_none),
        )
        cols = ["id", "channel_name", "channel_title", "start", "keywords_found", "themes",
                "plaintext_normalized", "plaintext_normalized_prev", "plaintext_normalized_next",
                "start_prev", "start_next"]
        n_mismatch = mismatch["channel_name"].value_counts().to_dict()
        return out.sort_values(keys)[cols].reset_index(drop=True), n_mismatch, n_missing_s3

    except Exception as e:
        logging.error(f"[ADJACENT_PLAINTEXTS] ERROR ADDING ADJACENT PLAINTEXTS: {e}")
        raise e
