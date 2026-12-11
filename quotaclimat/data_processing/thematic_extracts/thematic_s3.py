### Fills a thematic table {thematic}_s3_{country} (e.g. inondations_s3_fr) with, for every period of the
### thematic and country in thematic_jobs_config.yml (column period), one row per chunk of the S3 transcripts
### (mediatree bucket) whose normalized plaintext contains a "core_terms" expression, as a whole expression,
### outside the exclusion expressions of the yaml.
### Unlike thematic_keywords.py, chunks are not read from public.keywords: the terms do not need to be keywords
### of the main dictionary. Terms are searched like the press job (thematic_articles.py): normalized on both sides
### (lower, French accents and œ/æ removed, apostrophes and hyphen replaced by a space), whole expressions.
### Same table structure as thematic_keywords.py, without themes (s3_utils.create_thematic_s3_table):
### neighbour plaintexts (closest chunk of the same channel within GAP) in plaintext_normalized_prev / _next,
### their start in start_prev / start_next.
### id: same hash as public.keywords.id (sha256 of the UTC start and the channel name).
### Ads: the S3 transcripts keep the ads. At the end of each run, they are removed from plaintext_normalized of
### every period, with a home version of the stop words of the barometre and its thresholds (top 5 terms of each
### block of 7 days, a context of these terms said in at least 15 chunks of the block, on the period plus one week
### before and after), and the chunks without any term left are deleted (see "ADS" in thematic_s3_utils.py).
### The margins (s3_utils.get_margins: thematic chunks only, without neighbours) are ingested first, then the
### periods (s3_utils.find_thematic_chunks_and_adjacent); the margins are deleted once the ads are removed
### (s3_utils.remove_ads_in_table), except their chunks inside a period of the yaml.
### Removing the ads deletes the text used to find them: a run is never resumed, rerun it with MODE=reset.

### given following environment variables
### - THEMATIC (mandatory): keywords and periods fetched in yaml (period start included, end excluded)
### - COUNTRY (default france): one of utils.COUNTRIES
### - DRY_RUN (default false): reads and counts, writes nothing
### - MODE (default new): one of MODES
###     - new: creates the table, raises if it already exists
###     - reset: clears the table (or creates it) and restarts from the start of each period

import logging
import os
from datetime import timedelta
from pathlib import Path
from urllib.parse import quote

import duckdb
from dotenv import load_dotenv

import quotaclimat.data_processing.thematic_extracts.thematic_s3_utils as s3_utils
import quotaclimat.data_processing.thematic_extracts.thematic_utils as utils

# only local env
ROOT = Path(__file__).resolve().parents[3]
load_dotenv(ROOT / ".env", override=False)
THEMATIC_YML = ROOT / "quotaclimat" / "data_processing" / "thematic_extracts" / "thematic_jobs_config.yml"

MEDIA_TYPE = "audiovisuel_s3"
MODES = ("new", "reset")

REQUIRED_ENV = [
    "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB",
    "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_ENDPOINT_URL", "S3_BUCKET_NAME", "S3_REGION",
    "THEMATIC", "LOGLEVEL"
]


def load_env() -> None:
    """Read environment variables (credentials and parameters) and expose them as module globals.
    Raises if a required one is missing or invalid."""
    global THEMATIC, COUNTRY, COUNTRY_CONF, DRY_RUN, MODE, LOGLEVEL
    global POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB
    global S3_ACCESS_KEY, S3_SECRET_KEY, S3_ENDPOINT_URL, S3_BUCKET_NAME, S3_REGION
    missing = [k for k in REQUIRED_ENV if not os.getenv(k)]
    if missing:
        raise RuntimeError(f"Missing environment variables: {', '.join(missing)}")

    THEMATIC = os.environ["THEMATIC"]
    LOGLEVEL = os.environ["LOGLEVEL"]
    COUNTRY = (os.getenv("COUNTRY") or "france").strip().lower()
    if COUNTRY not in utils.COUNTRIES:
        raise ValueError(f"COUNTRY must be one of {list(utils.COUNTRIES)}, got: {COUNTRY!r}")
    COUNTRY_CONF = utils.COUNTRIES[COUNTRY]

    DRY_RUN = os.getenv("DRY_RUN") == "true"
    MODE = (os.getenv("MODE") or "new").strip().lower()
    if MODE not in MODES:
        raise ValueError(f"MODE must be one of {list(MODES)}, got: {MODE!r}")

    ### BAROMETRE CREDENTIALS (destination)
    POSTGRES_USER = os.environ["POSTGRES_USER"]
    POSTGRES_PASSWORD = quote(os.environ["POSTGRES_PASSWORD"], safe="")
    POSTGRES_HOST = os.environ["POSTGRES_HOST"]
    POSTGRES_PORT = os.environ["POSTGRES_PORT"]
    POSTGRES_DB = os.environ["POSTGRES_DB"]

    ### S3 CREDENTIALS (if they look like file paths, read the file content)
    S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
    S3_SECRET_KEY = os.environ["S3_SECRET_KEY"]
    if S3_ACCESS_KEY.startswith("/"):
        with open(S3_ACCESS_KEY, "r") as f:
            S3_ACCESS_KEY = f.read().strip()
    if S3_SECRET_KEY.startswith("/"):
        with open(S3_SECRET_KEY, "r") as f:
            S3_SECRET_KEY = f.read().strip()
    S3_ENDPOINT_URL = os.environ["S3_ENDPOINT_URL"]
    S3_BUCKET_NAME = os.environ["S3_BUCKET_NAME"]
    S3_REGION = os.environ["S3_REGION"]


def run() -> None:
    ### Steps:
    ### 1. destination table created (MODE=new) or emptied (MODE=reset)
    ### 2. for each day to read, the margins of every period first, then the days of every period:
    ###    2.1 reading every channel of the country in S3
    ###    2.2 keeping the thematic chunks (core terms outside the exclusions), with their neighbours for the days
    ###        of the periods (s3_utils.get_margins / s3_utils.find_thematic_chunks_and_adjacent)
    ###    2.3 ingesting them in the destination table
    ### 3. on the whole table (s3_utils.remove_ads_in_table):
    ###    3.1 for each period, ad contexts found on the period and its margins, removed from the texts and the
    ###        neighbours, chunks without any term left deleted
    ###    3.2 margins deleted, except their chunks inside a period of the yaml
    logging.info(
        "[PARAMS]\n"
        f"THEMATIC = {THEMATIC}\n"
        f"COUNTRY = {COUNTRY} (deducted LANGUAGE = {COUNTRY_CONF['language']})\n"
        f"MODE={MODE}\n"
    )
    logging.warning(f"[PARAMS] DRY_RUN={DRY_RUN}\n")

    ### Set up destination table, periods, core_terms, exclusions, channels to look for
    destination_table =utils.make_destination_table_name(THEMATIC, MEDIA_TYPE, COUNTRY_CONF["country_short"])
    logging.info(f"[RUN] MODE={MODE} on {destination_table}")

    periods = utils.get_periods(THEMATIC_YML, THEMATIC, COUNTRY)
    logging.info("[RUN] Periods: " + ", ".join(f"{p['id']} ({p['start']} -> {p['end']})" for p in periods))
    kw_list = utils.get_core_terms(THEMATIC_YML, THEMATIC, COUNTRY_CONF["language"])
    if not kw_list:
        raise ValueError(f"No keywords found for '{THEMATIC}' in {THEMATIC_YML}.")
    exclusions = utils.get_exclusions(THEMATIC_YML, THEMATIC, COUNTRY_CONF["language"])
    logging.info(f"[RUN] Exclusions: {exclusions or 'none'}")
    channel_titles = s3_utils.CHANNEL_TITLES[COUNTRY]

    ### Connection: the barometre database (destination)
    _con = duckdb.connect()
    _con.execute("SET TimeZone='Europe/Paris'")
    utils.configure_barometre_source(_con, "S3",
                                     POSTGRES_USER, POSTGRES_PASSWORD,
                                     POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB)

    ### Two modes: new creates a new table, resume clears it and stats over
    table_exists = utils.destination_table_exists(_con, destination_table, POSTGRES_DB, utils.DESTINATION_SCHEMA)
    if MODE == "new":
        if table_exists:
            raise ValueError(f"[RUN] {destination_table} already exists: rerun with MODE=reset")
        s3_utils.create_thematic_s3_table(_con, DRY_RUN, destination_table, POSTGRES_DB,
                                          utils.DESTINATION_SCHEMA, utils.USERS_TO_GRANT)
    elif MODE == "reset":
        if table_exists:
            logging.warning(f"[RUN] Reset mode. Destination table {destination_table} will be cleared.")
            try:
                utils.clear_destination_table(_con, DRY_RUN, destination_table, POSTGRES_DB, utils.DESTINATION_SCHEMA)
            except Exception as e:
                raise ValueError(f"[RUN] Failed to clear {destination_table}") from e
        else:
            logging.warning(f"[RUN] MODE=reset but {destination_table} does not exist: creating it")
            s3_utils.create_thematic_s3_table(_con, DRY_RUN, destination_table, POSTGRES_DB,
                                              utils.DESTINATION_SCHEMA, utils.USERS_TO_GRANT)

    utils._configure_s3(_con, S3_ENDPOINT_URL, S3_REGION, S3_ACCESS_KEY, S3_SECRET_KEY)

    counter_to_ingest = 0
    n_excluded = 0  # thematic chunks dropped: keywords only inside exclusions
    ingested = 0 # only in DRY_RUN = False
    stopped_day = None

    ### Days to read: first the margins of the periods (only used to find the ads, deleted after, see ADS), then
    ### the days of the periods. In case of two close periods close, a margin day inside a period is read as a day 
    ### of that period, a day in the margins of two periods is read once.
    margin = timedelta(days=s3_utils.AD_MARGIN_DAYS)
    # {day: period whose margin it is}, e.g. {date(2026, 11, 9): {"id": "202611_black_friday", "start": ..., "end": ...}}
    margin_days = {}
    for period in periods:
        for i in range(s3_utils.AD_MARGIN_DAYS):
            for day in (period["start"] - margin + timedelta(days=i), period["end"] + timedelta(days=i)):
                if not any(p["start"] <= day < p["end"] for p in periods):
                    margin_days.setdefault(day, period)
    # [(day, its period, function reading its chunks)]: the margins sorted by date, then the days of each period
    days_to_read = (
        [(day, period, s3_utils.get_margins) for day, period in sorted(margin_days.items())]
        + [(period["start"] + timedelta(days=i), period, s3_utils.find_thematic_chunks_and_adjacent)
           for period in periods for i in range((period["end"] - period["start"]).days)]
    )

    ### For each day:
    ### 1. reading every channel of the country in S3, keeping the chunks with a keyword outside exclusions,
    ###    with the plaintexts of their neighbours (+/- GAP) for the days of the periods
    ### 2. ingesting the result in destination table
    ### A margin day goes through the same steps, without neighbours; missing in S3, it is skipped instead of
    ### stopping the run, and its excluded chunks are not counted.
    for day, period, find_chunks in days_to_read:
        is_margin = find_chunks is s3_utils.get_margins
        logging.info(f"[RUN] ------ Processing day {day} ({'margin of ' if is_margin else ''}{period['id']}) ------")
        try:
            # 1. Thematic chunks (and their neighbours)
            day_to_ingest_df, n_excluded_day = find_chunks(_con, day, COUNTRY_CONF, S3_BUCKET_NAME, kw_list,
                                                           exclusions, channel_titles)
            if not is_margin:
                n_excluded += n_excluded_day
            if n_excluded_day:
                logging.info(f"[S3] {day}: {n_excluded_day} chunks dropped (keywords only inside exclusions)")
        except Exception:
            logging.exception(f"[S3] {day}: failed")
            stopped_day = day
            break

        if day_to_ingest_df.empty:
            logging.info(f"[S3] {day}: no chunk found")
            continue
        logging.info(f"[S3] {day}: {len(day_to_ingest_df)} chunks found")

        try:
            day_to_ingest_df = day_to_ingest_df.assign(country=COUNTRY_CONF["country"], period=period["id"])

            counter_to_ingest += len(day_to_ingest_df)
            n_expected_day = day_to_ingest_df["id"].nunique()

            if DRY_RUN:
                continue

            # 2. Ingesting into destination table
            _con.begin()
            try:
                _con.execute(f"""
                    INSERT INTO {POSTGRES_DB}.{utils.DESTINATION_SCHEMA}.{destination_table} BY NAME
                    SELECT *, now() AS created_at
                    FROM day_to_ingest_df
                    ON CONFLICT (id) DO NOTHING
                """)
                n_in_table = _con.execute(f"""
                    SELECT count(*) FROM {POSTGRES_DB}.{utils.DESTINATION_SCHEMA}.{destination_table}
                    WHERE start >= TIMESTAMP '{day}' AT TIME ZONE 'Europe/Paris'
                        AND start <  TIMESTAMP '{day + timedelta(days=1)}' AT TIME ZONE 'Europe/Paris'
                        AND id IN (SELECT id FROM day_to_ingest_df)
                """).fetchone()[0]
                if n_in_table != n_expected_day:
                    raise RuntimeError(
                        f"{day}: {n_in_table} chunks found in the table after ingestion, "
                        f"{n_expected_day} expected"
                    )
                _con.commit()
                logging.info(f"[{destination_table}] {day}: {n_in_table} chunks ingested.")
                ingested += len(day_to_ingest_df)
            except Exception:
                _con.rollback()
                raise

        except Exception:
            logging.exception(f"[{destination_table}] {day}: failed")
            stopped_day = day
            break

    if DRY_RUN:
        logging.info(f"[END] DRY_RUN: {counter_to_ingest} chunks would have been ingested")
    else:
        logging.info(f"[END] {ingested} chunks inserted or ignored (already present rows are ignored), "
                     f"margins included (deleted after the ads)")
    logging.info(f"[END] {n_excluded} chunks dropped during this run (keywords only inside exclusions)")
    if stopped_day:
        logging.error(
            f"[END] RUN STOPPED at day {stopped_day} (period {period['id']}, end requested: {period['end']}, "
            f"so the run did NOT reach the end of the periods, and the ads and margins were not removed). Fix the cause, "
            f"then rerun with MODE=reset."
        )
        raise RuntimeError(f"Run stopped at {stopped_day}, period {period['id']} not completed")

    ### Removing the ads of the whole periods (nothing in the table with DRY_RUN)
    ### Identifying repeted patterns (potential ad) to remove them from chunks
    ### Margin days are removed (only for identifying patterns in the first place)
    ### A chunk that ends up empty after potential ad is completly removed.
    if not DRY_RUN:
        logging.info("[ADS] ############### STARTING REMOVING ADS ################")
        s3_utils.remove_ads_in_table(_con, POSTGRES_DB, utils.DESTINATION_SCHEMA, destination_table, periods,
                                     kw_list, exclusions)
        logging.info("[END RUN]")



if __name__ == "__main__":
    try:
        load_env()
        logging.basicConfig(
            level=LOGLEVEL,
            format="%(asctime)s %(levelname)s %(message)s",
            handlers=[logging.StreamHandler()],
            force=True
        )
        if utils.get_scope(THEMATIC_YML, THEMATIC) != "s3":
            raise ValueError(f"'{THEMATIC}' is not a thematic of scope s3")
        run()
    except Exception as e:
        logging.error(f"[RUN] ERROR: {e}")
        raise
