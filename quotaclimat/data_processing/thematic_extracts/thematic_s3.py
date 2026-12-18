### Fills a thematic table {thematic}_s3_{country} (e.g. inondations_s3_fr) with, for every period of the
### thematic and country in thematic_jobs_config.yml (column period), one row per chunk of the S3 transcripts
### (mediatree bucket) whose normalized plaintext contains a "core_terms" expression, as a whole expression,
### outside the exclusion expressions of the yaml.
### Chunks are not read from public.keywords: the terms do not need to be keywords of the main dictionary.
### Terms are searched like the press job (thematic_articles.py): normalized on both sides (lower, French accents
### and œ/æ removed, apostrophes and hyphen replaced by a space), whole expressions.
### Table (s3_utils.create_thematic_s3_table): the chunk, its terms found (keywords_found), and its neighbour
### plaintexts (closest chunk of the same channel within GAP) in plaintext_normalized_prev / _next, their start in
### start_prev / start_next.
### id: same hash as public.keywords.id (sha256 of the UTC start and the channel name).
### Ads: the S3 transcripts keep the ads. At the end of each run, they are removed from plaintext_normalized and
### its neighbours, for every period with new chunks, with a home version of the stop words of the barometre (a
### context of 79 characters from every word, said in at least 15 chunks of a week of 7 days, on the period plus
### one week before and after), see "ADS" in thematic_s3_utils.py. The texts as read in S3 are kept in
### plaintext_normalized*_with_ads. 
### is_ad, decided on the text of the chunk only (not its neighbours):
### - true: no term left outside the exclusions once the ads removed (the text may not be empty, but is off topic),
###   or, with HIGH_RISK_OF_ADS, an ad removed from the chunk itself
### - false: at least one term left, whether an ad was removed or not (plaintext_normalized differs from
###   plaintext_normalized_with_ads when one was); with HIGH_RISK_OF_ADS, no ad removed from the chunk
### - NULL: ingested, its ads never searched yet (texts and keywords_found as read in S3)
### THE QUERIES KEEP ONLY THE ROWS NOT is_ad (the NULL ones are left out too).
### The margins (one week before and after each period) are never written to the table: read again in S3 when
### the ads of their period are removed, only kept in memory.
### Writing: one transaction per day for the ingestion (a day is in the table whole or not at all, rolled back on
### failure), one UPDATE per period for the ads (a period is cleaned whole or not at all). A stopped run keeps the
### days and periods done before: rerun with MODE=resume. A day missing in S3, of a period or of a margin, is
### skipped with a warning; more than s3_utils.MAX_MISSING_DAYS (2) in a run fail it after the report.

### given following environment variables
### - THEMATIC (mandatory): keywords and periods fetched in yaml (period start included, end excluded)
### - COUNTRY (default france): one of utils.COUNTRIES
### - DRY_RUN (default false): reads and counts, writes nothing
### - HIGH_RISK_OF_ADS (default false): true for the thematics whose ads are hard to remove whole (e.g. black
###   friday): a chunk that lost an ad is is_ad, even with a term left. Changing it needs MODE=reset (a resumed run
###   recomputes is_ad only on the periods with new chunks).
### - MODE (default new): one of MODES
###     - new: creates the table, raises if it already exists
###     - resume: reads only the days of the periods missing in the table (a stopped run, a period added), then
###       removes the ads again on every period with new chunks, from the texts as read in S3: same table as a
###       full run
###     - reset: clears the table (or creates it) and restarts from the start of each period
###   Changing the core terms, the exclusions or the dates of an ingested period needs MODE=reset.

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
MODES = ("new", "resume", "reset")

REQUIRED_ENV = [
    "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB",
    "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_ENDPOINT_URL", "S3_BUCKET_NAME", "S3_REGION",
    "THEMATIC", "LOGLEVEL"
]


def load_env() -> None:
    """Read environment variables (credentials and parameters) and expose them as module globals.
    Raises if a required one is missing or invalid."""
    global THEMATIC, COUNTRY, COUNTRY_CONF, DRY_RUN, MODE, LOGLEVEL, HIGH_RISK_OF_ADS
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
    HIGH_RISK_OF_ADS = os.getenv("HIGH_RISK_OF_ADS") == "true"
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
    ### 1. destination table created (MODE=new), emptied (MODE=reset) or kept (MODE=resume)
    ### 2. for each day of the periods to read (MODE=resume: the days missing in the table), by date:
    ###    2.1 reading every channel of the country in S3
    ###    2.2 keeping the thematic chunks (core terms outside the exclusions), with their neighbours
    ###        (s3_utils.find_thematic_chunks_and_adjacent)
    ###    2.3 ingesting them in the destination table, in one transaction per day (s3_utils.ingest_day)
    ### 3. for each period with new chunks (s3_utils.periods_with_new_chunks):
    ###    3.1 reading its margins in S3, in memory only (s3_utils.read_margin_chunks)
    ###    3.2 ads found on the period and its margins, removed from the texts and the neighbours of the period,
    ###        is_ad for the chunks without any term left, in one UPDATE per period (s3_utils.remove_ads_in_period)
    ### 4. report on the whole table, per channel (s3_utils.check_thematic_s3)
    logging.info(
        "[PARAMS]\n"
        f"THEMATIC = {THEMATIC}\n"
        f"COUNTRY = {COUNTRY} (deducted LANGUAGE = {COUNTRY_CONF['language']})\n"
        f"MODE={MODE}\n"
        f"HIGH_RISK_OF_ADS={HIGH_RISK_OF_ADS}\n"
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

    ### Three modes: new creates a new table, resume keeps it and reads the missing days, reset clears it and
    ### starts over
    table = f"{POSTGRES_DB}.{utils.DESTINATION_SCHEMA}.{destination_table}"
    table_exists = utils.destination_table_exists(_con, destination_table, POSTGRES_DB, utils.DESTINATION_SCHEMA)
    if MODE == "new":
        if table_exists:
            raise ValueError(f"[RUN] {destination_table} already exists: rerun with MODE=resume or MODE=reset")
        s3_utils.create_thematic_s3_table(_con, DRY_RUN, destination_table, POSTGRES_DB,
                                          utils.DESTINATION_SCHEMA, utils.USERS_TO_GRANT)
    elif MODE == "resume":
        if not table_exists:
            raise ValueError(f"[RUN] {destination_table} does not exist: nothing to resume, rerun with MODE=new")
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
    missing_days = set()  # days missing in S3, of the periods and of the margins (s3_utils.check_missing_days)
    ingested = 0 # only in DRY_RUN = False
    stopped_day = None

    ### Days to read: the days of the periods (they never overlap, see utils.get_periods), without the days already
    ### in the table with MODE=resume (the margins are read later, with the ads)
    # {day: its period}, e.g. {date(2026, 11, 24): {"id": "202611_black_friday", ...}}
    days_to_read = {period["start"] + timedelta(days=i): period
                    for period in periods for i in range((period["end"] - period["start"]).days)}
    if MODE == "resume":
        ingested_days = s3_utils.days_in_table(_con, table)
        days_to_read = {day: p for day, p in days_to_read.items() if day not in ingested_days}
        logging.info(f"[RUN] Resume: {len(ingested_days)} days already in the table, {len(days_to_read)} to read")
        if not days_to_read:
            logging.info("[RUN] Resume: no day to read, every day of the periods is already in the table")

    ### For each day, by date:
    ### 1. reading every channel of the country in S3, keeping the chunks with a keyword outside exclusions,
    ###    with the plaintexts of their neighbours (+/- GAP)
    ### 2. ingesting the result in destination table, in one transaction per day (rolled back on failure)
    for day, period in sorted(days_to_read.items()):
        logging.info(f"[RUN] ------ Processing day {day} ({period['id']}) ------")
        try:
            # 1. Thematic chunks and their neighbours
            day_to_ingest_df, n_excluded_day = s3_utils.find_thematic_chunks_and_adjacent(
                _con, day, COUNTRY_CONF, S3_BUCKET_NAME, kw_list, exclusions, channel_titles,
                missing_days=missing_days)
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

            if DRY_RUN:
                continue

            # 2. Ingesting into destination table (one transaction, rolled back on failure)
            n_in_table = s3_utils.ingest_day(_con, day_to_ingest_df, day, table)
            logging.info(f"[{destination_table}] {day}: {n_in_table} chunks ingested.")
            ingested += len(day_to_ingest_df)

        except Exception:
            logging.exception(f"[{destination_table}] {day}: failed")
            stopped_day = day
            break

    if DRY_RUN:
        logging.info(f"[END] DRY_RUN: {counter_to_ingest} chunks would have been ingested")
    else:
        logging.info(f"[END] {ingested} chunks inserted or ignored (already present rows are ignored)")
    if stopped_day:
        logging.error(
            f"[END] RUN STOPPED at day {stopped_day} (period {period['id']}, end requested: {period['end']}, "
            f"so the run did NOT reach the end of the periods, and the ads were not removed). Fix the cause, "
            f"then rerun with MODE=resume."
        )
        raise RuntimeError(f"Run stopped at {stopped_day}, period {period['id']} not completed")

    ### Removing the ads of every period with new chunks (if any is_ad = NULL means new chunks),
    ### from the texts as read in S3 and the margins read again in S3, in one UPDATE per period (a period is
    ### cleaned whole or not at all) (nothing in the table with DRY_RUN)
    if not DRY_RUN:
        logging.info("[ADS] ############### STARTING REMOVING ADS ################")
        periods_to_recompute = s3_utils.periods_with_new_chunks(_con, table, periods)
        if not periods_to_recompute:
            logging.info("[ADS] No period with new chunks (is_ad NULL): no ad to remove, no row to update")
        for period in periods_to_recompute:
            margin_chunks = s3_utils.read_margin_chunks(_con, period, COUNTRY_CONF, S3_BUCKET_NAME, kw_list,
                                                        exclusions, channel_titles, missing_days)
            s3_utils.remove_ads_in_period(_con, table, period, margin_chunks, kw_list, exclusions, HIGH_RISK_OF_ADS)

    ### Checking results
    s3_utils.check_thematic_s3(_con, table, DRY_RUN, n_excluded, missing_days)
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
        run()
    except Exception as e:
        logging.error(f"[RUN] ERROR: {e}")
        raise
