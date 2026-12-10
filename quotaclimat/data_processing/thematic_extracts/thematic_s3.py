### Fills a thematic table {thematic}_s3_{country} (e.g. inondations_s3_fr) with, for every period of the
### thematic and country in thematic_jobs_config.yml (column period), one row per chunk of the S3 transcripts
### (mediatree bucket) whose normalized plaintext contains a "core_terms" expression, as a whole expression,
### outside the exclusion expressions of the yaml.
### Unlike thematic_keywords.py, chunks are not read from public.keywords: the terms do not need to be keywords
### of the main dictionary. Terms are searched like the press job (thematic_articles.py): normalized on both sides
### (lower, French accents and œ/æ removed, apostrophes and hyphen replaced by a space), whole expressions.
### Same table structure as thematic_keywords.py (create_thematic_keywords_table), themes always NULL:
### neighbour plaintexts (closest chunk of the same channel within GAP) in plaintext_normalized_prev / _next,
### their start in start_prev / start_next.
### id: same hash as public.keywords.id (sha256 of the UTC start and the channel name).
### Ads: the S3 transcripts keep the ads. At the end of each run, the chunks of every period are flagged in the
### columns is_ad and ad_context, with a home version of the stop words of the barometre and its thresholds (top 5
### terms of each block of 7 days, a context of these terms said in at least 15 chunks of the block, see
### "ADVERTISING FLAG" in thematic_s3_utils.py).

### given following environment variables
### - THEMATIC (mandatory): keywords and periods fetched in yaml (period start included, end excluded)
### - COUNTRY (default france): one of utils.COUNTRIES
### - DRY_RUN (default false): reads and counts, writes nothing
### - MODE (default new): one of MODES
###     - new: creates the table, raises if it already exists
###     - resume: restarts each period from its last ingested day (a period without rows from its start),
###       raises if the table does not exist. Use it to add a period to an existing table.
###       Changing the dates or id of an ingested period requires MODE=reset.
###     - reset: clears the table (or creates it) and restarts from the start of each period
###     - flag_ads: only flags the ads of an existing table, without reading S3 (with DRY_RUN: logs them only)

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
MODES = ("new", "resume", "reset", "flag_ads")

REQUIRED_ENV = [
    "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB",
    "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_ENDPOINT_URL", "S3_BUCKET_NAME", "S3_REGION",
    "THEMATIC"
]


def load_env() -> None:
    """Read environment variables (credentials and parameters) and expose them as module globals.
    Raises if a required one is missing or invalid."""
    global THEMATIC, COUNTRY, COUNTRY_CONF, DRY_RUN, MODE
    global POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB
    global S3_ACCESS_KEY, S3_SECRET_KEY, S3_ENDPOINT_URL, S3_BUCKET_NAME, S3_REGION
    missing = [k for k in REQUIRED_ENV if not os.getenv(k)]
    if missing:
        raise RuntimeError(f"Missing environment variables: {', '.join(missing)}")

    THEMATIC = os.environ["THEMATIC"]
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
    logging.info(
        "[PARAMS]\n"
        f"THEMATIC = {THEMATIC}\n"
        f"COUNTRY = {COUNTRY} (deducted LANGUAGE = {COUNTRY_CONF['language']})\n"
        f"MODE={MODE}\n"
    )
    logging.warning(f"[PARAMS] DRY_RUN={DRY_RUN}\n")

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

    table_exists = utils.destination_table_exists(_con, destination_table, POSTGRES_DB, utils.DESTINATION_SCHEMA)
    if MODE == "new":
        if table_exists:
            raise ValueError(f"[RUN] {destination_table} already exists: rerun with MODE=resume or MODE=reset")
        utils.create_thematic_keywords_table(_con, DRY_RUN, destination_table, POSTGRES_DB,
                                             utils.DESTINATION_SCHEMA, utils.USERS_TO_GRANT)
    elif MODE == "flag_ads":
        if not table_exists:
            raise ValueError(f"[RUN] {destination_table} does not exist: nothing to flag")
        s3_utils.flag_ads_in_table(_con, DRY_RUN, POSTGRES_DB, utils.DESTINATION_SCHEMA, destination_table,
                                   periods, kw_list)
        return
    elif MODE == "resume":
        if not table_exists:
            raise ValueError(
                f"[RUN] {destination_table} does not exist: nothing to resume "
                "(check THEMATIC / COUNTRY, or rerun with MODE=new)"
            )
        logging.info("[RUN] Resuming each period from its last ingested day")
    elif MODE == "reset":
        if table_exists:
            logging.warning(f"[RUN] Reset mode. Destination table {destination_table} will be cleared.")
            try:
                utils.clear_destination_table(_con, DRY_RUN, destination_table, POSTGRES_DB, utils.DESTINATION_SCHEMA)
            except Exception as e:
                raise ValueError(f"[RUN] Failed to clear {destination_table}") from e
        else:
            logging.warning(f"[RUN] MODE=reset but {destination_table} does not exist: creating it")
            utils.create_thematic_keywords_table(_con, DRY_RUN, destination_table, POSTGRES_DB,
                                                 utils.DESTINATION_SCHEMA, utils.USERS_TO_GRANT)

    utils._configure_s3(_con, S3_ENDPOINT_URL, S3_REGION, S3_ACCESS_KEY, S3_SECRET_KEY)

    counter_to_ingest = 0
    n_excluded = 0  # thematic chunks dropped: keywords only inside exclusions
    ingested = 0
    stopped_day = None

    ### For each period, for each day:
    ### 1. reading every channel of the country in S3
    ### 2. keeping the chunks with a keyword outside exclusions
    ### 3. adding to each thematic chunk the plaintexts of its neighbour chunks (+/- GAP)
    ### 4. ingesting the result in destination table
    for period in periods:
        start_date = period["start"]
        if MODE == "resume":
            # last ingested day of the period is reprocessed: ON CONFLICT DO NOTHING makes it safe
            max_start = utils.get_max_start_from_thematic_keywords(
                _con, POSTGRES_DB, destination_table, utils.DESTINATION_SCHEMA, period["id"])
            if max_start:
                start_date = max(start_date, max_start)
            logging.info(f"[RUN] Period {period['id']}: resuming from {start_date}")
        end_date = period["end"]  # excluded
        if start_date >= end_date:
            logging.info(f"[RUN] Period {period['id']}: already complete")
            continue
        logging.info(f"[RUN] ====== Period {period['id']}: from {start_date} to {end_date} (excluded) ======")
        days = [start_date + timedelta(days=i) for i in range((end_date - start_date).days)]
        for day in days:
            logging.info(f"[RUN] ------ Processing day {day} ------")
            try:
                # 1. Reading S3
                s3_day_df = utils.read_day_from_s3(_con, day, COUNTRY_CONF["channels"],
                                                      COUNTRY_CONF["country"], S3_BUCKET_NAME)
                # 2. Thematic chunks
                thematic_day_df, n_excluded_day = s3_utils.find_thematic_chunks(
                    _con, s3_day_df, kw_list, exclusions, channel_titles)
                n_excluded += n_excluded_day
                if n_excluded_day:
                    logging.info(f"[S3] {day}: {n_excluded_day} chunks dropped (keywords only inside exclusions)")
            except Exception:
                logging.exception(f"[S3] {day}: failed")
                stopped_day = day
                break

            if thematic_day_df.empty:
                logging.info(f"[S3] {day}: no chunk found")
                continue
            logging.info(f"[S3] {day}: {len(thematic_day_df)} chunks found")

            try:
                # 3. Adding the plaintexts of neighbour chunks (thematic chunks come from S3: none is missing)
                day_to_ingest_df, _, _ = utils.add_adjacent_plaintexts_day(thematic_day_df, s3_day_df, utils.GAP)
                day_to_ingest_df = day_to_ingest_df.assign(country=COUNTRY_CONF["country"], period=period["id"])
                logging.info(
                    f"[{destination_table}] {day}: {len(day_to_ingest_df)} thematic chunks selected for ingestion"
                )
                counter_to_ingest += len(day_to_ingest_df)
                n_expected_day = day_to_ingest_df["id"].nunique()

                if DRY_RUN:
                    continue

                # 4. Ingesting into destination table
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
        if stopped_day:
            break

    if DRY_RUN:
        logging.info(f"[END] DRY_RUN: {counter_to_ingest} chunks would have been ingested")
    else:
        logging.info(f"[END] {ingested} chunks inserted or ignored (already present rows are ignored)")
    logging.info(f"[END] {n_excluded} chunks dropped during this run (keywords only inside exclusions)")
    if stopped_day:
        logging.error(
            f"[END] RUN STOPPED at day {stopped_day} (period {period['id']}, end requested: {period['end']}, "
            f"so the run did NOT reach the end of the periods). Fix the cause, then rerun with MODE=resume "
            f"to resume from the last ingested day."
        )
        raise RuntimeError(f"Run stopped at {stopped_day}, period {period['id']} not completed")

    ### Flagging the ads of the whole periods (nothing in the table to flag with DRY_RUN: run MODE=flag_ads after)
    if not DRY_RUN:
        s3_utils.flag_ads_in_table(_con, DRY_RUN, POSTGRES_DB, utils.DESTINATION_SCHEMA, destination_table,
                                   periods, kw_list)



if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler()],
        force=True
    )
    try:
        load_env()
        if utils.get_scope(THEMATIC_YML, THEMATIC) != "s3":
            raise ValueError(f"'{THEMATIC}' is not a thematic of scope s3")
        run()
    except Exception as e:
        logging.error(f"[RUN] ERROR: {e}")
        raise
