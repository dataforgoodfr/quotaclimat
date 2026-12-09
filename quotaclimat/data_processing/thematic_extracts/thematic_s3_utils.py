### Functions only used by thematic_s3.py (the ones shared with thematic_keywords.py are in thematic_utils.py)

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


def count_in_keywords_table(con: duckdb.DuckDBPyConnection, postgres_db: str, ids: list[str]) -> int:
    """Number of these ids found in public.keywords (chunks with at least one keyword of the main dictionary)."""
    if not ids:
        return 0
    ids_sql = ", ".join(f"'{i}'" for i in ids)  # sha256 hex digests: no quote to escape
    return con.execute(
        f"SELECT count(*) FROM {postgres_db}.{KEYWORDS_TABLE} WHERE id IN ({ids_sql})"
    ).fetchone()[0]
