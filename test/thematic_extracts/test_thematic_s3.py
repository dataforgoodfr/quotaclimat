from datetime import date, timedelta

import duckdb
import pandas as pd
import pytest

import quotaclimat.data_processing.thematic_extracts.thematic_s3_utils as s3_utils
import quotaclimat.data_processing.thematic_extracts.thematic_utils as utils

PARIS = "Europe/Paris"
DB, SCHEMA, TABLE = "barometre", "thematic_extracts", "black_friday_s3_fr"
D1 = date(2025, 3, 10)
T0 = pd.Timestamp("2025-03-10 10:00", tz=PARIS)
STEP = timedelta(minutes=2)
KEYWORDS = ["black friday"]
# an ad: the term far enough from its start (AD_BEFORE_CONTEXT) and its end for the whole context to stay inside it
AD = ("offre exceptionnelle chez magasin dupont pour le black friday avec des remises incroyables sur tous les "
      "produits de la maison")
AD_CYBER = AD.replace("black friday", "cyber monday")


def _chunks(texts, channel="tf1", start=T0):
    """One distinct chunk per text, every 2 minutes."""
    return pd.DataFrame([{"channel_name": channel, "start": start + i * STEP, "plaintext_normalized": text}
                         for i, text in enumerate(texts)])


def _contexts(chunks, keywords=KEYWORDS, first_day=D1):
    return s3_utils.find_ad_contexts(chunks, first_day, keywords)["context"].tolist()


# ───────────────────────── reading S3: exclusions and neighbours ─────────────────────────
COUNTRY_CONF = {"channels": ["tf1", "m6"], "country": "france"}
TITLES = {"tf1": "TF1", "m6": "M6"}


def _t(hhmmss: str) -> pd.Timestamp:
    return pd.Timestamp(f"2025-03-10 {hhmmss}", tz=PARIS)


@pytest.fixture
def read_s3(monkeypatch):
    """read_s3(rows, keywords, exclusions): the chunks of find_thematic_chunks_and_adjacent on a fake S3 day made
    of rows (channel, start, plaintext)."""
    con = duckdb.connect()
    con.execute(f"SET TimeZone='{PARIS}'")

    def read(rows, keywords, exclusions=()):
        day = pd.DataFrame(rows, columns=["channel_name", "start", "plaintext"])
        monkeypatch.setattr(s3_utils.utils, "read_day_from_s3", lambda *a, **k: day)
        chunks, n_excluded = s3_utils.find_thematic_chunks_and_adjacent(con, D1, COUNTRY_CONF, "bucket", keywords,
                                                                        list(exclusions), TITLES)
        return chunks.set_index("plaintext_normalized"), n_excluded

    yield read
    con.close()


def test_read_s3_missing_day(monkeypatch):
    """A day of a period missing in S3 raises; a margin day gives no chunk."""
    def missing(*args, **kwargs):
        raise FileNotFoundError("no file for this day")
    monkeypatch.setattr(s3_utils.utils, "read_day_from_s3", missing)
    con = duckdb.connect()
    with pytest.raises(FileNotFoundError):
        s3_utils.find_thematic_chunks_and_adjacent(con, D1, COUNTRY_CONF, "bucket", ["feu"], [], TITLES)
    chunks, n_excluded = s3_utils.find_thematic_chunks_and_adjacent(con, D1, COUNTRY_CONF, "bucket", ["feu"], [],
                                                                    TITLES, is_margin=True)
    assert chunks.empty and n_excluded == 0
    con.close()


def test_read_s3_exclusions(read_s3):
    """A chunk whose terms are all inside exclusions is dropped and counted; keywords_found keeps the terms said
    outside the exclusions only."""
    rows = [("tf1", _t("10:00"), "Cessez-le-feu au Proche-Orient"),
            ("tf1", _t("10:02"), "cessez le feu puis un feu de forêt"),
            ("tf1", _t("10:04"), "cessez le feu puis un incendie"),
            ("tf1", _t("10:06"), "un incendie et un feu"),
            ("tf1", _t("10:08"), "rien à voir")]
    chunks, n_excluded = read_s3(rows, ["feu", "incendie"], ["cessez le feu"])
    assert n_excluded == 1
    assert chunks["keywords_found"].to_dict() == {
        "cessez le feu puis un feu de foret": "feu",
        "cessez le feu puis un incendie": "incendie",
        "un incendie et un feu": "feu,incendie"}
    # without exclusions, every chunk with a term is kept
    chunks, n_excluded = read_s3(rows, ["feu", "incendie"])
    assert n_excluded == 0 and len(chunks) == 4
    assert chunks.loc["cessez le feu au proche orient", "keywords_found"] == "feu"


def test_read_s3_neighbours(read_s3):
    """The neighbours are the previous and next chunks of the same channel within GAP (included), normalized and
    not filtered by the terms or the exclusions; a neighbour that is itself thematic keeps its text."""
    rows = [("tf1", _t("10:00:00"), "Cessez-le-feu, avant"),
            ("tf1", _t("10:02:30"), "un feu de forêt"),         # GAP after the previous one: adjacent
            ("m6", _t("10:03:00"), "autre chaîne"),             # other channel: never a neighbour of tf1
            ("tf1", _t("10:04:30"), "un autre feu"),            # thematic and neighbour of the one before
            ("tf1", _t("10:10:00"), "feu isolé"),               # more than GAP from both sides
            ("tf1", _t("10:20:00"), "loin après")]
    chunks, _ = read_s3(rows, ["feu"], ["cessez le feu"])

    forest = chunks.loc["un feu de foret"]
    assert forest["plaintext_normalized_prev"] == s3_utils.utils.normalize_text("Cessez-le-feu, avant")
    assert forest["start_prev"] == _t("10:00:00")
    assert forest["plaintext_normalized_next"] == "un autre feu" and forest["start_next"] == _t("10:04:30")

    other = chunks.loc["un autre feu"]
    assert other["plaintext_normalized_prev"] == "un feu de foret"
    assert pd.isna(other["plaintext_normalized_next"]) and pd.isna(other["start_next"])

    alone = chunks.loc["feu isole"]
    assert pd.isna(alone["plaintext_normalized_prev"]) and pd.isna(alone["start_prev"])
    assert pd.isna(alone["plaintext_normalized_next"]) and pd.isna(alone["start_next"])
    # the neighbour "cessez le feu" is not a thematic chunk itself (only an exclusion)
    assert s3_utils.utils.normalize_text("Cessez-le-feu, avant") not in chunks.index


# ───────────────────────── keyword_contexts ─────────────────────────
def test_keyword_contexts_window_and_short_words():
    """The context starts AD_BEFORE_CONTEXT characters before the term, is AD_CONTEXT_LENGTH long at most, loses the
    1-2 letter words at its boundaries and the <unk>; a context too short is None."""
    regex = utils.terms_to_regex(KEYWORDS)
    [(term, context)] = s3_utils.keyword_contexts(AD, regex)
    assert term == "black friday"
    assert context in AD and "black friday" in context
    assert len(context) <= s3_utils.AD_CONTEXT_LENGTH
    assert AD.index(context) == AD.index("black friday") - s3_utils.AD_BEFORE_CONTEXT

    # the window starts on "de ": removed
    text = "de " + "y" * (s3_utils.AD_BEFORE_CONTEXT - 3) + " black friday " + "z" * 60
    [(_, context)] = s3_utils.keyword_contexts(text, regex)
    assert context.startswith("y")
    # <unk> removed before the context is taken
    [(_, with_unk)] = s3_utils.keyword_contexts(AD.replace("pour le", "pour <unk> le"), regex)
    assert "<unk>" not in with_unk
    # too short: None
    assert s3_utils.keyword_contexts("black friday", regex) == [("black friday", None)]


# ───────────────────────── find_ad_contexts ─────────────────────────
def test_find_ad_contexts_threshold():
    """A context said in AD_MIN_REPETITION distinct chunks is an ad, not in one chunk less."""
    n = s3_utils.AD_MIN_REPETITION
    assert len(_contexts(_chunks([AD] * n))) == 1
    assert _contexts(_chunks([AD] * (n - 1))) == []


def test_find_ad_contexts_counts_distinct_chunks():
    """The same context repeated many times in one chunk is not an ad."""
    assert _contexts(_chunks([" ".join([AD] * s3_utils.AD_MIN_REPETITION)])) == []


def test_find_ad_contexts_top_per_channel(monkeypatch):
    """A term in the top of one channel only is searched on every channel: the ad of tf1 is found through m6."""
    monkeypatch.setattr(s3_utils, "AD_TOP_KEYWORDS", 1)
    keywords = ["black friday", "cyber monday"]
    # tf1: the ad says "cyber monday", the programme says "black friday" more (top 1 of tf1), never the same way
    tf1 = _chunks([f"{AD_CYBER} emission {i} sur le black friday {i} encore black friday {i} et black friday {i}"
                   for i in range(s3_utils.AD_MIN_REPETITION)])
    # m6: "cyber monday" once, its top 1
    m6 = _chunks(["reportage de la chaine sur le cyber monday et ses consequences"], channel="m6")
    found = _contexts(pd.concat([tf1, m6]), keywords)
    assert found and all("cyber monday" in c for c in found)
    # without m6, "cyber monday" is in no top: no ad
    assert _contexts(tf1, keywords) == []


def test_find_ad_contexts_blocks_of_7_days():
    """Repetitions are counted per block of AD_WINDOW_DAYS days: one less than the threshold in two blocks is no
    ad."""
    n = s3_utils.AD_MIN_REPETITION - 1
    chunks = pd.concat([_chunks([AD] * n),
                        _chunks([AD] * n, start=T0 + timedelta(days=s3_utils.AD_WINDOW_DAYS))])
    assert _contexts(chunks) == []


# ───────────────────────── remove_ads ─────────────────────────
def test_remove_ads_unchanged_without_ad():
    text = "le journal <unk> parle du black friday"
    assert s3_utils.remove_ads(text, ["offre exceptionnelle"]) == text


def test_remove_ads_removes_context_and_unk():
    assert s3_utils.remove_ads("intro <unk> offre exceptionnelle fin", ["offre exceptionnelle"]) == "intro  fin"


# ───────────────────────── remove_ads_in_table ─────────────────────────
@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute(f"SET TimeZone='{PARIS}'")
    c.execute(f"ATTACH ':memory:' AS {DB}")
    c.execute(f"CREATE SCHEMA {DB}.{SCHEMA}")
    c.execute(f"""
        CREATE TABLE {DB}.{SCHEMA}.{TABLE} (
            id VARCHAR, channel_name VARCHAR, start TIMESTAMPTZ, start_prev TIMESTAMPTZ, start_next TIMESTAMPTZ,
            plaintext_normalized VARCHAR, plaintext_normalized_prev VARCHAR, plaintext_normalized_next VARCHAR,
            keywords_found VARCHAR)
    """)
    yield c
    c.close()


def _insert(con, rows):
    """rows: dicts with id, start, plaintext_normalized and optionally a prev neighbour."""
    df = pd.DataFrame([{"id": r["id"], "channel_name": r.get("channel_name", "tf1"), "start": r["start"],
                        "start_prev": r.get("start_prev"), "start_next": None,
                        "plaintext_normalized": r["plaintext_normalized"],
                        "plaintext_normalized_prev": r.get("plaintext_normalized_prev"),
                        "plaintext_normalized_next": None, "keywords_found": "black friday"} for r in rows])
    df[["start_prev", "start_next"]] = df[["start_prev", "start_next"]].astype("datetime64[ns, Europe/Paris]")
    con.execute(f"INSERT INTO {DB}.{SCHEMA}.{TABLE} SELECT * FROM df")


def _remove(con, periods=None):
    periods = periods or [{"id": "p", "start": D1, "end": D1 + timedelta(days=7)}]
    s3_utils.remove_ads_in_table(con, DB, SCHEMA, TABLE, periods, KEYWORDS, [])


def _rows(con):
    return con.execute(f"SELECT * FROM {DB}.{SCHEMA}.{TABLE} ORDER BY id").df().set_index("id")


def _ad_rows():
    """AD_MIN_REPETITION chunks with the ad: the even ones say the term only in the ad, the odd ones in their
    programme too."""
    return [{"id": f"ad_{i:02d}", "start": T0 + i * STEP,
             "plaintext_normalized": AD if i % 2 == 0 else f"{AD} puis le black friday dans le journal numero {i}"}
            for i in range(s3_utils.AD_MIN_REPETITION)]


def test_remove_ads_in_table_recomputes_and_deletes(con):
    """A chunk whose term was only in the ad is deleted; the others lose the ad and keep their keywords_found."""
    _insert(con, _ad_rows() + [{"id": "no_ad", "start": T0 + timedelta(hours=2),
                                "plaintext_normalized": "le black friday vu par le journal"}])
    _remove(con)
    rows = _rows(con)
    assert not any(i.startswith("ad_") and int(i[3:]) % 2 == 0 for i in rows.index)
    odd = rows[rows.index.str.startswith("ad_")]
    assert len(odd) == s3_utils.AD_MIN_REPETITION // 2
    assert not odd["plaintext_normalized"].str.contains("magasin dupont").any()
    assert (odd["keywords_found"] == "black friday").all()
    assert rows.loc["no_ad", "plaintext_normalized"] == "le black friday vu par le journal"


def test_remove_ads_in_table_cleans_neighbours(con):
    """The ad is removed from the neighbours too, and the chunk is kept with its own text."""
    neighbour_start = T0 + timedelta(hours=3)
    _insert(con, _ad_rows() + [{"id": "with_ad_neighbour", "start": neighbour_start + STEP,
                                "plaintext_normalized": "le black friday vu par le journal",
                                "start_prev": neighbour_start, "plaintext_normalized_prev": f"avant {AD}"}])
    _remove(con)
    row = _rows(con).loc["with_ad_neighbour"]
    assert "magasin dupont" not in row["plaintext_normalized_prev"]
    assert row["plaintext_normalized"] == "le black friday vu par le journal"


def test_remove_ads_in_table_deletes_margins_outside_periods(con):
    """The margin chunks are deleted, except the ones inside another period of the yaml."""
    text = "le black friday vu par le journal"
    _insert(con, [{"id": "in_period", "start": T0, "plaintext_normalized": text},
                  {"id": "margin", "start": T0 - timedelta(days=3), "plaintext_normalized": text},
                  {"id": "margin_in_other_period", "start": T0 + timedelta(days=10), "plaintext_normalized": text}])
    _remove(con, [{"id": "p1", "start": D1, "end": D1 + timedelta(days=7)},
                  {"id": "p2", "start": D1 + timedelta(days=10), "end": D1 + timedelta(days=11)}])
    assert list(_rows(con).index) == ["in_period", "margin_in_other_period"]
