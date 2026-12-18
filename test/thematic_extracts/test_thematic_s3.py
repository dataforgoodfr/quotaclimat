import hashlib
import logging
import re
from datetime import date, timedelta

import duckdb
import pandas as pd
import pytest
import yaml

import quotaclimat.data_processing.thematic_extracts.thematic_s3 as ts
import quotaclimat.data_processing.thematic_extracts.thematic_s3_utils as s3_utils

PARIS = "Europe/Paris"
DB, SCHEMA, TABLE = "barometre", "thematic_extracts", "black_friday_s3_fr"
D1 = date(2025, 3, 10)
T0 = pd.Timestamp("2025-03-10 10:00", tz=PARIS)
STEP = timedelta(minutes=2)
KEYWORDS = ["black friday"]
# an ad longer than a context (AD_CONTEXT_LENGTH), its term inside its first context
AD = ("offre exceptionnelle chez magasin dupont pour le black friday avec des remises incroyables sur tous les "
      "produits de la maison")
FIRST_CONTEXT = AD[:s3_utils.AD_CONTEXT_LENGTH].strip()


def _chunks(texts, channel="tf1", start=T0):
    """One distinct chunk per text, every 2 minutes."""
    return pd.DataFrame([{"channel_name": channel, "start": start + i * STEP, "plaintext_normalized": text}
                         for i, text in enumerate(texts)])


def _ads(chunks, first_day=D1):
    return s3_utils.find_ad_hashes(chunks, first_day)


def _programme(i):
    """Programme text different in each chunk."""
    return f"journal numero {i} et la meteo du jour {i} avec le reportage {i}"


# ───────────────────────── reading S3: exclusions and neighbours ─────────────────────────
COUNTRY_CONF = {"channels": ["tf1", "m6"], "country": "france"}
TITLES = {"tf1": "TF1", "m6": "M6", "franceinfotv": "France Info"}


def _t(hhmmss: str) -> pd.Timestamp:
    return pd.Timestamp(f"2025-03-10 {hhmmss}", tz=PARIS)


def _at(n_days: int, hhmm: str) -> pd.Timestamp:
    """hhmm (Paris time) of the day D1 + n_days."""
    return pd.Timestamp(f"{D1 + timedelta(days=n_days)} {hhmm}", tz=PARIS)


@pytest.fixture
def read_s3(monkeypatch):
    """read_s3(rows, keywords, exclusions, index): the chunks of find_thematic_chunks_and_adjacent on a fake S3 day
    made of rows (channel, start, plaintext), indexed by their text (index=True) or as returned."""
    con = duckdb.connect()
    con.execute(f"SET TimeZone='{PARIS}'")

    def read(rows, keywords, exclusions=(), index=True):
        day = pd.DataFrame(rows, columns=["channel_name", "start", "plaintext"])
        monkeypatch.setattr(s3_utils.utils, "read_day_from_s3", lambda *a, **k: day)
        chunks, n_excluded = s3_utils.find_thematic_chunks_and_adjacent(con, D1, COUNTRY_CONF, "bucket", keywords,
                                                                        list(exclusions), TITLES)
        return (chunks.set_index("plaintext_normalized") if index else chunks), n_excluded

    yield read
    con.close()


def test_read_s3_missing_day(monkeypatch):
    """A day missing in S3, of a period or of a margin, gives no chunk."""
    def missing(*args, **kwargs):
        raise FileNotFoundError("no file for this day")
    monkeypatch.setattr(s3_utils.utils, "read_day_from_s3", missing)
    con = duckdb.connect()
    for is_margin in (False, True):
        chunks, n_excluded = s3_utils.find_thematic_chunks_and_adjacent(con, D1, COUNTRY_CONF, "bucket", ["feu"],
                                                                        [], TITLES, is_margin=is_margin)
        assert chunks.empty and n_excluded == 0
    con.close()


def test_read_s3_exclusions(read_s3):
    """A chunk whose terms are all inside exclusions is dropped and counted; keywords_found keeps the terms said
    outside the exclusions only; a term cut by <unk> is found (the <unk> are removed at the reading)."""
    rows = [("tf1", _t("10:00"), "Cessez-le-feu au Proche-Orient"),
            ("tf1", _t("10:02"), "cessez le feu puis un feu de forêt"),
            ("tf1", _t("10:04"), "cessez le feu puis un incendie"),
            ("tf1", _t("10:06"), "un incendie et un feu"),
            ("tf1", _t("10:08"), "rien à voir"),
            ("tf1", _t("10:10"), "des feux <unk> de forêt")]
    chunks, n_excluded = read_s3(rows, ["feu", "incendie", "feux de forêt"], ["cessez le feu"])
    assert n_excluded == 1
    assert chunks["keywords_found"].to_dict() == {
        "cessez le feu puis un feu de foret": "feu",
        "cessez le feu puis un incendie": "incendie",
        "un incendie et un feu": "feu,incendie",
        "des feux de foret": "feux de foret"}
    # without exclusions, every chunk with a term is kept
    chunks, n_excluded = read_s3(rows, ["feu", "incendie", "feux de forêt"])
    assert n_excluded == 0 and len(chunks) == 5
    assert chunks.loc["cessez le feu au proche orient", "keywords_found"] == "feu"


def test_read_s3_removes_unk(read_s3):
    """Every <unk> is removed from the chunk and its neighbours, with one space: inside the text, at its start, at
    its end (no space after it) and in a text made of <unk> only."""
    rows = [("tf1", _t("09:58"), "<unk> <unk> avant <unk> <unk>"), ("tf1", _t("10:00"), "<unk> le <unk> feu <unk>"),
            ("tf1", _t("10:02"), "<unk> <unk>")]
    chunks, _ = read_s3(rows, ["feu"])
    assert chunks.loc["le feu", ["plaintext_normalized_prev", "plaintext_normalized_next"]].tolist() == ["avant", ""]


def test_read_s3_output_columns_timezone_and_id(read_s3):
    """The columns of the chunks (inserted BY NAME: neither more nor less), their id (the same as public.keywords),
    their channel title (France Info renamed as in the barometre), and the same result from an S3 day in UTC."""
    rows = [("tf1", _t("09:58"), "avant"),
            ("tf1", _t("10:00"), "le Black Friday"),
            ("franceinfotv", _t("10:00"), "black friday aussi")]
    chunks, _ = read_s3(rows, KEYWORDS, index=False)
    assert set(chunks.columns) == {
        "id", "channel_name", "channel_title", "start", "keywords_found", "plaintext_normalized",
        "plaintext_normalized_prev", "plaintext_normalized_next", "start_prev", "start_next"}
    assert len(chunks.columns) == 10
    # as detect_keywords.add_primary_key: sha256 of str(start in UTC) + channel_name
    assert set(chunks["id"]) == {hashlib.sha256((str(start.tz_convert("UTC")) + channel).encode()).hexdigest()
                                 for channel, start, _ in rows[1:]}
    assert chunks.set_index("channel_name")["channel_title"].to_dict() == {"tf1": "TF1",
                                                                           "franceinfotv": "France Info TV"}
    in_utc, _ = read_s3([(c, s.tz_convert("UTC"), p) for c, s, p in rows], KEYWORDS, index=False)
    pd.testing.assert_frame_equal(in_utc.sort_values("id", ignore_index=True),
                                  chunks.sort_values("id", ignore_index=True))


def test_read_s3_neighbours(read_s3):
    """The neighbours are the previous and next chunks of the same channel within GAP (included), the closest one
    on each side, normalized and not filtered by the terms or the exclusions; a neighbour that is itself thematic
    keeps its text and its start."""
    rows = [("tf1", _t("10:00:00"), "Cessez-le-feu, l'Été d'avant"),
            ("tf1", _t("10:02:30"), "un feu de forêt"),         # GAP after the previous one: adjacent
            ("m6", _t("10:03:00"), "autre chaîne"),             # other channel: never a neighbour of tf1
            ("tf1", _t("10:04:30"), "un autre feu"),            # thematic and neighbour of the one before
            ("tf1", _t("10:10:00"), "feu isolé"),               # more than GAP from both sides
            ("tf1", _t("10:20:00"), "loin après")]
    chunks, _ = read_s3(rows, ["feu"], ["cessez le feu"])

    forest = chunks.loc["un feu de foret"]
    assert forest["plaintext_normalized_prev"] == "cessez le feu, l ete d avant"
    assert forest["start_prev"] == _t("10:00:00")
    assert forest["plaintext_normalized_next"] == "un autre feu" and forest["start_next"] == _t("10:04:30")

    other = chunks.loc["un autre feu"]
    assert other["plaintext_normalized_prev"] == "un feu de foret" and other["start_prev"] == _t("10:02:30")
    assert pd.isna(other["plaintext_normalized_next"]) and pd.isna(other["start_next"])

    alone = chunks.loc["feu isole"]
    assert pd.isna(alone["plaintext_normalized_prev"]) and pd.isna(alone["start_prev"])
    assert pd.isna(alone["plaintext_normalized_next"]) and pd.isna(alone["start_next"])
    # the neighbour "cessez le feu" is not a thematic chunk itself (only an exclusion)
    assert "cessez le feu, l ete d avant" not in chunks.index

    # two chunks on each side within GAP: the closest one
    chunks, _ = read_s3([("tf1", _t("09:58"), "loin avant"), ("tf1", _t("09:59"), "proche avant"),
                         ("tf1", _t("10:00"), "le feu"),
                         ("tf1", _t("10:01"), "proche apres"), ("tf1", _t("10:02"), "loin apres")], ["feu"])
    assert chunks.loc["le feu", ["plaintext_normalized_prev", "start_prev", "plaintext_normalized_next",
                                 "start_next"]].tolist() == ["proche avant", _t("09:59"), "proche apres", _t("10:01")]


def test_read_s3_shared_neighbour_counted_once(read_s3):
    """A chunk between two thematic chunks is the next of the first and the previous of the second with the same
    start, so the distinct chunks counted for the ads hold it once (3 chunks, not 4)."""
    rows = [("tf1", _t("10:00"), "le feu a"), ("tf1", _t("10:02"), "entre les deux"), ("tf1", _t("10:04"), "le feu b")]
    chunks, _ = read_s3(rows, ["feu"], index=False)
    a, b = chunks.set_index("plaintext_normalized").loc[["le feu a", "le feu b"]].to_dict("records")
    assert a["plaintext_normalized_next"] == b["plaintext_normalized_prev"] == "entre les deux"
    assert a["start_next"] == b["start_prev"] == _t("10:02")
    assert len(s3_utils.distinct_chunks(chunks[s3_utils.CHUNK_COLUMNS])) == 3


# ───────────────────────── find_ad_hashes ─────────────────────────
def test_find_ad_hashes_repetitions():
    """What counts as a repetition: a context said in AD_MIN_REPETITION distinct chunks of a week, all channels
    together, is an ad; the programme text, different in each chunk, is not."""
    n = s3_utils.AD_MIN_REPETITION
    ads = _ads(_chunks([f"{_programme(i)} {AD}" for i in range(n)]))
    # every context starting in the ad, none starting in the programme (each one says its number)
    assert ads == {h for _, _, h in s3_utils.word_contexts(AD)}
    # one chunk less: no ad
    assert _ads(_chunks([AD] * (n - 1))) == set()
    # the last chunk on another channel: still an ad
    chunks = pd.concat([_chunks([AD] * (n - 1)), _chunks([AD], channel="m6")])
    assert s3_utils.context_hash(FIRST_CONTEXT) in _ads(chunks)
    # repeated in one chunk only: no ad
    assert _ads(_chunks([" ".join([AD] * n)])) == set()
    # one less than the threshold in each of two weeks of AD_WINDOW_DAYS days: no ad
    chunks = pd.concat([_chunks([AD] * (n - 1)),
                        _chunks([AD] * (n - 1), start=T0 + timedelta(days=s3_utils.AD_WINDOW_DAYS))])
    assert _ads(chunks) == set()


def test_word_contexts_min_length():
    """A context shorter than AD_MIN_LENGTH_CONTEXT (end of the text) is ignored: an ad of that length said at the
    end of the chunks is found, one character less and it is not."""
    n_min, n = s3_utils.AD_MIN_LENGTH_CONTEXT, s3_utils.AD_MIN_REPETITION
    text = "le journal parle du black friday ce soir"
    assert [start for start, _, _ in s3_utils.word_contexts(text)] == \
        [m.start() for m in re.finditer(r"\b\w", text) if len(text[m.start():].strip()) >= n_min]
    spot = "promo chez dupont ok"
    assert len(spot) == n_min
    assert s3_utils.context_hash(spot) in _ads(_chunks([f"{_programme(i)} {spot}" for i in range(n)]))
    assert _ads(_chunks([f"{_programme(i)} {spot[:-1]}" for i in range(n)])) == set()


# ───────────────────────── remove_ads ─────────────────────────
def test_remove_ads_left_to_right():
    """The first context that is an ad is removed whole; the words it covers are not read again, and the rest of the
    ad stays unless its own context is an ad too. Without any ad, the text is unchanged."""
    first = {s3_utils.context_hash(FIRST_CONTEXT)}
    rest = AD[len(FIRST_CONTEXT):]
    text = "le journal parle du black friday"
    assert s3_utils.remove_ads(text, first) == text
    assert s3_utils.remove_ads(f"intro {AD}", first) == f"intro {rest}"
    # every context of the ad is an ad: the rest is removed too, from the next word (the end of the word cut by the
    # first context stays)
    all_contexts = {h for _, _, h in s3_utils.word_contexts(AD)}
    assert s3_utils.remove_ads(f"intro {AD}", all_contexts) == f"intro {rest[:rest.index(' ') + 1]}"


# ───────────────────────── remove_ads_in_period ─────────────────────────
PERIOD = {"id": "p", "start": D1, "end": D1 + timedelta(days=7)}
NO_MARGIN = pd.DataFrame(columns=s3_utils.CHUNK_COLUMNS)


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute(f"SET TimeZone='{PARIS}'")
    c.execute(f"ATTACH ':memory:' AS {DB}")
    c.execute(f"CREATE SCHEMA {DB}.{SCHEMA}")
    s3_utils.create_thematic_s3_table(c, False, TABLE, DB, SCHEMA)
    yield c
    c.close()


def _df(rows):
    """rows: dicts with id, start, plaintext_normalized and optionally a prev neighbour, as read in S3."""
    df = pd.DataFrame([{"id": r["id"], "channel_name": r.get("channel_name", "tf1"), "channel_title": "TF1",
                        "period": "p", "country": "france", "start": r["start"],
                        "start_prev": r.get("start_prev"), "start_next": None,
                        "plaintext_normalized": r["plaintext_normalized"],
                        "plaintext_normalized_prev": r.get("plaintext_normalized_prev"),
                        "plaintext_normalized_next": None, "keywords_found": "black friday"} for r in rows])
    df[["start_prev", "start_next"]] = df[["start_prev", "start_next"]].astype("datetime64[ns, Europe/Paris]")
    return df


def _insert(con, rows):
    """Ingested as the job does it (texts with ads kept, is_ad NULL), all on the day of T0."""
    s3_utils.ingest_day(con, _df(rows), D1, f"{DB}.{SCHEMA}.{TABLE}")


def _remove(con, margin_chunks=NO_MARGIN):
    s3_utils.remove_ads_in_period(con, f"{DB}.{SCHEMA}.{TABLE}", PERIOD, margin_chunks, KEYWORDS, [])


def _rows(con):
    return con.execute(f"SELECT * FROM {DB}.{SCHEMA}.{TABLE} ORDER BY id").df().set_index("id")


def _ad_rows():
    """AD_MIN_REPETITION chunks with the ad: the even ones say the term only in the ad, the odd ones in their
    programme too."""
    return [{"id": f"ad_{i:02d}", "start": T0 + i * STEP,
             "plaintext_normalized": AD if i % 2 == 0 else f"{AD} puis le black friday dans le journal numero {i}"}
            for i in range(s3_utils.AD_MIN_REPETITION)]


def test_remove_ads_in_period_cleans_and_flags(con):
    """A chunk whose term was only in the ad is kept with is_ad; the others lose the ad, keep their keywords_found
    and are not is_ad; the ad is removed from the neighbours too, the chunk keeping its own text; a chunk without
    ad is unchanged; the texts as read in S3 stay in *_with_ads."""
    text = "le black friday vu par le journal"
    neighbour_start = T0 + timedelta(hours=3)
    _insert(con, _ad_rows() + [
        {"id": "no_ad", "start": T0 + timedelta(hours=2), "plaintext_normalized": text},
        {"id": "with_ad_neighbour", "start": neighbour_start + STEP, "plaintext_normalized": text,
         "start_prev": neighbour_start, "plaintext_normalized_prev": f"avant {AD}"}])
    _remove(con)
    rows = _rows(con)
    ads = rows[rows.index.str.startswith("ad_")]
    even = ads[[int(i[3:]) % 2 == 0 for i in ads.index]]
    assert even["is_ad"].all() and (even["keywords_found"] == "").all()
    odd = ads.drop(even.index)
    assert not odd["is_ad"].any() and (odd["keywords_found"] == "black friday").all()
    assert not ads["plaintext_normalized"].str.contains("magasin dupont").any()
    assert ads["plaintext_normalized_with_ads"].str.contains("magasin dupont").all()
    assert rows.loc["no_ad", "plaintext_normalized"] == text and not rows.loc["no_ad", "is_ad"]
    assert "magasin dupont" not in rows.loc["with_ad_neighbour", "plaintext_normalized_prev"]
    assert rows.loc["with_ad_neighbour", "plaintext_normalized"] == text


def test_remove_ads_in_period_high_risk_of_ads(con):
    """With high_risk_of_ads, a chunk whose own text lost an ad is is_ad even with a term left (it keeps its
    keywords_found); a chunk without ad, or whose neighbour only lost one, is kept."""
    text = "le black friday vu par le journal"
    neighbour_start = T0 + timedelta(hours=3)
    _insert(con, _ad_rows() + [
        {"id": "no_ad", "start": T0 + timedelta(hours=2), "plaintext_normalized": text},
        {"id": "with_ad_neighbour", "start": neighbour_start + STEP, "plaintext_normalized": text,
         "start_prev": neighbour_start, "plaintext_normalized_prev": f"avant {AD}"}])
    s3_utils.remove_ads_in_period(con, f"{DB}.{SCHEMA}.{TABLE}", PERIOD, NO_MARGIN, KEYWORDS, [],
                                  high_risk_of_ads=True)
    rows = _rows(con)
    ads = rows[rows.index.str.startswith("ad_")]
    assert ads["is_ad"].all()
    odd = ads[[int(i[3:]) % 2 == 1 for i in ads.index]]
    assert (odd["keywords_found"] == "black friday").all()
    assert not rows.loc["no_ad", "is_ad"] and not rows.loc["with_ad_neighbour", "is_ad"]
    assert "magasin dupont" not in rows.loc["with_ad_neighbour", "plaintext_normalized_prev"]


def test_remove_ads_in_period_margins_and_resume(con):
    """The margins, only in memory, are weeks where the ads are found too (removed from the whole period); a rerun
    recomputes every row from its texts as read in S3, so a resumed run gives the same table as a full one;
    days_in_table and periods_with_new_chunks drive the resume."""
    table = f"{DB}.{SCHEMA}.{TABLE}"
    _insert(con, _ad_rows()[:-1])  # one chunk less than the threshold in the period
    assert s3_utils.days_in_table(con, table) == {D1}
    assert s3_utils.periods_with_new_chunks(con, table, [PERIOD]) == [PERIOD]
    _remove(con)
    assert not _rows(con)["is_ad"].any()
    assert s3_utils.periods_with_new_chunks(con, table, [PERIOD]) == []
    # the ad repeated in the week before the period (margin): found, removed from the texts with ads of the period
    margin = _df([{"id": f"margin_{i}", "start": T0 - timedelta(days=2) + i * STEP, "plaintext_normalized": AD}
                  for i in range(s3_utils.AD_MIN_REPETITION)])
    _remove(con, margin[s3_utils.CHUNK_COLUMNS])
    cleaned = _rows(con)
    assert cleaned.loc["ad_00", "is_ad"] and not cleaned.index.str.startswith("margin").any()
    assert not cleaned["plaintext_normalized"].str.contains("magasin dupont").any()


# ───────────────────────── run ─────────────────────────
class Env:
    """Everything run() needs, with no Postgres and no S3: the barometre in memory, a fake S3 (s3_rows: channel,
    start, plaintext; the days of failing_days fail, those of missing_days are missing in S3, read_days lists the
    days read), the yml of black_friday
    (one period PERIOD by default) and the variables of thematic_s3."""

    def __init__(self, monkeypatch, tmp_path):
        self.monkeypatch = monkeypatch
        self.con = duckdb.connect()
        self.con.execute(f"SET TimeZone='{PARIS}'")
        self.con.execute(f"ATTACH ':memory:' AS {DB}")
        self.con.execute(f"CREATE SCHEMA {DB}.{SCHEMA}")
        self.table = f"{DB}.{SCHEMA}.{TABLE}"
        self.s3_rows, self.read_days, self.failing_days, self.missing_days = [], [], set(), set()
        self.yml = tmp_path / "thematic.yml"
        self.set_periods([PERIOD])
        monkeypatch.setattr(ts, "THEMATIC_YML", self.yml)
        monkeypatch.setattr(ts.duckdb, "connect", lambda *a, **k: self.con)
        monkeypatch.setattr(ts.utils, "configure_barometre_source", lambda *a, **k: None)
        monkeypatch.setattr(ts.utils, "_configure_s3", lambda *a, **k: None)
        monkeypatch.setattr(ts.utils, "USERS_TO_GRANT", [])
        monkeypatch.setattr(ts.utils, "read_day_from_s3", self.read_day_from_s3)
        for name, value in dict(THEMATIC="black_friday", COUNTRY="france", COUNTRY_CONF=ts.utils.COUNTRIES["france"],
                                DRY_RUN=False, HIGH_RISK_OF_ADS=False, POSTGRES_USER="u", POSTGRES_PASSWORD="p",
                                POSTGRES_HOST="h", POSTGRES_PORT="5432", POSTGRES_DB=DB, S3_ENDPOINT_URL="http://s3",
                                S3_REGION="r", S3_ACCESS_KEY="a", S3_SECRET_KEY="s",
                                S3_BUCKET_NAME="bucket").items():
            monkeypatch.setattr(ts, name, value, raising=False)

    def read_day_from_s3(self, _con, day, channels, country, bucket):
        self.read_days.append(day)
        if day in self.failing_days:
            raise RuntimeError(f"S3 unreachable on {day}")
        if day in self.missing_days:
            raise FileNotFoundError(f"No parquet found on S3 for {day}")
        day_df = pd.DataFrame([r for r in self.s3_rows if r[1].date() == day],
                              columns=["channel_name", "start", "plaintext"])
        return day_df.astype({"start": f"datetime64[ns, {PARIS}]"})  # typed even for a day without any chunk

    def set_periods(self, periods):
        self.yml.write_text(yaml.safe_dump({"black_friday": {
            "keywords": {"french": {"core_terms": KEYWORDS}},
            "periodes": {"france": [{"id": p["id"], "start": p["start"], "end": p["end"]} for p in periods]}}}))

    def run(self, mode="new", dry_run=False):
        self.read_days.clear()
        self.monkeypatch.setattr(ts, "MODE", mode, raising=False)
        self.monkeypatch.setattr(ts, "DRY_RUN", dry_run, raising=False)
        ts.run()

    def rows(self):
        return _rows(self.con).drop(columns="created_at")

    def exists(self):
        return ts.utils.destination_table_exists(self.con, TABLE, DB, SCHEMA)

    def insert_old_row(self, id_, start):
        """A row of an earlier run, its ads already removed."""
        self.con.execute(f"""
            INSERT INTO {self.table} (id, channel_name, period, start, plaintext_normalized,
                plaintext_normalized_with_ads, is_ad, country)
            VALUES (?, 'tf1', 'p', ?, 'ancien black friday', 'ancien black friday', false, 'france')""", [id_, start])


@pytest.fixture
def env(monkeypatch, tmp_path):
    e = Env(monkeypatch, tmp_path)
    yield e
    e.con.close()


def test_run_ingests_every_period_into_one_table(env):
    """Two non-contiguous periods go into the same table, each row with its period id and the country; the days
    outside the periods are not read (except as margins, never written); only the thematic chunks are rows, their
    neighbours ingested normalized, with their start (NULL without neighbour)."""
    env.set_periods([{"id": "p1", "start": D1, "end": D1 + timedelta(days=1)},
                     {"id": "p2", "start": D1 + timedelta(days=3), "end": D1 + timedelta(days=4)}])
    env.s3_rows = [("tf1", _at(0, "09:58"), "L'Été"), ("tf1", _at(0, "10:00"), "le Black Friday"),
                   ("tf1", _at(0, "10:02"), "la suite"),
                   ("tf1", _at(1, "10:00"), "black friday hors periode"),
                   ("tf1", _at(3, "10:00"), "black friday encore"), ("tf1", _at(3, "10:02"), "la suite")]
    env.run()
    assert env.read_days[:2] == [D1, D1 + timedelta(days=3)]  # the days of the periods, then the margins
    assert env.con.execute(
        f"SELECT period, CAST(start AT TIME ZONE '{PARIS}' AS DATE), country, count(*) FROM {env.table} "
        f"GROUP BY ALL ORDER BY 2").fetchall() == [("p1", D1, "france", 1), ("p2", D1 + timedelta(days=3), "france", 1)]
    assert env.con.execute(
        f"SELECT plaintext_normalized, plaintext_normalized_prev, plaintext_normalized_next, "
        f"strftime(start_prev AT TIME ZONE '{PARIS}', '%H:%M'), strftime(start_next AT TIME ZONE '{PARIS}', '%H:%M') "
        f"FROM {env.table} ORDER BY start").fetchall() == [
        ("le black friday", "l ete", "la suite", "09:58", "10:02"),
        ("black friday encore", None, "la suite", None, "10:02")]


def test_run_stops_at_first_failing_day(env):
    """A day that fails stops the run: the days before are in the table, the days after are not read, and the ads
    are not removed (is_ad NULL, the margins not read)."""
    env.set_periods([{"id": "p", "start": D1, "end": D1 + timedelta(days=3)}])
    env.s3_rows = [("tf1", _at(n, "10:00"), f"black friday jour {n}") for n in range(3)]
    env.failing_days = {D1 + timedelta(days=1)}
    with pytest.raises(RuntimeError, match="Run stopped"):
        env.run()
    assert env.read_days == [D1, D1 + timedelta(days=1)]
    assert s3_utils.days_in_table(env.con, env.table) == {D1}
    assert env.rows()["is_ad"].isna().all()


def test_run_skips_missing_days(env):
    """A day missing in S3, of the period or of a margin, is skipped: the run goes on and removes the ads."""
    env.set_periods([{"id": "p", "start": D1, "end": D1 + timedelta(days=3)}])
    env.s3_rows = [("tf1", _at(n, "10:00"), f"black friday jour {n}") for n in range(3)]
    env.missing_days = {D1 + timedelta(days=1), D1 - timedelta(days=1)}
    env.run()
    assert s3_utils.days_in_table(env.con, env.table) == {D1, D1 + timedelta(days=2)}
    assert env.rows()["is_ad"].notna().all()


def test_run_fails_after_the_report_with_too_many_missing_days(env):
    """More than MAX_MISSING_DAYS days missing in S3 (periods and margins) fail the run, once the table is written
    and the ads removed."""
    env.set_periods([{"id": "p", "start": D1, "end": D1 + timedelta(days=3)}])
    env.s3_rows = [("tf1", _at(n, "10:00"), f"black friday jour {n}") for n in range(3)]
    env.missing_days = {D1 + timedelta(days=1), D1 - timedelta(days=1), D1 - timedelta(days=2)}
    with pytest.raises(RuntimeError, match="3 days missing in S3"):
        env.run()
    assert s3_utils.days_in_table(env.con, env.table) == {D1, D1 + timedelta(days=2)}
    assert env.rows()["is_ad"].notna().all()


def test_run_leaves_no_partial_day_when_insert_fails(env, monkeypatch):
    """An insertion that fails leaves no row of its day (even the valid ones), the day before stays in the table
    and the day after is not read."""
    env.set_periods([{"id": "p", "start": D1, "end": D1 + timedelta(days=3)}])
    env.s3_rows = [("tf1", _at(n, hhmm), f"black friday jour {n} a {hhmm}") for n in range(3)
                   for hhmm in ("10:00", "11:00")]
    find = s3_utils.find_thematic_chunks_and_adjacent

    def with_invalid_chunk(con, day, *args, **kwargs):
        chunks, n_excluded = find(con, day, *args, **kwargs)
        if day == D1 + timedelta(days=1):  # its second chunk without text: NOT NULL violation at the insertion
            chunks.loc[chunks.index[1], "plaintext_normalized"] = None
        return chunks, n_excluded

    monkeypatch.setattr(ts.s3_utils, "find_thematic_chunks_and_adjacent", with_invalid_chunk)
    with pytest.raises(RuntimeError, match="Run stopped"):
        env.run()
    assert env.read_days == [D1, D1 + timedelta(days=1)]
    assert s3_utils.days_in_table(env.con, env.table) == {D1}
    assert len(env.rows()) == 2


def test_run_modes_new_and_resume_check_the_table(env):
    """MODE=resume refuses a missing table and MODE=new an existing one: nothing is read, nothing is changed."""
    env.s3_rows = [("tf1", T0, "le black friday")]
    with pytest.raises(ValueError, match="does not exist"):
        env.run("resume")
    assert env.read_days == [] and not env.exists()
    env.run("new")
    before = env.rows()
    with pytest.raises(ValueError, match="already exists"):
        env.run("new")
    assert env.read_days == []
    pd.testing.assert_frame_equal(env.rows(), before)


def test_run_reset_clears_existing_destination(env):
    """MODE=reset empties the table before ingesting: the rows of an earlier run that S3 no longer gives are gone."""
    env.s3_rows = [("tf1", T0, "le black friday")]
    env.run("new")
    env.insert_old_row("old_1", T0 + timedelta(hours=1))
    env.insert_old_row("old_2", T0 + timedelta(hours=2))
    env.run("reset")
    rows = env.rows()
    assert len(rows) == 1 and not rows.index.str.startswith("old").any()


def test_run_dry_run_writes_nothing_and_counts_chunks(env, caplog):
    """DRY_RUN writes nothing: MODE=new creates no table, MODE=reset neither clears nor fills it, no ad is removed
    (the margins are not read); the number of chunks that would be ingested is logged."""
    env.s3_rows = [("tf1", T0, "le black friday"), ("tf1", T0 + timedelta(days=1), "encore le black friday")]
    with caplog.at_level(logging.INFO):
        env.run("new", dry_run=True)
    assert not env.exists()
    assert "DRY_RUN: 2 chunks would have been ingested" in caplog.text

    s3_utils.create_thematic_s3_table(env.con, False, TABLE, DB, SCHEMA)
    env.insert_old_row("old", T0 + timedelta(hours=1))
    env.run("reset", dry_run=True)
    assert list(env.rows().index) == ["old"]
    assert env.read_days == [D1 + timedelta(days=i) for i in range(7)]


def test_run_check_counts_missing_neighbours(env):
    """The report of check_thematic_s3 counts the kept chunks without previous / next neighbour, per channel, and
    their share of the sides."""
    env.s3_rows = [("tf1", _at(0, "10:00"), "le black friday"), ("tf1", _at(0, "10:02"), "la suite"),
                   ("tf1", _at(0, "14:00"), "black friday tout seul"),
                   ("m6", _at(0, "09:58"), "avant"), ("m6", _at(0, "10:00"), "black friday sur m6"),
                   ("m6", _at(0, "10:02"), "apres")]
    env.run()
    report = s3_utils.check_thematic_s3(env.con, env.table, False).set_index("channel_name")
    # tf1: 10:00 has only a next neighbour, 14:00 has none; m6: both
    assert report["missing_prev"].to_dict() == {"tf1": 2, "m6": 0}
    assert report["missing_next"].to_dict() == {"tf1": 1, "m6": 0}
    assert report["pct_missing_adj"].to_dict() == {"tf1": 75.0, "m6": 0.0}


def test_run_resume(env):
    """A run stopped on a failing day, then MODE=resume: only the days missing in the table are read (the days
    without any chunk are read again), the margins are read with the ads and never written, every row is
    cleaned and flagged, and the table is the same as after a full run (MODE=reset)."""
    # S3: the ad in AD_MIN_REPETITION chunks on D1 (even ones: the term only in the ad), a programme on D1 + 2,
    # the ad once more on D1 + 4, the day that fails in the first run
    env.s3_rows = [("tf1", r["start"], r["plaintext_normalized"]) for r in _ad_rows()]
    env.s3_rows += [("tf1", T0 + timedelta(days=2), "le black friday vu par le journal"),
                    ("tf1", T0 + timedelta(days=4), AD)]
    env.failing_days = {D1 + timedelta(days=4)}

    period_days = [D1 + timedelta(days=i) for i in range(7)]
    with pytest.raises(RuntimeError):
        env.run("new")
    assert s3_utils.days_in_table(env.con, env.table) == {D1, D1 + timedelta(days=2)}
    assert env.rows()["is_ad"].isna().all()  # stopped before the ads

    env.failing_days.clear()
    env.run("resume")
    resumed = env.rows()
    # the days missing in the table, then the 14 margin days
    assert [d for d in env.read_days if d in period_days] == [d for d in period_days if d.day in (11, 13, 14, 15, 16)]
    assert len([d for d in env.read_days if d not in period_days]) == 2 * s3_utils.AD_MARGIN_DAYS
    assert resumed["start"].dt.date.isin(period_days).all()  # no margin row
    assert resumed["is_ad"].notna().all()
    assert resumed["is_ad"].sum() == s3_utils.AD_MIN_REPETITION // 2 + 2  # even ad chunks and the one of D1 + 4
    assert not resumed["plaintext_normalized"].str.contains("magasin dupont").any()

    env.run("reset")
    pd.testing.assert_frame_equal(resumed, env.rows())
    report = s3_utils.check_thematic_s3(env.con, env.table, False).set_index("channel_name")
    assert report.loc["tf1", ["n_chunks", "n_is_ad", "n_kept", "n_ad_removed"]].tolist() == \
        [len(resumed), resumed["is_ad"].sum(), (~resumed["is_ad"]).sum(), s3_utils.AD_MIN_REPETITION // 2]


# ───────────────────────── clear ─────────────────────────
def test_clear_accepts_the_s3_table(con):
    """The name of the thematic_s3 table (make_destination_table_name) is accepted by clear_destination_table
    (MODE=reset), which empties it."""
    assert s3_utils.utils.make_destination_table_name("black_friday", ts.MEDIA_TYPE, "fr") == TABLE
    _insert(con, [{"id": "a", "start": T0, "plaintext_normalized": "le black friday"}])
    s3_utils.utils.clear_destination_table(con, False, TABLE, DB, SCHEMA)
    assert _rows(con).empty
