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
    outside the exclusions only; the terms are searched without the <unk> tokens, kept in the stored text."""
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
        "des feux <unk> de foret": "feux de foret"}
    # without exclusions, every chunk with a term is kept
    chunks, n_excluded = read_s3(rows, ["feu", "incendie", "feux de forêt"])
    assert n_excluded == 0 and len(chunks) == 5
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


# ───────────────────────── find_ad_hashes ─────────────────────────
def test_find_ad_hashes_repetitions():
    """What counts as a repetition: a context said in AD_MIN_REPETITION distinct chunks of a week, all channels
    together and without <unk>, is an ad; the programme text, different in each chunk, is not."""
    n = s3_utils.AD_MIN_REPETITION
    ads = _ads(_chunks([f"{_programme(i)} {AD}" for i in range(n)]))
    # every context starting in the ad, none starting in the programme (each one says its number)
    assert ads == {h for _, _, h in s3_utils.word_contexts(AD)}
    # one chunk less: no ad
    assert _ads(_chunks([AD] * (n - 1))) == set()
    # the last chunk on another channel, with a <unk>: still an ad
    chunks = pd.concat([_chunks([AD] * (n - 1)), _chunks([AD.replace("pour le", "pour <unk> le")], channel="m6")])
    assert s3_utils.context_hash(FIRST_CONTEXT) in _ads(chunks)
    # repeated in one chunk only: no ad
    assert _ads(_chunks([" ".join([AD] * n)])) == set()
    # one less than the threshold in each of two weeks of AD_WINDOW_DAYS days: no ad
    chunks = pd.concat([_chunks([AD] * (n - 1)),
                        _chunks([AD] * (n - 1), start=T0 + timedelta(days=s3_utils.AD_WINDOW_DAYS))])
    assert _ads(chunks) == set()


# ───────────────────────── remove_ads ─────────────────────────
def test_remove_ads_left_to_right_and_unk():
    """The first context that is an ad is removed whole, with the <unk> of the text; the words it covers are not
    read again, and the rest of the ad stays unless its own context is an ad too. Without any ad, the text is
    unchanged, <unk> included."""
    first = {s3_utils.context_hash(FIRST_CONTEXT)}
    rest = AD[len(FIRST_CONTEXT):]
    text = "le journal <unk> parle du black friday"
    assert s3_utils.remove_ads(text, first) == text
    assert s3_utils.remove_ads(f"intro <unk> {AD}", first) == f"intro {rest}"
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
    ad is unchanged; the texts as read in S3 stay in *_with_ads; a term cut by <unk> is still found."""
    text = "le black friday vu par le journal"
    neighbour_start = T0 + timedelta(hours=3)
    _insert(con, _ad_rows() + [
        {"id": "no_ad", "start": T0 + timedelta(hours=2), "plaintext_normalized": text},
        {"id": "unk", "start": T0 + timedelta(hours=4), "plaintext_normalized": "le black <unk> friday du journal"},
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
    assert rows.loc["unk", "keywords_found"] == "black friday" and not rows.loc["unk", "is_ad"]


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
def test_run_resume(monkeypatch, tmp_path):
    """A run stopped on a failing day, then MODE=resume: only the days missing in the table are read (the days
    without any chunk are read again), the margins are read with the ads and never written, every row is
    cleaned and flagged, and the table is the same as after a full run (MODE=reset)."""
    con = duckdb.connect()
    con.execute(f"SET TimeZone='{PARIS}'")
    con.execute(f"ATTACH ':memory:' AS {DB}")
    con.execute(f"CREATE SCHEMA {DB}.{SCHEMA}")
    # S3: the ad in AD_MIN_REPETITION chunks on D1 (even ones: the term only in the ad), a programme on D1 + 2,
    # the ad once more on D1 + 4, the day that fails in the first run
    s3_rows = [("tf1", r["start"], r["plaintext_normalized"]) for r in _ad_rows()]
    s3_rows += [("tf1", T0 + timedelta(days=2), "le black friday vu par le journal"),
                ("tf1", T0 + timedelta(days=4), AD)]
    read_days, failing_days = [], {D1 + timedelta(days=4)}

    def read_day_from_s3(_con, day, channels, country, bucket):
        read_days.append(day)
        if day in failing_days:
            raise FileNotFoundError(f"No parquet found on S3 for {day}")
        day_df = pd.DataFrame([r for r in s3_rows if r[1].date() == day], columns=["channel_name", "start", "plaintext"])
        return day_df.astype({"start": f"datetime64[ns, {PARIS}]"})  # typed even for a day without any chunk

    yml = tmp_path / "thematic.yml"
    yml.write_text(yaml.safe_dump({"black_friday": {
        "keywords": {"french": {"core_terms": KEYWORDS}},
        "periodes": {"france": [{"id": "p", "start": PERIOD["start"], "end": PERIOD["end"]}]}}}))
    monkeypatch.setattr(ts, "THEMATIC_YML", yml)
    monkeypatch.setattr(ts.duckdb, "connect", lambda *a, **k: con)
    monkeypatch.setattr(ts.utils, "configure_barometre_source", lambda *a, **k: None)
    monkeypatch.setattr(ts.utils, "_configure_s3", lambda *a, **k: None)
    monkeypatch.setattr(ts.utils, "USERS_TO_GRANT", [])
    monkeypatch.setattr(ts.utils, "read_day_from_s3", read_day_from_s3)
    for name, value in dict(THEMATIC="black_friday", COUNTRY="france", COUNTRY_CONF=ts.utils.COUNTRIES["france"],
                            DRY_RUN=False, POSTGRES_USER="u", POSTGRES_PASSWORD="p", POSTGRES_HOST="h",
                            POSTGRES_PORT="5432", POSTGRES_DB=DB, S3_ENDPOINT_URL="http://s3", S3_REGION="r",
                            S3_ACCESS_KEY="a", S3_SECRET_KEY="s", S3_BUCKET_NAME="bucket").items():
        monkeypatch.setattr(ts, name, value, raising=False)

    def run(mode):
        read_days.clear()
        monkeypatch.setattr(ts, "MODE", mode, raising=False)
        ts.run()
        return _rows(con).drop(columns="created_at")

    period_days = [D1 + timedelta(days=i) for i in range(7)]
    with pytest.raises(RuntimeError):
        run("new")
    assert s3_utils.days_in_table(con, f"{DB}.{SCHEMA}.{TABLE}") == {D1, D1 + timedelta(days=2)}
    assert _rows(con)["is_ad"].isna().all()  # stopped before the ads

    failing_days.clear()
    resumed = run("resume")
    # the days missing in the table, then the 14 margin days
    assert [d for d in read_days if d in period_days] == [d for d in period_days if d.day in (11, 13, 14, 15, 16)]
    assert len([d for d in read_days if d not in period_days]) == 2 * s3_utils.AD_MARGIN_DAYS
    assert resumed["start"].dt.date.isin(period_days).all()  # no margin row
    assert resumed["is_ad"].notna().all()
    assert resumed["is_ad"].sum() == s3_utils.AD_MIN_REPETITION // 2 + 2  # even ad chunks and the one of D1 + 4
    assert not resumed["plaintext_normalized"].str.contains("magasin dupont").any()

    pd.testing.assert_frame_equal(resumed, run("reset"))
    report = s3_utils.check_thematic_s3(con, f"{DB}.{SCHEMA}.{TABLE}", False).set_index("channel_name")
    assert report.loc["tf1", ["n_chunks", "n_is_ad", "n_kept", "n_ad_removed"]].tolist() == \
        [len(resumed), resumed["is_ad"].sum(), (~resumed["is_ad"]).sum(), s3_utils.AD_MIN_REPETITION // 2]
    con.close()
