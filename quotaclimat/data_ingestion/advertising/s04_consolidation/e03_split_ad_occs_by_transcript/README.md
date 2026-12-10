# e03_split_ad_occs_by_transcript

Finds the ads whose occurrences are not all the same spot, from what is said during each broadcast. It is meant to
replace `e03_split_mixed_ads` (mosaics of frames, too slow to extract): the mosaic job will be removed when the
split itself is written here.

**Status: analysis only.** The job stores the transcripts and writes a report of its decisions to the advertising
bucket. It splits nothing yet (`SPLIT_APPLY=true` is refused): the split (new ads with their own video and
fingerprints, re-export of the video of each group) comes in a second step.

Every ad is concerned, classified or not: an ad split before its classification is classified once per spot; a
classified ad found mixed is split the same way and its new ads are classified again.

## Source: mediatree's transcripts

Bucket `mediatree` (not the videos' bucket), one parquet file per show and channel, partitioned
`year=YYYY/month=M/day=D/channel=<channel>/`, in Paris days. The folder of a day holds the shows that start on it.
Columns read:

| Column | Content |
|---|---|
| `start` | start of the 2-minute chunk (timestamp with time zone) |
| `srt` | list of words `{cts_in_ms, duration_ms, text}`, `cts_in_ms` in milliseconds since the epoch |

The timing of a word is precise to about one second. Mediatree's API is not called: only the bucket is read
(DuckDB `read_parquet` over S3, `BUCKET`/`BUCKET_SECRET`), one Paris day and channel at a time, the previous day
included (a show started before midnight).

An occurrence is `not_covered` when no chunk of the bucket covers its start and its end: mediatree's transcripts only
keep a few minutes around the shows, while the detection looks further around them, so the occurrences far from a
show have no transcript. They are not lost: they follow the majority of their channel and week (see below).

## Table `advertising.occurrence_transcript`

One row per broadcast, keyed by `(channel_name, occurrence_date, duration_ms)`, not by the occurrence id: the text
stays when an occurrence moves to another ad (merge, correction, split) or is recreated by a new detection.
`duration_ms` is `round(ad.duration_sec * 1000)`, computed in SQL on both sides of the join.

| Column | Content |
|---|---|
| `channel_name`, `occurrence_date` (naive UTC, like `ad_occurrence`), `duration_ms` | the broadcast |
| `transcript` | words between `start - margin_ms` and `start + duration + margin_ms`, in order, separated by spaces; empty when none |
| `nb_words` | number of words |
| `margin_ms` | margin used; a change of `TRANSCRIPT_MARGIN_MS` re-extracts every row |
| `status` | `ok` (words found), `empty` (covered by a chunk, no word: music, silence), `not_covered` |
| `created_at`, `updated_at` | |

The text of the whole broadcast is stored rather than the words with their timing: the analysis only needs the text,
and the timed words stay in the bucket. `RETRY_NOT_COVERED=true` reads the `not_covered` rows again (mediatree may
add files later).

## Steps (`STEPS`, default `extract,analyse`)

1. **extract**: for every live occurrence of a live ad in the window (deleted, merged, split ads and ads without data
   left out, as in `e03_split_mixed_ads`), stores the missing rows of the table. Work split by channel and UTC month,
   `EXTRACT_WORKERS` in parallel, one commit per Paris day: an interrupted run starts again where it stopped.
2. **analyse**: for each ad with at least `MIN_OCCURRENCES` occurrences in the window, by decreasing air time
   (duration x occurrences), groups its occurrences by their texts and compares the groups with the text of its
   video (`ad.transcript`, our own speech-to-text of the exported video), then writes the report.

## Grouping

- **Usable text**: at least `MIN_WORDS` words once normalised (lower case, no accent, no punctuation).
- **Proximity of two texts**: `rapidfuzz.fuzz.partial_ratio` (0 to 100), the best match of the shorter text inside
  the longer one. It tolerates the speech-to-text errors and the words of the show caught at the edges of an
  occurrence, which a count of shared words does not.
- **Groups**: average-linkage hierarchical clustering of the distinct texts (distance `100 - score`), cut at
  `SAME_MIN`. Above `MAX_CLUSTER_TEXTS` distinct texts, the most frequent ones are clustered and the others join the
  group they are closest to on average (or start a new one). Groups are named `A`, `B`... by size.
- **Confirmed group**: at least `MIN_GROUP_OCCURRENCES` occurrences, and at least `MIN_GROUP_WORDS` words in its
  representative (most central) text. A smaller group, or a group of fragments ("bonsoir a tous", a few words of a
  spot), is not a spot of its own: its occurrences are `isolee`.
- **`MIN_WORDS` or `MIN_GROUP_WORDS` against the fragments**: raising `MIN_WORDS` leaves every short text out of the
  comparison (its occurrence follows its period, and an ad with many partial transcripts becomes `non_verifiable`);
  `MIN_GROUP_WORDS` keeps the short texts, which join the long spot they are part of (`partial_ratio` finds them in
  it), and only stops a group made of short texts from being a spot. Both are off by default (3 words, no minimum)
  until compared on a run.
- **Occurrences without usable text** (`not_covered`, `empty`, too short) follow their period (channel x ISO week):
  `periode_majoritaire` when at least `MAJORITY_MIN_SHARE` of the period's usable texts are in one confirmed group,
  `periode_partagee` when the period has usable texts but no such majority (they stay on the ad), `non_verifiee`
  when the period has none.

No brand is used: groups come from the texts only. Two spots of the same brand saying different things are two
groups; two versions saying nearly the same thing stay one.

## Decisions (one per ad)

Checked in this order:

| Decision | When |
|---|---|
| `non_verifiable` | fewer than `MIN_USABLE` occurrences with a usable text |
| `heterogene` | no confirmed group, or confirmed groups holding less than `MIN_CONFIRMED_SHARE` of the usable texts: nothing repeats, left alone |
| `melangee` | several confirmed groups: several spots on the same ad |
| `video_incoherente` | one confirmed group, but the text of the video (when usable) reaches `VIDEO_SAME_MIN` with none: the saved video is another spot |
| `coherente` | one confirmed group, matching the video or with a video without usable text |

Before any score, every text (broadcast or video) is cleaned of the known hallucinations of the speech-to-text on
music or silence ("Sous-titrage Société Radio-Canada", "Sous-titrage ST' 501", "... Amara.org", "Merci d'avoir
regardé cette vidéo"...: mediatree's speech-to-text writes them too, not only the Whisper of the ads' videos) and of
the unknown words `<unk>` of mediatree's former model (`similarity.clean_text`). A text left with too few words is
unusable: otherwise these phrases make a confirmed group of their own on ads with music, and the ad is wrongly
`melangee`.

Two spots of the same brand (another price, another product) are told apart when their texts differ enough, and
nothing more: telling apart the variants of a brand is not the aim of this job, the thresholds are not tuned for it.

## Report

CSV files written to `<ADVERTISING_BUCKET_NAME>/<REPORT_PREFIX>/<run id>/` (`REPORT_PREFIX` default
`split_ad_occs_by_transcript`), also kept in `REPORT_DIR`. Ads sorted by decision (`melangee` and
`video_incoherente` first), then by air time. Texts cut at 300 characters.

- `pubs.csv`, one row per analysed ad: `ad_id`, `decision`, `marque`, `secteur`, `statut_classification`,
  `type_fragment`, `duree_sec`, `nb_occurrences`, `impact_sec`, `nb_occurrences_avec_texte`,
  `nb_occurrences_non_couvertes`, `nb_groupes`, `nb_groupes_confirmes`, `part_occurrences_confirmees`,
  `repartition_groupes` (`A:40|B:12`), `nb_occurrences_hors_groupe_principal`, `groupe_video`, `sim_video`,
  `texte_video`, `texte_groupe_principal`, `texte_groupe_2`.
- `groupes.csv`, one row per group of the ads not `coherente` (at most 20 unconfirmed groups per ad): `ad_id`,
  `decision`, `groupe`, `confirme`, `nb_occurrences`, `nb_chaines`, `premiere_diffusion_utc`,
  `derniere_diffusion_utc`, `sim_interne` (median score inside the group), `sim_video`, `est_groupe_video`,
  `texte_representatif` (text closest to the others).
- `occurrences.csv`, one row per occurrence of the ads not `coherente`: `ad_id`, `decision`, `occurrence_id`,
  `chaine`, `semaine`, `date_utc`, `statut_texte`, `groupe`, `statut` (`groupe`, `isolee`, `periode_majoritaire`,
  `periode_partagee`, `non_verifiee`), `texte`.
- `parametres.csv`: the configuration of the run.

The run result (`::windmill-result::`) gives the extraction counts, the number of ads per decision, the report folder
and whether the run stopped at `MAX_RUN_DURATION_MIN`.

## Running it

Windmill flow `f/advertising/s04_e03_split_ad_occs_by_transcript` (by hand, no schedule, see
[docs/windmill_flows.md](../../../../../docs/windmill_flows.md#advertising-split-by-transcript)), which runs
`entrypoints/ad_s04e03_split_ad_occs_by_transcript.sh`: the Alembic migrations (the table comes from one) are
applied first, then the job.

Locally:

```bash
poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.run
```

## Environment variables

| Variable | Default | Effect |
|---|---|---|
| `STEPS` | `extract,analyse` | steps to run |
| `SPLIT_START_DATE`, `SPLIT_END_DATE` | `2026-01-01`, none | window, Paris days, end included |
| `AD_IDS` | none | comma-separated ads to analyse only those |
| `MIN_OCCURRENCES` | 3 | occurrences in the window for an ad to be analysed |
| `MAX_ADS` | 0 (all) | first ads by air time only |
| `MIN_DURATION_SEC` | 8 | shorter ads left out: under 8 s the words of the neighbours caught by the margin weigh too much and most of them come out `heterogene`; 0 for every ad |
| `TRANSCRIPT_SOURCES` | `s3://mediatree` | comma-separated roots of the transcripts (a local folder in the tests) |
| `TRANSCRIPT_MARGIN_MS` | 1000 | margin around each occurrence |
| `RETRY_NOT_COVERED` | false | re-read the `not_covered` rows |
| `EXTRACT_WORKERS` | 8 | parallel readings (channel x month) |
| `SAME_MIN` | 70 | score above which two texts are the same spot |
| `VIDEO_SAME_MIN` | 70 | score above which the video matches a group |
| `MIN_WORDS` | 3 | words for a text to be usable |
| `MIN_GROUP_OCCURRENCES` | 3 | occurrences of a confirmed group |
| `MIN_GROUP_WORDS` | 0 (none) | words of the representative text of a confirmed group |
| `MIN_CONFIRMED_SHARE` | 0.5 | share of the usable texts in confirmed groups below which the ad is `heterogene` |
| `MAJORITY_MIN_SHARE` | 0.8 | share of a period's usable texts making a majority |
| `MIN_USABLE` | 3 | usable texts below which the ad is `non_verifiable` |
| `MAX_CLUSTER_TEXTS` | 4000 | distinct texts clustered, the others assigned |
| `BATCH_ADS` | 1000 | ads read from the database at a time |
| `MAX_RUN_DURATION_MIN` | 330 | the analysis stops after this time (Windmill timeout 6 h), the report keeps what was done |
| `REPORT_PREFIX`, `REPORT_DIR` | see above | report location |
| `ADVERTISING_BUCKET_NAME` | none (report kept locally) | bucket of the report |
| `BUCKET`, `BUCKET_SECRET`, `POSTGRES_*` | | S3 key (bucket `mediatree` and advertising bucket), database |
| `SPLIT_APPLY` | false | `true` is refused until the split is written |

## Limits

- Occurrences far from a show have no transcript: their place is decided by their period only, and a period where
  every broadcast is far from the shows stays unchecked.
- A spot without speech (music only) has no usable text: such an ad is `non_verifiable`.
- Mediatree changed its speech-to-text model in August 2026. The former one wrote `<unk>` for the words it did not
  know (removed by the cleaning); the new one, said to be better from September, writes none, but leaves holes of
  20 to 35 s without any word inside the ad breaks, perhaps music no longer transcribed (not confirmed). Many more
  broadcasts are `empty` since then, and their ads more often `non_verifiable`; they follow their period when it has a clear
  majority.
- Ads shorter than `MIN_DURATION_SEC` (8 s) are not checked.
- The thresholds were set on a few ads checked by hand; the report is the place to check them before any split.
