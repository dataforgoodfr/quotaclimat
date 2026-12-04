# e03_split_mixed_ads

Split of the mixed ads: an ad whose occurrences are several different spots (the detection matched other spots to
its fingerprints), or whose saved video (`ads/<ad_id>/raw.mp4`) is another spot than its broadcasts (the video is
cut from the most recent occurrence, which may be one of these wrong matches; the classification then describes
that other spot). The fingerprints are not used to tell the spots apart, as they are what failed: the job compares
the mosaics of the broadcasts. No transcript: on the first run, the Mediatree transcripts, cut on the time of the
broadcast, split broadcasts of one spot (other words of the show around it, chunks not transcribed).

The job only reads samples: a few representatives of each period, and every decision is taken for a whole period.
No occurrence is checked on its own.

```bash
# analysis only (default): report and mosaics saved, no ad nor occurrence changed
AD_IDS=<ad>,<ad> poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.run
# the ads broadcast in 2026, the most broadcast first, applied
SPLIT_APPLY=true MAX_ADS=50 poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.run
```

Needs ffmpeg, the buckets (`BUCKET`, `BUCKET_SECRET`, `ADVERTISING_BUCKET_NAME`, `MEDIATREE_BUCKET_NAME`) and the
database (`POSTGRES_*`), read from `.advertising.env` for a manual run. No optional Poetry group: it runs
in the image `quotaclimat_with_media_tools` (`entrypoints/ad_s04e03_e04_split.sh`), as the Scaleway job
`ad-s04e03-e04` (listed in `.github/scaleway_jobs.yml`, run by hand, not scheduled), whose definition has
the variables of the exportation job. The job also runs `e04_split_by_period` with `SPLIT_STEP=e04`; `SPLIT_STEP=e03`
(the default) runs this one.

## Steps

1. **Ads**: of at least `MIN_DURATION_SEC` (8 s: the shorter ones are mostly channel idents, jingles and bumpers,
   whose fingerprints match a sound shared by many pictures), not soft deleted, not `no_data`, not part of a merge of split pieces (merged ad, or source of an active
   merge, see `s04_consolidation/README.md`: splitting them would break the merge), not already split by this job
   (`split_mixed_ad` entry with `new_ad_ids` in `prediction`: a new split would make duplicates of its new ads), nor
   past its period (`ad_period` entry with `child_ad_id`, see `e04_split_by_period/README.md`), with live occurrences on at least
   `MIN_PERIODS` periods in the window. A period is a channel and a week (Monday to Sunday, Paris time). The most
   broadcast first: duration x occurrences of the window. `AD_IDS` takes the given ads, whatever their number of
   periods and their duration.
2. **Representatives** of each period: `REPRESENTATIVE_SHARE` of its occurrences (rounded up), at least 1, at most
   `MAX_REPRESENTATIVES`, spread over the period, the ones that already have a mosaic (`advertising.ad_screenshot`)
   first. An occurrence whose archives are known to be gone (`missing_source` mosaic) is not taken. A representative
   that can't be read (archives gone, black mosaic) is replaced by the next occurrence of its period, once.
3. **Mosaic** of each representative. A missing mosaic is made like the screenshots job does
   (`s05_enrichment/e02_screenshots`), from the 2-minutes archives of the mediatree bucket, and saved in
   `advertising.ad_screenshot`, kept for the next runs.
4. **Groups** (`similarity.py`): two representatives are another spot when their mosaics are under
   `MOSAIC_SAME_MIN`, the worst tile left out of the score (`DROP_WORST_TILES`). The groups are built greedily: a
   representative joins the group whose mean score with its members reaches `MOSAIC_SAME_MIN`, the one it looks
   the most like (`GROUP_LINKAGE=average`; `complete`, the former rule, asks that no member be under the threshold,
   and splits more as the group grows). A group is **confirmed** when it has at least `MIN_GROUP_REPRESENTATIVES`
   representatives: a picture seen once or twice makes no new ad, and its representatives don't count in the
   decisions of their periods. Each period then goes to:
   - `groupe`: the confirmed group of its representatives, when at least `MAJORITY_MIN_SHARE` of them are in it (4
     against 1 goes to the 4, a single representative decides alone);
   - `partagee`: no majority (1 against 1, 2 against 1, 3 against 1). Its occurrences stay on the old ad: telling
     them apart would mean checking each one;
   - `isolee`: its readable representatives are only in unconfirmed groups. Its occurrences stay on the old ad,
     or are probable junk when it has fewer than `MIN_GROUP_OCCURRENCES` of them (step 6);
   - `non_verifiee`: no representative could be read.
5. **Decision** of the ad:
   - `coherente`: one group, and the ad's own video (its mosaic, `ad_screenshot` of the ad) shows the same spot as
     the group of the most occurrences, or is unknown. Nothing to do;
   - `heterogene`: under `MIN_CONFIRMED_SHARE` of the readable representatives are in confirmed groups: most
     broadcasts show a picture seen nowhere else (fingerprints of a sound shared by several visuals: a programme
     jingle, a channel promo). Not split: to check by hand, probably not an ad (tab `dechets` of the manual
     corrections);
   - `melangee`: several confirmed groups;
   - `video_incoherente`: one confirmed group, but the ad's own video is another spot (`CHECK_AD_VIDEO=false` turns this
     check off). Split into one new ad, so that the video, the fingerprints and the classification come from the
     broadcasts;
   - `non_verifiable`: no representative could be read. Nothing to do.
6. **Split** (`apply.py`, `SPLIT_APPLY=true`) of the `melangee` and `video_incoherente` ads:
   - one new ad per group, with every occurrence of its periods. The occurrences of the `partagee` and
     `non_verifiee` periods, and the ones out of the window, stay on the old ad;
   - a group, or an `isolee` period, of fewer than `MIN_GROUP_OCCURRENCES` occurrences (default 2: an occurrence
     alone in its period, and whose spot is seen in no other period) is not an ad of its own: on the first run, they were channel idents,
     jingles, webcam shots. `dechet_probable` in the plan; once the split is applied, these occurrences are soft
     deleted (`deleted_at`, as the `dechets` of the manual corrections) and leave the analyses (`dechet_supprime`);
   - the video of a new ad is cut from a representative of its group (the most recent one whose archives are in the
     bucket), before the other occurrences of the group, and saved like the exportation does (`ads/<id>/raw.mp3`,
     `raw.mp4`, its mosaic, `media_export` with method `mediatree_cut`). Its fingerprints are computed at once from
     this audio, with the margin it was cut with (`MARGIN_ON_MEDIA_EXPORT`), in the `chunks` entry of the current
     fingerprinter hash: the detection matches the next broadcasts of the spot to it;
   - a new ad has `fragment_type = advertising` and no prediction: the classification (`s03_classification`)
     processes it like a new ad. Its `prediction` holds a `split_mixed_ad` entry (old ad, kind, occurrence of the
     video, run);
   - each occurrence is replaced by an occurrence of its new ad (id of the detection formula), the old one soft
     deleted, as the manual corrections do (`e02_manual_corrections`, `move_occurrences`). The mosaic of a moved
     occurrence is copied to its new occurrence (`details.copied_from_occurrence`);
   - the old ad is **kept** (not soft deleted), with its classification, its video and the occurrences that were
     not moved (`partagee` and `non_verifiee` periods, out of the window, new ad without video), which count in the
     analyses with its classification. A `split_mixed_ad` entry is added to its `prediction` (new ads, numbers of
     occurrences moved, left and trashed), so this job no longer selects it;
   - its fingerprints are removed from the detection: `chunks = []` (as a reverted merge), the former ones saved in
     `chunks_before_split` of its split entry, to undo it by hand. The detection no longer matches broadcasts to
     it, so the audio of one spot and the video of another one no longer live in the same ad, and the recomputation
     of the fingerprints (`s02_exportation/recompute_saved_chunks.py`) leaves it alone (`tools/ad_split.py`);
   - a new ad whose video can't be cut (no candidate with its archives) is not created, its occurrences stay on the
     old ad (`video_non_exportee`). When no new ad can be created, the old ad is left as it is;
   - the ids of the new ads are stable (old ad and group): a run again after a failure gives the same ids. An ad whose plan has more than `MAX_NEW_ADS_PER_AD` new ads (a large period without majority) is not
     split, `action = ignoree`: to check by hand.

Without `SPLIT_APPLY`, the job does steps 1 to 5 and, for step 6, only looks for the occurrence each video would be
cut from (`action = simulation`).

## Thresholds

The defaults were loosened after a first analysis of the 100 most broadcast ads (December 2026), which split far
too much: 83 ads `melangee`, 374 new ads planned, up to 28 for one ad. Most of these splits came from noise, not
from other spots: a large group lost a representative as soon as one of its members scored a bit under 0.80
(complete linkage), single pictures each made their own group, and ads under 8 s (idents, jingles) showed a new
picture at each broadcast. Replayed offline on the mosaics of this run, the current defaults (8 s,
`MOSAIC_SAME_MIN` 0.75 without the worst tile, average linkage, groups of 3 representatives, `heterogene` under
50 %) leave 78 ads, of which 22 `melangee`, 10 `video_incoherente` and 17 `heterogene`, and plan 55 new ads, at
most 3 for one ad. The cost: versions of a spot changing up to three shots of six are now the same spot (they
were another spot at 0.80 with every tile), and another spot seen on fewer than 3 representatives stays on the old
ad. The former behaviour: `MOSAIC_SAME_MIN=0.80 DROP_WORST_TILES=0 GROUP_LINKAGE=complete
MIN_GROUP_REPRESENTATIVES=1 MIN_CONFIRMED_SHARE=0 MIN_DURATION_SEC=0`.

`MOSAIC_SAME_MIN` (formerly 0.80) was first calibrated on the existing mosaics of 6 ads reported as mixed (311
mosaics, 9 000 pairs): pairs of the same spot score 0.8 to 1 (the same spot broadcast with black bands on one
channel and full screen on another one included, thanks to the crop of the bands), pairs of other spots 0.77 and
less (other spots of the same brand, versions of a spot changing three shots of six, regional variants of a
jingle). Each tile is compared as a whole hash, and the score is the mean over the tiles: one tile of the same spot
often differs (motion, scene cut at the frame), so a version changing only one or two shots of six is not told
apart by the mosaic. The first run on these 6 ads confirmed it: same spot 0.81 and more, other spots about 0.5.

## Report

CSV files written to `REPORT_DIR/<run id>/` and uploaded, after each ad (a stopped run leaves its report), to `<ADVERTISING_BUCKET_NAME>/<REPORT_PREFIX>/<run id>/` (default prefix `split_mixed_ads`, run id
`<UTC date>_analyse` or `_apply`), private:

| File | One row per | Columns |
|---|---|---|
| `pubs.csv` | ad checked | brand, sector, classification status, duration, occurrences, periods, `impact_sec`, representatives (read), groups, confirmed groups (`nb_groupes_confirmes`) and the share of the representatives in them (`part_representants_confirmes`), periods per kind (`nb_periodes_isolees` included), `video_pub_meme_spot` and its scores, `decision`, `action` (`aucune`, `simulation`, `appliquee`, `aucune_video`, `ignoree`, `erreur`), new ads, occurrences moved, trashed (`nb_occurrences_supprimees`) and left, mosaic of the ad, `message` |
| `representants.csv` | representative | ad, channel, week, occurrence, date, mosaic URL, `lisible`, group, `groupe_confirme`, decision of its period (`groupe_periode`, `repartition_periode` `group:count`), scores with the first representative of its group |
| `nouvelles_pubs.csv` | new ad (planned or created) | old and new ad, kind (`groupe`), group, occurrences, occurrence (channel, date) the video is cut from, fingerprints, mosaic, `statut` (`creee`, `simulation`, `pas_de_video`, `erreur`) |
| `occurrences.csv` | occurrence of the window of a split ad | old ad, occurrence, channel, week, date, new ad and occurrence, `statut` (`deplacee`, `simulation`, `periode_partagee`, `periode_isolee`, `periode_non_verifiee`, `dechet_probable`, `dechet_supprime`, `video_non_exportee`, `erreur`) |
| `parametres.csv` | parameter | the parameters of the run |

## Environment variables

| Variable | Default | Usage |
|---|---|---|
| `SPLIT_APPLY` | `false` | `true` to split the ads (step 6) |
| `SPLIT_START_DATE`, `SPLIT_END_DATE` | `2026-01-01`, none | window of the broadcasts, Paris time, end excluded |
| `AD_IDS` | all | comma separated ads, whatever their number of periods |
| `MIN_PERIODS` | `2` | periods (channel x week) needed for an ad to be checked |
| `MIN_DURATION_SEC` | `8` | shorter ads are not checked (`0`: all) |
| `MAX_ADS` | `100` | ads checked in the run (`0`: all) |
| `MAX_RUN_DURATION_MIN` | `300` | after this time, no new ad is started |
| `REPRESENTATIVE_SHARE`, `MAX_REPRESENTATIVES` | `0.10`, `5` | representatives of a period |
| `MOSAIC_SAME_MIN` | `0.75` | threshold of the same spot |
| `DROP_WORST_TILES` | `1` | worst tiles left out of the score of two mosaics (at least 3 tiles are kept) |
| `GROUP_LINKAGE` | `average` | `average`: a representative joins a group when its mean score with the members reaches the threshold; `complete`: when no member is under it |
| `MIN_GROUP_REPRESENTATIVES` | `3` | representatives for a group to be confirmed (to make a new ad and count in its periods) |
| `MIN_CONFIRMED_SHARE` | `0.5` | under this share of the readable representatives in confirmed groups, the ad is `heterogene` and not split |
| `MAJORITY_MIN_SHARE` | `0.8` | share of the representatives of a period in one group for the period to go to it |
| `MIN_GROUP_OCCURRENCES` | `2` | a group with fewer occurrences is a probable junk, soft deleted when the split is applied |
| `CHECK_AD_VIDEO` | `true` | split a consistent ad whose own video is another spot |
| `MAX_NEW_ADS_PER_AD` | `50` | an ad planned into more new ads is not split (`0`: no limit) |
| `EXTRACT_CONCURRENCY` | `4` | occurrences screenshotted at once |
| `REPORT_DIR`, `REPORT_PREFIX` | `./split_mixed_ads_reports`, `split_mixed_ads` | local folder and bucket prefix of the report |
| `MARGIN_ON_MEDIA_EXPORT`, `SCREENSHOT_ON_EXPORT`, `SCREENSHOT_ACL` | | as the exportation (`s02_exportation/README.md`) |

## Stopped run

A run stopped by its timeout or by a crash can be run again as is:

- the mosaics of the representatives are saved after each round of an ad (step 3), and reused;
- the videos of the new ads of an ad are uploaded before its split, which is one database transaction (new ads,
  moved occurrences, their mosaics, the junk occurrences soft deleted, the entry and fingerprints of the old ad): a stop leaves the ad whole, with at most videos in the
  bucket under the ids of its new ads, overwritten by the next run;
- a split ad has its `split_mixed_ad` entry, so the next run leaves it alone; the consistent ads are checked again, from their saved
  mosaics.

`MAX_RUN_DURATION_MIN` stops starting new ads before the timeout of the job: keep it about an hour below it.

## Limits

- A reprocessing of the detection deletes and recreates the occurrences of its window: the broadcasts of the old
  ad then go to the new ads that match them (their fingerprints) or to new ads of the detection, as the old ad is
  no longer matched.
- The new ads are not compared with the existing ads: a spot that already had its own ad gets a second one (a
  duplicate, to merge with a `fusion` of the manual corrections if needed).
- A period with two versions broadcast in turn (seen on one channel and week of the calibration) is `partagee`: its
  occurrences stay on the old ad and keep its classification in the analyses.
- An ad whose occurrences are mostly not ads (e.g. a spot whose fingerprints matched many other broadcasts) gives
  several small new ads, each of a few periods: check the `nouvelles_pubs.csv` of the simulation before applying, and
  trash such occurrences by hand instead (tab `dechets` of the manual corrections).
