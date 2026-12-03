# e03_split_mixed_ads

Split of the mixed ads: an ad whose occurrences are several different spots (the detection matched other spots to
its fingerprints), or whose saved video (`ads/<ad_id>/raw.mp4`) is another spot than its broadcasts (the video is
cut from the most recent occurrence, which may be one of these wrong matches; the classification then describes
that other spot). The fingerprints are not used to tell the spots apart, as they are what failed: the job compares
the mosaics of the broadcasts and their transcripts.

```bash
# analysis only (default): report, mosaics and transcripts saved, no ad nor occurrence changed
AD_IDS=<ad>,<ad> poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.run
# the ads broadcast in 2026, the most broadcast first, applied
SPLIT_APPLY=true MAX_ADS=50 poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.run
```

Needs ffmpeg, the buckets (`BUCKET`, `BUCKET_SECRET`, `ADVERTISING_BUCKET_NAME`, `MEDIATREE_BUCKET_NAME`), the
database (`POSTGRES_*`) and, for the transcripts, read access to the buckets of the Mediatree transcripts
(`TRANSCRIPT_BUCKETS`), read from `.advertising.env` for a manual run. No optional Poetry group: it runs
in the image `quotaclimat_with_media_tools` (`entrypoints/ad_s04e03_split_mixed_ads.sh`), as the Scaleway job
`ad-s04e03-split-mixed-ads` (listed in `.github/scaleway_jobs.yml`, run by hand, not scheduled), whose definition has
the variables of the exportation job. With `TRANSCRIPTS=false`, the mosaics decide alone (warning in the logs).

## Steps

1. **Ads**: not soft deleted, not `no_data`, not part of a merge of split pieces (merged ad, or source of an active
   merge, see `s04_consolidation/README.md`: splitting them would break the merge), with live occurrences on at least
   `MIN_PERIODS` periods in the window. A period is a channel and a week (Monday to Sunday, Paris time). The most
   broadcast first: duration x occurrences of the window. `AD_IDS` takes the given ads, whatever their number of
   periods.
2. **Representatives** of each period: `REPRESENTATIVE_SHARE` of its occurrences (rounded up), at least 1, at most
   `MAX_REPRESENTATIVES`, spread over the period, the ones that already have a mosaic (`advertising.ad_screenshot`)
   first. An occurrence whose archives are known to be gone (`missing_source` mosaic) is not taken. A representative
   that can't be read (archives gone, black mosaic and no transcript) is replaced by the next occurrence of its
   period, once.
3. **Mosaic and transcript** of each representative. A missing mosaic is made like the screenshots job does
   (`s05_enrichment/e02_screenshots`), from the 2-minutes archives of the mediatree bucket, and saved in
   `advertising.ad_screenshot`. The transcript is read, for the same channel and day, from the Mediatree transcripts
   saved by the main pipeline (`quotaclimat/data_processing/mediatree/s3/api_to_s3.py`, parquet files
   `<bucket>/[country=france/]year=/month=/day=/channel=/`, day in Paris time): the words whose time (`srt`,
   `cts_in_ms`) is between the start and the end of the broadcast (`mediatree_transcripts.py`). Each channel and day
   is read once for all the representatives. Saved in `ad_screenshot.transcript` (`""` when the broadcast is in a
   transcribed 2-minutes chunk but nothing is said; `transcript_details`: source, files, number of words, date).
   Only the shows of the program grid are transcribed by the main pipeline: a broadcast out of them has no
   transcript, and its mosaic decides alone. Both are kept for the next runs.
4. **Groups** (`similarity.py`): two representatives are another spot when their mosaics or their transcripts are
   under their threshold. The groups are built greedily: a representative joins the group none of whose members is
   another spot, the one it looks the most like. Each period then goes to:
   - `groupe`: the group of its representatives, when at least `MAJORITY_MIN_SHARE` of them are in it (4 against
     1 goes to the 4, a single representative decides alone);
   - `partagee`: no majority (1 against 1, 2 against 1, 3 against 1);
   - `non_verifiee`: no representative could be read.
5. **Decision** of the ad:
   - `coherente`: one group, and the ad's own video (its mosaic, `ad_screenshot` of the ad, and `ad.transcript`,
     made by the speech-to-text of the classification, so another engine than the Mediatree transcripts)
     shows the same spot as the group of the most occurrences, or is unknown. Nothing to do;
   - `melangee`: several groups;
   - `video_incoherente`: one group, but the ad's own video is another spot (`CHECK_AD_VIDEO=false` turns this
     check off). Split into one new ad, so that the video, the fingerprints and the classification come from the
     broadcasts;
   - `non_verifiable`: no representative could be read. Nothing to do.
6. **Split** (`apply.py`, `SPLIT_APPLY=true`) of the `melangee` and `video_incoherente` ads:
   - one new ad per group, with every occurrence of its periods; one new ad per occurrence of a `partagee`
     period (duplicates of the same spot, as asked). The occurrences of the `non_verifiee` periods, and the ones out
     of the window, stay on the old ad;
   - the video of a new ad is cut from a representative of its group (the most recent one whose archives are in the
     bucket), before the other occurrences of the group, and saved like the exportation does (`ads/<id>/raw.mp3`,
     `raw.mp4`, its mosaic, `media_export` with method `mediatree_cut`). Its fingerprints are computed at once from
     this audio, with the margin it was cut with (`MARGIN_ON_MEDIA_EXPORT`), in the `chunks` entry of the current
     fingerprinter hash: the detection matches the next broadcasts of the spot to it;
   - a new ad has `fragment_type = advertising` and no prediction: the classification (`s03_classification`)
     processes it like a new ad. Its `prediction` holds a `split_mixed_ad` entry (old ad, kind, occurrence of the
     video, run);
   - each occurrence is replaced by an occurrence of its new ad (id of the detection formula), the old one soft
     deleted, as the manual corrections do (`e02_manual_corrections`, `move_occurrences`). The mosaic and transcript
     of a moved occurrence are copied to its new occurrence (`details.copied_from_occurrence`);
   - the old ad is **soft deleted** (`deleted_at`; `replaced_by_ad_id` when there is a single new ad) with a
     `split_mixed_ad` entry in its `prediction` (new ads, numbers of occurrences moved and left): the detection no
     longer matches its fingerprints, and every step skips it (table in `s04_consolidation/README.md`). Its
     occurrences left (`non_verifiee` periods, out of the window, new ad without video) stay live on it;
   - a new ad whose video can't be cut (no candidate with its archives) is not created, its occurrences stay on the
     old ad (`video_non_exportee`). When no new ad can be created, the old ad is left as it is;
   - the ids of the new ads are stable (old ad and group or occurrence): a run again after a failure gives the same
     ids. An ad whose plan has more than `MAX_NEW_ADS_PER_AD` new ads (a large period without majority) is not
     split, `action = ignoree`: to check by hand.

Without `SPLIT_APPLY`, the job does steps 1 to 5 and, for step 6, only looks for the occurrence each video would be
cut from (`action = simulation`).

## Thresholds

`MOSAIC_SAME_MIN` (default 0.80) was calibrated on the existing mosaics of 6 ads reported as mixed (311
mosaics, 9 000 pairs): pairs of the same spot score 0.8 to 1 (the same spot broadcast with black bands on one
channel and full screen on another one included, thanks to the crop of the bands), pairs of other spots 0.77 and
less (other spots of the same brand, versions of a spot changing three shots of six, regional variants of a
jingle). Each tile is compared as a whole hash, and the score is the mean over the tiles: one tile of the same spot
often differs (motion, scene cut at the frame), so a version changing only one or two shots of six is not told
apart by the mosaic. `TRANSCRIPT_SAME_MIN` (default 0.50, word sequences) is **not calibrated yet**: check the
`sim_transcript_reference` column of the first reports before applying with transcripts.

## Report

CSV files written to `REPORT_DIR/<run id>/` and uploaded, after each ad (a stopped run leaves its report), to `<ADVERTISING_BUCKET_NAME>/<REPORT_PREFIX>/<run id>/` (default prefix `split_mixed_ads`, run id
`<UTC date>_analyse` or `_apply`), private:

| File | One row per | Columns |
|---|---|---|
| `pubs.csv` | ad checked | brand, sector, classification status, duration, occurrences, periods, `impact_sec`, representatives (read), groups, periods per kind, `video_pub_meme_spot` and its scores, `decision`, `action` (`aucune`, `simulation`, `appliquee`, `aucune_video`, `ignoree`, `erreur`), new ads, occurrences moved and left, mosaic of the ad, `message` |
| `representants.csv` | representative | ad, channel, week, occurrence, date, mosaic URL, transcript, `lisible`, group, decision of its period (`groupe_periode`, `repartition_periode` `group:count`), scores with the first representative of its group |
| `nouvelles_pubs.csv` | new ad (planned or created) | old and new ad, kind (`groupe`/`occurrence`), group, occurrences, occurrence (channel, date) the video is cut from, fingerprints, mosaic, `statut` (`creee`, `simulation`, `pas_de_video`, `erreur`) |
| `occurrences.csv` | occurrence of the window of a split ad | old ad, occurrence, channel, week, date, new ad and occurrence, `statut` (`deplacee`, `simulation`, `periode_non_verifiee`, `video_non_exportee`, `erreur`) |
| `parametres.csv` | parameter | the parameters of the run |

## Environment variables

| Variable | Default | Usage |
|---|---|---|
| `SPLIT_APPLY` | `false` | `true` to split the ads (step 6) |
| `SPLIT_START_DATE`, `SPLIT_END_DATE` | `2026-01-01`, none | window of the broadcasts, Paris time, end excluded |
| `AD_IDS` | all | comma separated ads, whatever their number of periods |
| `MIN_PERIODS` | `2` | periods (channel x week) needed for an ad to be checked |
| `MAX_ADS` | `100` | ads checked in the run (`0`: all) |
| `MAX_RUN_DURATION_MIN` | `300` | after this time, no new ad is started |
| `REPRESENTATIVE_SHARE`, `MAX_REPRESENTATIVES` | `0.10`, `5` | representatives of a period |
| `MOSAIC_SAME_MIN`, `TRANSCRIPT_SAME_MIN` | `0.80`, `0.50` | thresholds of the same spot |
| `MAJORITY_MIN_SHARE` | `0.8` | share of the representatives of a period in one group for the period to go to it |
| `TRANSCRIPTS` | `true` | read the transcripts of the representatives (`false`: mosaics only) |
| `TRANSCRIPT_BUCKETS` | `mediatree,mediatree-extended-perimeter-prod/country=france` | buckets of the Mediatree transcripts, each with its partition prefix, read in this order (barometre perimeter, then extended perimeter for `fr3-idf` and the other channels of "Droit à l'info") |
| `CHECK_AD_VIDEO` | `true` | split a consistent ad whose own video is another spot |
| `MAX_NEW_ADS_PER_AD` | `50` | an ad planned into more new ads is not split (`0`: no limit) |
| `EXTRACT_CONCURRENCY` | `4` | occurrences screenshotted at once |
| `REPORT_DIR`, `REPORT_PREFIX` | `./split_mixed_ads_reports`, `split_mixed_ads` | local folder and bucket prefix of the report |
| `MARGIN_ON_MEDIA_EXPORT`, `SCREENSHOT_ON_EXPORT`, `SCREENSHOT_ACL` | | as the exportation (`s02_exportation/README.md`) |

## Stopped run

A run stopped by its timeout or by a crash can be run again as is:

- the mosaics and transcripts of the representatives are saved after each round of an ad (step 3), and reused;
- the videos of the new ads of an ad are uploaded before its split, which is one database transaction (new ads,
  moved occurrences, their mosaics, the old ad soft deleted): a stop leaves the ad whole, with at most videos in the
  bucket under the ids of its new ads, overwritten by the next run;
- a split ad is soft deleted, so the next run leaves it alone; the consistent ads are checked again, from their saved
  mosaics and transcripts.

`MAX_RUN_DURATION_MIN` stops starting new ads before the timeout of the job: keep it about an hour below it.

## Limits

- A reprocessing of the detection deletes and recreates the occurrences of its window: as the old ad is soft
  deleted, its broadcasts go to the new ads that match them (their fingerprints) or to new ads of the detection.
- The new ads are not compared with the existing ads: a spot that already had its own ad gets a second one (a
  duplicate, to merge with a `fusion` of the manual corrections if needed).
- A period with two versions broadcast in turn (seen on one channel and week of the calibration) is `partagee`: one
  new ad per occurrence.
