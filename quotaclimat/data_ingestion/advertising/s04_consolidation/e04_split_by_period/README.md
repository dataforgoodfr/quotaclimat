# Split of the ads by period

A long campaign gathers different spots under one ad (versions of the spot, other ads matched by mistake by the
detection), classified once. Instead of checking whether the spots differ (`e03_split_mixed_ads`, slow), an ad
is matched only during its **period**, `AD_PERIOD` = 61 days (about 2 months) from its first detection: its
later broadcasts go to a new ad, its **child**, classified again from its own video. A child has a child in turn
once its own period is over: an ad and its children form a **chain**.

The rule and the database operations are in `tools/ad_period.py`, shared by:

- the detection (`s01_detection/e06_export_classification.py`, `prepare_children`): a broadcast matched to a known
  ad more than `AD_PERIOD` after its first detection goes to the child of the ad, created at the first such
  broadcast;
- this job, for the occurrences already in the database.

## What a split writes

For an ad with live occurrences past its period, its live occurrences, in date order, are cut in segments: the
ad keeps the first `AD_PERIOD`, its child starts at the first occurrence past it and keeps its own `AD_PERIOD`,
and so on.

With `OCCURRENCE_START`, the occurrences before it stay on the ad, even past its period, and only the ads with an
occurrence past their period from that date on are split. An ad first detected in January, with occurrences from
January to November, keeps those before `OCCURRENCE_START` (April 1st, say): its child starts at its first
occurrence from April 1st on, the child of its child at the first one past the period of its child, and so on.

- **Children**: id `sha256("ad_period|<parent id>")[:32]` (an ad has at most one child, the detection and the job
  give the same one), `first_detection_date` of their first occurrence, the duration of the ad, `fragment_type`
  `advertising` (`jingle` for a jingle), no classification (`prediction_status` NULL), no video
  (`media_export` NULL), a prediction entry `{"stage": "ad_period", "split_from": <parent>, "origin": ...}`.
- **Fingerprints**: only the last ad of the chain has them (copied from the ad), the detection matches only it.
  Each other ad of the chain gets `chunks = []` and an entry `{"stage": "ad_period", "child_ad_id": ...}`:
  `tools/ad_split.is_split_ad` then leaves it out of the fingerprint recomputation
  (`s02_exportation/recompute_saved_chunks.py`) and of `e03_split_mixed_ads`.
- **Occurrences**: moved like a manual correction, each replaced by an occurrence of its new ad (id of the
  detection formula), the former one soft deleted; the mosaics of the occurrences (`advertising.ad_screenshot`)
  are copied to the new ones.
- The ad keeps its classification and its first period.
- The classification of a child, or of an ad whose child was created before its classification, starts its
  `prediction` over but keeps the `ad_period` and `split_mixed_ad` entries (`tools/ad_split.prediction_restarted_with`,
  used by `e1_classify_ad`): without its `child_ad_id` entry, an ad would come back in the fingerprint recomputation
  and in the detection.

Left out: soft deleted ads, merged ads (`advertising.ad_merge`, whatever the status: their fingerprints are
rebuilt from their source ads), ads split by `e03_split_mixed_ads` (reason `split_mixed_ad` in the logs). The
detection leaves the merged ads out too.

## After a run

The children are new ads for the next steps, to run in this order:

1. exportation (`s02_exportation`): cut from the most recent occurrence of each child, so its mediatree archives
   must still be readable (not moved to GLACIER by `mediatree_bucket_retention`, see `docs/windmill_flows.md`);
2. classification (`s03_classification`): ASR, then sector and brand;
3. screenshots (`s05_enrichment/e02_screenshots`) and dbt.

Until they are classified, the occurrences moved to the children are not in the analyses of the classified ads.

## Run

```bash
poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e04_split_by_period.run
```

Scaleway job `ad-s04e03-e04` (`.github/scaleway_jobs.yml`, run by hand), shared with `e03_split_mixed_ads` for
its variables (buckets, database): entry point `entrypoints/ad_s04e03_e04_split.sh` with **`SPLIT_STEP=e04`**
(`e03`, the default, runs the split of the mixed ads). The two jobs read some variables of the same name
(`SPLIT_APPLY`, `AD_IDS`, `MAX_ADS`): a value set in the job definition for one of them applies to the other,
so set them in each run.

| Variable | Default | |
|---|---|---|
| `SPLIT_APPLY` | `false` | `false`: counts only, nothing written. `true`: writes, committed every `BATCH_SIZE` ads. |
| `OCCURRENCE_START` | unset | The occurrences before it (UTC, e.g. `2026-04-01`) are never moved, whatever the first detection of their ad: see above. |
| `FIRST_DETECTION_START`, `FIRST_DETECTION_END` | unset | Window on the first detection of the ads (UTC, end excluded): the ads first detected before `FIRST_DETECTION_START` are left out altogether, all their occurrences stay on them. |
| `AD_IDS` | unset | Comma separated ids: only these ads. |
| `MAX_ADS` | unset | At most this number of ads. |
| `BATCH_SIZE` | `200` | Ads per transaction. |
| `MAX_PASSES` | `3` | Selections of the candidates: a child whose first detection moves back (the detection had already created it) can have occurrences past its own period, split by the next pass. |

The candidates are read in one join of the occurrences and the ads per pass (about 40 s on the ads of 2026). The
job can be run again: the ads already split have no occurrence past their period left.
