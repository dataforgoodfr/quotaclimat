# Stop word job — functional documentation

Entry point: `quotaclimat/data_processing/mediatree/stop_word/main.py` (startup script `entrypoints/stop_word.sh`: Alembic migrations, then the job). Sentry cron monitor slug: `stopword`.

## Why it exists

Advertising is broadcast again and again, and it often says environmental words ("éco-responsable", "énergie verte", a car brand's "électrique"…). Left in the transcripts, these words inflate the share of environmental coverage. The job finds the **texts that are repeated many times around a keyword**, treats them as adverts and saves them in the `stop_word` table. The import and update jobs then **cut these texts out of the transcript before detecting keywords**, so they are no longer counted.

There are two ways to produce stop words, and they feed the same table:

| Method | Code | Default | Principle |
|---|---|---|---|
| **Repetition** (historical) | `stop_word/main.py` | always on | A text around a top keyword that comes back ≥ N times in a week is an ad. |
| **Ad detection** | `stop_word/ad_stop_words.py` | off (`AD_STOP_WORDS=true`) | The text said during an ad already detected and classified by the advertising pipeline is an ad. |

This document describes the repetition method in detail (it is what `main.py` does), then the ad-detection method, then how the stop words are used.

## Overview

```
public.keywords (segments already detected)
        │  1. top keywords per channel, last N days
        ▼
   ≤ 5 keywords × channel
        │  2. for each keyword: contexts repeated ≥ MIN_REPETITION times
        ▼
   candidate texts ("contexts")
        │  3. save (stop_word table, validated = true by default)
        ▼
   stop_word  ──►  4. import / update: text removed from plaintext, keywords re-detected
                   5. (optional) human review: validated = false disables a stop word
```

## Step by step (repetition method)

The job runs for one country (`COUNTRY`, default France) or for all of them, in `manage_stop_word`.

### 1. Find the keywords worth checking (`get_top_keywords_by_channel`)

Over the last `NUMBER_OF_PREVIOUS_DAYS` days (default 7), ending at `START_DATE` (default: now):

- reads `public.keywords` of the country and unnests `keywords_with_timestamp` (one row per keyword detected in a segment);
- ignores indirect themes (`theme LIKE '%indirect%'`);
- counts each `(channel, theme, keyword)`, keeps those said **at least 10 times**;
- keeps the **top 5 keywords per channel** (one row per keyword per channel), 100 rows at most.

Idea: an advert that repeats shows up as a keyword that is abnormally frequent on a channel, so only the most frequent keywords are worth inspecting.

### 2. Find the repeated texts around each keyword (`get_repetitive_context_advertising`)

The keywords are de-duplicated (one channel kept per keyword, the first one). For each keyword, `get_all_repetitive_context_advertising_for_a_keyword` runs one SQL query over the same period:

1. Keeps the segments of the country that contain the keyword (`number_of_keywords > 0`, the keyword is in `keywords_with_timestamp`).
2. Takes the **context** of the keyword in `plaintext`: it starts 35 characters before the keyword and goes on up to 140 characters after it (the keyword length is added to the lengths). The Mediatree artefact `<unk>` is removed first, and 1–2 letter words cut at both ends are stripped.
3. Keeps the first `CONTEXT_TOTAL_LENGTH` characters (default 80) of that context: this is the text that will be saved and later removed.
4. Drops contexts that are too short (≤ 20 characters + keyword length): too generic, they would remove normal speech.
5. **Groups identical contexts and counts them**; keeps those with `count >= MIN_REPETITION` (default 15 when run as a job). The count is over segments, on all channels of the country.

Each result row carries: the `context`, its `count`, one `keyword_id` (to listen to a sample on Mediatree), the `keyword`, the `channel_title` it was found for, `start_date` (end of the period) and an `id`, a hash of the context (`get_consistent_hash`), so the same text is never inserted twice.

If the query fails, the error is logged and the keyword is skipped (the function then returns nothing for it).

### 3. Save the stop words (`save_append_stop_word`)

- The results are put in a dataframe, tagged with `country`, de-duplicated on `context`, and written to the `stop_word` table (`save_to_pg`).
- A new stop word is **valid by default** (`validated` is true): no human review is needed before it is used.
- The ids are hashes of the text, so rerunning the job over overlapping weeks does not create duplicates: the write is an upsert, an existing stop word has its `count`, `keyword`, `channel_title` and `start_date` refreshed. The dataframe has no `validated` column, so a stop word disabled by hand keeps `validated = false` (it is not re-enabled).

### 4. Ad-detection stop words (optional, `AD_STOP_WORDS=true`)

After the repetition stop words of each country, the job calls `generate_ad_stop_words` (`ad_stop_words.py`). **It does nothing unless `AD_STOP_WORDS=true`**, and only for France in a database that has the `advertising` schema. The default is off so that the historical series (`public.keywords`) stays comparable with previous years and does not depend on the ad detection (the barometer's "hors pub" columns handle ads in dbt instead).

When on:

1. Reads the occurrences (broadcasts) of ads classified by the advertising pipeline (`advertising.ad_occurrence` joined with `advertising.ad`), of the types in `AD_STOP_WORD_CONTENT_TYPES` (default `AD,SPONSORSHIP,CHANNEL_PROMO,BUMPER`), not soft-deleted, broadcast during the period.
2. For each one, finds the 2-minute segments of `public.keywords` on the same channel that overlap the ad's time window (start = `occurrence_date`, end = start + `duration_sec`).
3. Rebuilds the text said **during the ad only** from the subtitles (`srt`, word timestamps), and keeps the keywords detected in that window.
4. For each keyword, takes its context (35 characters before, `CONTEXT_TOTAL_LENGTH` in total, cut on whole words and inside the ad, so never overlapping the programme around it).
5. A context (compared in lower case, ignoring punctuation) said in at least `AD_STOP_WORD_MIN_REPETITION` occurrences (default 2) becomes a stop word.
6. Saved with `source = 'ad_detection'`, the `ad_id`, and `validated = AD_STOP_WORD_VALIDATED` (default true). A context already in the table is left untouched, so **a stop word refused by hand stays refused**.

A failure here is logged and does not stop the job.

### 5. End of the run

When all countries are done, the job signals the end, stops the health-check server and exits 0. Any failure in `manage_stop_word` or `main` logs a fatal error, shuts Ray down and exits 1.

## How stop words remove adverts from the analysed texts

The job only **writes** the table. Two other jobs **read** it (validated stop words of the country only):

### New data — `api_import.py`
Loads all validated stop words of the country, then for each day and channel read from S3, calls `transform_raw_keywords` → `get_themes_keywords_duration` → `remove_stopwords`. The transcript is lower-cased, then **each stop word is deleted from the text**. Keywords, themes and durations are detected on the cleaned text. Keywords that only existed inside an ad disappear, so they do not appear in `keywords_with_timestamp`; a segment left with no theme after the cleaning is dropped (`dropna` on `theme`) and not saved.

How a stop word matches (`detect_keywords.remove_stopword`):
- case, punctuation, spaces and apostrophes between words are ignored (the Mediatree format changed in August 2026: capitals, punctuation, `l 'isolation` vs `l' isolation`);
- the first and last words may be cut, since the saved text is a fixed-length extract: they match the start / end of a word;
- a cheap check (is the longest word of the stop word in the text?) skips most stop words quickly.

France also has three hard-coded special cases (`groupe verlaine`, `industries point com`, `fleuron industrie`) that remove a larger surrounding context; they predate the table.

### Existing data — `update_pg_keywords.py` (the "update" workflow)
Updating already-saved segments after new stop words appear: it reloads the stop words (only those **created in the last `FILTER_DAYS_STOP_WORD` days**, default 30, 3000 in the Windmill flows — to go faster), then for each segment of the chosen period/channel recomputes the keywords with the same text cleaning and rewrites the segment (counts per theme, `keywords_with_timestamp`, and so on). A segment whose themes become empty after cleaning is deleted.

With `STOP_WORD_KEYWORD_ONLY=true`, only the segments whose `plaintext` contains one of the stop words' keywords (or the context when there is no keyword) are reprocessed, instead of the whole period.

Without an update run, old data keeps counting its ads: **new stop words only apply to imports made after them**, unless the period is reprocessed.

## Reviewing and disabling stop words

- Everything the repetition method saves is valid immediately. A stop word that is wrong (a real sentence of a programme, a context too generic) must be disabled by hand:
  ```sql
  UPDATE stop_word SET validated = false WHERE id = 'MY_ID';
  ```
  The stop word is then ignored by imports and updates. It is kept in the table, so later runs refresh it but do not re-enable it. Run an update over the affected period to bring back the keywords it had removed.
- To list the ones from the ad detection: `SELECT * FROM stop_word WHERE source = 'ad_detection';`
- `stop_word` columns: `id` (hash of the context), `context`, `keyword`, `keyword_id`, `channel_title`, `count`, `start_date`, `validated`, `country`, `source`, `ad_id`, `created_at`, `updated_at`.

## Parameters

| Variable | Default | Meaning |
|---|---|---|
| `NUMBER_OF_PREVIOUS_DAYS` | 7 | Length of the observation window |
| `START_DATE` | now | Unix timestamp of the end of the window |
| `COUNTRY` | `fra` | Country code, or `all` |
| `MIN_REPETITION` | 15 | Times a context must be repeated to become a stop word |
| `CONTEXT_TOTAL_LENGTH` | 80 | Characters saved (and removed later) |
| `AD_STOP_WORDS` | false | Enables the ad-detection method |
| `AD_STOP_WORD_MIN_REPETITION` | 2 | Occurrences of an ad saying the same context |
| `AD_STOP_WORD_CONTENT_TYPES` | `AD,SPONSORSHIP,CHANNEL_PROMO,BUMPER` | Ad types read |
| `AD_STOP_WORD_VALIDATED` | true | `validated` value of ad-detection stop words (false: wait for review) |
| `AD_OCCURRENCE_TIMEZONE` | `UTC` | Time zone of `ad_occurrence.occurrence_date` |
| `FILTER_DAYS_STOP_WORD` | 30 | (update job) only stop words created in the last N days are applied |
| `STOP_WORD_KEYWORD_ONLY` | false | (update job) only reprocess segments matching a stop word |

Hard-coded thresholds of the repetition method: a keyword must be said ≥ 10 times on a channel, 5 keywords per channel, context from 35 characters before the keyword, at least 20 characters beyond the keyword.

## Limits to keep in mind

- **Only the top keywords are checked.** An ad whose keyword is not among the 5 most frequent of a channel over the week is not found. The frequency threshold also means a rare ad (fewer than `MIN_REPETITION` broadcasts) is missed.
- **Detection is by repetition, not by understanding**: a legitimate text that repeats (a news jingle, a weather bulletin, a programme's recurring introduction) can be saved as a stop word. This is why the `validated` flag exists.
- **Fixed-length extracts**: an ad whose wording varies (a different offer each time) produces contexts that are all different and are not grouped.
- The count is across all channels of the country, but the `channel_title` saved is only the first channel where the keyword ranked in the top 5.
- A stop word removes the text **everywhere** it appears in transcripts (not only when it was broadcast as an ad): it is a text match, with no time or channel scope.
- In the code, `is_already_known_stop_word` (similarity with existing stop words) is unused, and would return true for any non-zero `partial_ratio`: the hash id is the only protection against duplicates, so near-identical contexts with different hashes are all saved.
- The job default of `MIN_REPETITION` is 15 (environment), while the function default is 20: the environment value is the one that applies in production runs.

## Related

- Root `README.md`, "Stop words" and "Remove a stop word" (env variables and the SQL to disable one).
- `docs/windmill_flows.md` for the flows that schedule the job.
- "Keywords said during the ads (hors pub columns)" in the root `README.md`, and `CLAUDE.md` section 2, for the dbt method that removes classified ads from the barometer without touching `public.keywords`.
