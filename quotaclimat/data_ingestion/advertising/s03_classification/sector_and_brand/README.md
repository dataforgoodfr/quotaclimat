# Sector and brand classification

Five stages that tell what each ad advertises: its content type, sector, sub-category and brand. They run after the speech-to-text (`transcription/audio`), which gives them the transcript. The second one, `e2_ocr`, runs the OCR (`transcription/ocr`) at the point where it's needed: after `e1_classify_ad`, which finds the ads it reads, and before `e5_canonicalise_brand`, which uses its text.

The pipeline combines a rules-based dictionary lookup and a vision LLM. The dictionary is the source of truth when it knows the brand; the model fills in the gaps for unknown brands and ambiguous cases.

Each stage selects the ads of the pool (not soft deleted, broadcast since `CLASSIFICATION_START_DATE`, see [../README.md](../README.md)) by their `prediction_status`, processes them, and writes a new status that is either final or picked up by a downstream stage. How a stage runs, the environment variables and the installation: [../README.md](../README.md).

## Stages

| Module | Reads | Writes | Model |
|---|---|---|---|
| `e1_classify_ad` | `prediction_status IS NULL` | `ad_type_done` / `not_ad` / `ad_type_parse_error` / `video_decode_error`; `fragment_type`, `predicted_sector` | VLM |
| `e2_ocr` | `fragment_type='AD'`, `ocr_transcript IS NULL` | `ocr_transcript` (no status) | OCR |
| `e3_dict_match` | `ad_type_done` | `dict_tier1` / `dict_tier2` / `dict_tier3` / `dict_tier2_no_kw` / `dict_tier3_no_kw` / `dict_miss`; sector, sub-category and brand when the dictionary knows them | none |
| `e4_classify_subcat` | `dict_tier2_no_kw` / `dict_tier3_no_kw` / `dict_miss` | `subcat_done` / `subcat_parse_error` / `video_decode_error` / `no_sector_found`; `predicted_product_category` | VLM |
| `e5_canonicalise_brand` | ads with a brand that the dictionary didn't spell, and no `predicted_brand` | `predicted_brand` | none |

Run each with `poetry run python -m quotaclimat.data_ingestion.advertising.s03_classification.sector_and_brand.<module>`.

### `e1_classify_ad`: content type, sector, brand

- **Selects** the ads with `prediction_status IS NULL` (and not `fragment_type='no_data'`), the newest first; `CHANNEL` keeps those broadcast on one channel.
- **Sends** the video (a presigned URL) and the prompt `prompts/ad_type.yaml`: its system prompt lists the sectors of the taxonomy (`{{ sector_list }}`), its user prompt gives the transcript (`{{ transcript }}`).
- **The answer** must fit `build_ad_classification_model(taxonomy.SECTORS)` (`classification_schema.py`). The schema is sent to the endpoint, which constrains the answer to it (guided decoding), and the answer is then validated with pydantic: `sector_code` is one of the taxonomy's sectors; product and sector are emptied unless `content_type` is `AD`, the brand is kept for every content type (the sponsor of a sponsorship, the channel of a channel promo: `e5_canonicalise_brand` spells it, the analyses only read the ads, and the merge of split ads never pairs such a content); when nothing in the clip names the brand (`brand_evidence` null), `brand_source` is `NOT_IDENTIFIABLE` and every later field is empty (brand, product/general, product, sector): an ad without an identifiable brand isn't classified further. The grammar enforces it, since the schema sent to the endpoint has two variants that differ from `brand_evidence` on (with an evidence, `brand_source` can't be `NOT_IDENTIFIABLE`; without one, it must be and only nulls follow), and pydantic empties these fields too for a model the grammar doesn't guide. The grammar doesn't empty the product and sector of a content that isn't an ad: the prompt asks the model to, and pydantic does. The keys are the prompt's output format, all required, in its order (a test checks that the schema and the prompt agree), and the endpoint generates them in that order, so the notes come before what they decide: what the clip shows (`observations`) and the sponsorship phrase if any (`sponsorship_formula`) before the content type; the text that names the brand (`brand_evidence`) before where it is and the brand, so the model can't name a brand it didn't see or hear; then product/general (`ad_subject`), what is sold (`product_type`, a generic description such as `dentifrice`; `product_name`, the commercial name without the brand, such as `White Now`) and the reasoning on the sector (`sector_reasoning`) before the sector. Guided decoding doesn't rule out an invalid answer (truncated, or broken by the thinking), hence `ad_type_parse_error`.
- **Writes**, in `prediction`, one entry with the stamp of the run, the answer and the error (it replaces the former entries, except those of the splits, `ad_period` and `split_mixed_ad`, see `s04_consolidation/e04_split_by_period`), and:

| Outcome | Writes |
|---|---|
| An advertising | `ad_type_done`, `fragment_type='AD'`, `predicted_sector`, `prediction_confidence` (mean of the two confidences, LOW = 1 to HIGH = 3) |
| Another content type | `not_ad`, `fragment_type` = that type (`BUMPER`, `CHANNEL_PROMO`, `SPONSORSHIP`, `OTHER`) |
| An invalid answer | `ad_type_parse_error`, with the answer (its JSON, or the start of its text) kept for inspection |
| A video the server can't read | `video_decode_error` |
| No video in the bucket | `fragment_type='no_data'`: never selected again |
| A timeout, 429 or 5xx | nothing: left for the next run |

### `e2_ocr`: the text on screen

Runs `transcription/ocr/ocr.py` (same options: `LIMIT`, `RERUN=1`, `FPS`). It reads the frames of the ads `e1_classify_ad` found (`fragment_type='AD'`) and writes their on-screen text in `ocr_transcript`; it doesn't change the status. `e5_canonicalise_brand` uses that text to give a brand read on screen the dictionary's spelling.

### `e3_dict_match`: the brand dictionary

No model. It looks up the brand read by `e1_classify_ad` in the [dictionary](#reference-data), whose brands are in three tiers:

| Tier | The brand gives | Status |
|---|---|---|
| 1 | the sector and the sub-category | `dict_tier1` |
| 2 | the sector; a product keyword picks the sub-category | `dict_tier2`, or `dict_tier2_no_kw` without a keyword |
| 3 | nothing on its own (it spans several sectors); only a keyword decides both | `dict_tier3`, or `dict_tier3_no_kw` without a keyword |
| — | unknown brand | `dict_miss` |

- **Brands are compared as keys**: lowercase, without accents, punctuation or spaces, `œ`/`æ` spelled out and subscripts as digits (`advertising/tools/normalize.py`). So `Coca-Cola`, `coca cola` and `COCACOLA` are the same brand. An alias (`alias_marque`) is matched as the brand itself.
- **Writes** `prediction_status` and `prediction_method` = the status above; `predicted_sector` (the dictionary's, or for `dict_tier3_no_kw` and `dict_miss` the one of `e1_classify_ad`, unless its `sector_confidence` is `LOW`, which the prompt defines as not telling what is sold: the ad then gets `no_sector_found` in `e4_classify_subcat`); `predicted_product_category` when the dictionary decides it; `predicted_brand` = the dictionary's spelling, except for `dict_tier3_no_kw` and `dict_miss`, left to `e5_canonicalise_brand`.
- `dict_tier2_no_kw`, `dict_tier3_no_kw` and `dict_miss` go to `e4_classify_subcat` for their sub-category.
- **`FULL_RERUN=1`**: after a dictionary change, reruns it over every ad of the pool it already matched, and the new ones. An ad whose dictionary answer (method, sector, sub-category, brand) and sector to write didn't change is left as it is, with its sub-category and brand. Any other is rewritten as on a first match, so `e4_classify_subcat` and `e5_canonicalise_brand` pick it up again when the dictionary doesn't decide. The log counts the changes (`dict_tier3 -> dict_miss`...). Left out: the ads corrected by hand (`prediction_method` `manual`) and the merged ads (`merge_inherited...`), classified in `s04_consolidation`; a dictionary change does not reach the merged ads.
- **`DRY_RUN=1`** runs everything, then rolls the writes back.

### `e4_classify_subcat`: sub-category

- **First**, the pending ads without a sector, or with a sector that has no sub-categories in the taxonomy, get `no_sector_found`.
- **Selects** the ads at `dict_tier2_no_kw`, `dict_tier3_no_kw` or `dict_miss`.
- **Sends** the video and the prompt `prompts/subcat.yaml`: the notes of `e1_classify_ad` (`{{ brand_name }}`, `{{ product_type }}`, `{{ product_name }}`, `{{ ad_subject }}`, from its `ad_type` entry), `{{ sector_code }}`, `{{ sector_label }}`, `{{ sub_cat_list }}` of the sector, `{{ transcript }}`. The answer schema is built for the ad's sector (`build_subcategory_model`), so the model can only answer a sub-category of that sector, or null. Its keys are generated in order: `observations` and `reasoning` before `sub_category_code`, then `confidence`.
- **Writes**, adding its entry to `prediction` after those of the previous stages:

| Outcome | Writes |
|---|---|
| An answer | `subcat_done`, `predicted_product_category`, `prediction_method` = `dict_tier2+llm_subcat` (from `dict_tier2_no_kw`) or `llm_subcat` |
| An invalid answer | `subcat_parse_error`, the answer kept for inspection |
| A video the server can't read | `video_decode_error` |
| No video in the bucket | nothing: left pending, for when the exportation (s02) exports it again |

### `e5_canonicalise_brand`: one spelling per brand

- **Selects** the ads with a brand read by `e1_classify_ad` that the dictionary didn't spell (not `dict_tier1`, `dict_tier2`, `dict_tier2_no_kw`, `dict_tier3`) and no `predicted_brand`. With **`RECANONICALISE=1`**, all of them, whatever their `predicted_brand`. Never the ads corrected by hand (`prediction_method` `manual`): their brand, or their lack of one, is the reviewer's. Only the ads of the pool are compared: a brand only broadcast before `CLASSIFICATION_START_DATE` is neither in the review tabs nor counted for a group's spelling. Use it after a dictionary change (and `FULL_RERUN`), new verdicts or a threshold change: without it, only the new brands are compared, and only among themselves.
- **The spelling of each brand key**, in order:
  1. **The dictionary's**, when the key is close to a dictionary brand or alias (score ≥ 92, at most 2 letters apart in length), or when that brand is read on screen by the OCR and the key is recognisably it (≥ 70; ≥ 86 for a dictionary name of 5 letters or fewer).
  2. **Otherwise, the clustering**: a key merges into the closest brand already kept that shares a sector with it (score ≥ 88; ≥ 92 for a key of 5 letters or fewer, where one letter matters more). The shared sector keeps Orange the telecom company apart from an orange juice.
  3. **Reviewers' verdicts** from the sheet: `merge` forces two brands together, `split` keeps them apart.

  A group of merged brands takes the spelling of its first one: dictionary spellings first, then the brand with the most ads. A brand the dictionary doesn't spell is written as its key's readable form: lowercase, without punctuation (`gerbly`).
- **Writes** `predicted_brand`, for the ads of the run only.
- **Audits**, rewritten on each run, as CSV files in `data/` and, unless `SHEET_REVIEW=0`, in two tabs of the sheet with a `verdict` column:
  - `brand_merges_audit` (`brand_merges.csv`): the merges a verdict could undo, with how each was decided (`pass`: `dict_override`, `dict_ocr`, `fuzzy`, `allowlist` for a `merge` verdict, `spacing`). Left out: the same key written differently (`gerble` → `Gerblé`), and a brand the dictionary spells by its own name or alias (`gerbe` → `Gerblé`).
  - `brand_near_misses_audit` (`brand_merge_near_misses.csv`): the pairs kept apart that end up with different spellings: `below_threshold` (a shared sector, at most 8 points under the threshold) or `sector_blocked` (close enough, but no shared sector).
  - `brand_dict_gaps.csv` (no tab): brands close to a dictionary entry (86 to 91) that weren't given its spelling, likely missing aliases. `verdict`: `no_ocr`, `screen_backs_variant` (the screen shows the variant's own spelling) or `unconfirmed`.

**Verdicts.** Pick `merge` or `split` in the `verdict` column of the two tabs. The next run collects them, before rewriting the tabs, into the `brand_overrides` tab, which keeps them from one run to the next. Its `key_a` and `key_b` columns hold brand keys (lowercase, no spaces). Two limits:
- A verdict only joins brands among the ads of the run. The ads spelled by the dictionary are not among them, so a `merge` towards a dictionary brand does nothing: to give a misspelling the dictionary's spelling, add it as an alias of that brand.
- A `split` doesn't undo a dictionary spelling given by name (score ≥ 92, `dict_override`); it does undo one given by the screen (`dict_ocr`) and the clustering.

## Reference data

The taxonomy and the brand dictionary are kept in the Google Sheet (`ADVERTISING_SPREADSHEET_ID`):

| Tabs | Loaded by | Content |
|---|---|---|
| `secteurs`, `catégories` | `reference_data/taxonomy.py` | the sectors, and the sub-categories of each sector, with their labels and descriptions for the prompts |
| `marques_type_1`, `marques_type_2`, `marques_type_3` | `reference_data/dictionary.py` | one row per brand and rule: `nom_marque`, `secteur`, `catégorie`, `mots_clés_produit`, `alias_marque` |

They are snapshotted locally in `reference_data/*_versions/` (git-ignored). Stages read the latest snapshot and never touch the network, except on a machine without a snapshot, where the first import fetches the sheet. To pick up edits made in the sheet:

```bash
poetry run python -m quotaclimat.data_ingestion.advertising.s03_classification.sector_and_brand.reference_data.taxonomy
poetry run python -m quotaclimat.data_ingestion.advertising.s03_classification.sector_and_brand.reference_data.dictionary
```

A new snapshot is only written when the content changed.

The rules of the dictionary and how an ad is matched against them are in `advertising/tools/brand_dictionary.py`, shared with the merge of split ads (`s04_consolidation`), which reads the same tabs from their copy in the database (`advertising.ref_ome_marques_type_*`).

- **`alias_marque`** lists other names of the brand seen in ads (misheard spellings, short forms), separated by `;`: an ad under an alias is matched as the brand itself, with its spelling, sector and sub-category. Variants that differ only by case, accents, punctuation or spaces are already matched without an alias. The sync fails when an alias is another brand's name or the alias of two brands.
- **`mots_clés_produit`** (types 2 and 3, separated by `;`) are looked for in what `e1_classify_ad` says is sold (`product_type` and `product_name`, `tools/brand_dictionary.sold`), and in the transcript only when it found no product. The keywords describe products (`yaourts`, `lait UHT`), so they are mostly found in `product_type`. When several keywords match, the one with the most words wins, then the longest; when the most specific ones lead to different sub-categories, none decides.

**To apply a dictionary change** (brands or aliases added, corrected or removed) to past ads: sync the dictionary, run `e3_dict_match` with `FULL_RERUN=1` (with `DRY_RUN=1` first, to see how many ads change), then `e4_classify_subcat`, then `e5_canonicalise_brand` with `RECANONICALISE=1`. Ads whose dictionary answer didn't change keep their sub-category and brand, and cost nothing.

## Statuses

Every value of `prediction_status`. They are declared in `advertising/tools/prediction_status.py`: `FINAL_PREDICTION_STATUSES`, the ads whose brand and sector are shown in the analyses (`analytics.publicites`, through the dbt var `final_prediction_statuses`, see `my_dbt_project/README.md`, and the screenshots of `s05_enrichment/e02_screenshots`), and `NON_FINAL_PREDICTION_STATUSES`, left out of them. `test/advertising_classification/test_prediction_status.py` reads the code of the advertising package and fails when a status written or read is in neither list, when a declared status is never used, or when the dbt var differs from the Python list: a new status goes into one of the lists, and into this table.

| Status | Set by | Meaning | Next | Final |
|---|---|---|---|---|
| `NULL` | | not classified yet | `e1_classify_ad` | no |
| `ad_type_done` | `e1_classify_ad` | an advertising, with its sector | `e3_dict_match` | no |
| `not_ad` | `e1_classify_ad`, `e3_dict_match` | not an advertising (`fragment_type` `BUMPER`, `CHANNEL_PROMO`, `SPONSORSHIP`, `OTHER`) | | no |
| `ad_type_parse_error` | `e1_classify_ad` | invalid answer, kept for inspection | | no |
| `video_decode_error` | `e1_classify_ad`, `e4_classify_subcat` | the server couldn't read the video | | no |
| `dict_tier1`, `dict_tier2`, `dict_tier3` | `e3_dict_match` | the dictionary decides the sector and the sub-category | | yes |
| `dict_tier2_no_kw` | `e3_dict_match` | the dictionary gives the sector and the brand, no keyword decides the sub-category | `e4_classify_subcat` | yes |
| `dict_tier3_no_kw` | `e3_dict_match` | a brand of several sectors, no keyword decides; the sector of `e1_classify_ad` is kept | `e4_classify_subcat` | yes |
| `dict_miss` | `e3_dict_match` | brand not in the dictionary; the sector of `e1_classify_ad` is kept | `e4_classify_subcat` | yes |
| `subcat_done` | `e4_classify_subcat`, `s04_consolidation` (manual correction) | sub-category given by the model, or by hand to an ad waiting for it | | yes |
| `subcat_parse_error` | `e4_classify_subcat` | invalid answer, kept for inspection | | no |
| `no_sector_found` | `e4_classify_subcat` | no sector, or a sector without sub-categories in the taxonomy | | no |
| `merge_inherited` | `s04_consolidation`, merge of split ads | a merged ad with the classification its pieces agree on, or else the one of the pieces covering the longest duration (`tools/ad_merge.py`); not processed by the stages | | yes |
| `no_data` | an earlier version of the sub-category stage | the video was missing | `e3_dict_match` with `FULL_RERUN=1` | no |

`dict_tier2_no_kw`, `dict_tier3_no_kw` and `dict_miss` are final although `e4_classify_subcat` still processes them: they already have their sector, and it only adds the sub-category. `e3_dict_match` with `FULL_RERUN=1` can send an ad at another status back to `e4_classify_subcat`, when the dictionary's answer for it changed. `e5_canonicalise_brand` doesn't change the status.

The merge of split ads also writes `dict_tier1`, `dict_tier2` and `dict_tier3`: a merged ad whose pieces disagree gets the dictionary's decision on their whole transcript, with `prediction_method` `merge_inherited+<status>`. A final status is shown in the analyses only for an advertising (`fragment_type` `AD`): a manual correction can change the content type of a classified ad, see `s04_consolidation/README.md` (`e02_manual_corrections`).

The stages never rewrite an ad corrected by hand (`prediction_method` `manual`): a corrected advertising keeps its status (`subcat_done` when the correction gives the sub-category of an ad waiting for it), a content corrected to another type only goes through `e3_dict_match` to get `not_ad`. An ad that a correction sends back to the classification (`ad_type_done`, with the corrected brand and sector in its `ad_type` prediction) has no `prediction_method`, and is processed like any other.

**`prediction_status` vs `prediction_method`**

- `prediction_status` = where the ad is *now*. It advances as the stages run, and is what each stage's `select_pending` filters on to pick up work. It also records parse errors (`ad_type_parse_error`, `subcat_parse_error`).
- `prediction_method` = how the final answer was *produced*: the stages that contributed to it (`dict_tier1`, `dict_tier2+llm_subcat`, `llm_subcat`...). Empty when no answer was produced.

**`prediction`** holds one entry per stage (`ad_type`, `dict_match`, `subcat`), each with the stamp of its run (stage, model, `run_id`, versions of the prompt, taxonomy, dictionary and sampling, and their `config_hash`), the model's answer (`raw_response`) and the error, if any.
