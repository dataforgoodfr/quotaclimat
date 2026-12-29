# L’Observatoire des médias sur l’écologie (OME) ![badge](https://img.shields.io/endpoint?url=https://gist.githubusercontent.com/polomarcus/579237daab71afbb359338e2706b7f36/raw/test.json)



![](quotaclimat/utils/coverquotaclimat.png)
The OME is run by a consortium of organisations comprising [Data for Good](https://dataforgood.fr/), [Eleven Strategy](https://eleven-strategy.fr/), [Expertises Climat](https://expertisesclimat.fr/), [Mediatree](https://mediatree.fr/), [Pour plus de climat dans les médias](https://climatmedias.org/), [QuotaClimat](https://quotaclimat.org/) and [éclaircies](https://eclaircies.co/). 

It is supported and guided by [ADEME](https://www.ademe.fr/) as part of a call for proposals on ‘Communs Sobriété et résilience des territoires’ launched in 2022. This call for proposals aims to bring together all willing stakeholders to produce open resources, which make a significant contribution to climate change mitigation and adaptation by creating and sharing these resources.
The Observatory receives methodological guidance and financial support from the [Arcom](https://www.arcom.fr/).

The OME aims to measure the proportion of environmental topics in media news content. It provides the general public with objective, reliable and standardised data, enabling them to analyse how the media covers environmental issues.

More at https://observatoiremediaecologie.fr/


### Introduction Videos
- 2022-09-28, Introduction by Eva Morel (Quota Climat): from 14:10 to 32:00 https://www.youtube.com/watch?v=GMrwDjq3rYs
- 2022-11-29 Project status and prospects by Estelle Rambier (Data): from 09:00 to 25:00 https://www.youtube.com/watch?v=cLGQxHJWwYA
- 2024-03 Project tech presentation by Paul Leclercq (Data) : https://www.youtube.com/watch?v=zWk4WLVC5Hs

# Development and Contribution
## Index
- [I want to contribute! Where do I start?](#contrib)
- [Development](#wrench-development)
  - [File Structure](#file_folder-file-structure)
  - [Setting up the environment](#nut_and_bolt-setting-up-the-environment)

# 🤱 I want to contribute! Where do I start?

1. Learn about the project by watching the introduction videos mentioned above.
2. Create an issue or/and join https://dataforgood.fr/join and the Slack #offseason_quotaclimat.
3. Introduce yourself on Slack #offseason_quotaclimat

##  :wrench: Development

## Contributing

### :nut_and_bolt: Setting up the environment
Doing the following step will enable your local environement to be aligned with the one of any other collaborator.

First install pyenv:

<table>
<tr>
<td> OS </td> <td> Command </td>
</tr>

<tr>
<td> MacOS </td>
<td>

```bash
cd -
brew install pyenv # pyenv itself
brew install pyenv-virtualenv # integration with Python virtualenvsec
```
</td>
</tr>

<tr>
<td> Ubuntu </td>
<td>

```bash
sudo apt-get update; sudo apt-get install make build-essential libssl-dev zlib1g-dev \
libbz2-dev libreadline-dev libsqlite3-dev wget curl llvm \
libncursesw5-dev xz-utils tk-dev libxml2-dev libxmlsec1-dev libffi-dev liblzma-dev

curl https://pyenv.run | bash
```
</td>
</tr>

<tr>
<td> Windows </td>
<td>
An installation using miniconda is generally simpler than a pyenv one on Windows.
</td>
</tr>
</table>

Make the shell pyenv aware:

<table>
<tr>
<td> OS </td> <td> Command </td>
</tr>

<tr>
<td> MacOS </td>
<td>

```bash
eval "$(pyenv init --path)"
eval "$(pyenv init -)"
eval "$(pyenv virtualenv-init -)"
```

</td>
</tr>

<tr>
<td> Ubuntu </td>
<td>

```bash
export PYENV_ROOT="$HOME/.pyenv"
command -v pyenv >/dev/null || export PATH="$PYENV_ROOT/bin:$PATH"
eval "$(pyenv init -)"
eval "$(pyenv virtualenv-init -)"
```
</td>
</tr>

<tr>
<td> Windows </td>
<td>

:fr: Dans Propriétés systèmes > Paramètres système avancés >  Variables d'environnement...
Choisissez la variable "Path" > Modifier... et ajoutez le chemin de votre installation python, où se trouve le python.exe. (par défaut, C:\Users\username\AppData\Roaming\Python\Scripts\ )

:uk: In System Properties > Advanced >  Environment Variables...
Choose the variable "Path" > Edit... et add the path to your python's installation, where is located the pyhton.exe (by default, this should be at C:\Users\username\AppData\Roaming\Python\Scripts\ )

In the console, you can now try :
```bash
poetry --version
```

</td>
</tr>
</table>



Let's install a python version (for windows, this step have been done with miniconda):
```bash
pyenv install 3.11.6 # this will take time
```
Check if it works properly, this command:
```bash
pyenv versions
```
should return:
```bash
  system
  3.11.6
```

Then you are ready to create a virtual environment. Go in the project folder, and run:
```bash
  pyenv virtualenv 3.11.6 quotaclimat
  pyenv local quotaclimat
```

In case of a version upgrade you can perform this command to switch
```
eval "$(pyenv init --path)"
pyenv activate 3.11.6/envs/quotaclimat
```

You now need a tool to manage dependencies. Let's use poetry.
On windows, if not already installed, you will need a VS installation.

Link : https://wiki.python.org/moin/WindowsCompilers#Microsoft_Visual_C.2B-.2B-_14.x_with_Visual_Studio_2022_.28x86.2C_x64.2C_ARM.2C_ARM64.29

```bash
pip install poetry
poetry update
poetry lock
```
NLDA : I have not been able to work with wordcloud on windows. 

When you need to install a new dependency (use a new package, e.g. nltk), run 
```bash
poetry add ntlk
```
Update dependencies
```
poetry self update
```

After commiting to the repo, other team members will be able to use the exact same environment you are using. 

## Docker
First, have docker and compose [installed on your computer](https://docs.docker.com/compose/install/#installation-scenarios)

Then to start the different services
```
## To run only one service, have a look to docker-compose.yml and pick one service :
docker compose up metabase
docker compose up ingest_to_db
docker compose up mediatree
docker compose up test
```

### docker secrets
inside the "secrets" folder, you should have these 4 files, you can put dummy values or ask Quota Climat team for the real ones.
```
secrets: # https://docs.docker.com/compose/use-secrets/
  pwd_api:
    file: secrets/pwd_api.txt
  username_api:
    file: secrets/username_api.txt
  bucket:
    file: secrets/scw_bucket.txt
  bucket_secret:
    file: secrets/scw_bucket_secret.txt
```

If you add a new dependency, don't forget to rebuild
```
docker compose build test # or ingest_to_db, mediatree etc
```

### Media tools image (used for advertising detection)
```
docker build -f Dockerfile -t quotaclimat_base:latest .
docker build -f Dockerfile.ffmpeg -t quotaclimat_base_ffmpeg:latest .
```
In CI, it's built `FROM` the freshly pushed `quotaclimat_base:${PROJECT_VERSION}` image and pushed as `quotaclimat_base_ffmpeg`, which is what the `ad_s01_run_detection` Scaleway job runs.

### Check what is missing in Mediatree's bucket (advertising detection)
Before running the detection, you can check which 2-minutes files of a week are missing in Mediatree's bucket, for every channel of the bucket. It only lists the bucket (nothing is downloaded), so it takes a few seconds:
```
COVER_CHECK_ONLY=true START_DATE=2026-10-12 poetry run python quotaclimat/data_ingestion/advertising/s01_detection/run.py
```
- `START_DATE` is the Monday of the week, complete in Mediatree's bucket (from the Tuesday after it, 6 a.m. Paris time, see `MEDIATREE_DATA_DELAY_HOURS` below). `COVER_CHECK_CHANNELS=tf1,france2` limits the check to some channels.
- The expected files are the shows of the program grid (see "Program Metadata table") whose grid is valid that week, with margins of 15 minutes before and after (`PROGRAM_MARGIN_BEFORE_MINUTES`, `PROGRAM_MARGIN_AFTER_MINUTES`), rounded up to Mediatree's even minutes.
- The report gives a table per channel (missing time, shows entirely missing, partly missing, or complete but with missing margins), then for each channel the shows not fully received and the missing time slots, grouped by time of day (a slot missing every day is written once, `every day`).

The same summary is written in the text report of a normal detection run.

### Run the advertising detection
`entrypoints/ad_s01_run_detection.sh` (Scaleway job `ad_s01_run_detection`) processes one week (Monday to Sunday, Paris time) of every channel that needs it, one channel after the other, then stops:

1. it reads the date of the last occurrence of every channel of `ROLLING_CHANNELS` in `advertising.ad_occurrence` and logs a summary (`State of the channels`): last occurrence and next week to process (the Monday after it) of each channel;
2. the week to process is the oldest of these next weeks;
3. the channels to run are the ones whose next week is this one (the others have already been processed on it);
4. these channels are processed one by one, in the order of `ROLLING_CHANNELS`. A channel that fails does not stop the others: the job fails at the end, and the next run takes this channel again (it is still on the oldest week). The same goes for a run stopped by the job's timeout. The logs end with the status and the duration of every channel (`Result of the week of ...`).

So each run moves the late channels one week forward, and once every channel is on the same week, each run processes one week of all of them. The job's timeout has to cover a week of every channel.

A week in which a channel gets no occurrence at all (no file in Mediatree's bucket, for instance) does not move its last occurrence: the next runs take the same week of this channel again, and the other channels wait. Run the following week by hand for this channel (`CHANNEL`, `START_DATE`) to get out of it.

Only the 2-minutes files of the shows of the program grid (see "Program Metadata table") (with the same margins as the cover check) are downloaded and analysed: files of the bucket outside the program are skipped, missing ones are reported in the text report. The job's disk is 1 GB while a week of audio weighs several GB (up to ~7 GB for a 24h news channel): files are downloaded, split in chunks and deleted by batches of 100 (`DOWNLOAD_BATCH_SIZE` in `e00_download_audio.py`). When a run processes several channels, each channel runs in its own Python process (`_run_in_subprocess` of `run.py`, spawn): Python does not give back to the system the memory of the objects it freed, so without it the memory of the job rose from channel to channel. A channel whose process fails (exit code in the logs, `-9` when it is killed) is marked `FAILED` and the next channels still run. The local caches (`.cache`: chunks, reports, audio) are deleted after each channel.

| Variable | Purpose |
|---|---|
| `ROLLING_CHANNELS` | Channels of the job, e.g. `tf1,itele,arte` |
| `CHANNEL` | Processes this channel only, instead of `ROLLING_CHANNELS` |
| `START_DATE` | Monday of the week to process, for every channel of the run (already processed or not). Empty: the oldest "Monday after the last week with occurrences" of the channels |
| `MINIMAL_START_DATE` | Monday to start from for a channel without any occurrence. A channel added to `ROLLING_CHANNELS` starts from it: it is the only one to run until it has caught up with the others |
| `MEDIATREE_DATA_DELAY_HOURS` | Hours after the end of the week (Monday midnight, Paris time) before processing it, for Mediatree to deliver its last day (default: 30, Tuesday 6 a.m.) |
| `AUDIO_WORKERS` | Number of worker processes of the CPU bound steps: audio processing, `chunk_identification` and `chunk_grouping` (default: Scaleway CPUs minus 1, the main process downloading the audio and reading the database) |

Every log line of a channel starts with its name (`tf1 | INFO - ...`, `set_log_prefix` of `quotaclimat/utils/logger.py`, worker processes included). The logs give the start and the duration of every step (`Step <name>: start`, `Step <name>: done in <n>s`): `audio_listing`, `audio_download_and_processing`, `chunk_identification`, `chunk_grouping`, `fragment_classification`, `clean_pre_existing_occurrences`, `database_storage`. The start of a step gives the memory used, its end the peak during the step (sampled every 5 seconds, `s01_detection/tools/memory.py`): `job` is the memory of the container (cgroup, page cache included), the one compared to the job's limit, `main process` the resident memory of the process of the channel (without its workers). `After <channel>, memory: ...` gives the memory of the job once the process of the channel has ended. `chunk_identification` compares the chunks of the week to the fingerprints of every ad of `advertising.ad`, so it grows with the table: it logs its progress every 30 seconds (ads compared out of the total, fingerprints, candidate and matching chunks).

There is no default value: without channels, or without a start date for a channel that has no occurrence, the job fails before processing anything. When the week to process is not complete in Mediatree's bucket yet, the job stops without doing anything, so a scheduled catch-up stops by itself. Mediatree delivers a day about 24 hours after it ends, and the last Sunday show (with its margin) can end on Monday morning: a week is processed from the Monday after it, midnight Paris time, plus `MEDIATREE_DATA_DELAY_HOURS` (default 30, so from Tuesday 6 a.m.). The check also applies with `START_DATE`: a week processed with its last day missing would not be taken again, the next run starting from the Monday after its last occurrence.

The chunks of the week are first compared with the ads already in `advertising.ad` (`e03_already_identified_advertising.py`). Only the ads detected less than 3 months before the Monday of the processed week are searched for (`KNOWN_AD_MAX_AGE`): first detection or last occurrence not deleted, on any channel. An older ad that is broadcast again is detected as a new ad. A broadcast is matched to an ad when every chunk of the ad matches the next chunks of the week (from the start of the ad, or from its middle at the start of a recording). When several ads match the same broadcast (two spots of an advertiser sharing their music or voice, for instance), the ads (`fragment_type` `advertising` or `AD`) win over the other content, a match from the start of an ad over one from its middle, then the ad covering the most chunks of the week (the longer version of a spot over the shorter version that is its beginning), then the most similar one: mean score of its matched chunks (`FingerprintsCompare.matching_score`, the score compared with the similarity threshold, kept from the comparison rather than computed again). A broadcast matched to an ad more than `AD_PERIOD` (61 days) after its first detection goes to the child of the ad, a new ad created at its first such broadcast with the fingerprints of the ad, then exported and classified like any new ad (`database_storage`, `tools/ad_period.py`, see `s04_consolidation/e04_split_by_period/README.md`).

The comparisons of fingerprints of `chunk_identification` (a task per page of 1000 ads of the database) and `chunk_grouping` (a task per range of 500 chunks of the week, candidate search and comparison) run in the `AUDIO_WORKERS` processes (`s01_detection/tools/parallel.py`). The fingerprints of the week are given to them once, packed in numpy arrays (with the fork start method, the workers share them without copy). The garbage collector is frozen (`gc.freeze()`, `frozen_gc` of `parallel.py`) while a pool of workers lives, the audio processing pool included: otherwise the full collections of each worker write in the Python objects inherited from the main process (the chunks of the week), and each worker gets its own copy of them. `fragment_classification` stays in one process: its merges of groups that follow each other (`Classification: merging <n> couples of groups` in the logs) only visit the fragments of the two groups.

### Read the detection chunks (DuckDB)
At the end of each week processed, the detection saves every chunk of the week (ads or not) with its fingerprint in the advertising bucket, as a hive-partitioned Parquet dataset (`export_chunks_to_s3` in `e07_export_raw_data.py`), one folder per Paris day and channel:
```
chunks/year=2026/month=12/day=14/channel=tf1/week_2026-12-14.parquet
```
```sql
CREATE SECRET (TYPE s3, KEY_ID '<BUCKET>', SECRET '<BUCKET_SECRET>', REGION 'fr-par', ENDPOINT 's3.fr-par.scw.cloud', URL_STYLE 'path');

SELECT channel, day, count(*) AS nb_chunks, avg(duration_sec) AS mean_duration_sec
FROM read_parquet('s3://<ADVERTISING_BUCKET_NAME>/chunks/**/*.parquet', hive_partitioning = true)
WHERE year = 2026 AND month = 12
GROUP BY ALL;
```
- `year`, `month`, `day` (numbers, no leading zero) and `channel` come from the path: a filter on them only opens the matching files. `peaks` and `pairs` hold almost all the size: leave them out of the `SELECT` when they are not needed.
- `start_at` (UTC) is `start_sec` (epoch, seconds) as a timestamp. `fingerprint_hash` and `chunk_creator_hash` identify the parameters the chunk was computed with: only compare fingerprints with the same `fingerprint_hash`.
- `week_start` is the Monday of the run that wrote the row. The 15 minutes margins around the shows make two weeks overlap around Monday midnight: this audio is in the files of both weeks. To count it once, keep the rows whose Paris day is in their week: `WHERE make_date(year, month, day) BETWEEN week_start AND week_start + 6`.
- A new run of a week replaces its files. They are in `ONEZONE_IA`, not `GLACIER`, to stay readable.
- The weeks processed before this format are still one JSON per week and channel in `GLACIER`, under `raw_chunks/year=/month=/day=<Monday>/channel=/chunks.json`: DuckDB can't read them before they are restored.

### Explore postgres data using Metabase - a BI tool
```
docker compose up metabase -d
```
Will give you access to Metabase to explore the SQL table `sitemap table` or `keywords` here : http://localhost:3000/

To connect to it you have use the variables used inside `docker-compose.yml` :
* password: password
* username: user
* db: barometre
* host : postgres_db

#### Production metabase
If we encounter [a OOM error](https://www.metabase.com/docs/latest/troubleshooting-guide/running.html#heap-space-outofmemoryerrors), we can set this env variable : `JAVA_OPTS=-Xmx2g`

### Web Press - How to scrap 
The scrapping of sitemap.xml is done using the library [advertools.](https://advertools.readthedocs.io/en/master/advertools.sitemaps.html#)

A great way to discover sitemap.xml is to check robots.txt page of websites : https://www.midilibre.fr/robots.txt

What medias to parse ? This [document](https://www.culture.gouv.fr/Thematiques/Presse-ecrite/Tableaux-des-titres-de-presse-aides2) is a good start.

Learn more about [site maps here](https://developers.google.com/search/docs/crawling-indexing/sitemaps/news-sitemap?visit_id=638330401920319694-749283483&rd=1&hl=fr).

#### Scrap every sitemaps
By default, we use a env variable `ENV` to only parse from localhost. If you set this value to another thing that `docker` or `dev`, it will parse everything.

## Test
Thanks to the nginx container, we can have a local server for sitemap :
* http://localhost:8000/sitemap_news_figaro_3.xml

```
docker compose up -d nginx # used to scrap sitemap locally - a figaro like website with only 3 news
# docker compose up test with entrypoint modified to sleep
# docker exec test bash
pytest -vv --log-level DEBUG test # "test" is the folder containing tests
# Only one test
pytest -vv --log-level DEBUG -k detect
# OR
docker compose up test # test is the container name running pytest test
```

## Deploy
Every commit on the `main` branch will build an deploy to the Scaleway container registry a new image that will be deployed. Have a look to `.github/deploy-main.yml`.

Every push on any branch also builds `quotaclimat_base` and pushes it to the dev Scaleway registry, tagged `<branch>` and `<branch>-<short sha>` (job `build_and_push_docker_image` in `.github/workflows/test.yml`). Its Docker layer cache is stored in the same registry under the `buildcache-<branch>` tags: every branch reads `buildcache-main` and its own, so `poetry install` only runs again when `poetry.lock` changes. These tags can be deleted at any time, the next build just runs without cache.

The deployment (`.github/workflows/deploy-main.yml`) does the same in the production registry: each image (`quotaclimat_base`, `quotaclimat_with_media_tools`) has a `buildcache` tag, written and read by every deployment. `quotaclimat_with_media_tools` is built from the same `Dockerfile` with `--build-arg RUNTIME=runtime-media`, which installs ffmpeg before the code so that it stays cached. Every Scaleway job runs on one of these two images, with its own startup command set by the deployment (the print media jobs too, see [README_PRINT_MEDIA.md](README_PRINT_MEDIA.md)): a new job gets a `startup-command` rather than an image of its own. The jobs updated by the deployment, found by their name in Scaleway, are listed with their image and startup command in [.github/scaleway_jobs.yml](.github/scaleway_jobs.yml): to deploy a new job, create it in the Scaleway console, then add it there (no secret with its id).

The `apt-get install` layers take the current month as `APT_REFRESH` build argument (set by the workflows): the system packages are reinstalled, with their security fixes, once a month instead of staying frozen in the cache.

The version bump on `main` changes `pyproject.toml` at every merge. So that it doesn't invalidate the cache of `poetry install`, the Dockerfiles install the dependencies from a copy of `pyproject.toml` whose version is replaced by `0.0.0` (`deps` stage); the image keeps the real `pyproject.toml`.

In the runtime stage of the Dockerfiles, everything after the venv is a `COPY --link` and there is no `RUN`: each of these layers is built on its own, so a deployment that only changes the code doesn't download the venv layer from the cache, it only pushes the new code layers. The `poetry install` layer drops Poetry's download cache (`rm -rf $POETRY_CACHE_DIR`), and Poetry itself is installed into the venv in the `builder` stage (the entrypoints use `poetry run`).

### Manual build, without GitHub Actions
When GitHub Actions cannot run (e.g. the GitHub account is locked for billing), [.github/scripts/manual_build_and_push.sh](.github/scripts/manual_build_and_push.sh) builds both images from a fresh clone of `main` as it is on GitHub (never a branch, nor your own checkout: only the files tracked by git), for `linux/amd64`, checks that every file of `/app` (the venv aside) is tracked by git, and pushes them tagged with the short commit SHA and `latest`. Log in to the registry first (`scw registry login`).

```bash
./.github/scripts/manual_build_and_push.sh --no-push   # build and check only
./.github/scripts/manual_build_and_push.sh             # push to namespace-barometre as quotaclimat_base_manual / quotaclimat_with_media_tools_manual
```

By default the images go to the production registry (`namespace-barometre`, which holds only images of `main`) under other names (`--suffix _manual`), so nothing runs them unless pointed at `quotaclimat_base_manual:latest`. Production names need `--suffix '' --prod-names`; the Scaleway jobs then follow with `update_scaleway_jobs.sh <registry> <sha>`. With `--prod-names`, `latest` is only tagged with `--latest`: Windmill runs `quotaclimat_base:latest`, so it puts the image in production at the next `main-pipeline`. `--no-latest` leaves `latest` out in every case. Unlike the workflow, the script doesn't bump the version in `pyproject.toml` (nothing reads it) and doesn't run the tests.

Learn [more here.](https://www.scaleway.com/en/docs/tutorials/use-container-registry-github-actions/)

## Monitoring
With Sentry or [GlitchTip](https://glitchtip.com) (Sentry-compatible, hosted on the orchestrator, see `infrastructure/Readme.md`), with env variable `SENTRY_DSN`. The jobs call `sentry_init()` (`quotaclimat/utils/sentry.py`), which tags events and logs with `country` (`COUNTRY`), `service` (`SERVICE_NAME`, or the name of the entry script) and sets `environment` from `ENV`.

Learn more here : https://docs.sentry.io/platforms/python/configuration/options/

### Log format
The jobs that call `getLogger()` (`quotaclimat/utils/logger.py`) write `LEVEL - file.py:line | message`, without the time: Scaleway Cockpit and Kestra already put it in front of each line. The level stays in the line because Cockpit reads it from there (a line without it shows as `UNK`). `LOG_TIME=true` puts the time back, to run a script locally. Lines are colored only when stdout is a terminal (`LOG_COLOR=true`/`false` forces it): Cockpit (Grafana) takes as level the first level word of the line, and a color code glued to `INFO` hides it, so the line showed as `UNK`, or as `ERROR` when the message contained `error` (e.g. `error=23` in a progress line). `set_log_prefix("tf1")` (or `getLogger(prefix="tf1")`) starts every following line with `tf1 | `, `set_log_prefix(None)` removes it.

### Send logs to Sentry
By setting `SENTRY_LOGGING` to `"true"` we can send the job logs (`INFO` and above) to sentry or GlitchTip (as Scaleway Cockpit is not always reliable). The Kestra flows `barometre`, `barometre-catchup` and `barometre-i18n` (and the dev one) set it.

With Sentry, be aware that the first 5GB/month of logs are free, after that it's 0,5$/GB. GlitchTip, self-hosted, has no such fee: its retention is set by `GLITCHTIP_LOG_HOT_DAYS` and `GLITCHTIP_RETENTION_DAYS`, with older data archived to S3 (cold storage).

To check that logs reach GlitchTip, run the dev Kestra flow `glitchtip-log-test` (see `docs/kestra_flows.md`).

## Mediatree - Import data
Mediatree Documentation API : https://keywords.mediatree.fr/docs/

You must contact QuotaClimat team to 2 files with the API's username and password inside : 
* secrets/pwd_api.txt
* secrets/username_api.txt

Otherwise, a mock api response is available at https://github.com/dataforgoodfr/quotaclimat/blob/main/test/sitemap/mediatree.json

You can check the API with
```
curl -X POST https://keywords.mediatree.fr/api/auth/token/ \
               -H "Content-Type: application/x-www-form-urlencoded" \
               -d "grant_type=password" \
               -d "username=USERNAME" \
               -d "password=PASSWORD"
```

```
curl -X GET "https://keywords.mediatree.fr/api/epg/?channel=tf1&start_gte=2024-09-01T00:00:00&start_lte=2024-09-01T23:59:59&token=TOKEN_RECEIVED_FROM_PREVIOUS_QUERY"
```


### Run
```
docker compose up mediatree
```

### Configuration - Batch import
### Based on time
If our media perimeter evolves, we have to reimport it all using env variable `START_DATE` like in docker compose (epoch second format : 1705409797). By default, it will import 1 day, you can modify it with `NUMBER_OF_PREVIOUS_DAYS` (integer).

Otherwise, default is yesterday midnight date (default cron job).

#### Production safety nets
As Scaleway Serverless service can be down, if some dates are missing until today, it will start back from the latest date saved until today.

### Replay data
When dictionary change, we have to replay our data to update already saved data.
**As pandas to_sql with a little tweak can use upsert (update/insert)**, if we want to update already saved rows, we have to use :
* `START_DATE` 
* `NUMBER_OF_PREVIOUS_DAYS` 

For example to replay data from 2024-05-30 to 2024-05-01 we do from docker compose job "mediatree" (or scaleway job):
* `START_DATE` with unix timestamp of 2024-05-30 (1717020556)
* `NUMBER_OF_PREVIOUS_DAYS` to 30 to get back to 2024-05-01.

**Warning**: it might take several hours.

### Based on channel
Use env variable `CHANNEL` like in docker compose (string: tf1)

Otherwise, default is all channels

### Update without querying Mediatre API
In case we have a new word detection logic - and already saved data from Mediatree inside our DB (otherwise see Batch import based on time or channel) - we can re-apply it to all saved keywords inside our database.

⚠️ in this case, as we won't requery Mediatree API so we can miss some chunks, but it's faster. Choose wisely between importing/updating.

We should use env variable `UPDATE`  like in docker compose (should be set to "true")

In order to see actual change in the local DB, run the test first `docker compose up test` and then these commands :
```
docker exec -ti quotaclimat-postgres_db-1 bash # or docker compose exec postgres_db bash
psql -h localhost --port 5432 -d barometre -U user
--> enter password : password
UPDATE keywords set number_of_keywords=1000 WHERE id = '71b8126a50c1ed2e5cb1eab00e4481c33587db478472c2c0e74325abb872bef6';
UPDATE keywords set number_of_keywords=1000 WHERE id = '975b41e76d298711cf55113a282e7f11c28157d761233838bb700253d47be262';
```

After having updated `UPDATE` env variable to true inside docker-compose.yml and running `docker compose up mediatree` you should see these logs : 
```
 update_pg_keywords.py:20 | Difference old 1000 - new_number_of_keywords 0
```

We can adjust batch update with these env variables (as in the docker-compose.yml): 
```
BATCH_SIZE: 50000 # number of records to update in one batch
```
### Update only one channel 
Use env variable `CHANNEL` like in docker compose (string: tf1) with `UPDATE` to true

### Batch program data
`UPDATE_PROGRAM_ONLY` to true will only update program metadata, otherwise, it will update program metadata and all theme/keywords calculations.

`UPDATE_PROGRAM_CHANNEL_EMPTY_ONLY` to true will only update program metadata with empty value : "".

### Batch update from a date
With +1 millions rows, we can update from an offset to fix a custom logic by using `START_DATE_UPDATE` (YYYY-MM-DD - default first day of the current month), the default will use the end of the month otherwise you can specify `END_DATE` (optional) (YYYY-MM-DD) to batch update PG from a date range.

Env variables list : 
* START_DATE_UPDATE : string (YYYY-MM-DD ) - default to today - minus NUMBER_OF_DAYS (date is included in the query)
* END_DATE : string (YYYY-MM-DD ) - default to end of the month (date is included in the query)
* NUMBER_OF_DAYS : integer default to 7 days - number of days to update from (START_DATE_UPDATE - NUMBER_OF_DAYS) until START_DATE_UPDATE if START_DATE_UPDATE is empty
* STOP_WORD_KEYWORD_ONLY: boolean, default to False. If true will only update rows whose plaintext match top stop words' keyword. It uses to speed up update.
* BIODIVERSITY_ONLY: boolean (default=false), if true will only update rows that have at least one number_of_biodiversity_* > 0

Example inside the docker-compose.yml mediatree service -> START_DATE_UPDATE: 2024-04-01 - default END_DATE will be 2024-04-30
 
We can use [a Github actions to start multiple update operations with different date, set it using the matrix](https://github.com/dataforgoodfr/quotaclimat/blob/main/.github/workflows/scaleway-start-import-job-update.yml)


#### Production executions
~55 minutes to update 50K rows on a mVCPU 2240 - 4Gb RAM on Scaleway.
Every month has ~80K rows.

## SQL Tables evolution
Using [Alembic](https://alembic.sqlalchemy.org/en/latest/autogenerate.html) Auto Generating Migrations¶ we can add a new column inside `models.py` and it will automatically make the schema evolution :

```
# If changes have already been applied (on your feature vranch) and you have to recreate your alembic file by doing :
# 1. change to your main branch 
git  switch main
# 2. start test container (docker compose up testconsole -d / docker compose exec testconsole bash) and run "pytest -vv -k api" to rebuild the state of the DB (or drop table the table you want) - just let it run a few seconds.
# 3. rechange to your WIP branch 
git switch -
# 4. connect to the test container : docker compose up testconsole -d / docker compose exec testconsole bash
# 5. reapply the latest saved state : 
poetry run alembic stamp head
# 6. Save the new columns
poetry run alembic revision --autogenerate -m "Add new column test for table keywords"
# this should generate a file to commit inside "alembic/versions"
# 7. to apply it we need to run, from our container
poetry run alembic upgrade head
```

Inside our Dockerfile, we call this line 
```
# to migrate SQL tables schema if needed
RUN alembic upgrade head
```
### Channel metadata
In order to maintain channel perimeter (weekday, hours) up to date, we save the current version inside `postgres/channel_metadata.json`, if we modify this file the next deploy will update every lines of inside Postgresql table `channel_metadata`.

## Keywords
## Produce keywords list from Excel files
How to update the keyword dictionary from shared excel files ?

The dictionaries are `quotaclimat/data_processing/mediatree/keyword/keyword.json` (`THEME_KEYWORDS`) and `macro_category.json` (`MACRO_CATEGORIES`), loaded by `keyword.py` and `macro_category.py`. They are JSON, not Python literals: under a tracer (coverage in the CI, a debugger), CPython 3.12 takes about a minute to instrument a module of this size.

Download files locally to "document-experts" from Google Drive (ask on Slack) then :

Macro category sheet must be downloaded as a TSV as Dictionnaire - OME.xlsx - Catégories Transversales.tsv.

```
# Be sure to have updated the folder "document-experts" before running it :
poetry run python3 transform_excel_to_json.py
```

## Program Metadata table
The media perimeter is defined per country in `quotaclimat/data_processing/mediatree/i8n/<country>/channel_program.py` (France: `i8n/france/channel_program.py`).

To evolve the media perimeter, we use `program_grid_start` and `program_grid_end` columns to version all evolutions. Never delete or modify a line used by past data: close it with a `program_grid_end` (the day before the change) and add a new line starting the next day (`program_grid_start`). The program id is computed from the channel, weekday, program name and `program_grid_start`, so closed lines keep their id.

The France grid follows the perimeter Mediatree records for us (contract annex). The times are those of the shows, without the 15 minutes margins Mediatree adds before and after each block (see "Check what is missing in Mediatree's bucket" above).

`quotaclimat/data_processing/mediatree/program_metadata.py` builds the grid from these files (one entry per weekday, with its duration and an id), and `create_tables()` (`postgres/schemas/models.py`) writes it into the Program Metadata table at each import: there is no file to regenerate after updating a `channel_program.py`. The SQL queries and the advertising detection read this grid.

Program data will not be updated to avoid lock concurrent issues when using `UPDATE=true` for keywords logic. Note: The default case will update them.

### Corlab perimeter (radios, separate database)
The Corlab project tracks 11 French local radios (`radio-kreiz-breizh`, `radio-laser`, `radio-parole-de-vie`, `radio-tregor-goelo`, `timbrefm`, `transistoch`, `euradio`, `jadefm`, `jetfm`, `fidelite`, `radio-campus-angers`) in its own database (deployed by [`corlab/`](corlab/README.md)). They form a virtual country, code `clb`, name `corlab`, language `french`, defined as `CORLAB` in `quotaclimat/data_processing/mediatree/i8n/country.py` (not part of `ALL_COUNTRIES`: run it with `COUNTRY=clb`). S3 data is partitioned under `country=corlab/`.

* **Program grid**: `quotaclimat/data_processing/mediatree/i8n/corlab/channel_program.py`, built from the spreadsheet "Grille Ondes Durables - Corlab" (grid start `2026-10-01`, programs aired every other week or once a month are listed every week, a program with several slots on the same day carries its start time in its name so that the program ids stay unique). Edit it like any other grid (never delete a line, close it with `program_grid_end`). The channels are declared in `channel_mapping` of `program_metadata.py` (`radio: true`, `public: false`).
* **`CORLAB_PERIMETER`** env variable (`"true"`/`"false"`, default `"false"`): with `true`, `build_program_metadata` loads **only** the Corlab grid (the database holds none of the other countries); with `false` the Corlab programs never reach the other databases. `my_dbt_project/dbt_project.yml` then grants `select` to the prod roles (`rrs-read-dev`, `rrs-read-prod`, `climateguard-reader-user`, `metabase-analytics-prod`, created by `corlab/`) whatever `DBT_ENV` is.
* **Flow**: `corlab/pipeline` (Windmill `f/corlab/pipeline`, Kestra `infrastructure/kestra/flows/main_corlab_pipeline.yaml`, no schedule): Mediatree to S3 (`mediatree-corlab-prod`), keywords, misinformation (`misinformation-corlab-prod`), dbt, against the database deployed by `corlab/`. Secrets: `CORLAB_PG_HOST`, `CORLAB_PG_USER`, `CORLAB_PG_PASSWORD`, `CORLAB_SCW_ACCESS`, `CORLAB_SCW_SECRET` (see `docs/kestra_flows.md`, "corlab-pipeline"). Label Studio ingestion is skipped until `db_config_corlab_perimeter` (`quotaclimat/data_ingestion/labelstudio/configs.py`) lists a project.
* `detect_misinformation/jobs/label_misinformation/app/country.py`: `CORLAB_COUNTRY` (`COUNTRY=clb`, never swept in by `all`/`prod`/`legacy`). Its bucket and Label Studio ids are placeholders to set.

### Extended perimeter (Droit à l'info)
For the "Droit à l'info" scope, we track an extended set of France programs (`tf1`, `france2`, `fr3-idf`, `rtl`, `france5`, `tmc`, `lcp`) on top of the regular France perimeter, defined in `quotaclimat/data_processing/mediatree/i8n/extended_france/`. This uses the country code `ext-fra` (`EXTENDED_FRANCE` in `country.py`), which shares the `french` language and subtitle format with `fra`/`bel` - subtitle matching in `detect_keywords.py` is routed by `country.language == "french"`, not by a per-country code allowlist, so extended perimeter automatically reuses the same French subtitle matching logic.

The `EXTENDED_PERIMETER` env variable (`"true"`/`"false"`, default `"false"`) toggles extended perimeter behaviour across the pipeline:
* `quotaclimat/data_processing/mediatree/program_metadata.py`: also includes the extended perimeter programs in the Program Metadata table.
* `quotaclimat/data_ingestion/labelstudio/ingest_labelstudio.py`: uses `db_config_extended_perimeter` (`quotaclimat/data_ingestion/labelstudio/configs.py`) instead of the regular `db_config`, to only ingest the extended perimeter's Label Studio project into the aggregate tables.
* `my_dbt_project/dbt_project.yml`: the `analytics`/`dashboards` model grants only select to the `rrs-read` user matching `DBT_ENV` (`rrs-read-dev` or `rrs-read-prod`) instead of the regular grant list, since the extended-perimeter database has no `climateguard-reader-user`.

The extended perimeter data lives in its own infrastructure, isolated from the main `rrs`/`barometre` databases (`infrastructure/live/rrs/template/`):
* An `extended-perimeter` Postgres database on the `rrs` RDB instance (`database.tf`), with admin (full) and job (readwrite) privileges only - no migrate or metabase user access, unlike the `rrs` database - plus a dedicated readonly `rrs-read-<env>` user (used for dbt's `select` grants above, and sharing its password with the `rrs-read-<env>` user on the `barometre` database in `infrastructure/live/barometre/template/database.tf`).
* Two dedicated S3 buckets, `mediatree-extended-perimeter-<env>` and `misinformation-extended-perimeter-<env>` (`s3.tf`), with the existing `rrs-ci` IAM application/policy granted object storage read/write access.

#### Kestra flows
Flows live in `infrastructure/kestra/flows/`. `main_rrs_extendedperimeter.yaml` (namespace `rrs`, flow id `extended-perimeter`) is the prod flow and `main_rrsdev_extendedperimeter.yaml` (namespace `rrs-dev`) is its dev twin: same tasks and inputs, only the secrets (`_DEV`), buckets (`-dev`), ports and `DBT_ENV` differ. Tasks, in order:
1. `ingest_data_to_s3`: Mediatree to the `mediatree-extended-perimeter-<env>` bucket (`COUNTRY=ext-fra`).
2. `detect_keywords`: runs `entrypoints/detect_keywords.sh` with `EXTENDED_PERIMETER: true` (which always runs `alembic upgrade head` first, using the admin user since it needs DDL rights) against the `extended-perimeter` database.
3. `detect_misinformation`: reads/writes the `misinformation-extended-perimeter-<env>` bucket (`BUCKET_INPUT`, `BUCKET_OUTPUT`, folder `label-misinformation-input`).
4. `dbt_run_transformations`: dbt over the `extended-perimeter` database.

Optional inputs (also available on `barometre`, `barometre-catchup` and `barometre-i18n`): `days_back` (default 1, passed as `NUMBER_OF_PREVIOUS_DAYS`) and `start_date` (`YYYY-MM-DD`, defaults to now, converted to the epoch `START_DATE`).

The `extended-perimeter` database has exactly the same structure as `barometre` (and its `keywords.country` is `france`), so the same downstream code can read either.

#### Daily orchestration

![Kestra flows](docs/images/kestra_flows.png)

Interactive version (download and open in a browser): [`docs/diagrams/kestra_flows.html`](docs/diagrams/kestra_flows.html).

For what each flow does step by step (code run, data read and written, technologies), with one diagram per flow, see [`docs/kestra_flows.md`](docs/kestra_flows.md).

The diagram covers all prod flows in `infrastructure/kestra/flows/` (dev flows mirror them). It is generated with [Archify](https://github.com/tt-a1i/archify) from `docs/diagrams/kestra_flows.archify.json`; to update it, edit that file (or ask an agent with the Archify skill to regenerate it) and re-export the HTML to `docs/diagrams/kestra_flows.html` and the PNG to `docs/images/kestra_flows.png`.

The `main-pipeline` flow (`main_quotaclimat_mainpipeline.yaml`) runs twice a day, at 01:10 and 12:30 (Europe/Paris), and is the only trigger of this chain. The `with_rrs` input (boolean, default `true`) skips steps 1-5 and 7-10 when set to `false`, so only `barometre` runs. Each step is a `Subflow` task with `wait: true` and `transmitFailed: true`, so a failed step stops the rest of the run:
1. `extended-perimeter`
2. `rrs-climate` with `source=extended`, `run_clustering=false`
3. `rrs-insecurity` with `source=extended`, `run_clustering=false`
4. `rrs-pollution` with `source=extended`, `run_detect_misinformation_rag=false`, `run_clustering=false`
5. `rrs-purchase-power` with `source=extended`, `run_clustering=false`
6. `barometre`
7. `rrs-climate` on the `barometre` source (with clustering)
8. `rrs-insecurity` on the `barometre` source (with clustering)
9. `rrs-pollution` on the `barometre` source (with RAG fact-checking and clustering)
10. `rrs-purchase-power` on the `barometre` source (with clustering)

`barometre`, `rrs-climate`, `rrs-insecurity`, `rrs-pollution` and `rrs-purchase-power` have no schedule or flow trigger of their own anymore; run them manually or through `main-pipeline`. See `rrs/README.md` for how RRS reads the extended source.

The dev environment has the same structure (`main-pipeline` in `quotaclimat-dev`, with the other flows in `rrs-dev`: `main_quotaclimatdev_mainpipeline.yaml`, `main_rrsdev_climate.yaml`, `main_rrsdev_insecurity.yaml`, `main_rrsdev_pollution.yaml`, `main_rrsdev_extendedperimeter.yaml`) plus `main_quotaclimatdev_barometre.yaml` (`quotaclimat-dev`), using the `_DEV` secrets and `-dev` buckets. The dev `main-pipeline` has no schedule: run it manually.

# Mediatre to S3
For a security nets, we have configured at data pipeline from Mediatree API to S3 (Object Storage Scaleway) with partition :
* country/year/month/day/channel
If France, country code is None for legacy purposes.

Env variable used :
* START_DATE (integer) (unixtimestamp such as mediatree service)
* NUMBER_OF_PREVIOUS_DAYS (integer): default 7 days to check if something missing
* CHANNEL: (such as mediatree service)
* BUCKET : Scaleway Access key
* BUCKET_SECRET : Scaleway Secret key
* BUCKET_NAME
* DEFAULT_WINDOW_DURATION: int (default=20), the time window to divide the mediatree's 2 minute chunk (must be 120 secondes / DEFAULT_WINDOW_DURATION == 0)
* COUNTRY : 3 letter country code (default = fra - [Source](https://en.wikipedia.org/wiki/ISO_3166-1_alpha-3)), see country.py to see them all - to get all countries the code is "all". 

# Stop words
To prevent advertising keywords to blow up statistics, we remove stop words based on the number of times a keyword is said in the same context.

The result will be saved inside postgresql table: stop_word.

This table is read by the service "mediatree" to remove stop words from the field "plaintext" to avoid to count them.

Env variables used : 
* START_DATE (integer) (unixtimestamp such as mediatree service)
* NUMBER_OF_PREVIOUS_DAYS (integer): default 7 days
* MIN_REPETITION (integer) : default 15 - Number of minimum repetition of a stop word
* CONTEXT_TOTAL_LENGTH (integer) : default 80 - the length of the advertising context (sentence) saved
* FILTER_DAYS_STOP_WORD (integer): default 30 - number of days to filter the last stop words saved from - to speed up update execution
* AD_STOP_WORDS (boolean): default false - also saves stop word candidates from the ads detected by the advertising pipeline (see below)
* AD_STOP_WORD_MIN_REPETITION (integer): default 2 - number of broadcasts of an ad where the same context must be said
* AD_STOP_WORD_CONTENT_TYPES (list): default `AD,SPONSORSHIP,CHANNEL_PROMO,BUMPER` - content types of the ads read
* AD_STOP_WORD_VALIDATED (boolean): default true - `validated` of the stop words saved from the ads (false: saved for a human review)

A stop word is compared with the text without case, punctuation or spacing (`detect_keywords.remove_stopword`): the transcription format of Mediatree changed in August 2026 (capitals, punctuation, `l 'isolation` instead of `l' isolation`), and the stop words saved before and after must match both formats.

### Stop word candidates from the ad detection
Off by default (`AD_STOP_WORDS=true` to turn it on). The historical method of `public.keywords` must not depend on the ad detection, to stay comparable with the years before: the import and the update (`update_pg_keywords`) never remove these stop words from `keywords` (`get_stop_words(..., exclude_ad_detection=True)`). They only set `is_in_stop_word` of `keywords_occurrences`, for the provisional method (see "Keyword occurrences" below).

With `AD_STOP_WORDS=true`, the job also reads the words of the subtitles (`keywords.srt`) said during the classified ads of the advertising pipeline (`advertising.ad_occurrence` of the content types `AD_STOP_WORD_CONTENT_TYPES`) and saves the context of each keyword said in them (`CONTEXT_TOTAL_LENGTH` characters, cut inside the ad) when it was said in at least `AD_STOP_WORD_MIN_REPETITION` broadcasts (`stop_word/ad_stop_words.py`). They are saved with `validated = true` (an ad detected and classified is not reviewed again), `source = 'ad_detection'` and their `ad_id`: they flag the occurrences of `keywords_occurrences` said in them (`is_in_stop_word`), not the keywords of `public.keywords`. To list them: `SELECT * FROM stop_word WHERE source = 'ad_detection';`, to refuse one, see "Remove a stop word" below. A context already in the table is never overwritten, so a stop word refused by hand stays refused.

## Airtime of the ads
The ads found by the advertising pipeline (weekly detection, then the classification) of the content types `ad_keyword_content_types` (default `AD,SPONSORSHIP,CHANNEL_PROMO,BUMPER`), from the dbt var `ad_keyword_start_date` (default 2026-01-01), give their airtime (`ad_airtime_intervals`, `ad_airtime_program_day`, `emission_jour.pub_heures`, `curated.emission_jour.duree_pub_min`), read by the nominal and provisional methods (below). The historical columns keep the method of the years before, to compare with them; the stop words saved from the ads (above, off by default) do not change them. Rebuilt in full at each run: an ad classified or corrected late changes the figures at the next run. See `my_dbt_project/README.md`.

## Keyword occurrences (provisional and nominal methods)
Two methods without the biases of the historical one (a repetition counted once, the timestamp of the first occurrence given to the others) are computed by dbt from `public.keywords_occurrences`: one row per occurrence of a keyword in the raw transcript of a segment (lowercase, `<unk>` removed), repetitions included, each with the time of its own subtitle word (`timestamp_ms`, estimated in proportion to its position when no word of the srt is aligned: `is_timestamp_estimated`), the `OCCURRENCE_CONTEXT_CHARS` (default 150) characters around it (`context`) and `is_in_stop_word`, true when a validated stop word of any source (the ad detection included) said in the transcript covers it. French segments only. `public.keywords` and its counts are not changed.

* **provisional**: the occurrences outside the stop words, the ad airtime estimated (average of the last 8 classified weeks of the same program and weekday) left out of the denominator. The short term estimate, while the ads are not classified yet.
* **nominal**: every occurrence (no stop word), except those said during a classified ad, the real ad airtime left out. Meaningful only for the days whose ads are classified (`advertising.ad_coverage.classified_until`).

Environment variables of the import (`api_import.py`):
* KEYWORDS_OCCURRENCES (boolean): default false - the import also writes the occurrences of the days it reads from S3. On in production: input `keywords_occurrences` of the Windmill flows `barometre` and `barometre-catchup`, true by default (the Kestra copies, no longer run, keep false). An error there is logged and never stops the write of `keywords`. Occurrences cost about as much as the historical detection: the detection step takes about twice as long.
* OCCURRENCES_ONLY (boolean): default false - the import writes only the occurrences (`keywords` and `time_monitored` are not changed): catch-up of past days from S3 with `START_DATE`, `NUMBER_OF_PREVIOUS_DAYS` and `CHANNEL`, without rewriting `keywords` with today's stop words. The occurrences of the segments read are replaced (no duplicate on a second run).
* UPDATE_OCCURRENCES_STOP_WORDS (boolean): default false - with `UPDATE=true`, recomputes only `is_in_stop_word` of the saved occurrences from their `context` with the current validated stop words (`START_DATE_UPDATE`, `END_DATE`, `CHANNEL`), to run after the stop word job. No row is deleted, `keywords` is not changed.

dbt: `keywords_occurrence_counts` (counts per segment and method, 20 s windows and hrfp as the historical method) and `keywords_occurrence_program_day` (minutes per program day and method, with the ad minutes) give the columns `..._provisional` and `..._nominal` of `core_query_environmental_shares` and `avg_provisional`, `avg_nominal` of `homepage_environment_by_media_by_month`, from the dbt var `occurrences_start_date` (default 2026-01-01). See `my_dbt_project/README.md`. Not to be read before the catch-up of the occurrences of 2026 is done.
 
## Remove a stop word
To remove a false positive, we set to false the `validated` attribute :
```
docker exec -ti quotaclimat-postgres_db-1 bash # or docker compose exec postgres_db bash
psql -h localhost --port 5432 -d barometre -U user
--> enter password : password
UPDATE stop_word set validated=false WHERE id = 'MY_ID';
```

## Production monitoring
* Use scaleway
* Use [Ray dashboard] on port 8265

## Bump version
[poetry bump](https://python-poetry.org/docs/cli/#version)
```
poetry version minor
```

## Misinformation detection - `detect_misinformation/`
Code migrated from the `climateguard` repository:
- `detect_misinformation/jobs/`: the `label_misinformation` job (LLM misinformation labelling → Label Studio) and the `get_audio_video` job (Germany audio/video collector). See [detect_misinformation/jobs/README.md](detect_misinformation/jobs/README.md).
- `detect_misinformation/experiments/`: fine-tuning and research experiments, not deployed. See [detect_misinformation/experiments/README.md](detect_misinformation/experiments/README.md).
- `detect_misinformation/labelstudio/`: Label Studio labelling interfaces (XML) of the misinformation review projects. See [detect_misinformation/labelstudio/README.md](detect_misinformation/labelstudio/README.md).

Their dependencies are optional Poetry groups of the root `pyproject.toml`, so they are not installed by a plain `poetry install`:

| Group | Used by |
|---|---|
| `misinformation` | `label_misinformation` image |
| `germany-audio-video-collector` | `get_audio_video` image |
| `misinformation-dev` | experiments (`poetry install --with misinformation-dev`) |
| `misinformation-dev-cuda` | experiments on GPU (unsloth, bitsandbytes) |

The `label_misinformation` job keeps its own version (bump2version) and is built and pushed by `.github/workflows/label-misinformation.yml` (`dev` tag on pull requests, `<version>` and `latest` on main). `deploy-main.yml` ignores `detect_misinformation/**`.

## Materialized view - dbt
We can define some slow queries to make them efficient with materialized views using [DBT](https://www.getdbt.com/), used via docker :
```
docker compose up testconsole -d
docker compose exec testconsole bash
> dbt debug  # check if this works
# caution: this seed will reinit the keywords and program_metadata tables (fixture seeds, enabled by DBT_ENABLE_FIXTURE_SEEDS=true in testconsole only)
> dbt seed --select program_metadata --select keywords --full-refresh  # will empty your local db - order is important
> dbt run --models homepage_environment_by_media_by_month # change by your file name
> poetry run pytest --log-level DEBUG -vv my_dbt_project/pytest_tests # unit test 
```

**Protips**: [Explore these data with postgres data using Metabase locally](https://github.com/dataforgoodfr/quotaclimat?tab=readme-ov-file#explore-postgres-data-using-metabase---a-bi-tool)

### DBT production
To update monthly our materialized view in production we have to use this command ([automatically done inside our docker-entrypoint](https://github.com/dataforgoodfr/quotaclimat/blob/main/docker-entrypoint.sh#L17)) that is run on every deployement of api-import (daily) :
```
poetry run dbt run --full-refresh
```

### SRT to Mediatree Format
Some Speech to Text data come from other sources than Mediatree, so we have to transform those source into the mediatree format to process them.

#### Run germany
Only for german data using parquet
```
docker compose up srt
```
or
```bash
docker compose up testconsole -d
docker compose exec testconsole bash
/app/ cd i8n/
/app/i8n# poetry run python3 srt-to-mediatree-format-parquet.py
```
#### Run belgium
Only for belgian data using .csv

The partner sends either weekly `.csv` files or, since October 2026, `.srt` files (one folder per channel, one file per day). The SRT files are first converted to the partner `.csv` layout, then processed like any other `.csv`.

**Step 1 (only for `.srt` deliveries)**: put the delivery in `i8n/csa-belge/` (e.g. `i8n/csa-belge/tv Bel fr octobre 2026/<CHANNEL>/<YYYYMMDDHHMMSS>.srt`) and run from `i8n/`:
```bash
poetry run python3 srt-channel-to-csv.py "csa-belge/tv Bel fr octobre 2026"
# only some channels:
poetry run python3 srt-channel-to-csv.py "csa-belge/tv Bel fr octobre 2026" --channels ACTV BX1
```
- Every channel folder containing `.srt` files is converted. The file name is the start of the recording, the cue timestamps are offsets from it.
- Rows are split by month half and written to `csa-belge/<year>/<month>/<1-14|15+>/<first day>_<last day>_<FileName>.csv` (existing files are overwritten), with no header and `;` as separator: `channel;program;DD/MM/YYYY HH:MM:SS;text`.
- The srt folder name is mapped to the partner file name by `FILE_NAMES` in the script (e.g. `CANALC` → `Boukè`, `RTC` → `Qu4tre`, `RTL` → `RTLTVi`). A new channel keeps its folder name: add it to `FILE_NAMES` if the partner uses another name.
- The first column is the folder name in upper case (`CanalZoom` → `CANALZOOM`).
- Only the cues inside the program grid of the channel are kept (`PROGRAM_GRID` in the script: program, weekdays, start and end time per channel, from the partner grid); the program column is filled with the program name. Where two programs overlap (e.g. `QR Débat` and `#Investigations`), the one that started last wins. A channel absent from `PROGRAM_GRID` is skipped: add it there when the partner grid changes.

**Step 2**:

Warning: this job is not automated as the process depending on getting the data is manual (emails), so we have to modify [the script here](https://github.com/dataforgoodfr/quotaclimat/blob/01e5ede5152d4113c68bcf994f13c7b2baa30dd6/i8n/srt-to-mediatree-format.py#L259-L262).
```
docker compose up testconsole -d
docker compose exec testconsole bash
/app/ cd i8n/
/app/i8n# poetry run python3 srt-to-mediatree-format.py
```

### Fix linting
Before committing, make sure that the line of codes you wrote are conform to PEP8 standard by running:
```bash
poetry run black .
poetry run isort .
poetry run flake8 .
```
There is a debt regarding the cleanest of the code right now. Let's just not make it worth for now.

# Labelstudio
For the Climate Safeguards project we ingest the data present in the Labelstudio databases into the Barometre database. This way we can analyse the annotations of the factcheckers and extract key insights. There are two main tables that we need to ingest:
* `task`
* `task_completion`
The `task` table contains an item (a 2 minute segment) with some metadata and an ID, and the `task_completion` table contains the annotations for that task. As the Labelstudio databases are separate from each other, we create a `labelstudio_task_aggregate` table and `labelstudio_task_completion_aggregate` table to perform a union of all the tasks and annotations. We also create `task_aggregate_id` and `task_completion_aggregate_id` to uniquely identify each task and annotation based on a hash of the table's id, project_id column and country column.
## SQLAlchemy models
The models for the two tables can be found in `quotaclimat/data_ingestion/labelstudio/models.py`, any update to these models can be tracked with `alembic`, as the migration tool has been setup to track `TargetBase` as well as the already existing tables.
## Source configuration
The sources for the Labelstudio ingestion can be found in `quotaclimat/data_ingestion/labelstudio/configs.py`. The `db_config` variable consists of a list of record (python dictionaries) with the source database name and a mapping of the project ids to countries:
```python
db_config = [
    {
        "database": "<labelstudio_db>",
        "countries": {
            1: "<country_1>",
            2: "<country_2>",
            3: "<country_3>",
        },
    },
]
```
When a new source is added (if a new Labelstudio instance is deployed) it suffices to add the source to the record list. (This assumes that all sources are on the same DB instace, as is the case at the time of writing).
## Local execution
In order to execute the ingestion script locally you will need either have a working labelstudio locally, or to connect to the remote labelstudio with a read-only user.
Set your credentials in the `docker-compose.yml` file:
```
LABELSTUDIO_INGESTION_POSTGRES_USER: <user>
LABELSTUDIO_INGESTION_POSTGRES_PASSWORD: <password>
```
and run the script via the test console:
```bash
docker compose up testconsole -d 
docker compose exec testconsole bash
poetry run python -m quotaclimat.data_ingestion.labelstudio.ingest_labelstudio
```

# Analytics
In order to improve the performance of the dashboards hosted on Metabase, intermediate tables are calculated using `dbt` in the `analytics` schema. These can be found in `my_dbt_project/models/analytics`. The idea is to add a second layer to our database where we will store the more elaborated data used for our visualization. The data is organised in three tiers: **raw** (ingested tables, `public` and the `ad*` tables of `advertising`), **syndicated** (built by dbt: `analytics`, plus the dbt models of `public` and `advertising`) and **curated** (the `curated` schema, clean tables for the teams). A schema of this evolution is seen below, see [docs/data_tiers.md](docs/data_tiers.md) for the details:
![Data tiers diagram](docs/images/data_tiers.png "Data Tiers")
These dbt models need to be run using the `--target analytics` command. You can test these locally using the test console:
```bash
docker compose up testconsole -d 
docker compose exec testconsole bash
# Seed the labelstudio tables
poetry run dbt seed --select program_metadata --select labelstudio_task_aggregate --select labelstudio_task_completion_aggregate
# run the dbt model on the analytics target
poetry run dbt run --target analytics --select task_global_completion
```
## Thanks
* [Paul Leclercq] (https://www.epauler.fr/)
* [Eleven-Strategy](https://www.welcometothejungle.com/fr/companies/eleven-strategy)
* [Kevin Tessier](https://kevintessier.fr)
