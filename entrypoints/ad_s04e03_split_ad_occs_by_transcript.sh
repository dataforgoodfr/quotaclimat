#!/bin/bash

set -e

# Run migrations before starting the application (advertising.occurrence_transcript comes from one)
echo "Running migrations with alembic if exists"
poetry run alembic upgrade head

echo "============================================"
echo "Starting the split of the ad occurrences by transcript (STEPS=${STEPS:-extract,analyse}, SPLIT_APPLY=${SPLIT_APPLY:-false})"
echo "============================================"

python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.run

echo "============================================"
echo "The split of the ad occurrences by transcript is complete"
echo "============================================"
