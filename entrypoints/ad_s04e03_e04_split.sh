#!/bin/bash

set -e

# Run migrations before starting the application
echo "Running migrations with alembic if exists"
poetry run alembic upgrade head

# Scaleway job ad-s04e03-e04 (name kept until it is renamed in Scaleway): split of the ads by period (e04).
# The split of the mixed ads (e03) is now done from the transcripts, by the Windmill flow
# f/advertising/s04_e03_split_ad_occs_by_transcript (entrypoints/ad_s04e03_split_ad_occs_by_transcript.sh).
if [ "${SPLIT_STEP:-e04}" != "e04" ]; then
  echo "SPLIT_STEP=${SPLIT_STEP}: only e04 is run here; the mixed ads are split by entrypoints/ad_s04e03_split_ad_occs_by_transcript.sh"
  exit 1
fi

echo "============================================"
echo "Starting the split of the ads by period (SPLIT_APPLY=${SPLIT_APPLY:-false})"
echo "============================================"

python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e04_split_by_period.run

echo "============================================"
echo "The split of the ads by period is complete"
echo "============================================"
