#!/bin/bash

set -e

# Run migrations before starting the application
echo "Running migrations with alembic if exists"
poetry run alembic upgrade head

# Scaleway job ad-s04e04-split-by-period: split of the ads by period (e04). The mixed ads (e03) are split from the
# transcripts, by the Windmill flow f/advertising/s04_e03_split_ad_occs_by_transcript.

echo "============================================"
echo "Starting the split of the ads by period (SPLIT_APPLY=${SPLIT_APPLY:-false})"
echo "============================================"

python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e04_split_by_period.run

echo "============================================"
echo "The split of the ads by period is complete"
echo "============================================"
