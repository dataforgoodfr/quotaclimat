#!/bin/bash

set -e

# Run migrations before starting the application
echo "Running migrations with alembic if exists"
poetry run alembic upgrade head

# One Scaleway job (ad-s04e03-e04) for both splits, which share their variables (buckets, database):
# SPLIT_STEP=e03 (default) for the split of the mixed ads, e04 for the split of the ads by period
case "${SPLIT_STEP:-e03}" in
  e03)
    name="split of the mixed ads"
    module=quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.run
    ;;
  e04)
    name="split of the ads by period"
    module=quotaclimat.data_ingestion.advertising.s04_consolidation.e04_split_by_period.run
    ;;
  *)
    echo "Unknown SPLIT_STEP '${SPLIT_STEP}': e03 or e04"
    exit 1
    ;;
esac

echo "============================================"
echo "Starting the ${name} (SPLIT_STEP=${SPLIT_STEP:-e03}, SPLIT_APPLY=${SPLIT_APPLY:-false})"
echo "============================================"

python -m "$module"

echo "============================================"
echo "The ${name} is complete"
echo "============================================"
