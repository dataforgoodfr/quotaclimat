#!/bin/bash

set -e

# Run migrations before starting the application
echo "Running migrations with alembic if exists"
poetry run alembic upgrade head

echo "============================================"
echo "Starting the split of the mixed ads (SPLIT_APPLY=${SPLIT_APPLY:-false})"
echo "============================================"

python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.run

echo "============================================"
echo "Split of the mixed ads complete"
echo "============================================"
