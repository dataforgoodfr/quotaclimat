#!/bin/bash

set -e

# Run migrations before starting the application
echo "Running migrations with alembic if exists"
poetry run alembic upgrade head

echo "============================================"
echo "Starting the split of the ads by period (SPLIT_APPLY=${SPLIT_APPLY:-false})"
echo "============================================"

python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e04_split_by_period.run

echo "============================================"
echo "Split of the ads by period complete"
echo "============================================"
