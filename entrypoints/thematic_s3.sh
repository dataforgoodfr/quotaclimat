#!/bin/bash

set -e

# Run migrations before starting the application
echo "Running migrations with alembic if exists"
poetry run alembic upgrade head

# Windmill flow f/thematic_extracts/thematic_s3: thematic extract of the S3 transcripts, ads removed
# (THEMATIC, COUNTRY, MODE, DRY_RUN set by the flow).

echo "============================================"
echo "Starting thematic_s3 (THEMATIC=${THEMATIC}, COUNTRY=${COUNTRY}, MODE=${MODE:-new}, DRY_RUN=${DRY_RUN:-false})"
echo "============================================"

python -m quotaclimat.data_processing.thematic_extracts.thematic_s3

echo "============================================"
echo "thematic_s3 is complete"
echo "============================================"
