#!/bin/bash

set -e

# Windmill flow f/thematic_extracts/thematic_keywords: light thematic table of the audiovisual chunks (barometre).
# The environment of the flow (THEMATIC, COUNTRY, MODE, DRY_RUN, POSTGRES_*, S3_*...) is inherited by the commands
# below.

echo "Running migrations with alembic"
poetry run alembic upgrade head

echo "============================================"
echo "Starting thematic_keywords (THEMATIC=${THEMATIC}, COUNTRY=${COUNTRY}, MODE=${MODE:-new}, DRY_RUN=${DRY_RUN:-false})"
echo "============================================"

python -m quotaclimat.data_processing.thematic_extracts.thematic_keywords
