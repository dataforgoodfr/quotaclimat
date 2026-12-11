#!/bin/bash

set -e

# Windmill flow f/thematic_extracts/thematic_articles: light thematic table of the press articles (print_media_db).
# The environment of the flow (THEMATIC, COUNTRY, MODE, DRY_RUN, POSTGRES_*...) is inherited by the commands below.

# print_media_db has its own migrations (alembic_factiva.ini), not the ones of the barometre
echo "Running the print media migrations with alembic"
poetry run alembic -c alembic_factiva.ini upgrade head

echo "============================================"
echo "Starting thematic_articles (THEMATIC=${THEMATIC}, COUNTRY=${COUNTRY}, MODE=${MODE:-new}, DRY_RUN=${DRY_RUN:-false})"
echo "============================================"

python -m quotaclimat.data_processing.thematic_extracts.thematic_articles
