#!/usr/bin/env bash
# Run the whole Week-2 pipeline.  Usage:  source .venv/bin/activate && bash run_pipeline.sh
set -e
cd "$(dirname "$0")"
rm -f docs/quality_log.txt
[ -f data/raw/neighborhood_profile.json ] || python scripts/generate_synthetic.py
python src/01_ingest.py
python src/02_clean.py
python src/03_join_enrich.py
python src/04_store.py
