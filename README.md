# Real Estate & Housing Price Valuation – Group D
Big Data Analytics & Business Intelligence (G5SE B 2019 E.C) · Week 2: Data Engineering Pipeline

## Pipeline
```mermaid
flowchart LR
  A[Kaggle CSV] & B[Zillow ZHVI CSV] & C[Profile JSON] & D[Listings JSONL] & E[GeoJSON] --> I[01 Ingest<br/>raw Parquet]
  I --> CL[02 Clean<br/>names, types, NA rules,<br/>JSON + text parsing, Zillow stack]
  CL --> J[03 Join + Enrich<br/>left joins, match-rate log,<br/>engineered columns]
  J --> S[04 Store<br/>validate + Parquet + CSV]
  S --> BI[Dashboard - Week 3]
  S --> ML[Spark MLlib - Weeks 4-5]
```
Tiers: `data/raw` → `data/cleaned` → `data/processed`. Platform: **PySpark (local mode)** + Parquet.

## Setup (Ubuntu)
```bash
sudo apt install -y python3-venv openjdk-17-jdk      # Java 11 or 17 both work with PySpark 3.5
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```
## Get the data
Put these in `data/raw/`:
1. `train.csv` – Kaggle "House Prices: Advanced Regression Techniques"
2. `zhvi.csv` – zillow.com/research/data → Home Values → ZHVI, All Homes (SFR, Condo/Co-op), smoothed & seasonally adjusted, geography **Metro** → rename to `zhvi.csv`

## Run
```bash
bash run_pipeline.sh
```
It creates the synthetic files if missing, then runs the four stages. Each stage prints a quality report and appends it to `docs/quality_log.txt`. Then open `notebooks/week2_pipeline_demo.ipynb`.

## Synthetic data notice
`neighborhood_profile.json`, `listings.jsonl` and `neighborhoods.geojson` are **synthetic** (flagged `is_synthetic`, seed 42). Crime and school values are generated independently of price, so results about their effect on price are a pipeline demonstration, not real findings. To use real data, replace the files in `data/raw/` with the same schema.

## Repo layout
```
src/        config.py  utils.py  01_ingest.py  02_clean.py  03_join_enrich.py  04_store.py
scripts/    generate_synthetic.py
notebooks/  week2_pipeline_demo.ipynb
docs/       data_dictionary.md  quality_log.txt (generated)
```
## Scalability
The same code runs on a cluster: change `master("local[*]")` in `src/utils.py` and the paths in `src/config.py` (HDFS/S3). The Zillow `stack()` reshape already processes every region in the file.
