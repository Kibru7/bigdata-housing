"""Central configuration: every path and setting lives here (no path is typed twice)."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
RAW, CLEANED, PROCESSED = DATA / "raw", DATA / "cleaned", DATA / "processed"
RAW_PARQUET = RAW / "parquet"          # raw files re-saved unchanged as Parquet
DOCS = ROOT / "docs"
QUALITY_LOG = DOCS / "quality_log.txt"

# ---- raw input files (put these in data/raw/) ----
KAGGLE_CSV = RAW / "train.csv"                       # Kaggle House Prices (Ames)
ZILLOW_CSV = RAW / "zhvi.csv"                        # Zillow ZHVI (wide, one column per month)
PROFILE_JSON = RAW / "neighborhood_profile.json"     # crime + school per neighborhood
LISTINGS_JSONL = RAW / "listings.jsonl"              # one description per property
GEOJSON = RAW / "neighborhoods.geojson"              # neighborhood polygons

# ---- settings ----
SEED = 42
ZILLOW_REGION = "United States"   # must cover the 2006-2010 sale months
OUTLIER_SQFT = 4000            # houses above this living area are flagged (not deleted)
MIN_ZILLOW_COVERAGE = 0.95   # stop the pipeline if the series covers fewer sale months
