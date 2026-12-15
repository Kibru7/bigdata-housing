"""STAGE 1 - INGEST: load every raw source into Spark and save it unchanged as Parquet.

CSVs are read with every column as string (inferSchema off) so nothing is altered
before cleaning.  Output: data/raw/parquet/<source>/
"""
from config import *
from utils import get_spark, log, stage_header, need_file, null_report

spark = get_spark("01-ingest")
stage_header("STAGE 1: INGEST")

need_file(KAGGLE_CSV, "Download train.csv from Kaggle 'House Prices - Advanced Regression Techniques'.")
need_file(ZILLOW_CSV, "Download ZHVI (All Homes, smoothed, seasonally adjusted, Metro) from zillow.com/research/data and save as zhvi.csv.")
for p in (PROFILE_JSON, LISTINGS_JSONL, GEOJSON):
    need_file(p, "Run: python scripts/generate_synthetic.py")

sources = {
    "kaggle":   spark.read.option("header", True).option("inferSchema", False).csv(str(KAGGLE_CSV)),
    "zillow":   spark.read.option("header", True).option("inferSchema", False).csv(str(ZILLOW_CSV)),
    "profile":  spark.read.option("multiLine", True).json(str(PROFILE_JSON)),   # JSON array
    "listings": spark.read.json(str(LISTINGS_JSONL)),                           # JSON lines
    "geojson":  spark.read.option("multiLine", True).json(str(GEOJSON)),        # one object
}

for name, df in sources.items():
    n = null_report(df, f"raw/{name}")
    df.write.mode("overwrite").parquet(str(RAW_PARQUET / name))

log("Ingest done: 5 sources (2 CSV, 1 JSON, 1 JSON-lines, 1 GeoJSON) saved as Parquet.")
spark.stop()
