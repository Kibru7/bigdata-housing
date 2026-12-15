"""STAGE 4 - STORE: validate and publish the processed tables used by BOTH the
dashboard (Week 3) and the ML models (Weeks 4-5).

Output (Parquet, for Spark):   data/processed/{housing, neighborhood_summary, monthly_summary, neighborhood_geo}
Output (CSV, for BI tools):    data/processed/csv/*.csv  (Power BI / Tableau / Dash / Superset)
"""
from pyspark.sql import functions as F
from config import *
from utils import get_spark, log, stage_header, null_report

spark = get_spark("04-store")
stage_header("STAGE 4: STORE")

df = spark.read.parquet(str(CLEANED / "housing_enriched"))
geo = spark.read.parquet(str(CLEANED / "geo"))
zr = spark.read.parquet(str(CLEANED / "zhvi_region_monthly"))

# ---- validation checks (fail loudly instead of storing bad data) ----
n = df.count()
assert n > 0, "empty table"
assert df.select("id").distinct().count() == n, "duplicate property ids"
assert df.filter(F.col("sale_price").isNull() | (F.col("sale_price") <= 0)).count() == 0, "bad sale_price"
log(f"[validate] rows={n:,}, unique ids OK, sale_price OK")

# ---- main table ----
df.write.mode("overwrite").parquet(str(PROCESSED / "housing"))

# ---- BI summary tables ----
nb = (df.groupBy("neighborhood").agg(
        F.count("*").alias("n_sales"),
        F.expr("percentile_approx(sale_price, 0.5)").alias("median_price"),
        F.round(F.avg("sale_price"), 0).alias("mean_price"),
        F.round(F.avg("price_per_sqft"), 2).alias("avg_price_per_sqft"),
        F.round(F.avg("overall_qual"), 2).alias("avg_quality"),
        F.round(F.avg("house_age"), 1).alias("avg_house_age"),
        F.first("crime_rate").alias("crime_rate"),
        F.first("school_rating").alias("school_rating"))
      .join(geo, "neighborhood", "left"))
nb.write.mode("overwrite").parquet(str(PROCESSED / "neighborhood_summary"))
geo.write.mode("overwrite").parquet(str(PROCESSED / "neighborhood_geo"))

monthly = (df.groupBy("year_month").agg(
              F.count("*").alias("n_sales"),
              F.expr("percentile_approx(sale_price, 0.5)").alias("median_price"),
              F.round(F.avg("price_per_sqft"), 2).alias("avg_price_per_sqft"))
           .join(zr, "year_month", "left").orderBy("year_month"))
monthly.write.mode("overwrite").parquet(str(PROCESSED / "monthly_summary"))

# ---- CSV exports (small tables -> pandas -> one clean CSV each) ----
csv_dir = PROCESSED / "csv"
csv_dir.mkdir(exist_ok=True)
tables = {"housing": df.drop("words"), "neighborhood_summary": nb.drop("geometry_json"),
          "monthly_summary": monthly}
for name, t in tables.items():
    t.toPandas().to_csv(csv_dir / f"{name}.csv", index=False)

null_report(spark.read.parquet(str(PROCESSED / "housing")), "processed/housing")
log(f"[store] neighborhoods={nb.count()}, months={monthly.count()}, CSVs written to data/processed/csv/")
log("PIPELINE COMPLETE.")
spark.stop()
