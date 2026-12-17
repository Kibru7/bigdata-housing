"""STAGE 3 - JOIN + ENRICH: combine all sources and add engineered columns.

Left joins everywhere, so no property is silently dropped; the match rate of each
join is logged instead.  Output: data/cleaned/housing_enriched/
"""
from pyspark.sql import functions as F
from config import *
from utils import get_spark, log, stage_header, null_report, check_series_coverage

spark = get_spark("03-join-enrich")
stage_header("STAGE 3: JOIN + ENRICH")

h = spark.read.parquet(str(CLEANED / "housing"))
p = spark.read.parquet(str(CLEANED / "profile"))
l = spark.read.parquet(str(CLEANED / "listings"))
z = spark.read.parquet(str(CLEANED / "zillow_long"))
total = h.count()

# ---- Zillow: keep the chosen region, one value per year-month ----
zr = z.filter(F.col("region_name") == ZILLOW_REGION)
if zr.count() == 0:
    ia = [r[0] for r in z.filter(F.col("state_name") == "IA").select("region_name").distinct().limit(15).collect()]
    raise SystemExit(f"Region '{ZILLOW_REGION}' not found in ZHVI. Iowa regions available: {ia}\n"
                     f"Set ZILLOW_REGION in src/config.py to one of them.")
zr = zr.groupBy("year_month").agg(F.avg("zhvi").alias("zhvi_at_sale"))
check_series_coverage(h, zr, ZILLOW_REGION, MIN_ZILLOW_COVERAGE)
zr = zr.withColumn("zhvi_region", F.lit(ZILLOW_REGION))
zr.write.mode("overwrite").parquet(str(CLEANED / "zhvi_region_monthly"))

df = h.join(zr, "year_month", "left")
m = df.filter(F.col("zhvi_at_sale").isNotNull()).count()
log(f"[join] Zillow on year_month: matched {m:,}/{total:,} ({100*m/total:.1f}%)")

# ---- neighborhood profile ----
df = df.join(p, "neighborhood", "left")
m = df.filter(F.col("crime_rate").isNotNull()).count()
log(f"[join] Neighborhood profile: matched {m:,}/{total:,} ({100*m/total:.1f}%)")
unmatched = [r[0] for r in df.filter(F.col("crime_rate").isNull()).select("neighborhood").distinct().collect()]
if unmatched:
    log(f"   unmatched neighborhoods: {unmatched}")

# ---- listing text features ----
df = df.join(l.drop("description"), "id", "left")
m = df.filter(F.col("word_count").isNotNull()).count()
log(f"[join] Listing text on id: matched {m:,}/{total:,} ({100*m/total:.1f}%)")

# ---- engineered columns ----
bath = (F.coalesce("full_bath", F.lit(0)) + 0.5 * F.coalesce("half_bath", F.lit(0)) +
        F.coalesce("bsmt_full_bath", F.lit(0)) + 0.5 * F.coalesce("bsmt_half_bath", F.lit(0)))
df = (df
      .withColumn("log_price", F.log("sale_price"))
      .withColumn("price_per_sqft", F.col("sale_price") / F.col("gr_liv_area"))
      .withColumn("house_age", F.greatest(F.col("yr_sold") - F.col("year_built"), F.lit(0)))
      .withColumn("years_since_remodel", F.greatest(F.col("yr_sold") - F.col("year_remod_add"), F.lit(0)))
      .withColumn("total_sqft", F.coalesce("total_bsmt_sf", F.lit(0)) + F.col("first_flr_sf") + F.col("second_flr_sf"))
      .withColumn("total_baths", bath)
      .withColumn("has_garage", (F.col("garage_type") != "None").cast("int"))
      .withColumn("has_pool", (F.col("pool_qc") != "None").cast("int")))

null_report(df, "cleaned/housing_enriched")
df.write.mode("overwrite").parquet(str(CLEANED / "housing_enriched"))
log("Join + enrich done.")
spark.stop()
