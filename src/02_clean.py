"""STAGE 2 - CLEAN: standardize names/types, handle missing values, parse JSON + text.

Design rule: NO median/mode imputation here.  Real missing values stay null (with a
flag column); imputation is done inside the Week-4 ML pipeline AFTER the train/test
split, so the test set never influences the training data (no leakage).
Output: data/cleaned/<table>/
"""
import re
from pyspark.sql import functions as F
from pyspark.ml.feature import Tokenizer, StopWordsRemover
from config import *
from utils import get_spark, log, stage_header, null_report

spark = get_spark("02-clean")
stage_header("STAGE 2: CLEAN")

# ---------------- helpers ----------------
RENAME = {"1stFlrSF": "first_flr_sf", "2ndFlrSF": "second_flr_sf", "3SsnPorch": "three_ssn_porch"}

def snake(s):
    s = s.strip()
    if s in RENAME:
        return RENAME[s]
    s = re.sub(r"(?<=[A-Z])(?=[A-Z][a-z])", "_", s)
    s = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", s)
    return re.sub(r"\W+", "_", s).lower()

CATEGORICAL = """MSSubClass MSZoning Street Alley LotShape LandContour Utilities LotConfig LandSlope
Neighborhood Condition1 Condition2 BldgType HouseStyle RoofStyle RoofMatl Exterior1st Exterior2nd
MasVnrType ExterQual ExterCond Foundation BsmtQual BsmtCond BsmtExposure BsmtFinType1 BsmtFinType2
Heating HeatingQC CentralAir Electrical KitchenQual Functional FireplaceQu GarageType GarageFinish
GarageQual GarageCond PavedDrive PoolQC Fence MiscFeature SaleType SaleCondition""".split()
# for these, the code "NA" truly means "the house has none" -> keep as the category "None"
NA_MEANS_NONE = """Alley BsmtQual BsmtCond BsmtExposure BsmtFinType1 BsmtFinType2 FireplaceQu GarageType
GarageFinish GarageQual GarageCond PoolQC Fence MiscFeature""".split()
INT_COLS = """Id YearBuilt YearRemodAdd GarageYrBlt MoSold YrSold SalePrice OverallQual OverallCond
BedroomAbvGr KitchenAbvGr TotRmsAbvGrd Fireplaces FullBath HalfBath BsmtFullBath BsmtHalfBath
GarageCars LotArea GrLivArea""".split()

CAT = {snake(c) for c in CATEGORICAL}
NONE_OK = {snake(c) for c in NA_MEANS_NONE}
INTS = {snake(c) for c in INT_COLS}

# ---------------- 1. Kaggle property table ----------------
k = spark.read.parquet(str(RAW_PARQUET / "kaggle"))
k = k.toDF(*[snake(c) for c in k.columns])
n_raw = k.count()

cols = []
for c in k.columns:
    col = F.col(c)
    if c in CAT:
        v = F.trim(col)
        if c in NONE_OK:
            v = F.when((v == "NA") | v.isNull(), F.lit("None")).otherwise(v)
        else:
            v = F.when(v == "NA", F.lit(None)).otherwise(v)   # genuine missing -> null
        cols.append(v.alias(c))
    elif c in INTS:
        cols.append(col.cast("int").alias(c))
    else:
        cols.append(col.cast("double").alias(c))              # "NA" -> null
k = k.select(*cols)

k = k.dropDuplicates(["id"]).filter(F.col("sale_price").isNotNull())
k = (k
     .withColumn("neighborhood", F.trim(F.col("neighborhood")))
     .withColumn("lot_frontage_missing", F.col("lot_frontage").isNull().cast("int"))
     .withColumn("mas_vnr_area_missing", F.col("mas_vnr_area").isNull().cast("int"))
     .withColumn("garage_yr_blt_missing", F.col("garage_yr_blt").isNull().cast("int"))
     .withColumn("is_outlier", (F.col("gr_liv_area") > OUTLIER_SQFT).cast("int"))
     .withColumn("year_month", F.concat_ws("-", F.col("yr_sold").cast("string"),
                                           F.lpad(F.col("mo_sold").cast("string"), 2, "0"))))
log(f"[kaggle] raw rows={n_raw:,} -> after de-dup/valid price={k.count():,}; "
    f"outliers flagged (> {OUTLIER_SQFT} sqft)={k.filter('is_outlier=1').count()}")
null_report(k, "cleaned/housing")
k.write.mode("overwrite").parquet(str(CLEANED / "housing"))

# ---------------- 2. Zillow: wide -> long (stack) ----------------
z = spark.read.parquet(str(RAW_PARQUET / "zillow"))
date_cols = [c for c in z.columns if re.fullmatch(r"\d{4}-\d{2}-\d{2}", c)]
id_cols = [c for c in z.columns if c not in date_cols]
pairs = ", ".join(f"'{c}', `{c}`" for c in date_cols)
z_long = (z.select(*[F.col(f"`{c}`") for c in id_cols],
                   F.expr(f"stack({len(date_cols)}, {pairs}) as (date_str, zhvi)"))
          .withColumn("zhvi", F.col("zhvi").cast("double"))
          .filter(F.col("zhvi").isNotNull())
          .withColumn("year_month", F.substring("date_str", 1, 7))
          .withColumnRenamed("RegionName", "region_name")
          .withColumnRenamed("StateName", "state_name")
          .withColumnRenamed("RegionID", "region_id")
          .select("region_id", "region_name", "state_name", "date_str", "year_month", "zhvi"))
log(f"[zillow] wide: {z.count():,} regions x {len(date_cols)} months -> long: {z_long.count():,} rows")
z_long.write.mode("overwrite").parquet(str(CLEANED / "zillow_long"))

# ---------------- 3. Neighborhood profile (nested JSON -> flat) ----------------
p = spark.read.parquet(str(RAW_PARQUET / "profile"))
p = p.select(F.trim("neighborhood").alias("neighborhood"),
             F.col("crime.rate_per_1000").cast("double").alias("crime_rate"),
             F.col("crime.violent_share").cast("double").alias("violent_share"),
             F.col("schools.avg_rating").cast("double").alias("school_rating"),
             F.col("schools.num_schools").cast("int").alias("num_schools"),
             F.col("is_synthetic").alias("profile_is_synthetic"))
null_report(p, "cleaned/profile")
p.write.mode("overwrite").parquet(str(CLEANED / "profile"))

# ---------------- 4. Listing text (NLP) ----------------
l = spark.read.parquet(str(RAW_PARQUET / "listings"))
l = l.withColumn("text_clean", F.regexp_replace(F.lower("description"), r"[^a-z0-9\s]", " "))
l = Tokenizer(inputCol="text_clean", outputCol="tokens").transform(l)
l = StopWordsRemover(inputCol="tokens", outputCol="words").transform(l)
l = (l.select(F.col("id").cast("int").alias("id"), "description", "words",
              F.size("words").alias("word_count"),
              F.col("text_clean").rlike(r"renovat|remodel").cast("int").alias("txt_renovated"),
              F.col("text_clean").rlike(r"garage").cast("int").alias("txt_garage"),
              F.col("text_clean").rlike(r"\bview\b").cast("int").alias("txt_view"),
              F.col("text_clean").rlike(r"fireplace").cast("int").alias("txt_fireplace"),
              F.col("text_clean").rlike(r"\bpool\b").cast("int").alias("txt_pool"))
       .dropDuplicates(["id"]))
null_report(l, "cleaned/listings")
l.write.mode("overwrite").parquet(str(CLEANED / "listings"))

# ---------------- 5. GeoJSON -> one row per neighborhood ----------------
g = spark.read.parquet(str(RAW_PARQUET / "geojson"))
g = (g.select(F.explode("features").alias("f"))
       .select(F.trim("f.properties.neighborhood").alias("neighborhood"),
               F.to_json("f.geometry").alias("geometry_json")))
null_report(g, "cleaned/geo")
g.write.mode("overwrite").parquet(str(CLEANED / "geo"))

log("Clean done: 5 cleaned tables in data/cleaned/")
spark.stop()
