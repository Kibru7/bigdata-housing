"""Shared helpers: Spark session and the data-quality log."""
import sys
from datetime import datetime
from pyspark.sql import SparkSession, functions as F
from config import QUALITY_LOG, DOCS


def get_spark(app="housing-etl"):
    spark = (SparkSession.builder.master("local[*]").appName(app)
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.ansi.enabled", "false")      # bad casts -> null (same on Spark 3.5 and 4.x)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def log(msg):
    """Print and append to docs/quality_log.txt (evidence for the report)."""
    print(msg)
    DOCS.mkdir(exist_ok=True)
    with open(QUALITY_LOG, "a", encoding="utf-8") as f:
        f.write(msg + "\n")


def stage_header(name):
    log(f"\n=== {name}  [{datetime.now():%Y-%m-%d %H:%M:%S}] ===")


def need_file(path, hint):
    if not path.exists():
        print(f"\nMISSING FILE: {path}\n  -> {hint}\n")
        sys.exit(1)


def null_report(df, name, top=8):
    """Row count + the columns with the most nulls."""
    n = df.count()
    exprs = [F.sum(F.col(f"`{c}`").isNull().cast("int")).alias(c) for c in df.columns]
    nulls = df.agg(*exprs).first().asDict()
    bad = sorted(((c, v) for c, v in nulls.items() if v), key=lambda x: -x[1])[:top]
    log(f"[{name}] rows={n:,} cols={len(df.columns)}")
    log("   nulls: " + (", ".join(f"{c}={v}" for c, v in bad) if bad else "none"))
    return n


def check_series_coverage(sales_df, series_df, region, min_coverage):
    """Stop the pipeline if the Zillow series does not cover the months in which houses were sold."""
    sale_months = sales_df.select("year_month").distinct()
    n_sale = sale_months.count()
    covered = sale_months.join(series_df.select("year_month").distinct(), "year_month", "inner").count()
    first, last = series_df.agg(F.min("year_month"), F.max("year_month")).first()
    s_first, s_last = sale_months.agg(F.min("year_month"), F.max("year_month")).first()
    ratio = covered / n_sale if n_sale else 0.0
    log(f"[zillow] region='{region}' series {first}..{last}; sales {s_first}..{s_last}; "
        f"sale months covered {covered}/{n_sale} ({100*ratio:.1f}%)")
    if ratio < min_coverage:
        raise SystemExit(
            f"\nSTOP: the Zillow series '{region}' covers only {100*ratio:.1f}% of the sale months "
            f"(needs >= {100*min_coverage:.0f}%).\nUse a region whose series starts at {s_first} or earlier "
            f"(State or County file, or 'United States') and set ZILLOW_REGION in src/config.py.")
