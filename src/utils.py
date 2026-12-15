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
