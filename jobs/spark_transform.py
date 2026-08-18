"""Raw nested NAV payloads -> curated columnar tables.

Input is one JSON document per scheme, each holding a ``meta`` struct and a
``data`` array of ~1,000 daily {date, nav} observations. Roughly 6.5k files and
7M observations. Output is two curated Parquet tables:

    fact_nav     one row per (scheme_code, nav_date), partitioned by nav_year
    dim_scheme   one row per scheme, from the payload metadata

Why Spark and not pandas: the pandas version of this analysis loads every
payload into memory one at a time and loops. That works at 7M rows on a laptop
but it is single-threaded, it cannot spill, and it does not survive the dataset
growing. The set-based version below is the shape that does.

Three things here are deliberate and worth knowing about:

1. **An explicit schema.** ``spark.read.json`` without one runs a full scan just
   to infer types. On 6.5k files that is an entire wasted pass over the data.
2. **Small files.** 6.5k x 46KB is the classic small-file problem: Spark opens
   one task per file by default, so scheduling overhead dwarfs the actual work.
   ``maxPartitionBytes`` lets Spark pack many files per task on the read side,
   and a repartition before the write stops us emitting thousands of tiny
   Parquet files on the other end.
3. **Bad rows are counted, not silently dropped.** Every filter below records
   how much it removed, and those counts are returned as pipeline metrics.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    LongType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parent.parent))
from config.settings import settings  # noqa: E402

# The payload shape, declared rather than inferred. Note scheme_code is a long
# in meta but the filename is the same code -- we trust meta and reconcile.
NAV_PAYLOAD_SCHEMA = StructType([
    StructField("meta", StructType([
        StructField("fund_house", StringType()),
        StructField("scheme_type", StringType()),
        StructField("scheme_category", StringType()),
        StructField("scheme_code", LongType()),
        StructField("scheme_name", StringType()),
        StructField("isin_growth", StringType()),
        StructField("isin_div_reinvestment", StringType()),
    ])),
    StructField("data", ArrayType(StructType([
        StructField("date", StringType()),
        StructField("nav", StringType()),
    ]))),
    StructField("status", StringType()),
])


# The AMFI scheme universe: a single JSON array of ~37k rows. Pairing needs the
# whole universe, not just the schemes whose NAV history we happen to hold.
SCHEME_UNIVERSE_SCHEMA = StructType([
    StructField("schemeCode", LongType()),
    StructField("schemeName", StringType()),
    StructField("isinGrowth", StringType()),
    StructField("isinDivReinvestment", StringType()),
])


def build_spark(app_name: str = "navlake-transform") -> SparkSession:
    """A session tuned for a laptop, not a cluster.

    The machine this was built on has 8 cores and 8GB of RAM, so the defaults
    (which assume a cluster) allocate far too many shuffle partitions. 200
    shuffle partitions over a 7M-row dataset means most tasks do nothing but
    cost scheduling time. Adaptive query execution then coalesces what is left.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        # Pack many small input files into one task instead of one-task-per-file.
        .config("spark.sql.files.maxPartitionBytes", "64m")
        .config("spark.sql.files.openCostInBytes", "8m")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # Reject rather than silently corrupt ambiguous dates.
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        # Bind to loopback: the default is the resolved hostname, which does not
        # resolve on every laptop and fails the driver before any work starts.
        .config("spark.driver.bindAddress", "127.0.0.1")
        # The web UI is a port bind we do not need for a batch run; opt in with
        # SPARK_UI=1 when you actually want to inspect the query plan.
        .config("spark.ui.enabled", os.getenv("SPARK_UI", "false"))
        .master(os.getenv("SPARK_MASTER", "local[*]"))
    )
    if settings.is_gcp:
        # The GCS connector is fetched at submit time rather than vendored.
        builder = builder.config(
            "spark.jars.packages",
            "com.google.cloud.bigdataoss:gcs-connector:hadoop3-2.2.21",
        ).config(
            "spark.hadoop.google.cloud.auth.service.account.enable", "true"
        )
    return builder.getOrCreate()


def read_raw(spark: SparkSession, raw_path: str) -> DataFrame:
    """Load every scheme payload, keeping the source filename for lineage."""
    # Point at the directory and filter with pathGlobFilter rather than putting
    # a glob in the path itself: Spark probes the path for streaming metadata
    # first, and a glob makes that probe log a bogus FileNotFoundException.
    return (
        spark.read.schema(NAV_PAYLOAD_SCHEMA)
        .option("pathGlobFilter", "*.json")
        .option("recursiveFileLookup", "true")
        .json(raw_path)
        .withColumn("_source_file", F.input_file_name())
    )


def build_scheme_universe(spark: SparkSession, path: str) -> DataFrame:
    """Read the scheme-universe array into a flat table.

    multiLine is required here and nowhere else: the NAV payloads are one JSON
    object per line, but this file is a single pretty array spanning the file.
    """
    return (
        spark.read.schema(SCHEME_UNIVERSE_SCHEMA)
        .option("multiLine", "true")
        .json(path)
        .select(
            F.col("schemeCode").alias("scheme_code"),
            F.trim(F.col("schemeName")).alias("scheme_name"),
            F.col("isinGrowth").alias("isin_growth"),
            F.col("isinDivReinvestment").alias("isin_div_reinvestment"),
        )
        .where(F.col("scheme_code").isNotNull() & F.col("scheme_name").isNotNull())
        .dropDuplicates(["scheme_code"])
    )


def build_dim_scheme(raw: DataFrame) -> DataFrame:
    """One row per scheme from payload metadata.

    Scheme metadata is repeated in every payload, so this is a straight
    projection plus a dedupe -- but a scheme can legitimately appear twice if a
    re-ingest overlapped, so we keep the row from the most recent source file.
    """
    ranked = (
        raw.select(
            F.col("meta.scheme_code").alias("scheme_code"),
            F.col("meta.scheme_name").alias("scheme_name"),
            F.col("meta.fund_house").alias("fund_house"),
            F.col("meta.scheme_type").alias("scheme_type"),
            F.col("meta.scheme_category").alias("scheme_category"),
            F.col("meta.isin_growth").alias("isin_growth"),
            F.col("meta.isin_div_reinvestment").alias("isin_div_reinvestment"),
            F.col("_source_file"),
        )
        .where(F.col("scheme_code").isNotNull())
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("scheme_code").orderBy(F.col("_source_file").desc())
            ),
        )
    )
    return ranked.where(F.col("_rn") == 1).drop("_rn", "_source_file")


def build_fact_nav(raw: DataFrame) -> tuple[DataFrame, dict]:
    """Explode the nested daily array into a flat, typed, deduped fact table.

    Returns the table plus the data-quality counts collected on the way, so the
    orchestrator can log them and alert on a sudden change.
    """
    exploded = raw.select(
        F.col("meta.scheme_code").alias("scheme_code"),
        F.explode("data").alias("obs"),
    ).select(
        "scheme_code",
        F.col("obs.date").alias("_raw_date"),
        F.col("obs.nav").alias("_raw_nav"),
    )

    # try_cast / try_to_timestamp, NOT cast / to_date.
    #
    # Spark 4 turns ANSI mode on by default, which makes a plain cast() *raise*
    # on malformed input instead of returning null. That would take the whole
    # nightly run down the first time upstream emitted a bad NAV string -- and
    # this feed is a scrape that already leaks raw source rows into other fields,
    # so that is a question of when. The try_ variants return null, which is what
    # the rejection counting below is built on.
    typed = exploded.select(
        "scheme_code",
        # AMFI publishes dd-MM-yyyy. Anything that does not parse becomes null
        # and is counted below rather than quietly coerced.
        F.try_to_timestamp("_raw_date", F.lit("dd-MM-yyyy")).cast("date").alias("nav_date"),
        F.col("_raw_nav").try_cast("decimal(18,6)").alias("nav"),
    )

    # Cache: we read this three times (two counts and the write). Without it
    # Spark re-explodes 7M rows each time.
    typed.cache()
    total = typed.count()

    valid = typed.where(
        F.col("nav_date").isNotNull()
        & F.col("nav").isNotNull()
        & (F.col("nav") > 0)
        & F.col("scheme_code").isNotNull()
    )
    valid_count = valid.count()

    # A scheme can report the same date twice across re-ingests. Keep one row
    # per (scheme, date) deterministically -- the highest NAV is arbitrary but
    # stable, which matters more than which value wins.
    deduped = (
        valid.withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("scheme_code", "nav_date").orderBy(F.col("nav").desc())
            ),
        )
        .where(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("nav_year", F.year("nav_date"))
    )

    metrics = {
        "observations_read": total,
        "observations_rejected": total - valid_count,
        "reject_rate_pct": round((total - valid_count) / total * 100, 4) if total else 0.0,
    }
    return deduped, metrics


def write_curated(df: DataFrame, path: str, partition_by: list[str] | None = None,
                  target_files: int = 8) -> None:
    """Write Parquet, avoiding the thousands-of-tiny-files failure mode.

    Repartitioning on the partition column keeps each output partition to a
    small number of reasonably sized files instead of one file per input task.
    """
    writer = df.repartition(target_files, *(partition_by or []))
    w = writer.write.mode("overwrite").format("parquet")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.save(path)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ingest-date", default=date.today().isoformat(),
                        help="Partition of raw data to transform (YYYY-MM-DD).")
    parser.add_argument("--raw-path", default=None,
                        help="Override the raw input location entirely.")
    parser.add_argument("--metrics-out", default=None,
                        help="Write DQ metrics as JSON here (Airflow reads this).")
    args = parser.parse_args()

    raw_path = args.raw_path or settings.raw_uri(args.ingest_date)
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        raw = read_raw(spark, raw_path)

        dim = build_dim_scheme(raw)
        fact, metrics = build_fact_nav(raw)

        write_curated(dim, settings.curated_uri("dim_scheme"), target_files=1)

        universe_path = f"{settings.scheme_list_uri(args.ingest_date)}/scheme_list.json"
        try:
            universe = build_scheme_universe(spark, universe_path)
            write_curated(universe, settings.curated_uri("scheme_universe"), target_files=1)
            metrics["scheme_universe"] = universe.count()
        except Exception as exc:  # noqa: BLE001 - the universe is optional input
            print(f"WARN: scheme universe unavailable ({exc.__class__.__name__}); "
                  f"pairing models will have no source", file=sys.stderr)
            metrics["scheme_universe"] = 0
        write_curated(fact, settings.curated_uri("fact_nav"),
                      partition_by=["nav_year"], target_files=8)

        metrics["schemes"] = dim.count()
        metrics["observations_written"] = fact.count()
        metrics["ingest_date"] = args.ingest_date

        print(json.dumps(metrics, indent=2))
        if args.metrics_out:
            with open(args.metrics_out, "w") as fh:
                json.dump(metrics, fh, indent=2)

        # A pipeline that writes zero rows should fail loudly, not succeed empty.
        if metrics["observations_written"] == 0:
            print("FATAL: transform produced no rows", file=sys.stderr)
            return 1
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
