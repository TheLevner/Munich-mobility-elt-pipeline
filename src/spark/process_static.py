import json
import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from src.ingestion.s3_client import get_raw_bucket, get_s3_client
from src.spark.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def get_silver_bucket() -> str:
    return os.environ.get("S3_BUCKET_SILVER", "silver")


def process_holidays(spark: SparkSession, s3, raw_bucket: str, silver_bucket: str) -> int:
    raw_bytes = s3.get_object(Bucket=raw_bucket, Key="holidays/holidays.json")["Body"].read()
    items = json.loads(raw_bytes)

    rows = []
    for item in items:
        names = item.get("name") or []
        name_text = names[0].get("text") if names else None
        rows.append(
            (
                item.get("startDate"),
                name_text,
                bool(item.get("nationwide", False)),
            )
        )

    schema = StructType(
        [
            StructField("holiday_date_str", StringType(), True),
            StructField("holiday_name", StringType(), True),
            StructField("is_nationwide", BooleanType(), False),
        ]
    )

    df = (
        spark.createDataFrame(rows, schema=schema)
        .withColumn("holiday_date", F.to_date("holiday_date_str", "yyyy-MM-dd"))
        .drop("holiday_date_str")
        .filter(F.col("holiday_date").isNotNull())
        .dropDuplicates(["holiday_date"])
        .select("holiday_date", "holiday_name", "is_nationwide")
    )

    count = df.count()
    out_path = f"s3a://{silver_bucket}/holidays"
    df.coalesce(1).write.mode("overwrite").parquet(out_path)
    logger.info("Written %d holidays -> %s", count, out_path)
    return count


def process_districts(spark: SparkSession, s3, raw_bucket: str, silver_bucket: str) -> int:
    raw_bytes = s3.get_object(Bucket=raw_bucket, Key="geo/munich_districts.geojson")["Body"].read()
    geojson = json.loads(raw_bytes)

    rows = []
    for feat in geojson.get("features", []):
        props = feat.get("properties") or {}
        rows.append(
            (
                str(props.get("sb_nummer")).zfill(2) if props.get("sb_nummer") is not None else None,
                props.get("sb_name"),
                float(props["flaeche_qm"]) if props.get("flaeche_qm") is not None else 0.0,
            )
        )

    schema = StructType(
        [
            StructField("district_id", StringType(), True),
            StructField("district_name", StringType(), True),
            StructField("area_sqm", DoubleType(), True),
        ]
    )

    df = (
        spark.createDataFrame(rows, schema=schema)
        .filter(F.col("district_id").isNotNull())
        .groupBy("district_id")
        .agg(
            F.first("district_name").alias("district_name"),
            F.round(F.sum("area_sqm") / F.lit(1_000_000.0), 4).alias("area_sq_km"),
        )
        .orderBy("district_id")
    )

    count = df.count()
    out_path = f"s3a://{silver_bucket}/districts"
    df.coalesce(1).write.mode("overwrite").parquet(out_path)
    logger.info("Written %d districts -> %s", count, out_path)
    return count


def _normalize_vehicles_df(df: DataFrame, provider_id: str) -> DataFrame:
    cols = set(df.columns)

    def opt_str(col_name: str):
        return F.col(col_name).cast("string") if col_name in cols else F.lit(None).cast("string")

    def opt_ts(col_name: str):
        return F.to_timestamp(F.col(col_name).cast("long")) if col_name in cols else F.lit(None).cast("timestamp")

    return df.select(
        F.lit(provider_id).alias("provider_id"),
        F.col("id").cast("string").alias("vehicle_id"),
        opt_str("vehicle_type").alias("vehicle_type"),
        opt_str("fuel_type").alias("fuel_type"),
        opt_str("color").alias("color"),
        opt_ts("time_first_seen").alias("first_seen_at"),
        opt_ts("time_last_seen").alias("last_seen_at"),
    )


def process_vehicles(spark: SparkSession, s3, raw_bucket: str, silver_bucket: str) -> int:
    resp = s3.list_objects_v2(Bucket=raw_bucket, Prefix="zenodo/vehicles_")
    keys = [
        obj["Key"]
        for obj in resp.get("Contents", [])
        if obj["Key"].endswith(".parquet")
    ]
    if not keys:
        raise FileNotFoundError(f"No vehicles_*.parquet files found in s3://{raw_bucket}/zenodo/")

    dfs: list[DataFrame] = []
    for key in sorted(keys):
        filename = key.rsplit("/", 1)[-1]
        provider_id = filename.removeprefix("vehicles_").removesuffix(".parquet")
        logger.info("Reading vehicles for provider=%s from s3a://%s/%s", provider_id, raw_bucket, key)
        raw_df = spark.read.parquet(f"s3a://{raw_bucket}/{key}")
        dfs.append(_normalize_vehicles_df(raw_df, provider_id))

    unified = dfs[0]
    for other in dfs[1:]:
        unified = unified.unionByName(other)

    unified = unified.filter(F.col("vehicle_id").isNotNull()).dropDuplicates(["provider_id", "vehicle_id"])
    count = unified.count()
    out_path = f"s3a://{silver_bucket}/vehicles"
    unified.coalesce(1).write.mode("overwrite").parquet(out_path)
    logger.info("Written %d vehicles -> %s", count, out_path)
    return count


def main() -> None:
    s3 = get_s3_client()
    raw_bucket = get_raw_bucket()
    silver_bucket = get_silver_bucket()

    spark = get_spark_session(app_name="process-static")
    try:
        process_holidays(spark, s3, raw_bucket, silver_bucket)
        process_districts(spark, s3, raw_bucket, silver_bucket)
        process_vehicles(spark, s3, raw_bucket, silver_bucket)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
