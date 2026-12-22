import argparse
import json
import logging
import os

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from src.ingestion.s3_client import get_raw_bucket, get_s3_client
from src.spark.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def process_weather_month(year_month: str) -> int:
    s3 = get_s3_client()
    raw_bucket = get_raw_bucket()
    silver_bucket = os.environ.get("S3_BUCKET_SILVER", "silver")

    s3_key = f"weather/year_month={year_month}/weather.json"
    logger.info("Reading s3://%s/%s", raw_bucket, s3_key)
    raw_bytes = s3.get_object(Bucket=raw_bucket, Key=s3_key)["Body"].read()
    data = json.loads(raw_bytes)
    hourly = data.get("hourly") or {}

    rows = list(
        zip(
            hourly.get("time", []),
            [float(v) if v is not None else None for v in hourly.get("temperature_2m", [])],
            [float(v) if v is not None else None for v in hourly.get("precipitation", [])],
            [float(v) if v is not None else None for v in hourly.get("rain", [])],
            [float(v) if v is not None else None for v in hourly.get("snowfall", [])],
            [float(v) if v is not None else None for v in hourly.get("wind_speed_10m", [])],
        )
    )

    schema = StructType(
        [
            StructField("time_str", StringType(), True),
            StructField("temperature_c", DoubleType(), True),
            StructField("precipitation_mm", DoubleType(), True),
            StructField("rain_mm", DoubleType(), True),
            StructField("snowfall_cm", DoubleType(), True),
            StructField("wind_speed_kmh", DoubleType(), True),
        ]
    )

    spark = get_spark_session(app_name=f"process-weather-{year_month}")
    try:
        df = (
            spark.createDataFrame(rows, schema=schema)
            .withColumn("weather_hour", F.to_timestamp("time_str", "yyyy-MM-dd'T'HH:mm"))
            .filter(F.col("weather_hour").isNotNull())
            .withColumn("is_rain", F.coalesce(F.col("rain_mm") > 0, F.lit(False)))
            .withColumn("is_snow", F.coalesce(F.col("snowfall_cm") > 0, F.lit(False)))
            .withColumn(
                "temp_bucket",
                F.when(F.col("temperature_c").isNull(), F.lit(None).cast("string"))
                .when(F.col("temperature_c") < 0, F.lit("freezing"))
                .when(F.col("temperature_c") < 10, F.lit("cold"))
                .when(F.col("temperature_c") < 18, F.lit("mild"))
                .when(F.col("temperature_c") < 25, F.lit("warm"))
                .otherwise(F.lit("hot")),
            )
            .dropDuplicates(["weather_hour"])
            .select(
                "weather_hour",
                "temperature_c",
                "precipitation_mm",
                "rain_mm",
                "snowfall_cm",
                "wind_speed_kmh",
                "is_rain",
                "is_snow",
                "temp_bucket",
            )
        )

        count = df.count()
        out_path = f"s3a://{silver_bucket}/weather/year_month={year_month}"
        df.coalesce(1).write.mode("overwrite").parquet(out_path)
        logger.info("Written %d hourly weather rows -> %s", count, out_path)
        return count
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Process hourly Munich weather JSON into silver Parquet.")
    parser.add_argument("--year-month", required=True, help="Target month YYYY-MM (e.g. 2023-06).")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    process_weather_month(year_month=args.year_month)


if __name__ == "__main__":
    main()
