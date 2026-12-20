import argparse
import calendar
from datetime import datetime, timezone
import json
import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from shapely.geometry import Point, shape
from shapely.strtree import STRtree

from src.ingestion.s3_client import get_raw_bucket, get_s3_client
from src.spark.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Munich metropolitan bounding box (from Zenodo dataset specification)
MUNICH_LAT_MIN, MUNICH_LAT_MAX = 47.9, 48.4
MUNICH_LON_MIN, MUNICH_LON_MAX = 11.15, 11.9
MAX_TRIP_DURATION_SEC = 6 * 3600        # 6 hours
MAX_IDLING_DURATION_SEC = 30 * 24 * 3600  # 30 days
MAX_REALISTIC_SPEED_KMH = 160.0


def month_epoch_bounds(year_month: str) -> tuple[int, int]:
    year_str, month_str = year_month.split("-")
    year, month = int(year_str), int(month_str)
    last_day = calendar.monthrange(year, month)[1]
    start_dt = datetime(year, month, 1, 0, 0, 0, tzinfo=timezone.utc)
    end_dt = datetime(year, month, last_day, 23, 59, 59, tzinfo=timezone.utc)
    return int(start_dt.timestamp()), int(end_dt.timestamp()) + 1


def load_district_polygons(s3, raw_bucket: str) -> list[tuple[str, bytes]]:
    raw_bytes = s3.get_object(Bucket=raw_bucket, Key="geo/munich_districts.geojson")["Body"].read()
    geojson = json.loads(raw_bytes)
    polygons: list[tuple[str, bytes]] = []
    for feat in geojson.get("features", []):
        props = feat.get("properties") or {}
        geom_dict = feat.get("geometry")
        if props.get("sb_nummer") is None or not geom_dict:
            continue
        district_id = str(props["sb_nummer"]).zfill(2)
        geom = shape(geom_dict)
        polygons.append((district_id, geom.wkb))
    logger.info("Loaded %d district polygons for spatial join", len(polygons))
    return polygons


def build_district_lookup_udf(spark: SparkSession, polygons_wkb: list[tuple[str, bytes]]):
    bc_polys = spark.sparkContext.broadcast(polygons_wkb)
    cache: dict[str, object] = {}

    def lookup_district(lat: float | None, lon: float | None) -> str | None:
        if lat is None or lon is None:
            return None
        if "tree" not in cache:
            from shapely import wkb as shapely_wkb

            ids = []
            geoms = []
            for dist_id, raw_wkb in bc_polys.value:
                ids.append(dist_id)
                geoms.append(shapely_wkb.loads(raw_wkb))
            cache["ids"] = ids
            cache["geoms"] = geoms
            cache["tree"] = STRtree(geoms)

        pt = Point(lon, lat)
        tree: STRtree = cache["tree"]  # type: ignore[assignment]
        geoms = cache["geoms"]         # type: ignore[assignment]
        ids = cache["ids"]             # type: ignore[assignment]

        for idx in tree.query(pt):
            if geoms[idx].covers(pt):
                return ids[idx]
        return None

    return F.udf(lookup_district, StringType())


def list_available_providers(s3, raw_bucket: str, prefix: str, requested: tuple[str, ...] | None) -> list[str]:
    resp = s3.list_objects_v2(Bucket=raw_bucket, Prefix=f"zenodo/{prefix}_")
    found = []
    for obj in resp.get("Contents", []):
        key = obj["Key"]
        if not key.endswith(".parquet"):
            continue
        prov = key.rsplit("/", 1)[-1].removeprefix(f"{prefix}_").removesuffix(".parquet")
        if requested is None or prov in requested:
            found.append(prov)
    return sorted(found)


def haversine_km_expr(lat1, lon1, lat2, lon2):
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.pow(F.sin(dlat / 2), 2) + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(dlon / 2), 2)
    return F.lit(2.0 * 6371.0) * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def process_trips(
    spark: SparkSession,
    s3,
    raw_bucket: str,
    silver_bucket: str,
    quarantine_bucket: str,
    year_month: str,
    start_epoch: int,
    end_epoch: int,
    providers: tuple[str, ...] | None,
    district_udf,
) -> tuple[int, int]:
    available = list_available_providers(s3, raw_bucket, "trips", providers)
    if not available:
        raise FileNotFoundError(f"No trips_*.parquet found in s3://{raw_bucket}/zenodo/")

    dfs: list[DataFrame] = []
    for prov in available:
        path = f"s3a://{raw_bucket}/zenodo/trips_{prov}.parquet"
        df = (
            spark.read.parquet(path)
            .filter((F.col("starttime") >= start_epoch) & (F.col("starttime") < end_epoch))
            .withColumn("provider_id", F.lit(prov))
        )
        dfs.append(df)

    raw_df = dfs[0]
    for other in dfs[1:]:
        raw_df = raw_df.unionByName(other)

    enriched = (
        raw_df.withColumn("duration_sec", (F.col("endtime").cast("long") - F.col("starttime").cast("long")).cast("int"))
        .withColumn("distance_km", F.round(haversine_km_expr(F.col("startlat"), F.col("startlon"), F.col("endlat"), F.col("endlon")), 4))
        .withColumn(
            "avg_speed_kmh",
            F.when(F.col("duration_sec") > 0, F.round(F.col("distance_km") / (F.col("duration_sec") / F.lit(3600.0)), 2)),
        )
        .withColumn(
            "quarantine_reason",
            F.when(
                F.col("id").isNull()
                | F.col("starttime").isNull()
                | F.col("endtime").isNull()
                | F.col("startlat").isNull()
                | F.col("startlon").isNull()
                | F.col("endlat").isNull()
                | F.col("endlon").isNull(),
                F.lit("null_required_fields"),
            )
            .when((F.col("duration_sec") <= 0) | (F.col("duration_sec") > MAX_TRIP_DURATION_SEC), F.lit("invalid_duration"))
            .when(
                ~F.col("startlat").between(MUNICH_LAT_MIN, MUNICH_LAT_MAX)
                | ~F.col("startlon").between(MUNICH_LON_MIN, MUNICH_LON_MAX)
                | ~F.col("endlat").between(MUNICH_LAT_MIN, MUNICH_LAT_MAX)
                | ~F.col("endlon").between(MUNICH_LON_MIN, MUNICH_LON_MAX),
                F.lit("out_of_munich_bbox"),
            )
            .when(F.col("avg_speed_kmh") > MAX_REALISTIC_SPEED_KMH, F.lit("unrealistic_speed")),
        )
    )

    bad_df = enriched.filter(F.col("quarantine_reason").isNotNull())
    bad_count = bad_df.count()
    if bad_count > 0:
        quar_path = f"s3a://{quarantine_bucket}/trips/year_month={year_month}"
        bad_df.coalesce(1).write.mode("overwrite").parquet(quar_path)
        logger.info("Quarantined %d invalid trips -> %s", bad_count, quar_path)

    valid_df = (
        enriched.filter(F.col("quarantine_reason").isNull())
        .select(
            "provider_id",
            F.col("id").cast("string").alias("vehicle_id"),
            F.to_timestamp(F.col("starttime").cast("long")).alias("start_time"),
            F.to_timestamp(F.col("endtime").cast("long")).alias("end_time"),
            F.col("startlat").cast("double").alias("start_lat"),
            F.col("startlon").cast("double").alias("start_lon"),
            F.col("endlat").cast("double").alias("end_lat"),
            F.col("endlon").cast("double").alias("end_lon"),
            "duration_sec",
            "distance_km",
            "avg_speed_kmh",
        )
        .dropDuplicates(["provider_id", "vehicle_id", "start_time", "end_time"])
        .withColumn("start_district_id", district_udf(F.col("start_lat"), F.col("start_lon")))
        .withColumn("end_district_id", district_udf(F.col("end_lat"), F.col("end_lon")))
    )

    valid_count = valid_df.count()
    out_path = f"s3a://{silver_bucket}/trips/year_month={year_month}"
    valid_df.coalesce(2).write.mode("overwrite").parquet(out_path)
    logger.info("Written %d valid trips -> %s", valid_count, out_path)
    return valid_count, bad_count


def process_idling(
    spark: SparkSession,
    s3,
    raw_bucket: str,
    silver_bucket: str,
    quarantine_bucket: str,
    year_month: str,
    start_epoch: int,
    end_epoch: int,
    providers: tuple[str, ...] | None,
    district_udf,
) -> tuple[int, int]:
    available = list_available_providers(s3, raw_bucket, "idling", providers)
    if not available:
        raise FileNotFoundError(f"No idling_*.parquet found in s3://{raw_bucket}/zenodo/")

    dfs: list[DataFrame] = []
    for prov in available:
        path = f"s3a://{raw_bucket}/zenodo/idling_{prov}.parquet"
        df = (
            spark.read.parquet(path)
            .filter((F.col("starttime") >= start_epoch) & (F.col("starttime") < end_epoch))
            .withColumn("provider_id", F.lit(prov))
        )
        dfs.append(df)

    raw_df = dfs[0]
    for other in dfs[1:]:
        raw_df = raw_df.unionByName(other)

    enriched = (
        raw_df.withColumn("duration_sec", (F.col("endtime").cast("long") - F.col("starttime").cast("long")).cast("int"))
        .withColumn(
            "quarantine_reason",
            F.when(
                F.col("id").isNull()
                | F.col("starttime").isNull()
                | F.col("endtime").isNull()
                | F.col("lat").isNull()
                | F.col("lon").isNull(),
                F.lit("null_required_fields"),
            )
            .when((F.col("duration_sec") <= 0) | (F.col("duration_sec") > MAX_IDLING_DURATION_SEC), F.lit("invalid_duration"))
            .when(
                ~F.col("lat").between(MUNICH_LAT_MIN, MUNICH_LAT_MAX)
                | ~F.col("lon").between(MUNICH_LON_MIN, MUNICH_LON_MAX),
                F.lit("out_of_munich_bbox"),
            ),
        )
    )

    bad_df = enriched.filter(F.col("quarantine_reason").isNotNull())
    bad_count = bad_df.count()
    if bad_count > 0:
        quar_path = f"s3a://{quarantine_bucket}/idling/year_month={year_month}"
        bad_df.coalesce(1).write.mode("overwrite").parquet(quar_path)
        logger.info("Quarantined %d invalid idling rows -> %s", bad_count, quar_path)

    valid_df = (
        enriched.filter(F.col("quarantine_reason").isNull())
        .select(
            "provider_id",
            F.col("id").cast("string").alias("vehicle_id"),
            F.to_timestamp(F.col("starttime").cast("long")).alias("start_time"),
            F.to_timestamp(F.col("endtime").cast("long")).alias("end_time"),
            F.col("lat").cast("double").alias("lat"),
            F.col("lon").cast("double").alias("lon"),
            "duration_sec",
        )
        .dropDuplicates(["provider_id", "vehicle_id", "start_time", "end_time"])
        .withColumn("district_id", district_udf(F.col("lat"), F.col("lon")))
    )

    valid_count = valid_df.count()
    out_path = f"s3a://{silver_bucket}/idling/year_month={year_month}"
    valid_df.coalesce(2).write.mode("overwrite").parquet(out_path)
    logger.info("Written %d valid idling rows -> %s", valid_count, out_path)
    return valid_count, bad_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Process Munich trips & idling for a target month in PySpark.")
    parser.add_argument("--year-month", required=True, help="Target month YYYY-MM (e.g. 2023-06).")
    parser.add_argument(
        "--providers",
        default=None,
        help="Optional comma-separated providers (default: all available in raw/zenodo/).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    providers = tuple(p.strip().lower() for p in args.providers.split(",") if p.strip()) if args.providers else None

    s3 = get_s3_client()
    raw_bucket = get_raw_bucket()
    silver_bucket = os.environ.get("S3_BUCKET_SILVER", "silver")
    quarantine_bucket = os.environ.get("S3_BUCKET_QUARANTINE", "quarantine")
    start_epoch, end_epoch = month_epoch_bounds(args.year_month)

    spark = get_spark_session(app_name=f"process-mobility-{args.year_month}")
    try:
        polygons_wkb = load_district_polygons(s3, raw_bucket)
        district_udf = build_district_lookup_udf(spark, polygons_wkb)

        t_ok, t_bad = process_trips(
            spark, s3, raw_bucket, silver_bucket, quarantine_bucket,
            args.year_month, start_epoch, end_epoch, providers, district_udf,
        )
        i_ok, i_bad = process_idling(
            spark, s3, raw_bucket, silver_bucket, quarantine_bucket,
            args.year_month, start_epoch, end_epoch, providers, district_udf,
        )
        logger.info("Done %s | trips: %d valid / %d quarantined | idling: %d valid / %d quarantined", args.year_month, t_ok, t_bad, i_ok, i_bad)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
