import argparse
import logging
import os

import clickhouse_connect

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

DDL_STATEMENTS = [
    "CREATE DATABASE IF NOT EXISTS raw_silver",
    "CREATE DATABASE IF NOT EXISTS staging",
    "CREATE DATABASE IF NOT EXISTS core",
    "CREATE DATABASE IF NOT EXISTS marts",
    """
    CREATE TABLE IF NOT EXISTS raw_silver.trips (
        year_month String,
        provider_id String,
        vehicle_id String,
        start_time DateTime64(3, 'UTC'),
        end_time DateTime64(3, 'UTC'),
        start_lat Float64,
        start_lon Float64,
        end_lat Float64,
        end_lon Float64,
        duration_sec Int32,
        distance_km Float64,
        avg_speed_kmh Nullable(Float64),
        start_district_id Nullable(String),
        end_district_id Nullable(String)
    )
    ENGINE = MergeTree()
    PARTITION BY year_month
    ORDER BY (provider_id, start_time, vehicle_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_silver.idling (
        year_month String,
        provider_id String,
        vehicle_id String,
        start_time DateTime64(3, 'UTC'),
        end_time DateTime64(3, 'UTC'),
        lat Float64,
        lon Float64,
        duration_sec Int32,
        district_id Nullable(String)
    )
    ENGINE = MergeTree()
    PARTITION BY year_month
    ORDER BY (provider_id, start_time, vehicle_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_silver.weather (
        year_month String,
        weather_hour DateTime64(3, 'UTC'),
        temperature_c Nullable(Float64),
        precipitation_mm Nullable(Float64),
        rain_mm Nullable(Float64),
        snowfall_cm Nullable(Float64),
        wind_speed_kmh Nullable(Float64),
        is_rain Bool,
        is_snow Bool,
        temp_bucket Nullable(String)
    )
    ENGINE = MergeTree()
    PARTITION BY year_month
    ORDER BY (weather_hour)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_silver.vehicles (
        provider_id String,
        vehicle_id String,
        vehicle_type Nullable(String),
        fuel_type Nullable(String),
        color Nullable(String),
        first_seen_at Nullable(DateTime64(3, 'UTC')),
        last_seen_at Nullable(DateTime64(3, 'UTC'))
    )
    ENGINE = MergeTree()
    ORDER BY (provider_id, vehicle_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_silver.districts (
        district_id String,
        district_name Nullable(String),
        area_sq_km Float64
    )
    ENGINE = MergeTree()
    ORDER BY (district_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_silver.holidays (
        holiday_date Date,
        holiday_name Nullable(String),
        is_nationwide Bool
    )
    ENGINE = MergeTree()
    ORDER BY (holiday_date)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_silver.providers (
        provider_id String,
        provider_name String,
        transport_mode String,
        is_electric_only Bool
    )
    ENGINE = MergeTree()
    ORDER BY (provider_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_silver.tariffs (
        provider_id String,
        unlock_fee_eur Decimal(6, 2),
        per_min_eur Decimal(6, 2),
        per_km_eur Decimal(6, 2),
        currency String
    )
    ENGINE = MergeTree()
    ORDER BY (provider_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_silver.events (
        event_id Int32,
        event_name String,
        start_date Date,
        end_date Date,
        event_type String
    )
    ENGINE = MergeTree()
    ORDER BY (event_id)
    """,
]


def get_ch_client():
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
    )


def ensure_schema(client) -> None:
    for stmt in DDL_STATEMENTS:
        client.command(stmt)
    logger.info("ClickHouse raw_silver schema ensured")


def _s3_params() -> tuple[str, str, str, str]:
    endpoint = os.environ["MINIO_ENDPOINT"].rstrip("/")
    bucket = os.environ.get("S3_BUCKET_SILVER", "silver")
    user = os.environ["MINIO_ROOT_USER"]
    password = os.environ["MINIO_ROOT_PASSWORD"]
    return endpoint, bucket, user, password


def _pg_params() -> tuple[str, str, str, str]:
    host = os.environ.get("SOURCE_PG_HOST", "postgres-source")
    port = os.environ.get("SOURCE_PG_PORT", "5432")
    db = os.environ["SOURCE_PG_DB"]
    user = os.environ["SOURCE_PG_USER"]
    password = os.environ["SOURCE_PG_PASSWORD"]
    return f"{host}:{port}", db, user, password


def load_static(client) -> None:
    endpoint, bucket, s3_user, s3_pass = _s3_params()
    pg_addr, pg_db, pg_user, pg_pass = _pg_params()

    s3_loads = [
        (
            "raw_silver.vehicles",
            f"{endpoint}/{bucket}/vehicles/*.parquet",
            "provider_id, vehicle_id, vehicle_type, fuel_type, color, first_seen_at, last_seen_at",
        ),
        (
            "raw_silver.districts",
            f"{endpoint}/{bucket}/districts/*.parquet",
            "district_id, district_name, area_sq_km",
        ),
        (
            "raw_silver.holidays",
            f"{endpoint}/{bucket}/holidays/*.parquet",
            "holiday_date, holiday_name, is_nationwide",
        ),
    ]
    for table, s3_url, cols in s3_loads:
        client.command(f"TRUNCATE TABLE {table}")
        client.command(
            f"""
            INSERT INTO {table} ({cols})
            SELECT {cols}
            FROM s3('{s3_url}', '{s3_user}', '{s3_pass}', 'Parquet')
            """
        )
        cnt = client.command(f"SELECT count() FROM {table}")
        logger.info("Loaded %s <- %s (%s rows)", table, s3_url, cnt)

    pg_loads = [
        ("raw_silver.providers", "ref_providers", "provider_id, provider_name, transport_mode, is_electric_only"),
        ("raw_silver.tariffs", "ref_tariffs", "provider_id, unlock_fee_eur, per_min_eur, per_km_eur, currency"),
        ("raw_silver.events", "ref_munich_events", "event_id, event_name, start_date, end_date, event_type"),
    ]
    for ch_table, pg_table, cols in pg_loads:
        client.command(f"TRUNCATE TABLE {ch_table}")
        client.command(
            f"""
            INSERT INTO {ch_table} ({cols})
            SELECT {cols}
            FROM postgresql('{pg_addr}', '{pg_db}', '{pg_table}', '{pg_user}', '{pg_pass}')
            """
        )
        cnt = client.command(f"SELECT count() FROM {ch_table}")
        logger.info("Synced %s <- postgres.%s (%s rows)", ch_table, pg_table, cnt)


def load_month(client, year_month: str) -> None:
    endpoint, bucket, s3_user, s3_pass = _s3_params()

    monthly_loads = [
        (
            "raw_silver.trips",
            f"{endpoint}/{bucket}/trips/year_month={year_month}/*.parquet",
            """provider_id, vehicle_id, start_time, end_time, start_lat, start_lon,
               end_lat, end_lon, duration_sec, distance_km, avg_speed_kmh,
               start_district_id, end_district_id""",
        ),
        (
            "raw_silver.idling",
            f"{endpoint}/{bucket}/idling/year_month={year_month}/*.parquet",
            "provider_id, vehicle_id, start_time, end_time, lat, lon, duration_sec, district_id",
        ),
        (
            "raw_silver.weather",
            f"{endpoint}/{bucket}/weather/year_month={year_month}/*.parquet",
            """weather_hour, temperature_c, precipitation_mm, rain_mm,
               snowfall_cm, wind_speed_kmh, is_rain, is_snow, temp_bucket""",
        ),
    ]

    for table, s3_url, cols in monthly_loads:
        client.command(f"ALTER TABLE {table} DROP PARTITION '{year_month}'")
        client.command(
            f"""
            INSERT INTO {table} (year_month, {cols})
            SELECT '{year_month}' AS year_month, {cols}
            FROM s3('{s3_url}', '{s3_user}', '{s3_pass}', 'Parquet')
            """
        )
        cnt = client.command(f"SELECT count() FROM {table} WHERE year_month = '{year_month}'")
        logger.info("Loaded partition %s of %s (%s rows)", year_month, table, cnt)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load silver Parquet (MinIO) and Postgres refs into ClickHouse raw_silver.")
    parser.add_argument("--mode", choices=["static", "month", "all"], required=True, help="Load mode.")
    parser.add_argument("--year-month", default=None, help="Target month YYYY-MM (required for month/all).")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.mode in ("month", "all") and not args.year_month:
        raise ValueError("--year-month is required when --mode is 'month' or 'all'")

    client = get_ch_client()
    ensure_schema(client)

    if args.mode in ("static", "all"):
        load_static(client)
    if args.mode in ("month", "all"):
        load_month(client, args.year_month)


if __name__ == "__main__":
    main()
