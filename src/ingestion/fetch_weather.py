import argparse
import calendar
import logging

import requests

from src.ingestion.s3_client import (
    get_raw_bucket,
    get_s3_client,
    object_exists_with_size,
    upload_bytes,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"
MUNICH_LAT = 48.1351
MUNICH_LON = 11.5820
HOURLY_VARS = "temperature_2m,precipitation,rain,snowfall,wind_speed_10m"


def fetch_weather_for_month(year_month: str, force: bool = False) -> str:
    try:
        year_str, month_str = year_month.split("-")
        year, month = int(year_str), int(month_str)
        last_day = calendar.monthrange(year, month)[1]
    except Exception as exc:
        raise ValueError(f"Invalid --year-month '{year_month}', expected YYYY-MM") from exc

    start_date = f"{year:04d}-{month:02d}-01"
    end_date = f"{year:04d}-{month:02d}-{last_day:02d}"
    s3_key = f"weather/year_month={year:04d}-{month:02d}/weather.json"

    s3 = get_s3_client()
    bucket = get_raw_bucket()

    if not force and object_exists_with_size(s3, bucket, s3_key):
        logger.info("Skipping %s (already exists in s3://%s/%s)", year_month, bucket, s3_key)
        return s3_key

    params = {
        "latitude": MUNICH_LAT,
        "longitude": MUNICH_LON,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": HOURLY_VARS,
        "timezone": "UTC",
    }

    logger.info("Fetching Munich weather %s..%s from Open-Meteo", start_date, end_date)
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    resp.raise_for_status()

    upload_bytes(s3, bucket, s3_key, resp.content, content_type="application/json")
    logger.info("Uploaded %.1f KB -> s3://%s/%s", len(resp.content) / 1024, bucket, s3_key)
    return s3_key


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch hourly Munich weather for a month from Open-Meteo to MinIO raw.")
    parser.add_argument("--year-month", required=True, help="Target month in YYYY-MM format (e.g. 2023-06).")
    parser.add_argument("--force", action="store_true", help="Overwrite existing file in MinIO.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    fetch_weather_for_month(year_month=args.year_month, force=args.force)


if __name__ == "__main__":
    main()
