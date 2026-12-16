import argparse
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

OPEN_HOLIDAYS_URL = "https://openholidaysapi.org/PublicHolidays"
S3_KEY = "holidays/holidays.json"


def fetch_bavaria_holidays(
    start_date: str = "2023-06-01",
    end_date: str = "2025-05-31",
    force: bool = False,
) -> str:
    s3 = get_s3_client()
    bucket = get_raw_bucket()

    if not force and object_exists_with_size(s3, bucket, S3_KEY):
        logger.info("Skipping holidays (already exists in s3://%s/%s)", bucket, S3_KEY)
        return S3_KEY

    params = {
        "countryIsoCode": "DE",
        "subdivisionCode": "DE-BY",
        "validFrom": start_date,
        "validTo": end_date,
        "languageIsoCode": "EN",
    }

    logger.info("Fetching Bavaria (DE-BY) public holidays %s..%s", start_date, end_date)
    resp = requests.get(OPEN_HOLIDAYS_URL, params=params, timeout=30)
    resp.raise_for_status()

    upload_bytes(s3, bucket, S3_KEY, resp.content, content_type="application/json")
    logger.info("Uploaded %.1f KB -> s3://%s/%s", len(resp.content) / 1024, bucket, S3_KEY)
    return S3_KEY


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch Bavaria public holidays from OpenHolidays API to MinIO raw.")
    parser.add_argument("--start-date", default="2023-06-01", help="Start date YYYY-MM-DD.")
    parser.add_argument("--end-date", default="2025-05-31", help="End date YYYY-MM-DD.")
    parser.add_argument("--force", action="store_true", help="Overwrite existing file in MinIO.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    fetch_bavaria_holidays(start_date=args.start_date, end_date=args.end_date, force=args.force)


if __name__ == "__main__":
    main()
