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

MUNICH_DISTRICTS_WFS_URL = "https://geoportal.muenchen.de/geoserver/gsm_wfs/ows"
S3_KEY = "geo/munich_districts.geojson"


def fetch_munich_districts(force: bool = False) -> str:
    s3 = get_s3_client()
    bucket = get_raw_bucket()

    if not force and object_exists_with_size(s3, bucket, S3_KEY):
        logger.info("Skipping districts GeoJSON (already exists in s3://%s/%s)", bucket, S3_KEY)
        return S3_KEY

    params = {
        "service": "WFS",
        "version": "1.0.0",
        "request": "GetFeature",
        "typeName": "gsm_wfs:vablock_stadtbezirk",
        "outputFormat": "application/json",
        "srsName": "EPSG:4326",
    }

    logger.info("Fetching Munich Stadtbezirke GeoJSON from Geoportal München")
    resp = requests.get(MUNICH_DISTRICTS_WFS_URL, params=params, timeout=60)
    resp.raise_for_status()

    upload_bytes(s3, bucket, S3_KEY, resp.content, content_type="application/geo+json")
    logger.info("Uploaded %.1f KB -> s3://%s/%s", len(resp.content) / 1024, bucket, S3_KEY)
    return S3_KEY


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch Munich 25 Stadtbezirke GeoJSON to MinIO raw.")
    parser.add_argument("--force", action="store_true", help="Overwrite existing file in MinIO.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    fetch_munich_districts(force=args.force)


if __name__ == "__main__":
    main()
