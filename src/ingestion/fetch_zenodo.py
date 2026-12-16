import argparse
import gzip
import logging
import shutil
import tempfile
import time

import requests

from src.ingestion.s3_client import (
    get_raw_bucket,
    get_s3_client,
    object_exists_with_size,
    upload_stream,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

ZENODO_RECORD_URL = "https://zenodo.org/api/records/16947276"
DEFAULT_PROVIDERS = ("miles", "sharenow", "mvgrad", "tier", "voi")
DEFAULT_PREFIXES = ("trips_", "idling_", "vehicles_")


def fetch_zenodo_files(
    providers: tuple[str, ...] = DEFAULT_PROVIDERS,
    prefixes: tuple[str, ...] = DEFAULT_PREFIXES,
    force: bool = False,
) -> list[str]:
    logger.info("Fetching Zenodo metadata from %s", ZENODO_RECORD_URL)
    meta_resp = requests.get(ZENODO_RECORD_URL, timeout=30)
    meta_resp.raise_for_status()
    files = meta_resp.json().get("files", [])

    s3 = get_s3_client()
    bucket = get_raw_bucket()
    uploaded: list[str] = []

    for item in sorted(files, key=lambda x: x["key"]):
        filename: str = item["key"]
        size: int = item["size"]
        download_url: str = item["links"]["self"]

        if not filename.endswith(".parquet.gz"):
            continue
        if not any(filename.startswith(p) for p in prefixes):
            continue
        if not any(f"_{prov}." in filename for prov in providers):
            continue

        target_filename = filename[:-3]  # strip outer .gz -> .parquet
        s3_key = f"zenodo/{target_filename}"
        if not force and object_exists_with_size(s3, bucket, s3_key):
            logger.info("Skipping %s (already exists in s3://%s/%s)", target_filename, bucket, s3_key)
            continue

        logger.info("Streaming & gunzipping %s (%.2f MB compressed) -> s3://%s/%s", filename, size / 1024 / 1024, bucket, s3_key)
        started = time.monotonic()
        with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
            with requests.get(download_url, stream=True, timeout=(15, 300)) as resp:
                resp.raise_for_status()
                resp.raw.decode_content = False
                with gzip.GzipFile(fileobj=resp.raw) as gz_stream:
                    shutil.copyfileobj(gz_stream, tmp, length=1024 * 1024)
            tmp.flush()
            tmp.seek(0)
            upload_stream(s3, bucket, s3_key, tmp)

        elapsed = time.monotonic() - started
        logger.info("Uploaded %s in %.1fs", s3_key, elapsed)
        uploaded.append(s3_key)

    return uploaded


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download Munich mobility Parquet files from Zenodo to MinIO raw.")
    parser.add_argument(
        "--providers",
        default=",".join(DEFAULT_PROVIDERS),
        help="Comma-separated list of providers (default: all 5).",
    )
    parser.add_argument(
        "--prefixes",
        default=",".join(DEFAULT_PREFIXES),
        help="Comma-separated file prefixes (default: trips_,idling_,vehicles_).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download even if file already exists in MinIO with matching size.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    providers = tuple(p.strip().lower() for p in args.providers.split(",") if p.strip())
    prefixes = tuple(p.strip() for p in args.prefixes.split(",") if p.strip())
    fetch_zenodo_files(providers=providers, prefixes=prefixes, force=args.force)


if __name__ == "__main__":
    main()
