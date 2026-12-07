import logging
import os
import time

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    )


def wait_for_minio(s3_client, retries: int = 30, delay_sec: int = 2) -> set[str]:
    for attempt in range(1, retries + 1):
        try:
            response = s3_client.list_buckets()
            return {bucket["Name"] for bucket in response.get("Buckets", [])}
        except Exception as exc:
            logger.info("Waiting for MinIO (%d/%d): %s", attempt, retries, exc)
            time.sleep(delay_sec)
    raise RuntimeError("MinIO is not reachable after retries")


def main() -> None:
    buckets = [
        os.environ["S3_BUCKET_RAW"],
        os.environ["S3_BUCKET_SILVER"],
        os.environ["S3_BUCKET_QUARANTINE"],
    ]

    s3 = get_s3_client()
    existing = wait_for_minio(s3)

    for bucket in buckets:
        if bucket in existing:
            logger.info("Bucket already exists: %s", bucket)
            continue
        try:
            s3.create_bucket(Bucket=bucket)
            logger.info("Created bucket: %s", bucket)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "BucketAlreadyOwnedByYou":
                logger.info("Bucket already owned: %s", bucket)
            else:
                raise


if __name__ == "__main__":
    main()
