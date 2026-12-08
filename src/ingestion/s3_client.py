import os
from typing import BinaryIO

import boto3
from botocore.exceptions import ClientError


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    )


def get_raw_bucket() -> str:
    return os.environ.get("S3_BUCKET_RAW", "raw")


def object_exists_with_size(
    s3_client,
    bucket: str,
    key: str,
    expected_size: int | None = None,
) -> bool:
    try:
        head = s3_client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        if code in ("404", "NoSuchKey", "NotFound"):
            return False
        raise

    if expected_size is None:
        return True
    return head.get("ContentLength") == expected_size


def upload_bytes(
    s3_client,
    bucket: str,
    key: str,
    data: bytes,
    content_type: str = "application/json",
) -> None:
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=data,
        ContentType=content_type,
    )


def upload_stream(
    s3_client,
    bucket: str,
    key: str,
    fileobj: BinaryIO,
    content_type: str = "application/octet-stream",
) -> None:
    s3_client.upload_fileobj(
        Fileobj=fileobj,
        Bucket=bucket,
        Key=key,
        ExtraArgs={"ContentType": content_type},
    )
