"""Creation of the object-storage bucket. Safe to run repeatedly."""

from __future__ import annotations

import logging
import os
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

from lakehouse.common.config import Config
from lakehouse.common.logging import configure_logging

logger = logging.getLogger(__name__)


def ensure_bucket(root: str, endpoint: str) -> bool:
    """Create the bucket of ``root`` if missing; return whether it was created."""
    bucket = urlparse(root).netloc
    client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
    try:
        client.head_bucket(Bucket=bucket)
        created = False
    except ClientError as error:
        if error.response["Error"]["Code"] != "404":
            raise
        client.create_bucket(Bucket=bucket)
        created = True
    logger.info("Bucket ready", extra={"bucket": bucket, "was_created": created})
    return created


if __name__ == "__main__":
    configure_logging()
    ensure_bucket(Config.load().get("storage.root"), os.environ["S3_ENDPOINT"])
