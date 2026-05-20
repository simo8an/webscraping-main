"""MinIO storage helper for the news pipeline data lake."""

import io
import json
import logging
import os

import pandas as pd
from minio import Minio
from tenacity import retry, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)


def get_minio_client():
    """Create and return a MinIO client from environment variables."""
    return Minio(
        os.environ.get("MINIO_ENDPOINT", "localhost:9000").replace("http://", "").replace("https://", ""),
        access_key=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        secret_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"),
        secure=False,
    )


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
def ensure_bucket(client, bucket_name):
    """Create bucket if it doesn't exist."""
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        logger.info(f"Created bucket: {bucket_name}")


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
def upload_json(data, bucket, key):
    """Upload a dict as JSON to MinIO."""
    client = get_minio_client()
    ensure_bucket(client, bucket)
    content = json.dumps(data, ensure_ascii=False, indent=2, default=str).encode("utf-8")
    client.put_object(
        bucket,
        key,
        io.BytesIO(content),
        length=len(content),
        content_type="application/json",
    )
    logger.info(f"Uploaded JSON: {bucket}/{key}")


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
def download_json(bucket, key):
    """Download and parse a JSON object from MinIO."""
    client = get_minio_client()
    response = client.get_object(bucket, key)
    data = json.loads(response.read().decode("utf-8"))
    response.close()
    response.release_conn()
    return data


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
def upload_parquet(df, bucket, key):
    """Upload a DataFrame as Parquet to MinIO."""
    client = get_minio_client()
    ensure_bucket(client, bucket)
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)
    client.put_object(
        bucket,
        key,
        buffer,
        length=buffer.getbuffer().nbytes,
        content_type="application/octet-stream",
    )
    logger.info(f"Uploaded Parquet: {bucket}/{key} ({len(df)} rows)")


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
def list_objects(bucket, prefix=""):
    """List all object keys in a bucket with given prefix."""
    client = get_minio_client()
    objects = client.list_objects(bucket, prefix=prefix, recursive=True)
    return [obj.object_name for obj in objects]


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
def object_exists(bucket, key):
    """Check if an object exists in MinIO."""
    client = get_minio_client()
    try:
        client.stat_object(bucket, key)
        return True
    except Exception:
        return False