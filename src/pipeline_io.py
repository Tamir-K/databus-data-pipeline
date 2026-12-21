"""Shared HTTP and S3 helpers for pipeline loaders."""

from __future__ import annotations

import requests
from minio import Minio
from minio.error import S3Error
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config import require_env


def make_session(*, identity_encoding: bool = False) -> requests.Session:
    session = requests.Session()
    if identity_encoding:
        session.headers["Accept-Encoding"] = "identity"
    session.headers["User-Agent"] = (
        "databus-data-pipeline/0.1 (+https://github.com/Tamir-K/databus-data-pipeline)"
    )
    session.mount(
        "https://",
        HTTPAdapter(
            max_retries=Retry(
                total=5,
                backoff_factor=0.5,
                status_forcelist=(429, 500, 502, 503, 504),
            )
        ),
    )
    return session


def make_s3(endpoint: str, region: str) -> Minio:
    return Minio(
        endpoint.removeprefix("http://").removeprefix("https://"),
        access_key=require_env("AWS_ACCESS_KEY_ID"),
        secret_key=require_env("AWS_SECRET_ACCESS_KEY"),
        region=region,
        secure=not endpoint.startswith("http://"),
    )


def object_exists(s3: Minio, bucket: str, key: str) -> bool:
    try:
        s3.stat_object(bucket, key)
        return True
    except S3Error as error:
        if error.code in {"NoSuchKey", "NoSuchObject", "NotFound"}:
            return False
        raise
