import argparse
import json
import os
import subprocess
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from dotenv import load_dotenv
from minio import Minio
from minio.error import S3Error

from dates import date_range
from load_gtfs import TABLES as GTFS_TABLES
from load_siri import DATASET as SIRI_DATASET
from pipeline_io import make_s3

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def build_day(day: date, env: dict[str, str]) -> int:
    return subprocess.run(
        [
            "dbt",
            "build",
            "--profiles-dir",
            ".",
            "--target",
            "dev",
            "--vars",
            json.dumps({"build_date": day.isoformat()}),
        ],
        cwd=PROJECT_ROOT / "dbt",
        env=env,
        check=False,
    ).returncode


def build_day_from_minio(day: date, client: Minio, bucket: str, prefix: str) -> int:
    with TemporaryDirectory(prefix="databus-dev-") as directory:
        inputs = Path(directory)
        for dataset in (*GTFS_TABLES, SIRI_DATASET):
            key = f"{dataset}/{day:%Y/%m/%d}.parquet"
            destination = inputs / key
            destination.parent.mkdir(parents=True, exist_ok=True)
            try:
                client.fget_object(bucket, prefix + key, str(destination))
            except S3Error as error:
                if error.code not in {"NoSuchKey", "NoSuchObject", "NotFound"}:
                    raise
                print(f"Missing input s3://{bucket}/{prefix}{key}. Load the input and retry.")
                return 1
        return build_day(day, {**os.environ, "DATA_ROOT": inputs.as_posix()})


def parse_date(value: str) -> date:
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError("Use YYYY-MM-DD") from None
    if parsed.isoformat() != value:
        raise argparse.ArgumentTypeError("Use YYYY-MM-DD")
    return parsed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build missing daily analytical Parquet files")
    parser.add_argument("--from", dest="start", type=parse_date, required=True)
    parser.add_argument("--to", dest="end", type=parse_date, required=True)
    parser.add_argument("--target", choices=("dev",), default="dev")
    args = parser.parse_args(argv)
    if args.start > args.end:
        parser.error("--from must be earlier than or equal to --to")

    load_dotenv(PROJECT_ROOT / ".env")
    env = dict(os.environ)
    endpoint = env.get("S3_ENDPOINT")
    bucket = env.get("S3_BUCKET", "databus-duckdb")
    data_root = env.get("DATA_ROOT", f"s3://{bucket}")
    client = None
    if endpoint and data_root.startswith("s3://"):
        bucket, separator, prefix = data_root.removeprefix("s3://").rstrip("/").partition("/")
        prefix += separator
        client = make_s3(endpoint, env.get("S3_REGION", "us-east-1"))

    for day in date_range(args.start, args.end):
        print(f"Building {day}", flush=True)
        if client is not None:
            returncode = build_day_from_minio(day, client, bucket, prefix)
        else:
            returncode = build_day(day, env)
        if returncode:
            print(f"Build failed for {day} with exit code {returncode}", flush=True)
            return returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
