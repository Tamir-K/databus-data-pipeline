"""Load daily GTFS archive snapshots into Parquet base tables on S3.

The daily archive zip is decoded into cleaned source tables:

    s3://<bucket>/gtfs_agency/YYYY/MM/DD.parquet
    s3://<bucket>/gtfs_calendar/YYYY/MM/DD.parquet
    s3://<bucket>/gtfs_routes/YYYY/MM/DD.parquet
    s3://<bucket>/gtfs_stops/YYYY/MM/DD.parquet
    s3://<bucket>/gtfs_trips/YYYY/MM/DD.parquet
    s3://<bucket>/gtfs_stop_times/YYYY/MM/DD.parquet

Production entities such as ``gtfs_route``, ``gtfs_ride``, and
``gtfs_ride_stop`` are derived later by dbt.

Usage:
    uv run load_gtfs.py --from 2026-12-16 --to 2026-12-16
"""

from __future__ import annotations

import argparse
import logging
import os
import zipfile
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import requests
from dotenv import load_dotenv
from minio import Minio

from config import Config
from dates import date_range
from pipeline_io import make_s3, make_session, object_exists

TABLES = {
    "gtfs_agency": "agency.txt",
    "gtfs_calendar": "calendar.txt",
    "gtfs_routes": "routes.txt",
    "gtfs_stops": "stops.txt",
    "gtfs_trips": "trips.txt",
    "gtfs_stop_times": "stop_times.txt",
}
DEFAULT_ARCHIVE_URL = "https://openbus-stride-public.s3.eu-west-1.amazonaws.com/gtfs_archive"
DEFAULT_LOOKBACK_DAYS = 1
DUCKDB_MEMORY_LIMIT = "4GB"

logger = logging.getLogger("databus")


def download_file(session: requests.Session, url: str, path: Path) -> None:
    with session.get(url, stream=True, timeout=(30, 300)) as response:
        response.raise_for_status()
        with path.open("wb") as output:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    output.write(chunk)


def extract_files(zip_path: Path, output_dir: Path) -> None:
    with zipfile.ZipFile(zip_path) as archive:
        for name in archive.namelist():
            if name in TABLES.values():
                archive.extract(name, path=output_dir)


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _csv(path: Path) -> str:
    return f"read_csv_auto({_sql_literal(str(path))}, header=true)"


def _time_sql(column: str, day_sql: str) -> str:
    return f"""timezone(
        'Asia/Jerusalem',
        CAST({day_sql} AS TIMESTAMP)
        + CAST(split_part({column}, ':', 1) AS INTEGER) * INTERVAL 1 HOUR
        + CAST(split_part({column}, ':', 2) AS INTEGER) * INTERVAL 1 MINUTE
        + CAST(split_part({column}, ':', 3) AS INTEGER) * INTERVAL 1 SECOND
    )"""


def _copy(connection: duckdb.DuckDBPyConnection, query: str, path: Path) -> None:
    connection.execute(
        f"COPY ({query}) TO {_sql_literal(str(path))} (FORMAT PARQUET, COMPRESSION ZSTD)"
    )


def build_day_files(
    session: requests.Session,
    config: Config,
    day: date,
    output_dir: Path,
) -> None:
    day_sql = f"DATE '{day.isoformat()}'"
    archive_path = f"{config.archive_url}/{day:%Y/%m/%d}/israel-public-transportation.zip"

    with TemporaryDirectory(prefix=f"databus-gtfs-{day}-") as work_dir_name:
        work_dir = Path(work_dir_name)
        zip_path = work_dir / "israel-public-transportation.zip"
        download_file(session, archive_path, zip_path)
        extract_files(zip_path, work_dir)

        connection = duckdb.connect()
        try:
            connection.execute(f"SET memory_limit = {_sql_literal(DUCKDB_MEMORY_LIMIT)}")
            connection.execute(f"SET temp_directory = {_sql_literal(str(work_dir / 'duckdb'))}")

            queries = {
                "gtfs_agency": f"""
                    select
                        cast(agency_id as bigint) as agency_id,
                        cast(agency_name as varchar) as agency_name,
                        cast(agency_url as varchar) as agency_url,
                        cast(agency_timezone as varchar) as agency_timezone,
                        cast(agency_lang as varchar) as agency_lang,
                        cast(agency_phone as varchar) as agency_phone,
                        cast(agency_fare_url as varchar) as agency_fare_url,
                        {day_sql} as date
                    from {_csv(work_dir / "agency.txt")}
                """,
                "gtfs_calendar": f"""
                    select
                        cast(service_id as bigint) as service_id,
                        cast(sunday as tinyint) as sunday,
                        cast(monday as tinyint) as monday,
                        cast(tuesday as tinyint) as tuesday,
                        cast(wednesday as tinyint) as wednesday,
                        cast(thursday as tinyint) as thursday,
                        cast(friday as tinyint) as friday,
                        cast(saturday as tinyint) as saturday,
                        strptime(cast(start_date as varchar), '%Y%m%d')::DATE as start_date,
                        strptime(cast(end_date as varchar), '%Y%m%d')::DATE as end_date,
                        {day_sql} as date
                    from {_csv(work_dir / "calendar.txt")}
                """,
                "gtfs_routes": f"""
                    select
                        cast(route_id as bigint) as route_id,
                        cast(agency_id as bigint) as agency_id,
                        cast(route_short_name as varchar) as route_short_name,
                        cast(route_long_name as varchar) as route_long_name,
                        cast(route_desc as varchar) as route_desc,
                        cast(route_type as bigint) as route_type,
                        cast(route_color as varchar) as route_color,
                        {day_sql} as date
                    from {_csv(work_dir / "routes.txt")}
                """,
                "gtfs_stops": f"""
                    select
                        cast(stop_id as bigint) as stop_id,
                        cast(stop_code as bigint) as stop_code,
                        cast(stop_name as varchar) as stop_name,
                        cast(stop_desc as varchar) as stop_desc,
                        cast(stop_lat as double) as stop_lat,
                        cast(stop_lon as double) as stop_lon,
                        cast(location_type as bigint) as location_type,
                        cast(parent_station as varchar) as parent_station,
                        cast(zone_id as bigint) as zone_id,
                        {day_sql} as date
                    from {_csv(work_dir / "stops.txt")}
                """,
                "gtfs_trips": f"""
                    select
                        cast(route_id as bigint) as route_id,
                        cast(service_id as bigint) as service_id,
                        cast(trip_id as varchar) as trip_id,
                        cast(trip_headsign as varchar) as trip_headsign,
                        cast(direction_id as bigint) as direction_id,
                        cast(shape_id as bigint) as shape_id,
                        cast(wheelchair_accessible as bigint) as wheelchair_accessible,
                        {day_sql} as date
                    from {_csv(work_dir / "trips.txt")}
                """,
                "gtfs_stop_times": f"""
                    select
                        cast(trip_id as varchar) as trip_id,
                        {_time_sql("arrival_time", day_sql)} as arrival_time,
                        {_time_sql("departure_time", day_sql)} as departure_time,
                        cast(stop_id as bigint) as stop_id,
                        cast(stop_sequence as bigint) as stop_sequence,
                        cast(pickup_type as bigint) as pickup_type,
                        cast(drop_off_type as bigint) as drop_off_type,
                        try_cast(shape_dist_traveled as integer) as shape_dist_traveled,
                        {day_sql} as date
                    from {_csv(work_dir / "stop_times.txt")}
                """,
            }
            for table in TABLES:
                _copy(
                    connection,
                    queries[table],
                    output_dir / f"{table}.parquet",
                )
        finally:
            connection.close()


def load_day(
    session: requests.Session,
    s3: Minio,
    config: Config,
    day: date,
    *,
    overwrite: bool,
) -> None:
    keys = {table: f"{table}/{day:%Y/%m/%d}.parquet" for table in TABLES}
    exists = {table: object_exists(s3, config.bucket, key) for table, key in keys.items()}
    if not overwrite and all(exists.values()):
        logger.info("%s: all GTFS tables already loaded; skipping", day)
        return

    with TemporaryDirectory(prefix=f"databus-gtfs-out-{day}-") as output_dir_name:
        output_dir = Path(output_dir_name)
        build_day_files(session, config, day, output_dir)
        for table in TABLES:
            if exists[table] and not overwrite:
                logger.info("s3://%s/%s: already uploaded; skipping", config.bucket, keys[table])
                continue
            s3.fput_object(
                config.bucket,
                keys[table],
                str(output_dir / f"{table}.parquet"),
                content_type="application/vnd.apache.parquet",
            )
            logger.info("s3://%s/%s: uploaded", config.bucket, keys[table])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load daily GTFS archive snapshots into s3://<bucket>/<table>/YYYY/MM/DD.parquet"
    )
    parser.add_argument("--from", dest="start", type=date.fromisoformat, help="first day")
    parser.add_argument("--to", dest="end", type=date.fromisoformat, help="last day")
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="reprocess days that already exist in S3",
    )
    args = parser.parse_args()
    if (args.start is None) != (args.end is None):
        parser.error("--from and --to must be used together")
    if args.start is not None and args.start > args.end:
        parser.error("--from must be earlier than or equal to --to")
    return args


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args()
    if args.start is None:
        end = datetime.now(UTC).date() - timedelta(days=1)
        start = end - timedelta(days=DEFAULT_LOOKBACK_DAYS - 1)
    else:
        start, end = args.start, args.end
    config = Config.from_env("GTFS_ARCHIVE_URL", DEFAULT_ARCHIVE_URL)
    session = make_session()
    s3 = make_s3(config.endpoint, config.region)

    logger.info("processing %s through %s", start, end)
    for day in date_range(start, end):
        load_day(session, s3, config, day, overwrite=args.overwrite)


if __name__ == "__main__":
    main()
