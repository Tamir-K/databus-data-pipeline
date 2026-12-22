"""Load SIRI stop-monitoring snapshots into daily Parquet files on S3.

The archive is read from the Open Bus SIRI requester. Each day is deduplicated
across snapshots, keeping the first snapshot that observed a given state, and
written to:

    s3://<bucket>/siri_vehicle_location/YYYY/MM/DD.parquet

Usage:
    uv run load_siri.py
    uv run load_siri.py --from 2026-12-01 --to 2026-12-07
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import UTC, date, datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urljoin

import brotli
import duckdb
import requests
from dotenv import load_dotenv
from minio import Minio

from config import Config
from dates import date_range
from pipeline_io import make_s3, make_session, object_exists

DATASET = "siri_vehicle_location"
DEFAULT_ARCHIVE_URL = "https://open-bus-siri-requester.hasadna.org.il"
DEFAULT_LOOKBACK_DAYS = 8
DUCKDB_MEMORY_LIMIT = "4GB"
SIRI_HOUR_ORDER = (
    "date_trunc('hour', recorded_at_time AT TIME ZONE 'UTC'), "
    "operator_ref, line_ref, data_frame_ref, dated_vehicle_journey_ref, recorded_at_time"
)

COLUMNS = [
    "siri_snapshot_id",
    "recorded_at_time",
    "line_ref",
    "data_frame_ref",
    "dated_vehicle_journey_ref",
    "operator_ref",
    "origin_aimed_departure_time",
    "vehicle_location_longitude",
    "vehicle_location_latitude",
    "bearing",
    "velocity",
    "vehicle_ref",
    "stop_point_ref",
    "stop_order",
    "distance_from_stop",
]
TIMESTAMP_COLUMNS = ("recorded_at_time", "origin_aimed_departure_time")
STRING_COLUMNS = [column for column in COLUMNS if column not in TIMESTAMP_COLUMNS]
DEDUPE_COLUMNS = [column for column in COLUMNS if column != "siri_snapshot_id"]

logger = logging.getLogger("databus")


class Links(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag != "a":
            return
        href = dict(attrs).get("href")
        if href:
            self.hrefs.append(href)


def _text(value: object) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) else str(value)


def _as_list(value: object) -> list:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def list_links(
    session: requests.Session, folder_url: str, *, allow_missing: bool = False
) -> list[str]:
    response = session.get(folder_url, timeout=30)
    if allow_missing and response.status_code == 404:
        return []
    response.raise_for_status()

    parser = Links()
    parser.feed(response.text)
    return [urljoin(folder_url, href) for href in parser.hrefs]


def iter_hours(session: requests.Session, archive_url: str, day: date) -> list[tuple[str, str]]:
    day_url = f"{archive_url}/{day:%Y/%m/%d}/"
    hours: list[tuple[str, str]] = []
    for url in list_links(session, day_url, allow_missing=True):
        if not url.startswith(day_url) or not url.endswith("/"):
            continue
        name = url[len(day_url) :].rstrip("/")
        if "/" in name:
            continue
        if name.isdigit() and 0 <= int(name) <= 23:
            hours.append((f"{int(name):02d}", url))
    return sorted(hours)


def iter_snapshots(session: requests.Session, archive_url: str, day: date) -> list[tuple[str, str]]:
    snapshots: list[tuple[str, str]] = []
    for hour, hour_url in iter_hours(session, archive_url, day):
        for url in list_links(session, hour_url, allow_missing=True):
            if not url.startswith(hour_url):
                continue
            filename = url[len(hour_url) :]
            if "/" in filename or not filename.endswith(".br"):
                continue
            minute = filename[: -len(".br")]
            if minute.isdigit():
                snapshot_id = f"{day:%Y/%m/%d}/{hour}/{int(minute):02d}"
                snapshots.append((snapshot_id, url))
    return sorted(snapshots)


def fetch_snapshot(session: requests.Session, url: str) -> dict:
    response = session.get(url, timeout=60)
    response.raise_for_status()
    try:
        return json.loads(brotli.decompress(response.content))
    except (brotli.error, json.JSONDecodeError) as error:
        raise RuntimeError(f"Failed to decode SIRI snapshot {url}") from error


def parse_snapshot(feed: dict, snapshot_id: str) -> list[dict[str, str | None]]:
    service = feed.get("Siri", {}).get("ServiceDelivery") or {}
    rows: list[dict[str, str | None]] = []

    for delivery in _as_list(service.get("StopMonitoringDelivery")):
        for visit in _as_list(delivery.get("MonitoredStopVisit")):
            journey = visit.get("MonitoredVehicleJourney") or {}
            framed_ref = journey.get("FramedVehicleJourneyRef") or {}
            location = journey.get("VehicleLocation") or {}
            call = journey.get("MonitoredCall") or {}

            rows.append(
                {
                    "siri_snapshot_id": snapshot_id,
                    "recorded_at_time": _text(visit.get("RecordedAtTime")),
                    "line_ref": _text(journey.get("LineRef")),
                    "data_frame_ref": _text(framed_ref.get("DataFrameRef")),
                    "dated_vehicle_journey_ref": _text(framed_ref.get("DatedVehicleJourneyRef")),
                    "operator_ref": _text(journey.get("OperatorRef")),
                    "origin_aimed_departure_time": _text(journey.get("OriginAimedDepartureTime")),
                    "vehicle_location_longitude": _text(location.get("Longitude")),
                    "vehicle_location_latitude": _text(location.get("Latitude")),
                    "bearing": _text(journey.get("Bearing")),
                    "velocity": _text(journey.get("Velocity")),
                    "vehicle_ref": _text(journey.get("VehicleRef")),
                    "stop_point_ref": _text(call.get("StopPointRef")),
                    "stop_order": _text(call.get("Order")),
                    "distance_from_stop": _text(call.get("DistanceFromStop")),
                }
            )

    return rows


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def create_snapshot_table(connection: duckdb.DuckDBPyConnection) -> None:
    cols_def = ", ".join(
        f'"{c}" {"TIMESTAMPTZ" if c in TIMESTAMP_COLUMNS else "VARCHAR"}' for c in COLUMNS
    )
    connection.execute(f"CREATE TABLE snapshots ({cols_def})")


def write_snapshot_rows(appender: duckdb.Appender, rows: list[dict[str, str | None]]) -> None:
    if rows:
        appender.append_rows([tuple(row[c] for c in COLUMNS) for row in rows])


def dedupe_to_parquet(connection: duckdb.DuckDBPyConnection, output_path: Path) -> int:
    order = f"ORDER BY {SIRI_HOUR_ORDER}" if os.getenv("DATABUS_SORT_PARQUET") == "1" else ""
    group_by = ", ".join(f'"{column}"' for column in DEDUPE_COLUMNS)
    select_columns = ", ".join(
        ['min("siri_snapshot_id") AS "siri_snapshot_id"']
        + [f'"{column}"' for column in DEDUPE_COLUMNS]
    )
    connection.execute(
        f"""
        COPY (
            SELECT {select_columns}
            FROM snapshots
            GROUP BY {group_by}
            {order}
        )
        TO {_sql_literal(str(output_path))}
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )
    row_count = connection.execute(
        f"SELECT count(*) FROM read_parquet({_sql_literal(str(output_path))})"
    ).fetchone()
    return int(row_count[0]) if row_count else 0


def build_day_parquet(
    session: requests.Session, config: Config, day: date, output_path: Path
) -> int | None:
    snapshots = iter_snapshots(session, config.archive_url, day)
    if not snapshots:
        logger.warning("%s: no snapshots found", day)
        return None

    with TemporaryDirectory(prefix=f"databus-{day}-") as temp_dir:
        connection = duckdb.connect()
        try:
            connection.execute(f"SET memory_limit = {_sql_literal(DUCKDB_MEMORY_LIMIT)}")
            connection.execute(f"SET temp_directory = {_sql_literal(temp_dir)}")
            create_snapshot_table(connection)
            appender = connection.appender("snapshots")
            wrote_rows = False

            for snapshot_id, url in snapshots:
                rows = parse_snapshot(fetch_snapshot(session, url), snapshot_id)
                if not rows:
                    continue
                write_snapshot_rows(appender, rows)
                wrote_rows = True

            if not wrote_rows:
                logger.warning("%s: snapshots contained no visits", day)
                return None

            appender.flush()
            return dedupe_to_parquet(connection, output_path)
        finally:
            connection.close()


def load_day(
    session: requests.Session,
    s3: Minio,
    config: Config,
    day: date,
    *,
    overwrite: bool,
) -> bool:
    key = f"{DATASET}/{day:%Y/%m/%d}.parquet"
    if not overwrite and object_exists(s3, config.bucket, key):
        logger.info("s3://%s/%s: already loaded; skipping", config.bucket, key)
        return False

    with TemporaryDirectory(prefix=f"databus-out-{day}-") as output_dir:
        output_path = Path(output_dir) / "day.parquet"
        row_count = build_day_parquet(session, config, day, output_path)
        if row_count is None:
            return False

        s3.fput_object(
            config.bucket,
            key,
            str(output_path),
            content_type="application/vnd.apache.parquet",
        )
        logger.info("s3://%s/%s: uploaded %d rows", config.bucket, key, row_count)
        return True


def parse_date(value: str) -> date:
    return date.fromisoformat(value)


def resolve_range(args: argparse.Namespace) -> tuple[date, date]:
    if (args.start is None) != (args.end is None):
        raise SystemExit("--from and --to must be used together")
    if args.start is None:
        end = datetime.now(UTC).date() - timedelta(days=1)
        start = end - timedelta(days=args.lookback - 1)
    else:
        start, end = args.start, args.end
    if start > end:
        raise SystemExit("--from must be earlier than or equal to --to")
    return start, end


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Load SIRI stop-monitoring snapshots into "
            "s3://<bucket>/siri_vehicle_location/YYYY/MM/DD.parquet"
        )
    )
    parser.add_argument("--from", dest="start", type=parse_date, help="first day (inclusive)")
    parser.add_argument("--to", dest="end", type=parse_date, help="last day (inclusive)")
    parser.add_argument(
        "--lookback",
        type=int,
        default=DEFAULT_LOOKBACK_DAYS,
        help=f"days to process when --from/--to are omitted (default: {DEFAULT_LOOKBACK_DAYS})",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="reprocess days that already exist in S3",
    )
    args = parser.parse_args()
    if args.lookback < 1:
        parser.error("--lookback must be at least 1")
    return args


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args()
    start, end = resolve_range(args)
    config = Config.from_env("SIRI_ARCHIVE_URL", DEFAULT_ARCHIVE_URL)
    session = make_session(identity_encoding=True)
    s3 = make_s3(config.endpoint, config.region)

    logger.info("processing %s through %s", start, end)
    for day in date_range(start, end):
        load_day(session, s3, config, day, overwrite=args.overwrite)


if __name__ == "__main__":
    main()
