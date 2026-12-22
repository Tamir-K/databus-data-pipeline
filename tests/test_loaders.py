import shutil
import zipfile
from datetime import date
from pathlib import Path

import duckdb

import load_gtfs
import load_siri


def test_siri_parse_and_dedupe(tmp_path: Path) -> None:
    visit = {
        "RecordedAtTime": "2026-12-01T10:00:00+02:00",
        "MonitoredVehicleJourney": {
            "LineRef": "1",
            "FramedVehicleJourneyRef": {
                "DataFrameRef": "2026-12-01",
                "DatedVehicleJourneyRef": "j1",
            },
            "OperatorRef": "3",
            "OriginAimedDepartureTime": "2026-12-01T09:50:00+02:00",
            "VehicleLocation": {"Longitude": "34.78", "Latitude": "32.08"},
            "Bearing": "90",
            "Velocity": "40",
            "VehicleRef": "v1",
            "MonitoredCall": {
                "StopPointRef": "s1",
                "Order": "1",
                "DistanceFromStop": "0",
            },
        },
    }
    feed = {"Siri": {"ServiceDelivery": {"StopMonitoringDelivery": {"MonitoredStopVisit": visit}}}}

    connection = duckdb.connect()
    try:
        load_siri.create_snapshot_table(connection)
        appender = connection.appender("snapshots")
        for snapshot_id in ["2026/12/01/08/01", "2026/12/01/08/00"]:
            rows = load_siri.parse_snapshot(feed, snapshot_id)
            load_siri.write_snapshot_rows(appender, rows)
        appender.flush()
        out = tmp_path / "day.parquet"
        assert load_siri.dedupe_to_parquet(connection, out) == 1
    finally:
        connection.close()

    rows = duckdb.sql(f"SELECT siri_snapshot_id, recorded_at_time FROM '{out}'").fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "2026/12/01/08/00"
    assert rows[0][1].tzinfo is not None


def test_gtfs_build_day_files(tmp_path: Path, monkeypatch) -> None:
    zip_path = tmp_path / "gtfs.zip"
    files = {
        "agency.txt": (
            "agency_id,agency_name,agency_url,agency_timezone,"
            "agency_lang,agency_phone,agency_fare_url\n"
            "3,Egged,https://egged.co.il,Asia/Jerusalem,he,,\n"
        ),
        "calendar.txt": (
            "service_id,sunday,monday,tuesday,wednesday,thursday,friday,"
            "saturday,start_date,end_date\n10,1,1,1,1,1,0,0,20261201,20261231\n"
        ),
        "routes.txt": (
            "route_id,agency_id,route_short_name,route_long_name,"
            "route_desc,route_type,route_color\n1,3,5,Line 5,,3,\n"
        ),
        "stops.txt": (
            "stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,"
            "location_type,parent_station,zone_id\n100,1000,Central,,32.0,34.7,0,,1\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign,direction_id,"
            "shape_id,wheelchair_accessible\n1,10,t1,Center,0,1,1\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence,"
            "pickup_type,drop_off_type,shape_dist_traveled\nt1,25:10:00,25:10:00,100,1,0,0,0\n"
        ),
    }
    with zipfile.ZipFile(zip_path, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)

    monkeypatch.setattr(
        load_gtfs,
        "download_file",
        lambda _session, _url, dest: shutil.copy(zip_path, dest),
    )
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    monkeypatch.setenv("S3_BUCKET", "test-bucket")

    config = load_gtfs.Config.from_env("GTFS_ARCHIVE_URL", load_gtfs.DEFAULT_ARCHIVE_URL)
    load_gtfs.build_day_files(None, config, date(2026, 12, 1), out_dir)

    for table in load_gtfs.TABLES:
        assert (out_dir / f"{table}.parquet").exists()


def test_sorted_siri_write(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABUS_SORT_PARQUET", "1")
    path = tmp_path / "sorted.parquet"
    with duckdb.connect() as db:
        db.execute("SET TimeZone='Asia/Kathmandu'")
        load_siri.create_snapshot_table(db)
        db.execute("""INSERT INTO snapshots (siri_snapshot_id, recorded_at_time, operator_ref)
            VALUES ('b','2026-01-01 00:50:00+00','1'),
                   ('a','2026-01-01 00:50:00+00','1'),
                   ('c','2026-01-01 00:05:00+00','2'),
                   ('d','2026-01-01 01:01:00+00','0')""")
        assert load_siri.dedupe_to_parquet(db, path) == 3
        assert db.execute(
            "SELECT siri_snapshot_id FROM read_parquet(?)", [str(path)]
        ).fetchall() == [("a",), ("c",), ("d",)]
