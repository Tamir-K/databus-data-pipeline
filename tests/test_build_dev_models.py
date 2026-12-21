import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import build_dev_models


@pytest.fixture(autouse=True)
def isolate_environment(monkeypatch):
    monkeypatch.delenv("S3_ENDPOINT", raising=False)
    monkeypatch.setattr(build_dev_models, "load_dotenv", lambda path: None)


@pytest.mark.parametrize("target_args", [[], ["--target", "dev"]])
def test_builds_all_dates_inclusive(monkeypatch, target_args):
    calls = []

    def run(command, *, cwd, env, check):
        assert cwd == build_dev_models.PROJECT_ROOT / "dbt"
        assert command[:2] == ["dbt", "build"]
        assert command[command.index("--target") + 1] == "dev"
        assert "--full-refresh" not in command
        calls.append(json.loads(command[command.index("--vars") + 1])["build_date"])
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(build_dev_models.subprocess, "run", run)
    assert build_dev_models.main(["--from", "2026-12-31", "--to", "2027-01-01", *target_args]) == 0
    assert calls == ["2026-12-31", "2027-01-01"]


@pytest.mark.parametrize(
    "args",
    [
        ["--from", "2026-12-01"],
        ["--from", "2026-12-03", "--to", "2026-12-01"],
        ["--from", "20261201", "--to", "2026-12-03"],
        ["--from", "2026-12-01", "--to", "2026-12-03", "--target", "prod"],
    ],
)
def test_invalid_range_starts_no_build(monkeypatch, args):
    def run(*args, **kwargs):
        pytest.fail("dbt started for invalid input")

    monkeypatch.setattr(build_dev_models.subprocess, "run", run)
    with pytest.raises(SystemExit) as failure:
        build_dev_models.main(args)
    assert failure.value.code == 2


def test_failed_build_stops_range(monkeypatch, capsys):
    calls = []

    def run(command, **kwargs):
        calls.append(json.loads(command[-1])["build_date"])
        return SimpleNamespace(returncode=2 if len(calls) == 2 else 0)

    monkeypatch.setattr(build_dev_models.subprocess, "run", run)
    assert build_dev_models.main(["--from", "2026-12-01", "--to", "2026-12-03"]) == 2
    assert calls == ["2026-12-01", "2026-12-02"]
    assert "Build failed for 2026-12-02 with exit code 2" in capsys.readouterr().out


def test_dev_reads_minio_inputs_from_temporary_directory(monkeypatch):
    downloads = []

    def download(bucket, key, destination):
        assert bucket == "local"
        downloads.append(key)
        Path(destination).write_bytes(b"fixture")

    def run(command, *, cwd, env, check):
        inputs = Path(env["DATA_ROOT"])
        for dataset in (*build_dev_models.GTFS_TABLES, build_dev_models.SIRI_DATASET):
            assert (inputs / dataset / "2026/12/15.parquet").read_bytes() == b"fixture"
        return SimpleNamespace(returncode=0)

    monkeypatch.setenv("S3_ENDPOINT", "http://localhost:9000")
    monkeypatch.setenv("DATA_ROOT", "s3://local/input")
    monkeypatch.setattr(
        build_dev_models, "make_s3", lambda *args: SimpleNamespace(fget_object=download)
    )
    monkeypatch.setattr(build_dev_models.subprocess, "run", run)
    assert build_dev_models.main(["--from", "2026-12-15", "--to", "2026-12-15"]) == 0
    assert len(downloads) == 7
    assert all(key.startswith("input/") for key in downloads)
