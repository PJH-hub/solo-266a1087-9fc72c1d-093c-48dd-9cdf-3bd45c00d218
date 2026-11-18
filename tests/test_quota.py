from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import storage
from app.config import Config, parse_byte_size
from app.main import create_app

from tests.test_api import csv_bytes, download_users, make_config, upload, wait_task

# ------------------------------------------------------------------ helpers


def table_rows(n: int, user: str = "alice") -> list[tuple[str, str, str]]:
    return [
        (user, f"/p{i}", f"2026-11-01T10:{i % 60:02d}:00Z") for i in range(n)
    ]


def parquet_size(tmp_path: Path, rows) -> int:
    """Size one upload of ``rows`` will occupy as a part file."""
    from app.main import parse_csv

    table, _, _ = parse_csv(csv_bytes(rows))
    return len(storage.table_bytes(table))


def part_files(tmp_path: Path) -> list[Path]:
    return sorted((tmp_path / "data").rglob("part-*.parquet"))


def usage(client: TestClient, date: str) -> dict:
    r = client.get(f"/usage/{date}")
    assert r.status_code == 200, r.text
    return r.json()


def disk_usage(tmp_path: Path, service) -> int:
    return sum(
        (tmp_path / "data" / row["path"]).stat().st_size
        for row in service.store.query(
            "SELECT path FROM files WHERE status IN ('active','obsolete')"
        )
    )


# -------------------------------------------------------------------- tests


def test_no_limit_preserves_unlimited_upload_and_download(tmp_path):
    with TestClient(create_app(make_config(tmp_path))) as client:
        for _ in range(3):
            r = upload(client, "2026-11-01", table_rows(5))
            assert r.status_code == 200, r.text
            assert r.json()["stored"] == 5
        assert len(part_files(tmp_path)) == 3
        assert download_users(client, "2026-11-01") == {"alice"}

        body = usage(client, "2026-11-01")
        assert body["limit_bytes"] is None
        assert body["available_bytes"] is None
        assert body["used_bytes"] > 0
        assert client.get("/usage").json()[0]["date"] == "2026-11-01"


def test_uploads_are_rejected_as_a_whole_over_the_limit(tmp_path):
    rows = table_rows(20)
    size = parquet_size(tmp_path, rows)
    limit = size * 2  # room for exactly two parts
    with TestClient(create_app(make_config(tmp_path, daily_limit=limit))) as client:
        r1 = upload(client, "2026-11-01", rows)
        r2 = upload(client, "2026-11-01", rows)
        assert r1.status_code == r2.status_code == 200
        used_before = usage(client, "2026-11-01")["used_bytes"]
        files_before = len(part_files(tmp_path))
        rows_before = client.get("/dates").json()[0]["rows"]

        r3 = upload(client, "2026-11-01", rows)
        assert r3.status_code == 413, r3.text
        body = r3.json()
        assert body["error"] == "daily_quota_exceeded"
        assert body["limit_bytes"] == limit
        assert body["requested_bytes"] == size
        assert body["used_bytes"] == used_before

        # no file, no state record, no rows: the batch was rejected entirely
        assert len(part_files(tmp_path)) == files_before
        assert usage(client, "2026-11-01")["used_bytes"] == used_before
        assert usage(client, "2026-11-01")["file_count"] == files_before
        assert client.get("/dates").json()[0]["rows"] == rows_before
        assert download_users(client, "2026-11-01") == {"alice"}

        # other days are unaffected by the exhausted budget
        assert upload(client, "2026-11-02", rows).status_code == 200


def test_limit_is_measured_in_parquet_bytes_not_csv_bytes(tmp_path):
    """A CSV far larger than the limit still fits if its Parquet output does."""
    rows = table_rows(400)
    size = parquet_size(tmp_path, rows)
    csv_size = len(csv_bytes(rows))
    assert csv_size > size
    with TestClient(create_app(make_config(tmp_path, daily_limit=size))) as client:
        r = upload(client, "2026-11-01", rows)
        assert r.status_code == 200, r.text
        assert usage(client, "2026-11-01")["used_bytes"] == size


def test_concurrent_uploads_cannot_share_leftover_bytes(tmp_path):
    rows = table_rows(20)
    size = parquet_size(tmp_path, rows)
    limit = size * 3  # exactly three parts fit
    config = make_config(tmp_path, daily_limit=limit)
    app = create_app(config)
    with TestClient(app) as client:
        service = app.state.service
        gate = threading.Event()
        results: list[int] = []
        workers = 8

        # every request passes the same point before any of them commits
        original = service._commit_part

        def gated(date, table):
            gate.wait(10)
            return original(date, table)

        service._commit_part = gated
        threads = []
        for _ in range(workers):
            t = threading.Thread(
                target=lambda: results.append(
                    upload(client, "2026-11-01", rows).status_code
                )
            )
            threads.append(t)
            t.start()
        gate.set()
        for t in threads:
            t.join(30)

        # exactly three succeeded, and the budget was never overspent
        assert sorted(results).count(200) == 3, results
        assert sorted(results).count(413) == workers - 3, results
        assert len(part_files(tmp_path)) == 3
        assert usage(client, "2026-11-01")["used_bytes"] <= limit
        assert disk_usage(tmp_path, service) <= limit


def test_erasure_rewrites_ignore_the_budget(tmp_path):
    rows = table_rows(30)
    size = parquet_size(tmp_path, rows)
    # a day filled to the brim; any rewrite that "re-checked" the budget along
    # with the still-present old file would be refused
    config = make_config(tmp_path, daily_limit=size)
    with TestClient(create_app(config)) as client:
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert upload(
            client, "2026-11-02", [("bob", "/b", "2026-11-02T00:00:00Z")]
        ).status_code == 200
        r = upload(client, "2026-11-01", [])
        # erasing alice rewrites 2026-11-01 although the day is full
        task_id = client.post("/erasure", json={"user_id": "alice"}).json()["task_id"]
        status = wait_task(client, task_id)
        assert status["status"] == "completed"
        assert client.get("/dates/2026-11-01/download").status_code == 404
        assert usage(client, "2026-11-01")["used_bytes"] == 0
        assert usage(client, "2026-11-01")["file_count"] == 0
        # the budget is available again
        assert upload(client, "2026-11-01", rows).status_code == 200


def test_retired_files_count_until_physically_deleted(tmp_path, monkeypatch):
    small = [("alice", "/a", "2026-11-01T00:00:00Z"), ("bob", "/b", "2026-11-01T00:01:00Z")]
    size = parquet_size(tmp_path, small)
    limit = size * 3
    with TestClient(create_app(make_config(tmp_path, daily_limit=limit))) as client:
        upload(client, "2026-11-01", small)
        service = client.app.state.service
        # intercept the erasure rewrite: the old file is retired but its
        # physical deletion is skipped for now
        real_delete = storage.delete_file
        retired = []

        def staged_delete(data_dir, rel_path):
            if "part-" in rel_path:
                retired.append(rel_path)
                return False  # pretend the file could not be removed
            return real_delete(data_dir, rel_path)

        monkeypatch.setattr(storage, "delete_file", staged_delete)
        task_id = client.post("/erasure", json={"user_id": "alice"}).json()["task_id"]

        deadline = time.time() + 10
        while time.time() < deadline and not retired:
            time.sleep(0.02)
        assert retired, "rewrite never ran"
        monkeypatch.undo()

        # old + new file both exist and are both charged to the day
        body = usage(client, "2026-11-01")
        assert body["retired_files"] >= 1
        assert body["active_files"] >= 1
        assert body["used_bytes"] == body["active_bytes"] + body["retired_bytes"]
        assert body["used_bytes"] == disk_usage(tmp_path, service)

        # a failed deletion keeps the task retrying rather than silently
        # releasing the bytes
        status = client.get(f"/erasure/{task_id}").json()
        assert status["status"] in ("failed", "processing", "pending")

        wait_task(client, task_id)
        body = usage(client, "2026-11-01")
        assert body["retired_files"] == 0
        assert body["used_bytes"] == disk_usage(tmp_path, service)
        assert body["used_bytes"] < size  # bob's row only


def test_write_failure_leaves_no_record_or_file(tmp_path, monkeypatch):
    rows = table_rows(10)
    size = parquet_size(tmp_path, rows)
    limit = size * 2
    app = create_app(make_config(tmp_path, daily_limit=limit))
    with TestClient(app, raise_server_exceptions=False) as client:
        service = app.state.service

        def boom(*args, **kwargs):
            raise OSError("disk full")

        monkeypatch.setattr(storage, "write_table_atomic", boom)
        r = upload(client, "2026-11-01", rows)
        assert r.status_code == 500
        monkeypatch.undo()

        assert part_files(tmp_path) == []
        assert usage(client, "2026-11-01")["used_bytes"] == 0
        assert usage(client, "2026-11-01")["reserved_bytes"] == 0
        assert service.store.query("SELECT * FROM files") == []
        # the reservation was released: the full budget is still usable
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert upload(client, "2026-11-01", rows).status_code == 413
        assert usage(client, "2026-11-01")["used_bytes"] == size * 2


def test_registration_failure_removes_file_and_releases_budget(tmp_path, monkeypatch):
    rows = table_rows(10)
    size = parquet_size(tmp_path, rows)
    limit = size * 2
    app = create_app(make_config(tmp_path, daily_limit=limit))
    with TestClient(app, raise_server_exceptions=False) as client:
        service = app.state.service

        def bad_record(*args, **kwargs):
            raise RuntimeError("state write failed")

        monkeypatch.setattr(service.store, "record_upload", bad_record)
        r = upload(client, "2026-11-01", rows)
        assert r.status_code == 500
        monkeypatch.undo()

        assert part_files(tmp_path) == []
        assert service.store.query("SELECT * FROM files") == []
        assert usage(client, "2026-11-01")["used_bytes"] == 0
        assert usage(client, "2026-11-01")["reserved_bytes"] == 0
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert usage(client, "2026-11-01")["used_bytes"] == size * 2


def test_usage_matches_registered_files_after_restart(tmp_path):
    rows = table_rows(15)
    size = parquet_size(tmp_path, rows)
    limit = size * 4
    config = make_config(tmp_path, daily_limit=limit)
    with TestClient(create_app(config)) as client:
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert upload(client, "2026-11-01", rows).status_code == 200
        before = usage(client, "2026-11-01")

    with TestClient(create_app(config)) as client:
        after = usage(client, "2026-11-01")
        assert after["used_bytes"] == before["used_bytes"] == size * 2
        assert after["active_files"] == 2
        assert after["reserved_bytes"] == 0
        assert after["used_bytes"] == sum(p.stat().st_size for p in part_files(tmp_path))
        # the budget still admits exactly two more parts
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert upload(client, "2026-11-01", rows).status_code == 413


def test_restart_finishes_interrupted_retirement(tmp_path, monkeypatch):
    rows = [("alice", "/a", "2026-11-01T00:00:00Z"), ("bob", "/b", "2026-11-01T00:01:00Z")]
    size = parquet_size(tmp_path, rows)
    limit = size  # only one file fits per day
    config = make_config(tmp_path, daily_limit=limit)
    app1 = create_app(config)
    with TestClient(app1) as client:
        upload(client, "2026-11-01", rows)
        service = client.app.state.service
        service.worker.stop(timeout=2)

        # simulate a crash between "old file retired" and "old file removed"
        old = part_files(tmp_path)[0]
        file_id = old.name[len("part-"):-len(".parquet")]
        service.store.mark_file_obsolete(file_id)
        service.store.record_delete_only("no-such-task", file_id)

    assert old.exists()

    # while the deletion cannot be completed the file keeps charging the day
    real_delete = storage.delete_file

    def cannot_delete(data_dir, rel_path):
        if (tmp_path / "data" / rel_path) == old:
            return False
        return real_delete(data_dir, rel_path)

    monkeypatch.setattr(storage, "delete_file", cannot_delete)
    with TestClient(create_app(config)) as client:
        body = usage(client, "2026-11-01")
        assert body["used_bytes"] == size
        assert body["retired_files"] == 1
        assert body["active_files"] == 0
        assert upload(client, "2026-11-01", rows).status_code == 413
    assert old.exists()
    monkeypatch.undo()

    # the next restart completes the interrupted deletion and frees the bytes
    with TestClient(create_app(config)) as client:
        body = usage(client, "2026-11-01")
        assert body["used_bytes"] == 0
        assert body["active_files"] == 0
        assert body["retired_files"] == 0
        assert upload(client, "2026-11-01", rows).status_code == 200
    assert not old.exists()


def test_cross_date_usage_isolation(tmp_path):
    rows = table_rows(10)
    size = parquet_size(tmp_path, rows)
    with TestClient(create_app(make_config(tmp_path, daily_limit=size))) as client:
        assert upload(client, "2026-11-01", rows).status_code == 200
        assert upload(client, "2026-11-02", rows).status_code == 200
        assert upload(client, "2026-11-01", rows).status_code == 413
        assert upload(client, "2026-11-02", rows).status_code == 413
        assert upload(client, "2026-11-03", rows).status_code == 200
        all_usage = {u["date"]: u for u in client.get("/usage").json()}
        assert all_usage["2026-11-01"]["used_bytes"] == size
        assert all_usage["2026-11-02"]["used_bytes"] == size
        assert all_usage["2026-11-03"]["used_bytes"] == size


def test_env_configuration_spellings(monkeypatch):
    monkeypatch.setenv("DAILY_BYTE_LIMIT", "10MB")
    assert Config.from_env().daily_limit == 10_000_000

    monkeypatch.delenv("DAILY_BYTE_LIMIT")
    monkeypatch.setenv("PER_DAY_BYTE_LIMIT", "1MiB")
    assert Config.from_env().daily_limit == 1024 * 1024

    monkeypatch.delenv("PER_DAY_BYTE_LIMIT")
    monkeypatch.setenv("QUOTA_BYTES_PER_DAY", "4096")
    assert Config.from_env().daily_limit == 4096

    monkeypatch.delenv("QUOTA_BYTES_PER_DAY")
    assert Config.from_env().daily_limit is None

    assert parse_byte_size("2GiB") == 2 * 1024**3
    assert parse_byte_size("512") == 512
    assert parse_byte_size("0") is None
    with pytest.raises(ValueError):
        parse_byte_size("nope")
