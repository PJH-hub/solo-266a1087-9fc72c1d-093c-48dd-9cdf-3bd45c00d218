from __future__ import annotations

import io
import os
import uuid
from pathlib import Path
from typing import Optional

import pyarrow as pa
import pyarrow.parquet as pq

# Canonical record schema for every part file in the lake.
SCHEMA = pa.schema(
    [
        pa.field("user_id", pa.string()),
        pa.field("page", pa.string()),
        pa.field("ts", pa.timestamp("us", tz="UTC")),
    ]
)


def new_file_id() -> str:
    return uuid.uuid4().hex


def day_dir(data_dir: Path, date: str) -> Path:
    return Path(data_dir) / f"date={date}"


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    except (OSError, AttributeError):  # pragma: no cover - platform dependent
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_table_atomic(
    data_dir: Path,
    date: str,
    table: pa.Table,
    file_id: Optional[str] = None,
    payload: Optional[bytes] = None,
) -> tuple[str, str]:
    """Write a part file durably: tmp file + fsync + atomic rename + dir fsync.

    ``payload`` may carry an already-serialized Parquet representation of the
    table (used when the exact file size must be known in advance, e.g. for
    quota admission).

    Returns ``(file_id, relative_path)``.
    """
    return _write_bytes_atomic(
        data_dir, date, payload if payload is not None else table_bytes(table), file_id
    )


def table_bytes(table: pa.Table) -> bytes:
    """Serialized Parquet payload of a table (its exact file size)."""
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _write_bytes_atomic(
    data_dir: Path, date: str, payload: bytes, file_id: Optional[str] = None
) -> tuple[str, str]:
    """Durably write an already-serialized Parquet payload as a part file."""
    file_id = file_id or new_file_id()
    directory = day_dir(data_dir, date)
    directory.mkdir(parents=True, exist_ok=True)
    tmp_path = directory / f".part-{file_id}.parquet.tmp"
    final_path = directory / f"part-{file_id}.parquet"
    try:
        with open(tmp_path, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, final_path)
    except BaseException:
        # never leave a half-written stage file behind on a failed write
        try:
            tmp_path.unlink()
        except OSError:
            pass
        raise
    _fsync_dir(directory)
    return file_id, f"date={date}/part-{file_id}.parquet"


def read_table(data_dir: Path, rel_path: str, columns: Optional[list[str]] = None) -> pa.Table:
    return pq.read_table(Path(data_dir) / rel_path, columns=columns)


def file_size(data_dir: Path, rel_path: str) -> int:
    """Actual on-disk size of a part file in bytes."""
    return (Path(data_dir) / rel_path).stat().st_size


def delete_file(data_dir: Path, rel_path: str) -> bool:
    """Remove a part file. Returns True only if the file is really gone."""
    try:
        (Path(data_dir) / rel_path).unlink()
    except FileNotFoundError:
        return True
    return not (Path(data_dir) / rel_path).exists()


def cleanup_tmp_files(data_dir: Path) -> list[Path]:
    removed = []
    root = Path(data_dir)
    if not root.exists():
        return removed
    for path in root.rglob("*.tmp"):
        try:
            path.unlink()
            removed.append(path)
        except OSError:  # pragma: no cover - defensive
            pass
    return removed


def list_part_files(data_dir: Path) -> list[str]:
    root = Path(data_dir)
    if not root.exists():
        return []
    return [str(p.relative_to(root)) for p in sorted(root.rglob("part-*.parquet"))]
