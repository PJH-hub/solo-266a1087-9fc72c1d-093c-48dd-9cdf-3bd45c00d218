from __future__ import annotations

import logging
import queue
import threading
from types import SimpleNamespace
from typing import Optional

import pyarrow as pa
import pyarrow.compute as pc

from . import storage
from .config import Config
from .db import StateStore
from .storage import new_file_id

log = logging.getLogger("erasure")


class RestrictedError(Exception):
    """The requested date is restricted while an erasure covering it runs."""

    def __init__(self, date: str):
        self.date = date
        super().__init__(
            f"date {date} is temporarily restricted while an erasure is in progress"
        )


class NoDataError(Exception):
    def __init__(self, date: str):
        self.date = date
        super().__init__(f"no data for date {date}")


class QuotaExceededError(Exception):
    """An upload would push the date past its configured byte budget."""

    def __init__(self, date: str, limit: int, used: int, requested: int):
        self.date = date
        self.limit = limit
        self.used = used
        self.requested = requested
        super().__init__(
            f"upload for {date} would exceed the daily byte limit"
            f" ({used} of {limit} bytes used, {requested} bytes requested)"
        )


class ErasureService:
    """Core of the click lake: ingest, download and GDPR-style erasure.

    Concurrency model
    -----------------
    * ``commit_lock`` serializes upload commits against erasure acceptance.
      An upload filters blocked users, writes its part file and commits the
      DB record while holding the lock; accepting an erasure takes the same
      lock. Therefore a file that contains an erased user can never be
      committed after the erasure was accepted, and every file committed
      before is part of the erasure snapshot.
    * A single background worker rewrites files sequentially, which makes
      overlapping erasures of the same files safe.
    * Per-date locks let an in-progress download finish with a consistent
      view while a rewrite of that date is waiting.
    """

    def __init__(self, config: Config):
        self.config = config
        self.store = StateStore(config.db_path)
        self.commit_lock = threading.RLock()
        self.blocked_users: set[str] = set()
        self._date_locks: dict[str, threading.RLock] = {}
        self._date_locks_guard = threading.Lock()
        self.worker = ErasureWorker(self)
        # test hook invoked inside the commit lock right before an upload is filtered
        self.hooks = SimpleNamespace(before_write=None)

    # ------------------------------------------------------------ lifecycle

    def start(self) -> None:
        self.config.data_dir.mkdir(parents=True, exist_ok=True)
        self.config.state_dir.mkdir(parents=True, exist_ok=True)
        self._reconcile_storage()
        # every task ever created blocks its user, completed ones forever
        self.blocked_users = {row["user_id"] for row in self.store.all_tasks()}
        # resume unfinished erasures (pending / processing / failed)
        for task in self.store.incomplete_tasks():
            log.info("resuming erasure task %s (%s)", task["task_id"], task["status"])
            self.worker.submit(task["task_id"])
        self.worker.start()

    def shutdown(self) -> None:
        self.worker.stop()
        self.store.close()

    def _reconcile_storage(self) -> None:
        """Crash recovery: drop tmp files, finish pending deletions and remove
        orphaned part files that were never committed to the state DB."""
        storage.cleanup_tmp_files(self.config.data_dir)
        # reservations live only while a process is committing an upload
        self.store.clear_reservations()
        for row in self.store.files_with_status("obsolete", "deleted"):
            try:
                removed = storage.delete_file(self.config.data_dir, row["path"])
            except OSError as exc:  # pragma: no cover - defensive
                log.warning("could not delete retired file %s: %s", row["path"], exc)
                removed = False
            if removed:
                self.store.mark_file_deleted(row["file_id"])
            elif row["status"] == "deleted":
                # a deletion recorded by an older process never happened: put
                # the file back into the retired bucket so its bytes stay
                # charged until it is really removed.
                self.store.mark_file_obsolete(row["file_id"])
        known = self.store.all_known_paths()
        for rel in storage.list_part_files(self.config.data_dir):
            if rel not in known:
                log.warning("removing orphaned parquet file %s", rel)
                try:
                    storage.delete_file(self.config.data_dir, rel)
                except OSError as exc:  # pragma: no cover - defensive
                    log.warning("could not remove orphaned file %s: %s", rel, exc)
        # sizes are what the per-day budget is measured in; take them from the
        # disk so usage always matches the files that actually exist.
        for row in self.store.files_with_status("active", "obsolete"):
            try:
                size = storage.file_size(self.config.data_dir, row["path"])
            except FileNotFoundError:
                # registered but not on disk: it occupies no space, so it must
                # not keep charging the day.  The row is kept so the loss is
                # visible instead of silently rewriting history.
                log.warning("registered parquet file %s is missing", row["path"])
                size = 0
            if size != row["size_bytes"]:
                self.store.set_file_size(row["file_id"], size)

    def day_usage(self, date: str) -> dict:
        """Bytes currently charged to a date.

        Usage includes active files and retired files whose physical deletion
        has not happened yet; a retired file frees its bytes only once it is
        really gone from disk.  The date lock keeps the reading consistent with
        an erasure rewrite that is retiring files at the same moment.
        """
        with self.date_lock(date):
            usage = self.store.day_usage(date)
            reserved = self.store.reserved_bytes(date)
        limit = self.config.daily_limit
        usage.update(
            {
                "date": date,
                "limit_bytes": limit,
                "reserved_bytes": reserved,
                "available_bytes": (
                    None if limit is None else max(0, limit - usage["used_bytes"] - reserved)
                ),
            }
        )
        return usage

    def usage(self, date: str) -> dict:
        """Backwards-compatible alias for :meth:`day_usage`."""
        return self.day_usage(date)

    def usage_all(self) -> list[dict]:
        return [self.day_usage(date) for date in self.store.usage_dates()]

    def all_usage(self) -> list[dict]:
        """Backwards-compatible alias for :meth:`usage_all`."""
        return self.usage_all()

    def date_lock(self, date: str) -> threading.RLock:
        with self._date_locks_guard:
            return self._date_locks.setdefault(date, threading.RLock())

    # -------------------------------------------------------------- uploads

    def upload(self, date: str, table: pa.Table) -> dict:
        """Append the rows of one CSV as a new part file for ``date``.

        Rows belonging to blocked users are dropped at commit time, so even an
        upload that started before an erasure request was accepted can never
        write that user's data back.

        When a per-day byte limit is configured the upload is admitted only if
        the *actual* size of the new Parquet file fits next to everything the
        day already holds (active and retired files alike).  The budget check,
        the reservation, the write and the registration are serialized, and a
        rejected batch leaves neither a part file nor a state record behind.
        """
        with self.commit_lock:
            if self.hooks.before_write is not None:
                self.hooks.before_write()
            received = table.num_rows
            blocked_set = self.blocked_users
            if blocked_set and received:
                mask = pc.invert(
                    pc.is_in(
                        table.column("user_id"),
                        value_set=pa.array(sorted(blocked_set)),
                    )
                )
                filtered = table.filter(mask)
            else:
                filtered = table
            blocked = received - filtered.num_rows
            file_id = None
            if filtered.num_rows:
                file_id, _size_bytes = self._commit_part(date, filtered)
            return {
                "blocked": blocked,
                "stored": filtered.num_rows,
                "file_id": file_id,
            }

    def _commit_part(self, date: str, table: pa.Table) -> tuple[str, int]:
        """Write and register one part file, enforcing the day's byte budget.

        The Parquet payload is built in memory first so its exact size is known
        before anything touches the data directory or the state DB.  Ordering:

        1. reserve the payload size atomically (rejects the batch if it does
           not fit; no file and no state row exist yet),
        2. write the file,
        3. register it and drop the reservation in one transaction.

        Any failure after the reservation releases it and removes the file, so
        a failed upload is indistinguishable from one that never ran.
        """
        payload = storage.table_bytes(table)
        limit = self.config.daily_limit
        reservation_id = None
        if limit is not None:
            reservation_id = self.store.reserve_quota(date, len(payload), limit)
            if reservation_id is None:
                usage = self.store.day_usage(date)
                used = usage["used_bytes"] + self.store.reserved_bytes(date)
                raise QuotaExceededError(date, limit, used, len(payload))
        rel_path = None
        try:
            file_id, rel_path = storage.write_table_atomic(
                self.config.data_dir, date, table, payload=payload
            )
            size_bytes = storage.file_size(self.config.data_dir, rel_path)
            users = set(table.column("user_id").to_pylist())
            self.store.record_upload(
                file_id,
                date,
                rel_path,
                table.num_rows,
                users,
                size_bytes,
                reservation_id,
            )
        except BaseException:
            if rel_path is not None:
                storage.delete_file(self.config.data_dir, rel_path)
            if reservation_id is not None:
                self.store.release_reservation(reservation_id)
            raise
        return file_id, size_bytes

    # ------------------------------------------------------------ downloads

    def download(self, date: str) -> pa.Table:
        """Return the day's full contents.

        Restriction is checked at request time, so previously shared links are
        blocked as well. The data is read under the date lock before the
        response starts streaming, which lets an already-started download
        finish even if a rewrite begins right after.
        """
        if self.store.is_restricted(date):
            raise RestrictedError(date)
        lock = self.date_lock(date)
        with lock:
            files = self.store.active_files_for_date(date)
            if not files:
                raise NoDataError(date)
            tables = [storage.read_table(self.config.data_dir, f["path"]) for f in files]
        return pa.concat_tables(tables) if len(tables) > 1 else tables[0]

    # -------------------------------------------------------------- erasure

    def submit_erasure(self, user_id: str) -> tuple[dict, bool]:
        """Accept an erasure request. Idempotent: a repeated submission for the
        same user returns the very same task."""
        with self.commit_lock:
            existing = self.store.get_task_by_user(user_id)
            if existing is not None:
                return self.task_status(existing["task_id"]), False
            task_id = new_file_id()
            self.store.accept_task(task_id, user_id)
            # blocking takes effect immediately, before any background work
            self.blocked_users.add(user_id)
        self.worker.submit(task_id)
        return self.task_status(task_id), True

    def task_status(self, task_id: str) -> Optional[dict]:
        task = self.store.get_task(task_id)
        if task is None:
            return None
        total, done = self.store.file_counts(task_id)
        return {
            "task_id": task["task_id"],
            "user_id": task["user_id"],
            "status": task["status"],
            "files_total": total,
            "files_done": done,
            "restricted_dates": self.store.restricted_dates_for_task(task_id),
            "attempts": task["attempts"],
            "last_error": task["last_error"],
            "created_at": task["created_at"],
            "updated_at": task["updated_at"],
        }

    # ---------------------------------------------------- worker operations

    def erase_file(self, task, file_id: str) -> None:
        """Rewrite one file without the target user's rows and delete the old
        file. Other users' records are preserved."""
        user_id = task["user_id"]
        info = self.store.get_file(file_id)
        if info is None or info["status"] == "deleted":
            self.store.mark_file_done(task["task_id"], file_id)
            return
        if info["status"] == "obsolete":
            # a previous attempt rewrote this file but its physical deletion
            # did not finish: retry it and release its bytes.
            self._retire_file(file_id, info["path"])
            self.store.mark_file_done(task["task_id"], file_id)
            return
        date = info["date"]
        with self.date_lock(date):
            info = self.store.get_file(file_id)
            if info is None or info["status"] == "deleted":
                self.store.mark_file_done(task["task_id"], file_id)
                return
            if info["status"] == "obsolete":
                self._retire_file(file_id, info["path"])
                self.store.mark_file_done(task["task_id"], file_id)
                return
            ids = storage.read_table(
                self.config.data_dir, info["path"], columns=["user_id"]
            ).column("user_id")
            if user_id not in set(ids.to_pylist()):
                self.store.mark_file_done(task["task_id"], file_id)
                return
            table = storage.read_table(self.config.data_dir, info["path"])
            kept = table.filter(pc.not_equal(table.column("user_id"), user_id))
            if kept.num_rows == 0:
                # the file held only erased rows: drop it entirely
                self.store.record_delete_only(task["task_id"], file_id)
            else:
                # Rewrites during erasure are never refused by the byte budget:
                # the rewritten file only ever shrinks, and refusing it would
                # leave erased data on disk forever.
                payload = storage.table_bytes(kept)
                new_id, rel_path = storage.write_table_atomic(
                    self.config.data_dir, date, kept, payload=payload
                )
                try:
                    size_bytes = storage.file_size(self.config.data_dir, rel_path)
                    self.store.record_rewrite(
                        task["task_id"],
                        file_id,
                        new_id,
                        date,
                        rel_path,
                        kept.num_rows,
                        size_bytes,
                    )
                except BaseException:
                    storage.delete_file(self.config.data_dir, rel_path)
                    raise
            # the old file keeps counting towards the day's usage until it is
            # really gone; only then is its deletion recorded.
            try:
                self._retire_file(file_id, info["path"])
            except BaseException:
                # make sure a retry revisits this file even though the
                # rewrite step already marked it done
                self.store.reopen_file(task["task_id"], file_id)
                raise

    def _retire_file(self, file_id: str, rel_path: str) -> None:
        """Delete a retired part file and record the deletion.

        Raises if the file could not be removed, so the erasure task is retried
        instead of silently keeping bytes charged to the day.
        """
        try:
            removed = storage.delete_file(self.config.data_dir, rel_path)
        except OSError:
            removed = False
        if not removed:
            raise OSError(f"could not delete retired parquet file {rel_path}")
        self.store.mark_file_deleted(file_id)

    def verify_clean(self, task) -> bool:
        """Final sweep: prove that no active file in the user's dates still
        contains the user. Re-queues anything found and returns False."""
        user_id = task["user_id"]
        dates = self.store.dates_for_user(user_id)
        suspect = []
        for info in self.store.active_files_in_dates(dates):
            ids = storage.read_table(
                self.config.data_dir, info["path"], columns=["user_id"]
            ).column("user_id")
            if user_id in set(ids.to_pylist()):
                suspect.append(info["file_id"])
        if suspect:
            log.warning(
                "task %s: verification found %d suspect file(s)",
                task["task_id"],
                len(suspect),
            )
            self.store.add_pending_files(task["task_id"], suspect)
            return False
        return True

    def finalize(self, task) -> None:
        self.store.finalize_task(task["task_id"], task["user_id"])
        log.info(
            "erasure task %s for user %r completed", task["task_id"], task["user_id"]
        )


def delete_retired_files(service: ErasureService) -> int:
    """Physically delete files retired by erasure rewrites and release the
    bytes they occupied.  Safe to call repeatedly; also the recovery path for
    deletions interrupted by a crash.  A file whose deletion fails stays
    charged to the day and is retried on the next sweep."""
    removed = 0
    for row in service.store.files_with_status("obsolete"):
        try:
            gone = storage.delete_file(service.config.data_dir, row["path"])
        except OSError as exc:  # pragma: no cover - defensive
            log.warning("could not delete retired file %s: %s", row["path"], exc)
            continue
        if gone:
            service.store.mark_file_deleted(row["file_id"])
            removed += 1
    return removed


class ErasureWorker(threading.Thread):
    """Single background worker. Sequential processing is deliberate: it is
    what makes overlapping erasures of the same files safe."""

    def __init__(self, service: ErasureService):
        super().__init__(name="erasure-worker", daemon=True)
        self.service = service
        self._queue: queue.Queue[str] = queue.Queue()
        self._stop_event = threading.Event()
        self._timers: list[threading.Timer] = []

    def submit(self, task_id: str) -> None:
        self._queue.put(task_id)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        self._queue.put("")
        self.join(timeout=timeout)

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                task_id = self._queue.get(timeout=self.service.config.worker_poll)
            except queue.Empty:
                continue
            if not task_id:
                continue
            try:
                self.process(task_id)
            except Exception:  # pragma: no cover - defensive
                log.exception("unexpected worker error for task %s", task_id)

    def process(self, task_id: str) -> None:
        store = self.service.store
        task = store.get_task(task_id)
        if task is None or task["status"] == "completed":
            return
        store.mark_processing(task_id)
        task = store.get_task(task_id)
        try:
            while True:
                while True:
                    row = store.next_pending_file(task_id)
                    if row is None:
                        break
                    self.service.erase_file(task, row["file_id"])
                if self.service.verify_clean(task):
                    break
            self.service.finalize(task)
        except Exception as exc:
            # stay restricted: the task is retried, and a restart resumes it
            log.error("erasure task %s failed: %s", task_id, exc)
            store.mark_failed(task_id, str(exc))
            self._schedule_retry(task_id)

    def _schedule_retry(self, task_id: str) -> None:
        timer = threading.Timer(
            self.service.config.retry_delay, self.submit, args=(task_id,)
        )
        timer.daemon = True
        timer.start()
        self._timers.append(timer)
