from __future__ import annotations

import gzip
import os
from pathlib import Path
from typing import Protocol

from .bounded import BoundedQueue
from .disk import DiskGuard
from .identity import fsync_directory
from .model import (
    CompressionError,
    CompressionJob,
    JobStatus,
    Limits,
    backoff_ms,
)
from .storage import DurableStore


class Compressor(Protocol):
    def compress(self, source_path: str, temporary_path: str, archive_path: str) -> None: ...


class GzipCompressor:
    def __init__(self, compresslevel: int = 6, chunk_size: int = 64 * 1024) -> None:
        self.compresslevel = compresslevel
        self.chunk_size = chunk_size
        self.fail_times = 0
        self.attempts = 0

    def compress(self, source_path: str, temporary_path: str, archive_path: str) -> None:
        self.attempts += 1
        if self.attempts <= self.fail_times:
            raise CompressionError(
                "scripted gzip failure",
                source_path=source_path,
                attempt=self.attempts,
                fail_times=self.fail_times,
            )
        try:
            with open(source_path, "rb") as source, gzip.open(
                temporary_path, "wb", compresslevel=self.compresslevel
            ) as archive:
                while True:
                    chunk = source.read(self.chunk_size)
                    if not chunk:
                        break
                    archive.write(chunk)
            with gzip.open(temporary_path, "rb") as verified:
                while verified.read(self.chunk_size):
                    pass
            os.replace(temporary_path, archive_path)
            fsync_directory(Path(archive_path).parent)
        except OSError as exc:
            raise CompressionError(
                "gzip compression failed",
                source_path=source_path,
                archive_path=archive_path,
                error=str(exc),
            ) from exc
        finally:
            if os.path.exists(temporary_path):
                try:
                    os.unlink(temporary_path)
                except OSError:
                    pass


class Archiver:
    def __init__(
        self,
        store: DurableStore,
        limits: Limits,
        disk_guard: DiskGuard,
        clock,
        compressor: Compressor | None = None,
    ) -> None:
        self.store = store
        self.limits = limits
        self.disk_guard = disk_guard
        self.clock = clock
        self.compressor = compressor or GzipCompressor()
        self.queue: BoundedQueue[CompressionJob] = BoundedQueue(
            max_items=limits.max_compression_jobs,
            max_bytes=limits.max_compression_bytes,
            name="compression-queue",
        )
        self.processed = 0
        self.failures = 0

    def make_archive_path(self, source_path: str) -> str:
        return source_path + ".gz"

    def enqueue(self, incarnation_row, now_ms: int | None = None) -> CompressionJob:
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        source_path = str(incarnation_row["logical_path"])
        source_size = int(incarnation_row["size"])
        job = CompressionJob(
            job_id=f"compress-{incarnation_row['incarnation_id']}",
            file_uid=incarnation_row["file_uid"],
            incarnation_id=incarnation_row["incarnation_id"],
            source_path=source_path,
            archive_path=self.make_archive_path(source_path),
            source_size=source_size,
            created_ms=now_ms,
        )
        self.store.create_compression_job(job, now_ms)
        self.queue.put(job)
        self.store.record_event(
            now_ms,
            "compression_queued",
            job_id=job.job_id,
            source=source_path,
            size=source_size,
        )
        return job

    def requeue_due(self, now_ms: int | None = None) -> int:
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        count = 0
        for row in self.store.due_compression_jobs(now_ms, limit=self.limits.max_compression_jobs):
            if self.queue and any(job.job_id == row["job_id"] for job in list(self.queue._items)):
                continue
            job = CompressionJob(
                job_id=row["job_id"],
                file_uid=row["file_uid"],
                incarnation_id=row["incarnation_id"],
                source_path=row["source_path"],
                archive_path=row["archive_path"],
                source_size=int(row["source_size"]),
                attempts=int(row["attempt_count"]),
                status=row["status"],
                error=row["error"],
                created_ms=int(row["created_ms"]),
                next_attempt_ms=int(row["next_attempt_ms"]),
            )
            try:
                self.queue.put(job)
                count += 1
            except Exception:
                break
        return count

    def process_next(self, now_ms: int | None = None) -> CompressionJob | None:
        if len(self.queue) == 0:
            return None
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        job = self.queue.get()
        if not self.store.claim_compression_job(job.job_id, now_ms):
            return job
        temporary_path = job.archive_path + ".tmp"
        try:
            self.disk_guard.ensure_can_write(Path(job.archive_path).parent, job.source_size)
            self.compressor.compress(job.source_path, temporary_path, job.archive_path)
            self.store.complete_compression_job(job.job_id, now_ms)
            self.store.update_incarnation_status(
                job.incarnation_id, "archived", archive_path=job.archive_path
            )
            self.store.record_event(
                now_ms,
                "compression_done",
                job_id=job.job_id,
                archive=job.archive_path,
            )
            self.processed += 1
            job.status = JobStatus.DONE.value
            return job
        except Exception as exc:
            self.failures += 1
            attempts = job.attempts + 1
            next_at = now_ms + backoff_ms(attempts)
            final_status = self.store.fail_compression_job(
                job.job_id, str(exc), now_ms, next_at, self.limits.max_attempts
            )
            self.store.record_event(
                now_ms,
                "compression_failed",
                job_id=job.job_id,
                error=str(exc),
                attempts=attempts,
                status=final_status,
            )
            if os.path.exists(temporary_path):
                try:
                    os.unlink(temporary_path)
                except OSError:
                    pass
            job.status = final_status
            job.error = str(exc)
            job.attempts = attempts
            return job

    def reclaim_source_if_safe(self, incarnation_row, now_ms: int | None = None) -> bool:
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        incarnation_id = incarnation_row["incarnation_id"]
        size = int(incarnation_row["size"])
        durable_offset = int(incarnation_row["durable_offset"])
        progress = self.store.incarnation_delivery_progress(incarnation_id)
        archive_path = incarnation_row["archive_path"]
        if progress["unresolved"] != 0:
            return False
        if durable_offset < size:
            return False
        if not archive_path or not os.path.isfile(archive_path):
            return False
        source_path = incarnation_row["logical_path"]
        if os.path.exists(source_path):
            os.unlink(source_path)
            fsync_directory(Path(source_path).parent)
        self.store.update_incarnation_status(incarnation_id, "reclaimed")
        self.store.record_event(
            now_ms,
            "source_reclaimed",
            incarnation_id=incarnation_id,
            source=source_path,
            archive=archive_path,
            durable_offset=durable_offset,
        )
        return True

    def snapshot(self) -> dict[str, object]:
        return {
            "queue": self.queue.snapshot(),
            "processed": self.processed,
            "failures": self.failures,
            "store_counts": self.store.compression_counts(),
        }
