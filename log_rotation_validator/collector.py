from __future__ import annotations

import fcntl
import os
import time
from pathlib import Path
from typing import Iterable

from .archiver import Archiver
from .bounded import BoundedLRU, MemoryLedger, OpenHandlePool
from .disk import DiskGuard, RealDiskMeter
from .downstream import InMemoryDownstream
from .identity import fingerprint_path, make_batch_id, sha256_hex
from .model import (
    Batch,
    CollectorAlreadyRunning,
    CycleResult,
    FileStatus,
    HealthState,
    Limits,
    RealClock,
    backoff_ms,
)
from .storage import DurableStore

DEFAULT_PATTERNS = ("app.log", "app.log.[0-9]*", "*.log", "*.log.[0-9]*")


def add_cycle(target: CycleResult, source: CycleResult) -> None:
    target.observed_files += source.observed_files
    target.batches_read += source.batches_read
    target.records_read += source.records_read
    target.bytes_read += source.bytes_read
    target.delivered += source.delivered
    target.duplicate_deliveries += source.duplicate_deliveries
    target.failed += source.failed
    target.compression_processed += source.compression_processed
    target.compression_failures += source.compression_failures
    target.events.extend(source.events)


class LogCollector:
    def __init__(
        self,
        root: str | Path,
        *,
        limits: Limits | None = None,
        clock=None,
        store: DurableStore | None = None,
        downstream=None,
        disk_guard: DiskGuard | None = None,
        archiver: Archiver | None = None,
        patterns: Iterable[str] = DEFAULT_PATTERNS,
        active_name: str = "app.log",
    ) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.state_dir = self.root / ".log-collector-state"
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.limits = limits or Limits()
        self.limits.validate()
        self.clock = clock or RealClock()
        self.patterns = tuple(patterns)
        self.active_name = active_name

        self.memory = MemoryLedger(self.limits.memory_budget_bytes)
        self.offset_cache = BoundedLRU[str, int](
            max_items=self.limits.max_offset_entries,
            max_bytes=self.limits.max_offset_entries * 128,
            value_size=lambda value: 128,
            name="offset-cache",
        )
        self.retry_cache = BoundedLRU[str, dict](
            max_items=self.limits.max_retry_records,
            max_bytes=self.limits.max_retry_records * 256,
            value_size=lambda value: 256,
            name="retry-state",
        )
        self.handles = OpenHandlePool(self.limits, self.memory)

        self.store = store or DurableStore(self.state_dir / "collector.sqlite")
        self._owns_store = store is None
        self.downstream = downstream or InMemoryDownstream()
        self._owns_downstream = downstream is None
        self.disk_guard = disk_guard or DiskGuard(RealDiskMeter(), self.limits, self.clock)
        self.archiver = archiver or Archiver(self.store, self.limits, self.disk_guard, self.clock)

        self._leader_handle = None
        self._external_truncations: set[str] = set()
        self.total = CycleResult()
        self.started_at_ms = self.clock.now_ms()
        self.recovered_inflight = self.store.recover_inflight(self.clock.now_ms())

    def acquire_leader(self) -> None:
        if self._leader_handle is not None:
            return
        lock_path = self.state_dir / "collector.lock"
        handle = open(lock_path, "w")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.close()
            raise CollectorAlreadyRunning(
                "another collector owns the log root",
                root=str(self.root),
                lock_path=str(lock_path),
            ) from exc
        handle.write(f"{os.getpid()}\n")
        handle.flush()
        self._leader_handle = handle

    def notify_truncate(self, path: str | Path) -> None:
        self._external_truncations.add(str(Path(path).resolve()))

    def discover_paths(self) -> list[Path]:
        paths: set[Path] = set()
        for pattern in self.patterns:
            for path in self.root.glob(pattern):
                if not path.is_file():
                    continue
                if ".log-collector-state" in path.parts:
                    continue
                if path.name.endswith(".gz") or path.name.endswith(".tmp"):
                    continue
                paths.add(path)
        return sorted(paths, key=lambda item: (item.name != self.active_name, item.name))

    def _status_for_path(self, path: Path) -> str:
        return FileStatus.ACTIVE.value if path.name == self.active_name else FileStatus.SEALED.value

    def reconcile(self, now_ms: int) -> list:
        rows = []
        for path in self.discover_paths():
            try:
                identity = fingerprint_path(path)
                current_size = os.stat(path).st_size
            except FileNotFoundError:
                continue
            resolved = str(path.resolve())
            row = self.store.find_incarnation(str(path), identity)
            if row is None:
                identity_row = self.store.get_identity_by_physical(identity)
                if identity_row is None:
                    file_uid = self.store.create_identity(identity, str(path), now_ms)
                else:
                    file_uid = identity_row["file_uid"]
                incarnation_id = self.store.create_incarnation(
                    file_uid,
                    str(path),
                    identity,
                    1,
                    self._status_for_path(path),
                    current_size,
                    now_ms,
                )
                row = self.store.get_incarnation(incarnation_id)
                self.store.record_event(
                    now_ms,
                    "file_identity_seen",
                    file_uid=file_uid,
                    incarnation_id=incarnation_id,
                    path=str(path),
                    device=identity.device,
                    inode=identity.inode,
                    birth_ns=identity.birth_ns,
                )
            else:
                old_size = int(row["size"])
                explicit_truncation = resolved in self._external_truncations or str(path) in self._external_truncations
                shrank = current_size < old_size
                if explicit_truncation or shrank:
                    old_generation = int(row["generation"])
                    self.store.update_incarnation_status(
                        row["incarnation_id"], FileStatus.TRUNCATED.value
                    )
                    new_id = self.store.create_incarnation(
                        row["file_uid"],
                        str(path),
                        identity,
                        old_generation + 1,
                        self._status_for_path(path),
                        current_size,
                        now_ms,
                    )
                    self.store.record_event(
                        now_ms,
                        "truncation_generation",
                        file_uid=row["file_uid"],
                        old_incarnation=row["incarnation_id"],
                        new_incarnation=new_id,
                        path=str(path),
                        old_size=old_size,
                        current_size=current_size,
                        explicit=explicit_truncation,
                    )
                    self._external_truncations.discard(resolved)
                    self._external_truncations.discard(str(path))
                    row = self.store.get_incarnation(new_id)
                else:
                    self.store.touch_incarnation(
                        row["incarnation_id"],
                        str(path),
                        identity.ctime_ns,
                        current_size,
                        now_ms,
                    )
                    row = self.store.get_incarnation(row["incarnation_id"])
            if row is not None:
                rows.append(row)
        return rows

    def _read_batch_payload(self, batch: Batch) -> bytes:
        row = self.store.get_incarnation(batch.incarnation_id)
        path = row["logical_path"] if row is not None else batch.logical_path
        handle = self.handles.acquire(batch.file_uid, path)
        fd = handle.fileno()
        os.lseek(fd, batch.start_offset, os.SEEK_SET)
        payload = os.read(fd, batch.end_offset - batch.start_offset)
        if len(payload) != batch.end_offset - batch.start_offset:
            raise OSError("short read while reconstructing batch payload")
        return payload

    def _deliver_batch(self, batch: Batch, now_ms: int, result: CycleResult) -> None:
        if not self.store.claim_batch(batch.batch_id, now_ms):
            return
        try:
            if batch.payload is None:
                batch.payload = self._read_batch_payload(batch)
            receipt = self.downstream.deliver(batch)
        except Exception as exc:
            row = self.store.get_batch(batch.batch_id)
            attempts = int(row["attempt_count"]) if row else 1
            next_attempt = now_ms + backoff_ms(attempts)
            status = self.store.mark_batch_failed(
                batch.batch_id,
                f"{type(exc).__name__}: {exc}",
                now_ms,
                next_attempt,
                self.limits.max_attempts,
            )
            result.failed += 1
            self.retry_cache.put(
                batch.batch_id,
                {
                    "batch_id": batch.batch_id,
                    "attempts": attempts,
                    "next_attempt_ms": next_attempt,
                    "status": status,
                    "last_error": str(exc)[:500],
                },
            )
            self.store.record_event(
                now_ms,
                "batch_delivery_failed",
                batch_id=batch.batch_id,
                attempts=attempts,
                status=status,
                error=str(exc)[:500],
            )
            return
        self.store.mark_batch_delivered(
            batch.batch_id, batch.incarnation_id, batch.end_offset, now_ms
        )
        result.delivered += 1
        if receipt.duplicate:
            result.duplicate_deliveries += 1

    def _read_incarnation(self, row, now_ms: int, max_batches: int, result: CycleResult) -> None:
        incarnation_id = row["incarnation_id"]
        file_uid = row["file_uid"]
        path = row["logical_path"]
        offset = int(row["read_offset"])
        status = row["status"]
        for _ in range(max_batches):
            try:
                handle = self.handles.acquire(file_uid, path)
                fd = handle.fileno()
                current_size = os.fstat(fd).st_size
            except (FileNotFoundError, OSError):
                self.store.update_incarnation_status(incarnation_id, FileStatus.MISSING.value)
                return
            if offset > current_size:
                return
            if offset >= current_size:
                return
            wanted = min(
                self.limits.queue_chunk_bytes,
                self.limits.max_batch_bytes,
                current_size - offset,
            )
            os.lseek(fd, offset, os.SEEK_SET)
            chunk = os.read(fd, wanted)
            if not chunk:
                return
            newline_at = chunk.rfind(b"\n")
            if newline_at >= 0:
                consumed = newline_at + 1
                data = chunk[:consumed]
            elif status in (FileStatus.SEALED.value, FileStatus.ARCHIVED.value) and offset + len(chunk) >= current_size:
                consumed = len(chunk)
                data = chunk
            else:
                return
            payload_sha = sha256_hex(data)
            end_offset = offset + consumed
            batch_id = make_batch_id(
                file_uid,
                incarnation_id,
                int(row["generation"]),
                offset,
                end_offset,
                payload_sha,
            )
            batch = Batch(
                batch_id=batch_id,
                file_uid=file_uid,
                incarnation_id=incarnation_id,
                logical_path=path,
                generation=int(row["generation"]),
                start_offset=offset,
                end_offset=end_offset,
                line_count=data.count(b"\n"),
                payload_sha256=payload_sha,
                payload=data,
                created_ms=now_ms,
            )
            self.store.insert_batch_if_absent(batch)
            self.store.set_read_offset(incarnation_id, end_offset, now_ms)
            self.offset_cache.put(incarnation_id, end_offset)
            result.batches_read += 1
            result.records_read += batch.line_count
            result.bytes_read += len(data)
            self._deliver_batch(batch, now_ms, result)
            offset = end_offset

    def process_due_batches(self, now_ms: int | None = None, limit: int | None = None) -> CycleResult:
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        result = CycleResult()
        for row in self.store.due_batches(now_ms, limit or self.limits.max_inflight_batches):
            batch = Batch(
                batch_id=row["batch_id"],
                file_uid=row["file_uid"],
                incarnation_id=row["incarnation_id"],
                logical_path=row["logical_path"],
                generation=int(row["generation"]),
                start_offset=int(row["start_offset"]),
                end_offset=int(row["end_offset"]),
                line_count=int(row["line_count"]),
                payload_sha256=row["payload_sha256"],
                created_ms=int(row["created_ms"]),
                next_attempt_ms=int(row["next_attempt_ms"]),
            )
            self._deliver_batch(batch, now_ms, result)
        return result

    def enqueue_sealed_files(self, now_ms: int | None = None) -> list:
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        jobs = []
        for row in self.store.conn.execute(
            "SELECT * FROM file_incarnations WHERE status IN (?, ?) ORDER BY generation",
            (FileStatus.SEALED.value, FileStatus.ACTIVE.value),
        ).fetchall():
            if row["logical_path"].endswith(self.active_name):
                continue
            job_id = f"compress-{row['incarnation_id']}"
            existing = self.store.get_compression_job(job_id)
            if existing is not None:
                continue
            jobs.append(self.archiver.enqueue(row, now_ms))
        return jobs

    def process_archival(self, now_ms: int | None = None, max_jobs: int = 4) -> CycleResult:
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        result = CycleResult()
        self.archiver.requeue_due(now_ms)
        for _ in range(max_jobs):
            job = self.archiver.process_next(now_ms)
            if job is None:
                break
            if job.status == "done":
                result.compression_processed += 1
            else:
                result.compression_failures += 1
        add_cycle(self.total, result)
        return result

    def reclaim_ready_sources(self, now_ms: int | None = None) -> int:
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        count = 0
        for row in self.store.conn.execute(
            "SELECT * FROM file_incarnations WHERE status=?", (FileStatus.ARCHIVED.value,)
        ).fetchall():
            if self.archiver.reclaim_source_if_safe(row, now_ms):
                count += 1
        return count

    def poll_once(self, now_ms: int | None = None, max_batches_per_file: int = 10_000) -> CycleResult:
        now_ms = self.clock.now_ms() if now_ms is None else now_ms
        result = CycleResult()
        rows = self.reconcile(now_ms)
        result.observed_files = len(rows)
        for row in rows:
            self._read_incarnation(row, now_ms, max_batches_per_file, result)
        due = self.process_due_batches(now_ms)
        add_cycle(result, due)
        add_cycle(self.total, result)
        return result

    def drain(self, max_cycles: int = 300, settle_ms: int = 5) -> CycleResult:
        drained = CycleResult()
        for _ in range(max_cycles):
            cycle = self.poll_once()
            add_cycle(drained, cycle)
            counts = self.store.batch_counts()
            unresolved = counts.get("pending", 0) + counts.get("in_flight", 0) + counts.get("failed", 0)
            if unresolved == 0:
                return drained
            if hasattr(self.clock, "advance_ms"):
                self.clock.advance_ms(25)
            else:
                time.sleep(settle_ms / 1000.0)
        return drained

    def health(self) -> dict[str, object]:
        try:
            gate = self.disk_guard.current(self.root)
            disk_ok = gate.ok
        except Exception as exc:
            disk_ok = False
            gate_reason = str(exc)
        else:
            gate_reason = gate.reason
        counts = self.store.batch_counts()
        jobs = self.store.compression_counts()
        if not disk_ok:
            state = HealthState.DISK_PRESSURE.value
        elif counts.get("dead", 0) or jobs.get("dead", 0):
            state = HealthState.FAILED.value
        elif counts.get("failed", 0) or jobs.get("failed", 0):
            state = HealthState.DEGRADED.value
        else:
            state = HealthState.OK.value
        return {
            "state": state,
            "disk_ok": disk_ok,
            "disk_reason": gate_reason,
            "batch_counts": counts,
            "compression_counts": jobs,
            "recovered_inflight": self.recovered_inflight,
        }

    def resource_snapshot(self) -> dict[str, object]:
        return {
            "open_handles": self.handles.snapshot(),
            "offset_cache": self.offset_cache.snapshot(),
            "retry_cache": self.retry_cache.snapshot(),
            "compression_queue": self.archiver.queue.snapshot(),
            "memory_ledger": self.memory.snapshot(),
            "store": self.store.table_counts(),
        }

    def close(self) -> None:
        self.handles.close_all()
        if self._leader_handle is not None:
            try:
                fcntl.flock(self._leader_handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            self._leader_handle.close()
            self._leader_handle = None
        if self._owns_store:
            close_store = getattr(self.store, "close", None)
            if callable(close_store):
                close_store()
        if self._owns_downstream:
            close_downstream = getattr(self.downstream, "close", None)
            if callable(close_downstream):
                close_downstream()
