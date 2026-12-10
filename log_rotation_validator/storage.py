from __future__ import annotations

import json
import sqlite3
import uuid
from pathlib import Path
from typing import Any, Iterable

from .identity import PhysicalIdentity
from .model import Batch, CompressionJob, JobStatus, BatchStatus


SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS file_identities (
    file_uid TEXT PRIMARY KEY,
    device INTEGER NOT NULL,
    inode INTEGER NOT NULL,
    birth_ns INTEGER NOT NULL,
    first_path TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    UNIQUE(device, inode, birth_ns)
);

CREATE TABLE IF NOT EXISTS file_incarnations (
    incarnation_id TEXT PRIMARY KEY,
    file_uid TEXT NOT NULL REFERENCES file_identities(file_uid),
    generation INTEGER NOT NULL,
    logical_path TEXT NOT NULL,
    ctime_ns INTEGER NOT NULL,
    status TEXT NOT NULL,
    size INTEGER NOT NULL,
    read_offset INTEGER NOT NULL DEFAULT 0,
    durable_offset INTEGER NOT NULL DEFAULT 0,
    archive_path TEXT,
    first_seen_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    UNIQUE(file_uid, generation)
);

CREATE INDEX IF NOT EXISTS idx_incarnations_path
    ON file_incarnations(logical_path);

CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    file_uid TEXT NOT NULL,
    incarnation_id TEXT NOT NULL,
    logical_path TEXT NOT NULL,
    generation INTEGER NOT NULL,
    start_offset INTEGER NOT NULL,
    end_offset INTEGER NOT NULL,
    line_count INTEGER NOT NULL,
    payload_sha256 TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    next_attempt_ms INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_batches_due
    ON batches(status, next_attempt_ms, created_ms);

CREATE INDEX IF NOT EXISTS idx_batches_incarnation
    ON batches(incarnation_id, start_offset);

CREATE TABLE IF NOT EXISTS compression_jobs (
    job_id TEXT PRIMARY KEY,
    file_uid TEXT NOT NULL,
    incarnation_id TEXT NOT NULL,
    source_path TEXT NOT NULL,
    archive_path TEXT NOT NULL,
    source_size INTEGER NOT NULL,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    next_attempt_ms INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_compression_due
    ON compression_jobs(status, next_attempt_ms);

CREATE TABLE IF NOT EXISTS events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ms INTEGER NOT NULL,
    kind TEXT NOT NULL,
    details TEXT NOT NULL
);
"""


class DurableStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.path), timeout=30, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)
        self.set_meta("schema_version", "1")

    def close(self) -> None:
        self.conn.close()

    def set_meta(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO schema_meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        row = self.conn.execute("SELECT value FROM schema_meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def record_event(self, at_ms: int, kind: str, **details: Any) -> None:
        self.conn.execute(
            "INSERT INTO events(at_ms, kind, details) VALUES(?, ?, ?)",
            (at_ms, kind, json.dumps(details, ensure_ascii=False, sort_keys=True)),
        )

    def list_events(self, limit: int = 100) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT at_ms, kind, details FROM events ORDER BY event_id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [
            {"at_ms": row["at_ms"], "kind": row["kind"], "details": json.loads(row["details"])}
            for row in reversed(rows)
        ]

    def get_identity_by_physical(self, identity: PhysicalIdentity) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM file_identities WHERE device=? AND inode=? AND birth_ns=?",
            identity.key(),
        ).fetchone()

    def create_identity(
        self, identity: PhysicalIdentity, first_path: str, now_ms: int
    ) -> str:
        file_uid = "file-" + uuid.uuid4().hex
        self.conn.execute(
            "INSERT INTO file_identities(file_uid, device, inode, birth_ns, first_path, created_ms) "
            "VALUES(?, ?, ?, ?, ?, ?)",
            (file_uid, identity.device, identity.inode, identity.birth_ns, first_path, now_ms),
        )
        return file_uid

    def latest_incarnation(self, file_uid: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM file_incarnations WHERE file_uid=? ORDER BY generation DESC LIMIT 1",
            (file_uid,),
        ).fetchone()

    def get_incarnation(self, incarnation_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM file_incarnations WHERE incarnation_id=?",
            (incarnation_id,),
        ).fetchone()

    def find_incarnation(self, logical_path: str, identity: PhysicalIdentity) -> sqlite3.Row | None:
        identity_row = self.get_identity_by_physical(identity)
        if identity_row is None:
            return None
        return self.latest_incarnation(identity_row["file_uid"])

    def create_incarnation(
        self,
        file_uid: str,
        logical_path: str,
        identity: PhysicalIdentity,
        generation: int,
        status: str,
        size: int,
        now_ms: int,
    ) -> str:
        incarnation_id = "inc-" + uuid.uuid4().hex
        self.conn.execute(
            "INSERT INTO file_incarnations("
            "incarnation_id, file_uid, generation, logical_path, ctime_ns, status, size, "
            "read_offset, durable_offset, first_seen_ms, last_seen_ms"
            ") VALUES(?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)",
            (
                incarnation_id,
                file_uid,
                generation,
                logical_path,
                identity.ctime_ns,
                status,
                size,
                now_ms,
                now_ms,
            ),
        )
        return incarnation_id

    def touch_incarnation(
        self,
        incarnation_id: str,
        logical_path: str,
        ctime_ns: int,
        size: int,
        now_ms: int,
        status: str | None = None,
    ) -> None:
        if status is None:
            self.conn.execute(
                "UPDATE file_incarnations SET logical_path=?, ctime_ns=?, size=?, last_seen_ms=? "
                "WHERE incarnation_id=?",
                (logical_path, ctime_ns, size, now_ms, incarnation_id),
            )
        else:
            self.conn.execute(
                "UPDATE file_incarnations SET logical_path=?, ctime_ns=?, size=?, last_seen_ms=?, "
                "status=? WHERE incarnation_id=?",
                (logical_path, ctime_ns, size, now_ms, status, incarnation_id),
            )

    def update_incarnation_status(self, incarnation_id: str, status: str, archive_path: str | None = None) -> None:
        if archive_path is None:
            self.conn.execute(
                "UPDATE file_incarnations SET status=? WHERE incarnation_id=?",
                (status, incarnation_id),
            )
        else:
            self.conn.execute(
                "UPDATE file_incarnations SET status=?, archive_path=? WHERE incarnation_id=?",
                (status, archive_path, incarnation_id),
            )

    def set_read_offset(self, incarnation_id: str, offset: int, now_ms: int) -> None:
        self.conn.execute(
            "UPDATE file_incarnations SET read_offset=?, last_seen_ms=? WHERE incarnation_id=?",
            (offset, now_ms, incarnation_id),
        )

    def insert_batch_if_absent(self, batch: Batch) -> bool:
        cursor = self.conn.execute(
            "INSERT OR IGNORE INTO batches("
            "batch_id, file_uid, incarnation_id, logical_path, generation, start_offset, end_offset, "
            "line_count, payload_sha256, status, attempt_count, error, created_ms, updated_ms, next_attempt_ms"
            ") VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, ?, ?, 0)",
            (
                batch.batch_id,
                batch.file_uid,
                batch.incarnation_id,
                batch.logical_path,
                batch.generation,
                batch.start_offset,
                batch.end_offset,
                batch.line_count,
                batch.payload_sha256,
                batch.status,
                batch.created_ms,
                batch.created_ms,
            ),
        )
        return cursor.rowcount == 1

    def get_batch(self, batch_id: str) -> sqlite3.Row | None:
        return self.conn.execute("SELECT * FROM batches WHERE batch_id=?", (batch_id,)).fetchone()

    def due_batches(self, now_ms: int, limit: int = 64) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM batches WHERE status IN (?, ?) AND next_attempt_ms <= ? "
            "ORDER BY created_ms, rowid LIMIT ?",
            (BatchStatus.PENDING.value, BatchStatus.FAILED.value, now_ms, limit),
        ).fetchall()

    def recover_inflight(self, now_ms: int) -> int:
        cursor = self.conn.execute(
            "UPDATE batches SET status=?, updated_ms=? WHERE status=?",
            (BatchStatus.PENDING.value, now_ms, BatchStatus.IN_FLIGHT.value),
        )
        return cursor.rowcount

    def claim_batch(self, batch_id: str, now_ms: int) -> bool:
        cursor = self.conn.execute(
            "UPDATE batches SET status=?, attempt_count=attempt_count+1, updated_ms=? "
            "WHERE batch_id=? AND status IN (?, ?)",
            (
                BatchStatus.IN_FLIGHT.value,
                now_ms,
                batch_id,
                BatchStatus.PENDING.value,
                BatchStatus.FAILED.value,
            ),
        )
        return cursor.rowcount == 1

    def mark_batch_delivered(
        self, batch_id: str, incarnation_id: str, end_offset: int, now_ms: int
    ) -> None:
        with self.conn:
            self.conn.execute(
                "UPDATE batches SET status=?, error=NULL, updated_ms=? WHERE batch_id=?",
                (BatchStatus.DELIVERED.value, now_ms, batch_id),
            )
            self.conn.execute(
                "UPDATE file_incarnations SET durable_offset=MAX(durable_offset, ?), last_seen_ms=? "
                "WHERE incarnation_id=?",
                (end_offset, now_ms, incarnation_id),
            )

    def mark_batch_failed(
        self,
        batch_id: str,
        error: str,
        now_ms: int,
        next_attempt_ms: int,
        max_attempts: int,
    ) -> str:
        row = self.get_batch(batch_id)
        attempts = int(row["attempt_count"]) if row else 1
        status = BatchStatus.DEAD.value if attempts >= max_attempts else BatchStatus.FAILED.value
        self.conn.execute(
            "UPDATE batches SET status=?, error=?, updated_ms=?, next_attempt_ms=? WHERE batch_id=?",
            (status, error[:1000], now_ms, next_attempt_ms, batch_id),
        )
        return status

    def batch_counts(self) -> dict[str, int]:
        rows = self.conn.execute("SELECT status, COUNT(*) AS count FROM batches GROUP BY status").fetchall()
        counts = {status.value: 0 for status in BatchStatus}
        for row in rows:
            counts[row["status"]] = int(row["count"])
        return counts

    def incarnation_delivery_progress(self, incarnation_id: str) -> dict[str, int]:
        row = self.conn.execute(
            "SELECT COUNT(*) AS total, "
            "SUM(CASE WHEN status=? THEN 1 ELSE 0 END) AS delivered, "
            "SUM(CASE WHEN status IN (?, ?) THEN 1 ELSE 0 END) AS unresolved "
            "FROM batches WHERE incarnation_id=?",
            (
                BatchStatus.DELIVERED.value,
                BatchStatus.PENDING.value,
                BatchStatus.FAILED.value,
                incarnation_id,
            ),
        ).fetchone()
        return {
            "total": int(row["total"] or 0),
            "delivered": int(row["delivered"] or 0),
            "unresolved": int(row["unresolved"] or 0),
        }

    def create_compression_job(self, job: CompressionJob, now_ms: int) -> bool:
        cursor = self.conn.execute(
            "INSERT OR IGNORE INTO compression_jobs("
            "job_id, file_uid, incarnation_id, source_path, archive_path, source_size, status, "
            "attempt_count, error, created_ms, updated_ms, next_attempt_ms"
            ") VALUES(?, ?, ?, ?, ?, ?, ?, 0, NULL, ?, ?, 0)",
            (
                job.job_id,
                job.file_uid,
                job.incarnation_id,
                job.source_path,
                job.archive_path,
                job.source_size,
                job.status,
                now_ms,
                now_ms,
            ),
        )
        return cursor.rowcount == 1

    def get_compression_job(self, job_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM compression_jobs WHERE job_id=?", (job_id,)
        ).fetchone()

    def due_compression_jobs(self, now_ms: int, limit: int = 32) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM compression_jobs WHERE status IN (?, ?) AND next_attempt_ms <= ? "
            "ORDER BY created_ms, rowid LIMIT ?",
            (JobStatus.PENDING.value, JobStatus.FAILED.value, now_ms, limit),
        ).fetchall()

    def claim_compression_job(self, job_id: str, now_ms: int) -> bool:
        cursor = self.conn.execute(
            "UPDATE compression_jobs SET status=?, attempt_count=attempt_count+1, updated_ms=? "
            "WHERE job_id=? AND status IN (?, ?)",
            (
                JobStatus.RUNNING.value,
                now_ms,
                job_id,
                JobStatus.PENDING.value,
                JobStatus.FAILED.value,
            ),
        )
        return cursor.rowcount == 1

    def complete_compression_job(self, job_id: str, now_ms: int) -> None:
        self.conn.execute(
            "UPDATE compression_jobs SET status=?, error=NULL, updated_ms=? WHERE job_id=?",
            (JobStatus.DONE.value, now_ms, job_id),
        )

    def fail_compression_job(
        self, job_id: str, error: str, now_ms: int, next_attempt_ms: int, max_attempts: int
    ) -> str:
        row = self.get_compression_job(job_id)
        attempts = int(row["attempt_count"]) if row else 1
        status = JobStatus.DEAD.value if attempts >= max_attempts else JobStatus.FAILED.value
        self.conn.execute(
            "UPDATE compression_jobs SET status=?, error=?, updated_ms=?, next_attempt_ms=? WHERE job_id=?",
            (status, error[:1000], now_ms, next_attempt_ms, job_id),
        )
        return status

    def compression_counts(self) -> dict[str, int]:
        rows = self.conn.execute(
            "SELECT status, COUNT(*) AS count FROM compression_jobs GROUP BY status"
        ).fetchall()
        counts = {status.value: 0 for status in JobStatus}
        for row in rows:
            counts[row["status"]] = int(row["count"])
        return counts

    def table_counts(self) -> dict[str, int]:
        return {
            "file_identities": int(self.conn.execute("SELECT COUNT(*) FROM file_identities").fetchone()[0]),
            "file_incarnations": int(self.conn.execute("SELECT COUNT(*) FROM file_incarnations").fetchone()[0]),
            "batches": int(self.conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]),
            "compression_jobs": int(
                self.conn.execute("SELECT COUNT(*) FROM compression_jobs").fetchone()[0]
            ),
            "events": int(self.conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]),
        }
