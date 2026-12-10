from __future__ import annotations

import sqlite3
import time
import re
from pathlib import Path
from typing import Protocol

from .model import Batch, IdentityConflictError, Receipt


class DownstreamSink(Protocol):
    def deliver(self, batch: Batch) -> Receipt: ...


class InMemoryDownstream:
    """Deterministic test sink with idempotent batch keys."""

    def __init__(self) -> None:
        self.batches: list[Batch] = []
        self.seen: dict[str, str] = {}
        self.duplicate_count = 0

    def deliver(self, batch: Batch) -> Receipt:
        if batch.batch_id in self.seen:
            if self.seen[batch.batch_id] != batch.payload_sha256:
                raise IdentityConflictError(
                    "same batch id carries different payload",
                    batch_id=batch.batch_id,
                )
            self.duplicate_count += 1
            return Receipt(batch_id=batch.batch_id, duplicate=True, downstream_seq=len(self.batches))
        self.seen[batch.batch_id] = batch.payload_sha256
        self.batches.append(batch)
        return Receipt(batch_id=batch.batch_id, duplicate=False, downstream_seq=len(self.batches))

    @property
    def unique_count(self) -> int:
        return len(self.batches)


class SqliteDownstream:
    """Durable idempotent downstream ledger.

    The ledger is the downstream side's deduplication record. A collector retry after
    an uncertain commit receives ``duplicate=True`` instead of appending the batch again.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.path), timeout=30, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS downstream_receipts (
                batch_id TEXT PRIMARY KEY,
                file_uid TEXT NOT NULL,
                incarnation_id TEXT NOT NULL,
                start_offset INTEGER NOT NULL,
                end_offset INTEGER NOT NULL,
                line_count INTEGER NOT NULL,
                payload_sha256 TEXT NOT NULL,
                accepted_ms INTEGER NOT NULL
            )
            """
        )

    def close(self) -> None:
        self.conn.close()

    def deliver(self, batch: Batch) -> Receipt:
        accepted_ms = time.time_ns() // 1_000_000
        cursor = self.conn.execute(
            "INSERT OR IGNORE INTO downstream_receipts("
            "batch_id, file_uid, incarnation_id, start_offset, end_offset, line_count, "
            "payload_sha256, accepted_ms) VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
            (
                batch.batch_id,
                batch.file_uid,
                batch.incarnation_id,
                batch.start_offset,
                batch.end_offset,
                batch.line_count,
                batch.payload_sha256,
                accepted_ms,
            ),
        )
        if cursor.rowcount == 1:
            return Receipt(batch_id=batch.batch_id, duplicate=False)
        row = self.conn.execute(
            "SELECT payload_sha256 FROM downstream_receipts WHERE batch_id=?",
            (batch.batch_id,),
        ).fetchone()
        if row is None or row["payload_sha256"] != batch.payload_sha256:
            raise IdentityConflictError("batch id collision with different payload", batch_id=batch.batch_id)
        return Receipt(batch_id=batch.batch_id, duplicate=True)

    def unique_count(self) -> int:
        return int(self.conn.execute("SELECT COUNT(*) FROM downstream_receipts").fetchone()[0])

    def batch_ids(self) -> set[str]:
        return {row[0] for row in self.conn.execute("SELECT batch_id FROM downstream_receipts")}


class ScriptedFailureDownstream:
    """Wrap a real sink and fail the first ``fail_times`` calls for each batch."""

    def __init__(self, inner: DownstreamSink, failures: dict[str, int] | int = 1) -> None:
        self.inner = inner
        self.failures = dict(failures) if isinstance(failures, dict) else {}
        self.default_failures = failures if isinstance(failures, int) else 0
        self.attempts: dict[str, int] = {}

    def deliver(self, batch: Batch) -> Receipt:
        attempt = self.attempts.get(batch.batch_id, 0) + 1
        self.attempts[batch.batch_id] = attempt
        remaining = self.failures.get(batch.batch_id, self.default_failures)
        if attempt <= remaining:
            from .model import DownstreamUnavailable

            raise DownstreamUnavailable(
                "scripted downstream failure",
                batch_id=batch.batch_id,
                attempt=attempt,
                remaining=remaining,
            )
        return self.inner.deliver(batch)


class CrashAfterAcceptDownstream:
    """Commit to the durable sink, then simulate a process crash before collector ack."""

    def __init__(self, inner: SqliteDownstream) -> None:
        self.inner = inner
        self.crashed_batch_ids: set[str] = set()

    def deliver(self, batch: Batch) -> Receipt:
        receipt = self.inner.deliver(batch)
        self.crashed_batch_ids.add(batch.batch_id)
        from .model import DurabilityError, ErrorCode

        raise DurabilityError(
            ErrorCode.DOWNSTREAM_UNAVAILABLE,
            "simulated crash after durable downstream accept",
            batch_id=batch.batch_id,
            duplicate=receipt.duplicate,
        )

    def close(self) -> None:
        self.inner.close()


SEQ_PATTERN = re.compile(rb"log-seq=(\d+)")


class RecordedSqliteDownstream:
    """Durable idempotent sink with per-record occurrence audit.

    Batch receipts make collector retries idempotent. The record table is populated
    in the same transaction as the first receipt so a crash after the call cannot
    create a second record occurrence on replay.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.path), timeout=30, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS downstream_receipts (
                batch_id TEXT PRIMARY KEY,
                file_uid TEXT NOT NULL,
                incarnation_id TEXT NOT NULL,
                start_offset INTEGER NOT NULL,
                end_offset INTEGER NOT NULL,
                line_count INTEGER NOT NULL,
                payload_sha256 TEXT NOT NULL,
                accepted_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS downstream_records (
                batch_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                PRIMARY KEY(batch_id, seq)
            );
            CREATE INDEX IF NOT EXISTS idx_downstream_records_seq
                ON downstream_records(seq);
            """
        )

    def close(self) -> None:
        self.conn.close()

    def deliver(self, batch: Batch) -> Receipt:
        accepted_ms = time.time_ns() // 1_000_000
        with self.conn:
            cursor = self.conn.execute(
                "INSERT OR IGNORE INTO downstream_receipts("
                "batch_id, file_uid, incarnation_id, start_offset, end_offset, line_count, "
                "payload_sha256, accepted_ms) VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    batch.batch_id,
                    batch.file_uid,
                    batch.incarnation_id,
                    batch.start_offset,
                    batch.end_offset,
                    batch.line_count,
                    batch.payload_sha256,
                    accepted_ms,
                ),
            )
            if cursor.rowcount == 1:
                payload = batch.payload or b""
                sequences = [int(match.group(1)) for match in SEQ_PATTERN.finditer(payload)]
                self.conn.executemany(
                    "INSERT OR IGNORE INTO downstream_records(batch_id, seq) VALUES(?, ?)",
                    [(batch.batch_id, seq) for seq in sequences],
                )
                return Receipt(batch_id=batch.batch_id, duplicate=False)
            row = self.conn.execute(
                "SELECT payload_sha256 FROM downstream_receipts WHERE batch_id=?",
                (batch.batch_id,),
            ).fetchone()
            if row is None or row["payload_sha256"] != batch.payload_sha256:
                raise IdentityConflictError("batch id collision with different payload", batch_id=batch.batch_id)
            return Receipt(batch_id=batch.batch_id, duplicate=True)

    def unique_batch_count(self) -> int:
        return int(self.conn.execute("SELECT COUNT(*) FROM downstream_receipts").fetchone()[0])

    def record_counts(self) -> dict[int, int]:
        rows = self.conn.execute(
            "SELECT seq, COUNT(*) AS occurrences FROM downstream_records GROUP BY seq"
        ).fetchall()
        return {int(row["seq"]): int(row["occurrences"]) for row in rows}

    def record_sequences(self) -> set[int]:
        return {int(row[0]) for row in self.conn.execute("SELECT DISTINCT seq FROM downstream_records")}
