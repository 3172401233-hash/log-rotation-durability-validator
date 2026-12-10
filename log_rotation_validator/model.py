from __future__ import annotations

import enum
import math
import time
from dataclasses import dataclass, field
from typing import Any, Callable


class ErrorCode(str, enum.Enum):
    CAPACITY_EXCEEDED = "CAPACITY_EXCEEDED"
    DISK_PRESSURE = "DISK_PRESSURE"
    IDENTITY_CONFLICT = "IDENTITY_CONFLICT"
    DOWNSTREAM_UNAVAILABLE = "DOWNSTREAM_UNAVAILABLE"
    COMPRESSION_FAILED = "COMPRESSION_FAILED"
    COLLECTOR_ALREADY_RUNNING = "COLLECTOR_ALREADY_RUNNING"
    INVALID_CONFIG = "INVALID_CONFIG"


class DurabilityError(RuntimeError):
    def __init__(self, code: ErrorCode | str, message: str, **details: Any) -> None:
        super().__init__(message)
        self.code = str(code)
        self.details = details


class CapacityError(DurabilityError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__(ErrorCode.CAPACITY_EXCEEDED, message, **details)


class DiskPressureError(DurabilityError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__(ErrorCode.DISK_PRESSURE, message, **details)


class IdentityConflictError(DurabilityError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__(ErrorCode.IDENTITY_CONFLICT, message, **details)


class DownstreamUnavailable(DurabilityError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__(ErrorCode.DOWNSTREAM_UNAVAILABLE, message, **details)


class CompressionError(DurabilityError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__(ErrorCode.COMPRESSION_FAILED, message, **details)


class CollectorAlreadyRunning(DurabilityError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__(ErrorCode.COLLECTOR_ALREADY_RUNNING, message, **details)


class FileStatus(str, enum.Enum):
    ACTIVE = "active"
    SEALED = "sealed"
    ARCHIVED = "archived"
    RECLAIMED = "reclaimed"
    TRUNCATED = "truncated"
    MISSING = "missing"


class BatchStatus(str, enum.Enum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    DELIVERED = "delivered"
    FAILED = "failed"
    DEAD = "dead"


class JobStatus(str, enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    DEAD = "dead"


class HealthState(str, enum.Enum):
    OK = "ok"
    DEGRADED = "degraded"
    DISK_PRESSURE = "disk_pressure"
    FAILED = "failed"


@dataclass(frozen=True)
class Limits:
    max_open_files: int = 16
    max_file_identities: int = 256
    max_offset_entries: int = 4096
    max_compression_jobs: int = 32
    max_compression_bytes: int = 64 * 1024 * 1024
    max_retry_records: int = 256
    max_inflight_batches: int = 64
    max_batch_bytes: int = 1024 * 1024
    max_line_bytes: int = 256 * 1024
    queue_chunk_bytes: int = 64 * 1024
    max_attempts: int = 8
    disk_reserve_bytes: int = 64 * 1024 * 1024
    disk_max_used_ratio: float = 0.97
    memory_budget_bytes: int = 64 * 1024 * 1024

    def validate(self) -> None:
        positive = {
            "max_open_files": self.max_open_files,
            "max_file_identities": self.max_file_identities,
            "max_offset_entries": self.max_offset_entries,
            "max_compression_jobs": self.max_compression_jobs,
            "max_compression_bytes": self.max_compression_bytes,
            "max_retry_records": self.max_retry_records,
            "max_inflight_batches": self.max_inflight_batches,
            "max_batch_bytes": self.max_batch_bytes,
            "max_line_bytes": self.max_line_bytes,
            "queue_chunk_bytes": self.queue_chunk_bytes,
            "max_attempts": self.max_attempts,
            "memory_budget_bytes": self.memory_budget_bytes,
        }
        for name, value in positive.items():
            if value <= 0:
                raise DurabilityError(ErrorCode.INVALID_CONFIG, f"{name} must be positive", value=value)
        if self.disk_reserve_bytes < 0:
            raise DurabilityError(
                ErrorCode.INVALID_CONFIG,
                "disk_reserve_bytes must be non-negative",
                value=self.disk_reserve_bytes,
            )
        if not 0.0 < self.disk_max_used_ratio <= 1.0:
            raise DurabilityError(
                ErrorCode.INVALID_CONFIG,
                "disk_max_used_ratio must be in (0, 1]",
                value=self.disk_max_used_ratio,
            )
        if self.queue_chunk_bytes > self.max_batch_bytes:
            raise DurabilityError(
                ErrorCode.INVALID_CONFIG,
                "queue_chunk_bytes must not exceed max_batch_bytes",
            )


class RealClock:
    def now_ms(self) -> int:
        return time.time_ns() // 1_000_000

    def monotonic_ns(self) -> int:
        return time.monotonic_ns()


@dataclass
class FakeClock:
    current_ms: int = 0
    monotonic: int = 0

    def now_ms(self) -> int:
        return self.current_ms

    def monotonic_ns(self) -> int:
        return self.monotonic

    def advance_ms(self, milliseconds: int) -> None:
        self.current_ms += int(milliseconds)
        self.monotonic += int(milliseconds) * 1_000_000


Clock = RealClock | FakeClock


def percentile(values: list[float] | tuple[float, ...], percent: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = (len(ordered) - 1) * (percent / 100.0)
    low = math.floor(position)
    high = math.ceil(position)
    if low == high:
        return float(ordered[low])
    return float(ordered[low] + (ordered[high] - ordered[low]) * (position - low))


def backoff_ms(attempt: int, base_ms: int = 10, max_ms: int = 1_000) -> int:
    return min(max_ms, base_ms * (2 ** max(0, attempt - 1)))


@dataclass
class Batch:
    batch_id: str
    file_uid: str
    incarnation_id: str
    logical_path: str
    generation: int
    start_offset: int
    end_offset: int
    line_count: int
    payload_sha256: str
    payload: bytes | None = None
    status: str = BatchStatus.PENDING.value
    attempts: int = 0
    created_ms: int = 0
    next_attempt_ms: int = 0

    def memory_size(self) -> int:
        return len(self.payload or b"") + 512


@dataclass
class CompressionJob:
    job_id: str
    file_uid: str
    incarnation_id: str
    source_path: str
    archive_path: str
    source_size: int
    attempts: int = 0
    status: str = JobStatus.PENDING.value
    error: str | None = None
    created_ms: int = 0
    next_attempt_ms: int = 0

    def memory_size(self) -> int:
        return len(self.source_path) + len(self.archive_path) + 256


@dataclass
class Receipt:
    batch_id: str
    duplicate: bool = False
    downstream_seq: int | None = None


@dataclass
class CycleResult:
    observed_files: int = 0
    batches_read: int = 0
    records_read: int = 0
    bytes_read: int = 0
    delivered: int = 0
    duplicate_deliveries: int = 0
    failed: int = 0
    compression_processed: int = 0
    compression_failures: int = 0
    events: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, int | list[str]]:
        return {
            "observed_files": self.observed_files,
            "batches_read": self.batches_read,
            "records_read": self.records_read,
            "bytes_read": self.bytes_read,
            "delivered": self.delivered,
            "duplicate_deliveries": self.duplicate_deliveries,
            "failed": self.failed,
            "compression_processed": self.compression_processed,
            "compression_failures": self.compression_failures,
            "events": self.events,
        }


@dataclass
class ValidationGate:
    name: str
    required: float | bool
    actual: float | bool
    passed: bool
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "required": self.required,
            "actual": self.actual,
            "passed": self.passed,
            "detail": self.detail,
        }


@dataclass
class ValidationReport:
    ok: bool
    gates: list[ValidationGate] = field(default_factory=list)
    scenarios: list[dict[str, Any]] = field(default_factory=list)
    performance: dict[str, Any] = field(default_factory=dict)
    resources: dict[str, Any] = field(default_factory=dict)
    environment: dict[str, Any] = field(default_factory=dict)
    generated_at_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "gates": [gate.to_dict() for gate in self.gates],
            "scenarios": self.scenarios,
            "performance": self.performance,
            "resources": self.resources,
            "environment": self.environment,
            "generated_at_ms": self.generated_at_ms,
        }
