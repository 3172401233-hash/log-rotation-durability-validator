from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from .model import Clock, Limits, RealClock, DiskPressureError


@dataclass(frozen=True)
class DiskUsage:
    total: int
    used: int
    free: int

    @property
    def used_ratio(self) -> float:
        return 0.0 if self.total <= 0 else self.used / self.total


class DiskMeter(Protocol):
    def usage(self, path: str | Path) -> DiskUsage: ...


class RealDiskMeter:
    def usage(self, path: str | Path) -> DiskUsage:
        usage = shutil.disk_usage(path)
        return DiskUsage(total=usage.total, used=usage.used, free=usage.free)


class FakeDiskMeter:
    def __init__(self, free_bytes: int, total_bytes: int = 100 * 1024 * 1024 * 1024) -> None:
        self.free_bytes = int(free_bytes)
        self.total_bytes = int(total_bytes)
        self.checks = 0

    def usage(self, path: str | Path) -> DiskUsage:
        self.checks += 1
        free = min(self.free_bytes, self.total_bytes)
        return DiskUsage(
            total=self.total_bytes,
            used=max(0, self.total_bytes - free),
            free=max(0, free),
        )

    def set_free(self, free_bytes: int) -> None:
        self.free_bytes = int(free_bytes)


@dataclass
class DiskGateStatus:
    ok: bool
    free_bytes: int
    required_bytes: int
    used_ratio: float
    reason: str = ""


class DiskGuard:
    def __init__(
        self,
        meter: DiskMeter | None = None,
        limits: Limits | None = None,
        clock: Clock | None = None,
        cache_ttl_ms: int = 0,
    ) -> None:
        self.meter = meter or RealDiskMeter()
        self.limits = limits or Limits()
        self.clock = clock or RealClock()
        self.cache_ttl_ms = cache_ttl_ms
        self._cached: DiskGateStatus | None = None
        self._checked_at_ms = -1
        self.rejections = 0

    def invalidate(self) -> None:
        self._cached = None
        self._checked_at_ms = -1

    def current(self, path: str | Path, estimated_bytes: int = 0, force: bool = False) -> DiskGateStatus:
        now_ms = self.clock.now_ms()
        if (
            not force
            and self._cached is not None
            and self.cache_ttl_ms > 0
            and now_ms - self._checked_at_ms < self.cache_ttl_ms
        ):
            cached = self._cached
            required = self.limits.disk_reserve_bytes + max(0, estimated_bytes)
            if cached.required_bytes != required:
                return DiskGateStatus(
                    cached.ok and cached.free_bytes >= required,
                    cached.free_bytes,
                    required,
                    cached.used_ratio,
                    cached.reason,
                )
            return cached

        usage = self.meter.usage(path)
        required = self.limits.disk_reserve_bytes + max(0, estimated_bytes)
        reason = ""
        ok = True
        if usage.free < required:
            ok = False
            reason = f"free {usage.free} bytes below required {required}"
        elif usage.used_ratio >= self.limits.disk_max_used_ratio:
            ok = False
            reason = f"used ratio {usage.used_ratio:.4f} >= {self.limits.disk_max_used_ratio:.4f}"
        status = DiskGateStatus(ok, usage.free, required, usage.used_ratio, reason)
        self._cached = status
        self._checked_at_ms = now_ms
        return status

    def ensure_can_write(self, path: str | Path, estimated_bytes: int = 0) -> DiskGateStatus:
        status = self.current(path, estimated_bytes)
        if not status.ok:
            self.rejections += 1
            raise DiskPressureError(
                "disk watermark gate rejected write",
                path=str(path),
                free_bytes=status.free_bytes,
                required_bytes=status.required_bytes,
                used_ratio=status.used_ratio,
                reason=status.reason,
            )
        return status
