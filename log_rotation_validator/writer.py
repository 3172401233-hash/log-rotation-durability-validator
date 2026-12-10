from __future__ import annotations

import os
from pathlib import Path

from .disk import DiskGuard
from .identity import fsync_directory
from .model import Limits, RealClock, CapacityError


class LogWriter:
    def __init__(
        self,
        path: str | Path,
        disk_guard: DiskGuard,
        limits: Limits | None = None,
        clock=None,
        buffering: int = 8192,
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.disk_guard = disk_guard
        self.limits = limits or Limits()
        self.limits.validate()
        self.clock = clock or RealClock()
        self.buffering = buffering
        self._file = open(self.path, "ab", buffering=buffering)
        self.events_written = 0
        self.bytes_written = 0

    @staticmethod
    def encode(line: str | bytes) -> bytes:
        if isinstance(line, bytes):
            return line
        return line.encode("utf-8")

    def append(self, line: str | bytes, durable: bool = False) -> int:
        data = self.encode(line)
        if not data.endswith(b"\n"):
            data += b"\n"
        if len(data) > self.limits.max_line_bytes:
            raise CapacityError(
                "log line exceeds max_line_bytes",
                line_bytes=len(data),
                max_line_bytes=self.limits.max_line_bytes,
            )
        self.disk_guard.ensure_can_write(self.path.parent, len(data))
        self._file.write(data)
        if durable:
            self._file.flush()
            os.fsync(self._file.fileno())
        self.events_written += 1
        self.bytes_written += len(data)
        return len(data)

    def append_batch(self, lines: list[str | bytes], durable: bool = False) -> int:
        encoded = [self.encode(line) for line in lines]
        normalized = [
            item if item.endswith(b"\n") else item + b"\n"
            for item in encoded
        ]
        payload = normalized[0] if len(normalized) == 1 else b"".join(normalized)
        if len(payload) > self.limits.max_batch_bytes:
            raise CapacityError(
                "write batch exceeds max_batch_bytes",
                batch_bytes=len(payload),
                max_batch_bytes=self.limits.max_batch_bytes,
            )
        self.disk_guard.ensure_can_write(self.path.parent, len(payload))
        self._file.write(payload)
        if durable:
            self._file.flush()
            os.fsync(self._file.fileno())
        self.events_written += len(lines)
        self.bytes_written += len(payload)
        return len(payload)

    def flush(self) -> None:
        self._file.flush()

    def fsync(self) -> None:
        self._file.flush()
        os.fsync(self._file.fileno())

    def rotate(self, archive_path: str | Path | None = None) -> Path:
        self.flush()
        self._file.close()
        if archive_path is None:
            archive_path = self.path.with_name(self.path.name + ".1")
        archive = Path(archive_path)
        archive.parent.mkdir(parents=True, exist_ok=True)
        if archive.exists():
            counter = 2
            while True:
                candidate = self.path.with_name(f"{self.path.name}.{counter}")
                if not candidate.exists():
                    archive = candidate
                    break
                counter += 1
        os.replace(self.path, archive)
        fsync_directory(self.path.parent)
        self._file = open(self.path, "ab", buffering=self.buffering)
        return archive

    def truncate(self) -> None:
        self.flush()
        self._file.close()
        with open(self.path, "wb") as handle:
            handle.truncate(0)
        self._file = open(self.path, "ab", buffering=self.buffering)
        fsync_directory(self.path.parent)

    def close(self) -> None:
        if not self._file.closed:
            self._file.close()
