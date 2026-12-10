from __future__ import annotations

import threading
from collections import OrderedDict, deque
from typing import Callable, Generic, TypeVar

from .model import CapacityError, Limits

T = TypeVar("T")
K = TypeVar("K")
V = TypeVar("V")


class MemoryLedger:
    def __init__(self, limit_bytes: int) -> None:
        if limit_bytes <= 0:
            raise ValueError("memory limit must be positive")
        self.limit_bytes = limit_bytes
        self.used_bytes = 0
        self.peak_bytes = 0
        self._lock = threading.Lock()

    def reserve(self, size: int) -> None:
        if size < 0:
            raise ValueError("size must be non-negative")
        with self._lock:
            if self.used_bytes + size > self.limit_bytes:
                raise CapacityError(
                    "memory budget exceeded",
                    used_bytes=self.used_bytes,
                    requested_bytes=size,
                    limit_bytes=self.limit_bytes,
                )
            self.used_bytes += size
            self.peak_bytes = max(self.peak_bytes, self.used_bytes)

    def release(self, size: int) -> None:
        with self._lock:
            self.used_bytes = max(0, self.used_bytes - size)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {"used_bytes": self.used_bytes, "peak_bytes": self.peak_bytes, "limit_bytes": self.limit_bytes}


class BoundedQueue(Generic[T]):
    def __init__(
        self,
        max_items: int,
        max_bytes: int,
        item_size: Callable[[T], int] | None = None,
        name: str = "queue",
    ) -> None:
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.item_size = item_size or (lambda item: getattr(item, "memory_size", lambda: 256)())
        self.name = name
        self._items: deque[T] = deque()
        self.used_bytes = 0
        self.peak_items = 0
        self.peak_bytes = 0
        self._lock = threading.RLock()

    def put(self, item: T) -> None:
        size = int(self.item_size(item))
        with self._lock:
            if len(self._items) >= self.max_items:
                raise CapacityError(
                    f"{self.name} item limit reached",
                    name=self.name,
                    max_items=self.max_items,
                    current_items=len(self._items),
                )
            if self.used_bytes + size > self.max_bytes:
                raise CapacityError(
                    f"{self.name} byte limit reached",
                    name=self.name,
                    max_bytes=self.max_bytes,
                    used_bytes=self.used_bytes,
                    requested_bytes=size,
                )
            self._items.append(item)
            self.used_bytes += size
            self.peak_items = max(self.peak_items, len(self._items))
            self.peak_bytes = max(self.peak_bytes, self.used_bytes)

    def get(self) -> T:
        with self._lock:
            if not self._items:
                raise IndexError(f"{self.name} is empty")
            item = self._items.popleft()
            self.used_bytes -= int(self.item_size(item))
            return item

    def peek(self) -> T | None:
        with self._lock:
            return self._items[0] if self._items else None

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "items": len(self._items),
                "max_items": self.max_items,
                "bytes": self.used_bytes,
                "max_bytes": self.max_bytes,
                "peak_items": self.peak_items,
                "peak_bytes": self.peak_bytes,
            }


class BoundedLRU(Generic[K, V]):
    def __init__(
        self,
        max_items: int,
        max_bytes: int | None = None,
        value_size: Callable[[V], int] | None = None,
        name: str = "lru",
    ) -> None:
        self.max_items = max_items
        self.max_bytes = max_bytes if max_bytes is not None else max_items * 256
        self.value_size = value_size or (lambda value: getattr(value, "memory_size", lambda: 256)())
        self.name = name
        self._values: OrderedDict[K, V] = OrderedDict()
        self.used_bytes = 0
        self.evictions = 0
        self._lock = threading.RLock()

    def get(self, key: K, default: V | None = None) -> V | None:
        with self._lock:
            if key not in self._values:
                return default
            self._values.move_to_end(key)
            return self._values[key]

    def put(self, key: K, value: V) -> None:
        size = int(self.value_size(value))
        with self._lock:
            if key in self._values:
                old = self._values[key]
                self.used_bytes -= int(self.value_size(old))
                self._values.move_to_end(key)
            self._values[key] = value
            self.used_bytes += size
            while len(self._values) > self.max_items or self.used_bytes > self.max_bytes:
                _, old_value = self._values.popitem(last=False)
                self.used_bytes -= int(self.value_size(old_value))
                self.evictions += 1

    def __contains__(self, key: K) -> bool:
        with self._lock:
            return key in self._values

    def __iter__(self):
        with self._lock:
            return iter(list(self._values.keys()))

    def __len__(self) -> int:
        with self._lock:
            return len(self._values)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "items": len(self._values),
                "max_items": self.max_items,
                "bytes": self.used_bytes,
                "max_bytes": self.max_bytes,
                "evictions": self.evictions,
            }


class OpenHandlePool:
    def __init__(self, limits: Limits, ledger: MemoryLedger | None = None) -> None:
        self.limits = limits
        self.ledger = ledger or MemoryLedger(limits.memory_budget_bytes)
        self._handles: OrderedDict[str, object] = OrderedDict()
        self._handle_bytes = 4096
        self._lock = threading.RLock()

    def acquire(self, key: str, path: str):
        with self._lock:
            if key in self._handles:
                self._handles.move_to_end(key)
                return self._handles[key]
            while len(self._handles) >= self.limits.max_open_files:
                _, handle = self._handles.popitem(last=False)
                self._close_handle(handle)
                self.ledger.release(self._handle_bytes)
            handle = open(path, "rb", buffering=0)
            self.ledger.reserve(self._handle_bytes)
            self._handles[key] = handle
            return handle

    @staticmethod
    def _close_handle(handle: object) -> None:
        close = getattr(handle, "close", None)
        if callable(close):
            close()

    def close_all(self) -> None:
        with self._lock:
            for handle in self._handles.values():
                self._close_handle(handle)
            self._handles.clear()

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "open_files": len(self._handles),
                "max_open_files": self.limits.max_open_files,
                **self.ledger.snapshot(),
            }
