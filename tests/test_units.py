import tempfile
import unittest
from pathlib import Path

from log_rotation_validator.bounded import BoundedLRU, BoundedQueue, MemoryLedger, OpenHandlePool
from log_rotation_validator.disk import DiskGuard, FakeDiskMeter
from log_rotation_validator.downstream import RecordedSqliteDownstream
from log_rotation_validator.identity import fingerprint_path, make_batch_id
from log_rotation_validator.model import Batch, CapacityError, Limits
from log_rotation_validator.storage import DurableStore


class IdentityTests(unittest.TestCase):
    def test_birth_identity_survives_rename_and_changes_for_new_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            active = root / "app.log"
            active.write_bytes(b"first\n")
            first = fingerprint_path(active)

            rotated = root / "app.log.1"
            active.rename(rotated)
            after_rename = fingerprint_path(rotated)
            self.assertEqual(first.key(), after_rename.key())

            active.write_bytes(b"second\n")
            new_active = fingerprint_path(active)
            self.assertNotEqual(first.key(), new_active.key())

    def test_batch_id_is_deterministic_and_offset_sensitive(self) -> None:
        common = ("file-1", "inc-1", 1, 0, 10, "sha")
        first = make_batch_id(*common)
        second = make_batch_id(*common)
        changed_offset = make_batch_id("file-1", "inc-1", 1, 10, 20, "sha")
        self.assertEqual(first, second)
        self.assertNotEqual(first, changed_offset)


class BoundedStructureTests(unittest.TestCase):
    def test_memory_ledger_enforces_real_budget(self) -> None:
        ledger = MemoryLedger(128)
        ledger.reserve(64)
        with self.assertRaises(CapacityError):
            ledger.reserve(65)
        ledger.release(64)
        ledger.reserve(128)
        self.assertEqual(ledger.snapshot()["peak_bytes"], 128)

    def test_queue_limits_items_and_bytes(self) -> None:
        queue = BoundedQueue[int](2, 100, item_size=lambda _value: 10, name="test")
        queue.put(1)
        queue.put(2)
        with self.assertRaises(CapacityError):
            queue.put(3)
        self.assertEqual(queue.get(), 1)
        queue.put(3)
        self.assertEqual(len(queue), 2)

    def test_lru_evicts_old_entries(self) -> None:
        lru = BoundedLRU[str, int](2, max_bytes=10_000, value_size=lambda _value: 1)
        lru.put("a", 1)
        lru.put("b", 2)
        lru.put("c", 3)
        self.assertEqual(set(lru), {"b", "c"})
        self.assertGreaterEqual(lru.evictions, 1)

    def test_open_handle_pool_respects_max_files(self) -> None:
        limits = Limits(max_open_files=2, memory_budget_bytes=100_000)
        pool = OpenHandlePool(limits)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for index in range(3):
                path = root / f"file-{index}.log"
                path.write_bytes(b"x\n")
                pool.acquire(f"file-{index}", str(path))
            snapshot = pool.snapshot()
            self.assertLessEqual(snapshot["open_files"], 2)
            pool.close_all()


class StorageAndDownstreamTests(unittest.TestCase):
    def _batch(self, batch_id: str = "batch-1") -> Batch:
        payload = b"log-seq=1\n"
        return Batch(
            batch_id=batch_id,
            file_uid="file-1",
            incarnation_id="inc-1",
            logical_path="/tmp/app.log",
            generation=1,
            start_offset=0,
            end_offset=len(payload),
            line_count=1,
            payload_sha256="a" * 64,
            payload=payload,
            created_ms=1000,
        )

    def test_batch_ledger_recovery_and_offset_commit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = DurableStore(Path(tmp) / "collector.db")
            identity = type("Identity", (), {"device": 1, "inode": 2, "birth_ns": 3, "ctime_ns": 4})()
            file_uid = store.create_identity(identity, "/tmp/app.log", 1)
            incarnation_id = store.create_incarnation(
                file_uid, "/tmp/app.log", identity, 1, "active", 10, 1
            )
            batch = self._batch()
            self.assertTrue(store.insert_batch_if_absent(batch))
            self.assertFalse(store.insert_batch_if_absent(batch))

            self.assertEqual(store.recover_inflight(2), 0)
            self.assertTrue(store.claim_batch(batch.batch_id, 2))
            self.assertEqual(store.recover_inflight(3), 1)
            self.assertTrue(store.claim_batch(batch.batch_id, 3))
            store.mark_batch_delivered(batch.batch_id, incarnation_id, 10, 4)
            row = store.get_incarnation(incarnation_id)
            self.assertEqual(row["durable_offset"], 10)
            self.assertEqual(store.batch_counts()["delivered"], 1)
            store.close()

    def test_durable_record_sink_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sink = RecordedSqliteDownstream(Path(tmp) / "downstream.db")
            batch = self._batch()
            first = sink.deliver(batch)
            second = sink.deliver(batch)
            self.assertFalse(first.duplicate)
            self.assertTrue(second.duplicate)
            self.assertEqual(sink.record_counts(), {1: 1})
            self.assertEqual(sink.unique_batch_count(), 1)
            sink.close()

    def test_disk_guard_rejects_zero_free_before_write(self) -> None:
        limits = Limits(disk_reserve_bytes=0, disk_max_used_ratio=1.0)
        guard = DiskGuard(FakeDiskMeter(free_bytes=0), limits)
        with self.assertRaises(Exception):
            guard.ensure_can_write("/tmp", 10)
