from __future__ import annotations

import os
import random
import tempfile
import time
from pathlib import Path
from typing import Any

from .archiver import Archiver, GzipCompressor
from .bounded import BoundedLRU, BoundedQueue
from .collector import LogCollector
from .disk import DiskGuard, FakeDiskMeter, RealDiskMeter
from .downstream import (
    CrashAfterAcceptDownstream,
    RecordedSqliteDownstream,
    SqliteDownstream,
)
from .identity import PhysicalIdentity, fingerprint_path
from .model import CompressionJob, FakeClock, Limits
from .storage import DurableStore
from .writer import LogWriter


def test_limits(**overrides: Any) -> Limits:
    values = {"disk_reserve_bytes": 0, "disk_max_used_ratio": 1.0}
    values.update(overrides)
    return Limits(**values)


def make_clock(seed: int = 1) -> FakeClock:
    return FakeClock(current_ms=1_700_000_000_000 + seed * 1000, monotonic=seed * 1_000_000)


def log_line(seq: int, tag: str = "case") -> bytes:
    return f"log-seq={seq:012d} tag={tag} pad={'q' * 48}\n".encode("utf-8")


def audit_records(sink: RecordedSqliteDownstream, expected: set[int] | list[int]) -> list[str]:
    expected_set = set(expected)
    counts = sink.record_counts()
    violations: list[str] = []
    missing = sorted(expected_set - set(counts))
    extra = sorted(set(counts) - expected_set)
    duplicated = sorted(seq for seq, count in counts.items() if count != 1)
    if missing:
        violations.append(f"missing_records={missing[:10]} total={len(missing)}")
    if extra:
        violations.append(f"extra_records={extra[:10]} total={len(extra)}")
    if duplicated:
        violations.append(f"duplicated_records={duplicated[:10]} total={len(duplicated)}")
    return violations


def open_world(root: Path, limits: Limits | None = None, clock: FakeClock | None = None):
    limits = limits or test_limits()
    clock = clock or make_clock()
    state = root / ".log-collector-state"
    state.mkdir(parents=True, exist_ok=True)
    disk = DiskGuard(FakeDiskMeter(free_bytes=10**12, total_bytes=10**12), limits, clock)
    store = DurableStore(state / "collector.sqlite")
    sink = RecordedSqliteDownstream(state / "downstream.sqlite")
    collector = LogCollector(
        root,
        limits=limits,
        clock=clock,
        store=store,
        downstream=sink,
        disk_guard=disk,
    )
    writer = LogWriter(root / "app.log", disk, limits, clock)
    return {
        "root": root,
        "state": state,
        "limits": limits,
        "clock": clock,
        "disk": disk,
        "store": store,
        "sink": sink,
        "collector": collector,
        "writer": writer,
    }


def restart_world(world: dict[str, Any]) -> None:
    world["collector"].close()
    world["store"].close()
    world["sink"].close()
    state = world["state"]
    world["store"] = DurableStore(state / "collector.sqlite")
    world["sink"] = RecordedSqliteDownstream(state / "downstream.sqlite")
    world["collector"] = LogCollector(
        world["root"],
        limits=world["limits"],
        clock=world["clock"],
        store=world["store"],
        downstream=world["sink"],
        disk_guard=world["disk"],
    )


def close_world(world: dict[str, Any]) -> None:
    world["writer"].close()
    world["collector"].close()
    world["store"].close()
    world["sink"].close()


def scenario_basic_rotation_and_restart() -> dict[str, Any]:
    started = time.perf_counter_ns()
    with tempfile.TemporaryDirectory(prefix="lrv-basic-") as tmp:
        root = Path(tmp)
        world = open_world(root)
        expected: list[int] = []
        try:
            writer = world["writer"]
            collector = world["collector"]
            clock = world["clock"]
            sink = world["sink"]

            for seq in range(0, 40):
                writer.append(log_line(seq, "gen-a"))
                expected.append(seq)
            writer.flush()
            collector.poll_once(clock.now_ms())
            writer.rotate()

            for seq in range(40, 80):
                writer.append(log_line(seq, "gen-b"))
                expected.append(seq)
            writer.flush()
            collector.drain()

            restart_world(world)
            collector = world["collector"]
            sink = world["sink"]
            collector.drain()

            writer.rotate()
            for seq in range(80, 120):
                writer.append(log_line(seq, "gen-c"))
                expected.append(seq)
            writer.flush()
            collector.drain()

            writer.rotate()
            for seq in range(120, 160):
                writer.append(log_line(seq, "gen-d"))
                expected.append(seq)
            writer.flush()
            collector.drain()

            jobs = collector.enqueue_sealed_files(clock.now_ms())
            archival = collector.process_archival(clock.now_ms(), max_jobs=10)
            reclaimed = collector.reclaim_ready_sources(clock.now_ms())
            collector.poll_once(clock.now_ms())

            violations = audit_records(sink, expected)
            identities = world["store"].table_counts()
            identity_rows = world["store"].conn.execute(
                "SELECT file_uid, device, inode, birth_ns FROM file_identities ORDER BY created_ms"
            ).fetchall()
            uid_count = len({row["file_uid"] for row in identity_rows})
            physical_keys = [
                (row["device"], row["inode"], row["birth_ns"]) for row in identity_rows
            ]
            offset_violations: list[str] = []
            for inc in world["store"].conn.execute("SELECT * FROM file_incarnations"):
                batches = world["store"].conn.execute(
                    "SELECT start_offset, end_offset FROM batches WHERE incarnation_id=? "
                    "ORDER BY start_offset",
                    (inc["incarnation_id"],),
                ).fetchall()
                previous_end = 0
                for batch in batches:
                    if batch["start_offset"] < previous_end:
                        offset_violations.append(inc["incarnation_id"])
                    previous_end = max(previous_end, batch["end_offset"])
            if len(physical_keys) != len(set(physical_keys)):
                violations.append("physical identity key reused")
            if uid_count != len(identity_rows):
                violations.append("file_uid reused")
            if offset_violations:
                violations.append(f"overlapping_offsets={offset_violations[:5]}")
            if archival.compression_processed != len(jobs) or archival.compression_failures:
                violations.append(
                    f"archival jobs={len(jobs)} processed={archival.compression_processed} "
                    f"failures={archival.compression_failures}"
                )
            if reclaimed != len(jobs):
                violations.append(f"reclaimed={reclaimed} expected={len(jobs)}")
            gz_count = len(list(root.glob("*.gz")))
            if gz_count != len(jobs):
                violations.append(f"gz_count={gz_count} jobs={len(jobs)}")

            passed = not violations
            return {
                "name": "rotation_crash_exactly_once",
                "passed": passed,
                "duration_ms": (time.perf_counter_ns() - started) / 1_000_000,
                "violations": violations,
                "metrics": {
                    "expected_records": len(expected),
                    "unique_downstream_batches": sink.unique_batch_count(),
                    "file_identities": identity_rows.__len__(),
                    "compression_jobs": len(jobs),
                    "reclaimed_sources": reclaimed,
                    "gzip_files": gz_count,
                    "store": identities,
                    "resource": collector.resource_snapshot(),
                },
            }
        finally:
            close_world(world)


def scenario_rotation_recovery_timing() -> dict[str, Any]:
    started = time.perf_counter_ns()
    with tempfile.TemporaryDirectory(prefix="lrv-recovery-") as tmp:
        root = Path(tmp)
        world = open_world(root)
        try:
            writer = world["writer"]
            collector = world["collector"]
            clock = world["clock"]
            sink = world["sink"]
            for seq in range(0, 100):
                writer.append(log_line(seq, "before-rotation"))
            writer.flush()
            collector.drain()

            recovery_started = time.perf_counter_ns()
            archive = writer.rotate()
            for seq in range(100, 124):
                writer.append(log_line(seq, "after-rotation"))
            writer.flush()
            cycle = collector.poll_once(clock.now_ms())
            recovery_ms = (time.perf_counter_ns() - recovery_started) / 1_000_000
            violations = audit_records(sink, range(0, 124))
            if cycle.records_read < 24:
                violations.append(f"new_records_read={cycle.records_read}")
            if recovery_ms > 5_000:
                violations.append(f"recovery_ms={recovery_ms:.3f} > 5000")
            return {
                "name": "rotation_recovery_under_5s",
                "passed": not violations,
                "duration_ms": (time.perf_counter_ns() - started) / 1_000_000,
                "recovery_ms": recovery_ms,
                "threshold_ms": 5_000,
                "violations": violations,
                "metrics": {"archive": archive.name, "cycle": cycle.to_dict()},
            }
        finally:
            close_world(world)


def scenario_inode_reuse_identity() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="lrv-inode-") as tmp:
        root = Path(tmp)
        world = open_world(root)
        try:
            writer = world["writer"]
            collector = world["collector"]
            sink = world["sink"]
            path = root / "app.log"
            for seq in range(0, 20):
                writer.append(log_line(seq, "old-inode"))
            writer.flush()
            collector.drain()
            old_identity = fingerprint_path(path)
            old_row = world["store"].find_incarnation(str(path), old_identity)
            old_uid = old_row["file_uid"]
            old_generation = int(old_row["generation"])

            writer.close()
            os.unlink(path)
            for index in range(80):
                (root / f"filler-{index}.log").write_bytes(b"filler\n")
            writer = LogWriter(path, world["disk"], world["limits"], world["clock"])
            world["writer"] = writer
            for seq in range(1000, 1020):
                writer.append(log_line(seq, "reused-name"))
            writer.flush()
            collector.drain()

            new_identity = fingerprint_path(path)
            new_row = world["store"].find_incarnation(str(path), new_identity)
            new_uid = new_row["file_uid"]
            violations = audit_records(sink, list(range(0, 20)) + list(range(1000, 1020)))
            if old_uid == new_uid:
                violations.append("new file reused old file_uid")
            if int(new_row["generation"]) != 1 or int(new_row["read_offset"]) <= 0:
                violations.append(
                    f"new incarnation offset/generation invalid gen={new_row['generation']} "
                    f"offset={new_row['read_offset']}"
                )
            collision = PhysicalIdentity(
                device=old_identity.device,
                inode=old_identity.inode,
                birth_ns=old_identity.birth_ns + 1_000_000,
                ctime_ns=old_identity.ctime_ns,
            )
            if world["store"].get_identity_by_physical(collision) is not None:
                violations.append("different birth time incorrectly mapped to old identity")
            return {
                "name": "inode_reuse_does_not_reuse_offset",
                "passed": not violations,
                "violations": violations,
                "metrics": {
                    "old_uid": old_uid,
                    "new_uid": new_uid,
                    "old_physical": old_identity.canonical(),
                    "new_physical": new_identity.canonical(),
                    "old_generation": old_generation,
                    "new_read_offset": int(new_row["read_offset"]),
                },
            }
        finally:
            close_world(world)


def scenario_truncation_generation() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="lrv-truncate-") as tmp:
        root = Path(tmp)
        world = open_world(root)
        try:
            writer = world["writer"]
            collector = world["collector"]
            clock = world["clock"]
            sink = world["sink"]
            path = root / "app.log"
            for seq in range(0, 30):
                writer.append(log_line(seq, "before-truncate"))
            writer.flush()
            collector.drain()

            collector.notify_truncate(path)
            writer.truncate()
            rows = collector.reconcile(clock.now_ms())
            if not rows:
                raise AssertionError("reconcile returned no rows after truncate")

            for seq in range(100, 110):
                writer.append(log_line(seq, "after-truncate"))
            writer.flush()
            collector.drain()

            violations = audit_records(sink, list(range(0, 30)) + list(range(100, 110)))
            incarnations = world["store"].conn.execute(
                "SELECT generation, status, read_offset, size FROM file_incarnations "
                "WHERE file_uid=(SELECT file_uid FROM file_incarnations ORDER BY first_seen_ms, rowid LIMIT 1)"
                " ORDER BY generation"
            ).fetchall()
            if len(incarnations) != 2:
                violations.append(f"expected two generations, got {len(incarnations)}")
            if incarnations and incarnations[0]["status"] != "truncated":
                violations.append(f"old generation status={incarnations[0]['status']}")
            if incarnations and int(incarnations[1]["read_offset"]) != int(incarnations[1]["size"]):
                violations.append("new generation did not consume its own bytes")
            return {
                "name": "truncation_starts_new_offset_generation",
                "passed": not violations,
                "violations": violations,
                "metrics": {"generations": [dict(row) for row in incarnations]},
            }
        finally:
            close_world(world)


def scenario_disk_pressure_gate() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="lrv-disk-") as tmp:
        root = Path(tmp)
        clock = make_clock(4)
        meter = FakeDiskMeter(free_bytes=0, total_bytes=100 * 1024 * 1024)
        limits = test_limits(disk_reserve_bytes=0, disk_max_used_ratio=1.0)
        guard = DiskGuard(meter, limits, clock)
        writer = LogWriter(root / "app.log", guard, limits, clock)
        violations: list[str] = []
        rejected = False
        try:
            writer.append(log_line(1, "full"))
        except Exception as exc:
            rejected = type(exc).__name__ == "DiskPressureError"
            if not rejected:
                violations.append(f"unexpected exception {type(exc).__name__}: {exc}")
        if not rejected:
            violations.append("write was accepted while free bytes were zero")
        if (root / "app.log").stat().st_size != 0:
            violations.append("writer touched file bytes before disk gate accepted")

        meter.set_free(10**9)
        guard.invalidate()
        writer.append(log_line(2, "recovered"))
        writer.flush()
        if b"log-seq=000000000002" not in (root / "app.log").read_bytes():
            violations.append("write after disk recovery missing")

        strict_limits = test_limits(disk_reserve_bytes=1024, disk_max_used_ratio=0.99)
        strict_guard = DiskGuard(FakeDiskMeter(free_bytes=512), strict_limits, clock)
        strict_writer = LogWriter(root / "strict.log", strict_guard, strict_limits, clock)
        reserve_rejected = False
        try:
            strict_writer.append(log_line(3, "reserve"))
        except Exception as exc:
            reserve_rejected = type(exc).__name__ == "DiskPressureError"
        if not reserve_rejected:
            violations.append("reserve watermark did not reject near-full disk")
        writer.close()
        strict_writer.close()
        return {
            "name": "disk_pressure_exposed_before_accept",
            "passed": not violations,
            "violations": violations,
            "metrics": {"meter_checks": meter.checks, "guard_rejections": guard.rejections},
        }


def scenario_compression_failure_does_not_block() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="lrv-compress-") as tmp:
        root = Path(tmp)
        world = open_world(root, clock=make_clock(5))
        try:
            limits = world["limits"]
            clock = world["clock"]
            store = world["store"]
            sink = world["sink"]
            guard = world["disk"]
            compressor = GzipCompressor(chunk_size=4096)
            compressor.fail_times = 2
            archiver = Archiver(store, limits, guard, clock, compressor)
            collector = LogCollector(
                root,
                limits=limits,
                clock=clock,
                store=store,
                downstream=sink,
                disk_guard=guard,
                archiver=archiver,
            )
            world["collector"] = collector
            writer = world["writer"]
            for seq in range(0, 100):
                writer.append(log_line(seq, "compress-old"))
            writer.flush()
            collector.drain()
            archive = writer.rotate()
            for seq in range(100, 200):
                writer.append(log_line(seq, "compress-new"))
            writer.flush()
            collector.poll_once(clock.now_ms())

            jobs = collector.enqueue_sealed_files(clock.now_ms())
            first = collector.process_archival(clock.now_ms(), max_jobs=1)
            if first.compression_failures != 1:
                return {"name": "compression_failure_nonblocking", "passed": False,
                        "violations": ["first compression failure not recorded"], "metrics": {}}

            writer.append(log_line(200, "during-compression-retry"))
            writer.flush()
            collection = collector.poll_once(clock.now_ms())
            if collection.failed != 0 or collection.records_read < 1:
                return {
                    "name": "compression_failure_nonblocking",
                    "passed": False,
                    "violations": [f"collection blocked or failed: {collection.to_dict()}"],
                    "metrics": {},
                }

            clock.advance_ms(50)
            second = collector.process_archival(clock.now_ms(), max_jobs=1)
            clock.advance_ms(50)
            third = collector.process_archival(clock.now_ms(), max_jobs=1)
            collector.drain()
            reclaimed = collector.reclaim_ready_sources(clock.now_ms())
            violations = audit_records(sink, range(0, 201))
            gz_path = Path(str(archive) + ".gz")
            if third.compression_processed != 1:
                violations.append(f"final archival cycle={third.to_dict()}")
            if archiver.failures != 2 or compressor.attempts != 3:
                violations.append(
                    f"retry accounting failures={archiver.failures} attempts={compressor.attempts}"
                )
            if not gz_path.is_file():
                violations.append(f"missing compressed archive {gz_path}")
            if archive.exists():
                violations.append("source was not reclaimed after verified archive and delivery")
            if reclaimed != 1:
                violations.append(f"reclaimed={reclaimed}")
            if len(archiver.queue) != 0:
                violations.append(f"compression queue remains {len(archiver.queue)} jobs")
            return {
                "name": "compression_failure_nonblocking",
                "passed": not violations,
                "violations": violations,
                "metrics": {
                    "compressor_attempts": compressor.attempts,
                    "archiver_failures": archiver.failures,
                    "queue_snapshot": archiver.queue.snapshot(),
                    "archive_bytes": gz_path.stat().st_size if gz_path.exists() else 0,
                    "collection_cycle": collection.to_dict(),
                },
            }
        finally:
            close_world(world)


def scenario_crash_after_downstream_accept() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="lrv-crash-") as tmp:
        root = Path(tmp)
        clock = make_clock(6)
        limits = test_limits()
        state = root / ".log-collector-state"
        state.mkdir(parents=True, exist_ok=True)
        store = DurableStore(state / "collector.sqlite")
        durable_sink = RecordedSqliteDownstream(state / "downstream.sqlite")
        crash_sink = CrashAfterAcceptDownstream(durable_sink)
        disk = DiskGuard(RealDiskMeter(), limits, clock)
        collector = LogCollector(
            root, limits=limits, clock=clock, store=store,
            downstream=crash_sink, disk_guard=disk,
        )
        writer = LogWriter(root / "app.log", disk, limits, clock)
        try:
            for seq in range(0, 24):
                writer.append(log_line(seq, "crash-window"))
            writer.flush()
            collector.poll_once(clock.now_ms())
            counts_after_crash = store.batch_counts()
            if counts_after_crash.get("failed", 0) < 1:
                return {"name": "crash_after_accept_retry", "passed": False,
                        "violations": ["batch was not marked retryable after simulated crash"], "metrics": {}}
            collector.close()
            store.close()
            crash_sink.close()

            store2 = DurableStore(state / "collector.sqlite")
            sink2 = RecordedSqliteDownstream(state / "downstream.sqlite")
            collector2 = LogCollector(
                root, limits=limits, clock=clock, store=store2,
                downstream=sink2, disk_guard=disk,
            )
            drained = collector2.drain()
            violations = audit_records(sink2, range(0, 24))
            if drained.duplicate_deliveries < 1:
                violations.append(f"restart did not observe idempotent duplicate: {drained.to_dict()}")
            if sink2.record_counts() and any(count != 1 for count in sink2.record_counts().values()):
                violations.append("record occurrence count is not exactly one")
            result = {
                "name": "crash_after_accept_retry",
                "passed": not violations,
                "violations": violations,
                "metrics": {
                    "after_crash_batch_counts": counts_after_crash,
                    "restart_cycle": drained.to_dict(),
                    "unique_batches": sink2.unique_batch_count(),
                    "record_counts": sink2.record_counts(),
                },
            }
            collector2.close()
            store2.close()
            sink2.close()
            writer.close()
            return result
        except Exception:
            writer.close()
            collector.close()
            store.close()
            durable_sink.close()
            raise


def scenario_leader_lock() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="lrv-lock-") as tmp:
        root = Path(tmp)
        first = LogCollector(root)
        second = LogCollector(root)
        violations: list[str] = []
        first.acquire_leader()
        second_acquired = False
        try:
            second.acquire_leader()
        except Exception as exc:
            second_acquired = type(exc).__name__ == "CollectorAlreadyRunning"
        if not second_acquired:
            violations.append("second collector acquired leader lock")
        first.close()
        third = LogCollector(root)
        try:
            third.acquire_leader()
            third.close()
        except Exception as exc:
            violations.append(f"lock was not released after close: {exc}")
        second.close()
        return {"name": "single_collector_leader_lock", "passed": not violations,
                "violations": violations, "metrics": {}}


def scenario_resource_caps() -> dict[str, Any]:
    violations: list[str] = []
    queue = BoundedQueue(2, 10_000, name="probe-queue")
    for index in range(2):
        queue.put(CompressionJob(
            job_id=f"j{index}", file_uid="f", incarnation_id="i",
            source_path=f"/tmp/source-{index}.log", archive_path=f"/tmp/source-{index}.log.gz",
            source_size=10,
        ))
    queue_rejected = False
    try:
        queue.put(CompressionJob(
            job_id="j2", file_uid="f", incarnation_id="i",
            source_path="/tmp/source-2.log", archive_path="/tmp/source-2.log.gz", source_size=10,
        ))
    except Exception as exc:
        queue_rejected = type(exc).__name__ == "CapacityError"
    if not queue_rejected:
        violations.append("compression queue item cap not enforced")

    lru = BoundedLRU[str, int](2, max_bytes=10_000, value_size=lambda value: 128, name="probe-lru")
    lru.put("a", 1)
    lru.put("b", 2)
    lru.put("c", 3)
    if len(lru) != 2 or lru.evictions < 1 or "a" in lru:
        violations.append("offset LRU did not evict bounded entries")

    with tempfile.TemporaryDirectory(prefix="lrv-caps-") as tmp:
        root = Path(tmp)
        limits = Limits(
            max_open_files=2,
            max_compression_jobs=2,
            max_compression_bytes=4_096,
            max_retry_records=2,
            max_offset_entries=2,
            memory_budget_bytes=12_288,
            disk_reserve_bytes=0,
            disk_max_used_ratio=1.0,
        )
        world = open_world(root, limits=limits, clock=make_clock(8))
        try:
            for name in ("a.log", "b.log", "c.log"):
                with (root / name).open("wb") as handle:
                    for seq in range(10):
                        handle.write(log_line(abs(hash(name + str(seq))) % 1_000_000, name))
            world["collector"].poll_once(world["clock"].now_ms())
            snapshot = world["collector"].resource_snapshot()
            open_files = int(snapshot["open_handles"]["open_files"])
            if open_files > limits.max_open_files:
                violations.append(f"open files={open_files} > {limits.max_open_files}")
            memory_used = int(snapshot["memory_ledger"]["used_bytes"])
            if memory_used > limits.memory_budget_bytes:
                violations.append(f"memory={memory_used} > {limits.memory_budget_bytes}")
            return {
                "name": "real_memory_and_queue_caps",
                "passed": not violations,
                "violations": violations,
                "metrics": snapshot,
            }
        finally:
            close_world(world)


def run_seed_matrix(seeds: tuple[int, ...] = (1, 2, 3, 4)) -> list[dict[str, Any]]:
    results = []
    for seed in seeds:
        rng = random.Random(seed * 7919 + 17)
        with tempfile.TemporaryDirectory(prefix=f"lrv-seed-{seed}-") as tmp:
            root = Path(tmp)
            clock = make_clock(seed)
            limits = test_limits()
            meter = FakeDiskMeter(free_bytes=10**12, total_bytes=10**12)
            disk = DiskGuard(meter, limits, clock)
            state = root / ".log-collector-state"
            state.mkdir(parents=True, exist_ok=True)
            store = DurableStore(state / "collector.sqlite")
            sink = RecordedSqliteDownstream(state / "downstream.sqlite")
            collector = LogCollector(
                root, limits=limits, clock=clock, store=store, downstream=sink, disk_guard=disk
            )
            writer = LogWriter(root / "app.log", disk, limits, clock)
            expected: list[int] = []
            next_seq = seed * 100_000
            rotations = 0
            restarts = 0
            disk_rejections = 0
            violations: list[str] = []
            try:
                for step in range(36):
                    action = rng.randrange(8)
                    if action in (0, 1, 2):
                        count = rng.randint(1, 18)
                        for _ in range(count):
                            seq = next_seq
                            next_seq += 1
                            try:
                                writer.append(log_line(seq, f"seed-{seed}"))
                                expected.append(seq)
                            except Exception:
                                disk_rejections += 1
                        writer.flush()
                    elif action == 3:
                        collector.poll_once(clock.now_ms())
                    elif action == 4:
                        writer.rotate()
                        rotations += 1
                    elif action == 5:
                        collector.drain()
                    elif action == 6:
                        collector.close()
                        store.close()
                        sink.close()
                        store = DurableStore(state / "collector.sqlite")
                        sink = RecordedSqliteDownstream(state / "downstream.sqlite")
                        collector = LogCollector(
                            root, limits=limits, clock=clock, store=store,
                            downstream=sink, disk_guard=disk,
                        )
                        restarts += 1
                    else:
                        meter.set_free(0)
                        disk.invalidate()
                        try:
                            writer.append(log_line(next_seq, "disk-pressure"))
                            next_seq += 1
                            expected.append(next_seq - 1)
                        except Exception:
                            disk_rejections += 1
                        meter.set_free(10**12)
                        disk.invalidate()

                    if step % 9 == 8:
                        collector.drain()
                        clock.advance_ms(30)

                collector.drain()
                collector.enqueue_sealed_files(clock.now_ms())
                for _ in range(20):
                    archival = collector.process_archival(clock.now_ms(), max_jobs=4)
                    if archival.compression_processed == 0 and archival.compression_failures == 0:
                        break
                    clock.advance_ms(20)
                collector.reclaim_ready_sources(clock.now_ms())
                collector.drain()

                violations.extend(audit_records(sink, expected))
                counts = sink.record_counts()
                if len(counts) != len(expected):
                    violations.append(f"audited {len(counts)} records expected {len(expected)}")
                result = {
                    "seed": seed,
                    "passed": not violations,
                    "violations": violations,
                    "metrics": {
                        "accepted_records": len(expected),
                        "downstream_records": len(counts),
                        "rotations": rotations,
                        "restarts": restarts,
                        "disk_rejections": disk_rejections,
                        "batches": store.batch_counts(),
                        "compression": store.compression_counts(),
                        "file_identities": store.table_counts()["file_identities"],
                    },
                }
            finally:
                writer.close()
                collector.close()
                store.close()
                sink.close()
            results.append(result)
    return results


def run_core_scenarios() -> list[dict[str, Any]]:
    return [
        scenario_basic_rotation_and_restart(),
        scenario_rotation_recovery_timing(),
        scenario_inode_reuse_identity(),
        scenario_truncation_generation(),
        scenario_disk_pressure_gate(),
        scenario_compression_failure_does_not_block(),
        scenario_crash_after_downstream_accept(),
        scenario_leader_lock(),
        scenario_resource_caps(),
    ]
