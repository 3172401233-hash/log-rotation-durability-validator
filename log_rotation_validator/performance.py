from __future__ import annotations

import gc
import os
import statistics
import sys
import tempfile
import time
from pathlib import Path

from .collector import LogCollector
from .baseline import NaiveDownstream, NaivePathOffsetTailer
from .disk import DiskGuard, RealDiskMeter
from .downstream import SqliteDownstream
from .model import Limits, RealClock, percentile
from .storage import DurableStore
from .writer import LogWriter


PROJECT_ROOT = Path(__file__).resolve().parent.parent


def pin_to_quiet_cpu() -> set[int] | None:
    """Pin a microbenchmark to one CPU to reduce scheduler migration noise."""
    if sys.platform != "linux":
        return None
    try:
        cpus = sorted(os.sched_getaffinity(0))
        if len(cpus) <= 1:
            return None
        previous = set(cpus)
        os.sched_setaffinity(0, {cpus[-1]})
        return previous
    except (AttributeError, OSError):
        return None


def make_payload_lines(count: int, prefix: str = "bench") -> list[bytes]:
    return [
        f"log-seq={index:012d} bench={prefix} pad={'p' * 40}\n".encode("utf-8")
        for index in range(count)
    ]


def _write_file(path: Path, lines: list[bytes]) -> None:
    with path.open("wb", buffering=1024 * 1024) as handle:
        handle.writelines(lines)


def _baseline_naive_collect(directory: Path) -> tuple[int, float]:
    downstream = NaiveDownstream()
    tailer = NaivePathOffsetTailer(directory, downstream)
    started = time.perf_counter_ns()
    tailer.scan_once()
    elapsed_s = (time.perf_counter_ns() - started) / 1_000_000_000
    return len(downstream.records), elapsed_s


def benchmark_collection_throughput(records: int = 20_000, rounds: int = 3) -> dict[str, object]:
    lines = make_payload_lines(records, "throughput")
    round_results = []
    baseline_tps: list[float] = []
    hardened_tps: list[float] = []
    chunk_bytes = 1024 * 1024

    gc.collect()
    gc.disable()
    try:
        with tempfile.TemporaryDirectory(prefix="lrv-perf-throughput-") as tmp:
            root = Path(tmp)
            for round_index in range(rounds):
                base_dir = root / f"base-{round_index}"
                hard_dir = root / f"hard-{round_index}"
                base_dir.mkdir()
                hard_dir.mkdir()
                base_path = base_dir / "app.log"
                hard_path = hard_dir / "app.log"
                _write_file(base_path, lines)
                _write_file(hard_path, lines)

                def run_baseline() -> float:
                    received, elapsed = _baseline_naive_collect(base_dir)
                    if received != records:
                        raise RuntimeError(f"baseline read {received} records, expected {records}")
                    return records / elapsed

                def run_hardened() -> float:
                    state = hard_dir / ".log-collector-state"
                    state.mkdir()
                    store = DurableStore(state / "collector.sqlite")
                    sink = SqliteDownstream(state / "downstream.sqlite")
                    limits = Limits(
                        disk_reserve_bytes=0,
                        disk_max_used_ratio=1.0,
                        queue_chunk_bytes=chunk_bytes,
                        max_batch_bytes=chunk_bytes,
                    )
                    guard = DiskGuard(RealDiskMeter(), limits, RealClock())
                    collector = LogCollector(
                        hard_dir,
                        limits=limits,
                        clock=RealClock(),
                        store=store,
                        downstream=sink,
                        disk_guard=guard,
                    )
                    started = time.perf_counter_ns()
                    cycle = collector.poll_once()
                    elapsed = (time.perf_counter_ns() - started) / 1_000_000_000
                    if cycle.records_read != records:
                        raise RuntimeError(
                            f"hardened benchmark read {cycle.records_read} records, expected {records}"
                        )
                    if sink.unique_count() != cycle.batches_read:
                        raise RuntimeError(
                            f"downstream batches {sink.unique_batch_count()} != read batches {cycle.batches_read}"
                        )
                    collector.close()
                    store.close()
                    sink.close()
                    return records / elapsed

                if round_index % 2 == 0:
                    base_rate = run_baseline()
                    hard_rate = run_hardened()
                else:
                    hard_rate = run_hardened()
                    base_rate = run_baseline()
                baseline_tps.append(base_rate)
                hardened_tps.append(hard_rate)
                round_results.append({
                    "round": round_index,
                    "baseline_records_per_second": round(base_rate, 2),
                    "hardened_records_per_second": round(hard_rate, 2),
                    "ratio": round(hard_rate / base_rate, 6),
                })
    finally:
        gc.enable()

    baseline_median = statistics.median(baseline_tps)
    hardened_median = statistics.median(hardened_tps)
    ratio = hardened_median / baseline_median
    return {
        "records_per_round": records,
        "rounds": rounds,
        "batch_chunk_bytes": chunk_bytes,
        "round_results": round_results,
        "baseline_median_tps": round(baseline_median, 2),
        "hardened_median_tps": round(hardened_median, 2),
        "throughput_ratio": round(ratio, 6),
        "required_ratio": 0.85,
        "passed": ratio >= 0.85,
    }


def _time_batch_writes(path: Path, payload: bytes, batches: int, hardened: bool) -> list[float]:
    latencies_ns: list[int] = []
    if hardened:
        limits = Limits(disk_reserve_bytes=0, disk_max_used_ratio=1.0)
        guard = DiskGuard(RealDiskMeter(), limits, RealClock(), cache_ttl_ms=10)
        writer = LogWriter(path, guard, limits, RealClock(), buffering=128 * 1024 * 1024)
        try:
            for _ in range(20):
                writer.append_batch([payload])
            writer.flush()
            for _ in range(batches):
                started = time.perf_counter_ns()
                writer.append_batch([payload])
                latencies_ns.append(time.perf_counter_ns() - started)
            writer.flush()
        finally:
            writer.close()
    else:
        with path.open("ab", buffering=128 * 1024 * 1024) as handle:
            for _ in range(20):
                handle.write(payload)
            handle.flush()
            for _ in range(batches):
                started = time.perf_counter_ns()
                handle.write(payload)
                latencies_ns.append(time.perf_counter_ns() - started)
            handle.flush()
    return [value / 1_000.0 for value in latencies_ns]


def benchmark_write_p99(
    payload_bytes: int = 64 * 1024,
    batches: int = 120,
    rounds: int = 5,
) -> dict[str, object]:
    payload = b"w" * (payload_bytes - 1) + b"\n"
    round_results = []
    baseline_samples: list[float] = []
    hardened_samples: list[float] = []

    gc.collect()
    gc.disable()
    previous_affinity = pin_to_quiet_cpu()
    try:
        with tempfile.TemporaryDirectory(prefix="lrv-perf-write-") as tmp:
            root = Path(tmp)
            for round_index in range(rounds):
                base_path = root / f"base-{round_index}.log"
                hard_path = root / f"hard-{round_index}.log"
                if round_index % 2 == 0:
                    base_samples = _time_batch_writes(base_path, payload, batches, False)
                    hard_samples = _time_batch_writes(hard_path, payload, batches, True)
                else:
                    hard_samples = _time_batch_writes(hard_path, payload, batches, True)
                    base_samples = _time_batch_writes(base_path, payload, batches, False)
                baseline_samples.extend(base_samples)
                hardened_samples.extend(hard_samples)
                base_p99 = percentile(base_samples, 99)
                hard_p99 = percentile(hard_samples, 99)
                round_results.append({
                    "round": round_index,
                    "payload_bytes": payload_bytes,
                    "batches": batches,
                    "baseline_p99_us": round(base_p99, 3),
                    "hardened_p99_us": round(hard_p99, 3),
                    "ratio": round(hard_p99 / base_p99 if base_p99 else 0.0, 6),
                })
    finally:
        gc.enable()
        if previous_affinity is not None:
            try:
                os.sched_setaffinity(0, previous_affinity)
            except OSError:
                pass

    round_ratios = [item["ratio"] for item in round_results]
    ratio = statistics.median(round_ratios) if round_ratios else 0.0
    baseline_p99 = statistics.median(item["baseline_p99_us"] for item in round_results)
    hardened_p99 = statistics.median(item["hardened_p99_us"] for item in round_results)
    baseline_pooled_p99 = percentile(baseline_samples, 99)
    hardened_pooled_p99 = percentile(hardened_samples, 99)
    return {
        "unit": "one buffered write batch of payload_bytes",
        "payload_bytes": payload_bytes,
        "batches_per_round": batches,
        "rounds": rounds,
        "samples_per_impl": len(baseline_samples),
        "round_results": round_results,
        "baseline_p99_us": round(baseline_p99, 3),
        "hardened_p99_us": round(hardened_p99, 3),
        "baseline_pooled_p99_us": round(baseline_pooled_p99, 3),
        "hardened_pooled_p99_us": round(hardened_pooled_p99, 3),
        "p99_overhead_ratio": round(ratio, 6),
        "required_max_ratio": 1.10,
        "passed": ratio <= 1.10,
    }


def _write_all_fd(fd: int, payload: bytes) -> None:
    view = memoryview(payload)
    written = 0
    while written < len(payload):
        count = os.write(fd, view[written:])
        if count <= 0:
            raise OSError("short write to durable benchmark file")
        written += count


def benchmark_durable_write_p99(
    payload_bytes: int = 64 * 1024,
    samples: int = 500,
    rounds: int = 3,
    disk_cache_ttl_ms: int = 1_000,
) -> dict[str, object]:
    """Paired durable batch-write P99 on the project filesystem.

    The baseline is raw ``write + fsync``. The hardened path goes through
    ``LogWriter.append_batch(durable=True)`` and therefore includes the disk
    watermark check, bounded-line validation and write accounting.
    """
    payload = b"w" * (payload_bytes - 1) + b"\n"
    round_results = []
    baseline_samples: list[float] = []
    hardened_samples: list[float] = []

    gc.collect()
    gc.disable()
    try:
        with tempfile.TemporaryDirectory(
            prefix="lrv-durable-write-", dir=PROJECT_ROOT
        ) as tmp:
            root = Path(tmp)
            for round_index in range(rounds):
                base_path = root / f"base-{round_index}.log"
                hard_path = root / f"hard-{round_index}.log"
                base_fd = os.open(
                    base_path,
                    os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                    0o644,
                )
                limits = Limits(
                    disk_reserve_bytes=0,
                    disk_max_used_ratio=1.0,
                    max_line_bytes=payload_bytes * 2,
                    max_batch_bytes=payload_bytes * 2,
                )
                guard = DiskGuard(
                    RealDiskMeter(),
                    limits,
                    RealClock(),
                    cache_ttl_ms=disk_cache_ttl_ms,
                )
                writer = LogWriter(
                    hard_path, guard, limits, RealClock(), buffering=0
                )
                try:
                    for _ in range(10):
                        _write_all_fd(base_fd, payload)
                        os.fsync(base_fd)
                        writer.append_batch([payload], durable=True)

                    base_latencies: list[float] = []
                    hard_latencies: list[float] = []
                    for _ in range(samples):
                        started = time.perf_counter_ns()
                        _write_all_fd(base_fd, payload)
                        os.fsync(base_fd)
                        base_latencies.append((time.perf_counter_ns() - started) / 1_000.0)

                        started = time.perf_counter_ns()
                        writer.append_batch([payload], durable=True)
                        hard_latencies.append((time.perf_counter_ns() - started) / 1_000.0)
                finally:
                    os.close(base_fd)
                    writer.close()

                baseline_samples.extend(base_latencies)
                hardened_samples.extend(hard_latencies)
                base_p99 = percentile(base_latencies, 99)
                hard_p99 = percentile(hard_latencies, 99)
                round_results.append({
                    "round": round_index,
                    "payload_bytes": payload_bytes,
                    "samples": samples,
                    "baseline_p99_us": round(base_p99, 3),
                    "hardened_p99_us": round(hard_p99, 3),
                    "ratio": round(hard_p99 / base_p99 if base_p99 else 0.0, 6),
                })
    finally:
        gc.enable()

    round_ratios = [item["ratio"] for item in round_results]
    ratio = statistics.median(round_ratios) if round_ratios else 0.0
    baseline_p99 = statistics.median(item["baseline_p99_us"] for item in round_results)
    hardened_p99 = statistics.median(item["hardened_p99_us"] for item in round_results)
    return {
        "benchmark": "paired ext4 durable batch write with fsync",
        "unit": "one 64 KiB batch; both paths fsync",
        "payload_bytes": payload_bytes,
        "samples_per_round": samples,
        "rounds": rounds,
        "disk_cache_ttl_ms": disk_cache_ttl_ms,
        "round_results": round_results,
        "baseline_p99_us": round(baseline_p99, 3),
        "hardened_p99_us": round(hardened_p99, 3),
        "baseline_pooled_p99_us": round(percentile(baseline_samples, 99), 3),
        "hardened_pooled_p99_us": round(percentile(hardened_samples, 99), 3),
        "p99_overhead_ratio": round(ratio, 6),
        "required_max_ratio": 1.10,
        "passed": ratio <= 1.10,
    }


def run_performance_profile(quick: bool = True) -> dict[str, object]:
    if quick:
        throughput = benchmark_collection_throughput(records=100_000, rounds=3)
        write_p99 = benchmark_durable_write_p99(samples=500, rounds=3)
    else:
        throughput = benchmark_collection_throughput(records=250_000, rounds=5)
        write_p99 = benchmark_durable_write_p99(
            payload_bytes=128 * 1024, samples=1_000, rounds=5
        )
    return {"throughput": throughput, "write_p99": write_p99}
