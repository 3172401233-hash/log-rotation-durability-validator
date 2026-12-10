from __future__ import annotations

import json
import os
import platform
import sys
import time
from pathlib import Path
from typing import Any

from .baseline import run_legacy_canary
from .model import ValidationGate, ValidationReport
from .performance import run_performance_profile
from .scenarios import run_core_scenarios, run_seed_matrix


ROOT = Path(__file__).resolve().parent.parent
ARTIFACT_DIR = ROOT / "artifacts"


def _gate(name: str, required: Any, actual: Any, passed: bool, detail: str = "") -> ValidationGate:
    return ValidationGate(name=name, required=required, actual=actual, passed=bool(passed), detail=detail)


def _scenario_by_name(scenarios: list[dict[str, Any]], name: str) -> dict[str, Any]:
    for scenario in scenarios:
        if scenario.get("name") == name:
            return scenario
    return {"name": name, "passed": False, "violations": ["scenario did not run"]}


def run_validation(quick: bool = True, write_report: bool = True) -> ValidationReport:
    started_ms = time.time_ns() // 1_000_000
    gates: list[ValidationGate] = []
    scenario_reports: list[dict[str, Any]] = []

    core = run_core_scenarios()
    scenario_reports.extend(core)
    seeds = run_seed_matrix((1, 2, 3, 4) if quick else (1, 2, 3, 4, 42, 76626, 7, 99))
    scenario_reports.extend(seeds)
    legacy = run_legacy_canary()
    scenario_reports.append(legacy)

    basic = _scenario_by_name(core, "rotation_crash_exactly_once")
    recovery = _scenario_by_name(core, "rotation_recovery_under_5s")
    inode = _scenario_by_name(core, "inode_reuse_does_not_reuse_offset")
    truncation = _scenario_by_name(core, "truncation_starts_new_offset_generation")
    disk = _scenario_by_name(core, "disk_pressure_exposed_before_accept")
    compression = _scenario_by_name(core, "compression_failure_nonblocking")
    crash = _scenario_by_name(core, "crash_after_accept_retry")
    lock = _scenario_by_name(core, "single_collector_leader_lock")
    caps = _scenario_by_name(core, "real_memory_and_queue_caps")

    seed_passed = sum(1 for seed in seeds if seed.get("passed"))
    seed_total = len(seeds)
    core_passed = sum(1 for item in core if item.get("passed"))

    gates.append(_gate(
        "rotation_and_crash_no_loss_exactly_once",
        True,
        basic.get("passed", False),
        bool(basic.get("passed")),
        "; ".join(basic.get("violations", [])) or "160 records across four identities delivered once",
    ))
    gates.append(_gate(
        "seed_matrix_invariants",
        f"{seed_total}/{seed_total}",
        f"{seed_passed}/{seed_total}",
        seed_passed == seed_total,
        "random rotations, restarts, writes and archival interleavings",
    ))
    gates.append(_gate(
        "file_identity_and_offset_not_reused",
        True,
        all(item.get("passed") for item in (basic, inode, truncation)),
        all(item.get("passed") for item in (basic, inode, truncation)),
        "birth-time identity, persistent file UID and truncation generations",
    ))
    recovery_ms = float(recovery.get("recovery_ms", float("inf")))
    gates.append(_gate(
        "rotation_recovery_within_5_seconds",
        "<= 5000 ms",
        f"{recovery_ms:.3f} ms",
        bool(recovery.get("passed")) and recovery_ms <= 5_000,
        "; ".join(recovery.get("violations", [])) or "rename, new file discovery and first drain completed",
    ))
    gates.append(_gate(
        "disk_pressure_visible_before_accept",
        True,
        disk.get("passed", False),
        bool(disk.get("passed")),
        "; ".join(disk.get("violations", [])) or "zero-free gate rejects before write and recovers",
    ))
    gates.append(_gate(
        "compression_failure_does_not_block_collection",
        True,
        compression.get("passed", False),
        bool(compression.get("passed")),
        "; ".join(compression.get("violations", [])) or "two compression failures retried while logs delivered",
    ))
    gates.append(_gate(
        "crash_after_downstream_accept_no_duplicate",
        True,
        crash.get("passed", False),
        bool(crash.get("passed")),
        "; ".join(crash.get("violations", [])) or "durable downstream receipt makes restart replay idempotent",
    ))
    gates.append(_gate(
        "single_active_collector_lock",
        True,
        lock.get("passed", False),
        bool(lock.get("passed")),
        "; ".join(lock.get("violations", [])) or "second collector is rejected and lock releases on close",
    ))
    gates.append(_gate(
        "bounded_open_files_queues_offset_retry_memory",
        True,
        caps.get("passed", False),
        bool(caps.get("passed")),
        "; ".join(caps.get("violations", [])) or "caps enforced and snapshot stays within configured limits",
    ))
    gates.append(_gate(
        "naive_baseline_canary_reproduces_incidents",
        f"{legacy.get('expected_findings')}/{legacy.get('expected_findings')}",
        f"{legacy.get('reproduced_count')}/{legacy.get('expected_findings')}",
        bool(legacy.get("passed")),
        "path-only offset, duplicate collectors, compression block and restart replay",
    ))

    performance: dict[str, Any] = {}
    try:
        performance = run_performance_profile(quick=quick)
        throughput = performance["throughput"]
        write_p99 = performance["write_p99"]
        gates.append(_gate(
            "collection_throughput_ge_85_percent_baseline",
            "ratio >= 0.85",
            f"ratio={throughput['throughput_ratio']:.6f}",
            bool(throughput.get("passed")),
            f"baseline={throughput['baseline_median_tps']:.0f} rec/s, "
            f"hardened={throughput['hardened_median_tps']:.0f} rec/s",
        ))
        gates.append(_gate(
            "write_p99_overhead_le_10_percent",
            "ratio <= 1.10",
            f"ratio={write_p99['p99_overhead_ratio']:.6f}",
            bool(write_p99.get("passed")),
                f"baseline P99={write_p99['baseline_p99_us']:.3f} us, "
                f"hardened P99={write_p99['hardened_p99_us']:.3f} us",
        ))
    except Exception as exc:
        performance["error"] = f"{type(exc).__name__}: {exc}"
        gates.append(_gate("performance_profile", True, False, False, performance["error"]))

    resources = {
        "limits": {
            "max_open_files": 16,
            "max_compression_jobs": 32,
            "max_compression_bytes": 67_108_864,
            "max_offset_entries": 4096,
            "max_retry_records": 256,
            "max_inflight_batches": 64,
            "memory_budget_bytes": 67_108_864,
        },
        "cap_probe": caps.get("metrics", {}),
        "basic_snapshot": basic.get("metrics", {}).get("resource", {}),
    }
    environment = {
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "cwd": str(ROOT),
        "quick": quick,
    }
    report = ValidationReport(
        ok=all(gate.passed for gate in gates),
        gates=gates,
        scenarios=scenario_reports,
        performance=performance,
        resources=resources,
        environment=environment,
        generated_at_ms=time.time_ns() // 1_000_000,
    )
    if write_report:
        ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
        report_path = ARTIFACT_DIR / "log-rotation-durability-report.json"
        report_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2, sort_keys=False))
        result_path = ARTIFACT_DIR / "result.json"
        result_path.write_text(json.dumps(
            {"ok": report.ok, "gates": [gate.to_dict() for gate in report.gates]},
            ensure_ascii=False, indent=2,
        ))
    return report
