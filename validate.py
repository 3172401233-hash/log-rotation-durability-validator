#!/usr/bin/env python3
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from log_rotation_validator.acceptance import run_validation


def main() -> int:
    parser = argparse.ArgumentParser(description="Run log rotation durability acceptance gates")
    parser.add_argument("--quick", action="store_true", help="smaller deterministic matrix and benchmarks")
    parser.add_argument("--no-write-report", action="store_true", help="do not write artifacts JSON")
    args = parser.parse_args()

    report = run_validation(quick=args.quick, write_report=not args.no_write_report)
    print("Log rotation durability validation")
    print(f"environment: Python {report.environment['python']} / {report.environment['platform']}")
    for gate in report.gates:
        marker = "PASS" if gate.passed else "FAIL"
        print(f"[{marker}] {gate.name}: actual={gate.actual} required={gate.required}")
        if not gate.passed and gate.detail:
            print(f"        {gate.detail}")
    for scenario in report.scenarios:
        if scenario.get("name") in {"naive_baseline_canary"}:
            continue
        name = scenario.get("name") or f"seed-{scenario.get('seed')}"
        marker = "PASS" if scenario.get("passed") else "FAIL"
        print(f"  scenario {marker} {name}")
        for violation in scenario.get("violations", []):
            print(f"    - {violation}")
    if report.ok:
        print("VALIDATION_PASSED")
        return 0
    print("VALIDATION_FAILED", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
