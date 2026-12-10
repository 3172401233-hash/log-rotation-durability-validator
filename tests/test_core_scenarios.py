import unittest

from log_rotation_validator.baseline import run_legacy_canary
from log_rotation_validator.scenarios import (
    scenario_basic_rotation_and_restart,
    scenario_compression_failure_does_not_block,
    scenario_crash_after_downstream_accept,
    scenario_disk_pressure_gate,
    scenario_inode_reuse_identity,
    scenario_leader_lock,
    scenario_resource_caps,
    scenario_rotation_recovery_timing,
    scenario_truncation_generation,
    run_seed_matrix,
)


class CoreScenarioTests(unittest.TestCase):
    def assertScenarioPassed(self, result: dict) -> None:
        self.assertTrue(
            result.get("passed"),
            f"{result.get('name')} failed: {result.get('violations')}",
        )

    def test_basic_rotation_restart_exactly_once(self) -> None:
        self.assertScenarioPassed(scenario_basic_rotation_and_restart())

    def test_rotation_recovery_under_5_seconds(self) -> None:
        result = scenario_rotation_recovery_timing()
        self.assertScenarioPassed(result)
        self.assertLessEqual(result["recovery_ms"], 5_000)

    def test_inode_reuse_does_not_reuse_offset(self) -> None:
        self.assertScenarioPassed(scenario_inode_reuse_identity())

    def test_truncation_starts_new_generation(self) -> None:
        self.assertScenarioPassed(scenario_truncation_generation())

    def test_disk_gate_before_accept(self) -> None:
        self.assertScenarioPassed(scenario_disk_pressure_gate())

    def test_compression_failure_isolation(self) -> None:
        self.assertScenarioPassed(scenario_compression_failure_does_not_block())

    def test_crash_after_downstream_accept(self) -> None:
        self.assertScenarioPassed(scenario_crash_after_downstream_accept())

    def test_leader_lock(self) -> None:
        self.assertScenarioPassed(scenario_leader_lock())

    def test_resource_caps(self) -> None:
        self.assertScenarioPassed(scenario_resource_caps())

    def test_seed_matrix_two_seeds(self) -> None:
        results = run_seed_matrix((1, 2))
        for result in results:
            self.assertScenarioPassed(result)

    def test_legacy_canary_reproduces_all_failure_modes(self) -> None:
        canary = run_legacy_canary()
        self.assertTrue(canary["passed"], canary["findings"])
        self.assertEqual(canary["reproduced_count"], canary["expected_findings"])
