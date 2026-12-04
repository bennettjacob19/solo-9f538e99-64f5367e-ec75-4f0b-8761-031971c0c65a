"""求解器与复核逻辑的单元测试（python3 -m unittest discover -s tests -v）。"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.model import BUCKET_IDS, PORT_IDS  # noqa: E402
from app.solver import solve_assignment, verify_assignment  # noqa: E402


def seed_rates():
    return {b: 100 for b in BUCKET_IDS}


def seed_caps():
    return {"P1": 400, "P2": 600, "P3": 600}


def seed_active():
    return {b: ("P1" if b <= 5 else "P2" if b <= 9 else "P3") for b in BUCKET_IDS}


class SolverTests(unittest.TestCase):
    def test_seed_has_canonical_solution_bucket5_to_p3(self):
        outcome = solve_assignment(
            rates=seed_rates(),
            capacities=seed_caps(),
            active=seed_active(),
            reroute_cap_mbps=300,
        )
        self.assertTrue(outcome.feasible, outcome.diagnostics)
        self.assertEqual(outcome.moved_traffic_mbps, 100)
        self.assertEqual(outcome.moved_bucket_count, 1)
        moved = outcome.moves[0]
        self.assertEqual((moved.bucket_id, moved.from_port, moved.to_port), (5, "P1", "P3"))
        self.assertEqual(outcome.loads, {"P1": 400, "P2": 400, "P3": 400})
        # 每桶恰好一口
        self.assertEqual(set(outcome.assignment), set(BUCKET_IDS))
        self.assertTrue(all(p in PORT_IDS for p in outcome.assignment.values()))

    def test_reroute_cap_zero_infeasible_with_quantified_diagnostic(self):
        outcome = solve_assignment(
            rates=seed_rates(),
            capacities=seed_caps(),
            active=seed_active(),
            reroute_cap_mbps=0,
        )
        self.assertFalse(outcome.feasible)
        self.assertTrue(any("最小改道流量为 100 Mbps" in d for d in outcome.diagnostics),
                        outcome.diagnostics)

    def test_total_capacity_shortage(self):
        caps = {"P1": 100, "P2": 100, "P3": 100}
        outcome = solve_assignment(
            rates=seed_rates(), capacities=caps, active=seed_active(), reroute_cap_mbps=10000
        )
        self.assertFalse(outcome.feasible)
        self.assertTrue(any("总容量不足" in d for d in outcome.diagnostics), outcome.diagnostics)

    def test_rate_spike_changes_optimal_bucket(self):
        rates = seed_rates()
        rates[1] = 150
        outcome = solve_assignment(
            rates=rates, capacities=seed_caps(), active=seed_active(), reroute_cap_mbps=300
        )
        self.assertTrue(outcome.feasible, outcome.diagnostics)
        self.assertEqual(outcome.moved_traffic_mbps, 150)
        self.assertEqual([m.bucket_id for m in outcome.moves], [1])
        self.assertEqual(outcome.moves[0].to_port, "P3")
        self.assertEqual(outcome.loads, {"P1": 400, "P2": 400, "P3": 450})

    def test_verify_catches_latest_rate_overload(self):
        assignment = {b: seed_active()[b] for b in BUCKET_IDS}
        assignment[5] = "P3"  # 旧方案：只移桶5
        old_rates = seed_rates()
        report_ok = verify_assignment(
            assignment=assignment,
            rates=old_rates,
            capacities=seed_caps(),
            active=seed_active(),
            reroute_cap_mbps=300,
        )
        self.assertTrue(report_ok["ok"], report_ok["reasons"])

        new_rates = seed_rates()
        new_rates[1] = 150  # 桶1 留在 P1 → P1 = 450
        report_bad = verify_assignment(
            assignment=assignment,
            rates=new_rates,
            capacities=seed_caps(),
            active=seed_active(),
            reroute_cap_mbps=300,
        )
        self.assertFalse(report_bad["ok"])
        self.assertTrue(any("P1" in r and "450" in r for r in report_bad["reasons"]))

    def test_verify_catches_reroute_cap_breach(self):
        assignment = {b: seed_active()[b] for b in BUCKET_IDS}
        assignment[5] = "P3"
        rates = seed_rates()
        rates[5] = 500  # 改道流量按最新速率 = 500 > 300
        report = verify_assignment(
            assignment=assignment,
            rates=rates,
            capacities={"P1": 400, "P2": 600, "P3": 1000},  # 容量够，但改道上限不够
            active=seed_active(),
            reroute_cap_mbps=300,
        )
        self.assertFalse(report["ok"])
        self.assertTrue(any("改道上限复核失败" in r and "500" in r for r in report["reasons"]))

    def test_solver_always_respects_hard_constraints_randomish(self):
        # 一组可解参数：容量宽裕、上限宽裕
        rates = {b: (b * 37) % 200 + 10 for b in BUCKET_IDS}
        caps = {"P1": 3000, "P2": 3000, "P3": 3000}
        outcome = solve_assignment(
            rates=rates, capacities=caps, active=seed_active(), reroute_cap_mbps=5000
        )
        self.assertTrue(outcome.feasible, outcome.diagnostics)
        for port in PORT_IDS:
            self.assertLessEqual(outcome.loads[port], caps[port])
        self.assertLessEqual(outcome.moved_traffic_mbps, 5000)


if __name__ == "__main__":
    unittest.main(verbosity=2)
