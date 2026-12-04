"""FastAPI 接口层测试（需要 httpx；缺失时自动跳过）。

运行：python3 -m unittest tests.test_api -v
这些测试使用临时状态文件与 TestClient，不依赖外部 UDP 采集器。
"""
from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

try:
    import httpx  # noqa: F401
    from fastapi.testclient import TestClient
except ImportError:  # pragma: no cover
    httpx = None
    TestClient = None

_TMP = tempfile.mkdtemp(prefix="ecmp-api-test-")
os.environ.setdefault("ECMP_STATE_FILE", str(Path(_TMP) / "state.json"))
os.environ.setdefault("PROBE_INTERNAL_TOKEN", "unit-test-token")

if TestClient is not None:
    from app.main import app  # noqa: E402

    client = TestClient(app)


@unittest.skipIf(TestClient is None, "未安装 httpx，跳过 API 层测试")
class ApiTests(unittest.TestCase):
    def setUp(self):
        client.post("/api/reset")

    def test_health_and_seed_state(self):
        r = client.get("/healthz")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["status"], "ok")
        r = client.get("/api/state")
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual(data["table_version"], 1)
        self.assertEqual(data["overloaded_ports"], ["P1"])
        self.assertEqual(len(data["buckets"]), 12)

    def test_rates_must_be_integer_mbps(self):
        r = client.put("/api/buckets/1/rate", json={"rate_mbps": 100.5})
        self.assertEqual(r.status_code, 422, r.text)
        r = client.put("/api/buckets/1/rate", json={"rate_mbps": True})
        self.assertEqual(r.status_code, 422, r.text)
        r = client.put("/api/buckets/1/rate", json={"rate_mbps": -5})
        self.assertEqual(r.status_code, 422, r.text)
        r = client.put("/api/buckets/1/rate", json={"rate_mbps": 120})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["buckets"][0]["rate_mbps"], 120)
        # 非法桶号
        self.assertEqual(client.put("/api/buckets/13/rate", json={"rate_mbps": 10}).status_code, 404)

    def test_constraints_validation(self):
        r = client.put("/api/constraints", json={"capacities_mbps": {"P9": 100}})
        self.assertEqual(r.status_code, 422)
        r = client.put(
            "/api/constraints",
            json={"capacities_mbps": {"P1": 400, "P2": 600, "P3": 600}, "reroute_cap_mbps": 300},
        )
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["reroute_cap_mbps"], 300)

    def test_plan_verify_confirm_happy_path(self):
        client.put("/api/constraints", json={"reroute_cap_mbps": 300})
        r = client.post("/api/plans", json={"label": "ut"})
        self.assertEqual(r.status_code, 200, r.text)
        plan = r.json()
        self.assertTrue(plan["feasible"], plan.get("diagnostics"))
        pid = plan["plan_id"]
        self.assertEqual([m["bucket_id"] for m in plan["trial"]["rerouted_buckets"]], [5])

        r = client.post(f"/api/plans/{pid}/verify")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()["ok"], r.json())

        r = client.post(f"/api/plans/{pid}/confirm")
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        self.assertTrue(body["applied"])
        self.assertEqual(body["table_version"], 2)
        state = client.get("/api/state").json()
        self.assertEqual(state["active_table"]["5"], "P3")

        # 方案详情与列表
        self.assertEqual(client.get(f"/api/plans/{pid}").status_code, 200)
        self.assertEqual(client.get("/api/plans").json()["plans"][0]["applied"], True)

    def test_stale_plan_rejected_and_table_kept(self):
        client.put("/api/constraints", json={"reroute_cap_mbps": 300})
        pid = client.post("/api/plans", json={}).json()["plan_id"]
        # 方案生成后速率变化：桶1 100->150，旧表把桶1留在 P1 => P1=450 超载
        self.assertEqual(client.put("/api/buckets/1/rate", json={"rate_mbps": 150}).status_code, 200)

        verify = client.post(f"/api/plans/{pid}/verify").json()
        self.assertFalse(verify["ok"])
        self.assertTrue(any("P1" in x and "450" in x for x in verify["reasons"]))

        r = client.post(f"/api/plans/{pid}/confirm")
        self.assertEqual(r.status_code, 409)
        self.assertFalse(r.json()["detail"]["applied"])
        state = client.get("/api/state").json()
        self.assertEqual(state["table_version"], 1)
        self.assertEqual(state["active_table"]["5"], "P1")

    def test_infeasible_plan_has_diagnostics(self):
        client.put("/api/constraints", json={"reroute_cap_mbps": 0})
        plan = client.post("/api/plans", json={}).json()
        self.assertFalse(plan["feasible"])
        self.assertTrue(any("最小改道流量为 100 Mbps" in d for d in plan["diagnostics"]))

    def test_internal_receipt_token_and_observation(self):
        payload = {"port_id": "P2", "bucket_id": 7, "nonce": "ut-nonce-0001", "raw": "probe"}
        r = client.post("/api/internal/probe-receipt", json=payload)
        self.assertEqual(r.status_code, 401)
        r = client.post(
            "/api/internal/probe-receipt",
            json=payload,
            headers={"X-Probe-Token": "wrong"},
        )
        self.assertEqual(r.status_code, 401)
        r = client.post(
            "/api/internal/probe-receipt",
            json=payload,
            headers={"X-Probe-Token": "unit-test-token"},
        )
        self.assertEqual(r.status_code, 200, r.text)
        obs = client.get("/api/probe/observations").json()
        self.assertIn("ut-nonce-0001", [e["nonce"] for e in obs["recent_receipts"]])
        self.assertEqual(obs["per_port_received"]["P2"]["buckets"].get("7"), 1)

    def test_docs_and_dashboard_served(self):
        self.assertEqual(client.get("/docs").status_code, 200)
        self.assertEqual(client.get("/openapi.json").status_code, 200)
        r = client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("ECMP 哈希桶改道演练台", r.text)


if __name__ == "__main__":
    unittest.main(verbosity=2)
