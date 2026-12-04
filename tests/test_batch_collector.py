"""BatchReporter 合批调度与可靠性单元测试（纯标准库 + 注入式 transport，无网络）。

覆盖需求中的关键语义：
- 满批立即封批发送，每个 batch_id 只产生一次 transport 调用；
- 零星批从首条入队起最多等一个攒批时限；
- 每口最多两批在途，慢批占名额时新批用余量并发，第三批 FIFO 等名额；
- 超时/失败只把同一原批（同 batch_id、同 nonce 列表）重发一次；
- 重发仍失败 -> 整批 nonce 写 undelivered 死信；
- 待报上限（含在途回执）满 -> 新 nonce 记 pending_full 死信且不入批；
- close 时残余攒批优雅封批发出。

运行：python3 -m unittest tests.test_batch_collector -v
"""
from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from services.egress_collector import BatchDeliveryError, BatchReporter  # noqa: E402


def make_event(nonce: str, bucket: int = 1, port: str = "P1") -> Dict[str, Any]:
    return {
        "port_id": port,
        "received_at_ms": int(time.time() * 1000),
        "peer": "127.0.0.1:50000",
        "recognized": True,
        "bucket_id": bucket,
        "nonce": nonce,
        "ts_ms": int(time.time() * 1000),
        "raw": f"ECMP-PROBE-V1 bucket={bucket} nonce={nonce} ts=0",
    }


def wait_until(predicate, timeout: float = 3.0, interval: float = 0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


class FakeTransport:
    """记录每次 (batch_id, attempt, nonces, 起止时间)，可注入失败/阻塞行为。"""

    def __init__(self, behavior=None) -> None:
        self.calls: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
        self.behavior = behavior
        self.active = 0
        self.max_active = 0

    def __call__(self, batch, attempt: int) -> None:
        with self._lock:
            idx = len(self.calls)
            started = time.monotonic()
            self.calls.append(
                {
                    "idx": idx,
                    "batch_id": batch.batch_id,
                    "attempt": attempt,
                    "nonces": list(batch.nonces()),
                    "started": started,
                    "ended": None,
                }
            )
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            if self.behavior is not None:
                self.behavior(batch, attempt, idx, self)
        finally:
            with self._lock:
                self.active -= 1
                self.calls[idx]["ended"] = time.monotonic()

    def batch_ids(self) -> List[str]:
        return [c["batch_id"] for c in self.calls]


class BatchReporterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="ecmp-batch-test-")
        self.log_dir = Path(self.tmp.name)
        self.undelivered = self.log_dir / "undelivered_P1.jsonl"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def make_reporter(self, transport: FakeTransport, **kwargs) -> BatchReporter:
        defaults = dict(
            port_id="P1",
            callback_url="http://127.0.0.1:9",
            token="t",
            log_dir=self.log_dir,
            max_batch_size=4,
            max_wait_seconds=10.0,  # 多数用例靠满批触发，定时器不干扰
            pending_max=256,
            max_inflight=2,
            http_timeout_seconds=1.0,
            retry_delay_seconds=0.01,
            transport=transport,
            logger=lambda msg: None,
        )
        defaults.update(kwargs)
        return BatchReporter(**defaults)

    def read_undelivered(self) -> List[Dict[str, Any]]:
        if not self.undelivered.exists():
            return []
        return [
            json.loads(line)
            for line in self.undelivered.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    # ------------------------------------------------------------ 满批
    def test_full_batches_flush_immediately_one_call_per_batch(self) -> None:
        transport = FakeTransport()
        reporter = self.make_reporter(transport, max_batch_size=4)
        try:
            for i in range(8):
                self.assertTrue(reporter.enqueue(make_event(f"n-full-{i:02d}", bucket=i + 1)))

            self.assertTrue(wait_until(lambda: len(transport.calls) == 2))
            self.assertEqual(len(transport.calls), 2)
            sizes = [len(c["nonces"]) for c in transport.calls]
            self.assertEqual(sizes, [4, 4])
            self.assertEqual(len(set(transport.batch_ids())), 2)  # 两个不同 batch
            self.assertTrue(all(c["attempt"] == 1 for c in transport.calls))
            # 每个 batch_id 恰好一次调用（健康网络无重发）
            for bid in transport.batch_ids():
                self.assertEqual(transport.batch_ids().count(bid), 1)
            self.assertEqual(
                sorted(n for c in transport.calls for n in c["nonces"]),
                [f"n-full-{i:02d}" for i in range(8)],
            )
        finally:
            reporter.close()
        snap = reporter.snapshot()
        self.assertEqual(snap["metrics"]["acked_batches"], 2)
        self.assertEqual(snap["metrics"]["acked_nonces"], 8)
        self.assertEqual(snap["metrics"]["http_attempts"], 2)
        self.assertFalse(self.undelivered.exists())

    # ------------------------------------------------------------ 攒批时限
    def test_sparse_batch_waits_at_most_one_window_from_first_enqueue(self) -> None:
        transport = FakeTransport()
        reporter = self.make_reporter(transport, max_batch_size=10, max_wait_seconds=0.25)
        try:
            t0 = time.monotonic()
            reporter.enqueue(make_event("n-sparse-1"))
            reporter.enqueue(make_event("n-sparse-2"))
            time.sleep(0.12)
            self.assertEqual(transport.calls, [])  # 未到攒批时限，不发
            self.assertTrue(wait_until(lambda: len(transport.calls) == 1, timeout=2.0))
            elapsed = transport.calls[0]["started"] - t0
            self.assertGreaterEqual(elapsed, 0.20)       # 确实等满了一个窗口附近
            self.assertLess(elapsed, 0.80)                # 但绝不超过“一个时限 + 调度余量”
            self.assertEqual(transport.calls[0]["nonces"], ["n-sparse-1", "n-sparse-2"])
        finally:
            reporter.close()
        self.assertEqual(reporter.snapshot()["metrics"]["acked_batches"], 1)

    # ------------------------------------------------------------ 两批在途 + 队列
    def test_at_most_two_inflight_and_third_waits_for_slot(self) -> None:
        gate = threading.Event()

        def blocking_behavior(batch, attempt, idx, fake):
            gate.wait(timeout=5.0)  # 模拟慢回包：HTTP 调用挂住直到测试放行

        transport = FakeTransport(behavior=blocking_behavior)
        reporter = self.make_reporter(transport, max_batch_size=2, max_wait_seconds=10.0)
        try:
            for i in range(6):  # 3 个满批，每批 2 条
                reporter.enqueue(make_event(f"n-slow-{i:02d}", bucket=(i % 12) + 1))

            # 前两批立即派发并挂在“慢回包”上；第三批因名额满进入 FIFO
            self.assertTrue(wait_until(lambda: transport.active == 2, timeout=2.0))
            time.sleep(0.15)
            self.assertEqual(len(transport.calls), 2)
            self.assertEqual(transport.max_active, 2)

            # 放行慢批回包 -> 第三批才获得名额派发
            gate.set()
            self.assertTrue(wait_until(lambda: len(transport.calls) == 3, timeout=3.0))
            self.assertEqual(transport.max_active, 2)  # 任何时刻并发不超过 2

            third = transport.calls[2]
            self.assertEqual(third["nonces"], ["n-slow-04", "n-slow-05"])
            # 第三批启动不早于前两批中最先完成的时刻（证明是等名额而非同时发出）
            first_finish = min(c["ended"] for c in transport.calls[:2])
            self.assertGreaterEqual(third["started"], first_finish - 0.05)

            self.assertTrue(wait_until(lambda: reporter.snapshot()["metrics"]["acked_batches"] == 3))
        finally:
            gate.set()
            reporter.close()
        self.assertEqual(reporter.snapshot()["metrics"]["failed_batches"], 0)

    def test_new_batch_uses_free_slot_while_slow_batch_waiting(self) -> None:
        """第一个慢批占 1 个名额时，第二个满批应立刻用第二个名额上报（余量先报）。"""
        first_gate = threading.Event()
        second_started = threading.Event()
        state = {"first_seen": False}

        def behavior(batch, attempt, idx, fake):
            if idx == 0:
                state["first_seen"] = True
                first_gate.wait(timeout=5.0)
            else:
                second_started.set()  # 第二批无需等待第一批完成即被调用

        transport = FakeTransport(behavior=behavior)
        reporter = self.make_reporter(transport, max_batch_size=2)
        try:
            reporter.enqueue(make_event("n-a1"))
            reporter.enqueue(make_event("n-a2"))  # 批 A 封批派发（慢）
            self.assertTrue(wait_until(lambda: state["first_seen"]))
            reporter.enqueue(make_event("n-b1"))
            reporter.enqueue(make_event("n-b2"))  # 批 B 满 -> 有余量，立即派发
            self.assertTrue(second_started.wait(timeout=2.0))
            self.assertEqual(len(transport.calls), 2)
            self.assertEqual(transport.max_active, 2)
        finally:
            first_gate.set()
            reporter.close()

    # ------------------------------------------------------------ 重发
    def test_timeout_resends_same_original_batch_once(self) -> None:
        def behavior(batch, attempt, idx, fake):
            if attempt == 1:
                raise BatchDeliveryError("timed out", timeout=True)
            # 第二次（原批重发）成功

        transport = FakeTransport(behavior=behavior)
        reporter = self.make_reporter(transport, max_batch_size=4, retry_delay_seconds=0.02)
        try:
            for i in range(4):
                reporter.enqueue(make_event(f"n-retry-{i}"))
            self.assertTrue(wait_until(lambda: len(transport.calls) == 2, timeout=3.0))
            time.sleep(0.2)  # 确认不会有第 3 次尝试
            self.assertEqual(len(transport.calls), 2)  # 只重发一次
        finally:
            reporter.close()

        c1, c2 = transport.calls
        self.assertEqual(c1["batch_id"], c2["batch_id"])  # 同一原批
        self.assertEqual((c1["attempt"], c2["attempt"]), (1, 2))
        self.assertEqual(c1["nonces"], c2["nonces"])       # 同一批 records
        self.assertEqual(reporter.snapshot()["metrics"]["retried_batches"], 1)
        self.assertEqual(reporter.snapshot()["metrics"]["acked_batches"], 1)
        self.assertEqual(reporter.snapshot()["metrics"]["failed_batches"], 0)
        self.assertEqual(self.read_undelivered(), [])

    # ------------------------------------------------------------ 最终失败
    def test_final_failure_records_each_nonce_as_callback_failed(self) -> None:
        transport = FakeTransport(
            behavior=lambda batch, attempt, idx, fake: (_ for _ in ()).throw(
                BatchDeliveryError("HTTP 500 Internal Server Error", status=500)
            )
        )
        reporter = self.make_reporter(transport, max_batch_size=2, retry_delay_seconds=0.01)
        try:
            reporter.enqueue(make_event("n-fail-1"))
            reporter.enqueue(make_event("n-fail-2"))
            self.assertTrue(
                wait_until(lambda: reporter.snapshot()["metrics"]["failed_batches"] == 1, timeout=3.0)
            )
        finally:
            reporter.close()

        self.assertEqual(len(transport.calls), 2)  # 首次 + 重发一次
        self.assertEqual([c["attempt"] for c in transport.calls], [1, 2])
        dead = self.read_undelivered()
        self.assertEqual(len(dead), 2)
        self.assertEqual({d["reason"] for d in dead}, {"callback_failed"})
        self.assertEqual({d["nonce"] for d in dead}, {"n-fail-1", "n-fail-2"})
        self.assertEqual(dead[0]["batch_id"], transport.calls[0]["batch_id"])
        self.assertEqual(reporter.snapshot()["metrics"]["undelivered_nonces"], 2)

    # ------------------------------------------------------------ 待报上限
    def test_pending_full_rejects_new_nonce_and_writes_dead_letter(self) -> None:
        transport = FakeTransport()
        reporter = self.make_reporter(
            transport, max_batch_size=10, max_wait_seconds=10.0, pending_max=3
        )
        try:
            results = [reporter.enqueue(make_event(f"n-cap-{i}")) for i in range(5)]
            self.assertEqual(results, [True, True, True, False, False])
        finally:
            reporter.close()  # 残余 3 条封批正常发出

        dead = self.read_undelivered()
        self.assertEqual(len(dead), 2)
        self.assertEqual([d["nonce"] for d in dead], ["n-cap-3", "n-cap-4"])
        self.assertTrue(all(d["reason"] == "pending_full" for d in dead))
        self.assertEqual(reporter.snapshot()["metrics"]["rejected_pending_full"], 2)
        # 被拒的两条从未进入任何批次
        sent_nonces = {n for c in transport.calls for n in c["nonces"]}
        self.assertEqual(sent_nonces, {"n-cap-0", "n-cap-1", "n-cap-2"})

    def test_pending_cap_includes_inflight_and_retry_waiting(self) -> None:
        gate = threading.Event()

        def blocking(batch, attempt, idx, fake):
            gate.wait(timeout=5.0)

        transport = FakeTransport(behavior=blocking)
        reporter = self.make_reporter(
            transport, max_batch_size=2, max_wait_seconds=10.0, pending_max=4
        )
        try:
            for i in range(8):
                reporter.enqueue(make_event(f"n-inflight-cap-{i}"))
            # 前 4 条组成两批在途（占满待报上限 4）；第 5 条起被拒
            self.assertTrue(wait_until(lambda: transport.active == 2, timeout=2.0))
            dead = wait_until(lambda: len(self.read_undelivered()) >= 2, timeout=2.0)
            self.assertTrue(dead)
            reasons = {d["reason"] for d in self.read_undelivered()}
            self.assertEqual(reasons, {"pending_full"})
            rejected = {d["nonce"] for d in self.read_undelivered()}
            self.assertTrue(rejected.issubset({f"n-inflight-cap-{i}" for i in range(4, 8)}))
        finally:
            gate.set()
            reporter.close()

    # ------------------------------------------------------------ 优雅收尾
    def test_close_flushes_remaining_open_batch(self) -> None:
        transport = FakeTransport()
        reporter = self.make_reporter(transport, max_batch_size=10, max_wait_seconds=30.0)
        reporter.enqueue(make_event("n-shutdown-1"))
        reporter.enqueue(make_event("n-shutdown-2"))
        reporter.close(join_timeout=2.0)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(transport.calls[0]["nonces"], ["n-shutdown-1", "n-shutdown-2"])
        self.assertEqual(transport.calls[0]["attempt"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
