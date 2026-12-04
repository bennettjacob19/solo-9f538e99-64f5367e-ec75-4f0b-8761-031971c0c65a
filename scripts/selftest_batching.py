#!/usr/bin/env python3
"""出口回执合批上报 —— 端到端自测脚本（纯标准库）。

启动**真实的 services/egress_collector.py 子进程**（真实 UDP recvfrom、真实 JSONL 落盘、
真实 HTTP 回调），对接一个可编排行为的标准库 mock 回调服务，依次验证题目点名的三类场景
以及两条失败记账路径：

  S1 突发 + 满批只发一次：12 包、单批上限 5 -> 5/5/2 共 3 次 HTTP 回调，
     每个 batch_id 仅 1 次请求，满批立即发、零星批最多等一个攒批时限；
  S2 慢回包 + 两批在途：每批 2 条、mock 延迟 0.8s（小于客户端超时），
     6 包 -> 3 批；服务端观测到最大并发在途请求 = 2，第三批等名额后才发，
     慢批等待期间第二个满批用余量先上报；
  S3 超时重发原批一次：首请求延迟超过客户端超时，第二次立即成功 ->
     同一 batch_id、同一 nonce 列表、attempt 1->2，mock 侧 4 个 nonce 并集不重复；
  S4a 待报已满：pending_max=3、单批 10、攒批 10s -> 前 3 条在队，第 4/5 条
     记 pending_full 死信；UDP 收包 JSONL 仍 5 条；
  S4b 回调最终未确认：mock 恒 500 -> 原批重发一次仍失败，2 个 nonce 记
     callback_failed 死信（含 batch_id）。

实录写入 artifacts/batch-selftest-transcript.txt；任一断言失败退出码为 1。

用法：
  python3 scripts/selftest_batching.py
  python3 scripts/selftest_batching.py --keep-run-dir   # 保留 artifacts/batch-selftest-run/ 现场
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
TRANSCRIPT = ROOT / "artifacts" / "batch-selftest-transcript.txt"
RUN_DIR = ROOT / "artifacts" / "batch-selftest-run"
TOKEN = "selftest-batch-token"

PORT_ID = "P1"


class Tee:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.fh = path.open("w", encoding="utf-8")

    def log(self, msg: str = "") -> None:
        print(msg)
        self.fh.write(msg + "\n")
        self.fh.flush()

    def close(self) -> None:
        self.fh.close()


# ---------------------------------------------------------------- mock 回调服务

class MockState:
    def __init__(self, mode: str, **kw: Any) -> None:
        self.mode = mode
        self.slow_delay: float = float(kw.get("slow_delay", 0.0))
        self.first_delay: float = float(kw.get("first_delay", 1.2))
        self.token = TOKEN
        self.lock = threading.Lock()
        self.calls: List[Dict[str, Any]] = []
        self.active = 0
        self.max_active = 0
        self.batch_call_count: Dict[str, int] = {}
        self.unique_nonces: set[str] = set()
        self.token_failures = 0


class MockHandler(BaseHTTPRequestHandler):
    server_version = "MockBatchCallback/1.0"

    def log_message(self, fmt: str, *args: Any) -> None:  # 静音标准访问日志
        return

    def _send_json(self, status: int, obj: Dict[str, Any]) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass  # 客户端可能已超时放弃（重发场景的首次慢请求）

    def do_POST(self) -> None:  # noqa: N802
        state: MockState = self.server.state  # type: ignore[attr-defined]
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b"{}"
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, json.JSONDecodeError):
            self._send_json(400, {"ok": False, "error": "bad json"})
            return

        token_ok = self.headers.get("X-Probe-Token", "") == state.token
        path = self.path
        batch_id = str(payload.get("batch_id") or f"single-{uuid.uuid4().hex[:8]}")
        attempt = int(payload.get("attempt", 1) or 1)
        records = payload.get("records") or (
            [payload] if path.endswith("/probe-receipt") else []
        )
        nonces = [str(r.get("nonce")) for r in records if isinstance(r, dict)]

        with state.lock:
            call = {
                "t_start": time.monotonic(),
                "t_end": None,
                "path": path,
                "batch_id": batch_id,
                "attempt": attempt,
                "nonces": nonces,
                "record_count": len(nonces),
                "token_ok": token_ok,
            }
            state.calls.append(call)
            state.active += 1
            state.max_active = max(state.max_active, state.active)
            count = state.batch_call_count.get(batch_id, 0) + 1
            state.batch_call_count[batch_id] = count
            if not token_ok:
                state.token_failures += 1

        if not token_ok:
            with state.lock:
                state.active -= 1
                call["t_end"] = time.monotonic()
            self._send_json(401, {"ok": False, "detail": "bad token"})
            return

        # 按场景编排服务端延迟 / 失败
        if state.mode == "slow":
            time.sleep(state.slow_delay)
        elif state.mode == "timeout_once" and count == 1:
            time.sleep(state.first_delay)  # 超过采集器 HTTP 超时，触发原批重发
        elif state.mode == "always_fail":
            pass

        with state.lock:
            state.active -= 1
            call["t_end"] = time.monotonic()
            state.unique_nonces.update(nonces)

        if state.mode == "always_fail":
            self._send_json(500, {"ok": False, "error": "mock always failure"})
        else:
            self._send_json(200, {"ok": True, "batch_id": batch_id,
                                  "attempt": attempt, "accepted": len(nonces)})


class MockServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, state: MockState) -> None:
        super().__init__(("127.0.0.1", 0), MockHandler)
        self.state = state


# ---------------------------------------------------------------- 工具

def free_udp_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def wait_until(predicate, timeout: float, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


def send_udp_burst(port: int, count: int, *, bucket_offset: int = 0,
                   interval: float = 0.005) -> List[Tuple[str, float]]:
    sent: List[Tuple[str, float]] = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        for i in range(count):
            nonce = uuid.uuid4().hex
            bucket = (i + bucket_offset) % 12 + 1
            ts = int(time.time() * 1000)
            text = f"ECMP-PROBE-V1 bucket={bucket} nonce={nonce} ts={ts}\n"
            t0 = time.monotonic()
            sock.sendto(text.encode("utf-8"), ("127.0.0.1", port))
            sent.append((nonce, t0))
            time.sleep(interval)
    return sent


def read_jsonl(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    out: List[Dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out


class Scenario:
    def __init__(self, name: str, tee: Tee, failures: List[str]) -> None:
        self.name = name
        self.log = tee.log
        self.failures = failures
        self.run_dir = RUN_DIR / name
        if self.run_dir.exists():
            shutil.rmtree(self.run_dir)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.state: Optional[MockState] = None
        self.server: Optional[MockServer] = None
        self.server_thread: Optional[threading.Thread] = None
        self.proc: Optional[subprocess.Popen] = None
        self.log_fh = None
        self.collector_log = self.run_dir / "collector.log"
        self.udp_port = free_udp_port()
        self.http_port = 0

    def check(self, cond: bool, name: str, detail: str = "") -> None:
        if cond:
            self.log(f"  [PASS] {name}")
        else:
            self.log(f"  [FAIL] {name}  {detail}")
            self.failures.append(f"{self.name}: {name}")

    def start_mock(self, mode: str, **kw: Any) -> None:
        self.state = MockState(mode, **kw)
        self.server = MockServer(self.state)
        self.http_port = int(self.server.server_address[1])
        self.server_thread = threading.Thread(
            target=self.server.serve_forever, name=f"mock-{self.name}", daemon=True
        )
        self.server_thread.start()

    def start_collector(self, params: Dict[str, Any]) -> None:
        assert self.server is not None
        self.log_fh = self.collector_log.open("wb")
        cmd = [
            sys.executable,
            str(ROOT / "services" / "egress_collector.py"),
            "--port-id", PORT_ID,
            "--listen-port", str(self.udp_port),
            "--callback-url", f"http://127.0.0.1:{self.http_port}",
            "--token", TOKEN,
            "--log-dir", str(self.run_dir),
        ]
        for key, value in params.items():
            cmd.append(f"--{key.replace('_', '-')}")
            cmd.append(str(value))
        self.proc = subprocess.Popen(
            cmd, stdout=self.log_fh, stderr=subprocess.STDOUT, cwd=str(ROOT)
        )
        # 等待采集器完成 bind 与启动打印
        ok = wait_until(
            lambda: b"\xe5\x90\x88\xe6\x89\xb9\xe7\x89\x88" in self.collector_log.read_bytes()
            if self.collector_log.exists() else False,
            timeout=6.0,
        )
        if not ok:
            self.log(f"  [WARN] 采集器启动日志未出现合批标识，见 {self.collector_log}")
        time.sleep(0.3)  # 给 socket 绑定/线程一点余量

    def stop_collector(self, *, graceful: bool = True, wait: float = 6.0) -> None:
        if self.proc is None:
            return
        if graceful and self.proc.poll() is None:
            self.proc.terminate()  # SIGTERM -> 采集器优雅收尾
        try:
            self.proc.wait(timeout=wait)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=3)
        if self.log_fh is not None:
            self.log_fh.close()
            self.log_fh = None

    def stop_mock(self) -> None:
        if self.server is not None:
            try:
                self.server.shutdown()
                self.server.server_close()
            except Exception:
                pass
        self.server = None

    def collector_text(self) -> str:
        return self.collector_log.read_text(encoding="utf-8", errors="replace") if self.collector_log.exists() else ""

    def receipts(self) -> List[Dict[str, Any]]:
        return read_jsonl(self.run_dir / f"receipts_{PORT_ID}.jsonl")

    def undelivered(self) -> List[Dict[str, Any]]:
        return read_jsonl(self.run_dir / f"undelivered_{PORT_ID}.jsonl")

    def timeline(self) -> str:
        assert self.state is not None
        lines = []
        for c in sorted(self.state.calls, key=lambda x: x["t_start"]):
            end = c["t_end"] if c["t_end"] is not None else time.monotonic()
            lines.append(
                f"    HTTP call#{c['idx'] if 'idx' in c else '-'} "
                f"batch={c['batch_id'][:12]} attempt={c['attempt']} n={c['record_count']} "
                f"token={'ok' if c['token_ok'] else 'BAD'} "
                f"start=+{c['t_start'] - self._t0:.3f}s dur={end - c['t_start']:.3f}s"
            )
        return "\n".join(lines)

    _t0 = time.monotonic()

    def close(self) -> None:
        self.stop_collector()
        self.stop_mock()


# ---------------------------------------------------------------- 场景

def scenario_burst(s: Scenario) -> None:
    s.log("\n" + "-" * 78)
    s.log("S1 突发满批：12 个 UDP 包快速打入同一口，max_batch_size=5 / max_wait=1.0s")
    s.log("-" * 78)
    s.start_mock("normal")
    s.start_collector({
        "max_batch_size": 5,
        "max_wait_seconds": 1.0,
        "pending_max": 200,
        "max_inflight": 2,
        "http_timeout_seconds": 2.0,
        "retry_delay_seconds": 0.2,
    })
    sent = send_udp_burst(s.udp_port, 12, interval=0.005)
    assert s.state is not None
    ok = wait_until(lambda: len(s.state.calls) >= 3, timeout=10.0)
    time.sleep(0.6)  # 观察是否有多余回调
    s.check(ok and len(s.state.calls) == 3,
            "12 包合为 3 批（5+5+2），mock 恰好收到 3 次 HTTP 回调（旧逐包模式为 12 次）",
            f"calls={len(s.state.calls)}")
    sizes = [c["record_count"] for c in s.state.calls]
    s.check(sizes == [5, 5, 2], f"批条数顺序为满批 5、满批 5、零星 2（实际 {sizes}）")
    s.check(all(c["attempt"] == 1 for c in s.state.calls), "健康网络下三批均一次成功（attempt 全为 1）")
    bids = [c["batch_id"] for c in s.state.calls]
    s.check(len(set(bids)) == 3 and all(bids.count(b) == 1 for b in bids),
            "每个 batch_id 只发起 1 次 HTTP 回调（正常满批只发一次）", str(bids))
    sent_nonces = {n for n, _ in sent}
    called_nonces = {n for c in s.state.calls for n in c["nonces"]}
    s.check(sent_nonces == called_nonces and len(s.state.unique_nonces) == 12,
            "12 个发送 nonce 与回调 records 完全一致且无重复")
    s.check(all(c["token_ok"] for c in s.state.calls), "批量回调携带正确 X-Probe-Token（沿用原鉴权）")

    # 时序：第 5 个包发出 -> 第一批 HTTP 开始 应立即（<0.8s）
    first_start = min(c["t_start"] for c in s.state.calls)
    full_flush_latency = first_start - sent[4][1]
    s.check(full_flush_latency < 0.8,
            f"满批立即发：第 5 包到首批 HTTP 发出延迟 {full_flush_latency*1000:.0f}ms < 800ms")
    # 零星批（第 11 包为该批首条，索引 10）从入队起 <= 1.0s + 调度余量
    tail_call = max(s.state.calls, key=lambda c: c["t_start"])
    tail_wait = tail_call["t_start"] - sent[10][1]
    s.check(tail_wait <= 1.0 + 1.0,
            f"零星回执最多等一个攒批时限：尾批首条入队到发出 {tail_wait:.3f}s ≤ 1.0s+调度余量")
    s.log("  回调时间线（相对脚本起点）：")
    s.log(s.timeline())

    receipts = s.receipts()
    rec_nonces = {e.get("nonce") for e in receipts if e.get("recognized")}
    s.check(len(receipts) == 12 and rec_nonces == sent_nonces,
            f"UDP 逐包写 JSONL：receipts_{PORT_ID}.jsonl 共 {len(receipts)} 条且 nonce 齐全")
    dead = s.undelivered()
    s.check(dead == [], f"健康路径无死信（undelivered 行数={len(dead)}）")
    batch_log_lines = [ln for ln in s.collector_text().splitlines() if "批量回调已确认" in ln]
    s.log("  采集器确认日志：")
    for ln in batch_log_lines:
        s.log("    " + ln.strip())


def scenario_slow(s: Scenario) -> None:
    s.log("\n" + "-" * 78)
    s.log("S2 慢回包 + 每口最多两批在途：6 包、每批 2 条，mock 每请求延迟 0.8s（超时设 2.0s）")
    s.log("-" * 78)
    s.start_mock("slow", slow_delay=0.8)
    s.start_collector({
        "max_batch_size": 2,
        "max_wait_seconds": 0.3,
        "pending_max": 100,
        "max_inflight": 2,
        "http_timeout_seconds": 2.0,
        "retry_delay_seconds": 0.2,
    })
    sent = send_udp_burst(s.udp_port, 6, interval=0.02)
    assert s.state is not None
    ok = wait_until(lambda: len(s.state.calls) >= 3, timeout=12.0)
    wait_until(lambda: all(c["t_end"] is not None for c in s.state.calls), timeout=6.0)
    s.check(ok and len(s.state.calls) == 3, "6 包形成 3 批，mock 收到 3 次回调", f"calls={len(s.state.calls)}")
    sizes = [c["record_count"] for c in sorted(s.state.calls, key=lambda c: c["t_start"])]
    s.check(sizes == [2, 2, 2], f"每批 2 条（实际 {sizes}）")
    s.check(all(c["attempt"] == 1 for c in s.state.calls),
            "慢回包但未超客户端超时：无重发（attempt 全 1）")
    s.check(s.state.max_active == 2,
            f"服务端观测到最大并发在途 HTTP 请求 = {s.state.max_active}（硬性上限 2，绝不出现 3）")

    ordered = sorted(s.state.calls, key=lambda c: c["t_start"])
    c0, c1, c2 = ordered
    overlap = c1["t_start"] < (c0["t_end"] or c0["t_start"]) - 0.2
    s.check(overlap, "第一批慢批等回包期间，第二个满批凭剩余名额并发先上报（两请求时间重叠 >0.2s）")
    first_slot_free = min(c0["t_end"] or 0, c1["t_end"] or 0)
    s.check(c2["t_start"] >= first_slot_free - 0.15,
            "第三批在两个在途批之一释放名额后才发出（FIFO 等名额）")
    span = (c2["t_end"] or c2["t_start"]) - c0["t_start"]
    s.check(span >= 1.2, f"时间线符合“2 并发 + 0.8s 慢响应”：总跨度 {span:.2f}s ≥ ~1.6s 量级被串行化的第三批")
    s.log("  回调时间线：")
    s.log(s.timeline())
    sent_nonces = {n for n, _ in sent}
    called_nonces = {n for c in s.state.calls for n in c["nonces"]}
    s.check(sent_nonces == called_nonces and len(s.state.unique_nonces) == 6,
            "6 个 nonce 全部确认且无重复")
    s.check(s.undelivered() == [], "慢回包场景无死信")
    s.check(len(s.receipts()) == 6, "JSONL 逐包落盘 6 条")


def scenario_resend(s: Scenario) -> None:
    s.log("\n" + "-" * 78)
    s.log("S3 回包超时重发原批一次：4 包成 1 个满批；mock 对每批首请求延迟 1.2s（客户端超时 0.35s）")
    s.log("-" * 78)
    s.start_mock("timeout_once", first_delay=1.2)
    s.start_collector({
        "max_batch_size": 4,
        "max_wait_seconds": 0.5,
        "pending_max": 100,
        "max_inflight": 2,
        "http_timeout_seconds": 0.35,
        "retry_delay_seconds": 0.2,
    })
    sent = send_udp_burst(s.udp_port, 4, interval=0.01)
    assert s.state is not None
    ok = wait_until(lambda: len(s.state.calls) >= 2, timeout=8.0)
    time.sleep(1.6)  # 等重发成功落账，并让被超时的首个慢 handler 自行结束
    s.check(ok and len(s.state.calls) == 2,
            f"mock 共收到 2 次 HTTP 请求（首次超时 + 原批重发 1 次；实际 {len(s.state.calls)}）")
    bids = {c["batch_id"] for c in s.state.calls}
    s.check(len(bids) == 1, f"两次请求属于同一个 batch_id（原批重发，实际 {bids}）")
    attempts = [c["attempt"] for c in sorted(s.state.calls, key=lambda c: c["t_start"])]
    s.check(attempts == [1, 2], f"attempt 序号为 [1,2]（实际 {attempts}）")
    c1, c2 = sorted(s.state.calls, key=lambda c: c["t_start"])
    s.check(c1["nonces"] == c2["nonces"], "重发的 records 与原批完全相同（同 4 个 nonce、同顺序）")
    sent_nonces = {n for n, _ in sent}
    s.check(set(c1["nonces"]) == sent_nonces and len(s.state.unique_nonces) == 4,
            "mock 侧按 nonce 并集去重后仍是 4 条（同批只入账一次的客户端侧证据）")
    text = s.collector_text()
    s.check("原批" in text and "重发" in text, "采集器日志明确记录“按原批重发一次”")
    s.check("批量回调已确认" in text and "attempt=2" in text,
            "采集器日志记录重发后 HTTP 200 已确认（attempt=2）")
    s.check("最终未获确认" not in text, "重发成功后未进入最终失败/死信路径")
    s.check(s.undelivered() == [], "重发成功，无 undelivered 死信")
    s.log("  回调时间线：")
    s.log(s.timeline())
    s.log("  采集器关键日志：")
    for ln in s.collector_text().splitlines():
        if any(k in ln for k in ("封批", "批量回调失败", "重发", "已确认")):
            s.log("    " + ln.strip())


def scenario_pending_full(s: Scenario) -> None:
    s.log("\n" + "-" * 78)
    s.log("S4a 待报条数上限已满：pending_max=3、单批 10、攒批 10s；突发 5 包")
    s.log("-" * 78)
    s.start_mock("normal")
    s.start_collector({
        "max_batch_size": 10,
        "max_wait_seconds": 10.0,
        "pending_max": 3,
        "max_inflight": 2,
        "http_timeout_seconds": 1.0,
        "retry_delay_seconds": 0.1,
    })
    sent = send_udp_burst(s.udp_port, 5, interval=0.01)
    dead_ok = wait_until(lambda: len(s.undelivered()) >= 2, timeout=4.0)
    time.sleep(0.8)
    assert s.state is not None
    s.check(dead_ok, "第 4、5 条回执因待报已满被拒绝并写入 undelivered_P1.jsonl")
    dead = s.undelivered()
    rejected_nonces = [d.get("nonce") for d in dead]
    expected_rejected = [sent[3][0], sent[4][0]]
    s.check(rejected_nonces == expected_rejected,
            f"死信逐条记录的正是超出上限的 2 个 nonce（实际 {rejected_nonces}）")
    s.check(all(d.get("reason") == "pending_full" for d in dead), "死信 reason=pending_full")
    s.check(len(s.state.calls) == 0,
            "攒批未触发（10 条/10s 窗口均未到），前 3 条仍在攒批缓冲，期间无 HTTP 回调",
            f"calls={len(s.state.calls)}")
    receipts = s.receipts()
    s.check(len(receipts) == 5 and {e.get("nonce") for e in receipts} == {n for n, _ in sent},
            "待报满不影响 UDP 接收：receipts_P1.jsonl 仍逐包写入全部 5 条")
    # 优雅停止 -> 残余 3 条封 shutdown_flush 批发出
    s.stop_collector()
    flush_ok = wait_until(lambda: len(s.state.calls) >= 1, timeout=4.0)
    s.check(flush_ok and s.state.calls[0]["record_count"] == 3,
            f"SIGTERM 优雅收尾把缓冲的 3 条封批发出（calls={len(s.state.calls)}，"
            f"首批 n={s.state.calls[0]['record_count'] if s.state.calls else '-'}）")


def scenario_callback_failed(s: Scenario) -> None:
    s.log("\n" + "-" * 78)
    s.log("S4b 回调最终未确认：mock 恒返回 500；2 包成 1 批（上限 2），重发一次仍失败")
    s.log("-" * 78)
    s.start_mock("always_fail")
    s.start_collector({
        "max_batch_size": 2,
        "max_wait_seconds": 0.3,
        "pending_max": 100,
        "max_inflight": 2,
        "http_timeout_seconds": 0.5,
        "retry_delay_seconds": 0.1,
    })
    sent = send_udp_burst(s.udp_port, 2, interval=0.01)
    dead_ok = wait_until(lambda: len(s.undelivered()) >= 2, timeout=8.0)
    assert s.state is not None
    s.check(dead_ok, "原批两次尝试均失败后，2 个 nonce 写入 undelivered_P1.jsonl")
    s.check(len(s.state.calls) == 2,
            f"恰好 2 次 HTTP 请求（首次 + 原批重发一次；实际 {len(s.state.calls)}）")
    attempts = [c["attempt"] for c in sorted(s.state.calls, key=lambda c: c["t_start"])]
    s.check(attempts == [1, 2], f"attempt=[1,2]（实际 {attempts}）")
    dead = s.undelivered()
    sent_nonces = {n for n, _ in sent}
    s.check({d.get("nonce") for d in dead} == sent_nonces, "死信 nonce 与发送的 2 包一致")
    s.check(all(d.get("reason") == "callback_failed" for d in dead), "死信 reason=callback_failed")
    s.check(all(d.get("batch_id") == s.state.calls[0]["batch_id"] for d in dead),
            "死信记录了失败原批的 batch_id，可与 HTTP 流水对账")
    text = s.collector_text()
    s.check("最终未获确认" in text, "采集器日志记录“批量回调最终未获确认”")
    s.check(len(s.receipts()) == 2, "收包 JSONL 证据完整（2 条），回调失败不影响落盘")
    s.log("  采集器关键日志：")
    for ln in s.collector_text().splitlines():
        if any(k in ln for k in ("封批", "失败", "重发", "未获确认", "最终合批统计")):
            s.log("    " + ln.strip())


SCENARIOS = [
    ("S1-burst-full-once", scenario_burst),
    ("S2-slow-two-inflight", scenario_slow),
    ("S3-timeout-resend-once", scenario_resend),
    ("S4a-pending-full", scenario_pending_full),
    ("S4b-callback-final-failed", scenario_callback_failed),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="合批上报端到端自测（真实采集器子进程 + mock 回调）")
    parser.add_argument("--keep-run-dir", action="store_true", help="保留 artifacts/batch-selftest-run 现场")
    args = parser.parse_args()

    tee = Tee(TRANSCRIPT)
    log = tee.log
    failures: List[str] = []

    log("=" * 78)
    log("出口回执合批上报 —— 端到端自测（突发 / 慢回包 / 重发 / 满额与最终失败记账）")
    log(f"时间={datetime.now().isoformat(timespec='seconds')}")
    log(f"Python={sys.version.split()[0]}  平台={sys.platform}")
    log(f"采集器={ROOT / 'services' / 'egress_collector.py'}")
    log(f"实录={TRANSCRIPT}")
    log("方式：每个场景启动真实采集器子进程（真实 UDP/JSONL/HTTP）+ 标准库 mock 回调服务")
    log("=" * 78)

    for name, fn in SCENARIOS:
        scenario = Scenario(name, tee, failures)
        try:
            fn(scenario)
        except Exception as exc:  # 场景级异常也要计入失败并继续后续场景
            import traceback
            log(f"  [ERROR] 场景 {name} 抛出异常: {type(exc).__name__}: {exc}")
            log(traceback.format_exc())
            failures.append(f"{name}: exception {exc}")
        finally:
            keep = args.keep_run_dir
            scenario.close()
            if not keep:
                # 保留 collector.log / JSONL / 死信以便排查；仅删除空目录不需要
                log(f"  现场目录（含 collector.log、receipts/undelivered JSONL）：{scenario.run_dir}")

    log("\n" + "=" * 78)
    if failures:
        log(f"自测结果：{len(failures)} 组断言失败：")
        for item in failures:
            log(f"  - {item}")
        log("=" * 78)
        tee.close()
        return 1
    log("自测结果：全部断言通过 ✔（S1 突发满批单次回调 / S2 慢回包两批在途与余量调度 / "
        "S3 超时原批重发一次且不重复入账 / S4a 待报满记 nonce / S4b 最终失败记 nonce）")
    log(f"完整实录: {TRANSCRIPT}")
    log(f"各场景现场: {RUN_DIR}/S1-burst-full-once ... S4b-callback-final-failed")
    log("=" * 78)
    tee.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
