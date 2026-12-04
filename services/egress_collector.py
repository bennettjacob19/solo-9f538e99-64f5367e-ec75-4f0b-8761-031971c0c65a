#!/usr/bin/env python3
"""ECMP 改道演练 —— 单个上联口的本地 UDP 采集器（出口侧）。

职责：
1. 在 UDP 端口监听带桶号的 ECMP-PROBE-V1 报文，证明“哪个出口实际收到了包”；
2. 把**每一个**收到的报文逐包追加到 receipts_<PORT>.jsonl（含桶号/nonce/对端地址/时间），
   UDP 接收与落盘不依赖回调成败；
3. 打印人类可读日志（docker compose logs egress-pX 可直接看到桶号）；
4. 把同一出口（本进程即一个口）的实收回执**合批**后回调演练台
   POST /api/internal/probe-receipt/batch（沿用 X-Probe-Token 鉴权）；
   单条回调接口 /api/internal/probe-receipt 仍在 app 侧保留可用。

合批调度语义（每个口一套参数，CLI / 环境变量均可设置）：
- ``--max-batch-size``（BATCH_MAX_SIZE）：单批条数上限；攒满立即封批发送；
- ``--max-wait-seconds``（BATCH_MAX_WAIT_SECONDS）：最长攒批时间；
  零星回执从**该批第一条入队**起最多等一个攒批时限即封批；
- ``--pending-max``（PENDING_MAX）：待报条数上限，待报 = 攒批缓冲 + 等待发送名额的批
  + 在途 HTTP 批 + 等重试的批（均为未被服务端确认的回执）；
- 每口最多 ``--max-inflight``（BATCH_MAX_INFLIGHT，固定语义为 2）个批次同时在途；
  慢批等回包占住名额时，有余量的新批仍可立即上报，满额后封批进入 FIFO 等待队列；
- 回包超时 / 网络错误 / 非 2xx：把**原批**（同一 batch_id、同一批 records）重发一次；
  服务端按 batch_id + nonce 幂等入账，同批只入账一次；
- 待报已满而新回执无法入队，或原批重发后仍最终未确认：把对应 nonce 逐条记入
  undelivered_<PORT>.jsonl（reason=pending_full / callback_failed），
  UDP 照常接收、receipts_<PORT>.jsonl 照常逐包写入。

纯 Python 标准库实现，可直接用 python3 运行，也可在 Docker 镜像中作为三个服务运行。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import socket
import threading
import time
import uuid
import urllib.error
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional

PACKET_RE = re.compile(
    r"ECMP-PROBE-V1\s+bucket=(\d+)\s+nonce=([0-9A-Za-z\-]+)\s+ts=(\d+)"
)

#: 合批回调路径（app 侧新增；单条接口 SINGLE_CALLBACK_PATH 继续保留）
BATCH_CALLBACK_PATH = "/api/internal/probe-receipt/batch"
SINGLE_CALLBACK_PATH = "/api/internal/probe-receipt"

#: 每口默认合批参数（docker-compose.yml / .env.example 可用同名环境变量覆盖）
DEFAULT_MAX_BATCH_SIZE = 8
DEFAULT_MAX_WAIT_SECONDS = 0.5
DEFAULT_PENDING_MAX = 256
DEFAULT_MAX_INFLIGHT = 2  # 需求硬性语义：每口最多两批在途
DEFAULT_HTTP_TIMEOUT_SECONDS = 2.0
DEFAULT_RETRY_DELAY_SECONDS = 0.3
#: 首次发送 + 失败后“重发原批一次”，即每批最多 2 次 HTTP 尝试
DEFAULT_MAX_ATTEMPTS = 2

#: 死信内存清单上限（文件 JSONL 全量保留，这里仅用于状态快照/自测）
MAX_INMEM_DEAD_LETTERS = 10_000


def parse_packet(data: bytes) -> Optional[Dict[str, Any]]:
    text = data.decode("utf-8", errors="replace").strip()
    match = PACKET_RE.search(text)
    if not match:
        return None
    return {
        "bucket_id": int(match.group(1)),
        "nonce": match.group(2),
        "ts_ms": int(match.group(3)),
        "raw": text,
    }


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def now_ms() -> int:
    return int(time.time() * 1000)


def receipt_record(event: Dict[str, Any]) -> Dict[str, Any]:
    """把收包事件映射为 app 回执契约（与旧单条回调字段保持一致）。"""
    return {
        "port_id": event["port_id"],
        "bucket_id": event["bucket_id"],
        "nonce": event["nonce"],
        "collector_ts_ms": event.get("ts_ms"),
        "raw": (event.get("raw") or "")[:512],
    }


class BatchDeliveryError(RuntimeError):
    """批次 HTTP 投递失败（超时 / 连接错误 / 非 2xx）。"""

    def __init__(self, message: str, *, status: Optional[int] = None, timeout: bool = False):
        super().__init__(message)
        self.status = status
        self.timeout = timeout


def post_batch_http(
    batch: "Batch",
    attempt: int,
    *,
    callback_url: str,
    token: str,
    timeout: float,
) -> None:
    """把一个批次以 JSON POST 到合批回调端点；失败抛 BatchDeliveryError。"""
    url = callback_url.rstrip("/") + BATCH_CALLBACK_PATH
    body = json.dumps(
        {
            "port_id": batch.port_id,
            "batch_id": batch.batch_id,
            "attempt": attempt,
            "batch_ts_ms": now_ms(),
            "records": batch.records(),
        },
        ensure_ascii=False,
    ).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Probe-Token"] = token
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            resp.read()
            status = int(getattr(resp, "status", 200))
    except urllib.error.HTTPError as exc:
        # 401/403 等鉴权失败与 5xx 一样进入“重发一次 → 最终未确认”路径并记 nonce
        raise BatchDeliveryError(f"HTTP {exc.code} {exc.reason}", status=exc.code) from exc
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        timed_out = isinstance(exc, (TimeoutError, socket.timeout)) or (
            isinstance(exc, urllib.error.URLError)
            and isinstance(exc.reason, (TimeoutError, socket.timeout, OSError))
        )
        raise BatchDeliveryError(f"网络/超时错误: {exc}", timeout=timed_out) from exc
    if status != 200:
        raise BatchDeliveryError(f"HTTP {status}", status=status)


@dataclass
class Batch:
    """一个已封批、不可变的回执集合；重发时原样复用同一对象（batch_id/records 不变）。"""

    batch_id: str
    port_id: str
    events: List[Dict[str, Any]]
    created_monotonic: float
    seal_reason: str
    attempts: int = 0
    last_error: Optional[str] = None

    @property
    def short_id(self) -> str:
        return self.batch_id.replace("b_", "")[:8]

    def nonces(self) -> List[str]:
        return [str(ev["nonce"]) for ev in self.events]

    def records(self) -> List[Dict[str, Any]]:
        return [receipt_record(ev) for ev in self.events]


#: 传输函数签名：(batch, attempt) -> None；失败抛 Exception（建议 BatchDeliveryError）
Transport = Callable[[Batch, int], None]
Logger = Callable[[str], None]


class BatchReporter:
    """单出口（单进程）合批上报器。

    线程模型：
    - UDP 主循环只做 ``enqueue``（短临界区），绝不被 HTTP 阻塞；
    - 攒批定时器由 ``threading.Timer`` 在首条入队时武装；
    - 每个被派发的批跑一个独立 worker 线程（含一次重发等待），因此最多
      ``max_inflight`` 个 HTTP 尝试并发，慢批不阻塞新批；
    - worker 结束后在锁内释放名额并 pump FIFO 等待队列。
    """

    def __init__(
        self,
        *,
        port_id: str,
        callback_url: str,
        token: str = "",
        log_dir: Optional[os.PathLike[str] | str] = None,
        max_batch_size: int = DEFAULT_MAX_BATCH_SIZE,
        max_wait_seconds: float = DEFAULT_MAX_WAIT_SECONDS,
        pending_max: int = DEFAULT_PENDING_MAX,
        max_inflight: int = DEFAULT_MAX_INFLIGHT,
        http_timeout_seconds: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
        retry_delay_seconds: float = DEFAULT_RETRY_DELAY_SECONDS,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        transport: Optional[Transport] = None,
        undelivered_path: Optional[Path] = None,
        logger: Optional[Logger] = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.port_id = port_id
        self.callback_url = callback_url
        self.token = token
        self.max_batch_size = int(max_batch_size)
        self.max_wait_seconds = float(max_wait_seconds)
        self.pending_max = int(pending_max)
        self.max_inflight = int(max_inflight)
        self.http_timeout_seconds = float(http_timeout_seconds)
        self.retry_delay_seconds = float(retry_delay_seconds)
        self.max_attempts = int(max_attempts)
        self.clock = clock
        self.sleep = sleep
        self.log: Logger = logger or (lambda msg: print(msg, flush=True))

        if undelivered_path is not None:
            self.undelivered_path: Optional[Path] = Path(undelivered_path)
        elif log_dir is not None:
            self.undelivered_path = Path(log_dir) / f"undelivered_{port_id}.jsonl"
        else:
            self.undelivered_path = None

        if transport is not None:
            self._transport: Transport = transport
        else:
            self._transport = lambda batch, attempt: post_batch_http(
                batch,
                attempt,
                callback_url=callback_url,
                token=token,
                timeout=self.http_timeout_seconds,
            )

        self._lock = threading.RLock()
        self._open: List[Dict[str, Any]] = []          # 正在攒的批（事件列表）
        self._open_first_at: Optional[float] = None
        self._timer: Optional[threading.Timer] = None
        self._ready: Deque[Batch] = deque()            # 已封批但暂无在途名额
        self._inflight: Dict[str, Batch] = {}          # 已派发 worker 的批（含重试等待）
        self._workers: List[threading.Thread] = []
        self._closing = False
        self.dead_letters: List[Dict[str, Any]] = []

        self.metrics: Dict[str, int] = {
            "recognized_enqueued": 0,
            "rejected_pending_full": 0,
            "batches_sealed": 0,
            "http_attempts": 0,
            "acked_batches": 0,
            "acked_nonces": 0,
            "retried_batches": 0,
            "failed_batches": 0,
            "undelivered_nonces": 0,
        }

    # ------------------------------------------------------------ 入队 / 封批

    def _pending_count_locked(self) -> int:
        return (
            len(self._open)
            + sum(len(b.events) for b in self._ready)
            + sum(len(b.events) for b in self._inflight.values())
        )

    def enqueue(self, event: Dict[str, Any]) -> bool:
        """UDP 主循环每收到一个已识别回执调用一次。

        返回 True 表示进入攒批缓冲；False 表示待报上限已满，该 nonce 已写死信文件。
        """
        with self._lock:
            if self._pending_count_locked() >= self.pending_max:
                self.metrics["rejected_pending_full"] += 1
                self._record_dead_letters_locked(
                    [event],
                    reason="pending_full",
                    batch_id=None,
                    detail=f"pending_max={self.pending_max} 当前待报={self._pending_count_locked()}",
                )
                self.log(
                    f"[egress {self.port_id}] ⚠ 待报条数已达上限 {self.pending_max}，"
                    f"nonce={event.get('nonce')} bucket={event.get('bucket_id')} "
                    f"未入批，已记入 undelivered_{self.port_id}.jsonl（UDP 收包与 JSONL 落盘不受影响）"
                )
                return False

            self._open.append(event)
            self.metrics["recognized_enqueued"] += 1
            if len(self._open) == 1:
                self._open_first_at = self.clock()
                self._arm_timer_locked()
            if len(self._open) >= self.max_batch_size:
                self._seal_locked(reason="full")
            return True

    def _arm_timer_locked(self) -> None:
        self._cancel_timer_locked()
        timer = threading.Timer(self.max_wait_seconds, self._on_wait_timeout)
        timer.daemon = True
        self._timer = timer
        timer.start()

    def _cancel_timer_locked(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _on_wait_timeout(self) -> None:
        with self._lock:
            if self._open and not self._closing:
                self._seal_locked(reason="max_wait")

    def _seal_locked(self, *, reason: str) -> Optional[Batch]:
        events = self._open
        if not events:
            return None
        first_at = self._open_first_at if self._open_first_at is not None else self.clock()
        self._open = []
        self._open_first_at = None
        self._cancel_timer_locked()

        batch = Batch(
            batch_id="b_" + uuid.uuid4().hex,
            port_id=self.port_id,
            events=events,
            created_monotonic=first_at,
            seal_reason=reason,
        )
        self.metrics["batches_sealed"] += 1
        waited = max(0.0, self.clock() - batch.created_monotonic)
        self._dispatch_locked(batch)
        self.log(
            f"[egress {self.port_id}] 封批 batch={batch.short_id} n={len(events)} "
            f"触发={reason} 首条等待={waited:.3f}s（上限 {self.max_wait_seconds:.2f}s） "
            f"在途={len(self._inflight)}/{self.max_inflight} 等待名额={len(self._ready)} "
            f"待报={self._pending_count_locked()}"
        )
        return batch

    # ------------------------------------------------------------ 派发 / worker

    def _dispatch_locked(self, batch: Batch) -> None:
        if len(self._inflight) < self.max_inflight:
            self._inflight[batch.batch_id] = batch
            self._start_worker_locked(batch)
        else:
            self._ready.append(batch)
            self.log(
                f"[egress {self.port_id}] 批次 {batch.short_id} 已封批但 {self.max_inflight} "
                f"个在途名额占满（慢批等回包中），进入 FIFO 等待队列（队首 {len(self._ready)} 批）"
            )

    def _start_worker_locked(self, batch: Batch) -> None:
        thread = threading.Thread(
            target=self._worker,
            args=(batch,),
            name=f"batch-{self.port_id}-{batch.short_id}",
            daemon=True,
        )
        self._workers.append(thread)
        thread.start()

    def _pump_ready(self) -> None:
        """worker 结束释放名额后，尽量把等待队列中的批派发出去。"""
        with self._lock:
            while self._ready and len(self._inflight) < self.max_inflight:
                batch = self._ready.popleft()
                self._inflight[batch.batch_id] = batch
                self._start_worker_locked(batch)

    def _worker(self, batch: Batch) -> None:
        attempt = 0
        while True:
            attempt += 1
            batch.attempts = attempt
            with self._lock:
                self.metrics["http_attempts"] += 1
            try:
                self._transport(batch, attempt)
            except Exception as exc:  # 任何投递失败都走“原批重发一次 / 最终死信”
                batch.last_error = f"{type(exc).__name__}: {exc}"
                self.log(
                    f"[egress {self.port_id}] 批量回调失败 batch={batch.short_id} "
                    f"第 {attempt}/{self.max_attempts} 次: {batch.last_error}"
                )
                if attempt < self.max_attempts:
                    with self._lock:
                        self.metrics["retried_batches"] += 1
                    self.log(
                        f"[egress {self.port_id}] ↻ 回包失败，按规则把**原批**重发一次 "
                        f"batch={batch.short_id}（同一 batch_id，{len(batch.events)} 条 nonce 不变），"
                        f"{self.retry_delay_seconds:.2f}s 后重试"
                    )
                    self.sleep(self.retry_delay_seconds)
                    continue

                # 重发后仍未确认：整批 nonce 记死信，释放名额
                with self._lock:
                    self._inflight.pop(batch.batch_id, None)
                    self.metrics["failed_batches"] += 1
                    self.metrics["undelivered_nonces"] += len(batch.events)
                    self._record_dead_letters_locked(
                        batch.events,
                        reason="callback_failed",
                        batch_id=batch.batch_id,
                        detail=batch.last_error or "callback not acknowledged after one resend",
                    )
                self.log(
                    f"[egress {self.port_id}] ✖ 批量回调最终未获确认 batch={batch.short_id} "
                    f"（已重发 1 次），{len(batch.events)} 个 nonce 已逐条记入 "
                    f"undelivered_{self.port_id}.jsonl: {','.join(batch.nonces()[:4])}"
                    + ("…" if len(batch.nonces()) > 4 else "")
                )
                self._pump_ready()
                return

            with self._lock:
                self._inflight.pop(batch.batch_id, None)
                self.metrics["acked_batches"] += 1
                self.metrics["acked_nonces"] += len(batch.events)
            self.log(
                f"[egress {self.port_id}] ✔ 批量回调已确认 batch={batch.short_id} "
                f"n={len(batch.events)} attempt={attempt} → HTTP 200"
            )
            self._pump_ready()
            return

    # ------------------------------------------------------------ 死信 / 状态

    def _record_dead_letters_locked(
        self,
        events: List[Dict[str, Any]],
        *,
        reason: str,
        batch_id: Optional[str],
        detail: Optional[str],
    ) -> None:
        for event in events:
            record = {
                "port_id": self.port_id,
                "recorded_at_ms": now_ms(),
                "reason": reason,  # pending_full | callback_failed
                "batch_id": batch_id,
                "nonce": event.get("nonce"),
                "bucket_id": event.get("bucket_id"),
                "peer": event.get("peer"),
                "detail": detail,
            }
            self.dead_letters.append(record)
            if len(self.dead_letters) > MAX_INMEM_DEAD_LETTERS:
                del self.dead_letters[: len(self.dead_letters) - MAX_INMEM_DEAD_LETTERS]
            if self.undelivered_path is not None:
                try:
                    self.undelivered_path.parent.mkdir(parents=True, exist_ok=True)
                    with self.undelivered_path.open("a", encoding="utf-8") as fh:
                        fh.write(json.dumps(record, ensure_ascii=False) + "\n")
                except OSError as exc:
                    self.log(
                        f"[egress {self.port_id}] 写 undelivered 死信文件失败 "
                        f"{self.undelivered_path}: {exc}"
                    )

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "port_id": self.port_id,
                "config": {
                    "max_batch_size": self.max_batch_size,
                    "max_wait_seconds": self.max_wait_seconds,
                    "pending_max": self.pending_max,
                    "max_inflight": self.max_inflight,
                    "http_timeout_seconds": self.http_timeout_seconds,
                    "retry_delay_seconds": self.retry_delay_seconds,
                    "max_attempts": self.max_attempts,
                },
                "open_count": len(self._open),
                "ready_count": len(self._ready),
                "inflight_count": len(self._inflight),
                "pending_count": self._pending_count_locked(),
                "inflight_batches": [
                    {"batch_id": b.batch_id, "n": len(b.events), "attempts": b.attempts}
                    for b in self._inflight.values()
                ],
                "metrics": dict(self.metrics),
                "dead_letters": [dict(d) for d in self.dead_letters[-50:]],
            }

    def close(self, join_timeout: float = 8.0) -> None:
        """优雅停止：取消定时器，把残余攒批封批派发，并等待在途 worker 收尾。"""
        with self._lock:
            self._closing = True
            self._cancel_timer_locked()
            if self._open:
                self._seal_locked(reason="shutdown_flush")
            # 名额空闲时把等待队列也派出去
            while self._ready and len(self._inflight) < self.max_inflight:
                batch = self._ready.popleft()
                self._inflight[batch.batch_id] = batch
                self._start_worker_locked(batch)
            workers = list(self._workers)
        deadline = time.monotonic() + join_timeout
        for thread in workers:
            remaining = max(0.05, deadline - time.monotonic())
            thread.join(timeout=remaining)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="ECMP drill egress UDP collector（合批上报版）")
    parser.add_argument("--port-id", required=True, choices=["P1", "P2", "P3"])
    parser.add_argument(
        "--listen-port",
        type=int,
        default=int(os.getenv("UDP_LISTEN_PORT", "9100")),
    )
    parser.add_argument("--listen-host", default="0.0.0.0")
    parser.add_argument(
        "--callback-url",
        default=os.getenv("CALLBACK_URL", "http://app:8000"),
    )
    parser.add_argument(
        "--token",
        default=os.getenv("PROBE_INTERNAL_TOKEN", ""),
        help="与演练台 PROBE_INTERNAL_TOKEN 一致的内部回调令牌（合批/单条接口共用）",
    )
    parser.add_argument(
        "--log-dir",
        default=os.getenv("LOG_DIR", "logs/egress"),
    )
    parser.add_argument(
        "--max-batch-size",
        type=int,
        default=_env_int("BATCH_MAX_SIZE", DEFAULT_MAX_BATCH_SIZE),
        help="单批条数上限，攒满立即发（env BATCH_MAX_SIZE，默认 8）",
    )
    parser.add_argument(
        "--max-wait-seconds",
        type=float,
        default=_env_float("BATCH_MAX_WAIT_SECONDS", DEFAULT_MAX_WAIT_SECONDS),
        help="最长攒批时间：零星批从首条入队起最多等待该秒数（env BATCH_MAX_WAIT_SECONDS，默认 0.5）",
    )
    parser.add_argument(
        "--pending-max",
        type=int,
        default=_env_int("PENDING_MAX", DEFAULT_PENDING_MAX),
        help="待报条数上限（含在途与等重试；env PENDING_MAX，默认 256）",
    )
    parser.add_argument(
        "--max-inflight",
        type=int,
        default=_env_int("BATCH_MAX_INFLIGHT", DEFAULT_MAX_INFLIGHT),
        help="每口最多在途批数（语义上限 2，env BATCH_MAX_INFLIGHT，默认 2）",
    )
    parser.add_argument(
        "--http-timeout-seconds",
        type=float,
        default=_env_float("BATCH_HTTP_TIMEOUT", DEFAULT_HTTP_TIMEOUT_SECONDS),
        help="单次 HTTP 回调超时秒数（env BATCH_HTTP_TIMEOUT，默认 2.0）",
    )
    parser.add_argument(
        "--retry-delay-seconds",
        type=float,
        default=_env_float("BATCH_RETRY_DELAY_SECONDS", DEFAULT_RETRY_DELAY_SECONDS),
        help="原批重发前等待秒数（env BATCH_RETRY_DELAY_SECONDS，默认 0.3）",
    )
    return parser


def main() -> int:
    args = build_arg_parser().parse_args()

    if args.max_batch_size < 1:
        print("[egress] --max-batch-size 必须 >= 1", flush=True)
        return 2
    if args.max_wait_seconds <= 0:
        print("[egress] --max-wait-seconds 必须 > 0", flush=True)
        return 2
    if args.pending_max < 1:
        print("[egress] --pending-max 必须 >= 1", flush=True)
        return 2
    if args.max_inflight < 1:
        print("[egress] --max-inflight 必须 >= 1", flush=True)
        return 2
    if args.http_timeout_seconds <= 0:
        print("[egress] --http-timeout-seconds 必须 > 0", flush=True)
        return 2
    if args.pending_max < args.max_batch_size:
        print(
            f"[egress {args.port_id}] 警告：pending-max={args.pending_max} < "
            f"max-batch-size={args.max_batch_size}，满批前可能先触发待报上限拒绝",
            flush=True,
        )

    log_dir = Path(args.log_dir)
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(f"[egress {args.port_id}] 无法创建日志目录 {log_dir}: {exc}", flush=True)

    jsonl_path = log_dir / f"receipts_{args.port_id}.jsonl"
    undelivered_path = log_dir / f"undelivered_{args.port_id}.jsonl"

    reporter = BatchReporter(
        port_id=args.port_id,
        callback_url=args.callback_url,
        token=args.token,
        undelivered_path=undelivered_path,
        max_batch_size=args.max_batch_size,
        max_wait_seconds=args.max_wait_seconds,
        pending_max=args.pending_max,
        max_inflight=args.max_inflight,
        http_timeout_seconds=args.http_timeout_seconds,
        retry_delay_seconds=args.retry_delay_seconds,
    )

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind((args.listen_host, args.listen_port))
    except OSError as exc:
        print(
            f"[egress {args.port_id}] 绑定 {args.listen_host}:{args.listen_port} 失败: {exc}",
            flush=True,
        )
        return 2

    # docker stop / 本机 kill 发出 SIGTERM 时走与 Ctrl-C 相同的优雅收尾
    def _handle_sigterm(signum: int, frame: Any) -> None:
        raise KeyboardInterrupt()

    signal.signal(signal.SIGTERM, _handle_sigterm)

    print(
        f"[egress {args.port_id}] UDP 采集器（合批版）已监听 {args.listen_host}:{args.listen_port} "
        f"（收包日志 {jsonl_path}，死信 {undelivered_path}）",
        flush=True,
    )
    print(
        f"[egress {args.port_id}] 合批参数：单批≤{args.max_batch_size} 条 / 攒批≤"
        f"{args.max_wait_seconds:.2f}s / 待报上限 {args.pending_max}（含在途+等重试）/ "
        f"在途批≤{args.max_inflight} / HTTP 超时 {args.http_timeout_seconds:.2f}s / "
        f"失败原批重发 1 次（重试间隔 {args.retry_delay_seconds:.2f}s）/ 回调 {args.callback_url}"
        f"{BATCH_CALLBACK_PATH}（令牌{'已配置' if args.token else '未配置'}）",
        flush=True,
    )

    try:
        while True:
            data, addr = sock.recvfrom(65535)
            recv_ms = int(time.time() * 1000)
            parsed = parse_packet(data)
            peer = f"{addr[0]}:{addr[1]}"

            if parsed is None:
                event: Dict[str, Any] = {
                    "port_id": args.port_id,
                    "received_at_ms": recv_ms,
                    "peer": peer,
                    "bucket_id": None,
                    "nonce": None,
                    "ts_ms": None,
                    "raw": data.decode("utf-8", errors="replace")[:512],
                    "recognized": False,
                }
                print(
                    f"[egress {args.port_id}] 收到无法识别的 UDP 包 from {peer}: "
                    f"{event['raw']!r}",
                    flush=True,
                )
            else:
                event = {
                    "port_id": args.port_id,
                    "received_at_ms": recv_ms,
                    "peer": peer,
                    "recognized": True,
                    **parsed,
                }
                print(
                    f"[egress {args.port_id}] ✔ 收到带桶号探测包 bucket={parsed['bucket_id']} "
                    f"nonce={parsed['nonce'][:8]} from {peer} → 入合批队列",
                    flush=True,
                )

            # 无论是否识别、无论回调是否可用，逐包持久化收包证据
            try:
                with jsonl_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            except OSError as exc:
                print(f"[egress {args.port_id}] 写 JSONL 失败: {exc}", flush=True)

            if event.get("recognized"):
                reporter.enqueue(event)
    except KeyboardInterrupt:
        print(f"[egress {args.port_id}] 收到中断/终止信号，开始优雅收尾（封残余批并等待在途回调）…",
              flush=True)
    finally:
        sock.close()
        reporter.close()
        snap = reporter.snapshot()
        print(
            f"[egress {args.port_id}] 已停止。最终合批统计：{json.dumps(snap['metrics'], ensure_ascii=False)}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
