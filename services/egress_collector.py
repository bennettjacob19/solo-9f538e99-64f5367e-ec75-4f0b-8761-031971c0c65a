#!/usr/bin/env python3
"""ECMP 改道演练 —— 单个上联口的本地 UDP 采集器（出口侧）。

职责：
1. 在 UDP 端口监听带桶号的 ECMP-PROBE-V1 报文，证明“哪个出口实际收到了包”；
2. 把每个收到的报文追加到 receipts_<PORT>.jsonl（含桶号/nonce/对端地址/时间）；
3. 打印人类可读日志（docker compose logs egress-pX 可直接看到桶号）；
4. 尽力回调演练台 POST /api/internal/probe-receipt，供 /api/probe/round 汇总核对。

纯 Python 标准库实现，可直接用 python3 运行，也可在 Docker 镜像中作为三个服务运行。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import socket
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional

PACKET_RE = re.compile(
    r"ECMP-PROBE-V1\s+bucket=(\d+)\s+nonce=([0-9A-Za-z\-]+)\s+ts=(\d+)"
)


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


def post_receipt(
    callback_url: str,
    token: str,
    event: Dict[str, Any],
    retries: int = 2,
) -> None:
    url = callback_url.rstrip("/") + "/api/internal/probe-receipt"
    body = json.dumps(
        {
            "port_id": event["port_id"],
            "bucket_id": event["bucket_id"],
            "nonce": event["nonce"],
            "collector_ts_ms": event["ts_ms"],
            "raw": event["raw"][:512],
        },
        ensure_ascii=False,
    ).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Probe-Token"] = token
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, data=body, headers=headers, method="POST")
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                resp.read()
            return
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            if attempt == retries - 1:
                print(
                    f"[egress {event['port_id']}] 回调失败（不影响收包证据）: {exc}",
                    flush=True,
                )
            else:
                time.sleep(0.2 * (attempt + 1))


def main() -> int:
    parser = argparse.ArgumentParser(description="ECMP drill egress UDP collector")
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
        help="与演练台 PROBE_INTERNAL_TOKEN 一致的内部回调令牌",
    )
    parser.add_argument(
        "--log-dir",
        default=os.getenv("LOG_DIR", "logs/egress"),
    )
    args = parser.parse_args()

    log_dir = Path(args.log_dir)
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(f"[egress {args.port_id}] 无法创建日志目录 {log_dir}: {exc}", flush=True)

    jsonl_path = log_dir / f"receipts_{args.port_id}.jsonl"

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

    print(
        f"[egress {args.port_id}] UDP 采集器已监听 {args.listen_host}:{args.listen_port} "
        f"（日志 {jsonl_path}，回调 {args.callback_url}）",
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
                    f"nonce={parsed['nonce'][:8]} from {peer}",
                    flush=True,
                )

            try:
                with jsonl_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            except OSError as exc:
                print(f"[egress {args.port_id}] 写 JSONL 失败: {exc}", flush=True)

            if event.get("recognized"):
                threading.Thread(
                    target=post_receipt,
                    kwargs={
                        "callback_url": args.callback_url,
                        "token": args.token,
                        "event": event,
                    },
                    daemon=True,
                ).start()
    except KeyboardInterrupt:
        print(f"[egress {args.port_id}] 收到中断，退出。", flush=True)
    finally:
        sock.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
