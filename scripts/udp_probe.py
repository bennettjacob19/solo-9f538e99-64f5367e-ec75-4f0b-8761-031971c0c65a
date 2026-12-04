#!/usr/bin/env python3
"""手工发送带桶号的本地 UDP 探测包，直接核对某个出口采集器是否收到。

示例：
  python3 scripts/udp_probe.py --host 127.0.0.1 --port 9101 --bucket 5
  python3 scripts/udp_probe.py --targets 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 \
      --buckets 1,2,3,4,5 --repeat 1

报文格式与 app/probe.py、services/egress_collector.py 完全一致：
  ECMP-PROBE-V1 bucket=<n> nonce=<uuid> ts=<ms>
"""
from __future__ import annotations

import argparse
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.probe import encode_packet, send_udp  # noqa: E402


def parse_target(value: str) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    if not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"目标应为 host:port: {value!r}")
    return host, int(port)


def main() -> int:
    parser = argparse.ArgumentParser(description="发送带桶号的 ECMP UDP 探测包")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9101, help="目标 UDP 端口（P1=9101/P2=9102/P3=9103）")
    parser.add_argument(
        "--targets",
        default=None,
        help="逗号分隔的 host:port 列表；给出后忽略 --host/--port，按顺序与桶配对或广播发送",
    )
    parser.add_argument("--bucket", type=int, default=None, help="单个桶号 1..12（给出后覆盖 --buckets）")
    parser.add_argument("--buckets", default="1-12", help="桶号列表，如 1,3,5 或 1-6（默认 1-12 全部）")
    parser.add_argument("--repeat", type=int, default=1, help="每个包重复发送次数（默认 1）")
    parser.add_argument("--interval", type=float, default=0.05)
    args = parser.parse_args()

    if args.bucket is not None:
        buckets = [args.bucket]
    else:
        buckets = []
        for part in args.buckets.split(","):
            part = part.strip()
            if not part:
                continue
            if "-" in part:
                lo, hi = part.split("-", 1)
                buckets.extend(range(int(lo), int(hi) + 1))
            else:
                buckets.append(int(part))
    for b in buckets:
        if b not in range(1, 13):
            parser.error(f"桶号必须在 1..12: {b}")

    if args.targets:
        targets = [parse_target(t.strip()) for t in args.targets.split(",") if t.strip()]
    else:
        targets = [(args.host, args.port)]

    sent = 0
    for bucket in buckets:
        for host, port in targets:
            for _ in range(max(1, args.repeat)):
                nonce = uuid.uuid4().hex
                payload, nonce, ts_ms = encode_packet(bucket, nonce=nonce)
                send_udp(payload, f"{host}:{port}")
                print(f"→ 发送 bucket={bucket:2d} nonce={nonce[:8]} -> {host}:{port} "
                      f"payload={payload.decode().strip()}")
                sent += 1
                time.sleep(args.interval)
    print(f"完成：共发送 {sent} 个 UDP 探测包。请在对应出口采集器日志 / receipts_*.jsonl 中核对桶号。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
