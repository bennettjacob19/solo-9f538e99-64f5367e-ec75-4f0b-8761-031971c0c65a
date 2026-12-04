"""带桶号的本地 UDP 探测包协议与发送器。

报文为一行 UTF-8 明文，便于 tcpdump / 采集器日志直接核对：

    ECMP-PROBE-V1 bucket=<桶号> nonce=<uuid> ts=<毫秒时间戳>

发送目标按“当前在用表”查到的出口选择（P1/P2/P3 各对应一个 UDP 采集器）。
"""
from __future__ import annotations

import json
import os
import socket
import time
import uuid
from typing import Dict, Tuple

from .model import PORT_IDS, PROBE_MAGIC

#: 本机直跑（无 Docker）时三个采集器监听的主机端口：9101/9102/9103
DEFAULT_TARGETS: Dict[str, str] = {
    "P1": "127.0.0.1:9101",
    "P2": "127.0.0.1:9102",
    "P3": "127.0.0.1:9103",
}


def load_targets() -> Dict[str, str]:
    """从环境变量 EGRESS_TARGETS 读取 {P1: host:port, ...}（Docker Compose 注入）。"""
    raw = os.getenv("EGRESS_TARGETS", "").strip()
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                return {
                    port: str(parsed.get(port, DEFAULT_TARGETS[port]))
                    for port in PORT_IDS
                }
        except (json.JSONDecodeError, AttributeError):
            pass
    return dict(DEFAULT_TARGETS)


def encode_packet(
    bucket_id: int,
    nonce: str | None = None,
    ts_ms: int | None = None,
) -> Tuple[bytes, str, int]:
    """构造探测报文，返回 (payload, nonce, ts_ms)。"""
    nonce = nonce or uuid.uuid4().hex
    ts_ms = int(time.time() * 1000) if ts_ms is None else int(ts_ms)
    text = (
        f"{PROBE_MAGIC} bucket={int(bucket_id)} "
        f"nonce={nonce} ts={ts_ms}\n"
    )
    return text.encode("utf-8"), nonce, ts_ms


def parse_packet(data: bytes) -> dict | None:
    """采集器侧解析；无法识别返回 None。"""
    import re

    text = data.decode("utf-8", errors="replace").strip()
    match = re.search(
        r"ECMP-PROBE-V1\s+bucket=(\d+)\s+nonce=([0-9A-Za-z\-]+)\s+ts=(\d+)",
        text,
    )
    if not match:
        return None
    return {
        "magic": PROBE_MAGIC,
        "bucket_id": int(match.group(1)),
        "nonce": match.group(2),
        "ts_ms": int(match.group(3)),
        "raw": text,
    }


def send_udp(payload: bytes, target: str) -> Tuple[str, int]:
    """向 host:port 发送一个 UDP 数据报（无连接，发送即返回）。"""
    host, _, port_text = target.rpartition(":")
    if not host or not port_text.isdigit():
        raise ValueError(f"非法 UDP 目标地址: {target!r}，应为 host:port")
    port = int(port_text)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(2.0)
        sock.sendto(payload, (host, port))
    return host, port
