"""ECMP 哈希桶改道本地演练台 —— FastAPI 入口。

工作流（全部可在 /docs Swagger UI 中操作）：
  1. PUT  /api/buckets/{id}/rate 或 POST /api/buckets/rates 录入各桶实测速率（整数 Mbps）；
  2. PUT  /api/constraints       填写三口容量与改道流量上限（整数 Mbps）；
  3. POST /api/plans             求解并返回满足容量 + 改道上限的试排表（无解则给诊断）；
  4. POST /api/plans/{id}/verify 按最新速率与在用表干跑复核；
  5. POST /api/plans/{id}/confirm 复核通过才整表原子生效，否则沿用在用表；
  6. POST /api/probe/round       发带桶号的本地 UDP 探测包，按采集器回执核对实际出口。
"""
from __future__ import annotations

import os
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from .model import (
    BUCKET_IDS,
    PORT_IDS,
    BatchReceiptIn,
    BatchRatesIn,
    ConstraintsIn,
    ProbeRoundIn,
    RateIn,
    ReceiptIn,
)
from .probe import encode_packet, load_targets, send_udp
from .store import Store, build_store

ROOT_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = Path(__file__).resolve().parent / "static"

INTERNAL_TOKEN = os.getenv("PROBE_INTERNAL_TOKEN", "").strip()
EGRESS_TARGETS = load_targets()

store: Store = build_store()

app = FastAPI(
    title="ECMP 哈希桶改道演练台",
    version="1.0.0",
    description=(
        "三口上联、12 个哈希桶的本地 ECMP 改道演练。\n\n"
        "- 每桶只走一口；试排表必须同时满足三口容量与改道流量上限（均为整数 Mbps）。\n"
        "- 确认时按**最新速率 + 当前在用表**重新复核，通过才整表生效；\n"
        "- 无解或复核失败一律沿用在用表。\n"
        "- UDP 探测报文携带桶号，由三个出口采集器（P1/P2/P3）实际收包并回执核对。\n\n"
        "可视化演练台：<a href='/ui'>/ui</a>；交互式文档：/docs。"
    ),
    openapi_tags=[
        {"name": "01-状态与参数", "description": "查看转发表、录入实测速率、填写容量与改道上限"},
        {"name": "02-试排与确认", "description": "求解试排表、最新数据复核、整表生效或拒绝"},
        {"name": "03-UDP探测核对", "description": "带桶号 UDP 探测与出口实际收包核对"},
        {"name": "04-审计与重置", "description": "操作审计与恢复种子基线"},
    ],
)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ---------------------------------------------------------------- 基础页面

@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/ui", include_in_schema=False)
def ui_redirect() -> RedirectResponse:
    return RedirectResponse(url="/")


@app.get("/healthz", tags=["04-审计与重置"])
def healthz() -> Dict[str, Any]:
    return {
        "status": "ok",
        "service": "ecmp-hash-bucket-reroute-drill",
        "table_version": store.state_view()["table_version"],
        "egress_targets": EGRESS_TARGETS,
        "internal_token_required": bool(INTERNAL_TOKEN),
        "time_ms": int(time.time() * 1000),
    }


# ---------------------------------------------------------------- 状态与参数

@app.get("/api/state", tags=["01-状态与参数"], summary="获取完整演练状态（在用表/速率/容量/负载）")
def get_state() -> Dict[str, Any]:
    return store.state_view()


@app.put(
    "/api/buckets/{bucket_id}/rate",
    tags=["01-状态与参数"],
    summary="更新单个哈希桶的实测速率（整数 Mbps）",
)
def update_bucket_rate(bucket_id: int, body: RateIn) -> Dict[str, Any]:
    if bucket_id not in BUCKET_IDS:
        raise HTTPException(status_code=404, detail=f"桶号必须在 1..12 之间: {bucket_id}")
    return store.update_rate(bucket_id, body.rate_mbps)


@app.post(
    "/api/buckets/rates",
    tags=["01-状态与参数"],
    summary="批量更新 12 个桶的实测速率（整数 Mbps）",
)
def update_bucket_rates(body: BatchRatesIn) -> Dict[str, Any]:
    rates = {int(k): int(v) for k, v in body.rates.items()}
    return store.update_rates(rates)


@app.put(
    "/api/ports/{port_id}/capacity",
    tags=["01-状态与参数"],
    summary="填写某个上联口的容量（整数 Mbps）",
)
def update_port_capacity(port_id: str, body: RateIn) -> Dict[str, Any]:
    if port_id not in PORT_IDS:
        raise HTTPException(status_code=404, detail=f"端口必须是 P1/P2/P3: {port_id}")
    return store.update_constraints(capacities={port_id: body.rate_mbps})


@app.put(
    "/api/constraints",
    tags=["01-状态与参数"],
    summary="填写三口容量和改道流量上限（整数 Mbps，可只传变化项）",
)
def update_constraints(body: ConstraintsIn) -> Dict[str, Any]:
    return store.update_constraints(
        capacities=body.capacities_mbps,
        reroute_cap_mbps=body.reroute_cap_mbps,
    )


# ---------------------------------------------------------------- 试排与确认

@app.post(
    "/api/plans",
    tags=["02-试排与确认"],
    summary="按当前最新数据求解试排表（满足容量与改道上限）",
)
def create_plan(body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    label = None
    if body and isinstance(body.get("label"), str):
        label = body["label"]
    return store.create_plan(label=label)


@app.get("/api/plans", tags=["02-试排与确认"], summary="列出最近的试排方案")
def list_plans() -> Dict[str, Any]:
    return {"plans": store.list_plans()}


@app.get("/api/plans/{plan_id}", tags=["02-试排与确认"], summary="查看某个试排方案详情")
def get_plan(plan_id: str) -> Dict[str, Any]:
    plan = store.get_plan(plan_id)
    if plan is None:
        raise HTTPException(status_code=404, detail=f"方案不存在: {plan_id}")
    return plan


@app.post(
    "/api/plans/{plan_id}/verify",
    tags=["02-试排与确认"],
    summary="按最新速率和在用表干跑复核（不生效）",
)
def verify_plan(plan_id: str) -> Dict[str, Any]:
    try:
        return store.verify_plan(plan_id)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"方案不存在: {plan_id}") from None


@app.post(
    "/api/plans/{plan_id}/confirm",
    tags=["02-试排与确认"],
    summary="确认方案：复核通过则整表生效，否则 409 并沿用在用表",
)
def confirm_plan(plan_id: str) -> Dict[str, Any]:
    try:
        result = store.confirm_plan(plan_id)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"方案不存在: {plan_id}") from None
    if not result["applied"]:
        # 409 + 结构化复核报告：调用方据此保持在用表
        raise HTTPException(status_code=409, detail=result)
    return result


# ---------------------------------------------------------------- UDP 探测

def _check_internal_token(x_probe_token: Optional[str] = Header(default=None)) -> None:
    if INTERNAL_TOKEN and x_probe_token != INTERNAL_TOKEN:
        raise HTTPException(status_code=401, detail="内部回调令牌不匹配（X-Probe-Token）")


def _select_buckets(bucket_ids: Optional[List[int]]) -> List[int]:
    if bucket_ids is None:
        return list(BUCKET_IDS)
    return list(bucket_ids)


@app.post(
    "/api/probe/send",
    tags=["03-UDP探测核对"],
    summary="按在用表向各出口采集器发送带桶号 UDP 探测包（不等回执）",
)
def probe_send(body: ProbeRoundIn) -> Dict[str, Any]:
    sent = []
    for bucket in _select_buckets(body.bucket_ids):
        port = store.current_port(bucket)
        nonce = uuid.uuid4().hex
        payload, nonce, ts_ms = encode_packet(bucket, nonce=nonce)
        target = EGRESS_TARGETS[port]
        host, port_no = send_udp(payload, target)
        store.record_probe_packet(
            nonce=nonce,
            bucket_id=bucket,
            expected_port=port,
            target=f"{host}:{port_no}",
            payload=payload.decode("utf-8", errors="replace").strip(),
        )
        sent.append(
            {
                "bucket_id": bucket,
                "nonce": nonce,
                "egress_port": port,
                "target": f"{host}:{port_no}",
                "payload": payload.decode("utf-8", errors="replace").strip(),
                "ts_ms": ts_ms,
            }
        )
    return {"sent_count": len(sent), "packets": sent, "protocol": "ECMP-PROBE-V1"}


@app.post(
    "/api/probe/round",
    tags=["03-UDP探测核对"],
    summary="发一轮探测并等待采集器回执，返回“期望出口 vs 实际收到出口”核对矩阵",
)
def probe_round(body: ProbeRoundIn) -> Dict[str, Any]:
    buckets = _select_buckets(body.bucket_ids)
    nonces: List[str] = []
    packets: List[Dict[str, Any]] = []
    for bucket in buckets:
        port = store.current_port(bucket)
        nonce = uuid.uuid4().hex
        payload, nonce, ts_ms = encode_packet(bucket, nonce=nonce)
        target = EGRESS_TARGETS[port]
        host, port_no = send_udp(payload, target)
        store.record_probe_packet(
            nonce=nonce,
            bucket_id=bucket,
            expected_port=port,
            target=f"{host}:{port_no}",
            payload=payload.decode("utf-8", errors="replace").strip(),
        )
        nonces.append(nonce)
        packets.append(
            {
                "bucket_id": bucket,
                "nonce": nonce,
                "expected_port": port,
                "target": f"{host}:{port_no}",
                "ts_ms": ts_ms,
            }
        )

    deadline = time.monotonic() + max(0.0, body.wait_seconds)
    while time.monotonic() < deadline:
        if store.receipts_ready(nonces):
            break
        time.sleep(0.05)

    rows = store.build_round_rows(nonces)
    matched = sum(1 for row in rows if row["matched"])
    observed_ports: Dict[str, List[int]] = {p: [] for p in PORT_IDS}
    for row in rows:
        if row["observed_port"] in observed_ports and row["observed_bucket_id"] is not None:
            observed_ports[row["observed_port"]].append(row["bucket_id"])
    return {
        "round_at": int(time.time() * 1000),
        "protocol": "ECMP-PROBE-V1",
        "targets": EGRESS_TARGETS,
        "wait_seconds": body.wait_seconds,
        "total": len(rows),
        "receipted": sum(1 for row in rows if row["received"]),
        "matched": matched,
        "all_matched": matched == len(rows),
        "rows": rows,
        "observed_buckets_by_port": {p: sorted(set(bs)) for p, bs in observed_ports.items()},
        "packets": packets,
    }


@app.post(
    "/api/internal/probe-receipt",
    tags=["03-UDP探测核对"],
    summary="出口采集器收到 UDP 包后的内部回执回调（单条接口，继续可用）",
    dependencies=[Depends(_check_internal_token)],
)
def probe_receipt(body: ReceiptIn) -> Dict[str, Any]:
    receipt = store.record_receipt(
        port_id=body.port_id,
        bucket_id=body.bucket_id,
        nonce=body.nonce,
        collector_ts_ms=body.collector_ts_ms,
        raw=body.raw,
    )
    return {"ok": True, "receipt": receipt}


@app.post(
    "/api/internal/probe-receipt/batch",
    tags=["03-UDP探测核对"],
    summary="出口采集器同口实收回执的合批回调（满批即发/攒批超时发；超时重发原批一次，按 nonce 幂等入账）",
    dependencies=[Depends(_check_internal_token)],
)
def probe_receipt_batch(body: BatchReceiptIn) -> Dict[str, Any]:
    return store.record_batch_receipts(
        port_id=body.port_id,
        batch_id=body.batch_id,
        attempt=body.attempt,
        batch_ts_ms=body.batch_ts_ms,
        records=[record.model_dump() for record in body.records],
    )


@app.get(
    "/api/probe/batches",
    tags=["03-UDP探测核对"],
    summary="查看合批回调流水、按 batch_id 聚合的 HTTP 调用次数与重发去重情况（核对“满批只发一次”）",
)
def probe_batches(limit: int = 100) -> Dict[str, Any]:
    return store.batch_view(limit)


@app.get(
    "/api/probe/observations",
    tags=["03-UDP探测核对"],
    summary="查看最近一轮探测核对结果与各出口累计收包统计",
)
def probe_observations() -> Dict[str, Any]:
    return store.observations()


# ---------------------------------------------------------------- 审计 / 重置

@app.get("/api/audit", tags=["04-审计与重置"], summary="查看最近审计事件（速率/约束/方案/生效/拒绝）")
def get_audit(limit: int = 100) -> Dict[str, Any]:
    limit = max(1, min(limit, 500))
    return {"events": store.audit_tail(limit)}


@app.post("/api/reset", tags=["04-审计与重置"], summary="恢复预置种子基线（清空方案与探测记录）")
def reset_state() -> Dict[str, Any]:
    return store.reset()
