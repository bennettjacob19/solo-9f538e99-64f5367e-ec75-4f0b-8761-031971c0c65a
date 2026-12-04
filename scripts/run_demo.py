#!/usr/bin/env python3
"""ECMP 改道演练端到端试跑脚本（纯标准库 HTTP 客户端）。

覆盖：
  场景 A 正常改道：录入速率/容量/上限 → 求试排（桶5 P1→P3）→ 复核 → 确认整表生效
                  → UDP 探测轮核对期望/实际出口 → 采集器 JSONL 旁证；
  场景 B 速率变化：旧方案生成后桶 1 速率 100→150 → 旧方案复核失败、确认 409、
                  在用表不动、探测仍走旧表 → 按最新速率重求（改桶1）→ 确认 → 探测核对；
  场景 C 无解路径：改道上限 0 / 三口总容量不足 → 有诊断、无方案可确认、在用表不变。

用法：
  python3 scripts/run_demo.py                      # 默认 http://127.0.0.1:8000
  BASE_URL=http://ecmp-app:8000 python3 ...       # 对 Docker Compose 内/映射端口运行
实录同时写入 artifacts/demo-transcript.txt。
"""
from __future__ import annotations

import json
import os
import socket
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
TRANSCRIPT = ROOT / "artifacts" / "demo-transcript.txt"
BASE = os.getenv("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
PORT_IDS = ("P1", "P2", "P3")
BUCKETS = tuple(range(1, 13))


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


def request(
    method: str, path: str, body: Optional[Dict[str, Any]] = None
) -> Tuple[int, Any]:
    url = BASE + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}
    except urllib.error.URLError as exc:
        raise RuntimeError(f"无法连接 {url}: {exc.reason}") from None


def wait_health(log: Tee) -> Dict[str, Any]:
    for _ in range(60):
        try:
            status, data = request("GET", "/healthz")
            if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
                return data
        except RuntimeError:
            pass
        time.sleep(0.5)
    raise SystemExit(f"服务在 {BASE} 未就绪，请先启动 run_local.sh 或 docker compose up")


def print_state(state: Dict[str, Any], log: Tee) -> None:
    log(
        f"  表版本 v{state['table_version']} | 改道上限 {state['reroute_cap_mbps']} Mbps | "
        f"总速率 {state['total_rate_mbps']} / 总容量 {state['total_capacity_mbps']} Mbps | "
        f"更新于 {state['updated_at']}"
    )
    log("  端口 | 容量(Mbps) | 在用负载 | 余量   | 利用率 | 状态")
    for port in state["ports"]:
        util = f"{port['utilization_pct']}%" if port["utilization_pct"] is not None else "-"
        status = "超载" if port["overloaded"] else "正常"
        log(
            f"  {port['port_id']}   | {port['capacity_mbps']:>7}  | "
            f"{port['load_mbps']:>7} | {port['free_mbps']:>6} | {util:>6} | {status}"
        )
    log("  在用表(桶->口): " + "  ".join(f"{b}->{p}" for b, p in state["active_table"].items()))


def print_matrix(round_data: Dict[str, Any], log: Tee) -> None:
    log("  桶号 | 期望出口(按在用表) | 采集器实际收到      | 回执 | 核对")
    for row in round_data["rows"]:
        mark = "MATCH" if row["matched"] else "MISMATCH"
        observed = (
            f"{row['observed_port']} (bucket={row['observed_bucket_id']})"
            if row["observed_port"]
            else "无回执"
        )
        receipt = "有" if row["received"] else "无"
        log(
            f"  {row['bucket_id']:>3}  | {row['expected_port']:<18} | "
            f"{observed:<20} | {receipt} | {mark}"
        )


class CollectorLogWatcher:
    """增量读取 services/egress_collector.py 写出的 receipts_P*.jsonl（本机直跑旁证）。"""

    def __init__(self, log_dir: Path) -> None:
        self.dir = log_dir
        self.available = self.dir.exists()
        self.offsets: Dict[str, int] = {}
        if self.available:
            for port in PORT_IDS:
                path = self.dir / f"receipts_{port}.jsonl"
                self.offsets[port] = path.stat().st_size if path.exists() else 0

    def new_events(self) -> List[Dict[str, Any]]:
        events: List[Dict[str, Any]] = []
        if not self.available:
            return events
        for port in PORT_IDS:
            path = self.dir / f"receipts_{port}.jsonl"
            if not path.exists():
                continue
            with path.open("rb") as fh:
                fh.seek(self.offsets.get(port, 0))
                chunk = fh.read()
                self.offsets[port] = fh.tell()
            for line in chunk.decode("utf-8", errors="replace").splitlines():
                line = line.strip()
                if line:
                    try:
                        events.append(json.loads(line))
                    except json.JSONDecodeError:
                        pass
        return events


def fetch_batches(log: Tee) -> Optional[Dict[str, Any]]:
    """GET /api/probe/batches（合批回调流水与按 batch_id 聚合台账）。"""
    status, data = request("GET", "/api/probe/batches?limit=300")
    if status != 200 or not isinstance(data, dict):
        log(f"  [WARN] GET /api/probe/batches 失败 status={status}")
        return None
    return data


def udp_burst(target: str, count: int, bucket: int = 1, interval: float = 0.01) -> List[str]:
    """直接向某个出口采集器发 count 个带唯一 nonce 的 UDP 包（纯标准库，与采集器同协议）。"""
    host, _, port_text = target.rpartition(":")
    if not host or not port_text.isdigit():
        raise ValueError(f"非法 UDP 目标: {target!r}")
    nonces: List[str] = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        for i in range(count):
            nonce = uuid.uuid4().hex
            ts_ms = int(time.time() * 1000)
            payload = (
                f"ECMP-PROBE-V1 bucket={bucket} nonce={nonce} ts={ts_ms}\n"
            ).encode("utf-8")
            sock.sendto(payload, (host, int(port_text)))
            nonces.append(nonce)
            time.sleep(interval)
    return nonces


def main() -> int:
    tee = Tee(TRANSCRIPT)
    log = tee.log
    failures: List[str] = []

    def check(cond: bool, name: str, detail: str = "") -> None:
        if cond:
            log(f"  [PASS] {name}")
        else:
            log(f"  [FAIL] {name}  {detail}")
            failures.append(name)

    log("=" * 76)
    log("ECMP 哈希桶改道演练 —— 端到端试跑（FastAPI + 3×UDP 出口采集器）")
    log(f"BASE_URL={BASE}  时间={datetime.now().isoformat(timespec='seconds')}")
    log(f"实录文件={TRANSCRIPT}")
    log("=" * 76)

    health = wait_health(log)
    log(f"[健康检查] /healthz -> status={health['status']} targets={health['egress_targets']}")

    watcher = CollectorLogWatcher(ROOT / "logs" / "egress")
    log(f"[采集器旁证] JSONL 目录 {watcher.dir} available={watcher.available}")
    if not watcher.available:
        log("  （未发现本机 logs/egress，可能运行在 Docker 中；以 API 回执矩阵为准，"
            "可用 docker compose logs egress-p1/p2/p3 或卷内 receipts_*.jsonl 旁证）")

    # ------------------------------------------------------------ 场景 0
    log("\n" + "-" * 76)
    log("场景 0：POST /api/reset 恢复预置种子基线")
    log("-" * 76)
    _, state = request("POST", "/api/reset")
    print_state(state, log)
    check(
        state["overloaded_ports"] == ["P1"],
        "种子基线 P1 超载（桶1-5 各100 = 500 > 容量400）",
        str(state["overloaded_ports"]),
    )

    # ------------------------------------------------------------ 场景 A
    log("\n" + "-" * 76)
    log("场景 A：正常改道（录入参数 → 试排 → 复核 → 确认整表生效 → UDP 核对）")
    log("-" * 76)

    status, state = request(
        "POST", "/api/buckets/rates", {"rates": {str(b): 100 for b in BUCKETS}}
    )
    check(status == 200, "经 /api/buckets/rates 录入 12 桶实测速率（均 100 整数 Mbps）", f"HTTP {status}")

    status, state = request(
        "PUT",
        "/api/constraints",
        {
            "capacities_mbps": {"P1": 400, "P2": 600, "P3": 600},
            "reroute_cap_mbps": 300,
        },
    )
    check(status == 200, "经 /api/constraints 填写三口容量 400/600/600 与改道上限 300", f"HTTP {status}")
    print_state(state, log)

    status, plan = request("POST", "/api/plans", {"label": "scenario-A-normal"})
    check(status == 200 and plan.get("feasible") is True, "POST /api/plans 返回可行试排表",
          json.dumps(plan.get("diagnostics"), ensure_ascii=False))
    pid_a = plan["plan_id"]
    trial = plan["trial"]
    log(f"  方案号 {pid_a}（基于表版本 v{plan['base_table_version']}）")
    log(f"  改道流量合计 {trial['moved_traffic_mbps']} Mbps，改道桶数 {trial['moved_bucket_count']}")
    for move in trial["rerouted_buckets"]:
        log(
            f"    桶 {move['bucket_id']:>2}: {move['rate_mbps']:>3} Mbps  "
            f"{move['from_port']} -> {move['to_port']}"
        )
    log(
        "  各口预计负载: "
        + "  ".join(
            f"{p}={trial['port_loads_mbps'][p]}/{trial['port_capacities_mbps'][p]} Mbps "
            f"({trial['port_utilization_pct'][p]}%)"
            for p in PORT_IDS
        )
    )
    check(trial["moved_traffic_mbps"] == 100, "最优试排改道流量 = 100 Mbps（最小改道）",
          str(trial["moved_traffic_mbps"]))
    moved_ids = [m["bucket_id"] for m in trial["rerouted_buckets"]]
    check(moved_ids == [5], "确定性选优结果：仅桶 5 由 P1 改到 P3", str(moved_ids))
    check(
        trial["port_loads_mbps"] == {"P1": 400, "P2": 400, "P3": 400},
        "试排后三口预计负载均为 400，同时满足容量",
        str(trial["port_loads_mbps"]),
    )

    status, verification = request("POST", f"/api/plans/{pid_a}/verify")
    check(status == 200 and verification["ok"] is True,
          "确认前 /verify 按最新速率+在用表复核通过",
          json.dumps(verification.get("reasons"), ensure_ascii=False))

    status, confirmed = request("POST", f"/api/plans/{pid_a}/confirm")
    check(status == 200 and confirmed.get("applied") is True,
          "POST /confirm 通过并整表生效", f"HTTP {status}")
    check(confirmed.get("table_version") == 2, "在用表版本 1 → 2", str(confirmed.get("table_version")))
    _, state = request("GET", "/api/state")
    check(state["active_table"]["5"] == "P3", "生效后在用表：桶 5 → P3")
    p1 = state["ports"][0]
    check(p1["load_mbps"] == 400 and not p1["overloaded"], "P1 预计/实际在用负载降为 400，超载消除")

    watcher.new_events()  # 以当前文件末尾为增量起点
    status, round_a = request("POST", "/api/probe/round", {"wait_seconds": 4.0})
    check(
        status == 200 and round_a["all_matched"] is True,
        f"UDP 探测轮 A 全部匹配（回执 {round_a['receipted']}/{round_a['total']}，"
        f"匹配 {round_a['matched']}/{round_a['total']}）",
        json.dumps([r for r in round_a["rows"] if not r["matched"]], ensure_ascii=False),
    )
    print_matrix(round_a, log)
    log(f"  API 汇总各出口实际收到桶: {json.dumps(round_a['observed_buckets_by_port'], ensure_ascii=False)}")
    row5 = next(r for r in round_a["rows"] if r["bucket_id"] == 5)
    check(row5["observed_port"] == "P3", "探测核对：带桶号 5 的 UDP 包实际由 P3 出口采集器收到",
          str({k: row5[k] for k in ("expected_port", "observed_port", "received")}))

    time.sleep(0.3)
    file_events = watcher.new_events()
    file_pairs = {(e.get("bucket_id"), e.get("port_id")) for e in file_events if e.get("recognized")}
    if file_events:
        log(f"  采集器 JSONL 新增 {len(file_events)} 条收包记录；(桶,出口) 集合={sorted(file_pairs)}")
        check((5, "P3") in file_pairs, "文件旁证：logs/egress/receipts_P3.jsonl 含 bucket=5 收包")
        api_pairs = {(r["bucket_id"], r["observed_port"]) for r in round_a["rows"] if r["received"]}
        check(api_pairs <= file_pairs,
              "JSONL 旁证覆盖 API 矩阵中全部 (桶,实际出口)")
    else:
        log("  [INFO] 本机 logs/egress 无新增 JSONL（Docker Compose 卷模式：收包日志在 "
            "egress-pX 容器的 /var/log/ecmp-egress 卷内，可用 "
            "`docker compose exec egress-p1 cat /var/log/ecmp-egress/receipts_P1.jsonl` 核对）；"
            "本场景以 API 回执矩阵与 /api/probe/batches 批次台账为准。")

    # —— 合批上报核对：本轮 12 个 nonce 经 /api/internal/probe-receipt/batch 入账 ——
    time.sleep(0.9)  # 等待默认 0.5s 攒批窗口的零星批完成回调
    batches_a = fetch_batches(log)
    check(batches_a is not None, "GET /api/probe/batches 返回合批回调台账")
    if batches_a is not None:
        round_nonces_a = {r["nonce"] for r in round_a["rows"]}
        batch_nonces_a = {n for c in batches_a["batch_calls"] for n in c.get("nonces", [])}
        check(round_nonces_a <= batch_nonces_a,
              "场景 A 本轮 12 个 nonce 全部经合批回调入账（不再逐包单回调）",
              f"缺失={sorted(round_nonces_a - batch_nonces_a)[:5]}")
        summ_a = batches_a["summary"]
        check(summ_a["duplicate_records"] == 0 and summ_a["retried_http_calls"] == 0,
              "正常链路无重发、服务端无重复入账", json.dumps(summ_a, ensure_ascii=False))
        multi_call = [b["batch_id"] for b in batches_a["batches"] if b["http_calls"] != 1]
        check(not multi_call,
              "每个批次在正常网络下只产生 1 次 HTTP 回调（满批只发一次，无逐包回调）",
              f"多次调用的批次={multi_call}")
        log(f"  合批台账汇总: {json.dumps(summ_a, ensure_ascii=False)}")
        for b in batches_a["batches"][:12]:
            log(f"    batch {b['batch_id'][:16]}… port={b['port_id']} 条数={b['record_count']} "
                f"HTTP调用={b['http_calls']} attempts={b['attempts']} 唯一nonce={b['unique_nonces']}")

    # ------------------------------------------------------------ 场景 B
    log("\n" + "-" * 76)
    log("场景 B：速率变化后的确认（旧方案应被拒绝，重求新方案后正常改道）")
    log("-" * 76)

    request("POST", "/api/reset")
    request(
        "PUT",
        "/api/constraints",
        {"capacities_mbps": {"P1": 400, "P2": 600, "P3": 600}, "reroute_cap_mbps": 300},
    )
    _, plan_b1 = request("POST", "/api/plans", {"label": "scenario-B-stale"})
    pid_b1 = plan_b1["plan_id"]
    check(
        plan_b1["feasible"] and [m["bucket_id"] for m in plan_b1["trial"]["rerouted_buckets"]] == [5],
        "重置后重新生成基线方案（仍为桶 5 改道 P1→P3）",
    )

    status, state = request("PUT", "/api/buckets/1/rate", {"rate_mbps": 150})
    check(status == 200 and state["buckets"][0]["rate_mbps"] == 150,
          "模拟新实测：桶 1 速率 100 → 150 Mbps（发生在方案生成之后、确认之前）")

    status, verify_b1 = request("POST", f"/api/plans/{pid_b1}/verify")
    log(f"  旧方案 {pid_b1} 最新复核 ok={verify_b1['ok']}，原因：")
    for reason in verify_b1.get("reasons", []):
        log(f"    - {reason}")
    check(verify_b1["ok"] is False, "按最新速率复核旧方案不通过",
          json.dumps(verify_b1.get("reasons"), ensure_ascii=False))
    check(
        any("P1" in reason and "450" in reason for reason in verify_b1.get("reasons", [])),
        "复核原因明确指出 P1 最新负载 450 > 容量 400",
    )

    status, confirm_b1 = request("POST", f"/api/plans/{pid_b1}/confirm")
    detail = confirm_b1.get("detail", confirm_b1)
    check(status == 409 and detail.get("applied") is False,
          "确认旧方案返回 HTTP 409 且 applied=false（复核失败）", f"HTTP {status}")
    _, state = request("GET", "/api/state")
    check(
        state["table_version"] == 1 and state["active_table"]["5"] == "P1",
        "拒绝后在用表原样保留：版本仍 v1，桶 5 仍在 P1",
        f"v{state['table_version']}, 桶5={state['active_table']['5']}",
    )

    watcher.new_events()
    _, round_b = request("POST", "/api/probe/round", {"wait_seconds": 4.0})
    check(round_b["all_matched"] is True,
          "拒绝路径下 UDP 探测仍与在用表一致",
          json.dumps([r for r in round_b["rows"] if not r["matched"]], ensure_ascii=False))
    row5b = next(r for r in round_b["rows"] if r["bucket_id"] == 5)
    check(row5b["expected_port"] == "P1" and row5b["observed_port"] == "P1",
          "探测实证：旧方案被拒后桶 5 的包实际仍由 P1 收到")

    _, plan_b2 = request("POST", "/api/plans", {"label": "scenario-B-replan"})
    check(plan_b2["feasible"] is True, "按 150 Mbps 最新速率重新求解得到可行新方案",
          json.dumps(plan_b2.get("diagnostics"), ensure_ascii=False))
    trial_b2 = plan_b2["trial"]
    log(
        f"  新方案 {plan_b2['plan_id']}：改道 {trial_b2['moved_traffic_mbps']} Mbps；"
        + "；".join(
            f"桶 {m['bucket_id']} {m['from_port']}→{m['to_port']}({m['rate_mbps']}M)"
            for m in trial_b2["rerouted_buckets"]
        )
    )
    check(
        [m["bucket_id"] for m in trial_b2["rerouted_buckets"]] == [1],
        "最新速率下最优解改为改道热点桶 1（150 Mbps，P1→P3）",
        str([m["bucket_id"] for m in trial_b2["rerouted_buckets"]]),
    )
    check(trial_b2["moved_traffic_mbps"] == 150 <= 300, "新方案改道流量 150 Mbps 仍在上限内")
    check(
        trial_b2["port_loads_mbps"] == {"P1": 400, "P2": 400, "P3": 450},
        "新方案负载 P1=400 / P2=400 / P3=450，均不超容量",
        str(trial_b2["port_loads_mbps"]),
    )

    status, confirm_b2 = request("POST", f"/api/plans/{plan_b2['plan_id']}/confirm")
    check(status == 200 and confirm_b2.get("applied") is True, "新方案复核通过并整表生效")

    watcher.new_events()
    _, round_b2 = request("POST", "/api/probe/round", {"wait_seconds": 4.0})
    check(round_b2["all_matched"] is True, "新表生效后 UDP 探测矩阵全部匹配新出口")
    print_matrix(round_b2, log)
    row1 = next(r for r in round_b2["rows"] if r["bucket_id"] == 1)
    check(row1["observed_port"] == "P3", "探测实证：桶 1 改道后实际由 P3 收到",
          str({k: row1[k] for k in ("expected_port", "observed_port", "received")}))
    time.sleep(0.3)
    events_b2 = watcher.new_events()
    pairs_b2 = {(e.get("bucket_id"), e.get("port_id")) for e in events_b2 if e.get("recognized")}
    if events_b2:
        check((1, "P3") in pairs_b2, "JSONL 旁证：receipts_P3.jsonl 增量中含 bucket=1 收包")
    else:
        log("  [INFO] Docker 卷模式下本机无 JSONL 增量，跳过 bucket=1 文件旁证（API 矩阵已实证 P3）")

    # ------------------------------------------------------------ 场景 C
    log("\n" + "-" * 76)
    log("场景 C：无解路径（改道上限为 0；三口总容量不足）")
    log("-" * 76)

    request("POST", "/api/reset")
    request("PUT", "/api/constraints", {"reroute_cap_mbps": 0})
    _, plan_c1 = request("POST", "/api/plans")
    check(plan_c1["feasible"] is False, "改道上限=0 时无可行试排（P1 必须移出至少 100 Mbps）")
    for diag in plan_c1["diagnostics"]:
        log(f"    诊断: {diag}")
    check(
        any("最小改道流量为 100 Mbps" in diag for diag in plan_c1["diagnostics"]),
        "诊断量化给出最小改道 100 Mbps > 0 上限",
    )
    _, state = request("GET", "/api/state")
    check(state["table_version"] == 1 and state["active_table"]["5"] == "P1",
          "无解时不产生生效表，在用表保持种子")

    request(
        "PUT",
        "/api/constraints",
        {"capacities_mbps": {"P1": 100, "P2": 100, "P3": 100}, "reroute_cap_mbps": 300},
    )
    _, plan_c2 = request("POST", "/api/plans")
    check(plan_c2["feasible"] is False, "三口容量各 100（合计 300 < 1200）时无可行表")
    for diag in plan_c2["diagnostics"]:
        log(f"    诊断: {diag}")
    check(any("总容量不足" in diag for diag in plan_c2["diagnostics"]),
          "诊断指出 1200 Mbps 总速率 > 300 Mbps 总容量")

    # ------------------------------------------------------------ 收尾
    log("\n" + "-" * 76)
    log("收尾：恢复种子基线并输出审计尾部")
    log("-" * 76)
    _, state = request("POST", "/api/reset")
    print_state(state, log)

    # ------------------------------------------------------------ 场景 D
    log("\n" + "-" * 76)
    log("场景 D：合批上报突发核对（直打 P1 的突发流 -> 满批只产生一次 HTTP 回调）")
    log("-" * 76)
    # 期望单批上限需与被测采集器配置一致（run_local.sh / compose 默认 BATCH_MAX_SIZE=8）
    batch_size = int(os.getenv("BATCH_MAX_SIZE", "8"))
    p1_target = os.getenv("P1_UDP_TARGET", "127.0.0.1:9101")
    burst_count = 2 * batch_size + 2  # 期望切成 size / size / 2 三批
    log(f"  突发目标 {p1_target}（P1 采集器），发包数 {burst_count}，按单批上限 {batch_size} "
        f"预期 {batch_size}+{batch_size}+2 共 3 批、3 次 HTTP 回调")
    watcher.new_events()  # 推进 JSONL 增量偏移
    try:
        burst_nonces = udp_burst(p1_target, burst_count, bucket=1, interval=0.01)
    except (OSError, ValueError) as exc:
        burst_nonces = []
        log(f"  [WARN] 无法向 {p1_target} 发送突发 UDP：{exc}（若在 Docker 网络内运行本脚本，"
            f"请用 P1_UDP_TARGET=egress-p1:9100 指定）")

    if burst_nonces:
        bd_d = None
        for _ in range(50):  # 最多等 10s（含 0.5s 攒批窗口与调度余量）
            bd_d = fetch_batches(log)
            if bd_d is not None and bd_d["summary"]["records"] >= burst_count:
                break
            time.sleep(0.2)
        check(bd_d is not None and bd_d["summary"]["records"] >= burst_count,
              f"突发 {burst_count} 包后合批台账记录数达到 {burst_count}",
              json.dumps((bd_d or {}).get("summary"), ensure_ascii=False))
        if bd_d is not None:
            calls_d = bd_d["batch_calls"]
            sizes_d = sorted(c["record_count"] for c in calls_d)
            check(len(calls_d) == 3 and sizes_d == [2, batch_size, batch_size],
                  f"突发按上限合为 3 批、条数 [{2},{batch_size},{batch_size}]，"
                  f"HTTP 回调仅 {len(calls_d)} 次（旧逐包模式为 {burst_count} 次）",
                  f"calls={len(calls_d)} sizes={sizes_d}")
            check(all(c["attempt"] == 1 for c in calls_d), "突发三批均一次成功，无超时重发")
            bid_counts: Dict[str, int] = {}
            for c in calls_d:
                bid_counts[c["batch_id"]] = bid_counts.get(c["batch_id"], 0) + 1
            check(all(v == 1 for v in bid_counts.values()) and len(bid_counts) == 3,
                  "每个满批/零星批的 batch_id 在正常链路下只回调一次（核对“满批只发一次 HTTP 回调”）",
                  str(bid_counts))
            seen_d = {n for c in calls_d for n in c.get("nonces", [])}
            check(set(burst_nonces) <= seen_d, "突发全部 nonce 被批次流水覆盖")
            log(f"  突发批次流水: {json.dumps(bd_d['summary'], ensure_ascii=False)}")
            for c in calls_d:
                log(f"    call seq={c['seq']} batch={c['batch_id'][:16]}… attempt={c['attempt']} "
                    f"n={c['record_count']} new={c['new_count']} dup={c['duplicate_count']} "
                    f"at={c['received_at'][11:19]}")
        _, obs_d = request("GET", "/api/probe/observations")
        p1_packets = obs_d.get("per_port_received", {}).get("P1", {}).get("packets", 0)
        check(p1_packets >= burst_count,
              f"/api/probe/observations 的 P1 累计实收 ≥ {burst_count}（实际 {p1_packets}，按 nonce 去重）")
        time.sleep(0.4)
        file_d = watcher.new_events()
        file_nonces = {e.get("nonce") for e in file_d if e.get("recognized")}
        if set(burst_nonces) & file_nonces:
            check(set(burst_nonces) <= file_nonces,
                  f"本机 JSONL 旁证：receipts_P1.jsonl 增量含全部 {burst_count} 个突发 nonce")
        else:
            log("  [INFO] 本机 logs/egress JSONL 未出现本次突发 nonce（Docker 卷模式属预期）；"
                "收包证据可用 docker compose exec egress-p1 "
                "cat /var/log/ecmp-egress/receipts_P1.jsonl 核对")

    _, audit = request("GET", "/api/audit?limit=20")
    log("最近审计事件（最新在前）:")
    for event in audit["events"][:12]:
        log(f"  #{event['seq']:>3} {event['ts']}  {event['type']}")

    log("\n" + "=" * 76)
    if failures:
        log(f"端到端试跑结果：{len(failures)} 项断言失败：{failures}")
        tee.close()
        return 1
    log("端到端试跑结果：全部断言通过 ✔ （正常改道 + 速率变化后复核 + 无解保留在用表 + "
        "UDP 出口核对 + 合批上报/突发满批单次回调）")
    log(f"完整实录: {TRANSCRIPT}")
    log("=" * 76)
    tee.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
