"""演练台内存状态 + 可选 JSON 持久化 + 审计日志。

单进程 FastAPI 使用线程锁保证“复核 + 整表生效”的原子性。
状态文件由 ECMP_STATE_FILE 指定（Docker 中挂到 /data/state.json）；
文件不可写时退化为纯内存模式，不影响演练。
"""
from __future__ import annotations

import json
import os
import threading
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from .model import BUCKET_IDS, PORT_IDS, PORT_NAMES
from . import solver


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def seed_state() -> Dict[str, Any]:
    """预置基线：

    - 12 个桶各 100 Mbps（合计 1200）；
    - 在用表：P1 承载桶 1..5 = 500 Mbps，而 P1 容量 400 → 初始即超载 100；
      P2 承载桶 6..9 = 400（容量 600）；P3 承载桶 10..12 = 300（容量 600）；
    - 改道流量上限 300 Mbps。
    存在明确可行解：把桶 5（100 Mbps）从 P1 改到 P3 后三口均为 400 Mbps。
    """
    active: Dict[int, str] = {}
    for bucket in BUCKET_IDS:
        if bucket <= 5:
            active[bucket] = "P1"
        elif bucket <= 9:
            active[bucket] = "P2"
        else:
            active[bucket] = "P3"
    return {
        "version": 1,
        "rates": {b: 100 for b in BUCKET_IDS},
        "capacities": {"P1": 400, "P2": 600, "P3": 600},
        "reroute_cap_mbps": 300,
        "active": active,
        "updated_at": now_iso(),
    }


class Store:
    def __init__(self, state_file: Optional[str] = None) -> None:
        self.lock = threading.RLock()
        self.state_file = Path(state_file) if state_file else None
        if self.state_file is not None:
            self.data_dir = self.state_file.parent
        else:
            self.data_dir = Path(__file__).resolve().parent.parent / "data"
        self.audit_file = self.data_dir / "audit.jsonl"

        self.state: Dict[str, Any] = self._load_state()
        self.plans: Dict[str, Dict[str, Any]] = {}
        self.probes: Dict[str, Dict[str, Any]] = {}
        self.receipts: Dict[str, Dict[str, Any]] = {}
        self.last_round: List[Dict[str, Any]] = []
        self.audit_events: List[Dict[str, Any]] = []
        self._audit_seq = 0

        # 合批回调流水与按 batch_id 聚合的重发/去重台账（内存态，与 receipts 同级）
        self.batch_calls: List[Dict[str, Any]] = []
        self.batch_index: Dict[str, Dict[str, Any]] = {}
        self._batch_seq = 0
        self.batch_totals: Dict[str, int] = {
            "http_calls": 0,
            "records": 0,
            "new_receipts": 0,
            "duplicate_records": 0,
            "retried_http_calls": 0,
        }

        self._ensure_data_dir()
        self._persist_locked()
        self._audit_locked("system_start", {"state_file": str(self.state_file) if self.state_file else None})

    # ---------- 持久化 ----------

    def _ensure_data_dir(self) -> None:
        try:
            self.data_dir.mkdir(parents=True, exist_ok=True)
        except OSError:
            pass

    def _load_state(self) -> Dict[str, Any]:
        if self.state_file is None or not self.state_file.exists():
            return seed_state()
        try:
            raw = json.loads(self.state_file.read_text(encoding="utf-8"))
            state = seed_state()
            state["version"] = int(raw.get("version", 1))
            state["updated_at"] = raw.get("updated_at", state["updated_at"])
            rates = {int(k): int(v) for k, v in raw.get("rates", {}).items()}
            for b in BUCKET_IDS:
                if b in rates:
                    state["rates"][b] = rates[b]
            caps = raw.get("capacities", {})
            for p in PORT_IDS:
                if p in caps:
                    state["capacities"][p] = int(caps[p])
            state["reroute_cap_mbps"] = int(
                raw.get("reroute_cap_mbps", state["reroute_cap_mbps"])
            )
            active_raw = raw.get("active", {})
            active = {int(k): str(v) for k, v in active_raw.items()}
            for b in BUCKET_IDS:
                if active.get(b) in PORT_IDS:
                    state["active"][b] = active[b]
            return state
        except (OSError, json.JSONDecodeError, ValueError, TypeError):
            return seed_state()

    def _persist_locked(self) -> None:
        if self.state_file is None:
            return
        try:
            self._ensure_data_dir()
            tmp = self.state_file.with_name(self.state_file.name + ".tmp")
            payload = {
                "version": self.state["version"],
                "updated_at": self.state["updated_at"],
                "rates": {str(b): self.state["rates"][b] for b in BUCKET_IDS},
                "capacities": dict(self.state["capacities"]),
                "reroute_cap_mbps": self.state["reroute_cap_mbps"],
                "active": {str(b): self.state["active"][b] for b in BUCKET_IDS},
            }
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self.state_file)
        except OSError:
            # 只读文件系统等情况下退化为纯内存
            pass

    # ---------- 审计 ----------

    def _audit_locked(self, event_type: str, detail: Optional[Dict[str, Any]] = None) -> None:
        self._audit_seq += 1
        event = {
            "seq": self._audit_seq,
            "ts": now_iso(),
            "type": event_type,
            "detail": detail or {},
        }
        self.audit_events.append(event)
        if len(self.audit_events) > 500:
            self.audit_events = self.audit_events[-500:]
        try:
            self._ensure_data_dir()
            with self.audit_file.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(event, ensure_ascii=False) + "\n")
        except OSError:
            pass

    def audit_tail(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self.lock:
            return list(reversed(self.audit_events[-limit:]))

    # ---------- 状态视图 ----------

    def state_view(self) -> Dict[str, Any]:
        with self.lock:
            rates = dict(self.state["rates"])
            caps = dict(self.state["capacities"])
            active = dict(self.state["active"])
            loads = {p: 0 for p in PORT_IDS}
            for bucket in BUCKET_IDS:
                loads[active[bucket]] += rates[bucket]

            ports = []
            for port in PORT_IDS:
                capacity = int(caps[port])
                load = int(loads[port])
                ports.append(
                    {
                        "port_id": port,
                        "name": PORT_NAMES[port],
                        "capacity_mbps": capacity,
                        "load_mbps": load,
                        "free_mbps": capacity - load,
                        "utilization_pct": round(100.0 * load / capacity, 1)
                        if capacity > 0
                        else None,
                        "overloaded": load > capacity,
                    }
                )

            buckets = [
                {
                    "bucket_id": b,
                    "rate_mbps": int(rates[b]),
                    "active_port": active[b],
                }
                for b in BUCKET_IDS
            ]
            return {
                "service": "ecmp-hash-bucket-reroute-drill",
                "table_version": int(self.state["version"]),
                "updated_at": self.state["updated_at"],
                "reroute_cap_mbps": int(self.state["reroute_cap_mbps"]),
                "ports": ports,
                "buckets": buckets,
                "active_table": {str(b): active[b] for b in BUCKET_IDS},
                "total_rate_mbps": int(sum(rates.values())),
                "total_capacity_mbps": int(sum(caps.values())),
                "overloaded_ports": [p for p in PORT_IDS if loads[p] > caps[p]],
            }

    def current_port(self, bucket_id: int) -> str:
        with self.lock:
            return str(self.state["active"][bucket_id])

    # ---------- 变更 ----------

    def update_rate(self, bucket_id: int, rate_mbps: int) -> Dict[str, Any]:
        with self.lock:
            old = int(self.state["rates"][bucket_id])
            self.state["rates"][bucket_id] = int(rate_mbps)
            self.state["updated_at"] = now_iso()
            self._persist_locked()
            self._audit_locked(
                "rate_updated",
                {"bucket_id": bucket_id, "old_mbps": old, "new_mbps": int(rate_mbps)},
            )
            return self.state_view()

    def update_rates(self, rates: Dict[int, int]) -> Dict[str, Any]:
        with self.lock:
            changes = []
            for bucket, rate in rates.items():
                old = int(self.state["rates"][bucket])
                self.state["rates"][bucket] = int(rate)
                changes.append({"bucket_id": bucket, "old_mbps": old, "new_mbps": int(rate)})
            self.state["updated_at"] = now_iso()
            self._persist_locked()
            self._audit_locked("rates_batch_updated", {"changes": changes})
            return self.state_view()

    def update_constraints(
        self,
        capacities: Optional[Dict[str, int]] = None,
        reroute_cap_mbps: Optional[int] = None,
    ) -> Dict[str, Any]:
        with self.lock:
            detail: Dict[str, Any] = {}
            if capacities:
                old_caps = dict(self.state["capacities"])
                for port, cap in capacities.items():
                    self.state["capacities"][port] = int(cap)
                detail["capacities"] = {
                    port: {"old_mbps": int(old_caps[port]), "new_mbps": int(capacities[port])}
                    for port in capacities
                }
            if reroute_cap_mbps is not None:
                old_cap = int(self.state["reroute_cap_mbps"])
                self.state["reroute_cap_mbps"] = int(reroute_cap_mbps)
                detail["reroute_cap"] = {
                    "old_mbps": old_cap,
                    "new_mbps": int(reroute_cap_mbps),
                }
            self.state["updated_at"] = now_iso()
            self._persist_locked()
            self._audit_locked("constraints_updated", detail)
            return self.state_view()

    def reset(self) -> Dict[str, Any]:
        with self.lock:
            self.state = seed_state()
            self.plans.clear()
            self.probes.clear()
            self.receipts.clear()
            self.last_round = []
            self.batch_calls.clear()
            self.batch_index.clear()
            self._batch_seq = 0
            for key in self.batch_totals:
                self.batch_totals[key] = 0
            self._persist_locked()
            self._audit_locked("reset_to_seed", {"reason": "operator/demo reset"})
            return self.state_view()

    # ---------- 试排方案 ----------

    @staticmethod
    def _trial_view(outcome: solver.SolveOutcome) -> Dict[str, Any]:
        assert outcome.assignment is not None
        caps = {p: 0 for p in PORT_IDS}  # 由调用方补充最新容量更稳妥，这里用 loads 即可
        return {
            "assignments": {str(b): outcome.assignment[b] for b in BUCKET_IDS},
            "port_loads_mbps": {p: int(outcome.loads[p]) for p in PORT_IDS},
            "moved_traffic_mbps": int(outcome.moved_traffic_mbps),
            "moved_bucket_count": int(outcome.moved_bucket_count),
            "rerouted_buckets": [
                {
                    "bucket_id": m.bucket_id,
                    "rate_mbps": m.rate_mbps,
                    "from_port": m.from_port,
                    "to_port": m.to_port,
                }
                for m in outcome.moves
            ],
            "search_nodes_visited": int(outcome.nodes_visited),
        }

    def create_plan(self, label: Optional[str] = None) -> Dict[str, Any]:
        with self.lock:
            state = self.state
            outcome = solver.solve_assignment(
                rates=state["rates"],
                capacities=state["capacities"],
                active=state["active"],
                reroute_cap_mbps=int(state["reroute_cap_mbps"]),
            )
            plan_id = "pl_" + uuid.uuid4().hex[:12]
            plan: Dict[str, Any] = {
                "plan_id": plan_id,
                "label": label,
                "created_at": now_iso(),
                "base_table_version": int(state["version"]),
                "feasible": outcome.feasible,
                "diagnostics": outcome.diagnostics,
                "snapshot": {
                    "rates_mbps": {str(b): int(state["rates"][b]) for b in BUCKET_IDS},
                    "capacities_mbps": {p: int(state["capacities"][p]) for p in PORT_IDS},
                    "reroute_cap_mbps": int(state["reroute_cap_mbps"]),
                    "active_table": {str(b): state["active"][b] for b in BUCKET_IDS},
                },
                "trial": None,
                "verification": None,
            }
            if outcome.feasible:
                trial = self._trial_view(outcome)
                trial["port_capacities_mbps"] = {
                    p: int(state["capacities"][p]) for p in PORT_IDS
                }
                trial["port_utilization_pct"] = {
                    p: (
                        round(100.0 * trial["port_loads_mbps"][p] / state["capacities"][p], 1)
                        if state["capacities"][p] > 0
                        else None
                    )
                    for p in PORT_IDS
                }
                plan["trial"] = trial
            self.plans[plan_id] = plan
            self._audit_locked(
                "plan_created",
                {
                    "plan_id": plan_id,
                    "feasible": outcome.feasible,
                    "moved_traffic_mbps": outcome.moved_traffic_mbps,
                    "moved_buckets": [m.bucket_id for m in outcome.moves],
                    "diagnostics": outcome.diagnostics,
                },
            )
            return json.loads(json.dumps(plan, ensure_ascii=False))

    def get_plan(self, plan_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            plan = self.plans.get(plan_id)
            return json.loads(json.dumps(plan, ensure_ascii=False)) if plan else None

    def list_plans(self, limit: int = 20) -> List[Dict[str, Any]]:
        with self.lock:
            items = list(self.plans.values())[-limit:]
            return [
                {
                    "plan_id": p["plan_id"],
                    "created_at": p["created_at"],
                    "feasible": p["feasible"],
                    "base_table_version": p["base_table_version"],
                    "moved_traffic_mbps": (p["trial"] or {}).get("moved_traffic_mbps"),
                    "moved_buckets": [
                        b["bucket_id"] for b in (p["trial"] or {}).get("rerouted_buckets", [])
                    ],
                    "verified": p["verification"] is not None,
                    "applied": bool(p.get("applied_at")),
                }
                for p in reversed(items)
            ]

    def _verify_locked(self, plan: Dict[str, Any]) -> Dict[str, Any]:
        if not plan["feasible"] or not plan.get("trial"):
            return {
                "ok": False,
                "reasons": ["该试排方案在生成时即无解，不能确认生效，请重新生成试排表。"],
                "load_checks": [],
                "moves": [],
            }
        assignment = {int(b): p for b, p in plan["trial"]["assignments"].items()}
        state = self.state
        report = solver.verify_assignment(
            assignment=assignment,
            rates=state["rates"],
            capacities=state["capacities"],
            active=state["active"],
            reroute_cap_mbps=int(state["reroute_cap_mbps"]),
        )
        report["plan_id"] = plan["plan_id"]
        report["checked_at"] = now_iso()
        report["current_table_version"] = int(state["version"])
        report["base_table_version"] = int(plan["base_table_version"])
        report["version_matches_base"] = int(state["version"]) == int(plan["base_table_version"])
        return report

    def verify_plan(self, plan_id: str) -> Dict[str, Any]:
        with self.lock:
            plan = self.plans.get(plan_id)
            if plan is None:
                raise KeyError(plan_id)
            report = self._verify_locked(plan)
            plan["verification"] = report
            self._audit_locked(
                "plan_verified",
                {"plan_id": plan_id, "ok": report["ok"], "reasons": report.get("reasons", [])},
            )
            return json.loads(json.dumps(report, ensure_ascii=False))

    def confirm_plan(self, plan_id: str) -> Dict[str, Any]:
        """复核通过才整表原子生效；否则在用表原样保留。"""
        with self.lock:
            plan = self.plans.get(plan_id)
            if plan is None:
                raise KeyError(plan_id)
            report = self._verify_locked(plan)
            plan["verification"] = report

            if not report["ok"]:
                self._audit_locked(
                    "confirm_rejected",
                    {"plan_id": plan_id, "reasons": report.get("reasons", [])},
                )
                return {
                    "applied": False,
                    "plan_id": plan_id,
                    "message": "最新速率/在用表复核未通过，沿用在用表。",
                    "verification": report,
                    "state": self.state_view(),
                }

            assignment = {int(b): p for b, p in plan["trial"]["assignments"].items()}
            old_version = int(self.state["version"])
            self.state["active"] = assignment  # 整表替换
            self.state["version"] = old_version + 1
            self.state["updated_at"] = now_iso()
            plan["applied_at"] = now_iso()
            plan["applied_version"] = self.state["version"]
            self._persist_locked()
            self._audit_locked(
                "table_applied",
                {
                    "plan_id": plan_id,
                    "from_version": old_version,
                    "to_version": self.state["version"],
                    "moved_traffic_mbps": report["moved_traffic_mbps"],
                    "moved_buckets": [m["bucket_id"] for m in report["moves"]],
                    "table": {str(b): assignment[b] for b in BUCKET_IDS},
                },
            )
            return {
                "applied": True,
                "plan_id": plan_id,
                "message": "复核通过，试排表已整表生效。",
                "table_version": self.state["version"],
                "verification": report,
                "state": self.state_view(),
            }

    # ---------- UDP 探测 ----------

    def record_probe_packet(
        self, *, nonce: str, bucket_id: int, expected_port: str, target: str, payload: str
    ) -> None:
        with self.lock:
            self.probes[nonce] = {
                "nonce": nonce,
                "bucket_id": bucket_id,
                "expected_port": expected_port,
                "target": target,
                "payload": payload,
                "sent_at": now_iso(),
                "receipt": None,
            }

    def record_receipt(
        self, *, port_id: str, bucket_id: int, nonce: str, collector_ts_ms: Optional[int], raw: Optional[str]
    ) -> Dict[str, Any]:
        with self.lock:
            receipt = {
                "port_id": port_id,
                "bucket_id": bucket_id,
                "nonce": nonce,
                "collector_ts_ms": collector_ts_ms,
                "received_at": now_iso(),
                "raw": raw,
            }
            self.receipts[nonce] = receipt
            if nonce in self.probes:
                self.probes[nonce]["receipt"] = receipt
            return receipt

    def record_batch_receipts(
        self,
        *,
        port_id: str,
        batch_id: str,
        attempt: int,
        batch_ts_ms: Optional[int],
        records: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """合批回调入账。

        幂等语义：同一 batch_id 的原批超时重发时 records（含 nonce）完全相同；
        已存在的 nonce 计为 duplicate 且 receipts 中仍只有一条，
        因此“同批只入账一次”，探测轮矩阵不会因重发而重复计数。
        每次 HTTP 调用（含重发）都在 batch_calls 留一条流水，供核对回调次数。
        """
        with self.lock:
            self._batch_seq += 1
            received_at = now_iso()
            call_nonces: List[str] = []
            new_count = 0
            duplicate_count = 0
            for rec in records:
                nonce = str(rec["nonce"])
                call_nonces.append(nonce)
                if nonce in self.receipts:
                    duplicate_count += 1
                else:
                    new_count += 1
                receipt = {
                    "port_id": rec.get("port_id") or port_id,
                    "bucket_id": int(rec["bucket_id"]),
                    "nonce": nonce,
                    "collector_ts_ms": rec.get("collector_ts_ms"),
                    "received_at": received_at,
                    "raw": rec.get("raw"),
                    "via_batch_id": batch_id,
                }
                self.receipts[nonce] = receipt
                if nonce in self.probes:
                    self.probes[nonce]["receipt"] = receipt

            call = {
                "seq": self._batch_seq,
                "received_at": received_at,
                "port_id": port_id,
                "batch_id": batch_id,
                "attempt": int(attempt),
                "batch_ts_ms": batch_ts_ms,
                "record_count": len(records),
                "new_count": new_count,
                "duplicate_count": duplicate_count,
                "nonces": call_nonces,
            }
            self.batch_calls.append(call)
            if len(self.batch_calls) > 300:
                self.batch_calls = self.batch_calls[-300:]

            agg = self.batch_index.get(batch_id)
            if agg is None:
                agg = {
                    "batch_id": batch_id,
                    "port_id": port_id,
                    "first_seen_at": received_at,
                    "last_seen_at": received_at,
                    "http_calls": 0,
                    "attempts": [],
                    "record_count": len(records),
                    "unique_nonces": len(set(call_nonces)),
                    "duplicate_records": 0,
                    "last_new_count": new_count,
                }
                self.batch_index[batch_id] = agg
            agg["last_seen_at"] = received_at
            agg["http_calls"] += 1
            agg["attempts"].append(int(attempt))
            agg["duplicate_records"] += duplicate_count
            agg["last_new_count"] = new_count

            self.batch_totals["http_calls"] += 1
            self.batch_totals["records"] += len(records)
            self.batch_totals["new_receipts"] += new_count
            self.batch_totals["duplicate_records"] += duplicate_count
            if int(attempt) > 1:
                self.batch_totals["retried_http_calls"] += 1

            return {
                "ok": True,
                "batch_id": batch_id,
                "attempt": int(attempt),
                "received_records": len(records),
                "accepted_new": new_count,
                "duplicated": duplicate_count,
                "batch_http_calls_seen": agg["http_calls"],
            }

    def batch_summary_locked(self) -> Dict[str, int]:
        return dict(self.batch_totals)

    def batch_view(self, limit: int = 100) -> Dict[str, Any]:
        with self.lock:
            limit = max(1, min(int(limit), 300))
            calls = [dict(c) for c in reversed(self.batch_calls[-limit:])]
            batches = [
                dict(b)
                for b in sorted(
                    self.batch_index.values(),
                    key=lambda b: (b["last_seen_at"], b["batch_id"]),
                    reverse=True,
                )[:limit]
            ]
            return {
                "summary": self.batch_summary_locked(),
                "batch_calls": calls,
                "batches": batches,
                "note": (
                    "batch_calls 为每次 HTTP 回调流水（重发会出现同 batch_id 多条、attempt 递增）；"
                    "batches 按 batch_id 聚合，duplicate_records>0 表示原批重发后服务端幂等去重。"
                ),
            }

    def receipts_ready(self, nonces: List[str]) -> bool:
        with self.lock:
            return all(nonce in self.receipts for nonce in nonces)

    def build_round_rows(self, nonces: List[str]) -> List[Dict[str, Any]]:
        with self.lock:
            rows = []
            for nonce in nonces:
                probe = self.probes.get(nonce)
                if probe is None:
                    continue
                receipt = self.receipts.get(nonce)
                observed = receipt["port_id"] if receipt else None
                observed_bucket = receipt["bucket_id"] if receipt else None
                matched = bool(
                    receipt
                    and receipt["port_id"] == probe["expected_port"]
                    and observed_bucket == probe["bucket_id"]
                )
                rows.append(
                    {
                        "bucket_id": probe["bucket_id"],
                        "nonce": nonce,
                        "sent_at": probe["sent_at"],
                        "expected_port": probe["expected_port"],
                        "target": probe["target"],
                        "received": receipt is not None,
                        "observed_port": observed,
                        "observed_bucket_id": observed_bucket,
                        "matched": matched,
                        "receipted_at": receipt["received_at"] if receipt else None,
                    }
                )
            self.last_round = rows
            return json.loads(json.dumps(rows, ensure_ascii=False))

    def observations(self, limit: int = 50) -> Dict[str, Any]:
        with self.lock:
            recent = list(self.receipts.values())[-limit:]
            per_port = {p: {"packets": 0, "buckets": {}} for p in PORT_IDS}
            for receipt in self.receipts.values():
                port = receipt["port_id"]
                if port in per_port:
                    per_port[port]["packets"] += 1
                    bucket = receipt["bucket_id"]
                    per_port[port]["buckets"][str(bucket)] = (
                        per_port[port]["buckets"].get(str(bucket), 0) + 1
                    )
            return {
                "last_round": json.loads(json.dumps(self.last_round, ensure_ascii=False)),
                "per_port_received": per_port,
                "recent_receipts": list(reversed(recent)),
                "batch_summary": self.batch_summary_locked(),
            }


def build_store() -> Store:
    state_file = os.getenv("ECMP_STATE_FILE", "").strip()
    return Store(state_file or None)
