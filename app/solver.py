"""12 个哈希桶 × 3 个上联口的整表改道求解与复核。

业务约束（硬约束）：
1. 每个桶恰好映射到 P1/P2/P3 中的一个出口（每桶只走一口）；
2. 端口容量：某口负载 = 分配到该口的桶最新实测速率之和 <= 该口容量（整数 Mbps）；
3. 改道上限：试排表相对“在用表”发生变化的桶，其最新速率之和 <= 改道流量上限。

选优目标（字典序，保证结果确定可复现）：
  (改道流量 Mbps 最小, 改道桶数最少, 三口负载平方和最小(更均衡), 分配元组字典序最小)

规模 3^12 = 531441 种整表，DFS + 容量/改道剪枝可在毫秒级完成。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .model import BUCKET_IDS, PORT_IDS


@dataclass(frozen=True)
class MoveItem:
    """一个发生改道的桶。"""

    bucket_id: int
    rate_mbps: int
    from_port: str
    to_port: Optional[str]


@dataclass
class SolveOutcome:
    feasible: bool
    assignment: Optional[Dict[int, str]] = None
    loads: Dict[str, int] = field(default_factory=dict)
    moved_traffic_mbps: int = 0
    moved_bucket_count: int = 0
    moves: List[MoveItem] = field(default_factory=list)
    nodes_visited: int = 0
    diagnostics: List[str] = field(default_factory=list)


def build_moves(
    assignment: Dict[int, str], active: Dict[int, str], rates: Dict[int, int]
) -> List[MoveItem]:
    moves: List[MoveItem] = []
    for bucket in BUCKET_IDS:
        new_port = assignment.get(bucket)
        old_port = active.get(bucket)
        if new_port is not None and new_port != old_port:
            moves.append(
                MoveItem(
                    bucket_id=bucket,
                    rate_mbps=int(rates[bucket]),
                    from_port=str(old_port),
                    to_port=str(new_port),
                )
            )
    return moves


def _search(
    *,
    rates: Dict[int, int],
    capacities: Dict[str, int],
    active: Dict[int, str],
    reroute_cap: Optional[int],
) -> Tuple[Optional[Tuple[tuple, tuple, tuple]], int]:
    """DFS 枚举。返回 (最佳 (key, assignment_tuple, loads_tuple), 访问节点数)。"""
    port_index = {port: i for i, port in enumerate(PORT_IDS)}
    bucket_count = len(BUCKET_IDS)

    rate_list = [int(rates[b]) for b in BUCKET_IDS]
    cap_list = [int(capacities[p]) for p in PORT_IDS]
    active_index = [port_index[active[b]] for b in BUCKET_IDS]

    assignment = [0] * bucket_count
    loads = [0] * len(PORT_IDS)
    best: Optional[Tuple[tuple, tuple, tuple]] = None
    nodes = 0

    def dfs(i: int, moved_traffic: int, moved_count: int) -> None:
        nonlocal best, nodes
        nodes += 1

        if reroute_cap is not None and moved_traffic > reroute_cap:
            return
        # 第一目标是最小改道流量：当前已累计值都不可能超过已知最优的第一维
        if best is not None and moved_traffic > best[0][0]:
            return

        if i == bucket_count:
            balance_score = sum(load * load for load in loads)
            key = (
                moved_traffic,
                moved_count,
                balance_score,
                tuple(assignment),
            )
            if best is None or key < best[0]:
                best = (key, tuple(assignment), tuple(loads))
            return

        rate = rate_list[i]
        old_idx = active_index[i]

        for port_idx in range(len(PORT_IDS)):
            new_load = loads[port_idx] + rate
            if new_load > cap_list[port_idx]:
                continue  # 端口容量硬约束
            added_move = rate if port_idx != old_idx else 0
            new_moved = moved_traffic + added_move
            if reroute_cap is not None and new_moved > reroute_cap:
                continue  # 改道上限硬约束
            if best is not None and new_moved > best[0][0]:
                # 即使后续桶全部保持不动，第一目标也已劣于当前最优
                continue

            assignment[i] = port_idx
            loads[port_idx] = new_load
            dfs(
                i + 1,
                new_moved,
                moved_count + (1 if port_idx != old_idx else 0),
            )
            loads[port_idx] = new_load - rate

        assignment[i] = old_idx

    dfs(0, 0, 0)
    return best, nodes


def solve_assignment(
    *,
    rates: Dict[int, int],
    capacities: Dict[str, int],
    active: Dict[int, str],
    reroute_cap_mbps: int,
) -> SolveOutcome:
    """在当前速率 / 容量 / 在用表 / 改道上限下求最优整表。"""
    best, nodes = _search(
        rates=rates,
        capacities=capacities,
        active=active,
        reroute_cap=reroute_cap_mbps,
    )

    if best is not None:
        key, assignment_tuple, load_tuple = best
        assignment = {
            bucket: PORT_IDS[assignment_tuple[i]] for i, bucket in enumerate(BUCKET_IDS)
        }
        loads = {port: int(load_tuple[i]) for i, port in enumerate(PORT_IDS)}
        moves = build_moves(assignment, active, rates)
        return SolveOutcome(
            feasible=True,
            assignment=assignment,
            loads=loads,
            moved_traffic_mbps=int(key[0]),
            moved_bucket_count=int(key[1]),
            moves=moves,
            nodes_visited=nodes,
        )

    # —— 无解：做一次不限改道上限的搜索，给出可操作的诊断 ——
    diagnostics: List[str] = []
    total_rate = sum(int(rates[b]) for b in BUCKET_IDS)
    total_capacity = sum(int(capacities[p]) for p in PORT_IDS)
    unrestricted, extra_nodes = _search(
        rates=rates,
        capacities=capacities,
        active=active,
        reroute_cap=None,
    )

    if total_rate > total_capacity:
        diagnostics.append(
            f"总容量不足：12 个桶最新速率合计 {total_rate} Mbps，"
            f"三口容量合计仅 {total_capacity} Mbps，任何整表分配都无法满足端口容量。"
        )

    if unrestricted is None:
        if not diagnostics:
            diagnostics.append("三口容量约束下不存在任何可行整表（存在单口容量无法容纳的桶组合）。")
        for port in PORT_IDS:
            active_load = sum(
                int(rates[b]) for b in BUCKET_IDS if active.get(b) == port
            )
            diagnostics.append(
                f"  · {port}: 容量 {capacities[port]} Mbps，"
                f"当前在用表负载 {active_load} Mbps"
            )
    else:
        min_moved = int(unrestricted[0][0])
        if min_moved > int(reroute_cap_mbps):
            diagnostics.append(
                f"改道上限不足：忽略改道上限时，满足三口容量的最小改道流量为 "
                f"{min_moved} Mbps（需改动 {int(unrestricted[0][1])} 个桶），"
                f"高于改道流量上限 {reroute_cap_mbps} Mbps。"
            )
        elif total_rate <= total_capacity:
            diagnostics.append(
                "当前容量与改道上限组合下未找到可行整表，请核对各桶速率与在用表。"
            )

    return SolveOutcome(
        feasible=False,
        nodes_visited=nodes + extra_nodes,
        diagnostics=diagnostics,
    )


def verify_assignment(
    *,
    assignment: Dict[int, Optional[str]],
    rates: Dict[int, int],
    capacities: Dict[str, int],
    active: Dict[int, str],
    reroute_cap_mbps: int,
) -> Dict[str, object]:
    """确认前按“最新速率 + 当前在用表”逐项复核一张试排表。

    任何一条硬约束不满足即 ok=False；调用方必须保持在用表不变。
    """
    reasons: List[str] = []

    missing = [b for b in BUCKET_IDS if assignment.get(b) is None]
    if missing:
        reasons.append(f"试排表未覆盖全部 12 个桶，缺失桶: {missing}")
    illegal = {b: p for b, p in assignment.items() if p not in PORT_IDS}
    if illegal:
        reasons.append(f"试排表存在非法出口（只允许 P1/P2/P3）: {illegal}")

    loads = {port: 0 for port in PORT_IDS}
    for bucket in BUCKET_IDS:
        port = assignment.get(bucket)
        if port in PORT_IDS:
            loads[port] += int(rates[bucket])

    load_checks: List[Dict[str, object]] = []
    for port in PORT_IDS:
        capacity = int(capacities[port])
        load = int(loads[port])
        ok = load <= capacity
        load_checks.append(
            {
                "port_id": port,
                "load_mbps": load,
                "capacity_mbps": capacity,
                "headroom_mbps": capacity - load,
                "ok": ok,
            }
        )
        if not ok:
            reasons.append(
                f"端口容量复核失败：{port} 按最新速率预计负载 {load} Mbps "
                f"> 容量 {capacity} Mbps（超载 {load - capacity} Mbps）"
            )

    valid_assignment = {
        b: assignment.get(b) for b in BUCKET_IDS if assignment.get(b) in PORT_IDS
    }
    moves = build_moves(valid_assignment, active, rates)  # type: ignore[arg-type]
    moved_traffic = sum(move.rate_mbps for move in moves)
    reroute_ok = moved_traffic <= int(reroute_cap_mbps)
    if not reroute_ok:
        reasons.append(
            f"改道上限复核失败：按最新速率与在用表，改道流量 {moved_traffic} Mbps "
            f"> 上限 {reroute_cap_mbps} Mbps（超出 {moved_traffic - int(reroute_cap_mbps)} Mbps）"
        )

    return {
        "ok": not reasons,
        "reasons": reasons,
        "load_checks": load_checks,
        "loads_mbps": loads,
        "moved_traffic_mbps": moved_traffic,
        "moved_bucket_count": len(moves),
        "moves": [
            {
                "bucket_id": m.bucket_id,
                "rate_mbps": m.rate_mbps,
                "from_port": m.from_port,
                "to_port": m.to_port,
            }
            for m in moves
        ],
        "reroute_cap_mbps": int(reroute_cap_mbps),
    }
