"""ECMP 哈希桶改道演练台 —— 领域常量与请求模型。

固定预置：3 个上联口 P1/P2/P3，最多 12 个哈希桶（编号 1..12）。
所有速率 / 容量 / 改道上限均为整数 Mbps（StrictInt，拒绝浮点与布尔）。
"""
from __future__ import annotations

from typing import Dict, List, Optional

from pydantic import BaseModel, Field, StrictInt, field_validator

#: 三个预置上联出口
PORT_IDS = ("P1", "P2", "P3")
PORT_NAMES = {
    "P1": "上联口 P1（uplink-a，初始超载口）",
    "P2": "上联口 P2（uplink-b）",
    "P3": "上联口 P3（uplink-c）",
}

#: 最多 12 个哈希桶
BUCKET_IDS = tuple(range(1, 13))
MAX_MBPS = 100_000

#: UDP 探测报文协议标识（带桶号，明文可被 tcpdump / 采集器直接核对）
PROBE_MAGIC = "ECMP-PROBE-V1"


class RateIn(BaseModel):
    """单个桶的实测速率更新。"""

    rate_mbps: StrictInt = Field(ge=0, le=MAX_MBPS, description="该桶最新实测速率，整数 Mbps")

    @field_validator("rate_mbps", mode="before")
    @classmethod
    def _reject_bool(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Mbps 数值必须是整数，不能是布尔值")
        return value


class BatchRatesIn(BaseModel):
    """批量更新各桶实测速率（/docs 中可直接填 JSON）。"""

    rates: Dict[str, StrictInt] = Field(
        ...,
        description='形如 {"1": 100, "2": 100}；键为桶号 "1".."12"，值为整数 Mbps',
    )

    @field_validator("rates")
    @classmethod
    def _validate_rates(cls, value: Dict[str, int]) -> Dict[str, int]:
        for key, val in value.items():
            if isinstance(val, bool):
                raise ValueError(f"桶 {key} 的速率必须是整数，不能是布尔值")
            try:
                bucket = int(key)
            except (TypeError, ValueError):
                raise ValueError(f"非法桶号键: {key!r}（应为 1..12）") from None
            if bucket not in BUCKET_IDS:
                raise ValueError(f"桶号必须在 1..12 之间: {key!r}")
            if not 0 <= int(val) <= MAX_MBPS:
                raise ValueError(f"桶 {bucket} 速率越界: {val}")
        return value


class ConstraintsIn(BaseModel):
    """三口容量与改道流量上限（均为整数 Mbps），两个字段都可只传需要修改的部分。"""

    capacities_mbps: Optional[Dict[str, StrictInt]] = Field(
        default=None,
        description='三口容量，键只能是 "P1"/"P2"/"P3"，值为整数 Mbps',
    )
    reroute_cap_mbps: Optional[StrictInt] = Field(
        default=None,
        ge=0,
        le=MAX_MBPS,
        description="本次允许的最大改道流量（相对在用表变化桶的速率之和），整数 Mbps",
    )

    @field_validator("capacities_mbps")
    @classmethod
    def _validate_caps(cls, value: Optional[Dict[str, int]]) -> Optional[Dict[str, int]]:
        if value is None:
            return value
        for port, cap in value.items():
            if port not in PORT_IDS:
                raise ValueError(f"端口键必须是 P1/P2/P3: {port!r}")
            if isinstance(cap, bool):
                raise ValueError(f"端口 {port} 容量必须是整数")
            if cap < 0 or cap > MAX_MBPS:
                raise ValueError(f"端口 {port} 容量越界: {cap}")
        return value


class ProbeRoundIn(BaseModel):
    """发起一轮带桶号的 UDP 探测。"""

    bucket_ids: Optional[List[StrictInt]] = Field(
        default=None, description="指定桶号列表；缺省对全部 12 个桶各发一个探测包"
    )
    wait_seconds: float = Field(
        default=3.0, ge=0.0, le=10.0, description="同步等待三个出口采集器回执的最长秒数"
    )

    @field_validator("bucket_ids")
    @classmethod
    def _validate_buckets(cls, value: Optional[List[int]]) -> Optional[List[int]]:
        if value is None:
            return value
        for bucket in value:
            if isinstance(bucket, bool) or bucket not in BUCKET_IDS:
                raise ValueError(f"桶号必须在 1..12 之间: {bucket!r}")
        if len(set(value)) != len(value):
            raise ValueError("bucket_ids 不能重复")
        return value


class ReceiptIn(BaseModel):
    """出口 UDP 采集器收到探测包后回调的单条回执（单条接口继续可用）。"""

    port_id: str = Field(..., description="实际收到包的出口 P1/P2/P3")
    bucket_id: StrictInt
    nonce: str = Field(..., min_length=4, max_length=64)
    collector_ts_ms: Optional[StrictInt] = None
    raw: Optional[str] = Field(default=None, max_length=512)

    @field_validator("port_id")
    @classmethod
    def _validate_port(cls, value: str) -> str:
        if value not in PORT_IDS:
            raise ValueError(f"port_id 必须是 P1/P2/P3: {value!r}")
        return value

    @field_validator("bucket_id")
    @classmethod
    def _validate_bucket(cls, value: int) -> int:
        if isinstance(value, bool) or value not in BUCKET_IDS:
            raise ValueError(f"桶号必须在 1..12 之间: {value}")
        return value


class BatchReceiptRecordIn(BaseModel):
    """合批回调中的单条回执记录（字段与单条 ReceiptIn 一致）。"""

    port_id: str = Field(..., description="实际收到包的出口 P1/P2/P3")
    bucket_id: StrictInt
    nonce: str = Field(..., min_length=4, max_length=64)
    collector_ts_ms: Optional[StrictInt] = None
    raw: Optional[str] = Field(default=None, max_length=512)

    @field_validator("port_id")
    @classmethod
    def _validate_port(cls, value: str) -> str:
        if value not in PORT_IDS:
            raise ValueError(f"port_id 必须是 P1/P2/P3: {value!r}")
        return value

    @field_validator("bucket_id", mode="before")
    @classmethod
    def _validate_bucket(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("bucket_id 必须是整数，不能是布尔值")
        if isinstance(value, int) and value not in BUCKET_IDS:
            raise ValueError(f"桶号必须在 1..12 之间: {value}")
        return value


class BatchReceiptIn(BaseModel):
    """同一出口的多条实收回执合批上报。

    - ``batch_id`` 由采集器为每个封批生成；超时重发**原批**时 batch_id 与 records 不变，
      仅 ``attempt`` 递增，服务端按 nonce 幂等入账（同批只入账一次）。
    - 鉴权与单条接口相同：``X-Probe-Token``。
    """

    port_id: str = Field(..., description="本批所属出口 P1/P2/P3（与每条记录一致）")
    batch_id: str = Field(..., min_length=4, max_length=80, description="采集器生成的批次 ID，重发不变")
    attempt: StrictInt = Field(default=1, ge=1, le=5, description="HTTP 尝试序号：1 首次，2 为原批重发")
    batch_ts_ms: Optional[StrictInt] = Field(default=None, description="采集器封批/发送时的毫秒时间戳")
    records: List[BatchReceiptRecordIn] = Field(
        ..., min_length=1, max_length=1024, description="本批回执（单批条数上限由采集器配置）"
    )

    @field_validator("port_id")
    @classmethod
    def _validate_port(cls, value: str) -> str:
        if value not in PORT_IDS:
            raise ValueError(f"port_id 必须是 P1/P2/P3: {value!r}")
        return value

    @field_validator("attempt", mode="before")
    @classmethod
    def _reject_bool_attempt(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("attempt 必须是整数，不能是布尔值")
        return value
