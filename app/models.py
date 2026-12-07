"""HTTP 接口的 Pydantic 模型。"""
from __future__ import annotations

from datetime import datetime
from typing import List, Literal, Optional

from pydantic import BaseModel, Field


# ---------- 发布增量事件 ----------

class CorrectionEvent(BaseModel):
    """机房更正事件：把 alarm_id 的有效机房改成 new_idc。"""

    kind: Literal["correction"] = "correction"
    alarm_id: str = Field(min_length=1)
    new_idc: str = Field(min_length=1)
    # 提交方认知中的原机房，仅用于审计；有效机房始终以底表 + 最后一次更正为准
    old_idc: Optional[str] = None
    event_seq: int = Field(ge=1)
    event_time: datetime


class WithdrawalEvent(BaseModel):
    """撤警事件：alarm_id 不再返回。"""

    kind: Literal["withdrawal"] = "withdrawal"
    alarm_id: str = Field(min_length=1)
    event_seq: int = Field(ge=1)
    event_time: datetime


class PublishRequest(BaseModel):
    version: str = Field(min_length=1, description="新版本号，如 v2；已存在则 409")
    parent_version: str = Field(min_length=1, description="所基于的已发布版本，如 v1")
    corrections: List[CorrectionEvent] = Field(default_factory=list)
    withdrawals: List[WithdrawalEvent] = Field(default_factory=list)


# ---------- 响应模型 ----------

class RowGroupRef(BaseModel):
    row_group: int
    idc: str
    rows: int


class ReadReport(BaseModel):
    # 实际读过正文（数据页）的行组；仅看统计值/页脚的行组不在其中
    body_read_row_groups: List[RowGroupRef]
    # 统计值判定不覆盖目标机房、最终也确实没读正文的行组（因增量移入而补读的不在内）
    stats_pruned_row_groups: List[RowGroupRef]
    # 统计值命中、计划读取的行组（body_read 的来源之一）
    stats_matched_row_groups: List[RowGroupRef]
    # 统计值原本排除、因增量移入而额外补读正文的行组
    extra_read_row_groups: List[RowGroupRef]
    slow_read_enabled: bool
    slow_read_seconds: float


class AlarmRow(BaseModel):
    alarm_id: str
    idc: str
    level: int
    occurred_at: datetime
    # 该行在底表中的原始机房（与 idc 不同说明经历过更正）
    base_idc: str
    source_row_group: int
    withdrawn: bool = False
    last_event_seq: Optional[int] = None
    last_event_kind: Optional[Literal["correction", "withdrawal"]] = None


class QueryResponse(BaseModel):
    idc: str
    version: str
    count: int
    alarms: List[AlarmRow]
    read_report: ReadReport


class VersionSummary(BaseModel):
    version: str
    parent_version: Optional[str]
    base_fingerprint: str
    # 新格式清单带底表 SHA-256；迁移前生成的旧版清单该字段为 None
    base_sha256: Optional[str] = None
    corrections: int
    withdrawals: int
    created_at: datetime
    active: bool


class PublishResponse(BaseModel):
    version: str
    parent_version: Optional[str]
    # 发布过程中为校验增量、构建索引实际读过正文的底表行组
    body_read_row_groups: List[RowGroupRef]
    stats_pruned_row_groups: List[RowGroupRef]
    versions: List[VersionSummary]


class ActiveVersionResponse(BaseModel):
    active_version: Optional[str]
    versions: List[VersionSummary]


class SlowReadResponse(BaseModel):
    slow_read_enabled: bool
    slow_read_seconds: float


# ---------- 卷迁移核验 ----------

class VerifyRequest(BaseModel):
    # 源卷备份时记录的底表 SHA-256；也接受 “<hash>  文件名” 的 sha256sum 风格文本
    expected_sha256: str = Field(min_length=1, description="源卷备份记录的底表 SHA-256（十六进制）")


class MigrationStatusResponse(BaseModel):
    # normal / pending / verified / failed
    state: str
    expected_sha256: Optional[str]
    actual_sha256: Optional[str]
    reason: Optional[str]
    verified_at: Optional[datetime] = None
    checked_at: Optional[datetime] = None
    base_path: str
