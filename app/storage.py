"""Parquet 存储与版本管理。

目录布局
--------
store_root/
  base/alarms.parquet            # 底表：一个机房一个行组（行组内 idc 为常量）
  base/alarms.parquet.sha256     # 可选：源卷底表摘要 sidecar（迁移核验期望值）
  versions/v1/
      manifest.json              # 不可变版本清单（含合并后的全量事件、告警->行组索引、
                                 #   底表 SHA-256 内容指纹；旧版清单只有 mtime 指纹）
      corrections.parquet        # 机房更正增量（全量快照，自包含）
      withdrawals.parquet        # 撤警增量（全量快照，自包含）
  versions/v2/ ...
  ACTIVE                         # 单行文本，当前活动版本名；os.replace 原子切换
  MIGRATION_STATE.json           # 迁移核验状态（verified 落盘；pending/failed 不固化）

语义
----
* 每个告警号以“查询版本里 event_seq 最大的一次变更”为准。
* 撤警 / 移出目标机房后，底表旧行不会再出现在该机房的查询结果里。
* 行组统计值已排除的行组不读正文；任何一次正文读取失败 -> 整次查询/发布报错。
* 停机迁移卷后底表以源卷 SHA-256 核验；核验通过前查询/发布一律 503，
  不沿用旧行组索引；核验通过后行组裁剪与发布流程不变，且不反复全表哈希。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import pyarrow as pa
import pyarrow.parquet as pq

from .config import Settings, settings

# ---------- Parquet schema ----------

BASE_SCHEMA = pa.schema([
    pa.field("alarm_id", pa.string()),
    pa.field("idc", pa.string()),
    pa.field("level", pa.int32()),
    pa.field("occurred_at", pa.timestamp("ms")),
])

CORRECTION_SCHEMA = pa.schema([
    pa.field("alarm_id", pa.string()),
    pa.field("new_idc", pa.string()),
    pa.field("old_idc", pa.string()),
    pa.field("event_seq", pa.int64()),
    pa.field("event_time", pa.timestamp("ms")),
])

WITHDRAWAL_SCHEMA = pa.schema([
    pa.field("alarm_id", pa.string()),
    pa.field("event_seq", pa.int64()),
    pa.field("event_time", pa.timestamp("ms")),
])


# ---------- 异常 ----------

class StoreError(Exception):
    """底表/增量实际读取失败等存储层错误（对应 HTTP 500）。"""


class VersionNotFoundError(StoreError):
    """版本不存在或当前没有活动版本（对应 HTTP 404）。"""


class VersionConflictError(StoreError):
    """版本号已存在（对应 HTTP 409）。"""


class InvalidIncrementError(StoreError):
    """增量引用了底表不存在的告警、事件序号非法等（对应 HTTP 400）。"""


class MigrationNotVerifiedError(StoreError):
    """卷迁移后底表尚未通过 SHA-256 核验，拒绝查询/发布（对应 HTTP 503）。"""


class MigrationDigestMismatchError(StoreError):
    """迁移底表 SHA-256 与源卷备份摘要不符（对应 HTTP 422）。"""


# 迁移核验状态：
#   normal   —— 未检测到迁移（旧卷 mtime 指纹仍对得上），按原逻辑运行
#   pending  —— 检测到迁移但还没核验通过，查询/发布一律拒绝
#   verified —— 已核验：底表内容与源卷 SHA-256 一致，可正常查询/发布
#   failed   —— 用错误摘要核验过且不符；换正确副本/摘要后可重新核验
MIGRATION_NORMAL = "normal"
MIGRATION_PENDING = "pending"
MIGRATION_VERIFIED = "verified"
MIGRATION_FAILED = "failed"

_HEX64_RE = re.compile(r"(?<![0-9a-f])[0-9a-f]{64}(?![0-9a-f])")
_SHA256_BUF_SIZE = 1024 * 1024


# ---------- 读取控制器：慢读 + 故障注入 ----------

class ReadController:
    """所有“正文读取”统一经过这里，便于慢读开关与读取失败演练。"""

    def __init__(self, cfg: Settings) -> None:
        self._cfg = cfg
        self._lock = threading.Lock()
        # 注入故障的底表行组号：读取这些行组正文时抛 StoreError
        self._fail_row_groups: Set[int] = set()

    @property
    def slow_enabled(self) -> bool:
        return self._cfg.slow_read_enabled

    @property
    def slow_seconds(self) -> float:
        return self._cfg.slow_read_seconds

    def update_slow(self, enabled: Optional[bool], seconds: Optional[float]) -> Tuple[bool, float]:
        with self._lock:
            if enabled is not None or seconds is not None:
                self._cfg = Settings(
                    store_root=self._cfg.store_root,
                    slow_read_enabled=self._cfg.slow_read_enabled if enabled is None else enabled,
                    slow_read_seconds=self._cfg.slow_read_seconds if seconds is None else seconds,
                    base_expected_sha256=self._cfg.base_expected_sha256,
                )
            return self._cfg.slow_read_enabled, self._cfg.slow_read_seconds

    def inject_failure(self, row_groups: List[int]) -> None:
        with self._lock:
            self._fail_row_groups.update(row_groups)

    def clear_failures(self) -> None:
        with self._lock:
            self._fail_row_groups.clear()

    def read_row_group(
        self,
        pf: pq.ParquetFile,
        row_group: int,
        *,
        columns: Optional[List[str]] = None,
    ) -> pa.Table:
        """读取单个行组正文。失败时抛 StoreError，由调用方整次失败处理。"""
        with self._lock:
            should_fail = row_group in self._fail_row_groups
            slow_enabled = self._cfg.slow_read_enabled
            slow_seconds = self._cfg.slow_read_seconds
        if should_fail:
            raise StoreError(f"注入的读取失败：底表行组 {row_group} 正文不可读")
        if slow_enabled and slow_seconds > 0:
            time.sleep(slow_seconds)
        try:
            return pf.read_row_group(row_group, columns=columns)
        except Exception as exc:  # pragma: no cover - 兜底真实 IO/损坏错误
            raise StoreError(f"底表行组 {row_group} 正文读取失败：{exc}") from exc


# ---------- 工具 ----------

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _rg_ref(rg: int, idc: str, rows: int) -> Dict[str, Any]:
    return {"row_group": rg, "idc": idc, "rows": rows}


def _write_parquet(path: str, table: pa.Table) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    # 关闭字典编码，保证 idc 列 min/max 统计值可用于行组裁剪
    pq.write_table(table, path, use_dictionary=False, compression="snappy")


def write_base_table(path: str, rows_by_idc: Dict[str, List[Dict[str, Any]]]) -> None:
    """按机房分行组写底表。每个 idc 一个 write_table 批次 = 一个行组。"""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    writer = pq.ParquetWriter(path, BASE_SCHEMA, use_dictionary=False, compression="snappy")
    try:
        for idc in sorted(rows_by_idc):
            table = pa.Table.from_pylist(rows_by_idc[idc], schema=BASE_SCHEMA)
            writer.write_table(table)
    finally:
        writer.close()


def sha256_file(path: str) -> str:
    """流式计算文件 SHA-256（分块读取，不把整份底表读进内存）。"""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(_SHA256_BUF_SIZE)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _normalize_digest(value: Optional[str]) -> Optional[str]:
    """容忍运维粘贴 'sha256sum 文件' 风格输出：取第一个 64 位十六进制串。"""
    if not value:
        return None
    match = _HEX64_RE.search(value.strip().lower())
    return match.group(0) if match else None


class MigrationGuard:
    """停机卷迁移核验。

    判定逻辑
    --------
    * 没有任何版本（空库/首版前）：normal，无需核验；
    * 历史 manifest 记录的是新格式内容指纹（含 sha256=）：
        - 当前底表哈希与记录一致 -> verified（内容寻址，mtime 变化无所谓）；
        - 不一致 -> pending，等运维提供源卷摘要（manifest 自带期望值）；
    * 历史 manifest 只有旧格式 mtime 指纹：
        - 旧指纹仍对得上当前 stat -> normal（未迁移的旧卷照常使用）；
        - 对不上 -> pending，说明发生过卷迁移，必须用源卷 SHA-256 核验。

    核验通过前所有查询/发布抛 MigrationNotVerifiedError；核验通过后状态落盘，
    重启只需重算一次哈希即可恢复 verified，日常查询仍按原行组范围读正文。
    """

    def __init__(self, root: str, cfg: Settings) -> None:
        self.root = os.path.abspath(root)
        self._cfg = cfg
        self._lock = threading.RLock()
        self._state = MIGRATION_NORMAL
        self._expected: Optional[str] = None
        self._actual: Optional[str] = None
        self._reason: Optional[str] = None
        self._verified_at: Optional[str] = None
        self._checked_at: Optional[str] = None

    # ---- 路径 ----
    @property
    def base_path(self) -> str:
        return os.path.join(self.root, "base", "alarms.parquet")

    @property
    def _state_path(self) -> str:
        return os.path.join(self.root, "MIGRATION_STATE.json")

    @property
    def _digest_sidecar_path(self) -> str:
        return os.path.join(self.root, "base", "alarms.parquet.sha256")

    # ---- 状态读取 ----
    @property
    def state(self) -> str:
        return self._state

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "state": self._state,
                "expected_sha256": self._expected,
                "actual_sha256": self._actual,
                "reason": self._reason,
                "verified_at": self._verified_at,
                "checked_at": self._checked_at,
                "base_path": self.base_path,
            }

    def is_verified(self) -> bool:
        return self._state == MIGRATION_VERIFIED

    def assert_base_unchanged(self, current_digest: str) -> None:
        """已核验卷在发布前确认底表没有在运行期被再次替换。"""
        with self._lock:
            if (
                self._state == MIGRATION_VERIFIED
                and self._expected
                and current_digest != self._expected
            ):
                raise InvalidIncrementError(
                    "底表内容已变化，不能基于旧版本发布（底表在本系统中不可变）"
                )

    # ---- 期望值来源（优先级：环境变量 > 卷内 sidecar）----
    def _expected_from_env(self) -> Optional[str]:
        return _normalize_digest(self._cfg.base_expected_sha256)

    def _expected_from_sidecar(self) -> Optional[str]:
        path = self._digest_sidecar_path
        if not os.path.isfile(path):
            return None
        try:
            with open(path, "r", encoding="utf-8") as fh:
                return _normalize_digest(fh.read())
        except OSError:
            return None

    # ---- 落盘 ----
    def _persist(self) -> None:
        payload = {
            "state": self._state,
            "expected_sha256": self._expected,
            "actual_sha256": self._actual,
            "reason": self._reason,
            "verified_at": self._verified_at,
            "checked_at": self._checked_at,
        }
        tmp = self._state_path + ".tmp"
        os.makedirs(self.root, exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, self._state_path)

    def _load_persisted(self) -> bool:
        if not os.path.isfile(self._state_path):
            return False
        try:
            with open(self._state_path, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
        except (OSError, json.JSONDecodeError):
            return False
        if payload.get("state") != MIGRATION_VERIFIED or not payload.get("expected_sha256"):
            return False
        self._state = MIGRATION_VERIFIED
        self._expected = payload["expected_sha256"]
        self._actual = payload.get("actual_sha256")
        self._reason = payload.get("reason")
        self._verified_at = payload.get("verified_at")
        self._checked_at = payload.get("checked_at")
        return True

    # ---- 启动检查 ----
    def startup_check(self, manifests: List[Dict[str, Any]]) -> Dict[str, Any]:
        """服务启动时调用。检测迁移并尽量自动核验；任何失败都落到 pending。"""
        with self._lock:
            if not os.path.isfile(self.base_path) or not manifests:
                # 空库或首版尚未发布：没有旧索引需要保护
                self._state = MIGRATION_NORMAL
                self._reason = None
                return self.status()

            try:
                actual = sha256_file(self.base_path)
            except OSError as exc:
                # 核验中断：保留原版号/索引/ACTIVE，落到 pending 待重试
                self._mark_pending(f"核验中断：底表暂时无法读取（{exc}）")
                return self.status()
            self._actual = actual
            self._checked_at = _now_iso()

            recorded = self._recorded_digests(manifests)
            if recorded:
                # 新格式 manifest：内容指纹自带期望值，mtime 变化不影响判定
                self._expected = next(iter(recorded)) if len(recorded) == 1 else None
                if actual in recorded:
                    self._mark_verified(actual, sorted(recorded))
                    return self.status()
                self._mark_pending(
                    "检测到卷迁移：底表 SHA-256 与版本清单记录不一致，等待核验"
                )
                return self.status()

            # 旧格式 manifest：先用 mtime 指纹判断卷有没有被动过
            legacy = self._legacy_fingerprint_matches(manifests)
            if legacy is None:
                self._mark_pending("无法读取旧版底表指纹信息，等待迁移核验")
                return self.status()
            if legacy:
                self._state = MIGRATION_NORMAL
                self._reason = None
                return self.status()

            # mtime 指纹失配 -> 发生过迁移；优先用已落盘/环境变量/sidecar 自动核验
            if self._load_persisted() and self._expected == actual:
                self._actual = actual
                self._checked_at = _now_iso()
                self._persist()
                return self.status()
            expected = self._expected_from_env() or self._expected_from_sidecar()
            if expected:
                try:
                    return self.verify(expected)
                except MigrationDigestMismatchError:
                    # 启动期摘要不符：服务照常起来，状态置 failed 等运维换副本重试
                    return self.status()
            self._mark_pending(
                "检测到卷迁移：底表文件修改时间已变化且内容未核验，"
                "请提供源卷备份记录的底表 SHA-256 后核验"
            )
            return self.status()

    def _recorded_digests(self, manifests: List[Dict[str, Any]]) -> Set[str]:
        out: Set[str] = set()
        for m in manifests:
            digest = _normalize_digest(m.get("base_sha256"))
            if digest:
                out.add(digest)
                continue
            # 兼容把哈希拼在 base_fingerprint 字符串里的新格式
            fp = str(m.get("base_fingerprint", ""))
            if "sha256=" in fp:
                hit = _normalize_digest(fp.split("sha256=", 1)[1][:64])
                if hit:
                    out.add(hit)
        return out

    def _legacy_fingerprint_matches(
        self, manifests: List[Dict[str, Any]]
    ) -> Optional[bool]:
        """旧格式 manifest 的 mtime 指纹是否仍与当前底表 stat 一致。"""
        try:
            st = os.stat(self.base_path)
            pf = pq.ParquetFile(self.base_path)
        except OSError:
            return None
        current = (
            f"size={st.st_size}:mtime_ns={st.st_mtime_ns}:"
            f"rows={pf.metadata.num_rows}:rgs={pf.num_row_groups}:"
            f"meta_bytes={pf.metadata.serialized_size}"
        )
        legacy_fps = [
            str(m.get("base_fingerprint", ""))
            for m in manifests
            if "sha256=" not in str(m.get("base_fingerprint", ""))
        ]
        if not legacy_fps:
            return None
        return any(fp == current for fp in legacy_fps)

    # ---- 状态迁移 ----
    def _mark_verified(self, actual: str, expected_values: List[str]) -> None:
        self._state = MIGRATION_VERIFIED
        self._actual = actual
        if len(expected_values) == 1:
            self._expected = expected_values[0]
        self._reason = None
        self._verified_at = _now_iso()
        self._checked_at = self._verified_at
        self._persist()

    def _mark_pending(self, reason: str) -> None:
        self._state = MIGRATION_PENDING
        self._reason = reason
        self._checked_at = _now_iso()

    def mark_interrupted(self, reason: str) -> None:
        """核验中断（IO 错误等）：落到 pending，换回正确副本后可重试。"""
        with self._lock:
            self._mark_pending(f"核验中断：{reason}")

    # ---- 核验入口 ----
    def verify(self, expected: Optional[str] = None) -> Dict[str, Any]:
        """用源卷备份的 SHA-256 核验当前底表。不符则 failed，原版号/索引/ACTIVE 不动。"""
        with self._lock:
            norm = _normalize_digest(expected)
            if not norm:
                norm = self._expected_from_env() or self._expected_from_sidecar()
            if not norm:
                raise InvalidIncrementError(
                    "缺少源卷底表 SHA-256：请通过 POST /admin/migration/verify 请求体、"
                    "环境变量 BASE_EXPECTED_SHA256 或卷内 "
                    "base/alarms.parquet.sha256 提供"
                )
            if not os.path.isfile(self.base_path):
                raise StoreError(f"底表不存在，无法核验：{self.base_path}")

            try:
                actual = sha256_file(self.base_path)
            except OSError as exc:
                self._mark_pending(f"核验中断：底表暂时无法读取（{exc}）")
                raise MigrationNotVerifiedError(self._reason) from exc
            self._expected = norm
            self._actual = actual
            self._checked_at = _now_iso()
            if actual != norm:
                self._state = MIGRATION_FAILED
                self._reason = (
                    "底表 SHA-256 与源卷备份摘要不符：请换回正确副本后重试，"
                    "核验通过前查询与发布保持拒绝"
                )
                raise MigrationDigestMismatchError(self._reason)
            self._mark_verified(actual, [norm])
            return self.status()

    def ensure_verified(self) -> None:
        """数据面（查询/发布）门控。首笔请求可在此触发自动核验。"""
        with self._lock:
            if self._state == MIGRATION_VERIFIED or self._state == MIGRATION_NORMAL:
                return
            # 首笔请求触发：尝试环境变量/sidecar 里的期望摘要
            expected = self._expected_from_env() or self._expected_from_sidecar()
            if expected:
                try:
                    self.verify(expected)
                    return
                except MigrationDigestMismatchError:
                    pass
            detail = self._reason or "迁移卷底表尚未通过 SHA-256 核验"
            raise MigrationNotVerifiedError(
                f"{detail}（状态={self._state}）；核验通过前不能沿用旧行组索引"
                "查询或发布"
            )

    def update_config(self, cfg: Settings) -> None:
        with self._lock:
            self._cfg = cfg



def _to_dt(value: Any) -> datetime:
    """event_time 可能是 datetime（新事件）或 manifest 里的 ISO 字符串（父版本事件）。"""
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value))


def _events_to_correction_table(events: List[Dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "alarm_id": e["alarm_id"],
                "new_idc": e["new_idc"],
                "old_idc": e.get("old_idc"),
                "event_seq": int(e["event_seq"]),
                "event_time": _to_dt(e["event_time"]),
            }
            for e in events
        ],
        schema=CORRECTION_SCHEMA,
    )


def _events_to_withdrawal_table(events: List[Dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "alarm_id": e["alarm_id"],
                "event_seq": int(e["event_seq"]),
                "event_time": _to_dt(e["event_time"]),
            }
            for e in events
        ],
        schema=WITHDRAWAL_SCHEMA,
    )


# ---------- 版本视图（一次查询受理时固定） ----------

@dataclass
class EffectiveState:
    # alarm_id -> 最后一次更正事件
    corrections: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    # alarm_id -> 最后一次撤警事件
    withdrawals: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    def is_withdrawn(self, alarm_id: str) -> bool:
        return alarm_id in self.withdrawals

    def effective_idc(self, alarm_id: str, base_idc: str) -> str:
        corr = self.corrections.get(alarm_id)
        return corr["new_idc"] if corr else base_idc


class VersionView:
    """受理查询时固定下来的版本；之后发布新版本不影响本视图。"""

    def __init__(self, store: "VersionStore", manifest: Dict[str, Any]):
        self._store = store
        self.manifest = manifest

    @property
    def version(self) -> str:
        return self.manifest["version"]

    def _load_state(self) -> EffectiveState:
        vdir = self._store.version_dir(self.version)
        state = EffectiveState()
        cpath = os.path.join(vdir, "corrections.parquet")
        wpath = os.path.join(vdir, "withdrawals.parquet")
        try:
            corr_rows = pq.read_table(cpath).to_pylist() if os.path.getsize(cpath) > 0 else []
            wd_rows = pq.read_table(wpath).to_pylist() if os.path.getsize(wpath) > 0 else []
        except Exception as exc:
            raise StoreError(f"版本 {self.version} 增量读取失败：{exc}") from exc
        for row in corr_rows:
            old = state.corrections.get(row["alarm_id"])
            if old is None or row["event_seq"] > old["event_seq"]:
                state.corrections[row["alarm_id"]] = row
        for row in wd_rows:
            old = state.withdrawals.get(row["alarm_id"])
            if old is None or row["event_seq"] > old["event_seq"]:
                state.withdrawals[row["alarm_id"]] = row
        return state

    def query_idc(self, target_idc: str) -> Dict[str, Any]:
        """按机房查询未解除告警，返回告警行与读取记账。"""
        store = self._store
        # 迁移卷核验通过前不得沿用旧行组索引查询（首笔请求可在此触发自动核验）
        store.guard.ensure_verified()
        reader = store.reader
        base_path = store.base_path

        try:
            pf = pq.ParquetFile(base_path)
        except Exception as exc:
            raise StoreError(f"底表无法打开：{exc}") from exc

        n_rg = pf.num_row_groups
        idc_col = pf.schema_arrow.names.index("idc")
        meta = pf.metadata

        # 1) 只看行组统计值（页脚），判定每个行组的底表机房是否覆盖目标机房
        matched: List[int] = []
        pruned: List[int] = []
        rg_idc: Dict[int, str] = {}
        for rg in range(n_rg):
            stats = meta.row_group(rg).column(idc_col).statistics
            if stats is None or not stats.has_min_max:
                # 没有统计值则保守读取（本项目写表保证有统计值）
                matched.append(rg)
                rg_idc[rg] = "UNKNOWN"
                continue
            mn, mx = stats.min, stats.max
            if mn <= target_idc <= mx:
                matched.append(rg)
                rg_idc[rg] = mn if mn == mx else f"{mn}..{mx}"
                continue
            pruned.append(rg)
            rg_idc[rg] = mn if mn == mx else f"{mn}..{mx}"
        # 2) 装载本版本合并后的增量（小文件，不属于底表行组正文读取）
        state = self._load_state()
        index: Dict[str, int] = self.manifest["alarm_index"]

        # 3) 更正后“移入”目标机房、但底表行组已被统计值裁掉的 -> 额外补读
        extra: Set[int] = set()
        for alarm_id, corr in state.corrections.items():
            if corr["new_idc"] != target_idc:
                continue
            source_rg = index.get(alarm_id)
            if source_rg is None:
                raise StoreError(f"版本清单缺少告警 {alarm_id} 的行组索引")
            if source_rg not in matched:
                extra.add(source_rg)

        read_set = sorted(set(matched) | extra)
        # 统计值原本排除、但因增量移入而补读的行组不算“没读正文”；
        # stats_pruned 只保留最终确实没有读正文的行组
        final_pruned = sorted(set(pruned) - extra)

        # 4) 实际读取正文；任何一个行组失败 -> 整次报错，不返回部分结果
        fetched: Dict[int, pa.Table] = {}
        for rg in read_set:
            fetched[rg] = reader.read_row_group(pf, rg)

        # 5) 组装结果：撤警剔除、更正以最后一次为准、移出后不返回旧行
        alarms: List[Dict[str, Any]] = []
        for rg in read_set:
            for row in fetched[rg].to_pylist():
                alarm_id = row["alarm_id"]
                if state.is_withdrawn(alarm_id):
                    continue
                effective = state.effective_idc(alarm_id, row["idc"])
                if effective != target_idc:
                    continue
                last_corr = state.corrections.get(alarm_id)
                alarms.append({
                    "alarm_id": alarm_id,
                    "idc": effective,
                    "level": row["level"],
                    "occurred_at": row["occurred_at"],
                    "base_idc": row["idc"],
                    "source_row_group": rg,
                    "withdrawn": False,
                    "last_event_seq": last_corr["event_seq"] if last_corr else None,
                    "last_event_kind": "correction" if last_corr else None,
                })
        alarms.sort(key=lambda a: a["alarm_id"])

        def refs(rgs: List[int]) -> List[Dict[str, Any]]:
            return [
                _rg_ref(rg, rg_idc[rg], meta.row_group(rg).num_rows)
                for rg in rgs
            ]

        return {
            "idc": target_idc,
            "version": self.version,
            "count": len(alarms),
            "alarms": alarms,
            "read_report": {
                "body_read_row_groups": refs(read_set),
                "stats_pruned_row_groups": refs(final_pruned),
                "stats_matched_row_groups": refs(matched),
                "extra_read_row_groups": refs(sorted(extra)),
                "slow_read_enabled": reader.slow_enabled,
                "slow_read_seconds": reader.slow_seconds,
            },
        }


# ---------- 版本库 ----------

class VersionStore:
    def __init__(self, root: str, cfg: Optional[Settings] = None) -> None:
        self._root = os.path.abspath(root)
        cfg = cfg or settings
        self._cfg = cfg
        self.reader = ReadController(cfg)
        self.guard = MigrationGuard(self._root, cfg)
        self._publish_lock = threading.Lock()

    # 路径
    @property
    def root(self) -> str:
        return self._root

    @root.setter
    def root(self, value: str) -> None:
        # 测试夹具会把进程内单例指向临时库：同步重置迁移核验状态
        self._root = os.path.abspath(value)
        self.guard = MigrationGuard(self._root, self._cfg)

    @property
    def base_path(self) -> str:
        return os.path.join(self._root, "base", "alarms.parquet")

    def version_dir(self, version: str) -> str:
        return os.path.join(self._root, "versions", version)

    def _manifest_path(self, version: str) -> str:
        return os.path.join(self.version_dir(version), "manifest.json")

    @property
    def _active_path(self) -> str:
        return os.path.join(self._root, "ACTIVE")

    # 基础操作
    def ensure_layout(self) -> None:
        os.makedirs(os.path.join(self._root, "base"), exist_ok=True)
        os.makedirs(os.path.join(self._root, "versions"), exist_ok=True)

    def base_exists(self) -> bool:
        return os.path.exists(self.base_path)

    def _open_base(self) -> pq.ParquetFile:
        try:
            return pq.ParquetFile(self.base_path)
        except Exception as exc:
            raise StoreError(f"底表无法打开：{exc}") from exc

    def base_sha256(self) -> str:
        """底表内容哈希：停机迁移只改 mtime 不影响该值。"""
        try:
            return sha256_file(self.base_path)
        except OSError as exc:
            raise StoreError(f"底表无法读取：{exc}") from exc

    def _legacy_base_fingerprint(self) -> str:
        """旧版 mtime 指纹，仅用于判断未迁移旧卷的文件状态是否仍一致。"""
        pf = self._open_base()
        st = os.stat(self.base_path)
        return (
            f"size={st.st_size}:mtime_ns={st.st_mtime_ns}:"
            f"rows={pf.metadata.num_rows}:rgs={pf.num_row_groups}:"
            f"meta_bytes={pf.metadata.serialized_size}"
        )

    def base_fingerprint(self, digest: Optional[str] = None) -> str:
        """新格式内容指纹：只依赖 SHA-256 与 Parquet 自身元数据，不含 mtime。"""
        pf = self._open_base()
        digest = digest or self.base_sha256()
        return (
            f"sha256={digest}:"
            f"rows={pf.metadata.num_rows}:rgs={pf.num_row_groups}:"
            f"meta_bytes={pf.metadata.serialized_size}"
        )

    def startup_check(self) -> Dict[str, Any]:
        """启动时迁移核验：读取全部历史 manifest 后交给 MigrationGuard 判定。"""
        manifests = [self._read_manifest(name) for name in self.list_versions()]
        return self.guard.startup_check(manifests)

    def list_versions(self) -> List[str]:
        vroot = os.path.join(self.root, "versions")
        if not os.path.isdir(vroot):
            return []
        return sorted(
            name for name in os.listdir(vroot)
            if os.path.isfile(os.path.join(vroot, name, "manifest.json"))
        )

    def get_active_version_name(self) -> Optional[str]:
        try:
            with open(self._active_path, "r", encoding="utf-8") as fh:
                name = fh.read().strip()
            return name or None
        except FileNotFoundError:
            return None

    def _read_manifest(self, version: str) -> Dict[str, Any]:
        path = self._manifest_path(version)
        if not os.path.isfile(path):
            raise VersionNotFoundError(f"版本不存在：{version}")
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def get_view(self, version: Optional[str] = None) -> VersionView:
        name = version or self.get_active_version_name()
        if not name:
            raise VersionNotFoundError("当前没有活动版本，请先发布")
        return VersionView(self, self._read_manifest(name))

    def version_summaries(self) -> List[Dict[str, Any]]:
        active = self.get_active_version_name()
        out = []
        for name in self.list_versions():
            m = self._read_manifest(name)
            out.append({
                "version": m["version"],
                "parent_version": m.get("parent_version"),
                "base_fingerprint": m["base_fingerprint"],
                "base_sha256": m.get("base_sha256"),
                "corrections": len(m["corrections"]),
                "withdrawals": len(m["withdrawals"]),
                "created_at": m["created_at"],
                "active": name == active,
            })
        return out

    # 发布
    def publish(
        self,
        version: str,
        parent_version: str,
        corrections: List[Dict[str, Any]],
        withdrawals: List[Dict[str, Any]],
        *,
        activate: bool = True,
    ) -> Dict[str, Any]:
        with self._publish_lock:
            return self._publish_locked(
                version, parent_version, corrections, withdrawals, activate
            )

    def _publish_locked(
        self,
        version: str,
        parent_version: str,
        corrections: List[Dict[str, Any]],
        withdrawals: List[Dict[str, Any]],
        activate: bool,
    ) -> Dict[str, Any]:
        # 迁移卷核验通过前不能基于旧行组索引发布（首笔发布也可在此触发自动核验）
        self.guard.ensure_verified()
        if os.path.isdir(self.version_dir(version)):
            raise VersionConflictError(f"版本已存在：{version}")
        parent_manifest = self._read_manifest(parent_version)

        pf = self._open_base()
        current_digest = self.base_sha256()
        fingerprint = self.base_fingerprint(current_digest)
        parent_digest = _normalize_digest(parent_manifest.get("base_sha256"))
        if parent_digest is None and "sha256=" in str(parent_manifest.get("base_fingerprint", "")):
            parent_digest = _normalize_digest(
                str(parent_manifest["base_fingerprint"]).split("sha256=", 1)[1][:64]
            )
        if parent_digest is not None:
            # 新格式清单按内容哈希判定：内容真的变了才拒绝（mtime 变化不影响）
            if parent_digest != current_digest:
                raise InvalidIncrementError(
                    "底表内容已变化，不能基于旧版本发布（底表在本系统中不可变）"
                )
        elif self.guard.state == MIGRATION_NORMAL:
            # 旧格式清单且未迁移：沿用 mtime 指纹拦截真实的文件替换
            if parent_manifest["base_fingerprint"] != self._legacy_base_fingerprint():
                raise InvalidIncrementError(
                    "底表已变化，不能基于旧版本发布（底表在本系统中不可变）"
                )
        # 旧格式清单 + 已核验迁移卷：以核验通过的源卷 SHA-256 为准防运行期替换
        self.guard.assert_base_unchanged(current_digest)

        # 序号校验：同告警号在同一批次内不得重复，且必须大于父版本该告警的最大序号
        parent_max_seq: Dict[str, int] = {}
        for ev in (*parent_manifest["corrections"], *parent_manifest["withdrawals"]):
            parent_max_seq[ev["alarm_id"]] = max(
                parent_max_seq.get(ev["alarm_id"], 0), int(ev["event_seq"])
            )
        seen: Set[Tuple[str, int]] = set()
        new_events = [*corrections, *withdrawals]
        for ev in new_events:
            key = (ev["alarm_id"], int(ev["event_seq"]))
            if key in seen:
                raise InvalidIncrementError(
                    f"告警 {ev['alarm_id']} 事件序号 {ev['event_seq']} 在本批次重复"
                )
            seen.add(key)
            if int(ev["event_seq"]) <= parent_max_seq.get(ev["alarm_id"], 0):
                raise InvalidIncrementError(
                    f"告警 {ev['alarm_id']} 新事件序号必须大于父版本最大序号 "
                    f"{parent_max_seq.get(ev['alarm_id'], 0)}"
                )

        # 读底表正文：校验增量里的告警都存在，并构建/续用 alarm_id -> 行组索引
        parent_index: Dict[str, int] = dict(parent_manifest["alarm_index"])
        new_alarm_ids = sorted({ev["alarm_id"] for ev in new_events})
        needed_rgs = sorted({
            parent_index[aid] for aid in new_alarm_ids if aid in parent_index
        })
        unknown_ids = [aid for aid in new_alarm_ids if aid not in parent_index]
        if unknown_ids:
            # 父索引没有的告警：全表扫定位（仍逐行组记账）
            needed_rgs = list(range(pf.num_row_groups))

        body_read: List[int] = []
        discovered: Dict[str, int] = {}
        idc_col = pf.schema_arrow.names.index("idc")
        meta = pf.metadata
        rg_idc: Dict[int, str] = {}
        for rg in range(pf.num_row_groups):
            stt = meta.row_group(rg).column(idc_col).statistics
            rg_idc[rg] = stt.min if stt is not None and stt.has_min_max else "UNKNOWN"
        for rg in needed_rgs:
            table = self.reader.read_row_group(pf, rg, columns=["alarm_id"])  # 正文读取
            body_read.append(rg)
            for row in table.to_pylist():
                discovered[row["alarm_id"]] = rg

        index = dict(parent_index)
        index.update(discovered)
        missing = [aid for aid in new_alarm_ids if aid not in index]
        if missing:
            raise InvalidIncrementError(f"增量引用了底表不存在的告警：{missing}")

        # 合并父版本全量事件 + 本批次事件（版本目录自包含）
        merged_corr = list(parent_manifest["corrections"]) + [
            {
                "alarm_id": e["alarm_id"],
                "new_idc": e["new_idc"],
                "old_idc": e.get("old_idc"),
                "event_seq": int(e["event_seq"]),
                "event_time": e["event_time"],
            }
            for e in corrections
        ]
        merged_wd = list(parent_manifest["withdrawals"]) + [
            {
                "alarm_id": e["alarm_id"],
                "event_seq": int(e["event_seq"]),
                "event_time": e["event_time"],
            }
            for e in withdrawals
        ]
        # 事件时间统一成 ISO 字符串存入 manifest
        def _iso(v: Any) -> str:
            return v.isoformat() if isinstance(v, datetime) else str(v)

        manifest = {
            "version": version,
            "parent_version": parent_version,
            "created_at": _now_iso(),
            "base_fingerprint": fingerprint,
            "base_sha256": current_digest,
            "alarm_index": index,
            "corrections": [
                {**e, "event_time": _iso(e["event_time"])} for e in merged_corr
            ],
            "withdrawals": [
                {**e, "event_time": _iso(e["event_time"])} for e in merged_wd
            ],
        }

        # 原子落盘：先写临时目录，再 rename；最后才切 ACTIVE 指针
        tmp_dir = os.path.join(self.root, "versions", f".tmp-{version}-{os.getpid()}")
        final_dir = self.version_dir(version)
        if os.path.exists(tmp_dir):
            raise StoreError(f"临时目录已存在：{tmp_dir}")
        os.makedirs(tmp_dir)
        try:
            _write_parquet(os.path.join(tmp_dir, "corrections.parquet"),
                           _events_to_correction_table(merged_corr))
            _write_parquet(os.path.join(tmp_dir, "withdrawals.parquet"),
                           _events_to_withdrawal_table(merged_wd))
            with open(os.path.join(tmp_dir, "manifest.json"), "w", encoding="utf-8") as fh:
                json.dump(manifest, fh, ensure_ascii=False, indent=2)
            os.rename(tmp_dir, final_dir)
        finally:
            if os.path.isdir(tmp_dir):
                # 落盘失败则整体作废，ACTIVE 不动
                for name in os.listdir(tmp_dir):
                    os.remove(os.path.join(tmp_dir, name))
                os.rmdir(tmp_dir)

        if activate:
            self._set_active(version)

        pruned = [rg for rg in range(pf.num_row_groups) if rg not in body_read]

        def refs(rgs: List[int]) -> List[Dict[str, Any]]:
            return [
                _rg_ref(rg, rg_idc[rg], meta.row_group(rg).num_rows)
                for rg in rgs
            ]

        return {
            "version": version,
            "parent_version": parent_version,
            "body_read_row_groups": refs(sorted(body_read)),
            "stats_pruned_row_groups": refs(pruned),
            "versions": self.version_summaries(),
        }

    def _set_active(self, version: str) -> None:
        if not os.path.isdir(self.version_dir(version)):
            raise VersionNotFoundError(f"版本不存在：{version}")
        tmp = self._active_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(version)
        os.replace(tmp, self._active_path)

    # 首版初始化（由样例脚本使用）：直接构建 v1，无父版本
    def bootstrap_v1(
        self,
        version: str,
        corrections: List[Dict[str, Any]],
        withdrawals: List[Dict[str, Any]],
        *,
        activate: bool = True,
    ) -> Dict[str, Any]:
        with self._publish_lock:
            if os.path.isdir(self.version_dir(version)):
                raise VersionConflictError(f"版本已存在：{version}")
            pf = self._open_base()
            current_digest = self.base_sha256()
            fingerprint = self.base_fingerprint(current_digest)

            body_read: List[int] = []
            index: Dict[str, int] = {}
            idc_col = pf.schema_arrow.names.index("idc")
            meta = pf.metadata
            rg_idc: Dict[int, str] = {}
            for rg in range(pf.num_row_groups):
                stt = meta.row_group(rg).column(idc_col).statistics
                rg_idc[rg] = stt.min if stt is not None and stt.has_min_max else "UNKNOWN"
            # 首版没有父索引，读全部行组正文建全量索引
            for rg in range(pf.num_row_groups):
                table = self.reader.read_row_group(pf, rg, columns=["alarm_id"])
                body_read.append(rg)
                for row in table.to_pylist():
                    index[row["alarm_id"]] = rg

            def _iso(v: Any) -> str:
                return v.isoformat() if isinstance(v, datetime) else str(v)

            manifest = {
                "version": version,
                "parent_version": None,
                "created_at": _now_iso(),
                "base_fingerprint": fingerprint,
                "base_sha256": current_digest,
                "alarm_index": index,
                "corrections": [
                    {
                        "alarm_id": e["alarm_id"],
                        "new_idc": e["new_idc"],
                        "old_idc": e.get("old_idc"),
                        "event_seq": int(e["event_seq"]),
                        "event_time": _iso(e["event_time"]),
                    }
                    for e in corrections
                ],
                "withdrawals": [
                    {
                        "alarm_id": e["alarm_id"],
                        "event_seq": int(e["event_seq"]),
                        "event_time": _iso(e["event_time"]),
                    }
                    for e in withdrawals
                ],
            }
            tmp_dir = os.path.join(self.root, "versions", f".tmp-{version}-{os.getpid()}")
            final_dir = self.version_dir(version)
            os.makedirs(tmp_dir)
            try:
                _write_parquet(os.path.join(tmp_dir, "corrections.parquet"),
                               _events_to_correction_table(corrections))
                _write_parquet(os.path.join(tmp_dir, "withdrawals.parquet"),
                               _events_to_withdrawal_table(withdrawals))
                with open(os.path.join(tmp_dir, "manifest.json"), "w", encoding="utf-8") as fh:
                    json.dump(manifest, fh, ensure_ascii=False, indent=2)
                os.rename(tmp_dir, final_dir)
            finally:
                if os.path.isdir(tmp_dir):
                    for name in os.listdir(tmp_dir):
                        os.remove(os.path.join(tmp_dir, name))
                    os.rmdir(tmp_dir)
            if activate:
                self._set_active(version)

            def refs(rgs: List[int]) -> List[Dict[str, Any]]:
                return [
                    _rg_ref(rg, rg_idc[rg], meta.row_group(rg).num_rows)
                    for rg in rgs
                ]

            return {
                "version": version,
                "parent_version": None,
                "body_read_row_groups": refs(sorted(body_read)),
                "stats_pruned_row_groups": refs([]),
                "versions": self.version_summaries(),
            }


# 进程内单例（main.py 导入）
store = VersionStore(settings.store_root)
