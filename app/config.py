"""运行期配置。全部环境变量均带默认值，Docker Compose 里可覆盖。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    # 版本库根目录（底表、各版本目录、活动版本指针都在其下）
    store_root: str = os.environ.get("STORE_ROOT", "/data/store")
    # 慢读开关：为 true 时，每次“正文读取”前先睡眠 slow_read_seconds 秒
    slow_read_enabled: bool = _env_bool("SLOW_READ_ENABLED", False)
    # 每个行组正文读取前的睡眠秒数
    slow_read_seconds: float = float(os.environ.get("SLOW_READ_SECONDS", "1.5"))
    # 停机迁移卷后，运维记录的源卷底表 SHA-256（十六进制）。
    # 启动核验/首笔查询或发布触发核验时作为期望值；也可改用卷内 sidecar
    # （<root>/base/alarms.parquet.sha256）或 POST /admin/verify 提供。
    base_expected_sha256: str = os.environ.get("BASE_EXPECTED_SHA256", "").strip().lower()


settings = Settings()
