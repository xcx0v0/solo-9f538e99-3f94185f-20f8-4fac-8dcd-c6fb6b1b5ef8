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


settings = Settings()
