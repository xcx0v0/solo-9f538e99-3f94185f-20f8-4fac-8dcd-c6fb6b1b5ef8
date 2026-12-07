"""FastAPI 入口。

启动后访问 /docs 可直接演示：
  1. GET /alarms/by-idc/{idc        按机房查未解除告警（带行组读取记账）
  2. POST /admin/slow-read           打开慢读开关
  3. 慢读期间 POST /versions/publish 发布新版（在途请求沿用受理时版本）
  4. GET /versions                   查看版本与当前活动版本
  5. GET  /admin/migration/status    查看停机卷迁移核验状态
  6. POST /admin/migration/verify    用源卷底表 SHA-256 核验迁移后的卷
"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import List, Optional

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse

from .models import (
    ActiveVersionResponse,
    MigrationStatusResponse,
    PublishRequest,
    PublishResponse,
    QueryResponse,
    SlowReadResponse,
    VerifyRequest,
)
from .storage import (
    InvalidIncrementError,
    MigrationDigestMismatchError,
    MigrationNotVerifiedError,
    StoreError,
    VersionConflictError,
    VersionNotFoundError,
    store,
)

logger = logging.getLogger("idc-alert-query")
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # 启动时做卷迁移核验：未迁移旧卷 -> normal；检测到迁移且能拿到摘要则自动核验，
    # 否则落到 pending，由首笔查询/发布或 POST /admin/verify 完成核验。
    try:
        status = store.startup_check()
        logger.info("启动迁移核验状态：%s（%s）", status["state"], status.get("reason") or "")
    except Exception as exc:  # 核验中断不能让服务起不来：落到 pending 等重试
        logger.exception("启动迁移核验中断：%s", exc)
        store.guard.mark_interrupted(str(exc))
    yield


app = FastAPI(
    title="机房告警查询 API",
    version="1.1.0",
    description=(
        "Parquet 底表按机房分行组；机房更正与撤警以增量 Parquet 另存为不可变版本。"
        "每个告警号以查询版本里最后一次变更为准；统计值排除的行组不读正文，"
        "正文读取失败则整次报错。停机迁移卷后以源卷底表 SHA-256 核验，"
        "核验通过前拒绝沿用旧行组索引查询/发布。"
    ),
    lifespan=lifespan,
)


@app.exception_handler(StoreError)
async def store_error_handler(_request, exc: StoreError):
    if isinstance(exc, VersionNotFoundError):
        code = 404
    elif isinstance(exc, VersionConflictError):
        code = 409
    elif isinstance(exc, MigrationDigestMismatchError):
        code = 422
    elif isinstance(exc, MigrationNotVerifiedError):
        code = 503
    elif isinstance(exc, InvalidIncrementError):
        code = 400
    else:
        code = 500
    return JSONResponse(status_code=code, content={"detail": str(exc)})


@app.get("/", tags=["meta"])
def root():
    return {
        "service": "idc-alert-query",
        "docs": "/docs",
        "store_root": store.root,
        "active_version": store.get_active_version_name(),
        "slow_read_enabled": store.reader.slow_enabled,
        "migration_state": store.guard.state,
    }


@app.get("/health", tags=["meta"])
def health():
    return {
        "status": "ok",
        "active_version": store.get_active_version_name(),
        "migration_state": store.guard.state,
    }


@app.get(
    "/alarms/by-idc/{idc}",
    response_model=QueryResponse,
    tags=["query"],
    summary="按机房查询尚未解除的告警",
)
def query_by_idc(
    idc: str,
    version: Optional[str] = Query(
        default=None, description="指定查询版本；缺省用当前活动版本。受理后即固定，不受后续发布影响。"
    ),
):
    view = store.get_view(version)  # 受理时固定版本视图
    return view.query_idc(idc)


@app.get(
    "/versions",
    response_model=ActiveVersionResponse,
    tags=["version"],
    summary="查看全部版本与活动版本",
)
def list_versions():
    return {
        "active_version": store.get_active_version_name(),
        "versions": store.version_summaries(),
    }


@app.post(
    "/versions/publish",
    response_model=PublishResponse,
    status_code=201,
    tags=["version"],
    summary="发布新版本（机房更正 / 撤警增量）",
)
def publish_version(req: PublishRequest):
    corrections = [e.model_dump() for e in req.corrections]
    withdrawals = [e.model_dump() for e in req.withdrawals]
    return store.publish(
        req.version,
        req.parent_version,
        corrections,
        withdrawals,
    )


@app.get("/admin/slow-read", response_model=SlowReadResponse, tags=["admin"], summary="查看慢读开关")
def get_slow_read():
    return {
        "slow_read_enabled": store.reader.slow_enabled,
        "slow_read_seconds": store.reader.slow_seconds,
    }


@app.post("/admin/slow-read", response_model=SlowReadResponse, tags=["admin"], summary="切换慢读开关")
def set_slow_read(
    enabled: Optional[bool] = Query(default=None, description="true/false；缺省不改"),
    seconds: Optional[float] = Query(default=None, ge=0, description="每个行组正文读取前睡眠秒数"),
):
    on, secs = store.reader.update_slow(enabled, seconds)
    return {"slow_read_enabled": on, "slow_read_seconds": secs}


@app.post("/admin/faults/inject", tags=["admin"], summary="故障注入：指定底表行组正文读取失败")
def inject_fault(row_groups: List[int] = Query(..., description="要注入故障的底表行组号")):
    store.reader.inject_failure(row_groups)
    return {"injected": sorted(set(row_groups))}


@app.delete("/admin/faults", tags=["admin"], summary="清除全部故障注入")
def clear_faults():
    store.reader.clear_failures()
    return {"cleared": True}


@app.get(
    "/admin/migration/status",
    response_model=MigrationStatusResponse,
    tags=["migration"],
    summary="查看卷迁移核验状态（normal/pending/verified/failed）",
)
def migration_status():
    return store.guard.status()


@app.post(
    "/admin/migration/verify",
    response_model=MigrationStatusResponse,
    tags=["migration"],
    summary="用源卷备份的底表 SHA-256 核验迁移后的底表",
)
def verify_migrated_volume(req: VerifyRequest):
    # 摘要不符 -> 422 且状态 failed；通过 -> verified 并落盘，查询/发布随即恢复
    return store.guard.verify(req.expected_sha256)
