"""测试夹具：在 tmp_path 下构建 3 机房行组底表 + v1。"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.storage import VersionStore, write_base_table

BASE_TIME = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)


def _t(m: int) -> datetime:
    return BASE_TIME + timedelta(minutes=m)


BASE_ROWS = {
    "BJ-A": [
        {"alarm_id": "AL-1001", "idc": "BJ-A", "level": 1, "occurred_at": _t(0)},
        {"alarm_id": "AL-1002", "idc": "BJ-A", "level": 2, "occurred_at": _t(1)},
        {"alarm_id": "AL-1003", "idc": "BJ-A", "level": 3, "occurred_at": _t(2)},
        {"alarm_id": "AL-1004", "idc": "BJ-A", "level": 1, "occurred_at": _t(3)},
    ],
    "SH-B": [
        {"alarm_id": "AL-2001", "idc": "SH-B", "level": 2, "occurred_at": _t(10)},
        {"alarm_id": "AL-2002", "idc": "SH-B", "level": 1, "occurred_at": _t(11)},
        {"alarm_id": "AL-2003", "idc": "SH-B", "level": 3, "occurred_at": _t(12)},
        {"alarm_id": "AL-2004", "idc": "SH-B", "level": 2, "occurred_at": _t(13)},
    ],
    "GZ-C": [
        {"alarm_id": "AL-3001", "idc": "GZ-C", "level": 1, "occurred_at": _t(20)},
        {"alarm_id": "AL-3002", "idc": "GZ-C", "level": 2, "occurred_at": _t(21)},
        {"alarm_id": "AL-3003", "idc": "GZ-C", "level": 3, "occurred_at": _t(22)},
    ],
}

V1_CORRECTIONS = [
    {"alarm_id": "AL-1003", "new_idc": "SH-B", "old_idc": "BJ-A",
     "event_seq": 1, "event_time": _t(60)},
]
V1_WITHDRAWALS = [
    {"alarm_id": "AL-3001", "event_seq": 1, "event_time": _t(61)},
]


def _iso(m: int) -> str:
    return _t(m).isoformat()


V2_PAYLOAD = {
    "version": "v2",
    "parent_version": "v1",
    "corrections": [
        {"kind": "correction", "alarm_id": "AL-2002", "new_idc": "GZ-C",
         "old_idc": "SH-B", "event_seq": 2, "event_time": _iso(120)},
        {"kind": "correction", "alarm_id": "AL-1004", "new_idc": "SH-B",
         "old_idc": "BJ-A", "event_seq": 2, "event_time": _iso(121)},
        {"kind": "correction", "alarm_id": "AL-1004", "new_idc": "GZ-C",
         "old_idc": "SH-B", "event_seq": 3, "event_time": _iso(122)},
    ],
    "withdrawals": [
        {"kind": "withdrawal", "alarm_id": "AL-1001",
         "event_seq": 2, "event_time": _iso(123)},
    ],
}


@pytest.fixture()
def store(tmp_path):
    root = str(tmp_path / "store")
    vs = VersionStore(root)
    vs.ensure_layout()
    write_base_table(vs.base_path, BASE_ROWS)
    vs.bootstrap_v1("v1", V1_CORRECTIONS, V1_WITHDRAWALS)
    return vs


@pytest.fixture()
def client(store):
    # 让应用单例指向临时库
    from app import storage as storage_mod
    storage_mod.store.root = store.root
    storage_mod.store.reader.clear_failures()
    storage_mod.store.reader.update_slow(False, 1.5)
    with TestClient(app) as c:
        yield c
