"""生成两版样例数据。

底表（base/alarms.parquet，按机房 3 个行组）：
  BJ-A: AL-1001 AL-1002 AL-1003 AL-1004
  SH-B: AL-2001 AL-2002 AL-2003 AL-2004
  GZ-C: AL-3001 AL-3002 AL-3003

v1（发布后激活）：
  AL-1003 更正 BJ-A -> SH-B（跨机房移入）
  AL-3001 撤警
v2（在 v1 之上，演示用，默认不自动发布；用 POST /versions/publish 发布）：
  AL-2002 更正 SH-B -> GZ-C
  AL-1004 更正 BJ-A -> SH-B，再更正 SH-B -> GZ-C（同一告警两次更正，最后一次为准）
  AL-1001 撤警
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from datetime import datetime, timedelta, timezone

# 允许 `python scripts/generate_sample.py` 直接运行
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import settings  # noqa: E402
from app.storage import VersionStore, write_base_table  # noqa: E402

BASE_TIME = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)


def _t(minutes: int) -> datetime:
    return BASE_TIME + timedelta(minutes=minutes)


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

# v2 请求体样例（也写到 store/sample-publish-v2.json，供 /docs 演示直接复制）
V2_PAYLOAD = {
    "version": "v2",
    "parent_version": "v1",
    "corrections": [
        {"kind": "correction", "alarm_id": "AL-2002", "new_idc": "GZ-C",
         "old_idc": "SH-B", "event_seq": 2, "event_time": _t(120).isoformat()},
        {"kind": "correction", "alarm_id": "AL-1004", "new_idc": "SH-B",
         "old_idc": "BJ-A", "event_seq": 2, "event_time": _t(121).isoformat()},
        {"kind": "correction", "alarm_id": "AL-1004", "new_idc": "GZ-C",
         "old_idc": "SH-B", "event_seq": 3, "event_time": _t(122).isoformat()},
    ],
    "withdrawals": [
        {"kind": "withdrawal", "alarm_id": "AL-1001",
         "event_seq": 2, "event_time": _t(123).isoformat()},
    ],
}


def main() -> None:
    parser = argparse.ArgumentParser(description="生成告警查询两版样例数据")
    parser.add_argument("--root", default=settings.store_root, help="存储根目录")
    parser.add_argument("--force", action="store_true", help="已存在则清空重建")
    args = parser.parse_args()

    root = os.path.abspath(args.root)
    if os.path.isdir(root) and os.listdir(root) and args.force:
        shutil.rmtree(root)
    os.makedirs(root, exist_ok=True)

    vs = VersionStore(root)
    vs.ensure_layout()

    if vs.base_exists():
        print(f"[skip] 底表已存在：{vs.base_path}（--force 可重建）")
    else:
        write_base_table(vs.base_path, BASE_ROWS)
        print(f"[ok] 底表已写出：{vs.base_path}（{len(BASE_ROWS)} 个机房行组）")

    if "v1" in vs.list_versions():
        print("[skip] v1 已存在")
    else:
        result = vs.bootstrap_v1("v1", V1_CORRECTIONS, V1_WITHDRAWALS)
        print(f"[ok] v1 已发布并激活；发布时读正文行组："
              f"{[r['row_group'] for r in result['body_read_row_groups']]}")

    payload_path = os.path.join(root, "sample-publish-v2.json")
    with open(payload_path, "w", encoding="utf-8") as fh:
        json.dump(V2_PAYLOAD, fh, ensure_ascii=False, indent=2)
    print(f"[ok] v2 发布请求样例：{payload_path}")
    print(f"[ok] ACTIVE={vs.get_active_version_name()}，存储根目录：{root}")


if __name__ == "__main__":
    main()
