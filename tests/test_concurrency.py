"""慢读期间发布新版：在途查询沿用受理时的版本。"""
from __future__ import annotations

import threading
import time

from fastapi.testclient import TestClient

from app.main import app


def test_inflight_query_pinned_to_accepted_version(client):
    # 0.05s/行组，SH-B 查询读 2 个行组（命中 + 移入补读），约 0.1s 窗口
    client.post("/admin/slow-read?enabled=true&seconds=0.05")

    result = {}

    def worker():
        # 每个线程独立 TestClient，复用同一进程内的 store 单例
        local = TestClient(app)
        result["resp"] = local.get("/alarms/by-idc/SH-B").json()

    t = threading.Thread(target=worker)
    t.start()
    time.sleep(0.03)  # 等查询已受理并固定 v1 视图

    # 查询进行中发布 v2：撤掉 SH-B 的 AL-2001
    pub = client.post("/versions/publish", json={
        "version": "v2", "parent_version": "v1",
        "corrections": [],
        "withdrawals": [{"kind": "withdrawal", "alarm_id": "AL-2001",
                         "event_seq": 2,
                         "event_time": "2026-12-01T12:00:00+00:00"}],
    })
    assert pub.status_code == 201, pub.text
    t.join(timeout=10)

    inflight = result["resp"]
    # 在途请求受理于 v1，必须仍返回 v1 结果（含 AL-2001）
    assert inflight["version"] == "v1"
    assert "AL-2001" in [a["alarm_id"] for a in inflight["alarms"]]

    # 发布成功后的新请求走 v2，AL-2001 已撤警
    after = client.get("/alarms/by-idc/SH-B").json()
    assert after["version"] == "v2"
    assert "AL-2001" not in [a["alarm_id"] for a in after["alarms"]]

    client.post("/admin/slow-read?enabled=false")


def test_concurrent_publish_same_version_one_wins(client):
    barrier = threading.Barrier(2)
    outcomes = []

    def publish():
        local = TestClient(app)
        barrier.wait()
        r = local.post("/versions/publish", json={
            "version": "v2", "parent_version": "v1",
            "corrections": [],
            "withdrawals": [{"kind": "withdrawal", "alarm_id": "AL-1002",
                             "event_seq": 2,
                             "event_time": "2026-12-01T12:00:00+00:00"}],
        })
        outcomes.append(r.status_code)

    threads = [threading.Thread(target=publish) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    assert sorted(outcomes) == [201, 409]
