"""发布校验、版本管理与读取失败语义。"""
from __future__ import annotations


def test_duplicate_version_conflict(client):
    resp = client.post("/versions/publish", json={
        "version": "v1", "parent_version": "v1",
        "corrections": [], "withdrawals": [],
    })
    assert resp.status_code == 409


def test_unknown_parent_version(client):
    resp = client.post("/versions/publish", json={
        "version": "v9", "parent_version": "nope",
        "corrections": [], "withdrawals": [],
    })
    assert resp.status_code == 404


def test_increment_unknown_alarm_rejected(client):
    resp = client.post("/versions/publish", json={
        "version": "v2", "parent_version": "v1",
        "corrections": [{"kind": "correction", "alarm_id": "AL-9999",
                         "new_idc": "GZ-C", "event_seq": 2,
                         "event_time": "2026-12-01T12:00:00+00:00"}],
        "withdrawals": [],
    })
    assert resp.status_code == 400
    # 发布失败不得留下半版本，活动版本仍是 v1
    versions = client.get("/versions").json()
    assert versions["active_version"] == "v1"
    assert [v["version"] for v in versions["versions"]] == ["v1"]


def test_event_seq_must_advance(client):
    resp = client.post("/versions/publish", json={
        "version": "v2", "parent_version": "v1",
        "corrections": [],
        "withdrawals": [{"kind": "withdrawal", "alarm_id": "AL-3001",
                         "event_seq": 1, "event_time": "2026-12-01T12:00:00+00:00"}],
    })
    assert resp.status_code == 400


def test_publish_reports_actual_read_row_groups(client):
    """v2 增量全部命中父索引：只读涉及的行组，其余进 pruned 列表。"""
    resp = client.post("/versions/publish", json={
        "version": "v2", "parent_version": "v1",
        "corrections": [
            {"kind": "correction", "alarm_id": "AL-2002", "new_idc": "GZ-C",
             "old_idc": "SH-B", "event_seq": 2,
             "event_time": "2026-12-01T11:00:00+00:00"},
            {"kind": "correction", "alarm_id": "AL-1004", "new_idc": "SH-B",
             "old_idc": "BJ-A", "event_seq": 2,
             "event_time": "2026-12-01T11:01:00+00:00"},
        ],
        "withdrawals": [],
    })
    assert resp.status_code == 201, resp.text
    read = sorted(r["row_group"] for r in resp.json()["body_read_row_groups"])
    pruned = sorted(r["row_group"] for r in resp.json()["stats_pruned_row_groups"])
    # AL-2002 在行组 2(SH-B)，AL-1004 在行组 0(BJ-A)；GZ-C 行组 1 无需读正文
    assert read == [0, 2]
    assert pruned == [1]


def test_read_failure_fails_whole_query(client):
    """注入行组读取失败：整次查询 500，不返回部分结果。"""
    # SH-B 是行组 2
    assert client.post("/admin/faults/inject?row_groups=2").status_code == 200
    resp = client.get("/alarms/by-idc/SH-B")
    assert resp.status_code == 500
    assert "读取失败" in resp.json()["detail"]

    client.delete("/admin/faults")
    ok = client.get("/alarms/by-idc/SH-B")
    assert ok.status_code == 200


def test_read_failure_fails_whole_publish(client):
    """发布过程中正文读取失败：整次发布 500，版本不落地。"""
    client.post("/admin/faults/inject?row_groups=0")
    resp = client.post("/versions/publish", json={
        "version": "v2", "parent_version": "v1",
        "corrections": [{"kind": "correction", "alarm_id": "AL-1004",
                         "new_idc": "GZ-C", "event_seq": 2,
                         "event_time": "2026-12-01T11:00:00+00:00"}],
        "withdrawals": [],
    })
    assert resp.status_code == 500
    assert client.get("/versions").json()["active_version"] == "v1"


def test_slow_read_switch(client):
    r = client.post("/admin/slow-read?enabled=true&seconds=0.01").json()
    assert r["slow_read_enabled"] is True
    assert client.get("/admin/slow-read").json()["slow_read_enabled"] is True
    client.post("/admin/slow-read?enabled=false")
    assert client.get("/admin/slow-read").json()["slow_read_enabled"] is False
