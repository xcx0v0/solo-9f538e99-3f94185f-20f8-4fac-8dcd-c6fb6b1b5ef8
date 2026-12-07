"""查询语义与行组读取记账。"""
from __future__ import annotations


def test_stats_pruning_unrelated_idc_not_read(client):
    """GZ-C 查询：BJ-A / SH-B 两个行组被统计值裁掉，不读正文。"""
    resp = client.get("/alarms/by-idc/GZ-C")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["version"] == "v1"
    assert [a["alarm_id"] for a in body["alarms"]] == ["AL-3002", "AL-3003"]
    # AL-3001 已撤警
    assert all(a["alarm_id"] != "AL-3001" for a in body["alarms"])

    report = body["read_report"]
    # 行组按机房名字典序：BJ-A=0, GZ-C=1, SH-B=2
    assert [r["row_group"] for r in report["body_read_row_groups"]] == [1]
    assert [r["idc"] for r in report["body_read_row_groups"]] == ["GZ-C"]
    assert [r["row_group"] for r in report["stats_pruned_row_groups"]] == [0, 2]
    assert report["extra_read_row_groups"] == []


def test_correction_move_in_reads_extra_row_group(client):
    """AL-1003 从 BJ-A 更正到 SH-B：SH-B 查询需补读 BJ-A 行组。"""
    resp = client.get("/alarms/by-idc/SH-B")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    ids = [a["alarm_id"] for a in body["alarms"]]
    assert ids == ["AL-1003", "AL-2001", "AL-2002", "AL-2003", "AL-2004"]

    moved = next(a for a in body["alarms"] if a["alarm_id"] == "AL-1003")
    assert moved["idc"] == "SH-B"
    assert moved["base_idc"] == "BJ-A"
    assert moved["source_row_group"] == 0
    assert moved["last_event_kind"] == "correction"
    assert moved["last_event_seq"] == 1

    report = body["read_report"]
    # 命中 SH-B(2)，移入补读 BJ-A(0)；GZ-C(1) 被统计值裁掉
    assert sorted(r["row_group"] for r in report["body_read_row_groups"]) == [0, 2]
    assert [r["row_group"] for r in report["extra_read_row_groups"]] == [0]
    assert [r["row_group"] for r in report["stats_pruned_row_groups"]] == [1]


def test_moved_out_old_row_not_returned(client):
    """AL-1003 移出 BJ-A 后，BJ-A 结果不得再含底表旧行。"""
    resp = client.get("/alarms/by-idc/BJ-A")
    assert resp.status_code == 200
    ids = [a["alarm_id"] for a in resp.json()["alarms"]]
    assert ids == ["AL-1001", "AL-1002", "AL-1004"]
    assert "AL-1003" not in ids


def test_withdrawn_never_returned_even_via_version(client):
    """撤警后任何机房、任何指定版本都不返回该告警。"""
    for idc in ("BJ-A", "SH-B", "GZ-C"):
        resp = client.get(f"/alarms/by-idc/{idc}?version=v1")
        assert all(a["alarm_id"] != "AL-3001" for a in resp.json()["alarms"])


def test_v2_chain_correction_last_wins_and_publish(client):
    """v2：同告警两次更正以最后一次为准；发布后新请求走新版。"""
    pub = client.post("/versions/publish", json={
        "version": "v2",
        "parent_version": "v1",
        "corrections": [
            {"kind": "correction", "alarm_id": "AL-1004", "new_idc": "SH-B",
             "old_idc": "BJ-A", "event_seq": 2,
             "event_time": "2026-12-01T11:01:00+00:00"},
            {"kind": "correction", "alarm_id": "AL-1004", "new_idc": "GZ-C",
             "old_idc": "SH-B", "event_seq": 3,
             "event_time": "2026-12-01T11:02:00+00:00"},
        ],
        "withdrawals": [],
    })
    assert pub.status_code == 201, pub.text
    # 发布只涉及 BJ-A 行组里的 AL-1004 -> 只读行组 0
    assert [r["row_group"] for r in pub.json()["body_read_row_groups"]] == [0]

    resp = client.get("/alarms/by-idc/GZ-C")
    assert resp.json()["version"] == "v2"
    gz_ids = [a["alarm_id"] for a in resp.json()["alarms"]]
    # AL-1004 最终落到 GZ-C；中途 SH-B 不留旧行
    assert "AL-1004" in gz_ids
    sh = client.get("/alarms/by-idc/SH-B").json()
    assert "AL-1004" not in [a["alarm_id"] for a in sh["alarms"]]
    bj = client.get("/alarms/by-idc/BJ-A").json()
    assert "AL-1004" not in [a["alarm_id"] for a in bj["alarms"]]


def test_explicit_old_version_still_queryable_after_new_publish(client):
    """发布 v2 后，显式 version=v1 的查询结果保持不变。"""
    client.post("/versions/publish", json={
        "version": "v2", "parent_version": "v1",
        "corrections": [],
        "withdrawals": [{"kind": "withdrawal", "alarm_id": "AL-2001",
                         "event_seq": 2, "event_time": "2026-12-01T12:00:00+00:00"}],
    })
    v1 = client.get("/alarms/by-idc/SH-B?version=v1").json()
    v2 = client.get("/alarms/by-idc/SH-B").json()
    assert "AL-2001" in [a["alarm_id"] for a in v1["alarms"]]
    assert "AL-2001" not in [a["alarm_id"] for a in v2["alarms"]]
    assert v1["version"] == "v1" and v2["version"] == "v2"


def test_unknown_idc_prunes_everything(client):
    """查询不存在的机房：全部行组统计值裁剪，零正文读取。"""
    resp = client.get("/alarms/by-idc/MARS-X")
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 0 and body["alarms"] == []
    assert body["read_report"]["body_read_row_groups"] == []
    assert len(body["read_report"]["stats_pruned_row_groups"]) == 3


def test_correction_then_withdrawal_excluded_everywhere(client):
    """先更正再撤警：两个机房都不再返回该告警，撤警优先级最高。"""
    pub = client.post("/versions/publish", json={
        "version": "v2", "parent_version": "v1",
        "corrections": [
            {"kind": "correction", "alarm_id": "AL-2002", "new_idc": "GZ-C",
             "old_idc": "SH-B", "event_seq": 2,
             "event_time": "2026-12-01T11:00:00+00:00"},
        ],
        "withdrawals": [
            {"kind": "withdrawal", "alarm_id": "AL-2002", "event_seq": 3,
             "event_time": "2026-12-01T12:00:00+00:00"},
        ],
    })
    assert pub.status_code == 201, pub.text
    for idc in ("BJ-A", "SH-B", "GZ-C"):
        ids = [a["alarm_id"] for a in client.get(f"/alarms/by-idc/{idc}").json()["alarms"]]
        assert "AL-2002" not in ids
