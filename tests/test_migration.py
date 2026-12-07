"""停机卷迁移核验：SHA-256 内容指纹、门控与恢复。

场景覆盖
--------
1. 迁移只改 mtime：旧逻辑会误拒，核验通过后查询/发布恢复；
2. 核验通过前查询与发布都被 503 拒绝，不沿用旧行组索引；
3. 摘要缺失 -> 503、摘要不符 -> 422(failed)，原版号/索引/ACTIVE 不动；
4. 换回正确副本后可重试核验；
5. 核验状态落盘，“重启”后仍可用，且日常查询不反复全表哈希；
6. 未迁移旧卷（mtime 指纹仍匹配）照常使用；
7. 首笔请求可借 sidecar / 环境变量里的摘要自动触发核验；
8. 新格式 manifest（含 base_sha256）迁移后按内容哈希自动核验。
"""
from __future__ import annotations

import json
import os
import time

import pyarrow.parquet as pq

from app import storage as storage_mod
from app.config import Settings
from app.storage import (
    MIGRATION_FAILED,
    MIGRATION_NORMAL,
    MIGRATION_PENDING,
    MIGRATION_VERIFIED,
    VersionStore,
    write_base_table,
)

from conftest import BASE_ROWS, V1_CORRECTIONS, V1_WITHDRAWALS


def _new_store(root: str, expected_digest: str | None = None) -> VersionStore:
    """换一个全新 VersionStore，模拟进程重启（不保留内存中的核验状态）。"""
    if expected_digest is None:
        return VersionStore(root)
    cfg = Settings(store_root=root, base_expected_sha256=expected_digest)
    return VersionStore(root, cfg)

V2_PAYLOAD_MINIMAL = {
    "version": "v2",
    "parent_version": "v1",
    "corrections": [
        {"kind": "correction", "alarm_id": "AL-2002", "new_idc": "GZ-C",
         "old_idc": "SH-B", "event_seq": 2,
         "event_time": "2026-12-01T11:00:00+00:00"},
        {"kind": "correction", "alarm_id": "AL-1004", "new_idc": "SH-B",
         "old_idc": "BJ-A", "event_seq": 2,
         "event_time": "2026-12-01T11:01:00+00:00"},
    ],
    "withdrawals": [],
}


def _build_legacy_store(path) -> VersionStore:
    """搭一个“迁移前”的旧卷：v1 manifest 只含旧版 mtime 指纹。"""
    root = str(path / "store")
    vs = VersionStore(root)
    vs.ensure_layout()
    write_base_table(vs.base_path, BASE_ROWS)
    vs.bootstrap_v1("v1", V1_CORRECTIONS, V1_WITHDRAWALS)
    # 模拟迁移前生成的旧清单：抹掉内容哈希字段，指纹改回旧版 mtime 格式
    manifest_path = vs._manifest_path("v1")
    with open(manifest_path, "r", encoding="utf-8") as fh:
        manifest = json.load(fh)
    st = os.stat(vs.base_path)
    pf = pq.ParquetFile(vs.base_path)
    manifest.pop("base_sha256", None)
    manifest["base_fingerprint"] = (
        f"size={st.st_size}:mtime_ns={st.st_mtime_ns}:"
        f"rows={pf.metadata.num_rows}:rgs={pf.num_row_groups}:"
        f"meta_bytes={pf.metadata.serialized_size}"
    )
    with open(manifest_path, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=2)
    return vs


def _touch_base_mtime(vs: VersionStore) -> None:
    """模拟停机迁移：Parquet 内容逐字节不变，只更新文件修改时间。"""
    new_time = time.time() + 60
    os.utime(vs.base_path, (new_time, new_time))


def _replace_with_wrong_base(vs: VersionStore) -> None:
    """错装底表：删掉一条告警，内容真的变了（行数/行组结构保持不变）。"""
    import pyarrow as pa
    from app.storage import BASE_SCHEMA

    pf = pq.read_table(vs.base_path)
    rows = [r for r in pf.to_pylist() if r["alarm_id"] != "AL-1002"]
    table = pa.Table.from_pylist(rows, schema=BASE_SCHEMA)
    pq.write_table(table, vs.base_path, use_dictionary=False, compression="snappy")


def _use_client(vs: VersionStore):
    storage_mod.store.root = vs.root
    storage_mod.store.reader.clear_failures()
    storage_mod.store.reader.update_slow(False, 1.5)
    from app.main import app
    from fastapi.testclient import TestClient
    return TestClient(app)


# ---------- 1. 迁移只改 mtime：误判修复 ----------

def test_mtime_only_migration_blocks_until_verified(tmp_path):
    vs = _build_legacy_store(tmp_path)
    original_digest = vs.base_sha256()
    _touch_base_mtime(vs)

    # 启动检查：检测到 mtime 指纹失配 -> pending，且没有可用摘要
    restarted = _new_store(vs.root)
    status = restarted.startup_check()
    assert status["state"] == MIGRATION_PENDING
    assert status["actual_sha256"] == original_digest

    with _use_client(restarted) as client:
        # 核验通过前：查询与发布都被拒绝
        q = client.get("/alarms/by-idc/GZ-C")
        assert q.status_code == 503
        assert "核验" in q.json()["detail"]
        pub = client.post("/versions/publish", json=V2_PAYLOAD_MINIMAL)
        assert pub.status_code == 503

        # 元数据接口仍可用，版号/活动版都还在
        versions = client.get("/versions").json()
        assert versions["active_version"] == "v1"
        assert [v["version"] for v in versions["versions"]] == ["v1"]

        # 用源卷备份摘要核验 -> 通过
        ok = client.post("/admin/migration/verify",
                         json={"expected_sha256": original_digest})
        assert ok.status_code == 200
        assert ok.json()["state"] == MIGRATION_VERIFIED

        # 通过后活动版与历史分支都能查，行组裁剪行为不变
        gz = client.get("/alarms/by-idc/GZ-C")
        assert gz.status_code == 200
        body = gz.json()
        assert body["version"] == "v1"
        assert [a["alarm_id"] for a in body["alarms"]] == ["AL-3002", "AL-3003"]
        assert [r["row_group"] for r in
                body["read_report"]["body_read_row_groups"]] == [1]

        sh = client.get("/alarms/by-idc/SH-B?version=v1")
        ids = [a["alarm_id"] for a in sh.json()["alarms"]]
        assert ids == ["AL-1003", "AL-2001", "AL-2002", "AL-2003", "AL-2004"]

        # 旧版可作为父版继续发布（这正是修复前被 mtime 误拒的路径）
        pub = client.post("/versions/publish", json=V2_PAYLOAD_MINIMAL)
        assert pub.status_code == 201, pub.text
        assert [r["row_group"] for r in
                pub.json()["body_read_row_groups"]] == [0, 2]
        assert client.get("/versions").json()["active_version"] == "v2"


# ---------- 2. 摘要缺失 / 不符 / 中断 ----------

def test_missing_digest_keeps_pending_and_preserves_state(tmp_path):
    vs = _build_legacy_store(tmp_path)
    digest = vs.base_sha256()
    _touch_base_mtime(vs)

    restarted = _new_store(vs.root)
    restarted.startup_check()

    with _use_client(restarted) as client:
        # 空摘要 / 非法格式 -> 400，状态保持 pending
        bad = client.post("/admin/migration/verify", json={"expected_sha256": "not-a-hash"})
        assert bad.status_code == 400
        assert client.get("/admin/migration/status").json()["state"] == MIGRATION_PENDING

        # 摘要不符 -> 422 + failed；版号、索引、ACTIVE 原封不动
        wrong = "a" * 64
        mismatch = client.post("/admin/migration/verify",
                               json={"expected_sha256": wrong})
        assert mismatch.status_code == 422
        status = client.get("/admin/migration/status").json()
        assert status["state"] == MIGRATION_FAILED
        assert status["expected_sha256"] == wrong
        assert status["actual_sha256"] == digest

        # failed 期间数据面继续被拒
        assert client.get("/alarms/by-idc/BJ-A").status_code == 503

        versions = client.get("/versions").json()
        assert versions["active_version"] == "v1"
        manifest = restarted._read_manifest("v1")
        assert manifest["alarm_index"]["AL-1001"] == 0
        assert open(restarted._active_path, encoding="utf-8").read().strip() == "v1"
        # 核验失败不落盘状态文件，避免把 failed 固化到卷里
        assert not os.path.exists(restarted.guard._state_path)


def test_wrong_base_rejected_then_retry_with_correct_copy(tmp_path):
    vs = _build_legacy_store(tmp_path)
    good_digest = vs.base_sha256()
    good_bytes = open(vs.base_path, "rb").read()
    _touch_base_mtime(vs)

    restarted = _new_store(vs.root)
    restarted.startup_check()
    with _use_client(restarted) as client:
        # 错装底表：内容变了，源卷摘要必然核验不过
        _replace_with_wrong_base(restarted)
        mismatch = client.post("/admin/migration/verify",
                               json={"expected_sha256": good_digest})
        assert mismatch.status_code == 422
        assert client.get("/admin/migration/status").json()["state"] == MIGRATION_FAILED

        # 换回正确副本后重试 -> 通过，数据面恢复
        with open(restarted.base_path, "wb") as fh:
            fh.write(good_bytes)
        ok = client.post("/admin/migration/verify",
                         json={"expected_sha256": good_digest})
        assert ok.status_code == 200
        assert ok.json()["state"] == MIGRATION_VERIFIED
        gz = client.get("/alarms/by-idc/GZ-C")
        assert gz.status_code == 200
        assert [a["alarm_id"] for a in gz.json()["alarms"]] == ["AL-3002", "AL-3003"]


def test_interrupted_verification_stays_pending_and_retriable(tmp_path, monkeypatch):
    vs = _build_legacy_store(tmp_path)
    digest = vs.base_sha256()
    _touch_base_mtime(vs)

    restarted = _new_store(vs.root)
    # 启动核验途中读底表报错：不得通过，状态落到 pending
    def boom(_path):
        raise OSError("模拟核验中断：卷暂时不可读")
    monkeypatch.setattr(storage_mod, "sha256_file", boom)
    status = restarted.startup_check()
    assert status["state"] == MIGRATION_PENDING
    assert "中断" in (status["reason"] or "")

    monkeypatch.undo()
    with _use_client(restarted) as client:
        assert client.get("/alarms/by-idc/GZ-C").status_code == 503
        ok = client.post("/admin/migration/verify",
                         json={"expected_sha256": digest})
        assert ok.json()["state"] == MIGRATION_VERIFIED
        assert client.get("/alarms/by-idc/GZ-C").status_code == 200


# ---------- 3. 核验落盘：重启后仍可用，日常不反复哈希 ----------

def test_verified_state_survives_restart_and_does_not_rehash_on_queries(tmp_path, monkeypatch):
    vs = _build_legacy_store(tmp_path)
    digest = vs.base_sha256()
    _touch_base_mtime(vs)

    first = _new_store(vs.root)
    first.startup_check()
    with _use_client(first) as client:
        client.post("/admin/migration/verify", json={"expected_sha256": digest})
    assert os.path.isfile(first.guard._state_path)

    # 模拟重启：全新 store 实例，启动检查重算一次哈希确认卷未再变化
    second = _new_store(vs.root)
    status = second.startup_check()
    assert status["state"] == MIGRATION_VERIFIED
    assert status["expected_sha256"] == digest

    calls = {"n": 0}
    real_hash = storage_mod.sha256_file

    def counting(path):
        calls["n"] += 1
        return real_hash(path)
    monkeypatch.setattr(storage_mod, "sha256_file", counting)

    with _use_client(second) as client:
        # 进入 TestClient 会跑一次 lifespan 启动检查：重算 1 次哈希确认卷未再变化
        assert calls["n"] == 1
        for _ in range(3):
            resp = client.get("/alarms/by-idc/SH-B")
            assert resp.status_code == 200
        # 核验通过后，日常查询不得反复扫描整份底表
        assert calls["n"] == 1
        pub = client.post("/versions/publish", json={
            "version": "v3", "parent_version": "v1",
            "corrections": [{"kind": "correction", "alarm_id": "AL-1002",
                             "new_idc": "SH-B", "event_seq": 2,
                             "event_time": "2026-12-01T12:00:00+00:00"}],
            "withdrawals": [],
        })
        assert pub.status_code == 201, pub.text
    # 发布时再做一次内容哈希校验（真实内容变更防护），查询路径始终零哈希
    assert calls["n"] == 2


# ---------- 4. 未迁移旧卷照常使用 ----------

def test_unmigrated_legacy_volume_works_normally(tmp_path):
    vs = _build_legacy_store(tmp_path)  # 不 touch mtime
    restarted = _new_store(vs.root)
    status = restarted.startup_check()
    assert status["state"] == MIGRATION_NORMAL

    with _use_client(restarted) as client:
        resp = client.get("/alarms/by-idc/BJ-A")
        assert resp.status_code == 200
        pub = client.post("/versions/publish", json=V2_PAYLOAD_MINIMAL)
        assert pub.status_code == 201
        # 基于旧格式父版发布出的新版本带内容哈希
        v2 = restarted._read_manifest("v2")
        assert v2["base_sha256"] == restarted.base_sha256()
        assert v2["base_fingerprint"].startswith("sha256=")


# ---------- 5. 首笔请求触发：sidecar / 环境变量 ----------

def test_first_query_auto_verifies_via_sidecar(tmp_path):
    vs = _build_legacy_store(tmp_path)
    digest = vs.base_sha256()
    _touch_base_mtime(vs)

    restarted = _new_store(vs.root)
    restarted.startup_check()
    assert restarted.guard.state == MIGRATION_PENDING

    # 运维把源卷摘要放到卷内 sidecar（支持 sha256sum 的 “hash  文件名” 风格）
    with open(restarted.guard._digest_sidecar_path, "w", encoding="utf-8") as fh:
        fh.write(f"{digest}  alarms.parquet\n")

    with _use_client(restarted) as client:
        # 首笔查询即自动核验并放行，无需手工调管理接口
        resp = client.get("/alarms/by-idc/GZ-C")
        assert resp.status_code == 200
        assert client.get("/admin/migration/status").json()["state"] == MIGRATION_VERIFIED


def test_first_publish_auto_verifies_via_env_expected_digest(tmp_path, monkeypatch):
    vs = _build_legacy_store(tmp_path)
    digest = vs.base_sha256()
    _touch_base_mtime(vs)

    monkeypatch.setenv("BASE_EXPECTED_SHA256", digest)
    # 模拟新进程：Settings 在进程启动时读取环境变量
    cfg = Settings(store_root=vs.root, base_expected_sha256=digest)
    restarted = VersionStore(vs.root, cfg)
    restarted.startup_check()  # 启动即应自动核验通过
    assert restarted.guard.state == MIGRATION_VERIFIED

    with _use_client(restarted) as client:
        pub = client.post("/versions/publish", json=V2_PAYLOAD_MINIMAL)
        assert pub.status_code == 201


def test_wrong_digest_via_env_blocks_with_failed(tmp_path):
    vs = _build_legacy_store(tmp_path)
    _touch_base_mtime(vs)
    cfg = Settings(store_root=vs.root, base_expected_sha256="f" * 64)

    restarted = VersionStore(vs.root, cfg)
    status = restarted.startup_check()
    assert status["state"] == MIGRATION_FAILED
    with _use_client(restarted) as client:
        assert client.get("/alarms/by-idc/GZ-C").status_code == 503


# ---------- 6. 新格式清单（含 base_sha256）：自动按内容核验 ----------

def test_new_style_manifest_mtime_migration_auto_verified(tmp_path):
    root = str(tmp_path / "store")
    vs = VersionStore(root)
    vs.ensure_layout()
    write_base_table(vs.base_path, BASE_ROWS)
    vs.bootstrap_v1("v1", V1_CORRECTIONS, V1_WITHDRAWALS)
    digest = vs.base_sha256()
    manifest = vs._read_manifest("v1")
    assert manifest["base_sha256"] == digest  # 新清单自带内容哈希

    _touch_base_mtime(vs)  # 迁移只改 mtime
    restarted = _new_store(vs.root)
    status = restarted.startup_check()
    # 无需运维提供摘要：清单里的 SHA-256 就是期望值
    assert status["state"] == MIGRATION_VERIFIED

    with _use_client(restarted) as client:
        assert client.get("/alarms/by-idc/GZ-C").status_code == 200


def test_new_style_manifest_wrong_content_stays_pending(tmp_path):
    root = str(tmp_path / "store")
    vs = VersionStore(root)
    vs.ensure_layout()
    write_base_table(vs.base_path, BASE_ROWS)
    vs.bootstrap_v1("v1", V1_CORRECTIONS, V1_WITHDRAWALS)
    digest = vs.base_sha256()

    _replace_with_wrong_base(vs)  # 错装：内容真的变了
    restarted = _new_store(vs.root)
    status = restarted.startup_check()
    assert status["state"] == MIGRATION_PENDING
    assert status["actual_sha256"] != digest

    with _use_client(restarted) as client:
        assert client.get("/alarms/by-idc/GZ-C").status_code == 503
        # 用源卷备份记录的正确摘要核验错装副本 -> 422，数据面继续拒绝
        resp = client.post("/admin/migration/verify",
                           json={"expected_sha256": digest})
        assert resp.status_code == 422
        assert client.get("/admin/migration/status").json()["state"] == MIGRATION_FAILED
        assert client.get("/alarms/by-idc/GZ-C").status_code == 503


def test_post_verify_tamper_is_caught_by_publish_hash_check(tmp_path):
    """核验通过后底表若被再次替换：发布路径的 SHA-256 校验拦截（内容不可变）。"""
    vs = _build_legacy_store(tmp_path)
    digest = vs.base_sha256()
    _touch_base_mtime(vs)

    restarted = _new_store(vs.root)
    restarted.startup_check()
    with _use_client(restarted) as client:
        ok = client.post("/admin/migration/verify",
                         json={"expected_sha256": digest})
        assert ok.status_code == 200
        assert client.get("/alarms/by-idc/GZ-C").status_code == 200

        # 运行期换成错装副本
        _replace_with_wrong_base(restarted)
        # 发布前的内容哈希校验必须拦截，不能基于被篡改的底表发版
        pub = client.post("/versions/publish", json=V2_PAYLOAD_MINIMAL)
        assert pub.status_code == 400
        assert "底表内容已变化" in pub.json()["detail"]
        # 版本不落地、活动版不动
        assert client.get("/versions").json()["active_version"] == "v1"
