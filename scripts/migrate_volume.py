"""停机卷迁移辅助工具（在容器内或挂载了数据卷的主机上运行）。

子命令
------
  digest   计算当前底表 SHA-256（迁移前在源卷上执行，摘要交给运维留档）
  simulate 模拟停机迁移：原样复制底表（只改 mtime）或错装另一份底表，
           并可选把源卷摘要写成卷内 sidecar base/alarms.parquet.sha256
  status   查看卷的迁移核验状态

典型流程（容器内）
------------------
  # 1) 迁移前：记录源卷底表摘要
  python scripts/migrate_volume.py digest --root /data/store
  # 2) 停机后把备份挂到新卷，原样复制（内容不变、mtime 变化）
  python scripts/migrate_volume.py simulate --root /data/store \
      --source /backup/alarms.parquet --write-sidecar
  # 3) 重启服务；首笔查询/发布会用 sidecar 摘要自动核验，
  #    或在 /docs 调 POST /admin/migration/verify 手工核验
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.storage import VersionStore, sha256_file  # noqa: E402


def _store(root: str) -> VersionStore:
    vs = VersionStore(root)
    vs.ensure_layout()
    return vs


def cmd_digest(args: argparse.Namespace) -> None:
    vs = _store(args.root)
    if not os.path.isfile(vs.base_path):
        raise SystemExit(f"底表不存在：{vs.base_path}")
    digest = sha256_file(vs.base_path)
    print(digest)
    if args.write_sidecar:
        sidecar = vs.guard._digest_sidecar_path
        with open(sidecar, "w", encoding="utf-8") as fh:
            fh.write(f"{digest}  alarms.parquet\n")
        print(f"[ok] 已写出摘要 sidecar：{sidecar}")


def cmd_simulate(args: argparse.Namespace) -> None:
    """模拟停机迁移：用备份副本替换卷内底表。"""
    vs = _store(args.root)
    if not os.path.isfile(args.source):
        raise SystemExit(f"源副本不存在：{args.source}")
    target = vs.base_path
    before = sha256_file(target) if os.path.isfile(target) else None
    shutil.copyfile(args.source, target)
    # copyfile 通常保留源 mtime；显式刷新 mtime 以模拟挂载到新卷后的时间变化
    now = time.time()
    os.utime(target, (now, now))
    after = sha256_file(target)
    print(f"[ok] 已替换底表：{target}")
    print(f"  替换前 SHA-256: {before}")
    print(f"  替换后 SHA-256: {after}")
    print(f"  内容一致：{before == after}")
    if args.write_sidecar:
        digest = args.expected_sha256 or before or after
        sidecar = vs.guard._digest_sidecar_path
        with open(sidecar, "w", encoding="utf-8") as fh:
            fh.write(f"{digest}  alarms.parquet\n")
        print(f"[ok] 已写出摘要 sidecar：{sidecar}（期望摘要 {digest}）")
    elif args.expected_sha256:
        print(f"[hint] 可用环境变量 BASE_EXPECTED_SHA256={args.expected_sha256} "
              "或 POST /admin/migration/verify 核验")


def cmd_status(args: argparse.Namespace) -> None:
    vs = _store(args.root)
    manifests = [vs._read_manifest(name) for name in vs.list_versions()]
    print(json.dumps(vs.guard.startup_check(manifests), ensure_ascii=False, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="停机卷迁移辅助工具")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_digest = sub.add_parser("digest", help="计算底表 SHA-256")
    p_digest.add_argument("--root", required=True)
    p_digest.add_argument("--write-sidecar", action="store_true",
                          help="同时写出 base/alarms.parquet.sha256")
    p_digest.set_defaults(func=cmd_digest)

    p_sim = sub.add_parser("simulate", help="模拟迁移：用备份副本替换卷内底表")
    p_sim.add_argument("--root", required=True)
    p_sim.add_argument("--source", required=True, help="备份底表 Parquet 路径")
    p_sim.add_argument("--expected-sha256", default=None,
                       help="源卷备份摘要（默认取替换前底表哈希）")
    p_sim.add_argument("--write-sidecar", action="store_true",
                       help="把期望摘要写成卷内 sidecar，首笔请求自动核验")
    p_sim.set_defaults(func=cmd_simulate)

    p_status = sub.add_parser("status", help="查看迁移核验状态")
    p_status.add_argument("--root", required=True)
    p_status.set_defaults(func=cmd_status)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
