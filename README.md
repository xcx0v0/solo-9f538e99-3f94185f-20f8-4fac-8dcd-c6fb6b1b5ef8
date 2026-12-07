# 机房告警查询 API（FastAPI + PyArrow + Parquet）

值班员按机房查看**尚未解除**的告警。底表是按机房分行组的 Parquet，机房更正与撤警
以增量 Parquet 另存为不可变版本；每个告警号以查询版本里**最后一次变更**为准。

## 一、已实现的功能

### 存储模型
- **底表** `base/alarms.parquet`：一个机房一个行组（写表关闭字典编码，保证 `idc` 列
  min/max 统计值可用于裁剪），列为 `alarm_id, idc, level, occurred_at`。
- **增量另存**：每个版本目录 `versions/vN/` 下两个 Parquet——
  `corrections.parquet`（机房更正）与 `withdrawals.parquet`（撤警），外加
  `manifest.json`（合并后的全量事件、`alarm_id -> 行组` 索引、底表指纹）。
- **版本不可变 + 原子发布**：新版本先写临时目录再 `rename`，最后用 `os.replace`
  原子切换 `ACTIVE` 指针；发布失败不留半版本、活动指针不动。

### 查询语义（`GET /alarms/by-idc/{idc}`）
- 每个告警号以受理版本内 `event_seq` 最大的一次变更为准；
- **撤警**的告警任何机房都不返回；**移出**目标机房后底表旧行不返回；
- 行组统计值（只读页脚）先做机房裁剪，被排除的行组**不读正文**；
- 更正后移入目标机房、但底表行组被统计值裁掉的，按清单索引**额外补读**该行组；
- 任一正文读取失败 → **整次查询 500**，不返回部分结果；
- 响应里分别列出实际读过正文的行组、统计值最终排除的行组、统计命中行组、补读行组。
- `version` 查询参数可指定历史版本；缺省用活动版本。**版本视图在受理时固定**，
  查询进行中发布新版不影响在途请求。

### 发布（`POST /versions/publish`）
- 基于父版本叠加本批次更正/撤警，落盘自包含的新版本目录；
- 校验：父版本存在（404）、版本号不重复（409）、增量告警必须存在于底表（400）、
  同告警事件序号必须严格递增（400）；
- 底表内容校验改为 **SHA-256 内容指纹**（见下节），不再依赖文件修改时间；
- 只为校验增量读取相关底表行组正文（父索引命中的行组），响应同样列出
  `body_read_row_groups` 与 `stats_pruned_row_groups`。

### 停机卷迁移核验（SHA-256 内容指纹）
- **背景修复**：旧实现把 `size + mtime_ns + 行数/行组数/元数据字节` 拼成底表指纹，
  发布时与父版本清单做字符串全等比较。停机迁移数据卷时 Parquet 内容逐字节没变、
  只有文件 mtime 变化，也会被误判成“底表已变化”，拒绝基于旧版发更正。
- 新指纹只含 `sha256=<底表 SHA-256>:rows=...:rgs=...:meta_bytes=...`，清单另存
  `base_sha256` 字段；旧版 mtime 指纹仅用于判断“未迁移旧卷”，不再参与发布校验。
- **状态机**（`GET /admin/migration/status` 查看，落盘在 `MIGRATION_STATE.json`）：
  - `normal`：未检测到迁移（旧卷 mtime 指纹仍匹配，或空库），一切照常；
  - `pending`：检测到卷迁移但未核验，**所有查询/发布返回 503**，不得沿用旧行组索引；
  - `verified`：底表 SHA-256 与源卷备份摘要一致，活动版与历史分支恢复查询、可作父版发布；
  - `failed`：摘要不符（HTTP 422）。换回正确副本/正确摘要后可重试，版号、索引、
    `ACTIVE` 指针全程不改动；摘要缺失或核验中断（IO 错误）也停在 `pending`。
- **期望摘要的三种来源**（优先级：环境变量 `BASE_EXPECTED_SHA256`
  > 卷内 sidecar `base/alarms.parquet.sha256` > `POST /admin/migration/verify`）：
  - 启动时由 FastAPI lifespan 自动核验；
  - 也可由迁移后的**首笔查询/发布**触发（`ensure_verified` 门控自动读取 env/sidecar）；
  - 新格式清单自带 `base_sha256` 时无需运维提供摘要，按内容哈希自动判定。
- 核验通过后状态落盘，重启只需重算一次哈希；日常查询仍按统计值裁剪读行组，
  **不会反复扫描整份底表**（仅发布时做一次 SHA-256 内容校验防真实篡改）。

### 慢读开关与故障注入
- `GET/POST /admin/slow-read`：运行期开关，开启后每个行组正文读取前睡眠 N 秒，
  便于制造“慢读期间发布新版”的时间窗；
- `POST /admin/faults/inject`、`DELETE /admin/faults`：注入/清除指定行组的
  正文读取失败，用于演练“读取失败整次报错”。

## 二、目录结构

```
app/
  config.py        # 环境变量配置（STORE_ROOT / SLOW_READ_* / BASE_EXPECTED_SHA256）
  models.py        # Pydantic 请求/响应模型
  storage.py       # Parquet 读写、行组裁剪、版本库、读取控制器、迁移核验状态机
  main.py          # FastAPI 路由、异常映射、启动核验
scripts/
  generate_sample.py  # 生成底表 + v1，并写出 v2 发布请求样例
  migrate_volume.py   # 卷迁移辅助：digest / simulate / status
tests/             # 29 个 pytest 用例（含 11 个迁移核验用例）
Dockerfile, docker-compose.yml, requirements.txt
```

## 三、启动方式

### Docker Compose（推荐演示路径）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs
```

容器启动时自动生成样例数据（已存在则跳过），lifespan 自动执行一次卷迁移核验，
然后启动 uvicorn。`docker-compose.yml` 里可通过 `BASE_EXPECTED_SHA256` 注入源卷摘要。

### 本地直接运行（本次实测使用）

```bash
pip install -r requirements.txt
python scripts/generate_sample.py --root ./data/store --force
STORE_ROOT=./data/store uvicorn app.main:app --host 127.0.0.1 --port 8000
# 打开 http://127.0.0.1:8000/docs
```

## 四、/docs 演示脚本

### 4.1 常规两版样例（查询语义/行组裁剪/慢读换版）

样例底表 11 条告警、3 个机房行组（BJ-A=行组0，GZ-C=行组1，SH-B=行组2）：

| 版本 | 变更 |
|---|---|
| v1（自动激活） | AL-1003 更正 BJ-A→SH-B；AL-3001 撤警 |
| v2（手动发布，请求体在 `data/store/sample-publish-v2.json`） | AL-2002 更正 SH-B→GZ-C；AL-1004 连续两次更正 BJ-A→SH-B→GZ-C（最后一次为准）；AL-1001 撤警 |

1. `GET /alarms/by-idc/GZ-C`：只行组 1 读正文，行组 0/2 被统计值裁剪；
2. `GET /alarms/by-idc/SH-B`：命中行组 2，补读行组 0（移入的 AL-1003）；
3. `POST /admin/slow-read?enabled=true&seconds=1.2` 打开慢读；
4. 慢读期间 `POST /versions/publish`（用样例 JSON）发布 v2；
5. 在途查询仍返回 v1，发布后的新请求自动走 v2；
6. `GET /alarms/by-idc/BJ-A?version=v1` 显式查历史版本，结果固定不变。

### 4.2 停机卷迁移演示（原样复制 / 错装底表，均从 /docs 操作）

先用辅助脚本模拟迁移（容器内把数据卷挂在 `$STORE_ROOT`）：

```bash
# 迁移前：记录源卷底表 SHA-256，交运维留档
python scripts/migrate_volume.py digest --root "$STORE_ROOT"
# 停机后用备份副本替换卷内底表（内容不变，仅 mtime 变化）；--write-sidecar
# 会把源卷摘要写成 base/alarms.parquet.sha256，首笔请求即可自动核验
python scripts/migrate_volume.py simulate --root "$STORE_ROOT" \
    --source /backup/alarms.parquet --write-sidecar
```

然后在 `/docs` 按顺序操作：

1. `GET /admin/migration/status`：迁移后未核验时为 `pending`（无 sidecar/env 时）；
2. `GET /alarms/by-idc/GZ-C` 与 `POST /versions/publish`：均返回 **503**，
   提示核验通过前不能沿用旧行组索引；`GET /versions` 仍能看到原版号与活动版；
3. **错装底表**：`POST /admin/migration/verify` 传源卷正确摘要 → **422**，状态 `failed`，
   版号/索引/ACTIVE 不动；换回正确副本后可重试；
4. **原样复制**：`POST /admin/migration/verify` 传源卷 SHA-256 → 200，状态 `verified`
   （若已写 sidecar 或配置 `BASE_EXPECTED_SHA256`，启动或首笔请求会自动完成这一步）；
5. 核验后再查 `GET /alarms/by-idc/{idc}`（含 `?version=v1` 历史分支）恢复 200，
   行组裁剪记账与迁移前一致；`POST /versions/publish` 可基于旧父版成功发更正；
6. 重启服务后 `GET /admin/migration/status` 仍是 `verified`（状态落盘 + 启动重算一次哈希）。

## 五、实测结果（2026-12-07，本地 uvicorn + pytest）

- **pytest：29/29 通过**（原 18 个用例零改动全绿，新增 11 个迁移核验用例）。
- **迁移误判修复**：旧格式 mtime 清单的卷，只 `utime` 改 mtime（SHA-256 不变）后，
  启动状态 `pending`、查询/发布均 503；用源卷摘要 `POST /admin/migration/verify`
  通过后，v1 查询结果与行组记账（GZ-C `body_read=[1]`、SH-B `body_read=[0,2]`/`extra=[0]`）
  与迁移前完全一致，基于 v1 发布 v2 返回 201（修复前该路径被误拒 400）。
- **门控与状态保留**：摘要缺失保持 `pending`；错误摘要返回 422 且状态 `failed`，
  `ACTIVE`、版号列表、`alarm_index` 原样保留，failed 不落盘状态文件；
  核验中断（注入读底表 OSError）落 `pending`，恢复后可重试。
- **错装底表**：删掉一条告警的错装副本，源卷摘要核验 422、查询持续 503；
  换回逐字节正确的副本后重试核验通过、查询恢复。
- **重启持久化**：`MIGRATION_STATE.json` 落盘 verified 后重启，启动重算一次哈希即恢复；
  埋点统计确认随后 3 次查询零哈希扫描，仅发布时做 1 次 SHA-256 校验。
- **触发方式**：启动 lifespan、首笔查询/发布（env 与 sidecar 两种摘要来源）、
  管理接口三条路径均实测通过；新格式清单（含 `base_sha256`）迁移后无需运维摘要自动核验。
- **未迁移旧卷**：不动 mtime 的旧卷启动即 `normal`，查询/发布不受影响；
  基于旧格式父版发布的新版本自动带内容哈希。
- **原有语义回归**：机房更正、撤警、链式更正、统计值裁剪、慢读换版、读取失败整次报错、
  并发发布等 18 个原用例全部保持通过。
- `/docs` 与 `/openapi.json` 均 200，11 个接口（新增迁移核验 2 个）全部可见可试。

## 六、待补事项 / 已知限制

1. 本沙箱**没有 Docker daemon**，`docker compose` 仅完成 YAML 静态校验，容器内
   实跑未做；本地 uvicorn 路径（含完整迁移流程）已实测。
2. 增量当前为“每版本全量快照 + 父版本合并”，版本很多时清单会线性变大；可改为
   只存批次差异、查询时沿 parent 链归并。
3. 故障注入、慢读与迁移核验管理接口无鉴权，仅适合内网演示；上线前需加访问控制。
4. 迁移核验以**整份底表文件**的 SHA-256 为准（流式分块哈希，1 MiB/块）；底表本身需要
   重建（行数/行组变化）时不能走迁移核验，需要配套新版本链重建工具，尚未提供。
5. 时间戳统一毫秒精度；如后续接入真实数据源，需要在写表侧补去重与迟到事件策略。
