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
- 只为校验增量读取相关底表行组正文（父索引命中的行组），响应同样列出
  `body_read_row_groups` 与 `stats_pruned_row_groups`。

### 慢读开关与故障注入
- `GET/POST /admin/slow-read`：运行期开关，开启后每个行组正文读取前睡眠 N 秒，
  便于制造“慢读期间发布新版”的时间窗；
- `POST /admin/faults/inject`、`DELETE /admin/faults`：注入/清除指定行组的
  正文读取失败，用于演练“读取失败整次报错”。

## 二、目录结构

```
app/
  config.py        # 环境变量配置（STORE_ROOT / SLOW_READ_*）
  models.py        # Pydantic 请求/响应模型
  storage.py       # Parquet 读写、行组裁剪、版本库、读取控制器
  main.py          # FastAPI 路由与异常映射
scripts/
  generate_sample.py  # 生成底表 + v1，并写出 v2 发布请求样例
tests/             # 18 个 pytest 用例
Dockerfile, docker-compose.yml, requirements.txt
```

## 三、启动方式

### Docker Compose（推荐演示路径）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs
```

容器启动时自动生成样例数据（已存在则跳过），然后启动 uvicorn。

### 本地直接运行（本次实测使用）

```bash
pip install -r requirements.txt
python scripts/generate_sample.py --root ./data/store --force
STORE_ROOT=./data/store uvicorn app.main:app --host 127.0.0.1 --port 8000
# 打开 http://127.0.0.1:8000/docs
```

## 四、/docs 演示脚本（两版样例）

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

## 五、实测结果（2026-12-07，本地 uvicorn + pytest）

- **pytest：18/18 通过**（查询语义、行组裁剪、发布校验、读取失败、慢读换版、并发发布）。
- **机房更正**：v1 查 SH-B 返回 5 条，含移入的 AL-1003（`base_idc=BJ-A`，
  来源行组 0）；BJ-A 不再返回 AL-1003 旧行；读取记账 `body_read=[0,2]`、
  `extra=[0]`、`pruned=[1]`。
- **撤警**：AL-3001 在 v1 各机房查询中均不出现；v2 撤 AL-1001 后 BJ-A 仅剩 AL-1002。
- **链式更正**：AL-1004 两次更正后仅出现在 v2 的 GZ-C（seq=3），BJ-A/SH-B 均无旧行。
- **统计值裁剪**：GZ-C 查询只读行组 1；不存在的机房查询零正文读取、返回 0 条。
- **慢读期间换版**：开启 1.2s/行组慢读，在途 SH-B 查询受理于 v1，期间成功发布 v2，
  在途响应 `version=v1` 且 5 条齐全；发布后的新请求 `version=v2`、4 条（AL-2002 已移走）。
- **读取失败**：注入行组 2 故障后查询返回 HTTP 500 且无部分数据；发布期读取失败同样
  整次 500、版本不落地；清除故障后恢复 200。
- **发布校验**：重复版本 409、未知告警 400、序号倒退 400、未知父版本 404。
- **发布记账**：v2 增量只涉及行组 0/2，发布响应 `body_read=[0,2]`、`pruned=[1]`。
- `/docs` 与 `/openapi.json` 均 200，9 个接口全部可见可试。

## 六、待补事项 / 已知限制

1. 本沙箱**没有 Docker daemon**，`docker compose` 仅完成 YAML 静态校验，未做容器内
   实跑；本地 uvicorn 路径已完整实测。
2. 增量当前为“每版本全量快照 + 父版本合并”，版本很多时清单会线性变大；可改为
   只存批次差异、查询时沿 parent 链归并。
3. 故障注入与慢读管理接口无鉴权，仅适合内网演示；上线前需加访问控制。
4. 底表按设计不可变（发布时校验指纹）；底表重建需要配套新版本链迁移工具，尚未提供。
5. 时间戳统一毫秒精度；如后续接入真实数据源，需要在写表侧补去重与迟到事件策略。
