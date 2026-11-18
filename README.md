# 制品目录历史查询 + 切流部署回执核对

发布值班工程师追查“误上线时制品目录实际指向哪个版本”的历史查询与回执核对系统。
源 PostgreSQL 中的制品目录（制品编号 / 服务名 / 版本 / SHA-256）与部署回执
（唯一部署号 / 制品编号 / 实际 SHA-256）通过**一致基线 + 逻辑复制**被完整
捕获到本地 SQLite 仅增日志，可按任意已捕获提交点回看整张目录，并按**回执提交
时刻的目录**冻结核对结论（匹配 / 摘要不符 / 编号不存在），支持删除后编号重用、
多行事务整体可见、同号重试幂等、异内容冲突。

## 1. 架构与正确性设计

```
PostgreSQL 源库 (artifacts 固定四列 + deployment_receipts 回执表)
   │  ① 建逻辑复制槽 test_decoding + pg_export_snapshot 导出一致性快照
   │  ② 另开连接 SET TRANSACTION SNAPSHOT 复用快照做整表基线
   │  ③ 从槽 LSN 持续消费逻辑变更流（目录变更与回执共用同一提交顺序）
   ▼
捕获工作线程（FastAPI 进程内 daemon thread）
   │  每个源事务：先整体写 SQLite（行变更 + 回执 + 冻结结论 + 提交点同一事务）
   │              落盘成功后才 send_feedback 推进源端槽位
   ▼
SQLite 历史库（WAL，仅增不改）  ←→  FastAPI 网页 / JSON API
```

### 关键不变量

| 需求 | 实现方式 |
| --- | --- |
| 一致基线，普通 SQL 不中断 | 建槽与 `pg_export_snapshot()` 在同一事务完成；基线用 `SET TRANSACTION SNAPSHOT` 读一致性快照，源库无需停机、普通读写照常提交 |
| 基线前开始、基线后提交的事务不漏 | 该事务对导出快照不可见（不进基线），但其提交记录的 LSN 晚于槽起始 LSN，必然出现在逻辑流中被补捕获（自测第 2 组确定性验证） |
| 多行事务整体可见 | 一个源事务的全部行变更与提交点在**同一个 SQLite 事务**落盘，不存在半条事务 |
| 删除后重用编号保留旧历史 | `artifact_history` 仅追加，每行带 `change_type` 与提交点；按编号取“最后一条 ≤ 查询点”的记录重建目录，DELETE 与后续 INSERT 各自留痕 |
| 源断连 / 强杀重启后续接 | 复制槽持久化在源库；应用重启从槽位重放，SQLite 以源事务 xid 为主键幂等去重；断线自动指数/固定退避重连 |
| 不确认尚未落盘的更改 | 严格“先 SQLite commit，后 `send_feedback(flush_lsn=...)`”；keepalive 与无关消息一律不回送反馈。自测断言槽 `confirmed_flush_lsn` 永不超前已落盘提交点 |
| 初始化未完成不开放历史 | 状态机 `INITIALIZING → STREAMING / ERROR`；未到 STREAMING 时 `/api/points`、`/api/directory`、`/api/history/*` 一律 503 |
| 固定结构的增改删 | 网页/API 只接受 `insert/update/delete` 三类操作，pydantic 判别联合按 `op` 分流，仅四列，sha256 强制 64 位十六进制；无任何 DDL/任意 SQL 通道 |

### SQLite 表结构（`/data/history.db`）

- `capture_state`：阶段、槽名、基线 LSN、最近提交点/消息 LSN、错误信息。
- `txns`：源事务 xid（主键）、提交 LSN、提交时间。
- `artifact_history`：仅增变更链（BASELINE/INSERT/UPDATE/DELETE），带 xid、
  提交 LSN 与数值化 LSN，支持按提交点过滤与编号重建。
- `receipt_history`：部署回执仅增留痕，每行带落盘当刻冻结的核对结论。
- `receipt_status`：回执当前状态，**只 INSERT 不 UPDATE**，结论冻结后
  任何后续换版都不可改写；`deployment_no` 主键保证同号至多一条。

### 部署回执核对的正确性设计

```
网页 POST /api/receipts（部署号 + 制品编号 + 实际 SHA-256）
   │  ① 在源 PostgreSQL 事务内写入 deployment_receipts 并提交
   │     —— 响应丢失/捕获断线/应用重启，源库记录都在，不会漏记
   │  ② 同一条逻辑复制流把该回执随源事务按提交顺序捕获
   │  ③ 在落盘的同一 SQLite 事务内，按“回执提交时刻的目录”计算结论并冻结
   ▼
receipt_status（MATCH / MISMATCH / NOT_FOUND，不可变）
```

| 需求 | 实现方式 |
| --- | --- |
| 按回执与目录事务的提交顺序判定 | 回执与目录变更共用同一复制流与 `txns` 提交点，按源 LSN 严格排序；结论在捕获该回执的同一 SQLite 事务里、本事务目录变更已写后计算 |
| 只用回执提交时刻的目录，不提前判定 | 评估谓词取该编号“截至本提交点（含同一源事务）”的最后一条变更；回执提交之后才发生的换版 LSN 更大、永远不可见。已提交但本地未捕获到该提交点时一律 `PENDING` |
| 匹配 / 摘要不符 / 编号不存在 | 无记录或最后一条为 DELETE → `NOT_FOUND`；SHA-256 归一为小写比较，相等 → `MATCH`，否则 `MISMATCH` |
| 同号同内容重试返回原状态 | 源库先按主键查已有行：内容一致则不新增、返回原回执（`inserted=false`）与已冻结结论；并发重复提交由源库主键兜底，源库恰好一行 |
| 同号异内容冲突 | 返回 `409` 并回显已存在内容；旧行与旧结论均不被改写 |
| 响应丢失/断线/重启不漏不重 | 回执先落源库再走复制流；本地按 xid 幂等去重，`receipt_status` 只增不改；宕机期间提交的回执重启后由槽位重放补捕获，结论只生成一次 |
| 后续换版不改写旧结论 | 结论行只 INSERT 不 UPDATE，并冗余当时目录快照（`directory_at_submission`）；新回执按自己的提交时刻重新判定 |
| 初始化窗口不录入 | 复制槽建立前提交的回执不会进入逻辑流，因此 phase≠STREAMING 时录入接口直接 503，从源头杜绝漏判 |

### 回执状态机

| 状态 | 含义 |
| --- | --- |
| `PENDING` | 回执已在源库提交，但本地尚未捕获到其提交点；不按当前目录提前判定 |
| `MATCH` | 提交时刻目录中该编号存在，且 SHA-256 与实际一致（十六进制大小写不敏感） |
| `MISMATCH` | 编号存在，但 SHA-256 与提交时刻目录不符 |
| `NOT_FOUND` | 提交时刻目录中该编号不存在（含已删除后未重建） |

## 2. 用 Docker Compose 启动（交付方式）

```bash
docker compose up --build
# 网页：http://localhost:8000/
# 源 PostgreSQL：localhost:5432（user/pass/db = postgres/postgres/postgres）
```

- `postgres` 服务：`postgres:16-bookworm`，已开启 `wal_level=logical`，
  命名卷 `pgdata` 持久化；首次启动自动执行 `init/01_schema.sql`
  幂等建表并播种 3 行示例数据。
- `app` 服务：本仓库构建的 Python 3.12 镜像，命名卷 `historydata`
  挂载到 `/data` 持久化 SQLite；`restart: unless-stopped`，源库健康检查
  通过后才启动。
- 两侧均为命名卷，`docker compose down` 不丢数据，`down -v` 才清空。

## 3. 网页功能（单页应用，无前端构建）

1. **捕获进度**：阶段徽章、复制槽、基线/最近提交 LSN、已捕获事务数、
   历史行数、已核对回执数、最近错误，3 秒自动刷新。
2. **成组修改源目录**：动态增删 insert/update/delete 行，整组在一个源事务
   提交；任一操作失败整组回滚。
3. **录入部署回执**：唯一部署号 + 制品编号 + 实际 SHA-256；同号同内容重试
   返回原状态，异内容提示冲突；已提交未捕获显示 `PENDING` 待核对。
4. **回执与核对状态**：四种状态徽章、按状态汇总、每条回执的提交点 LSN/xid
   与**回执提交时刻目录快照**，2 秒自动刷新。
5. **提交点回看**：列出 BASELINE 与每个源事务提交点（LSN、xid、时间、
   目录变更行数、回执数），点击任一行即查看该时刻整张目录。
6. **单编号完整历史**：含 BASELINE/INSERT/UPDATE/DELETE 全链，
   直观验证“删除后重用编号，旧历史保留”。

## 4. HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/progress` | 捕获状态与进度（初始化期也可用） |
| GET | `/api/source/artifacts` | 源库当前目录 |
| POST | `/api/source/operations` | 成组增改删，单源事务，失败整组回滚 |
| POST | `/api/receipts` | 录入部署回执；202=待核对，200=已冻结（`inserted=false` 表示幂等重试），409=同号异内容冲突，503=初始化未完成 |
| GET | `/api/receipts` | 回执与核对状态一览（含 PENDING 与状态汇总） |
| GET | `/api/receipts/{deployment_no}` | 单回执冻结结论与提交时刻目录快照；不存在 404 |
| GET | `/api/points` | 全部可查询提交点（未就绪时 503） |
| GET | `/api/directory?point=0/16B3748` | 该提交点（含）的整目录 |
| GET | `/api/history/{artifact_no}` | 单编号完整变更链 |

回执请求示例：

```bash
# 首次录入（捕获未追上时返回 202 + PENDING）
curl -X POST localhost:8000/api/receipts -H 'Content-Type: application/json' -d '{
  "deployment_no": "DEP-2026-0001",
  "artifact_no": 1001,
  "actual_sha256": "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"
}'
# 同号同内容重试 -> 200，inserted=false，status 为原冻结结论
# 同号异内容     -> 409，detail.existing 回显已存在回执
curl localhost:8000/api/receipts/DEP-2026-0001
```

源库目录操作示例：

```bash
curl -X POST localhost:8000/api/source/operations -H 'Content-Type: application/json' -d '{
  "operations": [
    {"op":"insert","artifact_no":1004,"service_name":"cart-svc","version":"3.1.0",
     "sha256":"abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234"},
    {"op":"delete","artifact_no":1003}
  ]}'
curl 'localhost:8000/api/directory?point=0/16B3748'
```

## 5. 自测

### 5.1 解析器单元测试

```bash
python3 -m unittest tests.test_decoder -v
```

覆盖 BEGIN/COMMIT、带空格与转义引号的值、DELETE 仅主键、回执表解析、
其他表/DDL 忽略。

### 5.2 端到端自测

`tests/selftest.sh` 与 `tests/test_receipts.sh` 在本机自动拉起一个便携
PostgreSQL（不依赖 Docker）、启停应用并完成全链路验证：

```bash
# 可选：指定本机 PostgreSQL 二进制位置与 Python（需含 requirements.txt 依赖）
export PGBIN=/path/to/postgresql/bin PGCLIENT=/path/to/client/bin
export PYBIN=/path/to/venv/bin/python
bash tests/selftest.sh        # 捕获链路 30 项断言
bash tests/test_receipts.sh   # 回执核对 58 项断言
```

`selftest.sh` 覆盖场景：

1. 初始化窗口历史接口 503，完成后 STREAMING 与基线目录正确；
2. **跨基线事务**：通过应用内置测试钩子
   （`TEST_INFLIGHT_ARTIFACT_NO` 环境变量，默认关闭）确定性构造
   “基线快照点之后打开、基线落盘之后提交”的事务，断言不进基线、
   不被遗漏、在其提交点可见；
3. 多行事务只产生一个提交点、同事务插入/删除同时生效；
4. 删除后重用编号，旧历史链完整（BASELINE,DELETE,INSERT）；
5. 失败整组回滚、非法 sha256/非法 LSN 参数校验；
6. `kill -9` 强杀应用后重启：事务数不重复、最后更新仍在、
   槽 `confirmed_flush_lsn` 不超前已落盘 LSN、续接后新变更继续捕获；
7. 源 PostgreSQL 重启后应用自动重连恢复 STREAMING，恢复后变更不丢；
8. SQLite 与 PostgreSQL 数据目录均落盘持久化。

最近一次结果：**30 passed / 0 failed**。

`test_receipts.sh` 覆盖场景：

1. 初始化窗口录入回执 503 且不污染源库（防止复制槽建立前的回执漏判）；
2. 已提交未捕获 → `PENDING`（202），单查/列表均不按当前目录提前判定；
3. 捕获追上后冻结 MATCH，并附回执提交时刻目录快照；
4. 摘要不符 MISMATCH、删除后录入 NOT_FOUND；
5. 同号同内容重试幂等（`inserted=false`、原状态、源库一行）、同号异内容
   409 且旧结论不变、非法 sha256 422；
6. 并发同号提交源库恰好一行；确定性触发 `UniqueViolation` 保存点兜底
   （同内容幂等、异内容冲突，无 502）；
7. 后续换版不改写旧结论（提交点 LSN/快照不变），新回执按各自提交时刻判定；
8. 回执与目录变更同一源事务的顺序原子性；
9. `kill -9` + 宕机期间源库直插回执：重启后补捕获、总数恰好 +1、
   全部旧结论保持、重试仍幂等；
10. SHA-256 大小写等价、列表汇总、404、旧有提交点/单编号历史查询保留。

最近一次结果：**58 passed / 0 failed**。

## 6. 配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PG_DSN` | 本地开发 DSN | 源库 libpq 连接串，Compose 中指向 `postgres` 服务 |
| `SQLITE_PATH` | `/tmp/capture/history.db` | 历史库路径（Compose 中为 `/data/history.db`） |
| `REPLICATION_SLOT` | `artifacts_history_slot` | 逻辑复制槽名 |
| `SOURCE_TABLE` | `artifacts` | 捕获的源目录表（结构固定） |
| `RECEIPT_TABLE` | `deployment_receipts` | 捕获的源回执表（结构固定） |
| `REPL_STATUS_INTERVAL_S` | `5` | 复制协议 keepalive 间隔 |
| `REPL_RECONNECT_BACKOFF_S` | `2` | 断线重连退避秒数 |
| `CAPTURE_INIT_SLEEP_MS` | `0` | 测试钩子：拉长初始化窗口 |
| `TEST_CAPTURE_DELAY_MS` | `0` | 测试钩子：每个源事务落盘前暂停，确定性制造 PENDING 待核对窗口 |
| `TEST_INFLIGHT_ARTIFACT_NO` | `0`(关) | 测试钩子：跨基线事务编号 |
| `TEST_INFLIGHT_SLEEP_S` | `3` | 测试钩子：在途事务持有秒数 |

## 7. 已知边界 / 未完成项

- 逻辑解码使用 PostgreSQL 内置 `test_decoding`（无需安装插件），解析器
  依赖本项目固定的四列结构；表结构变更不在支持范围内（需求明确禁止 DDL）。
- 部署回执设计为**仅增**：网页/API 只提供录入与查询，不提供修改/删除通道；
  本地只处理回执表的 INSERT 流，同号以源库主键去重，异内容直接冲突，
  已冻结结论不允许任何方式改写。
- 历史库为单进程 SQLite，适合值班排查类读多写少场景；如需多副本水平扩展
  需更换存储层。
- 复制槽若被人工从源库删除，应用进入 ERROR 并在 `/api/progress` 暴露，
  不会自动重建（重建会使旧 LSN 失效，需人工确认后清空历史库重新基线）。
- 沙箱环境未提供 Docker，Compose 文件未经本机 `docker compose` 实跑，
  但应用本体已用同等配置在本机 PostgreSQL 15 + uvicorn 下完成全部端到端
  验证；Compose 镜像基于官方 `python:3.12-slim` 与 `postgres:16-bookworm`。
