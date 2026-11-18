# Dependency Alert API

值班工程师面对一串服务故障告警时，需要先处理真正的**上游根因故障**，同时保留尚未恢复的
下游告警但予以抑制。本服务用 **FastAPI + SQLite（WAL）** 实现：

- 整版提交服务依赖图（`A` 依赖 `B`，则 `B` 是 `A` 的上游）；
- 带**每服务递增正整数序号**上报故障 / 恢复，支持幂等重试、冲突拒绝、迟到不回退；
- 查询时动态计算**需处理故障**与被抑制故障及其上游根因；
- 替换依赖图时按服务名保留状态，恢复后下游自动重新归类，无需重报；
- 每次成功换图**归档不可变快照**，可按修订号查询；支持带乐观并发校验的**回退**；
- 所有写操作走序列化事务，并发上报 / 换版 / 回退 / 查询不会混合不同已提交状态。

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
# API:   http://localhost:8000
# 文档:  http://localhost:8000/docs   （Swagger UI，可直接操作）
# 健康:  http://localhost:8000/health
```

SQLite 数据文件保存在命名卷 `alert-data`（容器内 `/data/alerts.db`）。

### 本地直接运行

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
ALERT_DB_PATH=./data/alerts.db uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/graph` | 整版替换依赖图。校验失败（环路 / 未知引用 / 重名 / 重边 / 自依赖）返回 `422` 并**保留旧版** |
| `GET` | `/graph` | 读取当前已提交图（含内部修订号 `revision`） |
| `POST` | `/graph/rollback` | 回退到历史修订的节点与边，生成递增的新修订 |
| `GET` | `/graph/snapshots` | 列出全部归档修订（新→旧） |
| `GET` | `/graph/snapshots/{revision}` | 读取某个归档修订的拓扑 |
| `POST` | `/reports` | 上报故障 / 恢复 |
| `GET` | `/alerts` | 查询告警分类（需处理 / 被抑制 / 根因 / 路径） |
| `POST` | `/admin/reset` | 清空全部数据（测试 / 运维辅助） |
| `GET` | `/health` | 健康检查 |

### 提交依赖图

```json
POST /graph
{
  "version": "v1",
  "services": [
    {"name": "A", "dependencies": ["B", "C"]},
    {"name": "B", "dependencies": ["D"]},
    {"name": "C", "dependencies": ["D"]},
    {"name": "D", "dependencies": []}
  ]
}
```

`dependencies` 中列出的是**上游**服务；所有被引用服务必须在同一次提交中出现，
整图必须是 DAG（Kahn 算法检环）。每次成功提交 `revision` 递增，并在同一事务内归档该
修订的不可变快照。

### 修订快照与回退

```json
POST /graph/rollback
{"target_revision": 1, "expected_revision": 4}
```

- `target_revision`：要恢复的历史修订（必须早于当前修订且已有快照，否则
  `404 unknown_revision` / `409 invalid_rollback_target`）。
- `expected_revision`：调用方**当前看到的**修订。服务端在写事务内比较它和已提交修订，
  不一致（期间有人换图 / 回退过）则 `409 revision_conflict`，不改动任何数据。
- 成功时节点与边来自目标快照，生成 `current + 1` 的**新修订**（`operation=rollback`，
  `source_revision` 指向来源修订），旧修订与其快照全部保留，可再次查询或回退。
- **只恢复图**：`service_state`（故障状态与最后序号）保持当前值，绝不回退；重新加入
  图的服务沿用“按服务名保留状态”的既有规则；`/alerts` 立即按新图重新归类。
- 回退产生的修订本身也可作为后续回退目标（含“向前回退”到更晚的归档修订）。

快照查询：

```json
GET /graph/snapshots
{"current_revision": 3,
 "snapshots": [{"revision": 3, "version": "v1", "committed_at": "...",
                "operation": "rollback", "source_revision": 1,
                "service_count": 6, "edge_count": 5}, ...]}

GET /graph/snapshots/1
{"revision": 1, "version": "v1", "committed_at": "...",
 "operation": "replace", "source_revision": null, "services": [...]}
```

归档表禁止 `UPDATE`（数据库触发器），修订一经提交即不可改写。

### 已有库升级

启动时 `init_db()` 建表后会执行一次归档：若当前修订尚无快照，则把**当前已提交图**
按其真实修订号归档，`operation=legacy_import`，并沿用原 `committed_at`。不会为更早的
历史虚构修订号，也不会重复归档（并发启动同样幂等）。

### 上报故障 / 恢复

```json
POST /reports
{"service": "B", "seq": 7, "status": "fault"}
```

序号 `seq` 为**每个服务各自维护的严格递增正整数**，规则：

| 情况 | 结果 |
| --- | --- |
| `seq > last_seq` | 应用新状态 |
| `seq == last_seq` 且内容相同 | 幂等重试，`applied=false, duplicate=true`，状态不变 |
| `seq == last_seq` 但内容不同（fault/recover 互斥） | `409 conflict`，状态不变 |
| `seq < last_seq`（迟到上报） | `409 conflict`，**绝不回退状态** |
| 服务不在当前图中 | `404 unknown_service` |
| `seq <= 0` | `422`（请求体校验） |

序号允许有空洞（如 1 之后直接 3）。每次上报（含被拒绝的）都写入 `events` 审计表。

### 查询告警

```json
GET /alerts
{
  "graph_revision": 1,
  "graph_version": "v1",
  "services": ["A", "B", "C", "D"],
  "actionable_faults": [{"service": "D", "last_seq": 1}],
  "suppressed_faults": [
    {
      "service": "B",
      "last_seq": 1,
      "root_causes": ["D"],
      "paths": [["B", "D"]]
    }
  ],
  "down_services": ["B", "D"],
  "unreported_services": ["C"],
  "healthy_services": []
}
```

## 抑制规则（核心语义）

1. 只有当前仍处于故障（down）状态的服务才会出现在 `actionable_faults` 或
   `suppressed_faults` 中，两类互斥且并集恰为全部 down 服务。
2. **根因**：故障且没有任何故障上游的服务。根因永远是需处理故障。
3. 一个非根因故障被抑制，当且仅当存在一条到达某根因的依赖路径，且**路径上每个节点都
   处于故障中**。
4. 健康节点或**从未上报**的节点会截断路径：其下游即使故障也不能经由该路径被抑制；
   若所有路径都被截断，该故障仍归入需处理。
5. 分类是查询时根据当前图 + 当前状态**动态计算**的。服务恢复、依赖图换版后立即重新
   归类，不需要下游重新上报。

## 换版与状态保留

- 服务状态（up/down、最后序号）独立于图存储，按服务名为主键。换版后同名服务的状态与
  序号历史原样保留；被移除服务的状态行不删除但不会出现在查询中，将来重新加入时恢复可见。
- 新图中首次出现的服务归入 `unreported_services`。

## 并发模型

- SQLite 开启 WAL；每个写事务以 `BEGIN IMMEDIATE` 开始，写者全局串行化，遇
  `SQLITE_BUSY` 短时重试。
- 一次换图 / 回退的「归档快照 + 切换实时图 + 更新 `graph_meta`」在同一个事务内完成，
  因此要么全部提交，要么全部回滚：写入失败不会留下新图或半份快照。
- 回退的 `expected_revision` 校验发生在写事务内部，与换图、其它回退串行化；并发的
  换图会让过期的回退请求得到 `409 revision_conflict`，而不是覆盖新图。
- 读事务持有单一已提交快照，因此换版/回退与查询并发时，每次 `/alerts` 看到的节点集、
  边与修订号必然属于同一个已提交版本，不会出现混合状态。
- 每个请求使用独立的线程级连接，请求结束即关闭。

## 自测

`tests/selftest.py` 仅依赖标准库，对运行中的服务做端到端校验：

```bash
python tests/selftest.py                      # 默认 http://127.0.0.1:8000
BASE_URL=http://localhost:8000 python tests/selftest.py
# 容器内：docker compose exec alert-api python tests/selftest.py
```

覆盖：图校验与原子替换、序号幂等 / 冲突 / 迟到语义、全故障路径抑制与健康 / 未上报截断、
恢复即时重分类、换版状态保留、快照查询与回退（状态/序号保持、即时重分类、冲突与非法
目标、并发回退竞争、回退/换图/上报/查询交错），以及原有并发场景（共 90 项断言）。

`tests/test_atomicity.py` 为进程内测试（同样仅需标准库），向服务事务注入 SQLite 触发器
失败以验证写入失败原子性，并验证旧库升级归档与快照不可变性：

```bash
python tests/test_atomicity.py               # 使用临时数据库，不触碰 data/
```

## 目录结构

```
app/
  main.py            FastAPI 路由与异常映射
  database.py        SQLite 连接、schema、事务管理
  graph_service.py   图校验、整版替换、快照归档、回退、告警分类
  report_service.py  上报序号语义
  schemas.py         Pydantic 模型
  errors.py          领域错误
tests/selftest.py    端到端自测（标准库）
tests/test_atomicity.py  写入失败原子性 / 旧库升级 / 快照不可变
Dockerfile, docker-compose.yml, requirements.txt
```
