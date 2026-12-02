# 配送日报报表 API（按件数 → 按重量，口径可切换）

FastAPI + PostgreSQL 实现的配送日报服务。口径（metric）可在 **按件数** 与
**按重量(kg)** 之间发布新版本；查询在**受理时即锁定口径**，排队等连接期间
即使发布新版，也按受理时的旧口径执行。

## 核心约束与实现

| 约束 | 实现 |
| --- | --- |
| 池里只有两条连接，超出排队 | `app/pool.py` 固定 `size=2`；两个固定逻辑槽位（连接号 1/2），第三条请求进入 FIFO waiter 队列等待 |
| 有连接可用时按原排队顺序借出 | 空闲连接与**后台补回的连接**走同一个 `_offer_locked()`：一律先交给队头 waiter，无 waiter 才入空闲 deque；任何后来的请求都不能插队 |
| 报错后补连失败也不卡死、无需重发 | 查询报错只关闭坏物理连接，槽位保留并由**后台重连任务**按退避反复重开；数据库恢复接受新连接后，补回的连接自动交给排队的日报，客户端无需重发 |
| 补连期间健康连接照常接单 | 另一槽位归还的健康连接同样经 `_offer_locked()` 立刻交给队头 waiter；补连与健康归还是两条并行来源，共享一个 FIFO 顺序 |
| 新连接沿用故障连接的连接号 | 逻辑 `_Slot` 固定 `conn_no`，重开只替换其中的物理连接；池内任何时刻最多两条物理连接（`opened <= 2`） |
| 受理时认定口径，排队换版不影响在途查询 | `GET /reports/daily` 在获取连接**之前**抓取 `Caliber` 快照（不可变 dataclass） |
| 旧版在跑时新版可用空闲连接 | 两条连接相互独立，发布口径不影响已借出的连接；新请求直接取空闲连接 |
| 每条连接最多保留一条 PostgreSQL 预备语句 | 每条 `PooledConnection` 只缓存一个口径的语句；换口径先 `DEALLOCATE ALL` 再 `PREPARE`；并关闭 psycopg 自动 prepare（`prepare_threshold=None`），数据库侧 `pg_prepared_statements` 可见且仅有一条；新补回的物理连接首查重新 PREPARE，之后同口径照常复用 |
| 同连接同口径连续查询复用预备语句 | 命中 `prepared_caliber == caliber.version` 时直接 `EXECUTE`，不再 `PREPARE` |
| 报错的日报仍返回错误 | 异常向上抛为 HTTP 500；坏连接在后台按同一 conn_no 重开，槽位随后恢复，后续请求照常 |
| 样例查询可持连接延时 | `?delay_ms=` 在持有连接时执行 `pg_sleep`，用于复现排队 |

口径本身落库在 `report_calibers` 表，每次发布 `version + 1`，重启后从库里
读取当前版本。

## 用 Docker Compose 启动

```bash
docker compose up --build
# API:   http://localhost:8000
# 文档:  http://localhost:8000/docs   （可直接在页面上试用）
# PostgreSQL 映射到宿主机 55432
```

启动时自动建表并写入 9 条运单样例（站点 SHA / BJ / GZ）和两个口径
（v1 按件数、v2 按重量）。

## 接口

| 方法/路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /waybills` | 内置运单样例 |
| `GET /calibers/current` | 当前口径 |
| `POST /calibers/publish` | 发布新口径（body 可空 = 件数/重量互换；也可传 `{"metric":"total_weight_kg"}`） |
| `GET /reports/daily?site_code=SHA` | 按站点查日报，返回汇总值、口径、数据库连接号 |
| `GET /reports/daily?site_code=SHA&delay_ms=3000` | 持连接延时，复现排队 |
| `GET /reports/daily?site_code=SHA&fail=true` | 触发一次报错，验证池恢复 |
| `GET /debug/pool` | 池状态；含每个槽位 `state`（idle/busy/reconnecting/empty）及空闲连接在 `pg_prepared_statements` 里的真实语句名 |
| `POST /debug/pool/inject-open-failure?conn_no=1&count=N` | 测试钩子：让某槽位接下来 N 次（补）连接尝试强制失败，模拟数据库暂不接受新连接；`count=0` 清除 |

查询响应示例：

```json
{
  "site_code": "SHA",
  "report_value": "51.500",
  "caliber": {"version": 2, "metric": "total_weight_kg", "label": "按重量(kg)统计"},
  "connection": {"conn_no": 1, "backend_pid": 1018},
  "prepared_statement_reused": true,
  "prepares_on_connection": 1,
  "executions_on_connection": 5,
  "queued": false,
  "delay_ms": 0
}
```

## 目录结构

```
app/
  main.py       FastAPI 路由、口径发布、受理时快照
  pool.py       固定 2 槽位异步池：FIFO 排队、后台补连（退避重试）、故障恢复
  service.py    预备语句 PREPARE/EXECUTE 与复用逻辑
  calibers.py   口径定义与各口径 SQL
  db.py         建表与样例数据
scripts/
  selftest.py   端到端自测（仅用标准库，可重复运行，不写死版本号）
Dockerfile
docker-compose.yml
```

## 连接池修复说明（补连失败不再卡死/插队）

旧实现中，查询报错后在 `_release()` 内**持锁同步重开**连接；一旦数据库暂时
拒绝新连接，重开失败就只把 `_opened` 减一返回：排队者永久阻塞在队列上，而新
请求却能看到空出的名额、绕开队列自行开连接（后来者先借到连接），排队的日报
只能靠客户端重发。

修复后的模型（见 `app/pool.py`）：

1. **两个固定逻辑槽位 `_Slot`**：连接号 1/2 永不改变，重开只替换槽位内的物理
   连接，因此连接号沿用、池内物理连接始终不超过两条。
2. **后台补连任务 `_reconnect_loop()`**：坏连接关闭后槽位置 `reconnecting` 并
   保留名额，后台任务以 0.05s 起步、上限 0.5s 的指数退避持续重开，直到数据库
   恢复；不再持锁阻塞、不再一次性放弃。
3. **单一 FIFO 出口 `_offer_locked()`**：健康归还与补连成功都先尝试交给队头
   waiter，没人等才放入空闲 deque。排队者严格按受理顺序获得连接，后来者无法
   插队；补连期间归还的健康连接也立即接单。
4. **补回即送达**：重连成功时若已有 waiter，槽位直接标记借出并把连接写入该
   waiter 的 future，排队中的日报自动继续执行，无需重发。
5. 报错的日报照常上抛 HTTP 500；等待中的查询仍使用受理时抓取的口径快照；
   预备语句规则不变（每物理连接至多一条，同口径复用，新物理连接首查重新
   PREPARE）。

## 自测

```bash
python scripts/selftest.py            # 默认打 http://127.0.0.1:8000
python scripts/selftest.py <base_url>
```

覆盖：排队期间换版仍按受理口径执行、旧版在跑时新版走空闲连接、每连接至多
一条预备语句且同口径复用、报错后池名额恢复且后续查询正常、补连失败期间排队
查询在数据库恢复后自动按 FIFO 完成（无需重发、连接号不变、不超两条物理连接）、
补连期间健康连接归还仍照常接单。共 74 项断言。
