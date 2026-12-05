# 埋点采集接口 · POST /api/track/batch（S3-TRK-003）

会员空间平台「埋点与采集」模块的可运行后端切片：小程序 SDK 上报入口、身份校验、
限额与计数语义、Redis Stream 异步队列、worker 用 PostgreSQL `COPY` 批量入库，
以及覆盖四条验收标准的自动化测试。

技术栈与统一约定一致：Python 3.11+ / FastAPI / SQLAlchemy 2 / Alembic /
PostgreSQL 16 / Redis。全部示例数据均为虚构（随机 UUID 与 `demo_*` 事件名），
不含任何客户名称、真实企业或个人信息。

## 快速开始

```bash
python -m pip install -r requirements.txt

# 1) 建库（示例：本机 127.0.0.1:55497）并执行迁移
createdb -h 127.0.0.1 -p 55497 track2615
export TRACK_DATABASE_URL='postgresql+psycopg://postgres@127.0.0.1:55497/track2615'
alembic upgrade head

# 2) 配置（密钥只从环境变量读，见下表）
export TRACK_TOKEN_SECRET='replace-with-32-bytes-secret'
export TRACK_IP_HASH_SALT='replace-with-random-salt'
export TRACK_REDIS_URL='redis://127.0.0.1:6379/0'

# 3) 启动接口与 worker
uvicorn app.main:app --host 127.0.0.1 --port 8000
python -m app.worker

# 4) 测试（真实 PostgreSQL 16 + 真实 Redis Stream）
export TRACK_TEST_DATABASE_URL='postgresql+psycopg://postgres@127.0.0.1:55497/track2615_test'
export TRACK_TEST_REDIS_URL='redis://127.0.0.1:6391/15'
python -m pytest
```

`scripts/run_tests.py` 会跑同一套测试并把输出写到 `evidence/tests.txt`；
`scripts/demo_ingest.py` 用真实 PG + Redis 走一遍「202 → 队列 → COPY → 表」。

## 请求格式

```http
POST /api/track/batch
Content-Type: application/json
Content-Encoding: gzip            # 可选，支持 gzip / x-gzip
Authorization: Bearer <session>   # 已登录会员；未登录改用 anon_id
X-Anon-Id: <uuid-v4>              # 可选，等价于请求体顶层 anon_id

{
  "sdk_version": "1.4.0",
  "app_version": "3.2.1",
  "device": {"platform": "ios", "os": "17.2", "model": "demo-phone"},
  "events": [
    {
      "event_id": "evt-0001",
      "event_name": "member_card_view",
      "ts": 1764952800000,
      "props": {"page": "card", "dwell_ms": 1200}
    }
  ]
}
```

成功响应固定为 `202`：

```json
{"batch_id": "…", "accepted": 49, "rejected": 1, "received_at": "2026-12-06T01:40:00+00:00"}
```

| 情况 | HTTP | code |
| --- | --- | --- |
| 超过 50 条事件 | 413 | `too_many_events` |
| 请求体 > 64 KB（原始或解压后） | 413 | `body_too_large` |
| 非法 JSON / 顶层不是对象 | 400 | `invalid_json` |
| 缺 `sdk_version` / `app_version` / `events` | 422 | `invalid_batch` |
| 未登录且没有合法 anon_id | 422 | `identity_required` |
| anon_id 不是 UUID v4 | 422 | `invalid_anon_id` |
| token 签名错 / 过期 | 401 | `invalid_token` / `token_expired` |
| 队列暂不可用 | 503 | `queue_unavailable` |

单条事件不合法（缺 `event_name`、`ts` 不可解析、`props` 不是对象等）**不让整批失败**：
该条计入 `rejected`，其余照常入队，接口仍返回 202。计数口径就是「实际入队条数 / 被丢弃条数」。

## 身份约定（依赖 S3-MINI）

- 已登录：`Authorization: Bearer <token>`。本单只校验签名，`app/identity.py` 是接口桩，
  token 形态为 `v1.<base64url(payload)>.<hmac_sha256>`，payload 含
  `{sub, org_id, site_id, iat, exp, iss, aud}`；验签通过后 `sub` 即 `contact_id`。
- 客户端请求体里的 `contact_id`（顶层或事件级）**一律丢弃**，入库值只来自 token。
- 未登录：必须携带 UUID v4 的 `anon_id`（头 / 顶层 / 首条事件均可），此时
  `contact_id` 为 `NULL`，`anon_id` 落库。
- 对接点：真实 S3-MINI 使用 JWT/公钥时，只需替换 `verify_token()` 的实现，
  路由与 worker 不动；匿名事件的 `org_id` 绑定也在 `_anon_org()` 一处替换。

## 时间、IP 与去重

- `received_at` 由服务端在收到请求时写入（UTC）。
- 客户端 `ts` 支持 epoch 毫秒（>=1e11）、epoch 秒、ISO 8601；与 `received_at`
  偏差超过 24 小时（双向）时，`client_ts` 改用 `received_at` 并置 `ts_corrected=true`。
- `ip_hash = sha256(salt + ":" + client_ip)`，salt 只来自 `TRACK_IP_HASH_SALT`；
  不存原始 IP。反向代理场景把 `TRACK_TRUST_FORWARDED_FOR=1` 后取 XFF 首段。
- `(org_id, event_id)` 唯一：客户端重试、队列重投、worker 重试都不会产生重复行。

## 队列与 worker

- 采集接口不写库：校验后一条 `XADD` 入 Redis Stream，立即 202。
- worker 用消费组 `XREADGROUP` 批量取（默认 20 条/轮），每条消息一个事务：
  `CREATE TEMP TABLE (LIKE track_event)` → `COPY` → `INSERT … ON CONFLICT DO NOTHING` → `XACK`。
- 失败按指数退避重试（默认 3 次）；超过上限写死信流 `track:ingest:dead` 并告警
  （stderr JSON，或 `TRACK_ALERT_WEBHOOK` 指向的 webhook），然后 ACK，避免坏消息卡住消费组。
- 启动/巡检时可用 `Worker.process_once(reclaim_idle_ms=…)` 接管崩溃消费者遗留的
  pending 消息（Redis 5 用 XPENDING + XCLAIM，不依赖 6.2 的 XAUTOCLAIM）。

## 环境变量

| 变量 | 必填 | 说明 |
| --- | --- | --- |
| `TRACK_DATABASE_URL` | 是 | PostgreSQL 16 连接串（psycopg3） |
| `TRACK_TOKEN_SECRET` | 是 | S3-MINI 会话 token 验签密钥 |
| `TRACK_IP_HASH_SALT` | 是 | ip_hash 的盐，勿复用其他系统 |
| `TRACK_REDIS_URL` | 生产必填 | 留空则退回内存队列（仅本地演示） |
| `TRACK_STREAM_KEY` / `TRACK_CONSUMER_GROUP` | 否 | 默认 `track:ingest` / `track-workers` |
| `TRACK_DEAD_LETTER_KEY` | 否 | 默认 `track:ingest:dead` |
| `TRACK_MAX_EVENTS` / `TRACK_MAX_BODY_BYTES` | 否 | 默认 50 / 65536 |
| `TRACK_CLOCK_SKEW_SECONDS` | 否 | 默认 86400 |
| `TRACK_WORKER_BATCH` / `TRACK_WORKER_MAX_ATTEMPTS` / `TRACK_WORKER_BACKOFF` | 否 | 默认 20 / 3 / 0.05 |
| `TRACK_ALERT_WEBHOOK` | 否 | 死信告警地址；不配则写 stderr |
| `TRACK_TRUST_FORWARDED_FOR` | 否 | 置 1 时信任 X-Forwarded-For 首段 |
| `TRACK_ANON_ORG_ID` | 否 | 匿名事件归属组织（S3-MINI 绑定前先用桩） |

## 目录

```
app/
  main.py         应用装配、/healthz、request-id 中间件
  config.py       环境变量 → 不可变 Settings
  ingest.py       限额、gzip、身份解析、逐条归一化、24h 时间校正、ip_hash
  identity.py     S3-MINI 会话 token 校验桩（签发/验签/anon UUID v4）
  queue.py        Redis Stream 队列（生产）+ 内存队列（测试）
  worker.py       COPY 入库、重试、死信、告警、pending 接管
  models.py       track_event 表与 COPY 列顺序
  api/track.py    POST /api/track/batch
migrations/versions/0001_track_event.py
scripts/          run_tests.py / demo_ingest.py / worker_once.py
tests/            38 个用例，四条验收各有用例
evidence/         tests.txt（实跑输出）
```

## 验收对照

| 验收原文 | 用例 |
| --- | --- |
| AC1 51 条事件或超过 64 KB 的请求返回 413 | `tests/test_batch_limits.py`：`test_51_events_returns_413`、`test_body_over_64kb_returns_413`、`test_gzip_body_over_64kb_after_decompression_returns_413`、`test_gzip_with_51_events_returns_413` |
| AC2 伪造的 contact_id 被忽略，入库值来自 token | `tests/test_identity.py`：`test_forged_contact_id_is_ignored_in_favor_of_token`、`test_top_level_forged_contact_id_is_ignored` |
| AC3 返回 202 及正确的 accepted / rejected 计数 | `tests/test_counts.py`：`test_202_with_mixed_accepted_and_rejected`、`test_202_all_valid_events`、`test_202_all_invalid_events_still_returns_202` |
| AC4 worker 集成测试：事件最终写入 track_event | `tests/test_worker.py`：`test_worker_writes_events_into_track_event`、`test_worker_persists_received_at_and_ip_hash`、`test_worker_corrects_client_ts_older_than_24h`、`test_worker_retries_transient_failure_then_succeeds`、`test_worker_dead_letters_and_alerts_after_max_attempts`、`test_worker_reclaims_pending_message_from_crashed_consumer`、`test_worker_copies_a_full_batch_of_50_events` |

## 生产可行性

- **多实例**：接口无状态，worker 用消费组水平扩展，每条消息只会被组内一个消费者取到；
  崩溃后由 pending 接管补齐，最多重放，靠 `(org_id, event_id)` 唯一键兜底去重。
- **背压**：Redis 内存策略与 `maxmemory` 由部署侧配置；接口对队列异常返回 503，
  客户端 SDK 退避重试，不会静默丢事件，也不会把压力直接打到数据库。
- **表增长**：`track_event` 按 `org_id + received_at` 建索引；生产建议按
  `received_at` 做月度分区（本单未展开，属后续容量工单）。
- **安全**：密钥只从环境变量读；`ip_hash` 加盐不可逆；日志只打 batch_id 与原因计数，
  不回显事件内容；错误响应不包含用户数据。
- **可观测**：`/healthz` 返回数据库连通性与队列 pending 数；死信与重试都通过
  结构化 `ALERT` 日志输出，便于接入现有告警平台。

## 不含项（避免范围蔓延）

- 不实现 S3-MINI 的登录签发、会话刷新与小程序端 SDK；按约定用桩，README 已标对接点。
- 不实现埋点元数据管理、漏斗/看板查询接口（属分析模块其他工单）。
- 不包含真实客户数据、域名、证书与云账号配置。
- 未做按月分区、冷热分层与灾备演练，属容量与运维工单。
