# WebOne Frontier

`frontier` 是 WebOne 的 URL 在线调度模块，负责把发现到的 URL 规范化、去重并维护其调度状态，再按 Domain 优先级和速率限制向 Kafka 派发抓取任务。

## 职责

- 规范化 URL，移除 fragment、常见追踪参数和默认端口，并生成稳定 SHA-256。
- 基于 Redis 原子维护 URL 的 `ready`、`delayed`、`dispatched`、`done` 和 `dead` 状态。
- 按 Domain 严格权重、Token Bucket 和 Domain Ready ZSET 选择下一条任务。
- 将任务发布到 Kafka `fetch_tasks`。
- 消费 Kafka `crawl_results`，处理重试、重访、失败终止和新链接回流。
- 回收长时间停留在 `DISPATCHED` 且未返回结果的任务。

Frontier 只执行在线调度策略。Seed 重访周期和 Domain 策略由 [`policy_controller`](../policy_controller/) 维护，并写入 Redis 供调度使用。

## 架构图

![WebOne Frontier 调度概览](frontier-overview.svg)

`webone-frontier worker` 在一个进程中并发运行五类循环，任一循环失败都会触发 Worker 失败退出：

1. 将到期 URL 从 delayed 提升为 ready。
2. 唤醒 Token 已恢复的 Domain。
3. 控制 Kafka 待处理水位并派发抓取任务。
4. 消费 `crawl_results` 并更新 URL 状态。
5. 回收超过在途超时阈值仍未返回结果的任务。

### 核心不变量

- MySQL 保存 Seed 和 Domain Policy；Frontier Redis 保存在线调度状态。
- URL 进入队列前必须先规范化，后续去重、任务索引和状态迁移统一使用 `url_hash`。
- Domain 权重只决定可抓 Domain 之间的顺序，不能绕过 Token Bucket 的 QPS 上限。
- 当前没有通用的 URL 价值优先级字段；Domain 内只执行 Ready ZSET 顺序，不应把 Domain 权重理解为 URL 级评分。
- 从 `READY` 选择任务、扣减 Token、写入 `DISPATCHED` 和登记 `task_id` 由 Redis Lua 原子完成。
- Kafka 发布失败时，只有匹配当前 `task_id` 的任务才能释放回 `READY`。
- 旧 `crawl_results` 不能覆盖新派发状态；不匹配的结果返回 `stale_result`。

### 状态迁移

| 当前状态 | 触发条件 | 下一状态 | 处理方 |
|---|---|---|---|
| 未入队 | URL 合法且首次出现，`next_fetch_at <= now` | `READY` | Normalize / Submit |
| 未入队 | URL 合法且 `next_fetch_at > now` | `DELAYED` | Normalize / Submit |
| `DELAYED` | 到达 `next_fetch_at` | `READY` | Promote Loop |
| `READY` | Domain active、有 Token 且派发成功 | `DISPATCHED` | Dispatch Loop |
| `DISPATCHED` | Kafka 发布失败且 `task_id` 匹配 | `READY` | Dispatcher |
| `DISPATCHED` | 抓取成功 | `DONE` | Result Loop |
| `DISPATCHED` | 瞬时失败且未超过重试上限 | `READY` | Result Loop |
| `DISPATCHED` | 永久失败或超过重试上限 | `DEAD` | Result Loop |
| `DISPATCHED` | 在途超时且未超过回收上限 | `READY` | Reclaim Loop |
| `DISPATCHED` | 在途超时且超过回收上限 | `DEAD` | Reclaim Loop |

Fetcher 发现的普通链接默认只抓取一次，成功后进入 `DONE`。只有 Policy Controller 管理的 Seed 才会根据重访策略再次写入为 `READY` 或 `DELAYED`。

### 在途超时

Reclaim Loop 定期扫描 `dispatched_urls`。当 `now - dispatched_at` 超过配置阈值时，任务按回收次数重新进入 `READY` 或转为 `DEAD`。CLI 使用 `--reclaim-timeout-seconds` 配置在途任务超时秒数。

## 目录

```text
src/frontier/
  cli.py                 CLI 与 worker 编排
  models.py              URL、任务和状态模型
  scheduler.py           调度与结果状态迁移
  url/normalize.py       URL 规范化
  store/redis/           Redis Store、序列化与 Lua 原子操作
  kafka/dispatcher.py    fetch_tasks Producer
  kafka/result_handler.py crawl_results Consumer
  observability/         结构化事件与日志
tests/                   单元测试
```

## 本地运行

要求 Python `3.11+`、Redis 和 Kafka。从仓库根目录启动基础设施：

```bash
docker compose -f deploy/docker-compose.yml up -d \
  redis redpanda redpanda-init
```

安装模块：

```bash
python3 -m pip install -e ./frontier
```

启动完整 worker：

```bash
webone-frontier worker \
  --redis-url redis://localhost:6379/0 \
  --redis-namespace webone:frontier \
  --kafka-bootstrap localhost:9092
```

默认 liveness 地址为 `http://localhost:18082/health`。传入 `--health-port 0` 可关闭。

## 常用命令

规范化 URL：

```bash
webone-frontier normalize \
  'https://Example.COM/article?id=1&utm_source=test#comment'
```

提交一个 Seed：

```bash
webone-frontier submit \
  --redis-url redis://localhost:6379/0 \
  --url https://example.com/
```

设置 Domain 调度参数：

```bash
webone-frontier set-domain-weight --domain example.com --weight 10
webone-frontier set-domain-rate \
  --domain example.com \
  --qps 2 \
  --token-bucket-cap 4
```

所有命令和参数以 CLI 帮助为准：

```bash
webone-frontier --help
webone-frontier worker --help
```

## 测试

```bash
cd frontier
python3 -m pytest
```

从仓库根目录运行端到端 Smoke：

```bash
python tools/run_local_smoke.py
```
