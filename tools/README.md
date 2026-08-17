# WebOne Tools

`tools` 保存跨模块的本地开发与验证工具。当前主要入口是 `run_local_smoke.py`，用于验证 Frontier、Kafka、Fetcher、Raw Storage 和 Mock Site 的最小端到端链路。

## Local Smoke

默认流程：

```text
启动隔离 Mock Site
  -> 创建独立 Redis Namespace 和 Kafka Topics
  -> 提交 Seed
  -> Frontier 派发 fetch_tasks
  -> Fetcher 抓取并写 Raw Storage
  -> 发布 crawl_results
  -> Frontier 更新状态并回流新链接
  -> 清理临时环境
```

## 前置条件

- Python `3.11+`
- Go `1.26+`
- Redis
- Kafka
- 根目录 `requirements.txt` 中的 Python 依赖

从仓库根目录准备环境：

```bash
python3 -m pip install -r requirements.txt
docker compose -f deploy/docker-compose.yml up -d \
  redis redpanda redpanda-init
```

脚本直接加载 `frontier/src` 和 `fetcher/src`，不要求先安装这两个 Python 包。

## 运行

默认 Smoke：

```bash
python tools/run_local_smoke.py
```

预期验证：

```text
HTTP 200
Frontier 最终状态 delayed
页面链接成功回流 Ready Queue
```

输出目录默认为：

```text
data/smoke/raw
```

## 对抗场景

验证 429 和永久失败状态：

```bash
python tools/run_local_smoke.py \
  --seed-path '/rate-limit?test_key={smoke_id}&limit=0' \
  --expect-status-code 429 \
  --expect-frontier-status dead \
  --no-expect-next-link
```

使用不同 Backend：

```bash
python tools/run_local_smoke.py --backend crawlee
```

## 环境控制

保留现场：

```bash
python tools/run_local_smoke.py \
  --keep-redis-keys \
  --keep-kafka-topics
```

清理残留的 Smoke Namespace、临时 Topic 和 Mock Site 进程：

```bash
python tools/run_local_smoke.py --cleanup-env
```

只启动 Mock Site：

```bash
python tools/run_local_smoke.py \
  --serve-mock-site \
  --mock-site-addr :18080
```

使用外部已启动的 Mock Site：

```bash
python tools/run_local_smoke.py \
  --no-start-mock-site \
  --mock-site-base-url http://localhost:18080
```

## 常用参数

| 参数 | 默认值 | 用途 |
|---|---|---|
| `--redis-url` | `redis://localhost:6379/0` | Redis 地址 |
| `--kafka-bootstrap` | `localhost:9092` | Kafka 地址 |
| `--backend` | `aiohttp` | Fetcher Backend |
| `--out` | `data/smoke/raw` | Raw 输出目录 |
| `--seed-path` | 静态测试页 | Seed 路径或完整 URL |
| `--expect-status-code` | `200` | 预期 HTTP 状态 |
| `--expect-frontier-status` | `delayed` | 预期最终状态 |
| `--expect-next-link` | `true` | 是否要求链接回流 |
| `--wait-seconds` | `20` | 各阶段等待上限 |

完整参数：

```bash
python tools/run_local_smoke.py --help
```

## 隔离与清理

- 每次运行使用随机 `smoke_id`。
- Redis 使用 `webone:smoke:<smoke_id>` Namespace。
- 默认创建独立 `fetch_tasks_smoke_*` 和 `crawl_results_smoke_*` Topic。
- 正常或异常退出时都会尝试停止 Mock Site 并清理临时状态。
- 显式指定共享 Topic 时，脚本通过当前 URL Hash 过滤历史消息。
