# WebOne Fetcher

`fetcher` 是 WebOne 的分布式采集执行模块。它消费 Kafka 中的抓取任务，按 URL 路由到 HTTP 或浏览器采集策略，将原始响应写入本地目录或 MinIO，并把结构化结果发布回 Kafka。

## 职责

- 消费 `fetch_tasks` 并并发执行抓取。
- 提供 `aiohttp`、Crawlee 和 Playwright Backend。
- 通过 Crawl Plugin 按 Domain、路径和优先级选择抓取方式。
- 支持请求画像、参数签名、Cookie/Session 和 Identity Service 接入。
- 抽取页面链接并生成统一 `CrawlResult`。
- 将 raw body 和 metadata 写入本地目录或 MinIO。
- 发布 `crawl_results`，供 Frontier、Stream 和 Cleaner Service 消费。

Fetcher 不负责 URL 去重、重访策略或语料质量决策。

## 架构图

![WebOne Fetcher 架构图](fetcher-architecture.svg)

未提供插件配置时默认走通用 Playwright 渲染；需要低成本 HTTP 路径时，在插件配置中显式设置 `default_http`。抓取核心统一使用 `CrawlRequest -> CrawlResult` 数据结构。

- Worker 统一管理 Kafka、并发、Backend/Plugin 生命周期、Raw Storage 和结果发布；插件不能绕过这条生命周期。
- Crawl Plugin 负责站点流程和能力编排，Fetch Backend 负责具体 HTTP 或浏览器执行，两者通过稳定数据结构解耦。
- 抓取失败也会归一化为结构化结果并发布；已提交但未返回结果的任务由 Frontier 的在途任务超时回收机制兜底。

## 目录

```text
src/fetcher/
  cli.py                    CLI 入口
  kafka_worker.py           Kafka 消费、并发抓取与结果发布
  backend.py                Backend 注册与公共接口
  backends/                 aiohttp、Crawlee、Playwright
  crawl/router.py           Crawl Plugin 路由
  crawl/plugins/            默认和站点插件
  identity/client.py        Identity Service 客户端
  request/                  请求画像与签名
  extract.py                链接抽取
  storage.py                本地 Raw Storage
  minio_storage.py          MinIO Raw Storage
  models.py                 抓取数据模型
tests/                      单元测试
tools/                      Fetcher 辅助脚本
```

## 本地运行

要求 Python `3.11+`。从仓库根目录安装 Frontier 与 Fetcher：

```bash
python3 -m pip install -e ./frontier -e ./fetcher
```

抓取单个 URL 并写入本地目录：

```bash
webone-fetcher crawl \
  --backend aiohttp \
  --url https://example.com/ \
  --storage local \
  --out data/raw
```

如需 Playwright：

```bash
python3 -m playwright install chromium
webone-fetcher crawl \
  --backend playwright \
  --url http://localhost:18080/dynamic/page/1
```

## Worker

先启动 Kafka 和 MinIO：

```bash
docker compose -f deploy/docker-compose.yml up -d \
  redpanda redpanda-init minio minio-init
```

持续消费任务：

```bash
WEBONE_STORAGE_BACKEND=minio \
WEBONE_OBJECT_ENDPOINT=localhost:9000 \
WEBONE_OBJECT_BUCKET=webone \
WEBONE_OBJECT_ACCESS_KEY=webone \
WEBONE_OBJECT_SECRET_KEY=<local-minio-password> \
webone-fetcher worker-loop \
  --kafka-bootstrap localhost:9092 \
  --batch-size 10 \
  --concurrency 5
```

`worker-once` 适合单步调试，`worker-batch` 适合一次处理固定批次，生产运行优先使用 `worker-loop`。

## 关键配置

| 环境变量 | 默认值 | 用途 |
|---|---|---|
| `WEBONE_FETCHER_BACKEND` | `aiohttp` | 默认 Backend |
| `WEBONE_KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka 地址 |
| `WEBONE_FETCH_TASKS_TOPIC` | `fetch_tasks` | 输入 Topic |
| `WEBONE_CRAWL_RESULTS_TOPIC` | `crawl_results` | 输出 Topic |
| `WEBONE_FETCHER_GROUP_ID` | `webone-fetcher-worker` | Consumer Group |
| `WEBONE_FETCH_TIMEOUT_SECONDS` | `10` | 单页抓取总超时 |
| `WEBONE_PLAYWRIGHT_CONCURRENCY` | `2` | Playwright 页面并发 |
| `WEBONE_CRAWL_PLUGIN_CONFIG` | 空 | 插件路由 JSON |
| `WEBONE_STORAGE_BACKEND` | `local` | `local` 或 `minio` |
| `WEBONE_RAW_STORAGE_PATH` | `data/raw` | 本地输出目录 |
| `WEBONE_OBJECT_ENDPOINT` | `localhost:9000` | MinIO/S3 兼容端点 |
| `WEBONE_OBJECT_BUCKET` | `webone` | 对象存储 Bucket |
| `WEBONE_OBJECT_ROOT_PREFIX` | `raw` | 对象 Key 前缀 |

完整参数以 `webone-fetcher worker-loop --help` 为准。

## Crawl Plugin

插件配置只负责 URL 路由，站点逻辑由 Python Plugin 实现。示例：

```json
{
  "default_plugin": "default_http",
  "rules": [
    {
      "plugin": "generic_playwright_render",
      "domains": ["example.com"],
      "path_prefixes": ["/news/", "/article/"],
      "priority": 100
    }
  ]
}
```

新增站点能力时，优先在 `src/fetcher/crawl/plugins/` 中实现插件，避免把站点特例写入 Worker 或 Backend。

## 测试

```bash
cd fetcher
python3 -m pytest
```

动态渲染专项：

```bash
python3 -m pytest tests/test_playwright_backend.py
```

端到端链路：

```bash
cd ..
python tools/run_local_smoke.py
```
