<div align="center">

# WebOne

**面向预训练数据的分布式调度、采集、清洗系统**

[![Status](https://img.shields.io/badge/status-local%20smoke%20ready-2ea44f)](tools/README.md)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Java](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)](https://openjdk.org/)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](deploy/docker-compose.yml)

**展示站点：<http://8.145.50.233:8090/>**

围绕全网 URL 发现与调度、复杂站点稳定采集和语料质量治理，构建从种子发现到训练数据交付的工程闭环。

</div>

---

## 目录

- [项目简介](#项目简介)
- [核心能力](#核心能力)
- [系统架构](#系统架构)
- [快速开始](#快速开始)
- [运行与验证](#运行与验证)
- [项目结构](#项目结构)
- [配置与部署](#配置与部署)
- [Scale 思考](#scale-思考)
- [测试](#测试)
- [参与贡献](#参与贡献)
- [许可证](#许可证)

## 项目简介

WebOne 面向大模型预训练语料生产，提供覆盖 URL 发现、优先级调度、分布式采集、质量评估与数据清洗的完整链路。系统通过 URL 规范化、去重、分域限速和多因子优先级策略，在有限抓取资源下持续扩大数据覆盖面，并优先获取高价值页面。

针对动态渲染、登录鉴权、访问频控和站点差异，WebOne 支持静态 HTTP、浏览器运行时、身份使用状态与站点插件等多种采集方式，并通过失败重试、状态回流和策略反馈保障任务稳定运行。采集结果经过原始数据归档、正文抽取、实时质量反馈、LLM 语料准入和离线清洗，形成从域名、Seed 到页面的多层级质量治理闭环。

```text
Seed / Policy
  -> URL Frontier
  -> Fetcher Pool
  -> Raw Object Storage
  -> Streaming Feedback + LLM Review + Batch Cleaning
  -> Training-ready Dataset
```

系统采用事件驱动架构：以 Redis 保存调度运行态，以 Kafka 解耦任务与结果，以 MinIO 归档原始页面和语料事实，以 Flink 和 Spark 分别承担实时反馈与离线数据处理，并通过 Vector、ClickHouse 和 Web Dashboard 提供跨服务监控、问题排查与数据追溯能力。

## 核心能力

| 能力 | 实现 |
|---|---|
| URL Frontier | URL 规范化、稳定哈希、去重、优先级队列、延迟重试、在途任务记录和 Domain Token Bucket |
| 分布式抓取 | Kafka Consumer Group 横向扩展，支持静态 HTTP、动态渲染和登录态运行时 |
| 插件路由 | 按站点选择抓取后端、签名逻辑、请求画像和身份策略，核心链路统一使用 `CrawlRequest -> CrawlResult` 数据结构 |
| 身份控制面 | 管理账号、Session、运行画像、上游代理和 Identity 使用状态，支持站点级登录态抓取 |
| 实时反馈 | Flink 按 Domain 聚合成功率、429、超时和延迟，输出短周期 `domain_feedback` |
| 策略闭环 | Policy Controller 保存 Domain/Seed 策略，并将 QPS、权重和 Token Bucket 参数写入 Frontier |
| 语料准入 | Cleaner Service 抽取正文并调用 LLM 评审，将结构化审核事实写入 MinIO |
| 离线治理 | Spark 执行清洗、去重、质量评分、Seed 新鲜度分析和训练语料导出 |
| 可观测性 | 结构化 JSONL 日志经 Vector 写入 ClickHouse，Dashboard 展示服务、Domain、Cleaner、Trace 与主机资源 |
| 本地验证 | 隔离 Smoke、Mock Site、临时 Topic 和清理工具，支持端到端链路回归 |

## 架构图

![WebOne 系统架构图](observability-ui/frontend/public/webone-architecture.svg)

### 数据闭环

1. Policy Controller 注册 Seed，并把到期任务和 Domain 策略写入 Redis。
2. Frontier 规范化和去重 URL，按 Domain 优先级、QPS 与队列水位向 `fetch_tasks` 派发任务。
3. Fetcher Consumer Group 领取任务，按插件选择 HTTP 或浏览器运行时；需要登录态时向 Identity Service 获取 Identity 使用状态。
4. Fetcher 将原始正文和元数据写入 MinIO，并把结构化结果发布到 `crawl_results`。
5. Frontier 消费结果，完成状态迁移、失败重试和新链接回流。
6. Flink 生成短周期传输质量反馈；Cleaner Service 与 Spark 生成语料质量、Seed 新鲜度和候选 Seed 反馈。
7. Policy Controller 合并反馈、更新策略，再将有效 QPS 和调度参数写回 Frontier。

## 快速开始

### 环境要求

运行最小端到端闭环需要：

- Docker Engine 或 Docker Desktop，并支持 Docker Compose v2。
- Python `3.11+`。
- Go `1.26+`，用于启动本地 `mock-site`。

开发全部模块时还需要 JDK `17`、Maven `3.9+` 和 Node.js `24+`。

### 1. 获取代码

```bash
git clone git@github.com:X1aoR0/WebOne-.git
cd WebOne-
```

### 2. 准备 Python 环境

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### 3. 启动最小基础设施

```bash
docker compose -f deploy/docker-compose.yml up -d \
  redis redpanda redpanda-init
```

确认服务正常：

```bash
docker compose -f deploy/docker-compose.yml ps
docker compose -f deploy/docker-compose.yml exec redpanda rpk topic list
```

### 4. 跑通端到端 Smoke

```bash
python tools/run_local_smoke.py
```

该命令会自动启动隔离的 `mock-site`，使用独立 Redis Namespace 和临时 Kafka Topic，验证：

```text
Seed 提交 -> Frontier 派发 -> Kafka -> Fetcher 抓取
-> Raw Storage -> crawl_results -> Frontier 状态回写 -> 新链接入队
```

运行结束后会自动清理临时 Redis Key、Kafka Topic 和 mock-site 进程。

## 运行与验证

### 完整本地核心栈

启动 Frontier、Fetcher、Redis、Kafka、MinIO、ClickHouse、Vector 和 Dashboard：

```bash
docker compose -f deploy/docker-compose.yml up -d --build
```

查看状态和日志：

```bash
docker compose -f deploy/docker-compose.yml ps
docker compose -f deploy/docker-compose.yml logs -f frontier fetcher
```

常用入口：

| 服务 | 地址 | 用途 |
|---|---|---|
| Dashboard | <http://localhost:8090> | 日志、Trace、Domain 与服务状态 |
| Kafka Console | <http://localhost:8088> | Topic、Consumer Group 和消息 |
| MinIO Console | <http://localhost:9001> | Raw/Silver 对象查看 |
| MinIO API | `http://localhost:9000` | S3 兼容对象存储 |
| ClickHouse HTTP | `http://localhost:8123` | 日志与指标查询 |
| Redis | `localhost:6379` | Frontier 运行态 |
| Kafka | `localhost:9092` | 任务、结果和反馈事件 |

停止服务但保留 Volume：

```bash
docker compose -f deploy/docker-compose.yml down
```

删除本地 Volume 和全部持久化数据：

```bash
docker compose -f deploy/docker-compose.yml down -v
```

> [!CAUTION]
> `down -v` 会永久删除本地 Redis、Kafka、MinIO 和 ClickHouse 数据。

### 对抗场景

验证 429 与 Frontier 死信状态：

```bash
python tools/run_local_smoke.py \
  --seed-path '/rate-limit?test_key={smoke_id}&limit=0' \
  --expect-status-code 429 \
  --expect-frontier-status dead \
  --no-expect-next-link
```

保留调试现场：

```bash
python tools/run_local_smoke.py \
  --keep-redis-keys \
  --keep-kafka-topics
```

清理残留环境：

```bash
python tools/run_local_smoke.py --cleanup-env
```

### 观测反馈事件

```bash
docker compose -f deploy/docker-compose.yml \
  --profile feedback up -d vector-feedback

docker compose -f deploy/docker-compose.yml exec redpanda \
  rpk topic consume domain_feedback --offset start
```

基础组件容器日志默认不采集，需要排障时显式启用：

```bash
docker compose -f deploy/docker-compose.yml \
  --profile infra-logs up -d vector-infra
```

## 项目结构

| 路径 | 职责 | 主要技术 | 文档 |
|---|---|---|---|
| `frontier/` | URL 规范化、去重、调度、重试、Kafka 派发与结果处理 | Python, Redis | [README](frontier/README.md) |
| `fetcher/` | 抓取核心、Backend/Plugin、浏览器运行时、Raw Storage | Python, Playwright, Crawlee | [README](fetcher/README.md) |
| `policy_controller/` | Domain/Seed 策略、反馈合并与 Redis 写入 | Python, MySQL, Kafka | [README](policy_controller/README.md) |
| `indentity/` | Identity、Session、代理、运行画像和身份使用控制 | Python, MySQL | [README](indentity/README.md) |
| `stream/` | Domain 实时质量窗口和传输反馈 | Java, Flink | [README](stream/README.md) |
| `cleaner-service/` | 常驻正文抽取、LLM 评审和语料准入 | Python, Kafka, MinIO | [README](cleaner-service/README.md) |
| `spark-tasks/` | 离线清洗、质量评分、Seed 分析和数据集导出 | Java, Spark | [README](spark-tasks/README.md) |
| `observability-ui/` | 只读运行控制台 | Go, React, TypeScript | [README](observability-ui/README.md) |
| `observability/` | ClickHouse Schema、Vector Pipeline 和查询脚本 | ClickHouse, Vector | [README](observability/README.md) |
| `mock-site/` | 静态页、动态页、429、签名和异常场景测试站 | Go | [README](mock-site/README.md) |
| `deploy/` | 本地 Compose、环境模板和运维工具 | Docker Compose | `docker-compose.yml` / `.env.example` |
| `tools/` | 本地端到端 Smoke 与辅助工具 | Python | [README](tools/README.md) |

## 配置与部署

### 本地配置

`deploy/docker-compose.yml` 提供开箱即用的开发默认值。内置示例账号只用于本机开发，不应直接用于公网或生产环境。

常用配置入口：

| 配置 | 位置 |
|---|---|
| 本地核心栈 | `deploy/docker-compose.yml` |
| ECS1 模板 | `deploy/ecs1.env.example` |
| ECS2 模板 | `deploy/ecs2.env.example` |
| ECS3 模板 | `deploy/ecs3.env.example` |
| Fetcher 插件路由 | `deploy/fetcher-plugins.ecs3.json` |
| ClickHouse Schema | `observability/clickhouse/schema.sql` |

### 分布式部署

仓库提供三节点拆分参考：

| 节点 | 主要服务 |
|---|---|
| ECS1 | Redis、Kafka、Frontier、Policy Controller、Policy MySQL、ClickHouse、Vector、Dashboard |
| ECS2 | Identity MySQL、MinIO、Identity Service、Flink Stream、Cleaner Service、Spark Tasks |
| ECS3 | 可横向扩展的 Fetcher Pool 与 Vector Agent |

## Scale 思考

WebOne 的 Scale 设计基于 separation of concerns：将任务入口、执行资源、站点限速、质量反馈和离线治理拆成独立层次，每一层只承担自己的约束，而不是把所有逻辑塞进一个爬虫进程。

- **入口可削峰**：Frontier 先在 Redis 中维护 ready / delayed / dispatched 状态，再按 pending target 向 Kafka 派发任务。Kafka 不是无限堆积的任务池，而是 Fetcher 的可控缓冲层。
- **执行层无状态化**：Fetcher 不保存 URL 队列和重访策略，只消费 `fetch_tasks`、抓取页面、写 Raw Storage、发布 `crawl_results`。因此新增 Fetcher 实例不需要迁移状态，加入同一个 Consumer Group 即可扩展执行能力。
- **站点压力独立控制**：Domain QPS、Token Bucket 和调度权重在 Frontier 层生效。即使 Fetcher 扩容，单个 Domain 的请求速率仍受策略约束，不会因为机器变多就压垮目标站点。
- **重任务和轻任务分流**：普通 HTTP 抓取、Playwright 渲染、登录态浏览器抓取的成本不同。Fetcher 通过 Backend / Plugin 分流，并对浏览器任务单独限制并发，让 CPU、内存、代理和身份使用状态都成为显式容量约束。
- **策略低频更新，调度高频执行**：Policy Controller 消费实时和离线反馈，更新 Seed 重访周期和 Domain 策略；Frontier 只读取已经生效的在线调度状态。策略决策不阻塞高频派发路径。
- **质量处理不阻塞抓取链路**：Cleaner Service 做常驻正文准备和抽样 LLM 评审，Spark Tasks 做离线批处理和聚合，Flink 做实时窗口反馈。抓取链路只产出事实，质量判断可以按实时、准实时、离线三种节奏扩展。
- **观测随节点扩展**：每个节点通过 Vector 输出日志和主机指标，ClickHouse / Dashboard 按 service、domain、trace、node 维度排查问题。扩容后仍能定位瓶颈是在 Kafka backlog、Domain 限速、Fetcher 资源、浏览器并发还是下游清洗。

因此，WebOne 的 Scale 能力来自清晰的瓶颈拆分：Kafka 分区决定领取并行度，Frontier 控制在途水位，Domain 策略控制站点压力，Fetcher Pool 提供执行资源，Cleaner / Spark / Flink 分担质量计算。

## 测试

各模块测试相互独立，建议先按改动范围执行，再运行更大范围验证。

### Python

```bash
(cd frontier && python3 -m pytest)
(cd fetcher && python3 -m pytest)
(cd policy_controller && python3 -m pytest)
(cd indentity && python3 -m pytest)
(cd cleaner-service && python3 -m pytest)
```

动态渲染专项：

```bash
(cd fetcher && python3 -m pytest tests/test_playwright_backend.py)
```

### Java

```bash
(cd stream && mvn test)
(cd spark-tasks && mvn test)
```

### Go

```bash
(cd mock-site && go test ./...)
(cd observability-ui/backend && go test ./...)
```

### Frontend

```bash
cd observability-ui/frontend
npm ci
npm run build
```

### 端到端

```bash
python tools/run_local_smoke.py
```

## 参与贡献

欢迎通过 Issue 或 Pull Request 改进调度、抓取插件、质量反馈、清洗任务、可观测性和文档。

提交前请：

1. 保持改动聚焦，并遵循现有模块边界。
2. 为行为变更补充对应单元测试或端到端验证。
3. 运行受影响模块的测试，并在 PR 中说明验证方式。
4. 不提交本地日志、数据集、凭证、构建产物或实验临时文件。

## 许可证

本仓库当前未声明开源许可证。除非仓库所有者另行授权，否则默认保留全部权利。
