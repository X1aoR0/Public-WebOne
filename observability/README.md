# WebOne Observability

`observability` 维护 WebOne 的统一日志字段、Vector 采集管线、ClickHouse Schema 和常用排障查询。业务模块只输出结构化日志，不直接依赖 ClickHouse。

## 职责

- 定义跨模块 JSONL 日志字段、事件名和错误类型。
- 使用 Vector 采集 `logs/*.jsonl` 和主机指标。
- 将服务日志写入 ClickHouse。
- 可选消费 Kafka `domain_feedback`，生成 Domain 质量指标。
- 可选采集 Docker 基础组件日志。
- 提供按 Trace、URL、Domain 和错误类型查询的 SQL 与脚本。

大对象仍保存在 MinIO；ClickHouse 只保存结构化事实和对象引用。

## 架构图

![WebOne Observability 架构图](./observability-architecture.svg)

主 Vector Agent 默认采集各节点业务 JSONL 日志，完成解析、字段规范化、节点标记和磁盘缓冲后
写入 ClickHouse `service_logs`。Vector Feedback 将 Kafka `domain_feedback` 转为
`domain_quality_metrics`；Vector Infra 仅在排查基础组件时按需启动。主机指标走独立的
实时 metrics endpoint 旁路，不写入 ClickHouse，也不保留历史。

## 目录

```text
clickhouse/schema.sql          表结构
vector/vector.toml            默认业务日志与主机指标
vector/vector-feedback.toml   Kafka Domain 反馈
vector/vector-infra.toml      基础组件日志
queries/                      常用 SQL
scripts/logs.sh               查询封装
```

## 启动

从仓库根目录启动 ClickHouse、Vector 和 Dashboard：

```bash
docker compose -f deploy/docker-compose.yml up -d \
  clickhouse vector dashboard
```

默认入口：

| 服务 | 地址 |
|---|---|
| Dashboard | <http://localhost:8090> |
| ClickHouse HTTP | <http://localhost:8123> |
| Vector Metrics Endpoint | <http://localhost:9598/metrics> |

首次创建 ClickHouse Volume 时，Compose 会自动执行 `clickhouse/schema.sql`。

## 可选管线

采集 Kafka Domain 反馈：

```bash
docker compose -f deploy/docker-compose.yml \
  --profile feedback up -d vector-feedback
```

临时采集 Docker 基础组件日志：

```bash
docker compose -f deploy/docker-compose.yml \
  --profile infra-logs up -d vector-infra
```

基础组件日志默认关闭，避免 Redis、Kafka、ClickHouse 等日志淹没业务事件。

## 日志字段

每条日志是一行 JSON，最小字段包括：

```json
{
  "ts": "2026-08-16T10:20:30.123Z",
  "service": "fetcher",
  "node": "local",
  "level": "INFO",
  "event": "fetch_succeeded",
  "message": "fetch completed",
  "trace_id": "trace-001",
  "env": "local",
  "version": "dev"
}
```

能获得时应同时输出：

```text
url_hash
normalized_url
domain
task_id
kafka_topic
kafka_partition
kafka_offset
status_code
error_type
latency_ms
body_object_key
```

## 常用查询

```bash
observability/scripts/logs.sh recent 20
observability/scripts/logs.sh failures 20
observability/scripts/logs.sh trace trace-001
observability/scripts/logs.sh url url-hash-001
observability/scripts/logs.sh domain-errors 30
```

也可以直接执行 SQL：

```bash
export WEBONE_CLICKHOUSE_PASSWORD=<your-clickhouse-password>
docker compose -f deploy/docker-compose.yml exec -T clickhouse \
  clickhouse-client \
  --user webone \
  --password "${WEBONE_CLICKHOUSE_PASSWORD:?set WEBONE_CLICKHOUSE_PASSWORD}" \
  < observability/queries/recent_logs.sql
```

## 排障顺序

1. 使用 `recent` 确认系统最近事件。
2. 使用 `failures` 定位结构化错误。
3. 按 `trace_id` 串联一次任务。
4. 按 `url_hash` 查看同一 URL 的历史。
5. 按 Domain 汇总近期错误。
6. 根据 `body_object_key` 到 MinIO 检查原始对象。

## 配置校验

Vector 配置由 Compose Healthcheck 执行 `vector validate`。修改配置后可重建相关服务：

```bash
docker compose -f deploy/docker-compose.yml up -d --force-recreate vector
```
