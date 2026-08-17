# WebOne Observability UI

WebOne 的只读运行控制台，统一展示：

- Project：项目定位、端到端链路、部署拓扑、模块实现和面试讲述提纲。
- Overview：日志量、错误量、活跃服务、Domain 与趋势。
- Services：服务日志量、WARN/ERROR、Top Event 和最近活跃时间。
- ECS Resource Status：两台 ECS 的 CPU、内存、根盘、Load 与 Uptime。
- Domains：Flink `domain_feedback` 的质量窗口、成功率、限速倍率。
- Cleaner：按小时展示 Cleaner 质量分最高的 10 条正文，可切换小时并展开全文。
- Logs：按时间、服务、事件、Trace、URL、Domain 检索并分页查看。
- Trace：按 `trace_id` 还原跨服务事件时间线。

## 架构图

![WebOne Observability UI 架构图](./observability-ui-architecture.svg)

运行时由一个 Go 进程同时提供 React SPA 和受认证保护的只读 API。API 通过独立适配器查询
ClickHouse、MinIO、Redis 和各节点 Vector exporter，并以并发健康探针补充跨组件实时状态。
Vector 将服务日志、Trace 与主机指标汇入观测链路，Dashboard 不写业务状态，也不参与在线控制闭环。

默认查询只展示业务事件日志。顶部“基础组件日志”开关用于按需显示
`event=container_log` 的 Redis、Redpanda、ClickHouse 等容器日志；对应采集器默认不启动，
需要使用 Compose `infra-logs` profile 显式开启。

## 本地运行

推荐由 Compose 启动完整依赖：

```bash
docker compose -f deploy/docker-compose.yml up -d --build clickhouse redpanda vector dashboard
```

访问：

```text
http://localhost:8090
```

也可以前后端分开开发：

```bash
cd observability-ui/backend
go run ./cmd/webone-dashboard

cd observability-ui/frontend
npm run dev
```

Vite 会把 `/api` 代理到 `http://localhost:8090`。

## 单镜像

`Dockerfile` 使用多阶段构建：

```text
Node -> Vite dist
Go -> dashboard binary
Alpine -> binary + static assets
```

运行时只有一个 Go 进程，对外暴露 `8090`，不需要 Nginx 或 Node。

关键环境变量：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `WEBONE_DASHBOARD_ADDR` | `:8090` | HTTP 监听地址 |
| `WEBONE_DASHBOARD_STATIC_DIR` | `/app/public` | Vite 静态资源目录 |
| `WEBONE_ENV` | `local` | 页面显示的环境 |
| `WEBONE_DASHBOARD_VERSION` | `dev` | 页面显示的镜像/代码版本 |
| `WEBONE_CLICKHOUSE_ENDPOINT` | `http://localhost:8123` | ClickHouse HTTP 地址 |
| `WEBONE_CLICKHOUSE_DATABASE` | `webone_observability` | 数据库 |
| `WEBONE_CLICKHOUSE_USER` | `webone` | 查询用户 |
| `WEBONE_CLICKHOUSE_PASSWORD` | 空 | 查询密码 |
| `WEBONE_DASHBOARD_AUTH_USERNAME` | 空 | Dashboard 登录账号 |
| `WEBONE_DASHBOARD_AUTH_PASSWORD` | 空 | Dashboard 登录密码 |
| `WEBONE_DASHBOARD_SESSION_SECRET` | 空 | HMAC 会话签名密钥，建议至少 32 个随机字节 |
| `WEBONE_DASHBOARD_SESSION_TTL_HOURS` | `12` | 登录会话有效期 |
| `WEBONE_DASHBOARD_SECURE_COOKIE` | `false` | HTTPS 环境必须设为 `true` |
| `WEBONE_HOST_METRICS_ECS1_URL` | 空 | ECS1 Vector Prometheus exporter |
| `WEBONE_HOST_METRICS_ECS2_URL` | 空 | ECS2 Vector Prometheus exporter |
| `WEBONE_HOST_METRICS_ECS3_URL` | 空 | ECS3 Vector Prometheus exporter |
| `WEBONE_CLEANER_MINIO_ENDPOINT` | 空 | Cleaner 产物所在 MinIO API 地址 |
| `WEBONE_CLEANER_MINIO_ACCESS_KEY` | 空 | MinIO 只读访问账号 |
| `WEBONE_CLEANER_MINIO_SECRET_KEY` | 空 | MinIO 访问密钥 |
| `WEBONE_CLEANER_MINIO_BUCKET` | `webone` | Cleaner 产物 bucket |
| `WEBONE_CLEANER_MINIO_PREFIX` | `silver/basic_text` | 小时 run 前缀 |

Cleaner 每个小时作业会在原输出目录追加 `top_documents/part-*.json`，Dashboard
只读取这份最多 10 行的轻量快照，不扫描整份 Parquet。历史小时如果是在该能力上线前生成，
需要回填同结构的 `top_documents` 目录后才会出现在小时选择器中。

## ECS 资源监控

当前规模只有两台 ECS，Services 页面直接复用每台机器上的 Vector：

```text
host_metrics -> prometheus_exporter -> Dashboard /api/hosts
```

Vector 每 5 秒读取宿主机 `/proc`、`/sys`、根文件系统和 `/data`，Dashboard 每 10 秒拉取实时指标。
CPU 使用率根据连续两次 counter 差值计算；第一次请求会显示 `sampling`。该方案适合当前实时状态查看，
不保存历史指标。后续需要历史趋势、告警规则和容量分析时，再增加 Prometheus + Grafana。

Vector 还会从 `/sys/class/block` 导出块设备容量，因此未格式化或未挂载的数据盘不会消失：
Services 会显示设备容量和 `Unmounted`；数据盘挂载到 `/data` 后自动切换为实际使用量与使用率。

## 云端访问

ECS1 Compose 强制要求配置 Dashboard 登录账号、密码和会话密钥。未登录用户只能访问
静态登录页和 `/api/health`，日志、Trace、服务状态及组件详情 API 都会返回 `401`。

Dashboard 当前可通过 `WEBONE_DASHBOARD_BIND_ADDRESS=0.0.0.0` 绑定公网端口。安全组应只允许
可信来源访问 `8090`。如果需要长期向多人开放，应配置域名和 HTTPS，并将
`WEBONE_DASHBOARD_SECURE_COOKIE` 改为 `true`。

也可以把监听地址改回 `127.0.0.1`，通过 SSH 隧道访问：

```bash
ssh -L 8090:127.0.0.1:8090 root@<ECS1_PUBLIC_IP>
```

然后访问：

```text
http://localhost:8090
```

ClickHouse `8123` 只允许 VPC 内访问，不要暴露给公网。
