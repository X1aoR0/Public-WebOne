# WebOne Cleaner Service

`cleaner-service` 是 WebOne 的常驻语料准入服务。它消费 Kafka `crawl_results`，从 MinIO 读取原始页面，准备可供模型审查的正文输入，并将逐文档 LLM 质量判断写回 MinIO。

Cleaner Service 负责逐文档准入；跨文档聚合、Seed 分析和离线数据集产出由 [`spark-tasks`](../spark-tasks/) 负责。

## 架构图

![WebOne Cleaner Service 架构图](cleaner-service-overview.svg)

### 处理顺序

1. 消费并解析一条 `crawl_results`，投影为最小 `CrawlResultRef`。
2. 根据 Domain 和 `url_hash` 执行确定性抽样；未命中时直接提交 Offset，不读取 Body、不写 Review。
3. 命中抽样后检查状态码和 `body_path`，不符合要求时生成本地 `reject`。
4. 从 MinIO 读取 Raw Body，提取可见文本；文本过短时生成本地 `reject`。
5. 合格页面调用 LLM，校验结构化结果，并写入 `silver/llm_review`。
6. Review 路径只有在 MinIO 写入成功后才同步提交 Kafka Offset；解析、读取、LLM 或写入失败均不提交。

## 目录

```text
src/cleaner_service/
  cli.py                 CLI 入口
  config.py              WEBONE_* 配置
  worker.py              Kafka -> MinIO Worker
  minio_body.py          Raw Body 读取
  prepare.py             LLM 输入准备
  review.py              Reviewer 接口与 Stub
  review_schema/             LLM 输出格式
  minio_writer.py        Review JSON 写入
  paths.py               数据集对象路径
  health.py              健康状态服务
tests/                   单元测试
cleaner-service-overview.svg 架构概览
```

## 安装

要求 Python `3.11+`：

```bash
python3 -m pip install -e ./cleaner-service
```

## 配置

| 环境变量 | 默认值 | 用途 |
|---|---|---|
| `WEBONE_ENV` | `local` | 环境标识 |
| `WEBONE_KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka 地址 |
| `WEBONE_CRAWL_RESULTS_TOPIC` | `crawl_results` | 输入 Topic |
| `WEBONE_CLEANER_SERVICE_GROUP_ID` | `webone-cleaner-service` | Consumer Group |
| `WEBONE_OBJECT_ENDPOINT` | `localhost:9000` | MinIO/S3 端点 |
| `WEBONE_OBJECT_BUCKET` | `webone` | Bucket |
| `WEBONE_OBJECT_ACCESS_KEY` | `webone` | Access Key |
| `WEBONE_OBJECT_SECRET_KEY` | 空 | Secret Key |
| `WEBONE_LLM_BASE_URL` | 空 | OpenAI-compatible LLM API |
| `WEBONE_LLM_MODEL` | 空 | 模型名 |
| `WEBONE_LLM_API_KEY` | 空 | LLM API Key |
| `WEBONE_CLEANER_MIN_PREPARED_CHARS` | `100` | 最小可审查文本长度 |
| `WEBONE_CLEANER_REVIEW_SAMPLE_RATE` | `10` | 普通 Domain 抽样分母 |
| `WEBONE_CLEANER_PRIORITY_DOMAINS` | 空 | 始终审查的 Domain 列表 |
| `WEBONE_CLEANER_OUTPUT_ROOT_PREFIX` | 空 | 输出对象前缀 |
| `WEBONE_CLEANER_HEALTH_PORT` | `18084` | 健康端口 |

API Key 不应写入仓库或命令历史，部署时通过环境变量或 Secret 注入。

## 启动 Worker

先启动 Kafka 和 MinIO：

```bash
docker compose -f deploy/docker-compose.yml up -d \
  redpanda redpanda-init minio minio-init
```

使用外部 LLM Reviewer：

```bash
WEBONE_LLM_API_KEY=replace-me \
WEBONE_LLM_BASE_URL=https://llm.example.com \
WEBONE_LLM_MODEL=review-model \
WEBONE_OBJECT_ENDPOINT=localhost:9000 \
webone-cleaner-service worker-loop
```

本地验证可使用 Stub：

```bash
webone-cleaner-service worker-loop \
  --reviewer stub \
  --max-iterations 1
```

Worker 启动后默认提供 `http://localhost:18084/health`。

## 单文档调试

准备一份 `crawl_result` JSON 和对应 body 文件：

```bash
webone-cleaner-service process-one-json \
  --crawl-result-json ./crawl-result.json \
  --body-file ./page.html \
  --reviewer stub
```

增加 `--write-minio` 会按照数据集路径规则写入 MinIO。

检查配置：

```bash
webone-cleaner-service health
```

## 抽样规则

当前生产循环不会对每个页面都调用 LLM：

- Priority Domain 不参与降采样；通过状态码、Body 和文本长度规则后始终调用 LLM。
- 其他 Domain 先按 `WEBONE_CLEANER_REVIEW_SAMPLE_RATE` 和 `url_hash` 做确定性抽样。
- 未抽中的消息直接提交 Offset，不读取 Body，也不写 `llm_review`；这一步发生在状态码等本地过滤之前。
- 命中抽样后，非 200 或缺少 `body_path` 的页面生成本地 `reject`。
- 读取 Body 并准备可见文本后，文本过短的页面生成本地 `reject`。

LLM API、响应解析或 MinIO 写入失败不等价于语料拒绝。格式错误返回 `invalid_message`，外部调用或存储异常返回 `failed`；两者都不提交当前 Offset。

## 输出

第一版输出数据集：

```text
silver/llm_review/date=YYYY-MM-DD/hour=HH/
```

记录包含来源 URL、Domain、准备文本、body hash、模型信息、decision、page type、score、confidence、reason 和可选 `training_text`。

## 测试

```bash
cd cleaner-service
python3 -m pytest
```
