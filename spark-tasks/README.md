# WebOne Spark Tasks

`spark-tasks` 是 WebOne 的离线数据处理模块，使用 Spark 从 Raw Storage 和 Cleaner Service 数据集生成正文、质量特征、拒绝记录、Top 文档及控制面反馈。

## 职责

- 读取 Fetcher 产生的 raw metadata 和 body。
- 使用 Jsoup 容错解析 HTML，生成基础文本和主体正文。
- 计算文本、链接密度、模板残留和重复等质量特征。
- 输出 clean documents、rejected documents、Top documents 和批次指标。
- 聚合 Cleaner Service 的 `llm_review` 数据集。
- 向 Kafka 发布 Domain 长期质量反馈。
- 发现高出链 Seed candidate。
- 对已注册 Seed 做链接集合 diff，发布 freshness feedback。

Spark Tasks 是按分区运行的一次性批任务，不消费在线抓取任务，也不直接修改 Frontier。

## 架构图

![WebOne Spark Tasks 架构图](spark-tasks-architecture.svg)

- Spark Tasks 是按分区运行的一次性批任务，不消费 `fetch_tasks` 或 `crawl_results`。
- Raw Storage 不可覆盖；离线重跑必须写入独立版本或分区。
- Cleaner Service 负责逐文档 LLM 准入，Spark Tasks 负责跨文档聚合、离线数据集与低频控制面反馈。
- 只有 Seed Freshness 通过 JDBC 查询 Policy MySQL 的 `seed_url` 并维护 `seed_link_snapshot`；其他反馈只写 Kafka。

```text
MinIO raw/crawl
  -> metadata/body join
  -> DOM parse + main content extraction
  -> quality features + filtering
  -> clean/rejected/top/metrics datasets
  -> Kafka domain_feedback / cleaner_seed_*

MinIO silver/llm_review
  -> hourly aggregation
  -> review reports + domain quality feedback
```

## 目录

```text
src/main/java/webone/cleaner/
  CleanerJob.java                    主离线清洗入口
  CleanerConfig.java                 清洗任务参数
  CleaningTransforms.java            Spark DAG 与转换
  BasicTextParser.java               Jsoup 文本抽取
  QualityFeatures.java               质量特征
  QualityScorer.java                 质量评分
  DomainQualityFeedbackProcessor.java Domain 反馈
  SeedCandidateProcessor.java        Seed 候选
  SeedFreshnessProcessor.java        Seed 新鲜度
  LlmReviewBatchJob.java             LLM Review 小时任务
src/test/java/webone/cleaner/        单元测试
docker-entrypoint.sh                 容器 spark-submit 入口
```

## 构建与测试

要求 JDK `17` 和 Maven `3.9+`：

```bash
cd spark-tasks
mvn test
mvn package
```

主 JAR：

```text
target/webone-cleaner-0.1.0-SNAPSHOT.jar
```

## 本地文件任务

Spark 依赖在 Maven 中标记为 `provided`，因此应通过本机 `spark-submit` 或模块容器运行，而不是直接执行 `java -jar`。本机已安装 Spark `3.5.x` 时，可从仓库根目录运行：

```bash
spark-submit \
  --class webone.cleaner.CleanerJob \
  --master 'local[*]' \
  spark-tasks/target/webone-cleaner-0.1.0-SNAPSHOT.jar \
  --metadata-input spark-tasks/data/raw_crawl_events.jsonl \
  --output /tmp/webone-cleaner-output \
  --output-format json
```

如果提供正文目录，任务会按 `url_hash` 将 metadata 与 body 关联：

```bash
spark-submit \
  --class webone.cleaner.CleanerJob \
  --master 'local[*]' \
  spark-tasks/target/webone-cleaner-0.1.0-SNAPSHOT.jar \
  --metadata-input /path/to/meta \
  --body-input /path/to/html \
  --output /tmp/webone-cleaner-output \
  --output-format parquet
```

输出子目录：

```text
clean_documents/
rejected_documents/
top_documents/
metrics/
```

## MinIO 任务

容器入口通过 `spark-submit` 注入 S3A 配置。必要环境变量：

```text
WEBONE_MINIO_ENDPOINT
WEBONE_MINIO_ACCESS_KEY
WEBONE_MINIO_SECRET_KEY
WEBONE_CLEANER_METADATA_INPUT
WEBONE_CLEANER_BODY_INPUT
WEBONE_CLEANER_OUTPUT
```

示例：

```bash
docker compose \
  -f deploy/docker-compose.yml \
  run --rm \
  -e WEBONE_MINIO_ENDPOINT=http://minio:9000 \
  -e WEBONE_MINIO_ACCESS_KEY=<access-key> \
  -e WEBONE_MINIO_SECRET_KEY=<secret-key> \
  spark-tasks \
  --metadata-input 's3a://webone/raw/crawl/date=2026-08-16/hour=10/meta/' \
  --body-input 's3a://webone/raw/crawl/date=2026-08-16/hour=10/html/' \
  --output 's3a://webone/silver/cleaner/date=2026-08-16/hour=10/'
```

首次运行前构建镜像：

```bash
docker compose \
  -f deploy/docker-compose.yml \
  build spark-tasks
```

云端环境变量可参考 [`deploy/ecs2.env.example`](../deploy/ecs2.env.example)，本地服务编排见 [`deploy/docker-compose.yml`](../deploy/docker-compose.yml)。

## 关键配置

命令行参数优先于环境变量：

| 参数 | 环境变量 | 默认值 |
|---|---|---|
| `--metadata-input` | `WEBONE_CLEANER_METADATA_INPUT` | 必填 |
| `--body-input` | `WEBONE_CLEANER_BODY_INPUT` | 空 |
| `--output` | `WEBONE_CLEANER_OUTPUT` | 必填 |
| `--output-format` | `WEBONE_CLEANER_OUTPUT_FORMAT` | `parquet` |
| `--master` | `WEBONE_CLEANER_MASTER` | `local[*]` |
| `--shuffle-partitions` | `WEBONE_CLEANER_SHUFFLE_PARTITIONS` | `16` |
| `--domain-quality-enabled` | `WEBONE_CLEANER_DOMAIN_QUALITY_ENABLED` | `false` |
| `--seed-candidate-enabled` | `WEBONE_CLEANER_SEED_CANDIDATE_ENABLED` | `false` |
| `--seed-freshness-enabled` | `WEBONE_CLEANER_SEED_FRESHNESS_ENABLED` | `false` |
| `--feedback-kafka-bootstrap` | `WEBONE_CLEANER_FEEDBACK_KAFKA_BOOTSTRAP` | 空 |
| `--feedback-window-end-ms` | `WEBONE_CLEANER_FEEDBACK_WINDOW_END_MS` | 当前时间 |

启用 Seed Freshness 时还必须提供 Policy MySQL JDBC URL、用户和密码。

## LLM Review 小时任务

`LlmReviewBatchJob` 读取 Cleaner Service 的 `silver/llm_review` 分区，生成离线聚合结果和 Domain 质量反馈。容器运行时可切换主类：

```bash
docker compose \
  -f deploy/docker-compose.yml \
  run --rm \
  -e WEBONE_CLEANER_MAIN_CLASS=webone.cleaner.LlmReviewBatchJob \
  -e WEBONE_MINIO_ENDPOINT=http://minio:9000 \
  -e WEBONE_MINIO_ACCESS_KEY=<access-key> \
  -e WEBONE_MINIO_SECRET_KEY=<secret-key> \
  spark-tasks \
  --review-input 's3a://webone/silver/llm_review/date=2026-08-16/hour=10/' \
  --output 's3a://webone/gold/llm_review/date=2026-08-16/hour=10/' \
  --feedback-kafka-bootstrap 'redpanda:9092'
```

当启用 Domain 质量反馈时，输入路径应包含 `date=YYYY-MM-DD/hour=HH`，任务据此确定反馈窗口；也可显式传入 `--feedback-window-end-ms`。

## Kafka 输出

| Topic | 用途 |
|---|---|
| `domain_feedback` | Domain 长期清洗/LLM 质量反馈 |
| `cleaner_seed_candidate` | 高出链页面 Seed 候选 |
| `cleaner_seed_freshness` | 已注册 Seed 的链接变化 |

Policy Controller 是这些反馈的消费方和最终策略决策者。
