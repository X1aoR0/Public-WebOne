# WebOne Stream

`stream` 是 WebOne 的实时抓取质量反馈模块。它使用 Flink 消费 Kafka `crawl_results`，按 Domain 和事件时间窗口聚合抓取结果，再将质量反馈写入 `domain_feedback`。

## 职责

- 解析 Fetcher 输出的 `crawl_results` JSON。
- 从 `final_url` 派生 Domain，并按 Domain 分区。
- 以 `fetched_at` 为事件时间执行滚动窗口聚合。
- 统计成功率、403、429、超时、5xx 和延迟。
- 根据连续窗口状态生成可解释的 QPS 倍率建议。
- 将 `domain_feedback` 以 at-least-once 语义写回 Kafka。
- 提供轻量 liveness HTTP 端点。

Stream 只生成反馈建议，不直接修改 Frontier。Policy Controller 消费反馈、更新策略并写入 Redis。

## 架构图

![WebOne Stream 架构图](stream-architecture.svg)

## 目录

```text
src/main/java/webone/stream/
  CrawlQualityJob.java             Flink 作业入口与配置
  CrawlResultEvent.java            输入事件模型
  CrawlResultEventParser.java      容错解析
  DomainQualityAggregate.java      窗口统计
  DomainQualityWindowFunction.java 窗口与连续状态
  DomainFeedbackPolicy.java        反馈规则
  DomainFeedback.java              输出事件
  HealthServer.java                Liveness
src/test/java/webone/stream/       单元测试
```

## 构建与测试

要求 JDK `17` 和 Maven `3.9+`：

```bash
cd stream
mvn test
mvn package
```

打包后生成可直接运行的 fat JAR：

```text
target/webone-stream-0.1.0-SNAPSHOT.jar
```

## 本地运行

从仓库根目录启动 Kafka：

```bash
docker compose -f deploy/docker-compose.yml up -d \
  redpanda redpanda-init
```

运行作业并将反馈打印到 stdout：

```bash
java -jar stream/target/webone-stream-0.1.0-SNAPSHOT.jar \
  --bootstrap-servers localhost:9092 \
  --topic crawl_results \
  --sink print \
  --window-seconds 60 \
  --watermark-out-of-orderness-seconds 10
```

写回 Kafka：

```bash
java -jar stream/target/webone-stream-0.1.0-SNAPSHOT.jar \
  --bootstrap-servers localhost:9092 \
  --topic crawl_results \
  --feedback-topic domain_feedback \
  --group-id webone-stream-local \
  --sink kafka
```

默认 liveness 地址为 `http://localhost:18081/health`。

## 配置

命令行参数优先于环境变量：

| 参数 | 环境变量 | 默认值 |
|---|---|---|
| `--bootstrap-servers` | `WEBONE_KAFKA_BOOTSTRAP` | `localhost:9092` |
| `--topic` | `WEBONE_CRAWL_RESULTS_TOPIC` | `crawl_results` |
| `--feedback-topic` | `WEBONE_DOMAIN_FEEDBACK_TOPIC` | `domain_feedback` |
| `--group-id` | `WEBONE_STREAM_GROUP_ID` | `webone-stream-local` |
| `--sink` | `WEBONE_STREAM_SINK` | `kafka` |
| `--window-seconds` | `WEBONE_STREAM_WINDOW_SECONDS` | `300` |
| `--watermark-out-of-orderness-seconds` | `WEBONE_STREAM_WATERMARK_OUT_OF_ORDERNESS_SECONDS` | `60` |
| `--parallelism` | `WEBONE_STREAM_PARALLELISM` | `1` |
| `--health-port` | `WEBONE_STREAM_HEALTH_PORT` | `18081` |

`--sink` 只接受 `kafka` 或 `print`。

## 反馈规则

当前策略按窗口样本和连续健康状态输出建议：

- 样本不足时输出 `insufficient_data`，不主动放大流量。
- 单个异常窗口输出降级建议。
- 连续异常窗口进一步降低 QPS multiplier。
- 健康窗口恢复后逐步回到 `1.0`。
- 403、429、timeout 和 5xx 分开统计并给出稳定 reason。

同一 Domain 的消息使用 Domain 作为 Kafka Key。下游仍以窗口结束时间做幂等，防止重放的旧反馈覆盖新策略。
