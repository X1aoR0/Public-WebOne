# WebOne Policy Controller

`policy_controller` 是 WebOne 的调度控制面，维护 Seed 重访策略和 Domain 调度策略，消费实时与离线质量反馈，并把生效配置同步到 Frontier Redis。

## 职责

- 在 MySQL 中维护 Seed URL、重访间隔和下一次抓取时间。
- 在 MySQL 中维护 Domain 的权重、基础 QPS、QPS 倍率和 Token Bucket 容量。
- 消费 Kafka `domain_feedback`，合并 Flink 实时抓取质量反馈。
- 消费 `cleaner_seed_candidate` 和 `cleaner_seed_freshness`，更新 Seed 集合与重访周期。
- 将到期 Seed 和 Domain 策略写入 Frontier Redis。
- 拒绝重复或乱序反馈，避免旧窗口覆盖新状态。

Policy Controller 不直接抓取网页，也不执行 URL 队列调度。MySQL 保存可长期维护的策略数据，Redis 保存 Frontier 当前调度所需的在线状态。

## 架构图

![WebOne Policy Controller 架构图](policy-controller-architecture.svg)

## 目录

```text
src/policy_controller/
  cli.py                       CLI 与 worker 编排
  controller.py                Seed/Domain 策略规则
  models.py                    策略与反馈模型
  mysql_store.py               MySQL 策略存储
  redis_writer.py              Frontier Redis 同步
  kafka/feedback_handler.py    Domain 反馈消费
  kafka/seed_feedback_handler.py Seed 反馈消费
  health.py                    Liveness 服务
tests/                         单元测试
```

## 本地运行

要求 Python `3.11+`、MySQL、Redis 和 Kafka。从仓库根目录安装依赖：

```bash
python3 -m pip install -e ./frontier -e ./policy_controller
```

数据库连接参数可以使用 CLI 参数或环境变量：

| 环境变量 | 默认值 |
|---|---|
| `WEBONE_MYSQL_HOST` | `127.0.0.1` |
| `WEBONE_MYSQL_PORT` | `3306` |
| `WEBONE_MYSQL_USER` | `webone` |
| `WEBONE_MYSQL_PASSWORD` | 空 |
| `WEBONE_POLICY_MYSQL_DATABASE` | `webone_policy` |

## 初始化策略

注册 Seed：

```bash
webone-policy-controller \
  --mysql-password replace-me \
  register-seed \
  --url https://example.com/news \
  --revisit-interval-seconds 3600
```

设置默认 Domain Policy：

```bash
webone-policy-controller \
  --mysql-password replace-me \
  set-default-domain-policy \
  --redis-url redis://localhost:6379/0 \
  --weight 1 \
  --qps 0.5 \
  --token-bucket-cap 2
```

设置指定 Domain：

```bash
webone-policy-controller \
  --mysql-password replace-me \
  set-domain-policy \
  --redis-url redis://localhost:6379/0 \
  --domain example.com \
  --weight 10 \
  --qps 2 \
  --token-bucket-cap 4
```

## 启动 Worker

```bash
webone-policy-controller \
  --mysql-password replace-me \
  worker \
  --redis-url redis://localhost:6379/0 \
  --redis-namespace webone:frontier \
  --kafka-bootstrap localhost:9092
```

Worker 同时运行：

1. Domain 反馈消费循环。
2. Seed candidate/freshness 反馈消费循环。
3. 到期 Seed 写入 Frontier Redis 的循环。

默认 liveness 地址为 `http://localhost:18083/health`。

## Kafka Topic

| Topic | 生产者 | 用途 |
|---|---|---|
| `domain_feedback` | Stream / Spark Tasks | Domain 短周期健康与长期质量反馈 |
| `cleaner_seed_candidate` | Spark Tasks | 高出链页面的 Seed 候选 |
| `cleaner_seed_freshness` | Spark Tasks | Seed 链接集合变化与新鲜度反馈 |

## 一致性说明

- 更新 Domain Policy 时先提交 MySQL，再事务性更新 Redis。
- 如果 Redis 更新失败，MySQL 中的策略记录仍保留；重新执行相同命令即可重试写入 Redis。
- 每类反馈使用窗口结束时间做幂等水位，旧窗口不会覆盖新状态。
- `domain="*"` 表示默认策略，新 Domain 会从其复制基础参数后建立独立状态。

## 测试

```bash
cd policy_controller
python3 -m pytest
```
