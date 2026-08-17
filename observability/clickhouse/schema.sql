CREATE DATABASE IF NOT EXISTS webone_observability;
--- 核心日志表结构
CREATE TABLE IF NOT EXISTS webone_observability.service_logs
(
    ts DateTime64(3, 'UTC'),
    service LowCardinality(String),
    node LowCardinality(String) DEFAULT '',
    level LowCardinality(String),
    event LowCardinality(String),
    trace_id String DEFAULT '',
    url_hash String DEFAULT '',
    normalized_url String DEFAULT '',
    domain LowCardinality(String) DEFAULT '',
    message String DEFAULT '',
    error_type LowCardinality(String) DEFAULT '',
    attrs String DEFAULT '{}',
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (service, node, event, ts, trace_id, url_hash, normalized_url)
TTL toDateTime(ts) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

--- Flink domain 聚合指标。
CREATE TABLE IF NOT EXISTS webone_observability.domain_quality_metrics
(
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    domain LowCardinality(String),
    health_state LowCardinality(String) DEFAULT '',
    reason LowCardinality(String) DEFAULT '',
    total_count UInt64 DEFAULT 0,
    success_count UInt64 DEFAULT 0,
    timeout_count UInt64 DEFAULT 0,
    http_4xx_count UInt64 DEFAULT 0,
    http_5xx_count UInt64 DEFAULT 0,
    avg_latency_ms Float64 DEFAULT 0,
    max_latency_ms UInt32 DEFAULT 0,
    success_rate Float64 DEFAULT 0,
    timeout_rate Float64 DEFAULT 0,
    quota_multiplier Float64 DEFAULT 1,
    consecutive_bad_windows UInt32 DEFAULT 0,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (domain, window_start, window_end)
TTL toDateTime(window_start) + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;
