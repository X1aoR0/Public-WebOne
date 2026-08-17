package config

import (
	"os"
	"strconv"
	"time"
)

// Config 保存 dashboard API 的本地运行配置。
type Config struct {
	Addr                  string
	Environment           string
	Version               string
	StaticDir             string
	VectorHealthURL       string
	VectorECS2HealthURL   string
	VectorECS3HealthURL   string
	RedisAddress          string
	RedisPassword         string
	RedisNamespace        string
	KafkaAddress          string
	MinIOHealthURL        string
	FlinkHealthURL        string
	CleanerHealthURL      string
	IdentityHealthURL     string
	FrontierHealthURL     string
	PolicyHealthURL       string
	PolicyMySQLAddress    string
	IdentityMySQLAddress  string
	HostMetricsECS1URL    string
	HostMetricsECS2URL    string
	HostMetricsECS3URL    string
	ComponentTimeout      time.Duration
	ClickHouseEndpoint    string
	ClickHouseUser        string
	ClickHousePassword    string
	ClickHouseDatabase    string
	DefaultLimit          int
	MaxLimit              int
	HTTPTimeout           time.Duration
	AuthUsername          string
	AuthPassword          string
	SessionSecret         string
	SessionTTL            time.Duration
	SecureCookie          bool
	CleanerMinIOEndpoint  string
	CleanerMinIOAccessKey string
	CleanerMinIOSecretKey string
	CleanerMinIOBucket    string
	CleanerMinIOPrefix    string
	CleanerReviewPrefix   string
	CleanerMinIORegion    string
}

// Load 从环境变量读取配置；未配置时使用本地开发默认值。
func Load() Config {
	return Config{
		Addr:                  envOrDefault("WEBONE_DASHBOARD_ADDR", ":8090"),
		Environment:           envOrDefault("WEBONE_ENV", "local"),
		Version:               envOrDefault("WEBONE_DASHBOARD_VERSION", "dev"),
		StaticDir:             envOrDefault("WEBONE_DASHBOARD_STATIC_DIR", ""),
		VectorHealthURL:       envOrDefault("WEBONE_HEALTH_VECTOR_URL", "http://vector:8686/health"),
		VectorECS2HealthURL:   envOrDefault("WEBONE_HEALTH_VECTOR_ECS2_URL", ""),
		VectorECS3HealthURL:   envOrDefault("WEBONE_HEALTH_VECTOR_ECS3_URL", ""),
		RedisAddress:          envOrDefault("WEBONE_HEALTH_REDIS_ADDR", ""),
		RedisPassword:         envOrDefault("WEBONE_HEALTH_REDIS_PASSWORD", ""),
		RedisNamespace:        envOrDefault("WEBONE_FRONTIER_REDIS_NAMESPACE", "webone:frontier"),
		KafkaAddress:          envOrDefault("WEBONE_HEALTH_KAFKA_ADDR", ""),
		MinIOHealthURL:        envOrDefault("WEBONE_HEALTH_MINIO_URL", ""),
		FlinkHealthURL:        envOrDefault("WEBONE_HEALTH_FLINK_URL", ""),
		CleanerHealthURL:      envOrDefault("WEBONE_HEALTH_CLEANER_URL", ""),
		IdentityHealthURL:     envOrDefault("WEBONE_HEALTH_IDENTITY_URL", ""),
		FrontierHealthURL:     envOrDefault("WEBONE_HEALTH_FRONTIER_URL", ""),
		PolicyHealthURL:       envOrDefault("WEBONE_HEALTH_POLICY_URL", ""),
		PolicyMySQLAddress:    envOrDefault("WEBONE_HEALTH_POLICY_MYSQL_ADDR", ""),
		IdentityMySQLAddress:  envOrDefault("WEBONE_HEALTH_IDENTITY_MYSQL_ADDR", ""),
		HostMetricsECS1URL:    envOrDefault("WEBONE_HOST_METRICS_ECS1_URL", ""),
		HostMetricsECS2URL:    envOrDefault("WEBONE_HOST_METRICS_ECS2_URL", ""),
		HostMetricsECS3URL:    envOrDefault("WEBONE_HOST_METRICS_ECS3_URL", ""),
		ComponentTimeout:      time.Duration(envIntOrDefault("WEBONE_HEALTH_TIMEOUT_SECONDS", 3)) * time.Second,
		ClickHouseEndpoint:    envOrDefault("WEBONE_CLICKHOUSE_ENDPOINT", "http://localhost:8123"),
		ClickHouseUser:        envOrDefault("WEBONE_CLICKHOUSE_USER", "webone"),
		ClickHousePassword:    envOrDefault("WEBONE_CLICKHOUSE_PASSWORD", ""),
		ClickHouseDatabase:    envOrDefault("WEBONE_CLICKHOUSE_DATABASE", "webone_observability"),
		DefaultLimit:          envIntOrDefault("WEBONE_DASHBOARD_DEFAULT_LIMIT", 50),
		MaxLimit:              envIntOrDefault("WEBONE_DASHBOARD_MAX_LIMIT", 500),
		HTTPTimeout:           time.Duration(envIntOrDefault("WEBONE_DASHBOARD_HTTP_TIMEOUT_SECONDS", 10)) * time.Second,
		AuthUsername:          envOrDefault("WEBONE_DASHBOARD_AUTH_USERNAME", ""),
		AuthPassword:          envOrDefault("WEBONE_DASHBOARD_AUTH_PASSWORD", ""),
		SessionSecret:         envOrDefault("WEBONE_DASHBOARD_SESSION_SECRET", ""),
		SessionTTL:            time.Duration(envIntOrDefault("WEBONE_DASHBOARD_SESSION_TTL_HOURS", 12)) * time.Hour,
		SecureCookie:          envBoolOrDefault("WEBONE_DASHBOARD_SECURE_COOKIE", false),
		CleanerMinIOEndpoint:  envOrDefault("WEBONE_CLEANER_MINIO_ENDPOINT", ""),
		CleanerMinIOAccessKey: envOrDefault("WEBONE_CLEANER_MINIO_ACCESS_KEY", ""),
		CleanerMinIOSecretKey: envOrDefault("WEBONE_CLEANER_MINIO_SECRET_KEY", ""),
		CleanerMinIOBucket:    envOrDefault("WEBONE_CLEANER_MINIO_BUCKET", "webone"),
		CleanerMinIOPrefix:    envOrDefault("WEBONE_CLEANER_MINIO_PREFIX", "silver/basic_text"),
		CleanerReviewPrefix:   envOrDefault("WEBONE_CLEANER_REVIEW_PREFIX", "silver/llm_review"),
		CleanerMinIORegion:    envOrDefault("WEBONE_CLEANER_MINIO_REGION", "us-east-1"),
	}
}

func envOrDefault(key string, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

func envBoolOrDefault(key string, fallback bool) bool {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}
	return parsed
}
