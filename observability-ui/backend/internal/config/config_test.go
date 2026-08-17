package config

import (
	"testing"
	"time"
)

func TestLoadUsesDefaults_BitsUT(t *testing.T) {
	t.Setenv("WEBONE_DASHBOARD_ADDR", "")
	t.Setenv("WEBONE_ENV", "")
	t.Setenv("WEBONE_DASHBOARD_VERSION", "")
	t.Setenv("WEBONE_DASHBOARD_STATIC_DIR", "")
	t.Setenv("WEBONE_HEALTH_VECTOR_URL", "")
	t.Setenv("WEBONE_HEALTH_VECTOR_ECS2_URL", "")
	t.Setenv("WEBONE_HEALTH_VECTOR_ECS3_URL", "")
	t.Setenv("WEBONE_HEALTH_REDIS_ADDR", "")
	t.Setenv("WEBONE_HEALTH_REDIS_PASSWORD", "")
	t.Setenv("WEBONE_HEALTH_KAFKA_ADDR", "")
	t.Setenv("WEBONE_HEALTH_MINIO_URL", "")
	t.Setenv("WEBONE_HEALTH_FLINK_URL", "")
	t.Setenv("WEBONE_HEALTH_CLEANER_URL", "")
	t.Setenv("WEBONE_HOST_METRICS_ECS1_URL", "")
	t.Setenv("WEBONE_HOST_METRICS_ECS2_URL", "")
	t.Setenv("WEBONE_HOST_METRICS_ECS3_URL", "")
	t.Setenv("WEBONE_HEALTH_TIMEOUT_SECONDS", "")
	t.Setenv("WEBONE_CLICKHOUSE_ENDPOINT", "")
	t.Setenv("WEBONE_CLICKHOUSE_USER", "")
	t.Setenv("WEBONE_CLICKHOUSE_PASSWORD", "")
	t.Setenv("WEBONE_CLICKHOUSE_DATABASE", "")
	t.Setenv("WEBONE_DASHBOARD_DEFAULT_LIMIT", "")
	t.Setenv("WEBONE_DASHBOARD_MAX_LIMIT", "")
	t.Setenv("WEBONE_DASHBOARD_HTTP_TIMEOUT_SECONDS", "")
	t.Setenv("WEBONE_DASHBOARD_AUTH_USERNAME", "")
	t.Setenv("WEBONE_DASHBOARD_AUTH_PASSWORD", "")
	t.Setenv("WEBONE_DASHBOARD_SESSION_SECRET", "")
	t.Setenv("WEBONE_DASHBOARD_SESSION_TTL_HOURS", "")
	t.Setenv("WEBONE_DASHBOARD_SECURE_COOKIE", "")
	t.Setenv("WEBONE_CLEANER_MINIO_ENDPOINT", "")
	t.Setenv("WEBONE_CLEANER_MINIO_ACCESS_KEY", "")
	t.Setenv("WEBONE_CLEANER_MINIO_SECRET_KEY", "")
	t.Setenv("WEBONE_CLEANER_MINIO_BUCKET", "")
	t.Setenv("WEBONE_CLEANER_MINIO_PREFIX", "")
	t.Setenv("WEBONE_CLEANER_REVIEW_PREFIX", "")
	t.Setenv("WEBONE_CLEANER_MINIO_REGION", "")

	cfg := Load()

	if cfg.Addr != ":8090" {
		t.Fatalf("Addr = %q", cfg.Addr)
	}
	if cfg.Environment != "local" || cfg.Version != "dev" || cfg.StaticDir != "" {
		t.Fatalf("dashboard metadata = %+v", cfg)
	}
	if cfg.VectorHealthURL != "http://vector:8686/health" || cfg.ComponentTimeout != 3*time.Second {
		t.Fatalf("component health config = %+v", cfg)
	}
	if cfg.CleanerHealthURL != "" {
		t.Fatalf("cleaner health default = %q", cfg.CleanerHealthURL)
	}
	if cfg.ClickHouseEndpoint != "http://localhost:8123" || cfg.ClickHouseDatabase != "webone_observability" {
		t.Fatalf("clickhouse config = %+v", cfg)
	}
	if cfg.ClickHousePassword != "" {
		t.Fatalf("ClickHousePassword default = %q", cfg.ClickHousePassword)
	}
	if cfg.DefaultLimit != 50 || cfg.MaxLimit != 500 {
		t.Fatalf("limits = %d/%d", cfg.DefaultLimit, cfg.MaxLimit)
	}
	if cfg.HTTPTimeout != 10*time.Second {
		t.Fatalf("timeout = %s", cfg.HTTPTimeout)
	}
	if cfg.AuthUsername != "" || cfg.AuthPassword != "" || cfg.SessionSecret != "" ||
		cfg.SessionTTL != 12*time.Hour || cfg.SecureCookie {
		t.Fatalf("auth defaults = %+v", cfg)
	}
	if cfg.CleanerMinIOEndpoint != "" || cfg.CleanerMinIOBucket != "webone" ||
		cfg.CleanerMinIOPrefix != "silver/basic_text" ||
		cfg.CleanerReviewPrefix != "silver/llm_review" ||
		cfg.CleanerMinIORegion != "us-east-1" {
		t.Fatalf("cleaner minio defaults = %+v", cfg)
	}
}

func TestLoadReadsEnvironmentAndFallsBackForInvalidInts_BitsUT(t *testing.T) {
	t.Setenv("WEBONE_DASHBOARD_ADDR", ":19090")
	t.Setenv("WEBONE_ENV", "ecs")
	t.Setenv("WEBONE_DASHBOARD_VERSION", "abc123")
	t.Setenv("WEBONE_DASHBOARD_STATIC_DIR", "/srv/dashboard")
	t.Setenv("WEBONE_HEALTH_VECTOR_URL", "http://vector.local:8686/health")
	t.Setenv("WEBONE_HEALTH_VECTOR_ECS2_URL", "http://vector.ecs2:8686/health")
	t.Setenv("WEBONE_HEALTH_VECTOR_ECS3_URL", "http://vector.ecs3:8686/health")
	t.Setenv("WEBONE_HEALTH_REDIS_ADDR", "redis.local:6379")
	t.Setenv("WEBONE_HEALTH_REDIS_PASSWORD", "redis-secret")
	t.Setenv("WEBONE_HEALTH_KAFKA_ADDR", "kafka.local:9092")
	t.Setenv("WEBONE_HEALTH_MINIO_URL", "http://minio.local/health")
	t.Setenv("WEBONE_HEALTH_FLINK_URL", "http://flink.local/health")
	t.Setenv("WEBONE_HEALTH_CLEANER_URL", "http://cleaner.local/health")
	t.Setenv("WEBONE_HEALTH_IDENTITY_URL", "http://identity.local/health")
	t.Setenv("WEBONE_HEALTH_FRONTIER_URL", "http://frontier.local/health")
	t.Setenv("WEBONE_HEALTH_POLICY_URL", "http://policy.local/health")
	t.Setenv("WEBONE_HEALTH_POLICY_MYSQL_ADDR", "mysql.ecs1:3306")
	t.Setenv("WEBONE_HEALTH_IDENTITY_MYSQL_ADDR", "mysql.ecs2:3306")
	t.Setenv("WEBONE_HOST_METRICS_ECS1_URL", "http://vector.ecs1:9598/metrics")
	t.Setenv("WEBONE_HOST_METRICS_ECS2_URL", "http://vector.ecs2:9598/metrics")
	t.Setenv("WEBONE_HOST_METRICS_ECS3_URL", "http://vector.ecs3:9598/metrics")
	t.Setenv("WEBONE_HEALTH_TIMEOUT_SECONDS", "5")
	t.Setenv("WEBONE_CLICKHOUSE_ENDPOINT", "http://clickhouse.local:8123")
	t.Setenv("WEBONE_CLICKHOUSE_USER", "custom")
	t.Setenv("WEBONE_CLICKHOUSE_PASSWORD", "secret")
	t.Setenv("WEBONE_CLICKHOUSE_DATABASE", "db")
	t.Setenv("WEBONE_DASHBOARD_DEFAULT_LIMIT", "25")
	t.Setenv("WEBONE_DASHBOARD_MAX_LIMIT", "-1")
	t.Setenv("WEBONE_DASHBOARD_HTTP_TIMEOUT_SECONDS", "bad")
	t.Setenv("WEBONE_DASHBOARD_AUTH_USERNAME", "dashboard-admin")
	t.Setenv("WEBONE_DASHBOARD_AUTH_PASSWORD", "dashboard-password")
	t.Setenv("WEBONE_DASHBOARD_SESSION_SECRET", "session-secret")
	t.Setenv("WEBONE_DASHBOARD_SESSION_TTL_HOURS", "24")
	t.Setenv("WEBONE_DASHBOARD_SECURE_COOKIE", "true")
	t.Setenv("WEBONE_CLEANER_MINIO_ENDPOINT", "http://minio.local:9000")
	t.Setenv("WEBONE_CLEANER_MINIO_ACCESS_KEY", "minio-access")
	t.Setenv("WEBONE_CLEANER_MINIO_SECRET_KEY", "minio-secret")
	t.Setenv("WEBONE_CLEANER_MINIO_BUCKET", "cleaner-data")
	t.Setenv("WEBONE_CLEANER_MINIO_PREFIX", "silver/hourly")
	t.Setenv("WEBONE_CLEANER_REVIEW_PREFIX", "silver/reviews")
	t.Setenv("WEBONE_CLEANER_MINIO_REGION", "cn-test-1")

	cfg := Load()

	if cfg.Addr != ":19090" || cfg.ClickHouseEndpoint != "http://clickhouse.local:8123" {
		t.Fatalf("env config = %+v", cfg)
	}
	if cfg.Environment != "ecs" || cfg.Version != "abc123" || cfg.StaticDir != "/srv/dashboard" {
		t.Fatalf("dashboard metadata = %+v", cfg)
	}
	if cfg.RedisAddress != "redis.local:6379" || cfg.RedisPassword != "redis-secret" ||
		cfg.KafkaAddress != "kafka.local:9092" ||
		cfg.VectorECS2HealthURL != "http://vector.ecs2:8686/health" ||
		cfg.VectorECS3HealthURL != "http://vector.ecs3:8686/health" ||
		cfg.MinIOHealthURL != "http://minio.local/health" || cfg.FlinkHealthURL != "http://flink.local/health" ||
		cfg.CleanerHealthURL != "http://cleaner.local/health" ||
		cfg.IdentityHealthURL != "http://identity.local/health" ||
		cfg.FrontierHealthURL != "http://frontier.local/health" ||
		cfg.PolicyHealthURL != "http://policy.local/health" ||
		cfg.PolicyMySQLAddress != "mysql.ecs1:3306" ||
		cfg.IdentityMySQLAddress != "mysql.ecs2:3306" ||
		cfg.HostMetricsECS1URL != "http://vector.ecs1:9598/metrics" ||
		cfg.HostMetricsECS2URL != "http://vector.ecs2:9598/metrics" ||
		cfg.HostMetricsECS3URL != "http://vector.ecs3:9598/metrics" ||
		cfg.ComponentTimeout != 5*time.Second {
		t.Fatalf("component health config = %+v", cfg)
	}
	if cfg.ClickHouseUser != "custom" || cfg.ClickHousePassword != "secret" || cfg.ClickHouseDatabase != "db" {
		t.Fatalf("clickhouse auth config = %+v", cfg)
	}
	if cfg.DefaultLimit != 25 {
		t.Fatalf("DefaultLimit = %d", cfg.DefaultLimit)
	}
	if cfg.MaxLimit != 500 {
		t.Fatalf("MaxLimit = %d, want fallback 500", cfg.MaxLimit)
	}
	if cfg.HTTPTimeout != 10*time.Second {
		t.Fatalf("HTTPTimeout = %s, want fallback 10s", cfg.HTTPTimeout)
	}
	if cfg.AuthUsername != "dashboard-admin" || cfg.AuthPassword != "dashboard-password" ||
		cfg.SessionSecret != "session-secret" || cfg.SessionTTL != 24*time.Hour || !cfg.SecureCookie {
		t.Fatalf("auth config = %+v", cfg)
	}
	if cfg.CleanerMinIOEndpoint != "http://minio.local:9000" ||
		cfg.CleanerMinIOAccessKey != "minio-access" ||
		cfg.CleanerMinIOSecretKey != "minio-secret" ||
		cfg.CleanerMinIOBucket != "cleaner-data" ||
		cfg.CleanerMinIOPrefix != "silver/hourly" ||
		cfg.CleanerReviewPrefix != "silver/reviews" ||
		cfg.CleanerMinIORegion != "cn-test-1" {
		t.Fatalf("cleaner minio config = %+v", cfg)
	}
}
