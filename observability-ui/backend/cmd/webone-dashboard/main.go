package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/api"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/cleanerstore"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/clickhouse"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/components"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/config"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/policystore"
)

// 新增的Dashboard-ui服务
func main() {
	os.Exit(run(config.Load(), listenAndServe))
}

func run(cfg config.Config, serve func(*http.Server) error) int {
	// 主要是对接ClickHouse读取日志
	store := clickhouse.New(clickhouse.Config{
		Endpoint: cfg.ClickHouseEndpoint,
		User:     cfg.ClickHouseUser,
		Password: cfg.ClickHousePassword,
		Database: cfg.ClickHouseDatabase,
		Timeout:  cfg.HTTPTimeout,
	})
	handler := api.New(store, api.Config{
		DefaultLimit:  cfg.DefaultLimit,
		MaxLimit:      cfg.MaxLimit,
		Environment:   cfg.Environment,
		Version:       cfg.Version,
		StaticDir:     cfg.StaticDir,
		AuthUsername:  cfg.AuthUsername,
		AuthPassword:  cfg.AuthPassword,
		SessionSecret: cfg.SessionSecret,
		SessionTTL:    cfg.SessionTTL,
		SecureCookie:  cfg.SecureCookie,
		CleanerStore: cleanerstore.New(cleanerstore.Config{
			Endpoint:     cfg.CleanerMinIOEndpoint,
			AccessKey:    cfg.CleanerMinIOAccessKey,
			SecretKey:    cfg.CleanerMinIOSecretKey,
			Bucket:       cfg.CleanerMinIOBucket,
			Prefix:       cfg.CleanerMinIOPrefix,
			ReviewPrefix: cfg.CleanerReviewPrefix,
			Region:       cfg.CleanerMinIORegion,
			Timeout:      cfg.HTTPTimeout,
		}),
		PolicyStore: policystore.New(policystore.Config{
			Address:   cfg.RedisAddress,
			Password:  cfg.RedisPassword,
			Namespace: cfg.RedisNamespace,
			Timeout:   cfg.HTTPTimeout,
		}),
		ComponentProber: components.New(components.Config{
			VectorHealthURL:      cfg.VectorHealthURL,
			VectorECS2HealthURL:  cfg.VectorECS2HealthURL,
			VectorECS3HealthURL:  cfg.VectorECS3HealthURL,
			RedisAddress:         cfg.RedisAddress,
			RedisPassword:        cfg.RedisPassword,
			KafkaAddress:         cfg.KafkaAddress,
			MinIOHealthURL:       cfg.MinIOHealthURL,
			FlinkHealthURL:       cfg.FlinkHealthURL,
			CleanerHealthURL:     cfg.CleanerHealthURL,
			IdentityHealthURL:    cfg.IdentityHealthURL,
			FrontierHealthURL:    cfg.FrontierHealthURL,
			PolicyHealthURL:      cfg.PolicyHealthURL,
			PolicyMySQLAddress:   cfg.PolicyMySQLAddress,
			IdentityMySQLAddress: cfg.IdentityMySQLAddress,
			Timeout:              cfg.ComponentTimeout,
		}),
		HostMetrics: components.NewHostMetricsCollector(components.HostMetricsConfig{
			ECS1URL: cfg.HostMetricsECS1URL,
			ECS2URL: cfg.HostMetricsECS2URL,
			ECS3URL: cfg.HostMetricsECS3URL,
			Timeout: cfg.ComponentTimeout,
		}),
	})
	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	slog.Info("webone dashboard listening", "addr", cfg.Addr)
	if err := serve(server); err != nil && err != http.ErrServerClosed {
		slog.Error("webone dashboard stopped", "error", err)
		return 1
	}
	return 0
}

func listenAndServe(server *http.Server) error {
	return server.ListenAndServe()
}
