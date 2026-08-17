package main

import (
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/X1aoR0/WebOne-/test/mock-site/internal/server"
)

func main() {
	os.Exit(run(loadConfig(), listenAndServe))
}

func loadConfig() server.Config {
	// 运行参数全部走环境变量，便于本地、Smoke Tool 和容器环境复用。
	return server.Config{
		Addr:          envOrDefault("MOCK_SITE_ADDR", ":8080"),
		SignSecret:    envOrDefault("MOCK_SITE_SIGN_SECRET", "change-me-mock-sign-secret"),
		SessionCookie: envOrDefault("MOCK_SITE_SESSION_COOKIE", "webone_session"),
		// /feed/ 无限翻页路径的每 domain 速率型限速。默认 1.5 rps / 3 burst,
		// 与 Flink 反馈判定尺度对齐(见 server.Config 注释)。设 0 关闭限速。
		FeedRateLimitRPS:   envFloatOrDefault("WEBONE_MOCK_RATELIMIT_RPS", 1.5),
		FeedRateLimitBurst: envFloatOrDefault("WEBONE_MOCK_RATELIMIT_BURST", 3),
	}
}

func newHTTPServer(cfg server.Config) *http.Server {
	// mock 站点只需要轻量 HTTP 服务；ReadHeaderTimeout 用来避免慢连接长期占住资源。
	return &http.Server{
		Addr:    cfg.Addr,
		Handler: server.New(cfg),
		// 客户端必须在 5 秒内把 HTTP 请求头发完
		ReadHeaderTimeout: 5 * time.Second,
	}
}

func listenAndServe(srv *http.Server) error {
	return srv.ListenAndServe()
}

func run(cfg server.Config, serve func(*http.Server) error) int {
	srv := newHTTPServer(cfg)

	slog.Info("mock site listening", "addr", cfg.Addr)
	if err := serve(srv); err != nil && err != http.ErrServerClosed {
		slog.Error("mock site stopped", "error", err)
		return 1
	}
	return 0
}

// envOrDefault 读取环境变量；未配置时使用本地开发默认值。
func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// envFloatOrDefault 读取浮点型环境变量；未配置或非法时使用默认值。
// 显式设为 "0" 会返回 0（用于关闭速率型限速）。
func envFloatOrDefault(key string, fallback float64) float64 {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || parsed < 0 {
		return fallback
	}
	return parsed
}
