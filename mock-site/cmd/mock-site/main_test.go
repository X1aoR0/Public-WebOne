package main

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/X1aoR0/WebOne-/test/mock-site/internal/server"
)

func TestEnvOrDefault_BitsUT(t *testing.T) {
	const key = "MOCK_SITE_TEST_ENV"

	// t.Setenv 会在子测试结束后自动恢复环境变量，避免用例之间互相污染。
	t.Run("returns fallback when variable is empty", func(t *testing.T) {
		t.Setenv(key, "")

		got := envOrDefault(key, "fallback")

		if got != "fallback" {
			t.Fatalf("envOrDefault() = %q, want %q", got, "fallback")
		}
	})

	t.Run("returns environment value when present", func(t *testing.T) {
		t.Setenv(key, "configured")

		got := envOrDefault(key, "fallback")

		if got != "configured" {
			t.Fatalf("envOrDefault() = %q, want %q", got, "configured")
		}
	})
}

func TestLoadConfig_BitsUT(t *testing.T) {
	// loadConfig 聚合所有运行时环境变量，分别验证默认值和显式配置。
	t.Run("uses defaults when env is empty", func(t *testing.T) {
		t.Setenv("MOCK_SITE_ADDR", "")
		t.Setenv("MOCK_SITE_SIGN_SECRET", "")
		t.Setenv("MOCK_SITE_SESSION_COOKIE", "")
		t.Setenv("WEBONE_MOCK_RATELIMIT_RPS", "")
		t.Setenv("WEBONE_MOCK_RATELIMIT_BURST", "")

		got := loadConfig()

		if got.Addr != ":8080" {
			t.Fatalf("Addr = %q, want :8080", got.Addr)
		}
		if got.SignSecret != "change-me-mock-sign-secret" {
			t.Fatalf("SignSecret = %q, want change-me-mock-sign-secret", got.SignSecret)
		}
		if got.SessionCookie != "webone_session" {
			t.Fatalf("SessionCookie = %q, want webone_session", got.SessionCookie)
		}
		if got.FeedRateLimitRPS != 1.5 || got.FeedRateLimitBurst != 3 {
			t.Fatalf("feed rate limit = %v/%v, want 1.5/3", got.FeedRateLimitRPS, got.FeedRateLimitBurst)
		}
	})

	t.Run("uses configured env values", func(t *testing.T) {
		t.Setenv("MOCK_SITE_ADDR", ":18080")
		t.Setenv("MOCK_SITE_SIGN_SECRET", "secret")
		t.Setenv("MOCK_SITE_SESSION_COOKIE", "session")
		t.Setenv("WEBONE_MOCK_RATELIMIT_RPS", "8")
		t.Setenv("WEBONE_MOCK_RATELIMIT_BURST", "20")

		got := loadConfig()

		want := server.Config{
			Addr:               ":18080",
			SignSecret:         "secret",
			SessionCookie:      "session",
			FeedRateLimitRPS:   8,
			FeedRateLimitBurst: 20,
		}
		if got != want {
			t.Fatalf("loadConfig() = %#v", got)
		}
	})
}

func TestNewHTTPServer_BitsUT(t *testing.T) {
	// 这里只验证 server 的确定性配置，不启动真实监听端口。
	got := newHTTPServer(server.Config{
		Addr:          ":19090",
		SignSecret:    "secret",
		SessionCookie: "session",
	})

	if got.Addr != ":19090" {
		t.Fatalf("Addr = %q, want :19090", got.Addr)
	}
	if got.Handler == nil {
		t.Fatal("Handler = nil, want configured handler")
	}
	if got.ReadHeaderTimeout != 5*time.Second {
		t.Fatalf("ReadHeaderTimeout = %s, want 5s", got.ReadHeaderTimeout)
	}
}

func TestRun_BitsUT(t *testing.T) {
	cfg := server.Config{Addr: ":0"}

	// run 通过注入 serve 函数覆盖启动结果，避免单测绑定真实网络端口。
	t.Run("returns zero when server closes normally", func(t *testing.T) {
		got := run(cfg, func(srv *http.Server) error {
			if srv.Addr != cfg.Addr {
				t.Fatalf("server Addr = %q, want %q", srv.Addr, cfg.Addr)
			}
			return http.ErrServerClosed
		})

		if got != 0 {
			t.Fatalf("run() = %d, want 0", got)
		}
	})

	t.Run("returns one when listen fails", func(t *testing.T) {
		listenErr := errors.New("listen failed")

		got := run(cfg, func(*http.Server) error {
			return listenErr
		})

		if got != 1 {
			t.Fatalf("run() = %d, want 1", got)
		}
	})
}
