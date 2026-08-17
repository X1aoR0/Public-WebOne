package main

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/config"
)

func TestRunReturnsZeroWhenServerCloses_BitsUT(t *testing.T) {
	cfg := config.Config{
		Addr:               ":0",
		ClickHouseEndpoint: "http://localhost:8123",
		DefaultLimit:       50,
		MaxLimit:           500,
		HTTPTimeout:        time.Second,
	}

	code := run(cfg, func(server *http.Server) error {
		if server.Addr != ":0" {
			t.Fatalf("server addr = %q", server.Addr)
		}
		if server.Handler == nil {
			t.Fatal("server handler is nil")
		}
		return http.ErrServerClosed
	})

	if code != 0 {
		t.Fatalf("code = %d, want 0", code)
	}
}

func TestRunReturnsOneWhenServerFails_BitsUT(t *testing.T) {
	code := run(config.Config{Addr: ":0"}, func(*http.Server) error {
		return errors.New("listen failed")
	})

	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
}
