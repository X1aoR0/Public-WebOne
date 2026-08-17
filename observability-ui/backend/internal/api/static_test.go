package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSPAHandlerServesAssetsAndFallsBackToIndex_BitsUT(t *testing.T) {
	staticDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(staticDir, "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staticDir, "index.html"), []byte("<main>dashboard</main>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staticDir, "assets", "app.js"), []byte("console.log('ok')"), 0o644); err != nil {
		t.Fatal(err)
	}

	handler := spaHandler(staticDir)
	assetRecorder := httptest.NewRecorder()
	handler.ServeHTTP(assetRecorder, httptest.NewRequest(http.MethodGet, "/assets/app.js", nil))
	if assetRecorder.Code != http.StatusOK || !strings.Contains(assetRecorder.Body.String(), "console.log") {
		t.Fatalf("asset response: status=%d body=%q", assetRecorder.Code, assetRecorder.Body.String())
	}
	if !strings.Contains(assetRecorder.Header().Get("Cache-Control"), "immutable") {
		t.Fatalf("asset cache header = %q", assetRecorder.Header().Get("Cache-Control"))
	}

	fallbackRecorder := httptest.NewRecorder()
	handler.ServeHTTP(fallbackRecorder, httptest.NewRequest(http.MethodGet, "/domains/example.com", nil))
	if fallbackRecorder.Code != http.StatusOK || !strings.Contains(fallbackRecorder.Body.String(), "dashboard") {
		t.Fatalf("fallback response: status=%d body=%q", fallbackRecorder.Code, fallbackRecorder.Body.String())
	}
	if fallbackRecorder.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("fallback cache header = %q", fallbackRecorder.Header().Get("Cache-Control"))
	}

	indexRecorder := httptest.NewRecorder()
	handler.ServeHTTP(indexRecorder, httptest.NewRequest(http.MethodGet, "/", nil))
	if indexRecorder.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("index cache header = %q", indexRecorder.Header().Get("Cache-Control"))
	}
}
