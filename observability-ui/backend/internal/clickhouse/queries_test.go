package clickhouse

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOverviewCombinesSummaryBreakdownsAndTrend_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(body)
		query := string(body)
		isCrawledURLQuery := strings.Contains(query, "uniqExactIf(url_hash")
		if !isCrawledURLQuery && r.URL.Query().Get("param_minutes") != "15" {
			t.Fatalf("param_minutes = %q", r.URL.Query().Get("param_minutes"))
		}
		switch {
		case strings.Contains(query, "countIf(level = 'WARN')"):
			_, _ = fmt.Fprint(w, `{"total_logs":10,"warn_count":2,"error_count":1,"active_services":3,"active_domains":4,"last_error_at":"2026-07-31T10:00:00.000Z"}`+"\n")
		case isCrawledURLQuery:
			_, _ = fmt.Fprint(w, `{"total_crawled_urls":1234}`+"\n")
		case strings.Contains(query, "level AS name"):
			_, _ = fmt.Fprint(w, `{"name":"INFO","count":7}`+"\n"+`{"name":"WARN","count":2}`+"\n")
		case strings.Contains(query, "error_type AS name"):
			_, _ = fmt.Fprint(w, `{"name":"rate_limited","count":2}`+"\n")
		case strings.Contains(query, "domain AS name"):
			_, _ = fmt.Fprint(w, `{"name":"example.com","count":3}`+"\n")
		case strings.Contains(query, "toStartOfMinute"):
			_, _ = fmt.Fprint(w, `{"minute":"2026-07-31T10:00:00Z","count":5}`+"\n")
		default:
			t.Fatalf("unexpected query: %s", query)
		}
	}))
	defer server.Close()

	client := New(Config{Endpoint: server.URL})
	overview, err := client.Overview(context.Background(), 15, false)
	if err != nil {
		t.Fatal(err)
	}

	if overview.WindowMinutes != 15 || overview.TotalLogs != 10 || overview.TotalCrawledURL != 1234 ||
		overview.WarnCount != 2 || overview.ErrorCount != 1 {
		t.Fatalf("overview summary = %+v", overview)
	}
	if overview.LastErrorAt == "" || len(overview.LevelCounts) != 2 || len(overview.LogTrend) != 1 {
		t.Fatalf("overview details = %+v", overview)
	}
}

func TestFacetsReturnsDistinctFilterValues_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(body)
		query := string(body)
		switch {
		case strings.Contains(query, "service AS value"):
			_, _ = fmt.Fprint(w, `{"value":"fetcher"}`+"\n")
		case strings.Contains(query, "level AS value"):
			_, _ = fmt.Fprint(w, `{"value":"WARN"}`+"\n")
		case strings.Contains(query, "event AS value"):
			_, _ = fmt.Fprint(w, `{"value":"fetch_failed"}`+"\n")
		case strings.Contains(query, "error_type AS value"):
			_, _ = fmt.Fprint(w, `{"value":"rate_limited"}`+"\n")
		default:
			t.Fatalf("unexpected query: %s", query)
		}
	}))
	defer server.Close()

	client := New(Config{Endpoint: server.URL})
	facets, err := client.Facets(context.Background(), 30, false)
	if err != nil {
		t.Fatal(err)
	}

	if len(facets.Services) != 1 || facets.Services[0] != "fetcher" {
		t.Fatalf("facets = %+v", facets)
	}
	if facets.Levels[0] != "WARN" || facets.Events[0] != "fetch_failed" || facets.ErrorTypes[0] != "rate_limited" {
		t.Fatalf("facets = %+v", facets)
	}
}

func TestDomainErrorsReturnsEmptySliceForNoRows_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(body)
		if !strings.Contains(string(body), "GROUP BY domain, service, error_type") {
			t.Fatalf("query = %s", string(body))
		}
	}))
	defer server.Close()

	client := New(Config{Endpoint: server.URL})
	rows, err := client.DomainErrors(context.Background(), 30, false)
	if err != nil {
		t.Fatal(err)
	}
	if rows == nil || len(rows) != 0 {
		t.Fatalf("rows = %+v", rows)
	}
}
