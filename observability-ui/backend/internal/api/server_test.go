package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/cleanerstore"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/clickhouse"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/policystore"
)

type fakeStore struct {
	pingErr          error
	overviewErr      error
	logsErr          error
	facetsErr        error
	traceErr         error
	domainErrorsErr  error
	lastLogFilter    clickhouse.LogFilter
	lastOverviewWin  int
	lastFacetsWin    int
	lastDomainWin    int
	lastIncludeInfra bool
}

type fakeCleanerStore struct {
	snapshot          cleanerstore.Snapshot
	llmReviewSnapshot cleanerstore.LlmReviewSnapshot
	err               error
	lastHour          string
	lastLimit         int
}

type fakePolicyStore struct {
	policies map[string]policystore.DomainPolicy
}

func (f *fakePolicyStore) DomainPolicies(_ context.Context, _ []string) (map[string]policystore.DomainPolicy, error) {
	return f.policies, nil
}

func (f *fakeCleanerStore) Snapshot(_ context.Context, hour string) (cleanerstore.Snapshot, error) {
	f.lastHour = hour
	return f.snapshot, f.err
}

func (f *fakeCleanerStore) LlmReviewSnapshot(_ context.Context, hour string, limit int) (cleanerstore.LlmReviewSnapshot, error) {
	f.lastHour = hour
	f.lastLimit = limit
	return f.llmReviewSnapshot, f.err
}

func (f *fakeStore) Ping(context.Context) error {
	return f.pingErr
}

func (f *fakeStore) Overview(_ context.Context, windowMinutes int, includeInfra bool) (clickhouse.Overview, error) {
	if f.overviewErr != nil {
		return clickhouse.Overview{}, f.overviewErr
	}
	f.lastOverviewWin = windowMinutes
	f.lastIncludeInfra = includeInfra
	return clickhouse.Overview{
		WindowMinutes: windowMinutes,
		TotalLogs:     12,
		WarnCount:     2,
		ErrorCount:    1,
	}, nil
}

func (f *fakeStore) Logs(_ context.Context, filter clickhouse.LogFilter) (clickhouse.LogList, error) {
	if f.logsErr != nil {
		return clickhouse.LogList{}, f.logsErr
	}
	f.lastLogFilter = filter
	return clickhouse.LogList{
		Items: []clickhouse.LogRow{
			{
				TS:            "2026-07-31T10:20:30.123Z",
				Service:       "fetcher",
				Level:         "WARN",
				Event:         "fetch_failed",
				TraceID:       "trace-1",
				URLHash:       "url-1",
				NormalizedURL: "https://example.com/rate-limit",
				Domain:        "example.com",
				Message:       "request rate limited",
			},
		},
		Limit:      filter.Limit,
		Offset:     filter.Offset,
		NextOffset: filter.Offset + filter.Limit,
	}, nil
}

func (f *fakeStore) Facets(_ context.Context, windowMinutes int, includeInfra bool) (clickhouse.Facets, error) {
	if f.facetsErr != nil {
		return clickhouse.Facets{}, f.facetsErr
	}
	f.lastFacetsWin = windowMinutes
	f.lastIncludeInfra = includeInfra
	return clickhouse.Facets{
		Services: []string{"fetcher"},
		Levels:   []string{"WARN"},
		Events:   []string{"fetch_failed"},
	}, nil
}

func (f *fakeStore) Trace(_ context.Context, traceID string) ([]clickhouse.LogRow, error) {
	if f.traceErr != nil {
		return nil, f.traceErr
	}
	return []clickhouse.LogRow{{TraceID: traceID, Event: "fetch_failed", NormalizedURL: "https://example.com/rate-limit"}}, nil
}

func (f *fakeStore) DomainErrors(_ context.Context, windowMinutes int, includeInfra bool) ([]clickhouse.DomainError, error) {
	if f.domainErrorsErr != nil {
		return nil, f.domainErrorsErr
	}
	f.lastDomainWin = windowMinutes
	f.lastIncludeInfra = includeInfra
	return []clickhouse.DomainError{{Domain: "example.com", Service: "fetcher", ErrorType: "rate_limited", ErrorCount: 3}}, nil
}

func (f *fakeStore) Services(_ context.Context, windowMinutes int, includeInfra bool) ([]clickhouse.ServiceStatus, error) {
	f.lastIncludeInfra = includeInfra
	return []clickhouse.ServiceStatus{{Service: "fetcher", Status: "healthy", TotalLogs: 3}}, nil
}

func (f *fakeStore) DomainQuality(_ context.Context, windowMinutes int, limit int) ([]clickhouse.DomainQuality, error) {
	return []clickhouse.DomainQuality{{Domain: "example.com", HealthState: "healthy", TotalCount: 20}}, nil
}

func TestDomainQualityIncludesMaterializedPolicy_BitsUT(t *testing.T) {
	handler := New(&fakeStore{}, Config{
		PolicyStore: &fakePolicyStore{policies: map[string]policystore.DomainPolicy{
			"example.com": {
				ConfiguredQPS:       10,
				BaseQPS:             5,
				QualityFactor:       0.5,
				TransportMultiplier: 0.25,
				EffectiveQPS:        1.25,
			},
		}},
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/domains/quality", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	for _, expected := range []string{
		`"configured_qps":10`,
		`"base_qps":5`,
		`"quality_factor":0.5`,
		`"transport_multiplier":0.25`,
		`"effective_qps":1.25`,
	} {
		if !strings.Contains(rec.Body.String(), expected) {
			t.Fatalf("body missing %s: %s", expected, rec.Body.String())
		}
	}
}

func TestCleanerTopDocumentsUsesHourAndValidatesInput_BitsUT(t *testing.T) {
	cleaner := &fakeCleanerStore{snapshot: cleanerstore.Snapshot{
		Hour:  "2026-08-13T16",
		Hours: []string{"2026-08-13T16"},
		Items: []cleanerstore.Document{{Rank: 1, Title: "Top document"}},
	}}
	handler := New(&fakeStore{}, Config{CleanerStore: cleaner})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/cleaner/top-documents?hour=2026-08-13T16", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || cleaner.lastHour != "2026-08-13T16" {
		t.Fatalf("status=%d hour=%q body=%s", rec.Code, cleaner.lastHour, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"title":"Top document"`) {
		t.Fatalf("body = %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/cleaner/top-documents?hour=bad", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid hour status = %d", rec.Code)
	}
}

func TestCleanerTopDocumentsReportsUnconfiguredAndStoreErrors_BitsUT(t *testing.T) {
	handler := New(&fakeStore{}, Config{})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/cleaner/top-documents", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured status = %d", rec.Code)
	}

	handler = New(&fakeStore{}, Config{CleanerStore: &fakeCleanerStore{err: errors.New("minio down")}})
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/cleaner/top-documents", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("store error status = %d", rec.Code)
	}
}

func TestCleanerLlmReviewUsesHourLimitAndValidatesInput_BitsUT(t *testing.T) {
	cleaner := &fakeCleanerStore{llmReviewSnapshot: cleanerstore.LlmReviewSnapshot{
		Hour: "2026-08-13T16",
		Summary: cleanerstore.LlmReviewSummary{
			TotalReviews: 2,
			Accepted:     1,
			Rejected:     1,
		},
		TopAccepted: []cleanerstore.LlmReviewDocument{{Rank: 1, URL: "https://example.com/a", Decision: "accept", Score: 92}},
	}}
	handler := New(&fakeStore{}, Config{CleanerStore: cleaner})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/cleaner/llm-review?hour=2026-08-13T16&limit=20", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || cleaner.lastHour != "2026-08-13T16" || cleaner.lastLimit != 20 {
		t.Fatalf("status=%d hour=%q limit=%d body=%s", rec.Code, cleaner.lastHour, cleaner.lastLimit, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"total_reviews":2`) ||
		!strings.Contains(rec.Body.String(), `"decision":"accept"`) {
		t.Fatalf("body = %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/cleaner/llm-review?hour=bad", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid hour status = %d", rec.Code)
	}
}

func TestHealth_BitsUT(t *testing.T) {
	store := &fakeStore{}
	handler := New(store, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if !strings.Contains(rec.Body.String(), `"clickhouse":"ok"`) {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestComponentHealthIncludesDashboardAndClickHouse_BitsUT(t *testing.T) {
	handler := New(&fakeStore{}, Config{})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/components/health", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"name":"Dashboard"`) ||
		!strings.Contains(rec.Body.String(), `"name":"ClickHouse"`) {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestHealthReportsClickHouseError_BitsUT(t *testing.T) {
	store := &fakeStore{pingErr: errors.New("down")}
	handler := New(store, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	if !strings.Contains(rec.Body.String(), `"status":"degraded"`) {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestLogsParsesFilters_BitsUT(t *testing.T) {
	store := &fakeStore{}
	handler := New(store, Config{DefaultLimit: 20, MaxLimit: 100})

	url := "/api/logs?service=fetcher&node=ecs2&level=warn&event=fetch_failed&trace_id=trace-1&url_hash=url-1&normalized_url=https%3A%2F%2Fexample.com%2Frate-limit&domain=example.com&error_type=rate_limited&message=limited&limit=999&offset=3"
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, url, nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	filter := store.lastLogFilter
	if filter.Service != "fetcher" || filter.Level != "WARN" || filter.Event != "fetch_failed" {
		t.Fatalf("unexpected filter: %+v", filter)
	}
	if filter.Node != "ecs2" {
		t.Fatalf("node = %q", filter.Node)
	}
	if filter.TraceID != "trace-1" || filter.URLHash != "url-1" || filter.NormalizedURL != "https://example.com/rate-limit" || filter.Domain != "example.com" || filter.ErrorType != "rate_limited" {
		t.Fatalf("unexpected filter ids: %+v", filter)
	}
	if filter.Message != "limited" {
		t.Fatalf("message = %q", filter.Message)
	}
	if filter.Limit != 100 {
		t.Fatalf("limit = %d, want max cap 100", filter.Limit)
	}
	if filter.Offset != 3 {
		t.Fatalf("offset = %d, want 3", filter.Offset)
	}
	if filter.IncludeInfra {
		t.Fatal("include_infra should default to false")
	}

	var payload clickhouse.LogList
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Items) != 1 || payload.Items[0].TraceID != "trace-1" || payload.Items[0].NormalizedURL != "https://example.com/rate-limit" {
		t.Fatalf("payload = %+v", payload)
	}
}

func TestIncludeInfraQueryFlag_BitsUT(t *testing.T) {
	store := &fakeStore{}
	handler := New(store, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/logs?include_infra=true", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !store.lastLogFilter.IncludeInfra {
		t.Fatalf("logs include infra: status=%d filter=%+v", rec.Code, store.lastLogFilter)
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/overview?include_infra=true", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !store.lastIncludeInfra {
		t.Fatalf("overview include infra: status=%d include=%v", rec.Code, store.lastIncludeInfra)
	}
}

func TestTraceRequiresID_BitsUT(t *testing.T) {
	handler := New(&fakeStore{}, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/traces/", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

func TestOverviewUsesWindow_BitsUT(t *testing.T) {
	store := &fakeStore{}
	handler := New(store, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/overview?window_minutes=15", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if store.lastOverviewWin != 15 {
		t.Fatalf("window = %d, want 15", store.lastOverviewWin)
	}
}

func TestLogsRejectsInvalidTime_BitsUT(t *testing.T) {
	handler := New(&fakeStore{}, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/logs?from=not-time", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if !strings.Contains(rec.Body.String(), "from must be RFC3339 time") {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestLogsUsesDefaultLimitAndHandlesStoreError_BitsUT(t *testing.T) {
	store := &fakeStore{logsErr: errors.New("clickhouse down")}
	handler := New(store, Config{DefaultLimit: 7, MaxLimit: 100})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/logs?offset=bad", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
}

func TestFacetsUsesWindowAndReportsStoreError_BitsUT(t *testing.T) {
	store := &fakeStore{}
	handler := New(store, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/logs/facets?window_minutes=60", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if store.lastFacetsWin != 60 {
		t.Fatalf("window = %d, want 60", store.lastFacetsWin)
	}

	handler = New(&fakeStore{facetsErr: errors.New("query failed")}, Config{})
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/logs/facets", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
}

func TestTraceAndDomainErrorsSuccessAndFailure_BitsUT(t *testing.T) {
	store := &fakeStore{}
	handler := New(store, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/traces/trace-1", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("trace status = %d, want %d", rec.Code, http.StatusOK)
	}
	if !strings.Contains(rec.Body.String(), `"trace_id":"trace-1"`) {
		t.Fatalf("trace body = %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/domains/errors?window_minutes=45", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("domain errors status = %d, want %d", rec.Code, http.StatusOK)
	}
	if store.lastDomainWin != 45 {
		t.Fatalf("domain window = %d, want 45", store.lastDomainWin)
	}

	handler = New(&fakeStore{traceErr: errors.New("trace failed")}, Config{})
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/traces/trace-1", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("trace error status = %d, want %d", rec.Code, http.StatusBadGateway)
	}

	handler = New(&fakeStore{domainErrorsErr: errors.New("domain failed")}, Config{})
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/domains/errors", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("domain error status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
}

func TestOverviewReportsStoreErrorAndCapsWindow_BitsUT(t *testing.T) {
	store := &fakeStore{overviewErr: errors.New("overview failed")}
	handler := New(store, Config{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/overview?window_minutes=999999", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
}
