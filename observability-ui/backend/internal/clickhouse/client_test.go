package clickhouse

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestQueryJSONEachRow_BitsUT(t *testing.T) {
	var gotQuery string
	var gotDatabase string
	var gotParam string
	var gotAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("method = %s, want POST", r.Method)
		}
		gotDatabase = r.URL.Query().Get("database")
		gotParam = r.URL.Query().Get("param_trace_id")
		gotAuth = r.Header.Get("Authorization")
		body := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(body)
		gotQuery = string(body)
		_, _ = fmt.Fprint(w, `{"trace_id":"trace-1","event":"fetch_started","normalized_url":"https://example.com/a"}`+"\n"+`{"trace_id":"trace-1","event":"fetch_succeeded","normalized_url":"https://example.com/a"}`+"\n")
	}))
	defer server.Close()

	client := New(Config{
		Endpoint: server.URL,
		User:     "webone",
		Password: "secret",
		Database: "webone_observability",
		Timeout:  time.Second,
	})
	var rows []LogRow
	err := client.QueryJSONEachRow(context.Background(), "SELECT trace_id, event FROM service_logs WHERE trace_id = {trace_id:String}", map[string]string{"trace_id": "trace-1"}, &rows)
	if err != nil {
		t.Fatal(err)
	}

	if gotDatabase != "webone_observability" {
		t.Fatalf("database = %q", gotDatabase)
	}
	if gotParam != "trace-1" {
		t.Fatalf("param_trace_id = %q", gotParam)
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("webone:secret"))
	if gotAuth != wantAuth {
		t.Fatalf("auth = %q, want %q", gotAuth, wantAuth)
	}
	if !strings.Contains(gotQuery, "FORMAT JSONEachRow") {
		t.Fatalf("query missing format: %s", gotQuery)
	}
	if len(rows) != 2 || rows[0].Event != "fetch_started" || rows[1].Event != "fetch_succeeded" || rows[0].NormalizedURL != "https://example.com/a" {
		t.Fatalf("rows = %+v", rows)
	}
}

func TestQueryJSONEachRowReportsHTTPError_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad query", http.StatusBadRequest)
	}))
	defer server.Close()

	client := New(Config{Endpoint: server.URL})
	var rows []LogRow
	err := client.QueryJSONEachRow(context.Background(), "SELECT broken", nil, &rows)
	if err == nil || !strings.Contains(err.Error(), "clickhouse status 400") {
		t.Fatalf("err = %v", err)
	}
}

func TestPing_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"1":1}`+"\n")
	}))
	defer server.Close()

	client := New(Config{Endpoint: server.URL})
	if err := client.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestPingReportsUnexpectedResult_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"1":0}`+"\n")
	}))
	defer server.Close()

	client := New(Config{Endpoint: server.URL})
	err := client.Ping(context.Background())
	if err == nil || !strings.Contains(err.Error(), "unexpected ping result") {
		t.Fatalf("err = %v", err)
	}
}

func TestReflectSlicePtrRejectsNonSlicePointer_BitsUT(t *testing.T) {
	defer func() {
		if recovered := recover(); recovered == nil {
			t.Fatal("expected panic")
		}
	}()

	var row LogRow
	_ = reflectSlicePtr(&row)
}

func TestLogsNextOffsetOnlyWhenPageFull_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(body)
		query := string(body)
		if !strings.Contains(query, "LIMIT 2") || !strings.Contains(query, "OFFSET 5") {
			t.Fatalf("query = %s", query)
		}
		if r.URL.Query().Get("param_service") != "fetcher" {
			t.Fatalf("param_service = %q", r.URL.Query().Get("param_service"))
		}
		_, _ = fmt.Fprint(w, `{"ts":"t1","service":"fetcher","level":"INFO","event":"a","normalized_url":"https://example.com/a"}`+"\n")
	}))
	defer server.Close()

	client := New(Config{Endpoint: server.URL})
	result, err := client.Logs(context.Background(), LogFilter{Service: "fetcher", Limit: 2, Offset: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Items) != 1 || result.NextOffset != 5 || result.Items[0].NormalizedURL != "https://example.com/a" {
		t.Fatalf("result = %+v", result)
	}
}

func TestTraceBuildsAscendingTraceQuery_BitsUT(t *testing.T) {
	var gotQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(body)
		gotQuery = string(body)
		if r.URL.Query().Get("param_trace_id") != "trace-1" {
			t.Fatalf("param_trace_id = %q", r.URL.Query().Get("param_trace_id"))
		}
		_, _ = fmt.Fprint(w, `{"trace_id":"trace-1","event":"fetch_started","normalized_url":"https://example.com/a"}`+"\n")
	}))
	defer server.Close()

	client := New(Config{Endpoint: server.URL})
	rows, err := client.Trace(context.Background(), "trace-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Event != "fetch_started" || rows[0].NormalizedURL != "https://example.com/a" {
		t.Fatalf("rows = %+v", rows)
	}
	if !strings.Contains(gotQuery, "ORDER BY logs.ts ASC") || !strings.Contains(gotQuery, "LIMIT 500") {
		t.Fatalf("query = %s", gotQuery)
	}
}

func TestBuildLogWhereIncludesAllFilters_BitsUT(t *testing.T) {
	from := time.Date(2026, 7, 31, 10, 0, 0, 0, time.FixedZone("CST", 8*3600))
	to := from.Add(time.Hour)

	where, params := buildLogWhere(LogFilter{
		From:          from,
		To:            to,
		Service:       "fetcher",
		Node:          "ecs2",
		Level:         "WARN",
		Event:         "fetch_failed",
		TraceID:       "trace-1",
		URLHash:       "url-1",
		NormalizedURL: "https://example.com/a",
		Domain:        "example.com",
		ErrorType:     "rate_limited",
		Message:       "limited",
	})

	for _, want := range []string{
		"logs.ts >= parseDateTime64BestEffort({from:String}, 3, 'UTC')",
		"logs.ts <= parseDateTime64BestEffort({to:String}, 3, 'UTC')",
		"service = {service:String}",
		"node = {node:String}",
		"normalized_url = {normalized_url:String}",
		"positionCaseInsensitive(message, {message:String}) > 0",
		"event != 'container_log'",
	} {
		if !strings.Contains(where, want) {
			t.Fatalf("where = %s, missing %s", where, want)
		}
	}
	if params["from"] != from.UTC().Format(time.RFC3339Nano) || params["message"] != "limited" || params["normalized_url"] != "https://example.com/a" {
		t.Fatalf("params = %+v", params)
	}
}

func TestBuildLogWhereCanIncludeInfrastructureLogs_BitsUT(t *testing.T) {
	where, _ := buildLogWhere(LogFilter{IncludeInfra: true})
	if strings.Contains(where, "container_log") || strings.Contains(where, "infra-") {
		t.Fatalf("where = %s", where)
	}
}

func TestReflectSlicePtrAppendsRows_BitsUT(t *testing.T) {
	var rows []LogRow
	value := reflectSlicePtr(&rows)
	item := value.newElem()
	reflect.ValueOf(item).Elem().FieldByName("TraceID").SetString("trace-1")
	value.appendElem(item)

	if len(rows) != 1 || rows[0].TraceID != "trace-1" {
		t.Fatalf("rows = %+v", rows)
	}
}
