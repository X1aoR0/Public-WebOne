package cleanerstore

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSnapshotListsHoursAndReadsSelectedTopDocuments_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" || r.Header.Get("x-amz-date") == "" {
			http.Error(w, "missing signature", http.StatusForbidden)
			return
		}
		switch {
		case r.URL.Path == "/webone/" && r.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>silver/basic_text/run=2026-08-13T15/top_documents/part-00000-a.json</Key>
    <LastModified>2026-08-13T16:00:00Z</LastModified>
  </Contents>
  <Contents>
    <Key>silver/basic_text/run=2026-08-13T16/top_documents/part-00000-b.json</Key>
    <LastModified>2026-08-13T17:00:00Z</LastModified>
  </Contents>
  <Contents>
    <Key>silver/basic_text/run=invalid/top_documents/part-00000.json</Key>
    <LastModified>2026-08-13T18:00:00Z</LastModified>
  </Contents>
</ListBucketResult>`)
		case strings.Contains(r.URL.Path, "run=2026-08-13T15/top_documents/part-00000-a.json"):
			fmt.Fprintln(w, `{"url":"https://example.com/a","domain":"example.com","title":"Alpha","quality_score":0.98,"quality_tier":"high","main_text_length":1200,"text_length":1300,"main_text":"alpha body"}`)
			fmt.Fprintln(w, `{"url":"https://example.com/b","domain":"example.com","title":"Beta","quality_score":0.97,"quality_tier":"high","main_text_length":1100,"text_length":1200,"main_text":"beta body"}`)
		case strings.Contains(r.URL.Path, "run=2026-08-13T16/top_documents/part-00000-b.json"):
			fmt.Fprintln(w, `{"url":"https://example.com/latest","domain":"example.com","title":"Latest","quality_score":1,"quality_tier":"high","main_text_length":2200,"text_length":2300,"main_text":"latest body"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := New(Config{
		Endpoint:  server.URL,
		AccessKey: "access",
		SecretKey: "secret",
		Timeout:   time.Second,
	})
	client.now = func() time.Time {
		return time.Date(2026, 8, 14, 8, 0, 0, 0, time.UTC)
	}

	latest, err := client.Snapshot(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if latest.Hour != "2026-08-13T16" || len(latest.Hours) != 2 || len(latest.Items) != 1 {
		t.Fatalf("latest snapshot = %+v", latest)
	}
	if latest.Items[0].Rank != 1 || latest.Items[0].Title != "Latest" {
		t.Fatalf("latest document = %+v", latest.Items[0])
	}

	selected, err := client.Snapshot(context.Background(), "2026-08-13T15")
	if err != nil {
		t.Fatal(err)
	}
	if len(selected.Items) != 2 || selected.Items[1].Rank != 2 || selected.Items[1].Title != "Beta" {
		t.Fatalf("selected snapshot = %+v", selected)
	}
}

func TestLlmReviewSnapshotReadsHourlyReviews_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" || r.Header.Get("x-amz-date") == "" {
			http.Error(w, "missing signature", http.StatusForbidden)
			return
		}
		switch {
		case r.URL.Path == "/webone/" && r.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>silver/llm_review/date=2026-08-13/hour=15/hash-a.json</Key>
    <LastModified>2026-08-13T15:10:00Z</LastModified>
  </Contents>
  <Contents>
    <Key>silver/llm_review/date=2026-08-13/hour=15/hash-b.json</Key>
    <LastModified>2026-08-13T15:11:00Z</LastModified>
  </Contents>
  <Contents>
    <Key>silver/llm_review/date=2026-08-13/hour=15/hash-d.json</Key>
    <LastModified>2026-08-13T15:12:00Z</LastModified>
  </Contents>
  <Contents>
    <Key>silver/llm_review/date=2026-08-13/hour=16/hash-c.json</Key>
    <LastModified>2026-08-13T16:10:00Z</LastModified>
  </Contents>
</ListBucketResult>`)
		case strings.Contains(r.URL.Path, "date=2026-08-13/hour=15/hash-a.json"):
			fmt.Fprint(w, `{"url":"https://example.com/a","url_hash":"hash-a","domain":"example.com","prompt_version":"cleaner-llm-qa-sso-v1","model":"deepseek-chat","decision":"accept","page_type":"content_page","score":91,"confidence":0.9,"training_text":"accepted training text","reason":"good","prepared_text":"prepared body"}`)
		case strings.Contains(r.URL.Path, "date=2026-08-13/hour=15/hash-b.json"):
			fmt.Fprint(w, `{"url":"https://example.com/b","url_hash":"hash-b","domain":"example.com","prompt_version":"cleaner-llm-qa-sso-v1","model":"local-filter","decision":"reject","page_type":"blocked_or_error","score":0,"confidence":1,"training_text":null,"reason":"non-200 status","prepared_text":""}`)
		case strings.Contains(r.URL.Path, "date=2026-08-13/hour=15/hash-d.json"):
			fmt.Fprint(w, `{"url":"https://example.com/d","url_hash":"hash-d","domain":"example.com","prompt_version":"cleaner-llm-qa-sso-v1","model":"deepseek-chat","decision":"reject","page_type":"junk_page","score":12,"confidence":0.95,"training_text":null,"reason":"navigation-only page","prepared_text":"navigation"}`)
		case strings.Contains(r.URL.Path, "date=2026-08-13/hour=16/hash-c.json"):
			fmt.Fprint(w, `{"url":"https://example.com/c","url_hash":"hash-c","domain":"example.com","model":"deepseek-chat","decision":"accept","page_type":"content_page","score":88,"confidence":0.8,"training_text":"latest","reason":"good","prepared_text":"prepared"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := New(Config{
		Endpoint:  server.URL,
		AccessKey: "access",
		SecretKey: "secret",
		Timeout:   time.Second,
	})
	client.now = func() time.Time {
		return time.Date(2026, 8, 14, 8, 0, 0, 0, time.UTC)
	}

	latest, err := client.LlmReviewSnapshot(context.Background(), "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if latest.Hour != "2026-08-13T16" || len(latest.Hours) != 2 || latest.Summary.TotalReviews != 1 {
		t.Fatalf("latest llm snapshot = %+v", latest)
	}

	selected, err := client.LlmReviewSnapshot(context.Background(), "2026-08-13T15", 10)
	if err != nil {
		t.Fatal(err)
	}
	if selected.Summary.TotalReviews != 3 || selected.Summary.Accepted != 1 || selected.Summary.LocalRejected != 1 {
		t.Fatalf("selected summary = %+v", selected.Summary)
	}
	if len(selected.TopAccepted) != 1 || selected.TopAccepted[0].Rank != 1 ||
		selected.TopAccepted[0].TrainingTextLength != len([]rune("accepted training text")) {
		t.Fatalf("top accepted = %+v", selected.TopAccepted)
	}
	if len(selected.RejectSamples) != 1 || selected.RejectSamples[0].PageType != "junk_page" ||
		selected.RejectSamples[0].Reason != "navigation-only page" {
		t.Fatalf("reject samples = %+v", selected.RejectSamples)
	}
}

func TestTopRejectSamplesOnlyIncludesDisplayablePageTypes_BitsUT(t *testing.T) {
	reviews := []LlmReviewDocument{
		{URLHash: "blocked", Decision: "reject", PageType: "blocked_or_error", Score: 0, Confidence: 1},
		{URLHash: "junk-low", Decision: "reject", PageType: "junk_page", Score: 5, Confidence: 0.9},
		{URLHash: "sso", Decision: "reject", PageType: "sso_or_login", Score: 8, Confidence: 0.95},
		{URLHash: "junk-mid", Decision: "reject", PageType: "junk_page", Score: 10, Confidence: 0.8},
		{URLHash: "junk-high", Decision: "reject", PageType: "junk_page", Score: 15, Confidence: 0.7},
		{URLHash: "accepted", Decision: "accept", PageType: "content_page", Score: 90, Confidence: 0.9},
	}

	samples := topRejectSamples(reviews, 3)
	if len(samples) != 3 {
		t.Fatalf("samples = %+v", samples)
	}
	if samples[0].URLHash != "junk-low" || samples[1].URLHash != "sso" || samples[2].URLHash != "junk-mid" {
		t.Fatalf("samples = %+v", samples)
	}
	for index, sample := range samples {
		if sample.Rank != index+1 || sample.PageType == "blocked_or_error" {
			t.Fatalf("sample[%d] = %+v", index, sample)
		}
	}
}

func TestSnapshotRejectsUnavailableHourAndNewAllowsUnconfigured_BitsUT(t *testing.T) {
	if client := New(Config{}); client != nil {
		t.Fatal("unconfigured client should be nil")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
	}))
	defer server.Close()
	client := New(Config{Endpoint: server.URL, AccessKey: "a", SecretKey: "s"})
	snapshot, err := client.Snapshot(context.Background(), "2026-08-14T08")
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Hours) != 0 || len(snapshot.Items) != 0 {
		t.Fatalf("snapshot = %+v", snapshot)
	}
}

func TestAWSURIEncodeEscapesCleanerRunCharacters_BitsUT(t *testing.T) {
	encoded := awsURIEncode("/webone/silver/basic_text/run=2026-08-13T17/top documents/中文.json", false)
	want := "/webone/silver/basic_text/run%3D2026-08-13T17/top%20documents/%E4%B8%AD%E6%96%87.json"
	if encoded != want {
		t.Fatalf("encoded = %q, want %q", encoded, want)
	}
}
