package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestFeedPageChainsToNextPage 验证无限翻页页面链向下一页并 fan-out,
// 保证 Frontier 能从任意一页继续发现新的可抓取 URL。
func TestFeedPageChainsToNextPage_BitsUT(t *testing.T) {
	// 关闭限速,只验证翻页链接结构。
	handler := New(Config{FeedRateLimitRPS: 0})

	request := httptest.NewRequest(http.MethodGet, "/feed/page/7", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	body := recorder.Body.String()
	// 下一页 n+1,以及 fan-out n*2 / n*2+1。
	for _, want := range []string{
		`href="/feed/page/8"`,
		`href="/feed/page/14"`,
		`href="/feed/page/15"`,
		`data-feed-page="7"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("feed page body missing %q\n%s", want, body)
		}
	}
}

// TestFeedPageRejectsInvalidNumber 验证非法页码返回 404。
func TestFeedPageRejectsInvalidNumber_BitsUT(t *testing.T) {
	handler := New(Config{FeedRateLimitRPS: 0})

	for _, path := range []string{"/feed/page/0", "/feed/page/abc", "/feed/page/-3"} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		if recorder.Code != http.StatusNotFound {
			t.Fatalf("path %q status = %d, want 404", path, recorder.Code)
		}
	}
}

// TestFeedRateLimitReturns429WhenBurstExhausted 验证全速抓取会触发 429:
// burst 用尽后没有令牌补充,继续请求会稳定返回 429,让 fetcher 记为 rate_limited,
// 这正是 Flink 判该 domain 为坏所需的信号。
func TestFeedRateLimitReturns429WhenBurstExhausted_BitsUT(t *testing.T) {
	handler := New(Config{FeedRateLimitRPS: 5, FeedRateLimitBurst: 3})

	statuses := make([]int, 0, 6)
	for i := 0; i < 6; i++ {
		recorder := httptest.NewRecorder()
		// 固定 test_key 让 6 次请求落在同一个 domain 桶。
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/feed/page/1?test_key=demo", nil))
		statuses = append(statuses, recorder.Code)
	}

	// 前 3 次(burst)应 200,之后因无令牌补充应 429。
	got200 := 0
	got429 := 0
	for _, s := range statuses {
		switch s {
		case http.StatusOK:
			got200++
		case http.StatusTooManyRequests:
			got429++
		default:
			t.Fatalf("unexpected status %d in %v", s, statuses)
		}
	}
	if got200 != 3 {
		t.Fatalf("200 count = %d, want 3 (burst); statuses=%v", got200, statuses)
	}
	if got429 != 3 {
		t.Fatalf("429 count = %d, want 3; statuses=%v", got429, statuses)
	}
}

// TestDomainRateLimiterRecoversAfterRefill 验证限速器在补充令牌后恢复放行,
// 对应闭环里"被降速后请求速率降低 → 429 消失 → domain 回到 healthy"的一段。
func TestDomainRateLimiterRecoversAfterRefill_BitsUT(t *testing.T) {
	limiter := newDomainRateLimiter(5, 1)
	// 用可控时钟替换真实时间。
	current := time.Unix(1_780_000_000, 0)
	limiter.now = func() time.Time { return current }

	// 初始装满 burst=1,第一次放行,第二次立刻被拒。
	if !limiter.allow("host:mock") {
		t.Fatal("first request should be allowed")
	}
	if limiter.allow("host:mock") {
		t.Fatal("second immediate request should be denied")
	}

	// 过 0.5s,按 5 rps 补 2.5 个令牌(裁剪到 burst=1),恢复放行。
	current = current.Add(500 * time.Millisecond)
	if !limiter.allow("host:mock") {
		t.Fatal("request after refill should be allowed")
	}
}

// TestDomainRateLimiterDisabledAllowsAll 验证 rps<=0 时关闭限速。
func TestDomainRateLimiterDisabledAllowsAll_BitsUT(t *testing.T) {
	limiter := newDomainRateLimiter(0, 0)
	for i := 0; i < 100; i++ {
		if !limiter.allow("host:mock") {
			t.Fatalf("request %d denied while limiter disabled", i)
		}
	}
}
