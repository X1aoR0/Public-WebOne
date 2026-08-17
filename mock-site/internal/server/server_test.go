package server

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"html/template"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServerRoutes_BitsUT(t *testing.T) {
	handler := New(Config{})

	// 表驱动覆盖公开路由面，避免每个 handler 单独复制 httptest 样板代码。
	tests := []struct {
		name        string
		method      string
		path        string
		wantStatus  int
		wantHeader  map[string]string
		wantBody    []string
		wantNoBody  []string
		prepareFunc func(*http.Request)
	}{
		{
			name:       "healthz returns json status",
			method:     http.MethodGet,
			path:       "/healthz",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "application/json; charset=utf-8"},
			wantBody:   []string{`"status":"ok"`},
		},
		{
			name:       "index returns seed page",
			method:     http.MethodGet,
			path:       "/",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "text/html; charset=utf-8"},
			wantBody:   []string{"WebOne Mock Site", `/static/page/1`, `/dynamic/page/1`, `/fingerprint`},
		},
		{
			name:       "static page renders id",
			method:     http.MethodGet,
			path:       "/static/page/42",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "text/html; charset=utf-8"},
			wantBody: []string{
				`data-page-id="42"`,
				"静态文章 42",
				`datetime="2026-07-28"`,
				`data-author="webone"`,
				`data-category="crawler-fixture"`,
				`rel="canonical" href="/static/page/42"`,
				`href="/static/page/2"`,
				`href="/dynamic/page/42"`,
				`href="/login"`,
				`href="/media/image/42.jpg"`,
			},
		},
		{
			name:       "dynamic page includes script and id",
			method:     http.MethodGet,
			path:       "/dynamic/page/7",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "text/html; charset=utf-8"},
			wantBody: []string{
				`data-page-id="7"`,
				`data-render-state="pending"`,
				`aria-live="polite"`,
				"动态文章 7",
				`/assets/dynamic.js`,
			},
		},
		{
			name:       "signed page includes signed script and level",
			method:     http.MethodGet,
			path:       "/signed/page/fingerprint",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "text/html; charset=utf-8"},
			wantBody: []string{
				`data-signed-level="fingerprint"`,
				`data-level="fingerprint"`,
				`/assets/signed.js`,
				`data-sign-secret="change-me-mock-sign-secret"`,
			},
		},
		{
			name:       "fingerprint page includes collector script and section",
			method:     http.MethodGet,
			path:       "/fingerprint/graphics",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "text/html; charset=utf-8"},
			wantBody: []string{
				`data-fingerprint-section="graphics"`,
				`id="fingerprint-result"`,
				`data-section="graphics"`,
				`/assets/fingerprint.js`,
				`id="fingerprint-browser"`,
				`id="fingerprint-graphics"`,
				`id="risk-flags"`,
			},
		},
		{
			name:       "signed api rejects missing signature",
			method:     http.MethodGet,
			path:       "/api/signed",
			wantStatus: http.StatusForbidden,
			wantHeader: map[string]string{"Content-Type": "application/json; charset=utf-8"},
			wantBody:   []string{`"ok":false`, `"route":"/api/signed"`, `"error":"missing_signature"`},
		},
		{
			name:       "login form returns form",
			method:     http.MethodGet,
			path:       "/login",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "text/html; charset=utf-8"},
			wantBody:   []string{`method="post"`, `action="/login"`, `name="username"`},
		},
		{
			name:       "private page renders id",
			method:     http.MethodGet,
			path:       "/private/page/9",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "text/html; charset=utf-8"},
			wantBody:   []string{`data-page-id="9"`, "登录态页面 9"},
		},
		{
			name:       "image fixture returns id",
			method:     http.MethodGet,
			path:       "/media/image/abc.jpg",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{
				"Content-Type":    "text/plain; charset=utf-8",
				"X-Mock-Image-ID": "abc",
			},
			wantBody: []string{"图片 fixture abc"},
		},
		{
			name:       "image rejects non jpg file",
			method:     http.MethodGet,
			path:       "/media/image/abc.png",
			wantStatus: http.StatusNotFound,
			wantBody:   []string{"404 page not found"},
		},
		{
			name:       "rate limit allows request under limit",
			method:     http.MethodGet,
			path:       "/rate-limit?test_key=routes&limit=1",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "application/json; charset=utf-8"},
			wantBody:   []string{`"ok":true`, `"route":"/rate-limit"`, `"count":1`, `"limit":1`},
		},
		{
			name:       "sitemap uses request host",
			method:     http.MethodGet,
			path:       "/sitemap.xml",
			wantStatus: http.StatusOK,
			wantHeader: map[string]string{"Content-Type": "application/xml; charset=utf-8"},
			wantBody: []string{
				`<?xml version="1.0" encoding="UTF-8"?>`,
				`<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">`,
				`<loc>http://example.test/static/page/1</loc>`,
				`<loc>http://example.test/static/page/2</loc>`,
				`<loc>http://example.test/dynamic/page/1</loc>`,
				`<loc>http://example.test/media/image/1.jpg</loc>`,
			},
		},
		{
			name:       "asset file is served",
			method:     http.MethodGet,
			path:       "/assets/site.css",
			wantStatus: http.StatusOK,
			wantBody:   []string{"font-family"},
		},
		{
			name:       "dynamic script writes rendered content",
			method:     http.MethodGet,
			path:       "/assets/dynamic.js",
			wantStatus: http.StatusOK,
			wantBody: []string{
				`content.dataset.renderState = "ready"`,
				`data-rendered-page-id`,
				`客户端渲染正文`,
				`/static/page/`,
				`/media/image/`,
			},
		},
		{
			name:       "signed script generates browser signature",
			method:     http.MethodGet,
			path:       "/assets/signed.js",
			wantStatus: http.StatusOK,
			wantBody: []string{
				`crypto.subtle`,
				`signed_session`,
				`buildFingerprint`,
				`/api/signed?`,
			},
		},
		{
			name:       "fingerprint script collects browser signals",
			method:     http.MethodGet,
			path:       "/assets/fingerprint.js",
			wantStatus: http.StatusOK,
			wantBody: []string{
				`collectFingerprint`,
				`collectWebGL`,
				`collectAudio`,
				`renderDetails`,
				`renderRiskFlags`,
				`/api/fingerprint`,
				`navigator.webdriver`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// httptest 直接调用 handler，不需要启动真实监听端口。
			req := httptest.NewRequest(tt.method, "http://example.test"+tt.path, nil)
			if tt.prepareFunc != nil {
				tt.prepareFunc(req)
			}
			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body: %s", rec.Code, tt.wantStatus, rec.Body.String())
			}
			for key, want := range tt.wantHeader {
				if got := rec.Header().Get(key); got != want {
					t.Fatalf("header %s = %q, want %q", key, got, want)
				}
			}
			body := rec.Body.String()
			for _, want := range tt.wantBody {
				if !strings.Contains(body, want) {
					t.Fatalf("body does not contain %q; body: %s", want, body)
				}
			}
			for _, unwanted := range tt.wantNoBody {
				if strings.Contains(body, unwanted) {
					t.Fatalf("body unexpectedly contains %q; body: %s", unwanted, body)
				}
			}
		})
	}
}

func TestServerFingerprintAPI_BitsUT(t *testing.T) {
	handler := New(Config{})
	payload := fingerprintPayload(t, map[string]any{
		"header": map[string]any{
			"timezone_based_on_ip": "America/New_York",
		},
		"browser": map[string]any{
			"userAgent": "JS-UA",
			"platform":  "MacIntel",
			"webdriver": true,
		},
		"graphics": map[string]any{
			"canvasHash":    "",
			"webglRenderer": "",
		},
		"device": map[string]any{
			"screen": "1920x1080",
		},
		"locale": map[string]any{
			"language":  "zh-CN",
			"languages": []string{},
			"timeZone":  "Asia/Shanghai",
		},
	})
	req := httptest.NewRequest(http.MethodPost, "http://example.test/api/fingerprint", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Header-UA")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.RemoteAddr = "10.0.0.1:12345"
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		`"ok":true`,
		`"route":"/api/fingerprint"`,
		`"fingerprint_id":"`,
		`"webdriver_true"`,
		`"ua_header_js_mismatch"`,
		`"accept_language_mismatch"`,
		`"timezone_ip_mismatch"`,
		`"canvas_empty"`,
		`"webgl_renderer_empty"`,
		`"languages_empty"`,
		`"platform":"MacIntel"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("body does not contain %q; body: %s", want, body)
		}
	}
}

func TestServerFingerprintAPIRejectsInvalidJSON_BitsUT(t *testing.T) {
	handler := New(Config{})
	req := httptest.NewRequest(http.MethodPost, "http://example.test/api/fingerprint", strings.NewReader("{bad json"))
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"error":"invalid_json"`) {
		t.Fatalf("body = %s, want invalid_json", rec.Body.String())
	}
}

func TestServerFingerprintAPIRejectsMissingRequiredFields_BitsUT(t *testing.T) {
	handler := New(Config{})
	req := httptest.NewRequest(http.MethodPost, "http://example.test/api/fingerprint", strings.NewReader(`{"trace_id":"trace-1"}`))
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"error":"missing_required_fields"`) {
		t.Fatalf("body = %s, want missing_required_fields", rec.Body.String())
	}
}

func TestServerSignedAPI_BitsUT(t *testing.T) {
	handler := New(Config{SignSecret: "test-secret"})
	ts := fmt.Sprintf("%d", time.Now().Unix())
	nonce := "nonce-1"
	sign := signHMAC("test-secret", signedPayload("/api/signed", ts, nonce, "basic", "", ""))

	req := httptest.NewRequest(http.MethodGet, "http://example.test/api/signed?ts="+ts+"&nonce="+nonce+"&sign="+sign, nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{`"ok":true`, `"route":"/api/signed"`, `"level":"basic"`, `"nonce":"nonce-1"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("body does not contain %q; body: %s", want, body)
		}
	}
}

func TestServerSignedAPICookieLevel_BitsUT(t *testing.T) {
	handler := New(Config{SignSecret: "test-secret"})
	ts := fmt.Sprintf("%d", time.Now().Unix())
	nonce := "nonce-1"
	cookieValue := "signed-cookie"
	sign := signHMAC("test-secret", signedPayload("/api/signed", ts, nonce, "cookie", cookieValue, ""))
	req := httptest.NewRequest(http.MethodGet, "http://example.test/api/signed?level=cookie&ts="+ts+"&nonce="+nonce+"&sign="+sign, nil)
	req.AddCookie(&http.Cookie{Name: "signed_session", Value: cookieValue})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"level":"cookie"`) {
		t.Fatalf("body = %s, want cookie level", rec.Body.String())
	}
}

func TestServerSignedAPIFingerprintLevel_BitsUT(t *testing.T) {
	handler := New(Config{SignSecret: "test-secret"})
	ts := fmt.Sprintf("%d", time.Now().Unix())
	nonce := "nonce-1"
	cookieValue := "signed-cookie"
	fingerprint := "ua|zh-CN|Asia/Shanghai|1920x1080|8"
	sign := signHMAC("test-secret", signedPayload("/api/signed", ts, nonce, "fingerprint", cookieValue, fingerprint))
	req := httptest.NewRequest(http.MethodGet, "http://example.test/api/signed?level=fingerprint&ts="+ts+"&nonce="+nonce+"&fp="+fingerprint+"&sign="+sign, nil)
	req.AddCookie(&http.Cookie{Name: "signed_session", Value: cookieValue})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"fingerprint":"`+fingerprint+`"`) {
		t.Fatalf("body = %s, want fingerprint", rec.Body.String())
	}
}

func TestServerSignedAPIRejectsMissingCookie_BitsUT(t *testing.T) {
	handler := New(Config{SignSecret: "test-secret"})
	ts := fmt.Sprintf("%d", time.Now().Unix())
	nonce := "nonce-1"
	sign := signHMAC("test-secret", signedPayload("/api/signed", ts, nonce, "cookie", "missing", ""))
	req := httptest.NewRequest(http.MethodGet, "http://example.test/api/signed?level=cookie&ts="+ts+"&nonce="+nonce+"&sign="+sign, nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusForbidden, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"error":"missing_cookie"`) {
		t.Fatalf("body = %s, want missing_cookie", rec.Body.String())
	}
}

func TestServerSignedAPIRejectsMissingFingerprint_BitsUT(t *testing.T) {
	handler := New(Config{SignSecret: "test-secret"})
	ts := fmt.Sprintf("%d", time.Now().Unix())
	nonce := "nonce-1"
	cookieValue := "signed-cookie"
	sign := signHMAC("test-secret", signedPayload("/api/signed", ts, nonce, "fingerprint", cookieValue, "missing"))
	req := httptest.NewRequest(http.MethodGet, "http://example.test/api/signed?level=fingerprint&ts="+ts+"&nonce="+nonce+"&sign="+sign, nil)
	req.AddCookie(&http.Cookie{Name: "signed_session", Value: cookieValue})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusForbidden, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"error":"missing_fingerprint"`) {
		t.Fatalf("body = %s, want missing_fingerprint", rec.Body.String())
	}
}

func TestServerSignedAPIRejectsInvalidSignature_BitsUT(t *testing.T) {
	handler := New(Config{SignSecret: "test-secret"})
	ts := fmt.Sprintf("%d", time.Now().Unix())
	req := httptest.NewRequest(http.MethodGet, "http://example.test/api/signed?ts="+ts+"&nonce=nonce-1&sign=bad", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusForbidden, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"error":"invalid_signature"`) {
		t.Fatalf("body = %s, want invalid_signature", rec.Body.String())
	}
}

func TestServerSignedAPIRejectsExpiredTimestamp_BitsUT(t *testing.T) {
	handler := New(Config{SignSecret: "test-secret"})
	ts := fmt.Sprintf("%d", time.Now().Add(-10*time.Minute).Unix())
	nonce := "nonce-1"
	sign := signHMAC("test-secret", signedPayload("/api/signed", ts, nonce, "basic", "", ""))
	req := httptest.NewRequest(http.MethodGet, "http://example.test/api/signed?ts="+ts+"&nonce="+nonce+"&sign="+sign, nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusForbidden, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"error":"expired_ts"`) {
		t.Fatalf("body = %s, want expired_ts", rec.Body.String())
	}
}

func TestServerRateLimitReturns429AfterLimit_BitsUT(t *testing.T) {
	handler := New(Config{})

	for i, wantStatus := range []int{http.StatusOK, http.StatusOK, http.StatusTooManyRequests} {
		req := httptest.NewRequest(http.MethodGet, "http://example.test/rate-limit?test_key=limited&limit=2", nil)
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)

		if rec.Code != wantStatus {
			t.Fatalf("request %d status = %d, want %d; body: %s", i+1, rec.Code, wantStatus, rec.Body.String())
		}
	}
}

func TestServerRateLimitUsesRemoteAddrByDefault_BitsUT(t *testing.T) {
	handler := New(Config{})

	first := httptest.NewRequest(http.MethodGet, "http://example.test/rate-limit?limit=1", nil)
	first.RemoteAddr = "10.0.0.1:10001"
	firstRec := httptest.NewRecorder()
	handler.ServeHTTP(firstRec, first)
	if firstRec.Code != http.StatusOK {
		t.Fatalf("first status = %d, want %d; body: %s", firstRec.Code, http.StatusOK, firstRec.Body.String())
	}

	second := httptest.NewRequest(http.MethodGet, "http://example.test/rate-limit?limit=1", nil)
	second.RemoteAddr = "10.0.0.1:10002"
	secondRec := httptest.NewRecorder()
	handler.ServeHTTP(secondRec, second)
	if secondRec.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want %d; body: %s", secondRec.Code, http.StatusTooManyRequests, secondRec.Body.String())
	}

	otherIP := httptest.NewRequest(http.MethodGet, "http://example.test/rate-limit?limit=1", nil)
	otherIP.RemoteAddr = "10.0.0.2:10001"
	otherRec := httptest.NewRecorder()
	handler.ServeHTTP(otherRec, otherIP)
	if otherRec.Code != http.StatusOK {
		t.Fatalf("other IP status = %d, want %d; body: %s", otherRec.Code, http.StatusOK, otherRec.Body.String())
	}
}

func TestServerLoginSubmit_BitsUT(t *testing.T) {
	// 登录动作的核心行为是写入配置指定的 session cookie 并跳转到私有页。
	handler := New(Config{SessionCookie: "custom_session"})
	req := httptest.NewRequest(http.MethodPost, "http://example.test/login", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusSeeOther {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusSeeOther)
	}
	if got := rec.Header().Get("Location"); got != "/private/page/1" {
		t.Fatalf("Location = %q, want %q", got, "/private/page/1")
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("cookies len = %d, want 1", len(cookies))
	}
	cookie := cookies[0]
	if cookie.Name != "custom_session" || cookie.Value != "mock-session" {
		t.Fatalf("cookie = %s=%s, want custom_session=mock-session", cookie.Name, cookie.Value)
	}
	if cookie.Path != "/" {
		t.Fatalf("cookie Path = %q, want /", cookie.Path)
	}
	if !cookie.HttpOnly {
		t.Fatal("cookie HttpOnly = false, want true")
	}
	if cookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("cookie SameSite = %v, want %v", cookie.SameSite, http.SameSiteLaxMode)
	}
}

func TestServerSitemapUsesHTTPSWhenTLSIsSet_BitsUT(t *testing.T) {
	// sitemap 的 scheme 来自请求 TLS 状态，这里直接设置 req.TLS 覆盖 HTTPS 分支。
	s := &Server{}
	req := httptest.NewRequest(http.MethodGet, "https://secure.test/sitemap.xml", nil)
	req.TLS = &tls.ConnectionState{}
	rec := httptest.NewRecorder()

	s.sitemap(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "<loc>https://secure.test/static/page/1</loc>") {
		t.Fatalf("sitemap did not use https scheme; body: %s", body)
	}
}

func TestServerRenderTemplateError_BitsUT(t *testing.T) {
	// 构造只包含 existing.html 的模板集合，稳定触发 render 的模板缺失错误分支。
	s := &Server{templates: template.Must(template.New("existing.html").Parse("ok"))}
	rec := httptest.NewRecorder()

	s.render(rec, "missing.html", nil)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `missing.html`) || !strings.Contains(body, `undefined`) {
		t.Fatalf("body = %q, want missing template error", rec.Body.String())
	}
}

func TestNewSitemap_BitsUT(t *testing.T) {
	// newSitemap 是 URL Discovery 的固定 seed 集合，顺序和路径都要保持稳定。
	got := newSitemap("http://mock.test")

	if got.XMLNS != "http://www.sitemaps.org/schemas/sitemap/0.9" {
		t.Fatalf("XMLNS = %q", got.XMLNS)
	}
	wantLocs := []string{
		"http://mock.test/feed/page/1",
		"http://mock.test/static/page/1",
		"http://mock.test/static/page/2",
		"http://mock.test/dynamic/page/1",
		"http://mock.test/fingerprint",
		"http://mock.test/fingerprint/graphics",
		"http://mock.test/media/image/1.jpg",
	}
	if len(got.URLs) != len(wantLocs) {
		t.Fatalf("URLs len = %d, want %d", len(got.URLs), len(wantLocs))
	}
	for i, want := range wantLocs {
		if got.URLs[i].Loc != want {
			t.Fatalf("URLs[%d].Loc = %q, want %q", i, got.URLs[i].Loc, want)
		}
	}
}

func fingerprintPayload(t *testing.T, overrides map[string]any) []byte {
	t.Helper()
	payload := map[string]any{
		"trace_id":     "trace-fingerprint-1",
		"url":          "http://example.test/fingerprint",
		"collected_at": "2026-08-03T10:00:00Z",
		"header":       map[string]any{},
		"browser":      map[string]any{},
		"graphics":     map[string]any{},
		"audio":        map[string]any{},
		"device":       map[string]any{},
		"locale":       map[string]any{},
		"storage":      map[string]any{},
		"automation":   map[string]any{},
	}
	for key, value := range overrides {
		payload[key] = value
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
