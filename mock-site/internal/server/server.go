package server

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"html/template"
	"io/fs"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Config 保存 mock 站点运行时配置。
type Config struct {
	// Addr 是 HTTP 服务监听地址，例如 ":8080"。
	Addr string
	// SignSecret 是签名 fixture 使用的 HMAC 密钥。
	SignSecret string
	// SessionCookie 是登录态 mock 使用的 cookie 名称。
	SessionCookie string
	// FeedRateLimitRPS 是无限翻页 /feed/ 路径的每 domain 令牌桶补充速率(请求/秒)。
	// 0 表示关闭速率型限速。默认 1.5：低于实验用 Base QPS(6) 的一半，
	// 又高于连续异常后的 0.6 QPS，从而稳定形成"快爬→429→降速→恢复"闭环。
	FeedRateLimitRPS float64
	// FeedRateLimitBurst 是令牌桶容量(允许的瞬时突发)。默认 3。
	FeedRateLimitBurst float64
}

// Server 封装 mock 站点的路由、配置和模板。
type Server struct {
	cfg           Config
	mux           *http.ServeMux
	templates     *template.Template
	rateLimitMu   sync.Mutex
	rateLimitHits map[string]int
	feedLimiter   *domainRateLimiter
}

// New 创建一个完整的 mock 站点 HTTP handler。
func New(cfg Config) http.Handler {
	if cfg.SignSecret == "" {
		cfg.SignSecret = "change-me-mock-sign-secret"
	}
	if cfg.SessionCookie == "" {
		cfg.SessionCookie = "webone_session"
	}
	if cfg.FeedRateLimitRPS == 0 && cfg.FeedRateLimitBurst == 0 {
		// 未显式配置时给一组和 Flink 判定尺度对齐的实验默认值。
		cfg.FeedRateLimitRPS = 1.5
		cfg.FeedRateLimitBurst = 3
	}

	s := &Server{
		cfg:           cfg,
		mux:           http.NewServeMux(),
		templates:     mustParseTemplates(),
		rateLimitHits: make(map[string]int),
		feedLimiter:   newDomainRateLimiter(cfg.FeedRateLimitRPS, cfg.FeedRateLimitBurst),
	}
	s.routes()
	return s.withAccessLog(s.mux)
}

// routes 固定 mock 站点对外暴露的路由面。
func (s *Server) routes() {
	staticFiles, err := fs.Sub(embeddedFiles, "static")
	if err != nil {
		panic(err)
	}

	s.mux.Handle("GET /assets/", http.StripPrefix("/assets/", http.FileServer(http.FS(staticFiles))))
	s.mux.HandleFunc("GET /healthz", s.healthz)
	s.mux.HandleFunc("GET /", s.index)
	s.mux.HandleFunc("GET /static/page/{id}", s.staticPage)
	s.mux.HandleFunc("GET /dynamic/page/{id}", s.dynamicPage)
	s.mux.HandleFunc("GET /fingerprint", s.fingerprintPage)
	s.mux.HandleFunc("GET /fingerprint/{section}", s.fingerprintPage)
	s.mux.HandleFunc("POST /api/fingerprint", s.fingerprintAPI)
	s.mux.HandleFunc("GET /signed/page/{level}", s.signedPage)
	s.mux.HandleFunc("GET /api/signed", s.signedAPI)
	s.mux.HandleFunc("GET /login", s.loginForm)
	s.mux.HandleFunc("POST /login", s.loginSubmit)
	s.mux.HandleFunc("GET /private/page/{id}", s.privatePage)
	s.mux.HandleFunc("GET /media/image/{file}", s.image)
	s.mux.HandleFunc("GET /rate-limit", s.rateLimit)
	s.mux.HandleFunc("GET /feed/page/{n}", s.feedPage)
	s.mux.HandleFunc("GET /sitemap.xml", s.sitemap)
}

// healthz 用于本地启动检查和容器健康检查。
func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// index 返回 mock 站点入口页，作为 URL Discovery 的 seed 页面。
func (s *Server) index(w http.ResponseWriter, _ *http.Request) {
	s.render(w, "index.html", nil)
}

// staticPage 返回普通服务端 HTML 页面，用于验证非动态页面采集。
func (s *Server) staticPage(w http.ResponseWriter, r *http.Request) {
	// 从URL中取出id
	id := r.PathValue("id")
	s.render(w, "static_page.html", pageData{ID: id})
}

// dynamicPage 返回带前端脚本的页面，用于验证 Playwright 渲染链路。
// 动态渲染链路是一个很典型的“服务端返回壳页面，浏览器执行 JS 后补正文”的流程
// /dynamic/page/{id}
func (s *Server) dynamicPage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.render(w, "dynamic_page.html", pageData{ID: id})
}

// fingerprintPage 返回浏览器指纹采集页，用于验证 browser runtime 暴露的环境画像。
func (s *Server) fingerprintPage(w http.ResponseWriter, r *http.Request) {
	section := r.PathValue("section")
	if section == "" {
		section = "summary"
	}
	s.render(w, "fingerprint.html", pageData{ID: section})
}

// FingerprintReport 是浏览器端上报的第一版指纹数据结构。
type FingerprintReport struct {
	TraceID     string         `json:"trace_id"`
	URL         string         `json:"url"`
	CollectedAt string         `json:"collected_at"`
	Header      map[string]any `json:"header"`
	Browser     map[string]any `json:"browser"`
	Graphics    map[string]any `json:"graphics"`
	Audio       map[string]any `json:"audio"`
	Device      map[string]any `json:"device"`
	Locale      map[string]any `json:"locale"`
	Storage     map[string]any `json:"storage"`
	Automation  map[string]any `json:"automation"`
}

// fingerprintAPI 接收浏览器端指纹 JSON，返回稳定摘要和可解释的一致性标记。
func (s *Server) fingerprintAPI(w http.ResponseWriter, r *http.Request) {
	var report FingerprintReport
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := decoder.Decode(&report); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"ok":    false,
			"route": "/api/fingerprint",
			"error": "invalid_json",
		})
		return
	}
	if report.TraceID == "" || report.URL == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"ok":    false,
			"route": "/api/fingerprint",
			"error": "missing_required_fields",
		})
		return
	}

	enrichFingerprintHeader(r, &report)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"route":          "/api/fingerprint",
		"fingerprint_id": fingerprintID(report),
		"risk_flags":     fingerprintRiskFlags(report),
		"summary":        fingerprintSummary(report),
	})
}

func enrichFingerprintHeader(r *http.Request, report *FingerprintReport) {
	if report.Header == nil {
		report.Header = make(map[string]any)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || host == "" {
		host = r.RemoteAddr
	}
	report.Header["ip"] = host
	report.Header["user_agent_header"] = r.UserAgent()
	report.Header["accept_language_header"] = r.Header.Get("Accept-Language")
	report.Header["accept_encoding_header"] = r.Header.Get("Accept-Encoding")
	report.Header["sec_ch_ua"] = r.Header.Get("Sec-CH-UA")
	report.Header["sec_ch_ua_platform"] = r.Header.Get("Sec-CH-UA-Platform")
	report.Header["server_time"] = time.Now().UTC().Format(time.RFC3339)
	report.Header["request_tls"] = r.TLS != nil
}

func fingerprintID(report FingerprintReport) string {
	encoded, _ := json.Marshal(report)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

func fingerprintSummary(report FingerprintReport) map[string]any {
	return map[string]any{
		"user_agent":     stringValue(report.Browser, "userAgent"),
		"platform":       stringValue(report.Browser, "platform"),
		"timezone":       stringValue(report.Locale, "timeZone"),
		"language":       stringValue(report.Locale, "language"),
		"webgl_renderer": stringValue(report.Graphics, "webglRenderer"),
		"screen":         stringValue(report.Device, "screen"),
	}
}

func fingerprintRiskFlags(report FingerprintReport) []string {
	flags := make([]string, 0)
	if boolValue(report.Automation, "webdriver") || boolValue(report.Browser, "webdriver") {
		flags = append(flags, "webdriver_true")
	}
	if headerUA := stringValue(report.Header, "user_agent_header"); headerUA != "" {
		if jsUA := stringValue(report.Browser, "userAgent"); jsUA != "" && headerUA != jsUA {
			flags = append(flags, "ua_header_js_mismatch")
		}
	}
	if headerLanguage := stringValue(report.Header, "accept_language_header"); headerLanguage != "" {
		if language := stringValue(report.Locale, "language"); language != "" && !strings.Contains(headerLanguage, language) {
			flags = append(flags, "accept_language_mismatch")
		}
	}
	if tzFromIP := stringValue(report.Header, "timezone_based_on_ip"); tzFromIP != "" {
		if tz := stringValue(report.Locale, "timeZone"); tz != "" && tzFromIP != tz {
			flags = append(flags, "timezone_ip_mismatch")
		}
	}
	if report.Graphics != nil {
		if stringValue(report.Graphics, "canvasHash") == "" {
			flags = append(flags, "canvas_empty")
		}
		if stringValue(report.Graphics, "webglRenderer") == "" {
			flags = append(flags, "webgl_renderer_empty")
		}
	}
	if report.Locale != nil {
		if lengthValue(report.Locale, "languages") == 0 {
			flags = append(flags, "languages_empty")
		}
	}
	return flags
}

func stringValue(section map[string]any, key string) string {
	if section == nil {
		return ""
	}
	value, ok := section[key]
	if !ok || value == nil {
		return ""
	}
	switch typed := value.(type) {
	case string:
		return typed
	default:
		return fmt.Sprint(typed)
	}
}

func boolValue(section map[string]any, key string) bool {
	if section == nil {
		return false
	}
	value, ok := section[key]
	if !ok {
		return false
	}
	typed, ok := value.(bool)
	return ok && typed
}

func lengthValue(section map[string]any, key string) int {
	if section == nil {
		return 0
	}
	switch typed := section[key].(type) {
	case []any:
		return len(typed)
	case []string:
		return len(typed)
	default:
		return 0
	}
}

// signedPage 返回 JS 加签页面，用于分层模拟 Web 端签名接口。
func (s *Server) signedPage(w http.ResponseWriter, r *http.Request) {
	level := r.PathValue("level")
	if level == "" {
		level = "basic"
	}
	s.render(w, "signed_page.html", pageData{ID: level, SignSecret: s.cfg.SignSecret})
}

const signedAPITimeWindow = 5 * time.Minute

// signedAPI 校验 JS 生成的 ts/nonce/sign，用 HMAC 模拟 Web 接口签名。
func (s *Server) signedAPI(w http.ResponseWriter, r *http.Request) {
	ts := r.URL.Query().Get("ts")
	nonce := r.URL.Query().Get("nonce")
	sign := r.URL.Query().Get("sign")
	level := r.URL.Query().Get("level")
	if level == "" {
		level = "basic"
	}
	if ts == "" || nonce == "" || sign == "" {
		writeSignedError(w, "missing_signature")
		return
	}
	if level != "basic" && level != "cookie" && level != "fingerprint" {
		writeSignedError(w, "invalid_level")
		return
	}
	parsedTS, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		writeSignedError(w, "invalid_ts")
		return
	}
	requestTime := time.Unix(parsedTS, 0)
	if requestTime.Before(time.Now().Add(-signedAPITimeWindow)) || requestTime.After(time.Now().Add(signedAPITimeWindow)) {
		writeSignedError(w, "expired_ts")
		return
	}
	cookieValue := ""
	if level == "cookie" || level == "fingerprint" {
		cookie, err := r.Cookie("signed_session")
		if err != nil || cookie.Value == "" {
			writeSignedError(w, "missing_cookie")
			return
		}
		cookieValue = cookie.Value
	}
	fingerprint := ""
	if level == "fingerprint" {
		fingerprint = r.URL.Query().Get("fp")
		if fingerprint == "" {
			writeSignedError(w, "missing_fingerprint")
			return
		}
	}
	expected := signHMAC(s.cfg.SignSecret, signedPayload(r.URL.Path, ts, nonce, level, cookieValue, fingerprint))
	if !hmac.Equal([]byte(sign), []byte(expected)) {
		writeSignedError(w, "invalid_signature")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":          true,
		"route":       "/api/signed",
		"level":       level,
		"ts":          ts,
		"nonce":       nonce,
		"fingerprint": fingerprint,
	})
}

func writeSignedError(w http.ResponseWriter, errType string) {
	writeJSON(w, http.StatusForbidden, map[string]any{
		"ok":    false,
		"route": "/api/signed",
		"error": errType,
	})
}
func signedPayload(path string, ts string, nonce string, level string, cookieValue string, fingerprint string) string {
	return strings.Join([]string{path, ts, nonce, level, cookieValue, fingerprint}, "\n")
}

func signHMAC(secret string, payload string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// loginForm 返回登录页，用于验证采集端的表单提交和 cookie 保存。
func (s *Server) loginForm(w http.ResponseWriter, _ *http.Request) {
	s.render(w, "login.html", nil)
}

// loginSubmit 写入 mock session cookie。
func (s *Server) loginSubmit(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     s.cfg.SessionCookie,
		Value:    "mock-session",
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	})
	http.Redirect(w, r, "/private/page/1", http.StatusSeeOther)
}

// privatePage 是登录态 fixture 页面。
func (s *Server) privatePage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.render(w, "private_page.html", pageData{ID: id})
}

// image 返回确定性的媒体资源 fixture。
func (s *Server) image(w http.ResponseWriter, r *http.Request) {
	file := r.PathValue("file")
	id, ok := strings.CutSuffix(file, ".jpg")
	if !ok || id == "" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Mock-Image-ID", id)
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, "图片 fixture %s\n", id)
}

// rateLimit 默认按客户端 IP 模拟反爬频控；超过阈值后稳定返回 429。
func (s *Server) rateLimit(w http.ResponseWriter, r *http.Request) {
	key := rateLimitKey(r)
	limit := 1
	if rawLimit := r.URL.Query().Get("limit"); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err == nil && parsed >= 0 {
			limit = parsed
		}
	}

	s.rateLimitMu.Lock()
	s.rateLimitHits[key]++
	count := s.rateLimitHits[key]
	s.rateLimitMu.Unlock()

	status := http.StatusOK
	if count > limit {
		// 这个值就是429
		status = http.StatusTooManyRequests
	}
	writeJSON(w, status, map[string]any{
		"ok":    status == http.StatusOK,
		"route": "/rate-limit",
		"key":   key,
		"count": count,
		"limit": limit,
	})
}

func rateLimitKey(r *http.Request) string {
	if testKey := r.URL.Query().Get("test_key"); testKey != "" {
		return "test:" + testKey
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || host == "" {
		host = r.RemoteAddr
	}
	return "ip:" + host + ":route:" + r.URL.Path
}

// feedPageData 是无限翻页模板的数据模型。
type feedPageData struct {
	N      int64
	Next   int64
	Fanout []int64
}

// feedPage 是无限翻页 fixture：每一页链向下一页并额外 fan-out 几条,
// 从而给 Frontier 源源不断地产出可继续抓取的 URL。该路径受 domain 级速率型
// 限速器约束:全速抓取会触发 429,让 Flink 把该 domain 判为坏并驱动降速反馈。
func (s *Server) feedPage(w http.ResponseWriter, r *http.Request) {
	n, err := strconv.ParseInt(r.PathValue("n"), 10, 64)
	if err != nil || n < 1 {
		http.NotFound(w, r)
		return
	}

	// 速率型限速:按 domain(host) 取令牌,取不到就返回 429,让 fetcher 记为 rate_limited。
	if !s.feedLimiter.allow(feedRateLimitKey(r)) {
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"ok":    false,
			"route": "/feed/page",
			"page":  n,
			"error": "rate_limited",
		})
		return
	}

	// fan-out 到 n*2 和 n*2+1,配合"下一页 n+1",提高 URL 发现速率但保持确定性。
	data := feedPageData{
		N:      n,
		Next:   n + 1,
		Fanout: []int64{n * 2, n*2 + 1},
	}
	s.render(w, "feed_page.html", data)
}

// feedRateLimitKey 以请求的 Host 作为限速维度。mock-site 一个 host 就是 Flink 眼里
// 的一个 domain,所以按 host 限速等价于按 domain 限速。
func feedRateLimitKey(r *http.Request) string {
	if testKey := r.URL.Query().Get("test_key"); testKey != "" {
		return "test:" + testKey
	}
	host := r.Host
	if host == "" {
		host = "unknown"
	}
	return "host:" + host
}

// sitemap 返回结构化 XML，给 URL Discovery 提供稳定的入口 URL。
func (s *Server) sitemap(w http.ResponseWriter, r *http.Request) {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	base := scheme + "://" + r.Host
	writeXML(w, http.StatusOK, newSitemap(base))
}

// withAccessLog 保留统一中间件入口，便于接入访问日志和指标。
func (s *Server) withAccessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
	})
}

// writeJSON 统一 JSON 响应头和编码方式。
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// writeXML 统一 XML 响应头，并补齐标准 XML 头。
func writeXML(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(xml.Header))
	_ = xml.NewEncoder(w).Encode(body)
}
