package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/cleanerstore"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/clickhouse"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/components"
	"github.com/X1aoR0/WebOne-/observability-ui/backend/internal/policystore"
)

// Store 抽象 dashboard API 需要的数据查询能力，便于 handler 单测使用 fake 实现。
type Store interface {
	Ping(context.Context) error
	Overview(context.Context, int, bool) (clickhouse.Overview, error)
	Logs(context.Context, clickhouse.LogFilter) (clickhouse.LogList, error)
	Facets(context.Context, int, bool) (clickhouse.Facets, error)
	Trace(context.Context, string) ([]clickhouse.LogRow, error)
	DomainErrors(context.Context, int, bool) ([]clickhouse.DomainError, error)
	Services(context.Context, int, bool) ([]clickhouse.ServiceStatus, error)
	DomainQuality(context.Context, int, int) ([]clickhouse.DomainQuality, error)
}

// CleanerStore 抽象 Cleaner 小时快照读取能力。
type CleanerStore interface {
	Snapshot(context.Context, string) (cleanerstore.Snapshot, error)
	LlmReviewSnapshot(context.Context, string, int) (cleanerstore.LlmReviewSnapshot, error)
}

type PolicyStore interface {
	DomainPolicies(context.Context, []string) (map[string]policystore.DomainPolicy, error)
}

// Config 保存 API 层配置。
type Config struct {
	DefaultLimit    int
	MaxLimit        int
	Environment     string
	Version         string
	StaticDir       string
	ComponentProber *components.Prober
	HostMetrics     *components.HostMetricsCollector
	AuthUsername    string
	AuthPassword    string
	SessionSecret   string
	SessionTTL      time.Duration
	SecureCookie    bool
	CleanerStore    CleanerStore
	PolicyStore     PolicyStore
}

// Server 封装 dashboard API 路由。
type Server struct {
	store           Store
	defaultLimit    int
	maxLimit        int
	environment     string
	version         string
	staticDir       string
	componentProber *components.Prober
	hostMetrics     *components.HostMetricsCollector
	authUsername    string
	authPassword    string
	sessionSecret   string
	sessionTTL      time.Duration
	secureCookie    bool
	cleanerStore    CleanerStore
	policyStore     PolicyStore
	mux             *http.ServeMux
}

// New 创建 dashboard API handler。
func New(store Store, cfg Config) http.Handler {
	if cfg.DefaultLimit <= 0 {
		cfg.DefaultLimit = 50
	}
	if cfg.MaxLimit <= 0 {
		cfg.MaxLimit = 500
	}
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 12 * time.Hour
	}
	s := &Server{
		store:           store,
		defaultLimit:    cfg.DefaultLimit,
		maxLimit:        cfg.MaxLimit,
		environment:     cfg.Environment,
		version:         cfg.Version,
		staticDir:       cfg.StaticDir,
		componentProber: cfg.ComponentProber,
		hostMetrics:     cfg.HostMetrics,
		authUsername:    strings.TrimSpace(cfg.AuthUsername),
		authPassword:    cfg.AuthPassword,
		sessionSecret:   cfg.SessionSecret,
		sessionTTL:      cfg.SessionTTL,
		secureCookie:    cfg.SecureCookie,
		cleanerStore:    cfg.CleanerStore,
		policyStore:     cfg.PolicyStore,
		mux:             http.NewServeMux(),
	}
	s.routes()
	return s.withCommonHeaders(s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/health", s.health)
	s.mux.HandleFunc("POST /api/auth/login", s.login)
	s.mux.HandleFunc("POST /api/auth/logout", s.logout)
	s.mux.HandleFunc("GET /api/auth/session", s.authStatus)
	protected := http.NewServeMux()
	protected.HandleFunc("GET /api/overview", s.overview)
	protected.HandleFunc("GET /api/logs", s.logs)
	protected.HandleFunc("GET /api/logs/facets", s.facets)
	protected.HandleFunc("GET /api/traces/{trace_id}", s.trace)
	protected.HandleFunc("GET /api/domains/errors", s.domainErrors)
	protected.HandleFunc("GET /api/domains/quality", s.domainQuality)
	protected.HandleFunc("GET /api/cleaner/top-documents", s.cleanerTopDocuments)
	protected.HandleFunc("GET /api/cleaner/llm-review", s.cleanerLlmReview)
	protected.HandleFunc("GET /api/services", s.services)
	protected.HandleFunc("GET /api/components/health", s.componentHealth)
	protected.HandleFunc("GET /api/hosts", s.hosts)
	s.mux.Handle("/api/", s.requireAuthentication(protected))
	if s.staticDir != "" {
		s.mux.Handle("/", spaHandler(s.staticDir))
	}
}

func (s *Server) cleanerTopDocuments(w http.ResponseWriter, r *http.Request) {
	if s.cleanerStore == nil {
		writeError(w, http.StatusServiceUnavailable, cleanerstore.UnconfiguredError())
		return
	}
	hour := strings.TrimSpace(r.URL.Query().Get("hour"))
	if hour != "" {
		if _, err := time.Parse("2006-01-02T15", hour); err != nil {
			writeError(w, http.StatusBadRequest, errors.New("hour must use YYYY-MM-DDTHH"))
			return
		}
	}
	snapshot, err := s.cleanerStore.Snapshot(r.Context(), hour)
	if err != nil {
		if strings.Contains(err.Error(), "is not available") {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, snapshot)
}

func (s *Server) cleanerLlmReview(w http.ResponseWriter, r *http.Request) {
	if s.cleanerStore == nil {
		writeError(w, http.StatusServiceUnavailable, cleanerstore.UnconfiguredError())
		return
	}
	hour := strings.TrimSpace(r.URL.Query().Get("hour"))
	if hour != "" {
		if _, err := time.Parse("2006-01-02T15", hour); err != nil {
			writeError(w, http.StatusBadRequest, errors.New("hour must use YYYY-MM-DDTHH"))
			return
		}
	}
	limit := parsePositiveInt(r.URL.Query().Get("limit"), 10, 100)
	snapshot, err := s.cleanerStore.LlmReviewSnapshot(r.Context(), hour, limit)
	if err != nil {
		if strings.Contains(err.Error(), "is not available") {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, snapshot)
}

func (s *Server) hosts(w http.ResponseWriter, r *http.Request) {
	if s.hostMetrics == nil {
		writeJSON(w, http.StatusOK, map[string]any{"items": []components.HostMetrics{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items": s.hostMetrics.CollectAll(r.Context()),
	})
}

func (s *Server) componentHealth(w http.ResponseWriter, r *http.Request) {
	checkedAt := time.Now().UTC().Format(time.RFC3339Nano)
	items := []components.Component{
		{
			Name:      "Dashboard",
			Kind:      "control-plane",
			Location:  "local",
			Status:    components.StatusHealthy,
			Target:    "self",
			Detail:    "Dashboard API is serving requests",
			CheckedAt: checkedAt,
		},
	}
	clickHouse := components.Component{
		Name:      "ClickHouse",
		Kind:      "analytics",
		Location:  "local",
		Status:    components.StatusHealthy,
		Target:    "configured ClickHouse endpoint",
		CheckedAt: checkedAt,
	}
	startedAt := time.Now()
	if err := s.store.Ping(r.Context()); err != nil {
		clickHouse.Status = components.StatusUnhealthy
		clickHouse.Detail = err.Error()
	} else {
		clickHouse.Detail = "SELECT 1 succeeded"
	}
	clickHouse.LatencyMS = time.Since(startedAt).Milliseconds()
	items = append(items, clickHouse)
	if s.componentProber != nil {
		items = append(items, s.componentProber.ProbeAll(r.Context())...)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items": items,
	})
}

// 检查ClickHouse还在不
func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	status := map[string]string{
		"status":      "ok",
		"clickhouse":  "ok",
		"environment": s.environment,
		"version":     s.version,
	}
	if err := s.store.Ping(r.Context()); err != nil {
		status["status"] = "degraded"
		status["clickhouse"] = "error"
		writeJSON(w, http.StatusServiceUnavailable, status)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) services(w http.ResponseWriter, r *http.Request) {
	windowMinutes := parsePositiveInt(r.URL.Query().Get("window_minutes"), 30, 24*60)
	includeInfra := parseBool(r.URL.Query().Get("include_infra"))
	result, err := s.store.Services(r.Context(), windowMinutes, includeInfra)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"window_minutes": windowMinutes,
		"items":          result,
	})
}

func (s *Server) domainQuality(w http.ResponseWriter, r *http.Request) {
	windowMinutes := parsePositiveInt(r.URL.Query().Get("window_minutes"), 24*60, 7*24*60)
	limit := parsePositiveInt(r.URL.Query().Get("limit"), s.defaultLimit, s.maxLimit)
	result, err := s.store.DomainQuality(r.Context(), windowMinutes, limit)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	if s.policyStore != nil && len(result) > 0 {
		domains := make([]string, 0, len(result))
		for _, item := range result {
			domains = append(domains, item.Domain)
		}
		policies, policyErr := s.policyStore.DomainPolicies(r.Context(), domains)
		if policyErr != nil {
			writeError(w, http.StatusBadGateway, policyErr)
			return
		}
		for index := range result {
			policy, ok := policies[result[index].Domain]
			if !ok {
				continue
			}
			result[index].ConfiguredQPS = policy.ConfiguredQPS
			result[index].BaseQPS = policy.BaseQPS
			result[index].QualityFactor = policy.QualityFactor
			result[index].TransportMultiplier = policy.TransportMultiplier
			result[index].EffectiveQPS = policy.EffectiveQPS
			if result[index].QualityFactor == 0 {
				result[index].QualityFactor = 1
			}
			if result[index].TransportMultiplier == 0 {
				result[index].TransportMultiplier = result[index].QuotaMultiplier
			}
			if result[index].TransportMultiplier == 0 {
				result[index].TransportMultiplier = 1
			}
			if result[index].BaseQPS == 0 &&
				result[index].EffectiveQPS > 0 &&
				result[index].TransportMultiplier > 0 {
				result[index].BaseQPS = result[index].EffectiveQPS / result[index].TransportMultiplier
			}
			if result[index].BaseQPS == 0 && result[index].ConfiguredQPS > 0 {
				result[index].BaseQPS = result[index].ConfiguredQPS * result[index].QualityFactor
			}
			if result[index].ConfiguredQPS == 0 && result[index].BaseQPS > 0 {
				result[index].ConfiguredQPS = result[index].BaseQPS / result[index].QualityFactor
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"window_minutes": windowMinutes,
		"items":          result,
	})
}

func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	windowMinutes := parsePositiveInt(r.URL.Query().Get("window_minutes"), 30, 24*60)
	includeInfra := parseBool(r.URL.Query().Get("include_infra"))
	result, err := s.store.Overview(r.Context(), windowMinutes, includeInfra)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) logs(w http.ResponseWriter, r *http.Request) {
	filter, err := s.parseLogFilter(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	result, err := s.store.Logs(r.Context(), filter)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) facets(w http.ResponseWriter, r *http.Request) {
	windowMinutes := parsePositiveInt(r.URL.Query().Get("window_minutes"), 30, 24*60)
	includeInfra := parseBool(r.URL.Query().Get("include_infra"))
	result, err := s.store.Facets(r.Context(), windowMinutes, includeInfra)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// 按trace_id过滤，因为trace_id 是排障时间线，
func (s *Server) trace(w http.ResponseWriter, r *http.Request) {
	traceID := strings.TrimSpace(r.PathValue("trace_id"))
	if traceID == "" {
		writeError(w, http.StatusBadRequest, errors.New("trace_id is required"))
		return
	}
	rows, err := s.store.Trace(r.Context(), traceID)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"trace_id": traceID,
		"items":    rows,
	})
}

func (s *Server) domainErrors(w http.ResponseWriter, r *http.Request) {
	windowMinutes := parsePositiveInt(r.URL.Query().Get("window_minutes"), 30, 24*60)
	includeInfra := parseBool(r.URL.Query().Get("include_infra"))
	result, err := s.store.DomainErrors(r.Context(), windowMinutes, includeInfra)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"window_minutes": windowMinutes,
		"items":          result,
	})
}

func (s *Server) parseLogFilter(r *http.Request) (clickhouse.LogFilter, error) {
	query := r.URL.Query()
	limit := parsePositiveInt(query.Get("limit"), s.defaultLimit, s.maxLimit)
	offset := parseNonNegativeInt(query.Get("offset"), 0)
	filter := clickhouse.LogFilter{
		Service:       strings.TrimSpace(query.Get("service")),
		Node:          strings.TrimSpace(query.Get("node")),
		Level:         strings.ToUpper(strings.TrimSpace(query.Get("level"))),
		Event:         strings.TrimSpace(query.Get("event")),
		TraceID:       strings.TrimSpace(query.Get("trace_id")),
		URLHash:       strings.TrimSpace(query.Get("url_hash")),
		NormalizedURL: strings.TrimSpace(query.Get("normalized_url")),
		Domain:        strings.TrimSpace(query.Get("domain")),
		ErrorType:     strings.TrimSpace(query.Get("error_type")),
		Message:       strings.TrimSpace(query.Get("message")),
		IncludeInfra:  parseBool(query.Get("include_infra")),
		Limit:         limit,
		Offset:        offset,
	}
	var err error
	if raw := strings.TrimSpace(query.Get("from")); raw != "" {
		filter.From, err = time.Parse(time.RFC3339, raw)
		if err != nil {
			return clickhouse.LogFilter{}, errors.New("from must be RFC3339 time")
		}
	}
	if raw := strings.TrimSpace(query.Get("to")); raw != "" {
		filter.To, err = time.Parse(time.RFC3339, raw)
		if err != nil {
			return clickhouse.LogFilter{}, errors.New("to must be RFC3339 time")
		}
	}
	return filter, nil
}

func parseBool(raw string) bool {
	parsed, err := strconv.ParseBool(strings.TrimSpace(raw))
	return err == nil && parsed
}

func parsePositiveInt(raw string, fallback int, maxValue int) int {
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return fallback
	}
	if maxValue > 0 && parsed > maxValue {
		return maxValue
	}
	return parsed
}

func parseNonNegativeInt(raw string, fallback int) int {
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 0 {
		return fallback
	}
	return parsed
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func (s *Server) withCommonHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "same-origin")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'")
		next.ServeHTTP(w, r)
	})
}
