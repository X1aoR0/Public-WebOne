package clickhouse

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// LogFilter 是 /api/logs 的查询条件。
type LogFilter struct {
	From          time.Time
	To            time.Time
	Service       string
	Node          string
	Level         string
	Event         string
	TraceID       string
	URLHash       string
	NormalizedURL string
	Domain        string
	ErrorType     string
	Message       string
	IncludeInfra  bool
	Limit         int
	Offset        int
}

// LogRow 对应 service_logs 的一行展示数据。
type LogRow struct {
	TS            string `json:"ts"`
	Service       string `json:"service"`
	Node          string `json:"node"`
	Level         string `json:"level"`
	Event         string `json:"event"`
	TraceID       string `json:"trace_id"`
	URLHash       string `json:"url_hash"`
	NormalizedURL string `json:"normalized_url"`
	Domain        string `json:"domain"`
	ErrorType     string `json:"error_type"`
	Message       string `json:"message"`
	Attrs         string `json:"attrs"`
}

// LogList 是日志列表返回值。
type LogList struct {
	Items      []LogRow `json:"items"`
	Limit      int      `json:"limit"`
	Offset     int      `json:"offset"`
	NextOffset int      `json:"next_offset"`
}

// Overview 是首页摘要数据。
type Overview struct {
	WindowMinutes   int          `json:"window_minutes"`
	TotalLogs       uint64       `json:"total_logs"`
	TotalCrawledURL uint64       `json:"total_crawled_urls"`
	WarnCount       uint64       `json:"warn_count"`
	ErrorCount      uint64       `json:"error_count"`
	ActiveService   uint64       `json:"active_services"`
	ActiveDomains   uint64       `json:"active_domains"`
	LastErrorAt     string       `json:"last_error_at"`
	LevelCounts     []CountPoint `json:"level_counts"`
	TopErrorTypes   []CountPoint `json:"top_error_types"`
	TopDomains      []CountPoint `json:"top_domains"`
	LogTrend        []TrendPoint `json:"log_trend"`
}

type CountPoint struct {
	Name  string `json:"name"`
	Count uint64 `json:"count"`
}

type TrendPoint struct {
	Minute string `json:"minute"`
	Count  uint64 `json:"count"`
}

// Facets 是日志过滤器可选项。
type Facets struct {
	Services   []string `json:"services"`
	Levels     []string `json:"levels"`
	Events     []string `json:"events"`
	ErrorTypes []string `json:"error_types"`
}

// DomainError 是 domain 错误排行。
type DomainError struct {
	Domain     string `json:"domain"`
	Service    string `json:"service"`
	ErrorType  string `json:"error_type"`
	ErrorCount uint64 `json:"error_count"`
	LastSeen   string `json:"last_seen"`
}

// ServiceStatus 汇总一个服务在时间窗口内的活跃度和错误情况。
type ServiceStatus struct {
	Service      string `json:"service"`
	Node         string `json:"node"`
	TotalLogs    uint64 `json:"total_logs"`
	WarnCount    uint64 `json:"warn_count"`
	ErrorCount   uint64 `json:"error_count"`
	LastSeen     string `json:"last_seen"`
	TopEvent     string `json:"top_event"`
	TopErrorType string `json:"top_error_type"`
	Status       string `json:"status"`
}

// DomainQuality 对应 Flink domain_feedback 落库后的最新窗口指标。
type DomainQuality struct {
	WindowStart           string  `json:"window_start"`
	WindowEnd             string  `json:"window_end"`
	Domain                string  `json:"domain"`
	HealthState           string  `json:"health_state"`
	Reason                string  `json:"reason"`
	TotalCount            uint64  `json:"total_count"`
	SuccessCount          uint64  `json:"success_count"`
	TimeoutCount          uint64  `json:"timeout_count"`
	HTTP4xxCount          uint64  `json:"http_4xx_count"`
	HTTP5xxCount          uint64  `json:"http_5xx_count"`
	AvgLatencyMS          float64 `json:"avg_latency_ms"`
	MaxLatencyMS          uint32  `json:"max_latency_ms"`
	SuccessRate           float64 `json:"success_rate"`
	TimeoutRate           float64 `json:"timeout_rate"`
	QuotaMultiplier       float64 `json:"quota_multiplier"`
	ConsecutiveBadWindows uint32  `json:"consecutive_bad_windows"`
	ConfiguredQPS         float64 `json:"configured_qps"`
	BaseQPS               float64 `json:"base_qps"`
	QualityFactor         float64 `json:"quality_factor"`
	TransportMultiplier   float64 `json:"transport_multiplier"`
	EffectiveQPS          float64 `json:"effective_qps"`
}

// ClickHouse Logs查询
func (c *Client) Logs(ctx context.Context, filter LogFilter) (LogList, error) {
	// 生成过滤条件
	where, params := buildLogWhere(filter)
	// 核心查询语句
	// LIMIT和OFFSET用于构成分页

	//   limit=50 offset=0
	//     第 1 页

	//   limit=50 offset=50
	//     第 2 页
	query := fmt.Sprintf(`
		SELECT
			formatDateTime(ts, '%%Y-%%m-%%dT%%H:%%i:%%S.%%fZ', 'UTC') AS ts,
			service,
			node,
			level,
			event,
			trace_id,
			url_hash,
			normalized_url,
			domain,
			error_type,
			message,
			attrs
		FROM service_logs AS logs
		%s
		ORDER BY logs.ts DESC
		LIMIT %d
		OFFSET %d
	`, where, filter.Limit, filter.Offset)

	var rows []LogRow
	if err := c.QueryJSONEachRow(ctx, query, params, &rows); err != nil {
		return LogList{}, err
	}
	nextOffset := filter.Offset
	if len(rows) == filter.Limit {
		nextOffset = filter.Offset + filter.Limit
	}
	return LogList{
		Items:      rows,
		Limit:      filter.Limit,
		Offset:     filter.Offset,
		NextOffset: nextOffset,
	}, nil
}

// Trace这里固定了LIMIT 500
func (c *Client) Trace(ctx context.Context, traceID string) ([]LogRow, error) {
	filter := LogFilter{TraceID: traceID, Limit: 500}
	where, params := buildLogWhere(filter)
	query := fmt.Sprintf(`
		SELECT
			formatDateTime(ts, '%%Y-%%m-%%dT%%H:%%i:%%S.%%fZ', 'UTC') AS ts,
			service,
			node,
			level,
			event,
			trace_id,
			url_hash,
			normalized_url,
			domain,
			error_type,
			message,
			attrs
		FROM service_logs AS logs
		%s
		ORDER BY logs.ts ASC
		LIMIT 500
	`, where)
	var rows []LogRow
	return rows, c.QueryJSONEachRow(ctx, query, params, &rows)
}

// Overview先不管，是一个聚合日志状态的，给Dashboard看的
func (c *Client) Overview(ctx context.Context, windowMinutes int, includeInfra bool) (Overview, error) {
	params := map[string]string{"minutes": strconv.Itoa(windowMinutes)}
	logScope := eventLogScope(includeInfra)
	overview := Overview{
		WindowMinutes: windowMinutes,
		LevelCounts:   []CountPoint{},
		TopErrorTypes: []CountPoint{},
		TopDomains:    []CountPoint{},
		LogTrend:      []TrendPoint{},
	}

	var totals []struct {
		TotalLogs     uint64 `json:"total_logs"`
		WarnCount     uint64 `json:"warn_count"`
		ErrorCount    uint64 `json:"error_count"`
		ActiveService uint64 `json:"active_services"`
		ActiveDomains uint64 `json:"active_domains"`
		LastErrorAt   string `json:"last_error_at"`
	}
	if err := c.QueryJSONEachRow(ctx, fmt.Sprintf(`
		SELECT
			count() AS total_logs,
			countIf(level = 'WARN') AS warn_count,
			countIf(level IN ('ERROR', 'FATAL')) AS error_count,
			uniqExact(service) AS active_services,
			uniqExactIf(domain, domain != '') AS active_domains,
			ifNull(formatDateTime(maxIf(ts, level IN ('WARN', 'ERROR', 'FATAL')), '%%Y-%%m-%%dT%%H:%%i:%%S.%%fZ', 'UTC'), '') AS last_error_at
		FROM service_logs
		WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
		  %s
	`, logScope), params, &totals); err != nil {
		return Overview{}, err
	}
	if len(totals) > 0 {
		overview.TotalLogs = totals[0].TotalLogs
		overview.WarnCount = totals[0].WarnCount
		overview.ErrorCount = totals[0].ErrorCount
		overview.ActiveService = totals[0].ActiveService
		overview.ActiveDomains = totals[0].ActiveDomains
		if totals[0].WarnCount+totals[0].ErrorCount > 0 {
			overview.LastErrorAt = totals[0].LastErrorAt
		}
	}

	var crawled []struct {
		TotalCrawledURL uint64 `json:"total_crawled_urls"`
	}
	if err := c.QueryJSONEachRow(ctx, `
		SELECT
			uniqExactIf(url_hash, event = 'fetch_task_processed' AND url_hash != '') AS total_crawled_urls
		FROM service_logs
	`, nil, &crawled); err != nil {
		return Overview{}, err
	}
	if len(crawled) > 0 {
		overview.TotalCrawledURL = crawled[0].TotalCrawledURL
	}

	var err error
	if overview.LevelCounts, err = c.countPoints(ctx, params, "level", "level != ''", includeInfra); err != nil {
		return Overview{}, err
	}
	if overview.TopErrorTypes, err = c.countPoints(ctx, params, "error_type", "error_type != ''", includeInfra); err != nil {
		return Overview{}, err
	}
	if overview.TopDomains, err = c.countPoints(ctx, params, "domain", "domain != ''", includeInfra); err != nil {
		return Overview{}, err
	}
	if overview.LogTrend, err = c.logTrend(ctx, params, includeInfra); err != nil {
		return Overview{}, err
	}
	return overview, nil
}

// 这是告诉前端筛选器，有哪些支持的值
//
//	service 下拉框有哪些？
//	level 下拉框有哪些？
//	event 下拉框有哪些？
//	error_type 下拉框有哪些？
func (c *Client) Facets(ctx context.Context, windowMinutes int, includeInfra bool) (Facets, error) {
	params := map[string]string{"minutes": strconv.Itoa(windowMinutes)}
	services := []string{}
	levels := []string{}
	events := []string{}
	errorTypes := []string{}
	if err := c.distinctStrings(ctx, params, "service", &services, includeInfra); err != nil {
		return Facets{}, err
	}
	if err := c.distinctStrings(ctx, params, "level", &levels, includeInfra); err != nil {
		return Facets{}, err
	}
	if err := c.distinctStrings(ctx, params, "event", &events, includeInfra); err != nil {
		return Facets{}, err
	}
	if err := c.distinctStrings(ctx, params, "error_type", &errorTypes, includeInfra); err != nil {
		return Facets{}, err
	}
	return Facets{Services: services, Levels: levels, Events: events, ErrorTypes: errorTypes}, nil
}

func (c *Client) DomainErrors(ctx context.Context, windowMinutes int, includeInfra bool) ([]DomainError, error) {
	params := map[string]string{"minutes": strconv.Itoa(windowMinutes)}
	var rows []DomainError
	err := c.QueryJSONEachRow(ctx, fmt.Sprintf(`
		SELECT
			domain,
			service,
			error_type,
			count() AS error_count,
			formatDateTime(max(ts), '%%Y-%%m-%%dT%%H:%%i:%%S.%%fZ', 'UTC') AS last_seen
		FROM service_logs
		WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
		  AND level IN ('WARN', 'ERROR', 'FATAL')
		  %s
		GROUP BY domain, service, error_type
		ORDER BY error_count DESC, last_seen DESC
		LIMIT 50
	`, eventLogScope(includeInfra)), params, &rows)
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []DomainError{}
	}
	return rows, nil
}

func (c *Client) Services(ctx context.Context, windowMinutes int, includeInfra bool) ([]ServiceStatus, error) {
	params := map[string]string{"minutes": strconv.Itoa(windowMinutes)}
	var rows []ServiceStatus
	err := c.QueryJSONEachRow(ctx, fmt.Sprintf(`
		SELECT
			service,
			node,
			count() AS total_logs,
			countIf(level = 'WARN') AS warn_count,
			countIf(level IN ('ERROR', 'FATAL')) AS error_count,
			formatDateTime(max(ts), '%%Y-%%m-%%dT%%H:%%i:%%S.%%fZ', 'UTC') AS last_seen,
			topK(1)(event)[1] AS top_event,
			if(empty(topKIf(1)(error_type, error_type != '')), '', topKIf(1)(error_type, error_type != '')[1]) AS top_error_type,
			if(error_count > 0, 'error', if(warn_count > 0, 'warning', 'healthy')) AS status
		FROM service_logs
		WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
		  %s
		GROUP BY service, node
		ORDER BY
			multiIf(status = 'error', 0, status = 'warning', 1, 2),
			error_count DESC,
			total_logs DESC
	`, eventLogScope(includeInfra)), params, &rows)
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []ServiceStatus{}
	}
	return rows, nil
}

func (c *Client) DomainQuality(ctx context.Context, windowMinutes int, limit int) ([]DomainQuality, error) {
	params := map[string]string{
		"minutes": strconv.Itoa(windowMinutes),
		"limit":   strconv.Itoa(limit),
	}
	var rows []DomainQuality
	err := c.QueryJSONEachRow(ctx, `
		SELECT
			formatDateTime(window_start, '%Y-%m-%dT%H:%i:%S.%fZ', 'UTC') AS window_start,
			formatDateTime(window_end, '%Y-%m-%dT%H:%i:%S.%fZ', 'UTC') AS window_end,
			domain,
			health_state,
			reason,
			total_count,
			success_count,
			timeout_count,
			http_4xx_count,
			http_5xx_count,
			avg_latency_ms,
			max_latency_ms,
			success_rate,
			timeout_rate,
			quota_multiplier,
			consecutive_bad_windows
		FROM
		(
			SELECT *
			FROM domain_quality_metrics
			WHERE window_end >= now() - toIntervalMinute({minutes:UInt32})
			ORDER BY window_end DESC
			LIMIT 1 BY domain
		)
		ORDER BY
			multiIf(health_state = 'unhealthy', 0, health_state = 'degraded', 1, health_state = 'insufficient_data', 2, 3),
			window_end DESC
		LIMIT {limit:UInt32}
	`, params, &rows)
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []DomainQuality{}
	}
	return rows, nil
}

func (c *Client) countPoints(
	ctx context.Context,
	params map[string]string,
	field string,
	extraWhere string,
	includeInfra bool,
) ([]CountPoint, error) {
	query := fmt.Sprintf(`
		SELECT %s AS name, count() AS count
		FROM service_logs
		WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
		  AND %s
		  %s
		GROUP BY name
		ORDER BY count DESC
		LIMIT 10
	`, field, extraWhere, eventLogScope(includeInfra))
	var rows []CountPoint
	if err := c.QueryJSONEachRow(ctx, query, params, &rows); err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []CountPoint{}
	}
	return rows, nil
}

func (c *Client) logTrend(ctx context.Context, params map[string]string, includeInfra bool) ([]TrendPoint, error) {
	var rows []TrendPoint
	err := c.QueryJSONEachRow(ctx, fmt.Sprintf(`
		SELECT
			formatDateTime(toStartOfMinute(ts), '%%Y-%%m-%%dT%%H:%%i:00Z', 'UTC') AS minute,
			count() AS count
		FROM service_logs
		WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
		  %s
		GROUP BY minute
		ORDER BY minute ASC
	`, eventLogScope(includeInfra)), params, &rows)
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []TrendPoint{}
	}
	return rows, nil
}

func (c *Client) distinctStrings(
	ctx context.Context,
	params map[string]string,
	field string,
	dest *[]string,
	includeInfra bool,
) error {
	query := fmt.Sprintf(`
		SELECT %s AS value
		FROM service_logs
		WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
		  AND %s != ''
		  %s
		GROUP BY value
		ORDER BY value ASC
		LIMIT 100
	`, field, field, eventLogScope(includeInfra))
	var rows []struct {
		Value string `json:"value"`
	}
	if err := c.QueryJSONEachRow(ctx, query, params, &rows); err != nil {
		return err
	}
	for _, row := range rows {
		*dest = append(*dest, row.Value)
	}
	return nil
}

// 构建SQL语句，支持参数化查询
// LogFliter一个示例如下
//
//	LogFilter{
//	    Service: "fetcher",
//	    Level: "WARN",
//	    ErrorType: "rate_limited",
//	}
func buildLogWhere(filter LogFilter) (string, map[string]string) {
	conditions := []string{"1 = 1"}
	params := make(map[string]string)

	// 时间过滤
	if !filter.From.IsZero() {
		conditions = append(conditions, "logs.ts >= parseDateTime64BestEffort({from:String}, 3, 'UTC')")
		params["from"] = filter.From.UTC().Format(time.RFC3339Nano)
	}
	if !filter.To.IsZero() {
		conditions = append(conditions, "logs.ts <= parseDateTime64BestEffort({to:String}, 3, 'UTC')")
		params["to"] = filter.To.UTC().Format(time.RFC3339Nano)
	}
	if !filter.IncludeInfra {
		conditions = append(conditions, eventLogPredicate())
	}
	addStringFilter(&conditions, params, "service", filter.Service)
	addStringFilter(&conditions, params, "node", filter.Node)
	addStringFilter(&conditions, params, "level", filter.Level)
	addStringFilter(&conditions, params, "event", filter.Event)
	addStringFilter(&conditions, params, "trace_id", filter.TraceID)
	addStringFilter(&conditions, params, "url_hash", filter.URLHash)
	addStringFilter(&conditions, params, "normalized_url", filter.NormalizedURL)
	addStringFilter(&conditions, params, "domain", filter.Domain)
	addStringFilter(&conditions, params, "error_type", filter.ErrorType)
	// message过滤则是模糊匹配
	if filter.Message != "" {
		conditions = append(conditions, "positionCaseInsensitive(message, {message:String}) > 0")
		params["message"] = filter.Message
	}
	return "WHERE " + strings.Join(conditions, "\n\t\t  AND "), params
}

// 基础组件日志使用 container_log 事件；同时兼容拆分采集器之前的历史 service 名。
func eventLogPredicate() string {
	return "event != 'container_log' AND NOT startsWith(service, 'infra-') AND service NOT IN ('infra', 'redis', 'redpanda', 'redpanda-console')"
}

func eventLogScope(includeInfra bool) string {
	if includeInfra {
		return ""
	}
	return "AND " + eventLogPredicate()
}

// 过滤语句
func addStringFilter(conditions *[]string, params map[string]string, field string, value string) {
	if value == "" {
		return
	}
	*conditions = append(*conditions, field+" = {"+field+":String}")
	params[field] = value
}
