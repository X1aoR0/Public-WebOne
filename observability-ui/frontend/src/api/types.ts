export type LogLevel = "DEBUG" | "INFO" | "WARN" | "ERROR" | "FATAL" | string;

export interface LogRow {
  ts: string;
  service: string;
  node: string;
  level: LogLevel;
  event: string;
  trace_id: string;
  url_hash: string;
  normalized_url: string;
  domain: string;
  error_type: string;
  message: string;
  attrs: string;
}

export interface LogListResponse {
  items: LogRow[];
  limit: number;
  offset: number;
  next_offset: number;
}

export interface CountPoint {
  name: string;
  count: number;
}

export interface TrendPoint {
  minute: string;
  count: number;
}

export interface OverviewResponse {
  window_minutes: number;
  total_logs: number;
  total_crawled_urls: number;
  warn_count: number;
  error_count: number;
  active_services: number;
  active_domains: number;
  last_error_at: string;
  level_counts: CountPoint[];
  top_error_types: CountPoint[];
  top_domains: CountPoint[];
  log_trend: TrendPoint[];
}

export interface FacetsResponse {
  services: string[];
  levels: string[];
  events: string[];
  error_types: string[];
}

export interface TraceResponse {
  trace_id: string;
  items: LogRow[];
}

export interface DomainError {
  domain: string;
  service: string;
  error_type: string;
  error_count: number;
  last_seen: string;
}

export interface DomainErrorsResponse {
  window_minutes: number;
  items: DomainError[];
}

export interface HealthResponse {
  status: "ok" | "degraded";
  clickhouse: "ok" | "error";
  environment: string;
  version: string;
}

export interface AuthSession {
  authenticated: boolean;
  username?: string;
}

export interface ServiceStatus {
  service: string;
  node: string;
  total_logs: number;
  warn_count: number;
  error_count: number;
  last_seen: string;
  top_event: string;
  top_error_type: string;
  status: "healthy" | "warning" | "error";
}

export interface ServicesResponse {
  window_minutes: number;
  items: ServiceStatus[];
}

export interface ComponentHealth {
  name: string;
  kind: string;
  location: string;
  status: "healthy" | "unhealthy" | "unreachable" | "unconfigured" | string;
  target: string;
  latency_ms: number;
  detail: string;
  checked_at: string;
}

export interface ComponentHealthResponse {
  items: ComponentHealth[];
}

export interface HostMetrics {
  name: string;
  location: string;
  status: "healthy" | "warning" | "critical" | "sampling" | "unhealthy" | "unreachable" | "unconfigured" | string;
  target: string;
  cpu_usage_percent: number | null;
  cpu_cores: number;
  memory_used_bytes: number;
  memory_total_bytes: number;
  memory_used_percent: number;
  disks: HostDisk[];
  load_1: number;
  load_5: number;
  load_15: number;
  uptime_seconds: number;
  latency_ms: number;
  detail: string;
  checked_at: string;
}

export interface HostDisk {
  role: "root" | "data" | string;
  device: string;
  mountpoint: string;
  mounted: boolean;
  used_bytes: number;
  total_bytes: number;
  used_percent: number;
  status: "healthy" | "warning" | "critical" | "unmounted" | string;
  detail: string;
}

export interface HostMetricsResponse {
  items: HostMetrics[];
}

export interface DomainQuality {
  window_start: string;
  window_end: string;
  domain: string;
  health_state: "healthy" | "degraded" | "unhealthy" | "insufficient_data" | string;
  reason: string;
  total_count: number;
  success_count: number;
  timeout_count: number;
  http_4xx_count: number;
  http_5xx_count: number;
  avg_latency_ms: number;
  max_latency_ms: number;
  success_rate: number;
  timeout_rate: number;
  quota_multiplier: number;
  consecutive_bad_windows: number;
  configured_qps: number;
  base_qps: number;
  quality_factor: number;
  transport_multiplier: number;
  effective_qps: number;
}

export interface DomainQualityResponse {
  window_minutes: number;
  items: DomainQuality[];
}

export interface CleanerCountItem {
  name: string;
  count: number;
}

export interface CleanerLlmReviewSummary {
  total_reviews: number;
  accepted: number;
  rejected: number;
  ai_reviewed: number;
  local_rejected: number;
  accept_rate: number;
  average_score: number;
  training_text_chars: number;
  page_types: CleanerCountItem[];
  top_domains: CleanerCountItem[];
}

export interface CleanerLlmReviewDocument {
  rank: number;
  url: string;
  url_hash: string;
  final_url: string;
  domain: string;
  title_hint: string;
  prompt_version: string;
  model: string;
  decision: "accept" | "reject" | string;
  page_type: string;
  score: number;
  confidence: number;
  training_text: string;
  training_text_length: number;
  reason: string;
  prepared_text_length: number;
  fetched_at: string;
  reviewed_at: string;
}

export interface CleanerLlmReviewResponse {
  hour: string;
  hours: string[];
  summary: CleanerLlmReviewSummary;
  top_accepted: CleanerLlmReviewDocument[];
  reject_samples: CleanerLlmReviewDocument[];
  updated_at: string;
}

export interface LogFilters {
  from?: string;
  to?: string;
  service?: string;
  node?: string;
  level?: string;
  event?: string;
  trace_id?: string;
  url_hash?: string;
  normalized_url?: string;
  domain?: string;
  error_type?: string;
  message?: string;
  include_infra?: boolean;
  limit?: number;
  offset?: number;
}
