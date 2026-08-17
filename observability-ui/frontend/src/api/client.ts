import type {
  AuthSession,
  CleanerLlmReviewResponse,
  ComponentHealthResponse,
  DomainQualityResponse,
  DomainErrorsResponse,
  FacetsResponse,
  HealthResponse,
  HostMetricsResponse,
  LogFilters,
  LogListResponse,
  OverviewResponse,
  ServicesResponse,
  TraceResponse
} from "./types";

async function requestJSON<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    credentials: "same-origin",
    headers: {
      Accept: "application/json",
      ...init?.headers
    }
  });
  if (!response.ok) {
    const text = await response.text();
    throw new Error(text || `Request failed: ${response.status}`);
  }
  return (await response.json()) as T;
}

export async function getAuthSession(): Promise<AuthSession> {
  const response = await fetch("/api/auth/session", {
    credentials: "same-origin",
    headers: { Accept: "application/json" }
  });
  if (response.status === 401) {
    return { authenticated: false };
  }
  if (!response.ok) {
    const text = await response.text();
    throw new Error(text || `Request failed: ${response.status}`);
  }
  return (await response.json()) as AuthSession;
}

export function login(username: string, password: string): Promise<AuthSession> {
  return requestJSON<AuthSession>("/api/auth/login", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ username, password })
  });
}

export async function logout(): Promise<void> {
  const response = await fetch("/api/auth/logout", {
    method: "POST",
    credentials: "same-origin"
  });
  if (!response.ok) {
    const text = await response.text();
    throw new Error(text || `Request failed: ${response.status}`);
  }
}

function withParams(path: string, params: Record<string, string | number | undefined>): string {
  const search = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== "") {
      search.set(key, String(value));
    }
  });
  const suffix = search.toString();
  return suffix ? `${path}?${suffix}` : path;
}

export function getOverview(windowMinutes: number, includeInfra = false): Promise<OverviewResponse> {
  return requestJSON<OverviewResponse>(
    withParams("/api/overview", { window_minutes: windowMinutes, include_infra: includeInfra ? "true" : undefined })
  );
}

export function getLogs(filters: LogFilters): Promise<LogListResponse> {
  return requestJSON<LogListResponse>(
    withParams("/api/logs", {
      from: filters.from,
      to: filters.to,
      service: filters.service,
      node: filters.node,
      level: filters.level,
      event: filters.event,
      trace_id: filters.trace_id,
      url_hash: filters.url_hash,
      normalized_url: filters.normalized_url,
      domain: filters.domain,
      error_type: filters.error_type,
      message: filters.message,
      include_infra: filters.include_infra ? "true" : undefined,
      limit: filters.limit,
      offset: filters.offset
    })
  );
}

export function getFacets(windowMinutes: number, includeInfra = false): Promise<FacetsResponse> {
  return requestJSON<FacetsResponse>(
    withParams("/api/logs/facets", { window_minutes: windowMinutes, include_infra: includeInfra ? "true" : undefined })
  );
}

export function getTrace(traceId: string): Promise<TraceResponse> {
  return requestJSON<TraceResponse>(`/api/traces/${encodeURIComponent(traceId)}`);
}

export function getDomainErrors(windowMinutes: number, includeInfra = false): Promise<DomainErrorsResponse> {
  return requestJSON<DomainErrorsResponse>(
    withParams("/api/domains/errors", { window_minutes: windowMinutes, include_infra: includeInfra ? "true" : undefined })
  );
}

export function getHealth(): Promise<HealthResponse> {
  return requestJSON<HealthResponse>("/api/health");
}

export function getServices(windowMinutes: number, includeInfra = false): Promise<ServicesResponse> {
  return requestJSON<ServicesResponse>(
    withParams("/api/services", { window_minutes: windowMinutes, include_infra: includeInfra ? "true" : undefined })
  );
}

export function getComponentHealth(): Promise<ComponentHealthResponse> {
  return requestJSON<ComponentHealthResponse>("/api/components/health");
}

export function getHostMetrics(): Promise<HostMetricsResponse> {
  return requestJSON<HostMetricsResponse>("/api/hosts");
}

export function getDomainQuality(windowMinutes: number, limit = 100): Promise<DomainQualityResponse> {
  return requestJSON<DomainQualityResponse>(
    withParams("/api/domains/quality", { window_minutes: windowMinutes, limit })
  );
}

export function getCleanerLlmReview(hour?: string, limit = 10): Promise<CleanerLlmReviewResponse> {
  return requestJSON<CleanerLlmReviewResponse>(
    withParams("/api/cleaner/llm-review", { hour, limit })
  );
}
