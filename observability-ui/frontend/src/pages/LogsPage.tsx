import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { getFacets, getLogs } from "../api/client";
import type { LogFilters } from "../api/types";
import { LogTable } from "../components/LogTable";

interface LogsPageProps {
  windowMinutes: number;
  includeInfra: boolean;
  onTraceOpen: (traceId: string) => void;
}

export function LogsPage({ windowMinutes, includeInfra, onTraceOpen }: LogsPageProps) {
  const [filters, setFilters] = useState<LogFilters>({ limit: 100 });
  const queryFilters = useMemo(() => {
    const to = new Date();
    const from = new Date(to.getTime() - windowMinutes * 60_000);
    return {
      ...filters,
      from: from.toISOString(),
      to: to.toISOString(),
      include_infra: includeInfra,
      limit: filters.limit ?? 100
    };
  }, [filters, includeInfra, windowMinutes]);
  const logs = useQuery({
    queryKey: ["logs", queryFilters],
    queryFn: () => getLogs(queryFilters),
    refetchInterval: 10_000
  });
  const facets = useQuery({
    queryKey: ["facets", windowMinutes, includeInfra],
    queryFn: () => getFacets(windowMinutes, includeInfra),
    refetchInterval: 30_000
  });

  const update = (key: keyof LogFilters, value: string) => {
    setFilters((current) => ({ ...current, [key]: value || undefined, offset: 0 }));
  };
  const hasPrevious = (filters.offset ?? 0) > 0;
  const hasNext = Boolean(logs.data && logs.data.next_offset > logs.data.offset);

  return (
    <div className="page-stack">
      <section className="panel">
        <div className="section-heading section-heading--filters">
          <div>
            <h2>Log Explorer</h2>
            <p>当前查询自动应用顶部时间窗口</p>
          </div>
          <button className="secondary-button" type="button" onClick={() => setFilters({ limit: 100 })}>
            清空筛选
          </button>
        </div>
        <div className="filter-grid">
          <Select label="Service" value={filters.service ?? ""} options={facets.data?.services ?? []} onChange={(value) => update("service", value)} />
          <Input label="Node" value={filters.node ?? ""} onChange={(value) => update("node", value)} />
          <Select label="Level" value={filters.level ?? ""} options={facets.data?.levels ?? []} onChange={(value) => update("level", value)} />
          <Select label="Event" value={filters.event ?? ""} options={facets.data?.events ?? []} onChange={(value) => update("event", value)} />
          <Select label="Error" value={filters.error_type ?? ""} options={facets.data?.error_types ?? []} onChange={(value) => update("error_type", value)} />
          <Input label="Trace ID" value={filters.trace_id ?? ""} onChange={(value) => update("trace_id", value)} />
          <Input label="URL Hash" value={filters.url_hash ?? ""} onChange={(value) => update("url_hash", value)} />
          <Input label="URL" value={filters.normalized_url ?? ""} onChange={(value) => update("normalized_url", value)} />
          <Input label="Domain" value={filters.domain ?? ""} onChange={(value) => update("domain", value)} />
          <Input label="Message" value={filters.message ?? ""} onChange={(value) => update("message", value)} />
        </div>
      </section>

      <section className="panel panel--flush">
        {logs.isError ? <div className="panel panel--error">Logs 加载失败：{logs.error.message}</div> : null}
        <LogTable
          rows={logs.data?.items ?? []}
          onTraceClick={onTraceOpen}
          onUrlClick={(urlHash) => update("url_hash", urlHash)}
          onNormalizedUrlClick={(normalizedUrl) => update("normalized_url", normalizedUrl)}
          onDomainClick={(domain) => update("domain", domain)}
        />
        <div className="pagination">
          <span>Offset {logs.data?.offset ?? 0} · 每页 {logs.data?.limit ?? filters.limit}</span>
          <div>
            <button
              className="secondary-button"
              type="button"
              disabled={!hasPrevious}
              onClick={() => setFilters((current) => ({ ...current, offset: Math.max((current.offset ?? 0) - (current.limit ?? 100), 0) }))}
            >
              上一页
            </button>
            <button
              className="secondary-button"
              type="button"
              disabled={!hasNext}
              onClick={() => setFilters((current) => ({ ...current, offset: logs.data?.next_offset ?? 0 }))}
            >
              下一页
            </button>
          </div>
        </div>
      </section>
    </div>
  );
}

function Select({
  label,
  value,
  options,
  onChange
}: {
  label: string;
  value: string;
  options: string[];
  onChange: (value: string) => void;
}) {
  return (
    <label className="field">
      <span>{label}</span>
      <select value={value} onChange={(event) => onChange(event.target.value)}>
        <option value="">全部</option>
        {options.map((option) => (
          <option key={option} value={option}>
            {option}
          </option>
        ))}
      </select>
    </label>
  );
}

function Input({
  label,
  value,
  onChange
}: {
  label: string;
  value: string;
  onChange: (value: string) => void;
}) {
  return (
    <label className="field">
      <span>{label}</span>
      <input value={value} onChange={(event) => onChange(event.target.value)} />
    </label>
  );
}
