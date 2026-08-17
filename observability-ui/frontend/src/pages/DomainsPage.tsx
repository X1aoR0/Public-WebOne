import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { getDomainQuality } from "../api/client";
import { StatusBadge } from "../components/StatusBadge";
import { formatShanghaiDateTime } from "../utils/time";

export function DomainsPage({ windowMinutes }: { windowMinutes: number }) {
  const [search, setSearch] = useState("");
  const query = useQuery({
    queryKey: ["domain-quality", windowMinutes],
    queryFn: () => getDomainQuality(Math.max(windowMinutes, 24 * 60), 200),
    refetchInterval: 15_000
  });
  const rows = useMemo(() => {
    const keyword = search.trim().toLowerCase();
    if (!keyword) {
      return query.data?.items ?? [];
    }
    return (query.data?.items ?? []).filter((item) =>
      `${item.domain} ${item.reason} ${item.health_state}`.toLowerCase().includes(keyword)
    );
  }, [query.data?.items, search]);

  if (query.isError) {
    return <div className="panel panel--error">Domain 质量加载失败：{query.error.message}</div>;
  }

  return (
    <div className="page-stack">
      <section className="panel domain-toolbar">
        <div>
          <h2>Domain Quality & QPS Policy</h2>
          <p>Flink 展示实时访问健康，Spark 调整长期 Base QPS，Effective QPS 为 Frontier 当前执行值。</p>
        </div>
        <label className="search-field">
          <span>搜索 Domain</span>
          <input placeholder="example.com / high_429_rate" value={search} onChange={(event) => setSearch(event.target.value)} />
        </label>
      </section>
      <section className="panel panel--flush">
        <div className="table-wrap">
          <table className="data-table domain-table">
            <thead>
              <tr>
                <th>Domain</th>
                <th>Health</th>
                <th>Reason</th>
                <th>Samples</th>
                <th>Success</th>
                <th>Timeout</th>
                <th>4xx / 5xx</th>
                <th>Avg Latency</th>
                <th>Configured</th>
                <th>Quality ×</th>
                <th>Base QPS</th>
                <th>Transport ×</th>
                <th>Effective</th>
                <th>Window End</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((item) => (
                <tr key={`${item.domain}-${item.window_end}`}>
                  <td><strong>{item.domain || "-"}</strong></td>
                  <td><StatusBadge status={item.health_state} /></td>
                  <td className="mono">{item.reason}</td>
                  <td>{item.total_count.toLocaleString()}</td>
                  <td><Rate value={item.success_rate} good /></td>
                  <td><Rate value={item.timeout_rate} /></td>
                  <td>{item.http_4xx_count} / {item.http_5xx_count}</td>
                  <td>{Math.round(item.avg_latency_ms).toLocaleString()} ms</td>
                  <td><QPS value={item.configured_qps} /></td>
                  <td><Factor value={item.quality_factor} /></td>
                  <td><QPS value={item.base_qps} /></td>
                  <td><Factor value={item.transport_multiplier || item.quota_multiplier} /></td>
                  <td><strong><QPS value={item.effective_qps} /></strong></td>
                  <td className="mono">{formatShanghaiDateTime(item.window_end)}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {!query.isLoading && rows.length === 0 ? <div className="empty-state">暂无 Domain 质量窗口，确认 stream 和 Vector 正在运行</div> : null}
        </div>
      </section>
    </div>
  );
}

function QPS({ value }: { value: number }) {
  return <span className="mono">{value > 0 ? value.toFixed(value < 1 ? 3 : 2) : "-"}</span>;
}

function Factor({ value }: { value: number }) {
  return <span className="mono">×{(value || 1).toFixed(2)}</span>;
}

function Rate({ value, good = false }: { value: number; good?: boolean }) {
  const percentage = Math.max(0, Math.min(value * 100, 100));
  return (
    <div className="rate-cell">
      <span>{percentage.toFixed(1)}%</span>
      <span className="rate-track">
        <span className={good ? "rate-fill rate-fill--good" : "rate-fill"} style={{ width: `${percentage}%` }} />
      </span>
    </div>
  );
}
