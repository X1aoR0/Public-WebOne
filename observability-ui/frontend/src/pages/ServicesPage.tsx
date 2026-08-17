import { useQuery } from "@tanstack/react-query";
import { getComponentHealth, getHostMetrics } from "../api/client";
import { StatusBadge } from "../components/StatusBadge";
import { formatShanghaiDateTime } from "../utils/time";

export function ServicesPage(_props: { windowMinutes: number; includeInfra: boolean }) {
  const components = useQuery({
    queryKey: ["component-health"],
    queryFn: getComponentHealth,
    refetchInterval: 10_000
  });
  const hosts = useQuery({
    queryKey: ["host-metrics"],
    queryFn: getHostMetrics,
    refetchInterval: 10_000
  });

  return (
    <div className="page-stack">
      <section className="panel panel--flush">
        <div className="section-heading">
          <div>
            <h2>ECS Resource Status</h2>
            <p>Vector host_metrics 实时采集；Prometheus / Grafana 留给历史趋势与告警阶段</p>
          </div>
          <span className="count-chip">{hosts.data?.items.filter((host) => host.status === "healthy").length ?? 0} healthy hosts</span>
        </div>
        {hosts.isError ? <div className="host-metrics-error">ECS 状态加载失败：{hosts.error.message}</div> : null}
        <div className="host-grid">
          {(hosts.data?.items ?? []).map((host) => (
            <article className={`host-card host-card--${host.status}`} key={host.name}>
              <div className="host-card__head">
                <div>
                  <span className="eyebrow">{host.location}</span>
                  <h2>{host.name}</h2>
                </div>
                <StatusBadge status={host.status} />
              </div>
              <p>{host.detail}</p>
              <div className="host-resource-list">
                <ResourceMeter
                  label={`CPU · ${host.cpu_cores || "-"} Cores`}
                  percent={host.cpu_usage_percent}
                  value={host.cpu_usage_percent === null ? "Sampling..." : `${host.cpu_usage_percent.toFixed(1)}%`}
                />
                <ResourceMeter
                  label="Memory"
                  percent={host.memory_used_percent}
                  value={`${formatBytes(host.memory_used_bytes)} / ${formatBytes(host.memory_total_bytes)}`}
                />
                {host.disks.map((disk, index) => (
                  <ResourceMeter
                    key={`${disk.role}-${disk.device || index}`}
                    label={`${disk.role === "root" ? "Root Disk" : "Data Disk"}${disk.device ? ` · ${disk.device}` : ""}`}
                    percent={disk.mounted ? disk.used_percent : null}
                    value={
                      disk.mounted
                        ? `${formatBytes(disk.used_bytes)} / ${formatBytes(disk.total_bytes)}`
                        : `${formatBytes(disk.total_bytes)} · Unmounted`
                    }
                    state={disk.status}
                  />
                ))}
              </div>
              <dl className="host-card__facts">
                <div><dt>Load</dt><dd>{host.load_1.toFixed(2)} / {host.load_5.toFixed(2)} / {host.load_15.toFixed(2)}</dd></div>
                <div><dt>Uptime</dt><dd>{formatDuration(host.uptime_seconds)}</dd></div>
                <div><dt>Latency</dt><dd>{host.latency_ms} ms</dd></div>
                <div><dt>Checked</dt><dd>{formatShanghaiDateTime(host.checked_at)}</dd></div>
              </dl>
            </article>
          ))}
        </div>
      </section>

      {components.isError ? <div className="panel panel--error">组件健康加载失败：{components.error.message}</div> : null}
      <section className="component-grid">
        {(components.data?.items ?? []).map((component) => (
          <article className={`component-card component-card--${component.status}`} key={component.name}>
            <div className="component-card__head">
              <div>
                <span className="eyebrow">{component.location}</span>
                <h2>{component.name}</h2>
              </div>
              <StatusBadge status={component.status} />
            </div>
            <p>{component.detail || "-"}</p>
            <dl>
              <div><dt>Type</dt><dd>{component.kind}</dd></div>
              <div><dt>Target</dt><dd className="mono">{component.target || "-"}</dd></div>
              <div><dt>Latency</dt><dd>{component.latency_ms} ms</dd></div>
              <div><dt>Checked</dt><dd className="mono">{formatShanghaiDateTime(component.checked_at)}</dd></div>
            </dl>
          </article>
        ))}
      </section>

    </div>
  );
}

function ResourceMeter({
  label,
  percent,
  value,
  state
}: {
  label: string;
  percent: number | null;
  value: string;
  state?: string;
}) {
  const safePercent = percent === null ? 0 : Math.max(0, Math.min(100, percent));
  const tone =
    state === "unmounted"
      ? "unmounted"
      : safePercent >= 95
        ? "critical"
        : safePercent >= 85
          ? "warning"
          : "healthy";
  return (
    <div className={`resource-meter resource-meter--${tone}`}>
      <div>
        <span>{label}</span>
        <strong>{value}</strong>
      </div>
      <div className="resource-meter__track">
        <span className={`resource-meter__fill resource-meter__fill--${tone}`} style={{ width: `${safePercent}%` }} />
      </div>
    </div>
  );
}

function formatBytes(value: number) {
  if (!Number.isFinite(value) || value <= 0) {
    return "-";
  }
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let current = value;
  let index = 0;
  while (current >= 1024 && index < units.length - 1) {
    current /= 1024;
    index += 1;
  }
  return `${current.toFixed(index >= 3 ? 1 : 0)} ${units[index]}`;
}

function formatDuration(seconds: number) {
  if (!Number.isFinite(seconds) || seconds <= 0) {
    return "-";
  }
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  return days > 0 ? `${days}d ${hours}h` : `${hours}h`;
}
