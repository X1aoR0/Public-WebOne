import type { LogRow } from "../api/types";
import { formatShanghaiDateTime } from "../utils/time";
import { LevelBadge } from "./LevelBadge";

export function TraceTimeline({ rows }: { rows: LogRow[] }) {
  if (rows.length === 0) {
    return <div className="empty-state">暂无 Trace 事件</div>;
  }
  return (
    <div className="timeline">
      {rows.map((row, index) => (
        <article className="timeline-item" key={`${row.ts}-${row.event}-${index}`}>
          <div className="timeline-marker" />
          <div className="timeline-content">
            <div className="timeline-head">
              <span className="mono">{formatShanghaiDateTime(row.ts)}</span>
              <LevelBadge level={row.level} />
              <strong>{row.service}</strong>
              <span>{row.event}</span>
            </div>
            <p>{row.message || "-"}</p>
            <div className="timeline-meta">
              <span className="mono">url={row.normalized_url || row.url_hash || "-"}</span>
              <span>domain={row.domain || "-"}</span>
              <span>error={row.error_type || "-"}</span>
            </div>
            {row.attrs ? <pre>{formatAttrs(row.attrs)}</pre> : null}
          </div>
        </article>
      ))}
    </div>
  );
}

function formatAttrs(attrs: string) {
  try {
    return JSON.stringify(JSON.parse(attrs), null, 2);
  } catch {
    return attrs;
  }
}
