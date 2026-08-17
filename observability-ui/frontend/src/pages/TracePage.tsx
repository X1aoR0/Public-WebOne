import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { getTrace } from "../api/client";
import { TraceTimeline } from "../components/TraceTimeline";

interface TracePageProps {
  traceId: string;
  onTraceChange: (traceId: string) => void;
}

export function TracePage({ traceId, onTraceChange }: TracePageProps) {
  const [draft, setDraft] = useState(traceId);
  useEffect(() => setDraft(traceId), [traceId]);
  const query = useQuery({
    queryKey: ["trace", traceId],
    queryFn: () => getTrace(traceId),
    enabled: traceId.length > 0
  });

  return (
    <div className="page-stack">
      <section className="panel trace-search">
        <label className="field field--wide">
          <span>Trace ID</span>
          <input value={draft} onChange={(event) => setDraft(event.target.value)} />
        </label>
        <button className="primary-button" disabled={!draft.trim()} type="button" onClick={() => onTraceChange(draft.trim())}>
          查询
        </button>
      </section>

      <section className="panel">
        {!traceId ? <div className="empty-state">输入 trace_id 后查看链路</div> : null}
        {query.isError ? <div className="panel panel--error">Trace 加载失败：{query.error.message}</div> : null}
        {traceId && query.isLoading ? <div className="empty-state">加载中...</div> : null}
        {query.data ? <TraceTimeline rows={query.data.items} /> : null}
      </section>
    </div>
  );
}
