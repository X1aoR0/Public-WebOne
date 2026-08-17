import { Fragment, useMemo, useState } from "react";
import {
  flexRender,
  getCoreRowModel,
  useReactTable,
  type ColumnDef
} from "@tanstack/react-table";
import type { LogRow } from "../api/types";
import { formatShanghaiDateTime } from "../utils/time";
import { LevelBadge } from "./LevelBadge";

interface LogTableProps {
  rows: LogRow[];
  onTraceClick?: (traceId: string) => void;
  onUrlClick?: (urlHash: string) => void;
  onNormalizedUrlClick?: (normalizedUrl: string) => void;
  onDomainClick?: (domain: string) => void;
}

export function LogTable({ rows, onTraceClick, onUrlClick, onNormalizedUrlClick, onDomainClick }: LogTableProps) {
  const [expandedRows, setExpandedRows] = useState<Set<string>>(new Set());
  const columns: ColumnDef<LogRow>[] = useMemo(() => [
    {
      id: "expand",
      header: "",
      cell: (ctx) => (
        <button
          className="expand-button"
          type="button"
          aria-label="展开日志详情"
          onClick={() => toggleRow(ctx.row.id)}
        >
          {expandedRows.has(ctx.row.id) ? "−" : "+"}
        </button>
      )
    },
    { accessorKey: "ts", header: "Time", cell: (ctx) => <span className="mono">{formatShanghaiDateTime(ctx.getValue<string>())}</span> },
    { accessorKey: "service", header: "Service" },
    { accessorKey: "node", header: "Node" },
    { accessorKey: "level", header: "Level", cell: (ctx) => <LevelBadge level={ctx.getValue<string>()} /> },
    { accessorKey: "event", header: "Event" },
    {
      accessorKey: "trace_id",
      header: "Trace",
      cell: (ctx) => <LinkValue value={ctx.getValue<string>()} onClick={onTraceClick} />
    },
    {
      accessorKey: "url_hash",
      header: "URL Hash",
      cell: (ctx) => <LinkValue value={ctx.getValue<string>()} onClick={onUrlClick} />
    },
    {
      accessorKey: "normalized_url",
      header: "URL",
      cell: (ctx) => <LinkValue value={ctx.getValue<string>()} onClick={onNormalizedUrlClick} />
    },
    {
      accessorKey: "domain",
      header: "Domain",
      cell: (ctx) => <LinkValue value={ctx.getValue<string>()} onClick={onDomainClick} />
    },
    { accessorKey: "error_type", header: "Error" },
    { accessorKey: "message", header: "Message" }
  ], [expandedRows, onDomainClick, onNormalizedUrlClick, onTraceClick, onUrlClick]);

  const table = useReactTable({
    data: rows,
    columns,
    getCoreRowModel: getCoreRowModel()
  });

  return (
    <div className="table-wrap">
      <table className="log-table">
        <thead>
          {table.getHeaderGroups().map((group) => (
            <tr key={group.id}>
              {group.headers.map((header) => (
                <th key={header.id}>
                  {header.isPlaceholder ? null : flexRender(header.column.columnDef.header, header.getContext())}
                </th>
              ))}
            </tr>
          ))}
        </thead>
        <tbody>
          {table.getRowModel().rows.map((row) => (
            <Fragment key={row.id}>
              <tr className={expandedRows.has(row.id) ? "is-expanded" : ""}>
                {row.getVisibleCells().map((cell) => (
                  <td key={cell.id}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</td>
                ))}
              </tr>
              {expandedRows.has(row.id) ? (
                <tr className="log-detail-row">
                  <td colSpan={columns.length}>
                    <div className="log-detail">
                      <Detail label="Trace ID" value={row.original.trace_id} />
                      <Detail label="URL Hash" value={row.original.url_hash} />
                      <Detail label="Normalized URL" value={row.original.normalized_url} />
                      <Detail label="Domain" value={row.original.domain} />
                      <div className="log-detail__attrs">
                        <span>Attrs</span>
                        <pre>{formatAttrs(row.original.attrs)}</pre>
                      </div>
                    </div>
                  </td>
                </tr>
              ) : null}
            </Fragment>
          ))}
        </tbody>
      </table>
      {rows.length === 0 ? <div className="empty-state">暂无日志</div> : null}
    </div>
  );

  function toggleRow(rowId: string) {
    setExpandedRows((current) => {
      const next = new Set(current);
      if (next.has(rowId)) {
        next.delete(rowId);
      } else {
        next.add(rowId);
      }
      return next;
    });
  }
}

function LinkValue({ value, onClick }: { value: string; onClick?: (value: string) => void }) {
  if (!value) {
    return <span className="muted">-</span>;
  }
  if (!onClick) {
    return <span className="mono truncate">{value}</span>;
  }
  return (
    <button className="link-button mono truncate" type="button" onClick={() => onClick(value)}>
      {value}
    </button>
  );
}

function Detail({ label, value }: { label: string; value: string }) {
  return (
    <div>
      <span>{label}</span>
      <button className="copy-value mono" type="button" onClick={() => void navigator.clipboard.writeText(value || "")}>
        {value || "-"}
      </button>
    </div>
  );
}

function formatAttrs(attrs: string) {
  try {
    return JSON.stringify(JSON.parse(attrs || "{}"), null, 2);
  } catch {
    return attrs || "{}";
  }
}
