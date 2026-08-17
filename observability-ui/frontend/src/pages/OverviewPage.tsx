import { useQuery } from "@tanstack/react-query";
import { getDomainErrors, getOverview } from "../api/client";
import { BarChart, TrendChart } from "../components/Chart";
import { StatCard } from "../components/StatCard";
import { formatShanghaiDateTime } from "../utils/time";

interface OverviewPageProps {
  windowMinutes: number;
  includeInfra: boolean;
}

export function OverviewPage({ windowMinutes, includeInfra }: OverviewPageProps) {
  const overview = useQuery({
    queryKey: ["overview", windowMinutes, includeInfra],
    queryFn: () => getOverview(windowMinutes, includeInfra),
    refetchInterval: 10_000
  });
  const domainErrors = useQuery({
    queryKey: ["domain-errors", windowMinutes, includeInfra],
    queryFn: () => getDomainErrors(windowMinutes, includeInfra),
    refetchInterval: 10_000
  });
  if (overview.isLoading) {
    return <div className="panel">加载中...</div>;
  }
  if (overview.isError) {
    return <div className="panel panel--error">Overview 加载失败：{overview.error.message}</div>;
  }
  if (!overview.data) {
    return <div className="panel">暂无 Overview 数据</div>;
  }

  const data = overview.data;
  const domainErrorPoints =
    domainErrors.data?.items.map((item) => ({
      name: item.domain || "-",
      count: item.error_count
    })) ?? [];

  return (
    <div className="page-stack">
      <div className="stat-grid">
        <StatCard label="累计已爬 URL" value={data.total_crawled_urls.toLocaleString()} />
        <StatCard label={`${data.window_minutes} 分钟日志数`} value={data.total_logs} />
        <StatCard label="WARN" value={data.warn_count} tone="warn" />
        <StatCard label="ERROR/FATAL" value={data.error_count} tone="error" />
        <StatCard label="活跃服务" value={data.active_services} />
        <StatCard label="活跃 Domain" value={data.active_domains} />
        <StatCard label="最近错误" value={formatShanghaiDateTime(data.last_error_at)} />
      </div>

      <div className="chart-grid">
        <TrendChart title="日志趋势" data={data.log_trend} />
        <BarChart title="Level 分布" data={data.level_counts} />
        <BarChart title="Top Error Type" data={data.top_error_types} />
        <BarChart title="Top Domain Errors" data={domainErrorPoints} />
      </div>
    </div>
  );
}
