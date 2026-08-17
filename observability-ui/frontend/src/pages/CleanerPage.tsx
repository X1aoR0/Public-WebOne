import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { getCleanerLlmReview } from "../api/client";
import type { CleanerLlmReviewDocument } from "../api/types";
import { formatShanghaiDateTime, formatShanghaiHour } from "../utils/time";

export function CleanerPage() {
  const [selectedReviewHour, setSelectedReviewHour] = useState("");
  const [expandedReviewKey, setExpandedReviewKey] = useState<string | null>(null);
  const reviewQuery = useQuery({
    queryKey: ["cleaner-llm-review", selectedReviewHour],
    queryFn: () => getCleanerLlmReview(selectedReviewHour || undefined, 10),
    refetchInterval: 30_000
  });

  useEffect(() => {
    if (!selectedReviewHour && reviewQuery.data?.hour) {
      setSelectedReviewHour(reviewQuery.data.hour);
    }
  }, [reviewQuery.data?.hour, selectedReviewHour]);

  if (reviewQuery.isError) {
    return <div className="panel panel--error">Cleaner 数据加载失败：{reviewQuery.error.message}</div>;
  }

  const review = reviewQuery.data;
  const summary = review?.summary;
  return (
    <div className="page-stack cleaner-page">
      <section className="cleaner-hero">
        <div>
          <span className="eyebrow">Cleaner Service</span>
          <h2>预训练数据清洗</h2>
        </div>
        <label className="field cleaner-hour-select">
          <span>Review 小时</span>
          <select
            value={selectedReviewHour || review?.hour || ""}
            onChange={(event) => {
              setSelectedReviewHour(event.target.value);
              setExpandedReviewKey(null);
            }}
          >
            {(review?.hours ?? []).map((hour) => (
              <option key={hour} value={hour}>{formatShanghaiHour(hour)}</option>
            ))}
          </select>
        </label>
      </section>

      <section className="cleaner-stats">
        <CleanerStat label="Review 记录（抽样 10%）" value={String(summary?.total_reviews ?? 0)} />
        <CleanerStat label="Accept" value={String(summary?.accepted ?? 0)} suffix={` / ${percent(summary?.accept_rate ?? 0)}`} />
        <CleanerStat label="Reject" value={String(summary?.rejected ?? 0)} />
        <CleanerStat label="平均分" value={(summary?.average_score ?? 0).toFixed(1)} />
        <CleanerStat label="训练文本字符" value={formatCompact(summary?.training_text_chars ?? 0)} />
      </section>

      <section className="cleaner-review-grid">
        <div className="panel cleaner-breakdown">
          <div className="panel-title-row">
            <div>
              <h3>Page Type</h3>
              <p>抽样记录的页面类型分布。</p>
            </div>
          </div>
          <CountList items={summary?.page_types ?? []} total={summary?.total_reviews ?? 0} />
        </div>
        <div className="panel cleaner-breakdown">
          <div className="panel-title-row">
            <div>
              <h3>Domains</h3>
              <p>当前小时已写 review 的 domain 分布。</p>
            </div>
          </div>
          <CountList items={summary?.top_domains ?? []} total={summary?.total_reviews ?? 0} />
        </div>
      </section>

      <section className="cleaner-section-heading">
        <div>
          <span className="eyebrow">Training Text Top 10</span>
          <h3>可进入训练集的高分文本</h3>
        </div>
        <span>{formatShanghaiDateTime(review?.updated_at)}</span>
      </section>

      <section className="cleaner-list">
        {(review?.top_accepted ?? []).map((item) => {
          const key = `${item.url_hash}-${item.rank}`;
          const expanded = expandedReviewKey === key;
          return (
            <ReviewCard
              expanded={expanded}
              item={item}
              key={key}
              onToggle={() => setExpandedReviewKey(expanded ? null : key)}
            />
          );
        })}
        {!reviewQuery.isLoading && (review?.top_accepted ?? []).length === 0 ? (
          <div className="panel empty-state">当前小时暂无可展示的清洗结果。</div>
        ) : null}
        {reviewQuery.isLoading ? <div className="panel empty-state">正在读取清洗结果...</div> : null}
      </section>

      <section className="cleaner-section-heading cleaner-section-heading--samples">
        <div>
          <span className="eyebrow">Rejected Page Samples</span>
          <h3>低质量页面样本</h3>
        </div>
        <span>junk_page / sso_or_login · 最多 3 条</span>
      </section>

      <section className="cleaner-reject-samples">
        {(review?.reject_samples ?? []).map((item) => (
          <article className="cleaner-reject-sample" key={`${item.url_hash}-${item.rank}`}>
            <div className="cleaner-reject-sample__meta">
              <span className={`cleaner-page-type cleaner-page-type--${item.page_type}`}>{item.page_type}</span>
              <span>{item.domain || "-"}</span>
              <span>score {item.score}</span>
            </div>
            <h4>{item.title_hint || item.url || item.url_hash}</h4>
            <p>{item.reason || "模型未返回具体拒绝原因。"}</p>
            {item.url ? <a href={item.url} target="_blank" rel="noreferrer">查看原页面 ↗</a> : null}
          </article>
        ))}
        {!reviewQuery.isLoading && (review?.reject_samples ?? []).length === 0 ? (
          <div className="panel empty-state">当前小时没有 junk_page 或 sso_or_login 样本。</div>
        ) : null}
      </section>
    </div>
  );
}

function CleanerStat({
  label,
  value,
  suffix,
  compact = false
}: {
  label: string;
  value: string;
  suffix?: string;
  compact?: boolean;
}) {
  return (
    <div className={`cleaner-stat ${compact ? "cleaner-stat--compact" : ""}`}>
      <span>{label}</span>
      <strong>{value}<small>{suffix}</small></strong>
    </div>
  );
}

function ReviewCard({
  item,
  expanded,
  onToggle
}: {
  item: CleanerLlmReviewDocument;
  expanded: boolean;
  onToggle: () => void;
}) {
  return (
    <article className={`cleaner-card cleaner-card--rank-${Math.min(item.rank, 4)}`}>
      <div className="cleaner-rank">
        <span>#{item.rank}</span>
        <small>{item.score}</small>
      </div>
      <div className="cleaner-card__body">
        <div className="cleaner-card__heading">
          <div>
            <div className="cleaner-card__meta">
              <span>{item.page_type || "unknown"}</span>
              <span>{item.domain || "-"}</span>
              <span>{item.training_text_length.toLocaleString()} 字符</span>
            </div>
            <h3>{item.title_hint || item.url || item.url_hash}</h3>
            <p className="cleaner-source-title">{item.reason || "无评审原因"}</p>
          </div>
          {item.url ? <a href={item.url} target="_blank" rel="noreferrer">查看原文 ↗</a> : null}
        </div>
        <p className={`cleaner-preview ${expanded ? "cleaner-preview--expanded" : ""}`}>
          {item.training_text || "该记录没有返回训练文本。"}
        </p>
        <div className="cleaner-card__footer">
          <div className="reason-list">
            <span>confidence {item.confidence.toFixed(2)}</span>
            <span>prepared {item.prepared_text_length.toLocaleString()}</span>
          </div>
          <button type="button" onClick={onToggle}>
            {expanded ? "收起正文" : "展开正文"}
          </button>
        </div>
      </div>
    </article>
  );
}

function CountList({ items, total }: { items: Array<{ name: string; count: number }>; total: number }) {
  if (items.length === 0) {
    return <div className="empty-state cleaner-breakdown__empty">暂无数据</div>;
  }
  return (
    <div className="cleaner-count-list">
      {items.map((item) => {
        const ratio = total > 0 ? item.count / total : 0;
        return (
          <div className="cleaner-count-row" key={item.name}>
            <div>
              <strong>{item.name}</strong>
              <span>{item.count}</span>
            </div>
            <div className="cleaner-count-bar">
              <span style={{ width: `${Math.max(4, ratio * 100)}%` }} />
            </div>
          </div>
        );
      })}
    </div>
  );
}

function formatCompact(value: number) {
  return new Intl.NumberFormat("zh-CN", { notation: "compact", maximumFractionDigits: 1 }).format(value);
}

function percent(value: number) {
  return `${(value * 100).toFixed(1)}%`;
}
