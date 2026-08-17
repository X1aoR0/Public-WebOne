import { useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { getAuthSession, getHealth, logout } from "./api/client";
import { OverviewPage } from "./pages/OverviewPage";
import { LogsPage } from "./pages/LogsPage";
import { TracePage } from "./pages/TracePage";
import { DomainsPage } from "./pages/DomainsPage";
import { ServicesPage } from "./pages/ServicesPage";
import { LoginPage } from "./pages/LoginPage";
import { ProjectPage } from "./pages/ProjectPage";
import { CleanerPage } from "./pages/CleanerPage";

type Page = "project" | "overview" | "cleaner" | "logs" | "trace" | "domains" | "services";

const navigation: Array<{ id: Page; label: string; hint: string }> = [
  { id: "project", label: "Project", hint: "项目介绍" },
  { id: "overview", label: "Overview", hint: "全局态势" },
  { id: "cleaner", label: "Cleaner", hint: "优质文本" },
  { id: "services", label: "Services", hint: "服务健康" },
  { id: "domains", label: "Domains", hint: "抓取质量" },
  { id: "logs", label: "Logs", hint: "日志检索" },
  { id: "trace", label: "Trace", hint: "链路排障" }
];

export function App() {
  const queryClient = useQueryClient();
  const [page, setPage] = useState<Page>("project");
  const [windowMinutes, setWindowMinutes] = useState(30);
  const [includeInfra, setIncludeInfra] = useState(false);
  const [traceId, setTraceId] = useState("");
  const session = useQuery({
    queryKey: ["auth-session"],
    queryFn: getAuthSession,
    retry: false
  });
  const health = useQuery({
    queryKey: ["health"],
    queryFn: getHealth,
    enabled: session.data?.authenticated === true,
    refetchInterval: 15_000,
    retry: 1
  });

  if (session.isLoading) {
    return (
      <main className="login-page">
        <div className="auth-loading">正在确认登录状态...</div>
      </main>
    );
  }

  if (!session.data?.authenticated) {
    return (
      <LoginPage
        onAuthenticated={(authenticatedSession) => {
          queryClient.setQueryData(["auth-session"], authenticatedSession);
        }}
      />
    );
  }

  const signOut = async () => {
    await logout();
    queryClient.clear();
    window.location.reload();
  };

  const openTrace = (nextTraceId: string) => {
    setTraceId(nextTraceId);
    setPage("trace");
  };

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand__mark">W</div>
          <div>
            <strong>WebOne</strong>
            <span>Control Plane</span>
          </div>
        </div>
        <nav>
          {navigation.map((item) => (
            <button
              className={page === item.id ? "active" : ""}
              key={item.id}
              type="button"
              onClick={() => setPage(item.id)}
            >
              <span>{item.label}</span>
              <small>{item.hint}</small>
            </button>
          ))}
        </nav>
        <div className="sidebar__footer">
          <span className={`status-dot status-dot--${health.data?.status === "ok" ? "healthy" : "error"}`} />
          <div>
            <strong>{health.data?.environment || "connecting"}</strong>
            <small>{health.data?.version || "dashboard API"}</small>
          </div>
        </div>
      </aside>

      <main className="main">
        <header className="topbar">
          <div>
            <h1>{pageTitle(page)}</h1>
            <p>{pageSubtitle(page)}</p>
          </div>
          <div className="topbar__actions">
            <div className="user-pill">
              <span>{session.data.username}</span>
              <button type="button" onClick={() => void signOut()}>
                退出
              </button>
            </div>
            <div className={`health-pill health-pill--${health.data?.status === "ok" ? "healthy" : "error"}`}>
              <span className="status-dot" />
              ClickHouse {health.data?.clickhouse || "connecting"}
            </div>
            {page !== "project" && page !== "cleaner" ? (
              <>
                <label className="field field--compact">
                  <span>时间窗口</span>
                  <select value={windowMinutes} onChange={(event) => setWindowMinutes(Number(event.target.value))}>
                    <option value={30}>最近 30 分钟</option>
                    <option value={120}>最近 2 小时</option>
                    <option value={600}>最近 10 小时</option>
                    <option value={1440}>最近 24 小时</option>
                  </select>
                </label>
                <label className="toggle-field" title="只影响 UI 查询；Docker 基础组件采集需单独启动 infra-logs profile">
                  <input
                    checked={includeInfra}
                    type="checkbox"
                    onChange={(event) => setIncludeInfra(event.target.checked)}
                  />
                  <span className="toggle-field__track" />
                  <span>基础组件日志</span>
                </label>
              </>
            ) : null}
          </div>
        </header>

        {page === "project" ? <ProjectPage /> : null}
        {page === "overview" ? <OverviewPage windowMinutes={windowMinutes} includeInfra={includeInfra} /> : null}
        {page === "cleaner" ? <CleanerPage /> : null}
        {page === "services" ? <ServicesPage windowMinutes={windowMinutes} includeInfra={includeInfra} /> : null}
        {page === "domains" ? <DomainsPage windowMinutes={windowMinutes} /> : null}
        {page === "logs" ? <LogsPage windowMinutes={windowMinutes} includeInfra={includeInfra} onTraceOpen={openTrace} /> : null}
        {page === "trace" ? <TracePage traceId={traceId} onTraceChange={setTraceId} /> : null}
      </main>
    </div>
  );
}

function pageTitle(page: Page) {
  if (page === "project") {
    return "Project";
  }
  if (page === "logs") {
    return "Logs";
  }
  if (page === "cleaner") {
    return "Cleaner Showcase";
  }
  if (page === "trace") {
    return "Trace Detail";
  }
  if (page === "domains") {
    return "Domain Quality";
  }
  if (page === "services") {
    return "Service Health";
  }
  return "Overview";
}

function pageSubtitle(page: Page) {
  const subtitles: Record<Page, string> = {
    project: "",
    overview: "核心运行指标与异常分布",
    cleaner: "每个小时分区清洗出的高质量文本 Top 10",
    services: "组件主动健康与业务事件活跃度",
    domains: "Flink 实时窗口产生的 Domain 质量反馈",
    logs: "按 URL、Trace、Domain 和事件检索结构化日志",
    trace: "还原一次任务跨服务流转的完整时间线"
  };
  return subtitles[page];
}
