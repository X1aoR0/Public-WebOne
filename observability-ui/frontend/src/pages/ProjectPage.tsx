export function ProjectPage() {
  return (
    <div className="project-page">
      <section className="project-hero">
        <div>
          <span className="project-kicker">面向预训练数据的分布式调度、采集、清洗系统</span>
          <h2>WebOne</h2>
          <p>
            围绕全网 URL 发现与调度、复杂站点稳定采集和语料质量治理，
            构建从种子发现到训练数据交付的工程闭环。
          </p>
          <a
            className="project-github-link"
            href="https://github.com/X1aoR0/WebOne-"
            rel="noreferrer"
            target="_blank"
          >
            <span>GitHub</span>
            github.com/X1aoR0/WebOne-
            <b aria-hidden="true">↗</b>
          </a>
        </div>
      </section>

      <section className="architecture-section" aria-label="WebOne 系统架构">
        <figure className="architecture-map">
          <img
            src="/webone-architecture.svg"
            alt="WebOne 系统架构：策略与 Frontier 调度 Fetcher，采集结果进入 MinIO、Flink、Cleaner 和 Spark，质量信号反馈 Policy，所有服务通过 Vector 和 ClickHouse 进入 Dashboard。"
          />
        </figure>
      </section>
    </div>
  );
}
