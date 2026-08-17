# syntax=docker/dockerfile:1

# ---- 构建阶段: 用 maven 打出 shaded fat jar ----
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build

# 先只拷 pom,利用 layer 缓存预热依赖(源码变动时不必重新下载全部依赖)。
COPY stream/pom.xml ./pom.xml
RUN mvn -q -e -B dependency:go-offline || true

COPY stream/src ./src
# 打包但跳过测试:镜像构建只负责产物,测试在 CI/本地 mvn test 阶段跑。
RUN mvn -q -B -DskipTests package

# ---- 运行阶段: 仅 JRE,不带 maven,镜像更小 ----
FROM eclipse-temurin:17-jre
WORKDIR /app

# 容器默认连接 Compose 网络里的 Kafka；部署时由 compose/env 覆盖。
# 参数优先级: 命令行 --arg > 环境变量 WEBONE_* > jar 内默认值。
ENV WEBONE_ENV=local \
    WEBONE_KAFKA_BOOTSTRAP=redpanda:9092 \
    WEBONE_CRAWL_RESULTS_TOPIC=crawl_results \
    WEBONE_DOMAIN_FEEDBACK_TOPIC=domain_feedback \
    WEBONE_STREAM_GROUP_ID=webone-stream \
    WEBONE_STREAM_SINK=kafka \
    WEBONE_STREAM_WINDOW_SECONDS=300 \
    WEBONE_STREAM_WATERMARK_OUT_OF_ORDERNESS_SECONDS=60 \
    WEBONE_STREAM_PARALLELISM=1 \
    WEBONE_STREAM_HEALTH_PORT=18081

COPY --from=build /build/target/webone-stream-*.jar /app/webone-stream.jar

EXPOSE 18081
HEALTHCHECK --interval=15s --timeout=3s --retries=5 \
  CMD ["java", "-cp", "/app/webone-stream.jar", "webone.stream.ContainerHealthCheck"]

# CrawlQualityJob 无命令行参数时自动读 WEBONE_* 环境变量。
ENTRYPOINT ["java", "-jar", "/app/webone-stream.jar"]
