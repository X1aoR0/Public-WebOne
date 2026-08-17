# syntax=docker/dockerfile:1

# ---- 构建阶段: 用 maven 打出 shaded fat jar(不含 Spark,provided scope) ----
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build

# 先只拷 pom,利用 layer 缓存预热依赖(源码变动时不必重新下载全部依赖)。
COPY spark-tasks/pom.xml ./pom.xml
RUN mvn -q -e -B dependency:go-offline || true

COPY spark-tasks/src ./src
# 打包但跳过测试:镜像构建只负责产物,测试在 CI/本地 mvn test 阶段跑。
RUN mvn -q -B -DskipTests package

# ---- 运行阶段: 官方 Spark 运行时 + s3a 依赖 ----
# spark-sql 在 pom 里是 provided,fat jar 不含 Spark,必须在带 Spark 的镜像里 spark-submit。
# Spark 3.5.x 基于 Hadoop 3.3.4,配套 hadoop-aws:3.3.4 + aws-java-sdk-bundle:1.12.262 读 s3a。
FROM spark:3.5.8-scala2.12-java17-ubuntu
USER root

ENV SPARK_HOME=/opt/spark
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
ARG MAVEN_REPO=https://repo1.maven.org/maven2

# 下载 s3a 运行所需的两个 jar 到 Spark 默认 classpath。
RUN set -ex; \
    curl -fsSL -o "${SPARK_HOME}/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      "${MAVEN_REPO}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fsSL -o "${SPARK_HOME}/jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
      "${MAVEN_REPO}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"

COPY --from=build /build/target/webone-cleaner-*.jar /app/webone-cleaner.jar
COPY spark-tasks/docker-entrypoint.sh /app/docker-entrypoint.sh
RUN chmod +x /app/docker-entrypoint.sh

# MinIO / 分区 / 反馈参数默认走环境变量;运行时由 compose、.env 或命令行覆盖。
# 参数优先级: spark-submit 传入的 --arg > 环境变量 WEBONE_CLEANER_* > jar 内默认值。
ENV WEBONE_MINIO_ENDPOINT=http://minio:9000 \
    WEBONE_CLEANER_MASTER=local[*]

WORKDIR /app
ENTRYPOINT ["/app/docker-entrypoint.sh"]
