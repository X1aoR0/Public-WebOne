#!/usr/bin/env bash
# Cleaner 一次性作业入口:用 spark-submit 跑 fat jar,并把 MinIO s3a 配置注入 Hadoop。
#
# 分区和反馈参数走两条路,任选其一(可混用):
#   1. 环境变量 WEBONE_CLEANER_*(compose environment / .env),CleanerConfig 自动读取。
#   2. 直接在 docker compose run 后面追加 --metadata-input ... 等参数,原样透传给 CleanerJob。
#
# s3a 凭证固定从 WEBONE_MINIO_* 注入,不写进 jar,也不需要改 Java 代码。
set -euo pipefail

: "${WEBONE_MINIO_ENDPOINT:?set WEBONE_MINIO_ENDPOINT}"
: "${WEBONE_MINIO_ACCESS_KEY:?set WEBONE_MINIO_ACCESS_KEY}"
: "${WEBONE_MINIO_SECRET_KEY:?set WEBONE_MINIO_SECRET_KEY}"

exec "${SPARK_HOME}/bin/spark-submit" \
  --class "${WEBONE_CLEANER_MAIN_CLASS:-webone.cleaner.CleanerJob}" \
  --master "${WEBONE_CLEANER_MASTER:-local[*]}" \
  --conf "spark.hadoop.fs.s3a.endpoint=${WEBONE_MINIO_ENDPOINT}" \
  --conf "spark.hadoop.fs.s3a.access.key=${WEBONE_MINIO_ACCESS_KEY}" \
  --conf "spark.hadoop.fs.s3a.secret.key=${WEBONE_MINIO_SECRET_KEY}" \
  --conf "spark.hadoop.fs.s3a.path.style.access=true" \
  --conf "spark.hadoop.fs.s3a.connection.ssl.enabled=false" \
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider" \
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
  /app/webone-cleaner.jar "$@"
