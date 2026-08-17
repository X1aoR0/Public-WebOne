FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    WEBONE_ENV=local \
    WEBONE_KAFKA_BOOTSTRAP=redpanda:9092 \
    WEBONE_CRAWL_RESULTS_TOPIC=crawl_results \
    WEBONE_CLEANER_SERVICE_GROUP_ID=webone-cleaner-service \
    WEBONE_OBJECT_ENDPOINT=minio:9000 \
    WEBONE_OBJECT_BUCKET=webone \
    WEBONE_OBJECT_SECURE=false \
    WEBONE_CLEANER_SERVICE_LOG_PATH=/var/log/webone/cleaner-service.jsonl

WORKDIR /app

COPY cleaner-service/pyproject.toml ./cleaner-service/
COPY cleaner-service/src ./cleaner-service/src
RUN pip install ./cleaner-service

RUN mkdir -p /var/log/webone

ENTRYPOINT ["webone-cleaner-service"]
CMD ["worker-loop"]
