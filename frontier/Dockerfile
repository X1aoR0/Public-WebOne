FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    WEBONE_ENV=local \
    WEBONE_REDIS_URL=redis://redis:6379/0 \
    WEBONE_REDIS_NAMESPACE=webone:frontier \
    WEBONE_KAFKA_BOOTSTRAP=redpanda:9092 \
    WEBONE_FETCH_TASKS_TOPIC=fetch_tasks \
    WEBONE_CRAWL_RESULTS_TOPIC=crawl_results \
    WEBONE_FRONTIER_LOG_PATH=/var/log/webone/frontier.jsonl

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml ./
COPY src ./src

RUN pip install .

RUN mkdir -p /var/log/webone

ENTRYPOINT ["webone-frontier"]
CMD ["worker"]
