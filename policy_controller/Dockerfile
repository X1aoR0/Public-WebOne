FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

# policy_controller 的 redis_writer/cli 在导入期就依赖 frontier.models 和
# frontier.store.redis(复用 Frontier 的 Redis 调度状态模型),因此镜像必须同时安装
# frontier 包。构建上下文是仓库根,先装 frontier 再装 policy_controller。
COPY frontier/pyproject.toml /app/frontier/
COPY frontier/src /app/frontier/src
RUN pip install /app/frontier

COPY policy_controller/pyproject.toml /app/policy_controller/
COPY policy_controller/src /app/policy_controller/src
RUN pip install /app/policy_controller

ENTRYPOINT ["webone-policy-controller"]
CMD ["--help"]
