FROM metacubex/mihomo@sha256:c3ec7b830b131f79a588b1288ed987faefe3ffea27536c71080d5fa13753b089 AS mihomo-runtime

FROM python:3.11-slim-bookworm

ARG APT_MIRROR=https://mirrors.tuna.tsinghua.edu.cn/debian
ARG NODE_VERSION=22.16.0
ARG NODE_SHA256=f4cb75bb036f0d0eddf6b79d9596df1aaab9ddccd6a20bf489be5abe9467e84e
ARG NODE_DIST_URL=https://registry.npmmirror.com/-/binary/node
ARG PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple
ARG TARGETARCH

COPY --from=mihomo-runtime /mihomo /usr/local/bin/mihomo

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    WEBONE_ENV=local \
    WEBONE_FETCHER_BACKEND=aiohttp \
    WEBONE_KAFKA_BOOTSTRAP=redpanda:9092 \
    WEBONE_FETCH_TASKS_TOPIC=fetch_tasks \
    WEBONE_CRAWL_RESULTS_TOPIC=crawl_results \
    WEBONE_STORAGE_BACKEND=minio \
    WEBONE_OBJECT_ENDPOINT=minio:9000 \
    WEBONE_OBJECT_BUCKET=webone \
    WEBONE_OBJECT_ROOT_PREFIX=raw \
    WEBONE_FETCHER_LOG_PATH=/var/log/webone/fetcher.jsonl \
    WEBONE_PLAYWRIGHT_MODE=chrome_cdp \
    WEBONE_PLAYWRIGHT_EXECUTABLE_PATH=/usr/bin/chromium \
    WEBONE_CHROME_CDP_PROFILE=/tmp/webone-chrome-cdp-profile \
    WEBONE_ZHIHU_HEADLESS=true \
    WEBONE_ZHIHU_FIREFOX=firefox \
    WEBONE_ZHIHU_MIHOMO=/usr/local/bin/mihomo \
    WEBONE_ZHIHU_WORK_DIR=/tmp/webone-fetcher-zhihu \
    WEBONE_FIREFOX_BIDI_FETCHER=/app/fetcher/tools/fetch_firefox_bidi.mjs \
    WEBONE_CRAWL_PLUGIN_CONFIG=/app/deploy/fetcher-plugins.ecs3.json

WORKDIR /app

RUN sed -i "s|http://deb.debian.org/debian|${APT_MIRROR}|g; s|http://deb.debian.org/debian-security|${APT_MIRROR}-security|g" /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        chromium \
        curl \
        fonts-liberation \
        fonts-noto-color-emoji \
        gcc \
        libasound2 \
        libatk-bridge2.0-0 \
        libatk1.0-0 \
        libcairo-gobject2 \
        libcairo2 \
        libdbus-1-3 \
        libdbus-glib-1-2 \
        libegl1 \
        libfontconfig1 \
        libfreetype6 \
        libgbm1 \
        libgdk-pixbuf-2.0-0 \
        libegl-mesa0 \
        libglib2.0-0 \
        libgl1-mesa-dri \
        libgtk-3-0 \
        libpango-1.0-0 \
        libpangocairo-1.0-0 \
        libpulse0 \
        librdkafka-dev \
        libstdc++6 \
        libwayland-client0 \
        libx11-6 \
        libx11-xcb1 \
        libxcb-shm0 \
        libxcb1 \
        libxcomposite1 \
        libxcursor1 \
        libxdamage1 \
        libxext6 \
        libxfixes3 \
        libxi6 \
        libxkbcommon0 \
        libxrandr2 \
        libxrender1 \
        xz-utils \
    && rm -rf /var/lib/apt/lists/*

ENV PIP_DEFAULT_TIMEOUT=120 \
    PIP_RETRIES=10 \
    PIP_INDEX_URL=${PIP_INDEX_URL}

RUN test "${TARGETARCH}" = "amd64" \
    && curl --fail --location --retry 3 \
        --output /tmp/node.tar.xz \
        "${NODE_DIST_URL}/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-x64.tar.xz" \
    && echo "${NODE_SHA256}  /tmp/node.tar.xz" | sha256sum --check - \
    && tar -xJf /tmp/node.tar.xz -C /usr/local --strip-components=1 \
    && rm /tmp/node.tar.xz

COPY frontier/pyproject.toml ./frontier/
COPY frontier/src ./frontier/src
RUN pip install ./frontier

COPY fetcher/pyproject.toml ./fetcher/
COPY fetcher/src ./fetcher/src
COPY fetcher/tools/fetch_firefox_bidi.mjs ./fetcher/tools/fetch_firefox_bidi.mjs
COPY deploy/fetcher-plugins.ecs3.json ./deploy/fetcher-plugins.ecs3.json

RUN pip install ./fetcher

RUN mkdir -p /var/log/webone /data/raw "${WEBONE_ZHIHU_WORK_DIR}" \
    && node --version \
    && chromium --version \
    && mihomo -v

ENTRYPOINT ["webone-fetcher"]
CMD ["worker-loop"]
