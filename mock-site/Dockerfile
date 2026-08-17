# syntax=docker/dockerfile:1

# ---- 构建阶段: 编译静态 Go 二进制(资源已 embed 进二进制) ----
FROM golang:1.26-alpine AS build
WORKDIR /src

# 先拷 go.mod 预热依赖缓存(本模块无外部依赖,这步很快)。
COPY go.mod ./
RUN go mod download || true

COPY . ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mock-site ./cmd/mock-site

# ---- 运行阶段: 极简镜像 ----
FROM alpine:3.22
RUN addgroup -S webone && adduser -S -G webone webone

WORKDIR /app
COPY --from=build /out/mock-site /usr/local/bin/mock-site

# 容器内监听 8080;对外端口由 compose ports + ECS 安全组决定。
# 限速尺度默认与 Flink 反馈判定对齐(1.5 rps / 3 burst),可用环境变量覆盖。
ENV MOCK_SITE_ADDR=:8080 \
    WEBONE_MOCK_RATELIMIT_RPS=1.5 \
    WEBONE_MOCK_RATELIMIT_BURST=3

EXPOSE 8080
USER webone

HEALTHCHECK --interval=15s --timeout=3s --retries=5 \
  CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["mock-site"]
