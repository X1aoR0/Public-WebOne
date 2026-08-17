FROM node:24-alpine AS frontend-build

WORKDIR /src/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

FROM golang:1.26-alpine AS backend-build

WORKDIR /src/backend
COPY backend/go.mod ./
COPY backend/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/webone-dashboard ./cmd/webone-dashboard

FROM alpine:3.22

RUN addgroup -S webone \
    && adduser -S -G webone webone

WORKDIR /app
COPY --from=backend-build /out/webone-dashboard /usr/local/bin/webone-dashboard
COPY --from=frontend-build /src/frontend/dist /app/public

ENV WEBONE_DASHBOARD_ADDR=:8090 \
    WEBONE_DASHBOARD_STATIC_DIR=/app/public

EXPOSE 8090
USER webone

HEALTHCHECK --interval=15s --timeout=3s --retries=5 \
  CMD wget -q -O /dev/null http://127.0.0.1:8090/api/health || exit 1

ENTRYPOINT ["webone-dashboard"]
