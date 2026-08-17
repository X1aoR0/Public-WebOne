# WebOne Mock Site

`mock-site` 是 WebOne 的本地可控测试站点，用于验证 URL 发现、静态采集、动态渲染、登录态、参数签名、访问频控、无限翻页和浏览器指纹链路。

它只提供可重复的测试场景，不模拟真实站点的完整风控系统，也不提供面向第三方站点的绕过能力。

## 架构图

![WebOne Mock Site 架构图](mock-site-architecture.svg)

- Mock Site 只提供本地可重复场景，不实现真实账号系统或第三方站点风控。
- HTML 模板、JavaScript 与 CSS 通过 `go:embed` 编译进单一 Go 二进制，运行时不依赖外部资源目录。
- Feed 使用按 Host 分桶的令牌桶；`/rate-limit` 使用按测试键或客户端 IP 计数的确定性阈值，两者分别覆盖速率型和固定次数型 429。
- 指纹 API 返回可解释的 `risk_flags`，不保存跨请求画像，也不执行黑盒风险评分。

| 路由 | 用途 |
|---|---|
| `GET /healthz` | 健康检查 |
| `GET /` | Seed 入口和链接发现 |
| `GET /static/page/{id}` | 普通服务端 HTML |
| `GET /dynamic/page/{id}` | JavaScript 动态补全正文 |
| `GET /feed/page/{n}` | 无限翻页、Fan-out 和令牌桶限速 |
| `GET /signed/page/{level}` | 浏览器侧签名页面 |
| `GET /api/signed` | 签名校验接口 |
| `GET /login` / `POST /login` | 登录流程 |
| `GET /private/page/{id}` | Cookie 登录态页面 |
| `GET /rate-limit` | 确定性 429 测试 |
| `GET /fingerprint/{section}` | 浏览器指纹采集页 |
| `POST /api/fingerprint` | 指纹上报与一致性检查 |
| `GET /sitemap.xml` | URL Discovery 入口 |

## 目录

```text
cmd/mock-site/              服务入口
internal/server/            路由与 Handler
internal/server/templates/  HTML 模板
internal/server/static/     JavaScript 和 CSS
```

模板和静态资源通过 `go:embed` 编译进二进制，运行时不需要额外复制资源目录。

## 本地运行

要求 Go `1.26+`：

```bash
cd mock-site
go run ./cmd/mock-site
```

默认监听 `:8080`。自定义端口：

```bash
MOCK_SITE_ADDR=:18080 go run ./cmd/mock-site
```

健康检查：

```bash
curl http://localhost:18080/healthz
```

从仓库根目录也可以通过 Smoke Tool 自动启动和停止 Mock Site：

```bash
python tools/run_local_smoke.py
```

## 配置

| 环境变量 | 默认值 | 用途 |
|---|---|---|
| `MOCK_SITE_ADDR` | `:8080` | 监听地址 |
| `MOCK_SITE_SIGN_SECRET` | `change-me-mock-sign-secret` | 本地签名密钥 |
| `MOCK_SITE_SESSION_COOKIE` | `webone_session` | 登录态 Cookie 名 |
| `WEBONE_MOCK_RATELIMIT_RPS` | `1.5` | Feed 令牌补充速率 |
| `WEBONE_MOCK_RATELIMIT_BURST` | `3` | Feed 突发容量 |

将 `WEBONE_MOCK_RATELIMIT_RPS=0` 可关闭 Feed 速率限制。

## 常用验证

静态页面：

```bash
curl http://localhost:18080/static/page/1
```

动态页面应使用浏览器打开，或交给 Fetcher Playwright Backend：

```bash
webone-fetcher crawl \
  --backend playwright \
  --url http://localhost:18080/dynamic/page/1
```

确定性 429：

```bash
curl 'http://localhost:18080/rate-limit?test_key=demo&limit=0'
```

Feed 限速：

```bash
for index in 1 2 3 4 5 6; do
  curl -o /dev/null -s -w '%{http_code}\n' \
    'http://localhost:18080/feed/page/1?test_key=demo'
done
```

浏览器指纹：

```text
http://localhost:18080/fingerprint
http://localhost:18080/fingerprint/graphics
```

## 测试

```bash
cd mock-site
go test ./...
```

测试使用 `httptest`，不需要真实监听端口。
