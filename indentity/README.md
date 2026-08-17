# WebOne Identity Service

`indentity` 是 WebOne 的登录身份控制面，负责管理账号、Session、运行画像、上游代理及其占用记录，为需要登录态或稳定身份环境的 Fetcher 提供 `IdentityBundle`。

> [!IMPORTANT]
> `indentity` 是仓库当前使用的历史目录名、Python 包名和 CLI 名。配置、镜像与命令均沿用该拼写。

## 职责

- 在 MySQL 中持久化代理、Identity 和 Identity 使用状态。
- 提供 HTTP API，支持代理入库、代理预留、Identity 入库和身份使用申请。
- 将 Session、上游代理和运行画像组合为一个 Identity。
- 定期探测已绑定代理的健康状态，并在可用时替换故障代理。
- 提供本地 CLI，用于预留代理、登录和 Session 采集。
- 为 Fetcher 下发身份材料并提供使用状态检查。

核心不变量：

```text
IdentityBundle = Session + UpstreamProxy + RuntimeProfile
一个运行时实例独占一个 Identity
```

Identity Service 不托管 Fetcher 的本地运行时，也不直接处理站点交互；这些步骤由客户端侧采集流程完成。

## 架构图

![WebOne Identity Service 架构图](identity-service-architecture.svg)

- Identity Service 是身份控制面，不托管 Fetcher 的运行时组件或本地端口。
- `IdentityBundle` 只下发上游代理、Runtime Profile 和 Session；一个运行时实例独占一个 owner-bound Identity。
- MySQL 保存服务端状态；HTTP API 和健康巡检都通过 Repository Protocol 访问同一套事务边界。
- Session 对服务端是不透明 JSON，站点差异由操作者侧 CLI Plugin 采集和验证。

```text
Operator Laptop
  -> import proxy pool
  -> parse and filter nodes
  -> reserve proxy
  -> login
  -> capture session
  -> submit identity

Fetcher
  -> acquire identity usage record
  -> start local proxy/browser runtime
  -> crawl authenticated pages
  -> check identity status
```

## 目录

```text
src/indentity/
  cli.py                  服务端与操作者 CLI
  api/server.py           HTTP API
  service.py              Identity、Proxy 和 Identity 使用状态
  models.py               API 与领域模型
  storage/                MySQL Repository 和 Schema
  proxy/                  代理节点解析、过滤与健康检查
  cli_plugins/            Session 采集插件
tools/                    Session 验证与浏览器辅助脚本
tests/                    单元测试
```

## 启动服务

要求 Python `3.11+` 和 MySQL。从仓库根目录安装：

```bash
python3 -m pip install -e ./indentity
```

启动 API：

```bash
WEBONE_IDENTITY_API_TOKEN=replace-me \
webone-indentity serve \
  --host 0.0.0.0 \
  --port 18080 \
  --mysql-host 127.0.0.1 \
  --mysql-user webone \
  --mysql-password "${WEBONE_MYSQL_PASSWORD:?set WEBONE_MYSQL_PASSWORD}" \
  --mysql-database webone_indentity
```

服务启动时会初始化必要的 MySQL 表。默认启用代理健康检查，可通过以下参数调整：

```text
--proxy-health-interval-seconds
--proxy-health-probe-url
--health-work-dir
--proxy-runtime
--disable-proxy-health
```

## 导入代理

CLI 支持读取代理池入口并将可用节点提交到远端服务：

```bash
WEBONE_IDENTITY_API_TOKEN=replace-me \
webone-indentity add-proxies \
  --service-url http://localhost:18080 \
  'https://example.com/proxy-pool'
```

代理池入口、代理凭据和 API Token 都属于敏感信息，不应写入仓库、日志或 README 示例。

## 添加 Identity

准备账号凭据 JSON 和运行画像 JSON 后执行：

```bash
WEBONE_IDENTITY_API_TOKEN=replace-me \
webone-indentity add \
  --service-url http://localhost:18080 \
  --identity-id example-001 \
  --site-key example \
  --account-id account-001 \
  --credential-json ./credential.json \
  --fingerprint-json ./runtime-profile.json \
  --runtime /path/to/runtime \
  --proxy-runtime /path/to/proxy-runtime
```

CLI 会预留代理、启动本地运行时，执行登录流程，再采集并提交 Session。已有 Session 时可传入 `--session-json` 跳过登录采集。

当前内置 CLI Plugin 包括：

- `default`：采集站点 Session。
- `zhihu`：复用默认采集并校验知乎 Session。

## HTTP API

主要端点定义在 `src/indentity/api/server.py`，包括：

| 端点 | 用途 |
|---|---|
| `POST /v1/add_proxies` | 批量添加代理 |
| `POST /v1/reserve_proxy` | 为待创建 Identity 预留代理 |
| `POST /v1/release_proxy` | 释放失败流程中的代理预留 |
| `POST /v1/add_identity` | 写入完整 Identity |
| `POST /v1/acquire_lease` | Fetcher 获取 IdentityBundle |
| `GET /v1/leases/{lease_id}` | 查询并刷新使用状态 |
| `POST /v1/release_identity` | 释放 Identity |

配置 `WEBONE_IDENTITY_API_TOKEN` 后，客户端必须发送 `Authorization: Bearer <token>`。

## 测试

```bash
cd indentity
python3 -m pytest
```
