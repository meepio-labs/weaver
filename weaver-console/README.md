# Weaver · Console 管理控制台前端模块

本模块是**独立的管理控制台前端资源模块**，包含单页 HTML/CSS/JS：

```text
src/main/resources/console/index.html
```

说明：

- 页面零外部依赖（无 CDN、无 Node/npm 构建步骤），保证内网/离线环境可直接使用；
- `weaver-server-admin` 通过依赖本模块并从 classpath 加载 `/console/index.html`，在管理 HTTP 后端的
  `GET /`、`GET /index.html`、`GET /weaver/admin/console` 提供页面；
- 页面本身不包含任何凭据或业务数据，所有操作仍通过 `/weaver/admin/v1/*` API 完成，受后端 Bearer Token 鉴权、
  角色校验、限流与审计保护；
- 后续若需要独立的大型前端工程（React/Vue 等），可直接复用 `weaver-server-admin` 的管理 HTTP API，
  本静态页面仍可作为轻量内置控制台保留。

## 关于是否需要单独的“管理后台 Server”

当前管理 HTTP 后端（`weaver-server-admin`）与 `weaver-server-core` 运行时运行在同一进程内（原生启动器通过 `--admin-http true` 开启，普通 Spring / Boot 通过 `weaver.server.admin.enabled=true` 开启）：

- 管理 API 需要读取本节点 AP 账本、CP 投影、推送/集群/同步运行时状态；独立进程无法直接访问这些内存态，
  若强行拆分会引入跨节点聚合 RPC、数据一致性与额外部署复杂度；
- 因此当前推荐拓扑是：每个 Discovery Node 按需开启本机/内网运维端口的管理 HTTP（默认仅回环），
  `weaver-console` 页面由该端口提供；多节点统一入口可由反向代理/负载均衡转发到任一节点，
  或后续按需新增“管理聚合网关”模块；
- 管理 HTTP 与数据面 gRPC 独立端口、独立线程池，管理面异常不会阻塞数据面；必要时可通过防火墙/VPN 隔离管理端口。
