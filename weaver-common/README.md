# weaver-common · 领域契约（配置与错误码）

> 制品：`com.meepio.middleware:weaver-common` ｜ 层：基础契约层（服务端与 SDK 共用）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md)

## 1. 模块定位

定义 Weaver 的**公共领域契约**：集中配置模型 `RegistryConfig` 与统一错误码体系。服务端、SDK 共用同一套配置键与错误语义，避免两侧默认值漂移。本模块不依赖任何其它 Weaver 模块。

## 2. 包结构

### 2.1 `common.config`

| 类 | 职责 |
|---|---|
| `RegistryConfig` | 不可变集中配置根对象；内部组合 8 个分段配置，保留扁平 Builder/getter 兼容入口；负责整体构建与跨字段校验 |
| `SessionConfig` | 会话相关：宽限期、TTL、心跳周期、会话上限等 |
| `LogConfig` | AP 变更日志：按时间/字节/条数裁剪阈值、节点级总预算等 |
| `SyncConfig` | 集群同步：Gap 缓冲上限、摘要周期、慢 peer 策略等 |
| `PushConfig` | 推送：合并窗口、推送队列上限、快照分片大小、DELTA 开关（默认关闭）等 |
| `ProtocolConfig` | 协议版本与兼容参数（`protocol_version` 等） |
| `MembershipConfig` | SWIM 成员管理：Gossip 周期、探测超时、SUSPECT→DEAD 时间、谣言保留窗口等 |
| `CpConfig` | CP 控制面：Raft 组、读写一致性、幂等表 GC、快照与配额参数 |
| `ProbeConfig` | 主动健康探测：全局总开关（默认关闭）、扫描周期、并发度、超时、退避与抖动等 |
| `ConfigValidation` | 配置校验辅助：端口范围、正数、比例、互斥关系等统一 fail-fast 校验 |

### 2.2 `common.error`

| 类 | 职责 |
|---|---|
| `ErrorCode` | 所有对外/内部错误码枚举，与 proto `ErrorCode`、管理 HTTP 错误码映射对齐 |
| `TransportStatus` | 传输层抽象状态（`UNAVAILABLE`、`UNIMPLEMENTED`、`OVERLOADED`、`RATE_LIMITED` 等），由 gRPC/HTTP 适配层映射 |
| `ErrorInfo` | 错误结构化信息（错误码、可重试性、`retryAfterMs`、详情等） |
| `RegistryException` | 携带 `ErrorCode` / `ErrorInfo` 的运行时异常，供各层统一抛出与转换 |

## 3. 关键约束

- **错误码对齐**：`ErrorCode` 与 proto、管理 HTTP 映射必须保持唯一映射关系；新增/调整错误码必须同步 `registry-design.md` §20.3 与 `docs/integration-guide.md`；
- **配置集中化**：所有可调参数统一进入 `RegistryConfig` 及其分段，不在业务类硬编码魔法数；配置来源优先级为「命令行 > `--config` 文件 > `RegistryConfig` 默认值」（Spring 形态为 `weaver.server.*` / `discovery.*`）；
- **不可变**：`RegistryConfig` 构建后不可修改；运行期动态配置尚未实现，修改需重启（后续可在配置中心接入时扩展）；
- **零内部依赖**：本模块不得依赖 `foundation`/`ap-*`/`cp-*`/`server-*`/`sdk`，保证各层可安全依赖；
- **健康不进 CP**：配置提供 CP 参数但不包含任何健康状态定义，健康语义只在 AP 侧。

## 4. 依赖关系

- 无内部依赖；仅 JDK 标准库。
- 被 `weaver-ap-*`、`weaver-cp-model`、`weaver-server-*`、`weaver-sdk` 等广泛依赖。

## 5. 测试

- 单测覆盖各分段默认值、Builder 覆盖与校验失败、错误码/传输状态映射完备性。
