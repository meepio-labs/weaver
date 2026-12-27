# weaver-cp · CP 权威元数据链路（聚合模块）

> 制品：`com.meepio.middleware:weaver-cp`（`pom` 聚合）｜ 层：CP 控制面 ｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md) · [流程图集](../docs/flowcharts.md)

## 1. 模块定位

CP（一致性优先）链路基于 JRaft 维护**权威元数据**：持久实例、服务策略、命名空间、ACL、配额、服务级主动探测策略。健康状态**永不进入 CP/Raft**；所有写入经过确定性日志与状态机应用，所有读走明确的读一致性策略。

## 2. 子模块清单

| 子模块 | 职责 | 依赖（内部） | 文档 |
|---|---|---|---|
| `weaver-cp-model` | CP 领域模型：命令/载荷/结果、持久实例、策略、状态快照、幂等记录 | foundation、common | [README](weaver-cp-model/README.md) |
| `weaver-cp-view` | CP 投影缓存：不可变 `CpViewState`、服务投影、读一致性策略、摘要与 Watch | cp-model、foundation | [README](weaver-cp-view/README.md) |
| `weaver-cp-raft` | CP Raft 节点：JRaft 适配、确定性状态机、幂等表与 GC、状态机快照、ReadIndex/LeaseRead、纯 Java 文件日志存储 | cp-model、cp-view、foundation、common、runtime、observability | [README](weaver-cp-raft/README.md) |
| `weaver-cp-service` | 控制面应用服务：写提案、读屏障与编码、统一服务目录、门面 `DefaultCpControlService` | cp-model、cp-view、cp-raft、foundation、common | [README](weaver-cp-service/README.md) |

## 3. 依赖方向

```text
foundation + common
        │
        ▼
   cp-model ──► cp-view ──► cp-raft ──► cp-service
                                 ▲
                           server-core（CpRuntime 装配）
```

规则：`cp-*` 之间只允许自上而下依赖；CP 不反向依赖 AP；`ap-push` / `ap-bridge` / `server-probe` 只读 CP 模型/投影；健康状态永不进入 CP 模型、Raft 日志或 CP 快照。

## 4. CP 红线

1. **确定性状态机**：状态机内不得读取本地时钟/随机数/环境；幂等表 GC 使用日志载荷内的 `proposedAtMs` 判定；
2. **读模式**：默认 `READ_INDEX` 强一致读；`LEASE_READ` 可选且在租约不确定时降级为 ReadIndex；`LOCAL_CACHE_READ` 必须显式 opt-in；高危写操作需 Leader 二次校验；
3. **幂等保护**：幂等响应体上限 64KB + 两级校验，防止 Raft 快照/日志膨胀；重复请求返回首次结果；
4. **快照隔离**：CP 状态机快照为独立二进制格式（v1/v2，v2 追加 `probePolicies` 并兼容解码 v1），与其他三类快照严格分离；
5. **策略执行**：ACL（拒绝优先、白名单默认拒绝、通配）、命名空间启停、配额校验在状态机写路径执行；
6. **探测策略只读投影**：`ServiceProbePolicy` 只对节点内部 `ProbeScheduler` 可见，不推进服务 `cpRev`、不下发客户端视图。
