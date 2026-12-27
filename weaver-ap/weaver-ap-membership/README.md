# weaver-ap-membership · SWIM 成员管理与 epoch

> 制品：`com.meepio.middleware:weaver-ap-membership` ｜ 父模块：`weaver-ap` ｜ 相关文档：[AP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md) · [流程图集](../../docs/flowcharts.md)

## 1. 模块定位

实现 AP 集群的成员管理与节点纪元：基于 SWIM 风格的状态裁决与故障检测（直接探测 + 间接探测 + Gossip），维护 `upEpoch`/`incarnation`/`status` 成员记录，以及节点 AP epoch 的单调递增注册表。不承载实例状态机，也不直接发送网络包（通过 `MembershipTransport` SPI 由 `weaver-server-grpc` 实现）。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `ap.membership.member` | `MemberRecord`、`MemberState`、`MemberStatus` | 成员记录（`nodeId`、`address`、`upEpoch`、`incarnation`、状态、最后探测时间等）与成员状态快照 |
| `ap.membership.swim` | `SwimRuntime`、`SwimTimings`、`MemberStateMerger`、`GossipMessage`、`PingResult`、`SwimListener`、`MembershipTransport` | 成员运行循环：探测、怀疑、死亡、驱逐排期、反驳取消、Gossip 反熵；时间参数集中配置；成员合并裁决；事件监听 SPI |
| `ap.membership.epoch` | `EpochRegistry` | 记录各节点已见最大 epoch：新 epoch 必须更大，回退返回/抛出 `EPOCH_ROLLBACK`；数据目录丢失等导致 epoch 回退时需换新 `nodeId` 由人工恢复 |

## 3. 成员裁决规则

1. **比较顺序**：先 `upEpoch`，再 `incarnation`，大者胜出；代次更高者的状态覆盖低代次状态；
2. **同代次严重度**：`DEAD > SUSPECT > ALIVE`，避免同代次 ALIVE 抹掉其它节点判出的怀疑/死亡证据；
3. **反驳**：被标记 SUSPECT/DEAD 的成员收到证据后递增 `incarnation` 并广播 ALIVE；其它节点收到更高 `incarnation`（或更高 `upEpoch`）的 ALIVE 即撤销怀疑/死亡；
4. **过期证据**：Gossip 携带发送时间戳，超出 DEAD 谣言传播窗口（默认 6s）的死亡证据丢弃；
5. **incarnation 与 epoch 分离**：SUSPECT 反驳只递增 incarnation，不改变 AP epoch、不触发实例清理/快照对齐；
6. **时间参数**：Gossip 周期 1s、直接探测超时 500ms、间接探测 K=2、SUSPECT 持续 3s 转 DEAD、DEAD 谣言窗口 6s（均可配置，`SwimTimings` 承载）。

## 4. 语义红线

- **SUSPECT 不驱逐**：只标记怀疑，不触发实例下线或清理 anchor；只有 DEAD 才由 `ClusterRuntime` 宽限后驱逐 source；
- **DEAD 宽限期二次确认**：驱逐前再次确认成员仍为 DEAD；发现更高代次 ALIVE 恢复时取消待执行驱逐并触发重对齐；
- **epoch 回退拒绝**：`EPOCH_ROLLBACK` 不是重试可恢复故障，需要运维介入（换新 `nodeId`）；
- 成员状态变更通过 `SwimListener` 通知上层（`ClusterRuntime`），本模块不直接触碰 AP 状态机或实例数据。

## 5. 依赖关系

- 依赖 `weaver-common`、`weaver-foundation`。
- 被 `weaver-server-grpc`（`GrpcMembershipTransport` / `PingForwarder`）与 `weaver-server-core`（`ClusterRuntime`）使用。

## 6. 测试

- 单测覆盖 SWIM 合并规则、间接探测、SUSPECT→DEAD 升级、DEAD 谣言窗口、反驳取消驱逐、epoch 回退拒绝。
