package com.meepio.middleware.weaver.observability.metric;

/**
 * 设计基线 §12.1 冻结的指标名常量；告警规则与看板依赖精确拼写，禁止随意更名。
 *
 * <p>正常 SLO 指标与降级路径指标必须分开统计（例如 MASS_CHURN 合并窗口、快照降级、
 * needSnapshot 拉取路径使用独立指标，不混入正常推送延迟口径）。</p>
 */
public final class MetricNames {
    /** AP 收敛延迟（毫秒）：源变更提交 → 对端 appliedChangeId/视图追平；SLO P99 ≤ 3s。 */
    public static final String AP_CONVERGENCE_LATENCY = "ap_convergence_latency_ms";
    /** 推送端到端延迟（毫秒）：本节点 apRev 推进 → 帧发出 → 客户端应用；SLO P99 ≤ 500ms。 */
    public static final String PUSH_DELIVERY_LATENCY = "push_delivery_latency_ms";
    /** 服务摘要不一致累计次数；持续上涨说明同步链路丢事件。 */
    public static final String AP_DIGEST_MISMATCH_TOTAL = "ap_digest_mismatch_total";
    /** DELTA 校验失败回退完整快照累计次数；持续高说明增量链不稳定。 */
    public static final String PUSH_DELTA_FALLBACK_SNAPSHOT_TOTAL = "push_delta_fallback_snapshot_total";
    /** 集群同步发送队列满导致丢弃批次次数（慢 peer 背压信号）。 */
    public static final String CLUSTER_SYNC_QUEUE_FULL_DROP_TOTAL = "cluster_sync_queue_full_drop_total";
    /** 变更日志按时间/字节/条数阈值截断累计次数。 */
    public static final String AP_CHANGE_LOG_TRIM_TOTAL = "ap_change_log_trim_total";
    /** 变更日志触达节点总预算导致截断累计次数。 */
    public static final String AP_CHANGE_LOG_NODE_BUDGET_TRIM_TOTAL = "ap_change_log_node_budget_trim_total";
    /** AP 分片队列深度（反映分片繁忙与积压）。 */
    public static final String AP_SHARD_QUEUE_DEPTH = "ap_shard_queue_depth";
    /** AP 分片忙碌比例（评估分片热点瓶颈）。 */
    public static final String AP_SHARD_BUSY_RATIO = "ap_shard_busy_ratio";
    /** SWIM incarnation 反驳累计次数；突增通常代表网络抖动假死。 */
    public static final String SWIM_INCARNATION_REFUTE_TOTAL = "swim_incarnation_refute_total";
    /** 推送帧携带 needSnapshot=true 的次数（队列/缓冲溢出降级信号）。 */
    public static final String PUSH_NEED_SNAPSHOT_TOTAL = "push_need_snapshot_total";
    /** CP 幂等表当前条目数（监控幂等表大小与 GC 效果）。 */
    public static final String CP_IDEMPOTENCY_TABLE_ENTRIES = "cp_idempotency_table_entries";
    /** CP 幂等表累计 GC 清理条数。 */
    public static final String CP_IDEMPOTENCY_GC_TOTAL = "cp_idempotency_gc_total";
    /** CP 幂等表当前估算字节数（响应体/消息/标识总占用）。 */
    public static final String CP_IDEMPOTENCY_TABLE_BYTES = "cp_idempotency_table_bytes";
    /** CP 幂等响应体超过 64KB 上限被拒绝次数；持续非零需推动业务拆分写。 */
    public static final String CP_IDEMPOTENCY_OVERSIZED_REJECTED_TOTAL = "cp_idempotency_oversized_rejected_total";
    /** CP 写命令 apply 累计次数（含幂等重放）。 */
    public static final String CP_WRITE_APPLY_TOTAL = "cp_write_apply_total";
    /** CP 读请求累计次数。 */
    public static final String CP_READ_TOTAL = "cp_read_total";
    /** 当前节点分配到（或接管）的探测目标累计次数（探测指派评估指标）。 */
    public static final String PROBE_ASSIGNED = "probe_assigned";
    /** 健康探测成功累计次数。 */
    public static final String PROBE_SUCCESS_TOTAL = "probe_success_total";
    /** 健康探测失败累计次数（连接失败、超时、HTTP 非 2xx/3xx 等）。 */
    public static final String PROBE_FAILURE_TOTAL = "probe_failure_total";
    /** 健康探测累计耗时（毫秒；当前统一指标注册表以 Counter 承载累计值，后续可切直方图）。 */
    public static final String PROBE_LATENCY = "probe_latency";
    /** 探测目标接管累计次数：负责节点变化且新负责节点为本节点时递增。 */
    public static final String PROBE_TAKEOVER_TOTAL = "probe_takeover_total";
    /** 到期但仍在探测中的目标被跳过重复提交的累计次数。 */
    public static final String PROBE_DUPLICATE_IGNORED_TOTAL = "probe_duplicate_ignored_total";
    /** 健康探测触发真实健康翻转（HEALTHY ↔ UNHEALTHY）累计次数。 */
    public static final String HEALTH_FLIP_TOTAL = "health_flip_total";
    /** 探测结论与当前稳定状态一致、未产生新健康事件的累计次数。 */
    public static final String PROBE_STABLE_DROPPED_TOTAL = "probe_stable_dropped_total";
    /** 远端变更事件成功应用累计次数（不含快照安装）。 */
    public static final String AP_REMOTE_APPLY_TOTAL = "ap_remote_apply_total";
    /** Gap 补齐完成累计次数。 */
    public static final String AP_GAP_REPAIR_TOTAL = "ap_gap_repair_total";
    /** 内部快照对齐安装累计次数。 */
    public static final String AP_SNAPSHOT_SYNC_TOTAL = "ap_snapshot_sync_total";
    /** 同步推进等待重试累计次数。 */
    public static final String AP_SYNC_RETRY_TOTAL = "ap_sync_retry_total";
    /** 墓碑水位 GC 清理累计条数。 */
    public static final String AP_TOMBSTONE_GC_TOTAL = "ap_tombstone_gc_total";
    /** 源下线驱逐累计实例数。 */
    public static final String AP_SOURCE_EVICTION_TOTAL = "ap_source_eviction_total";
    /** 源恢复触发重对齐累计次数。 */
    public static final String AP_SOURCE_RECOVERED_TOTAL = "ap_source_recovered_total";
    /** 摘要校验执行累计次数。 */
    public static final String AP_DIGEST_CHECK_TOTAL = "ap_digest_check_total";
    /** 推送完整快照投递累计次数（按成功 offer 的订阅者次数计）。 */
    public static final String PUSH_SNAPSHOT_TOTAL = "push_snapshot_total";
    /** SWIM 成员进入 SUSPECT 累计次数。 */
    public static final String SWIM_SUSPECT_TOTAL = "swim_suspect_total";
    /** SWIM 成员进入 DEAD 累计次数。 */
    public static final String SWIM_DEAD_TOTAL = "swim_dead_total";
    /** SWIM DEAD 成员以更高 incarnation 恢复 ALIVE 累计次数。 */
    public static final String SWIM_RECOVER_TOTAL = "swim_recover_total";
    /** 当前本节点持有 AP 状态的服务数量（Gauge）。 */
    public static final String AP_SERVICES = "ap_services";
    /** 当前本节点会话总数（Gauge）。 */
    public static final String AP_SESSIONS = "ap_sessions";
    /** 当前同步协调器 Gap/快照缓冲事件总数（Gauge）。 */
    public static final String AP_GAP_BUFFER_DEPTH = "ap_gap_buffer_depth";
    /** 当前订阅连接数（Gauge）。 */
    public static final String PUSH_SUBSCRIPTIONS = "push_subscriptions";
    /** 当前被订阅服务数（Gauge）。 */
    public static final String PUSH_SUBSCRIBED_SERVICES = "push_subscribed_services";
    /** 当前待推送合并服务数（Gauge）。 */
    public static final String PUSH_PENDING_SERVICES = "push_pending_services";
    /** 当前 ALIVE 成员数（含本节点，Gauge）。 */
    public static final String SWIM_ALIVE_MEMBERS = "swim_alive_members";
    /** 当前 SUSPECT 成员数（Gauge）。 */
    public static final String SWIM_SUSPECT_MEMBERS = "swim_suspect_members";
    /** 当前 DEAD 成员数（Gauge）。 */
    public static final String SWIM_DEAD_MEMBERS = "swim_dead_members";
    /** 当前同步状态流数量（Gauge）。 */
    public static final String SYNC_FLOWS = "sync_flows";
    /** 当前待补拉（摘要/快照兜底）的 (peer, service) 数量（Gauge）。 */
    public static final String PEER_PENDING_RESYNC = "peer_pending_resync";

    private MetricNames() {
    }
}
