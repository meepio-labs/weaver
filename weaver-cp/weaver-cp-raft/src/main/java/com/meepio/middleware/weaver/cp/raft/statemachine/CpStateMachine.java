package com.meepio.middleware.weaver.cp.raft.statemachine;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.AclEntryWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.CpWritePayload;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceDelete;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ProbePolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.QuotaPolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ServicePolicyWrite;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.AclMatcher;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyPolicy;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyResponseGuard;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyTable;
import com.meepio.middleware.weaver.cp.codec.CpPayloadCodec;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * CP 权威状态机（确定性核心，不直接依赖 JRaft）。
 *
 * <p>职责：按 Raft 日志 apply 顺序维护持久实例、服务策略、服务级探测策略、命名空间、ACL、配额与幂等表，
 * 并计算每次写入实际影响的 {@code affectedServices}，供 CP 投影缓存只推进受影响服务的
 * {@code cpRev}。</p>
 *
 * <p>确定性红线（所有实现分支必须遵守）：</p>
 * <ul>
 *   <li>不读取本地墙钟、随机数、JVM 环境等非确定性输入；时间字段只取命令携带的
 *       {@code proposedAtMs}，资源版本只取确定的 {@code appliedIndex}；</li>
 *   <li>幂等表 GC 只使用命令 {@code proposedAtMs} 的单调水位，保证所有副本清理结果一致；</li>
 *   <li>任何载荷损坏/参数非法都转换为全副本一致的 {@code INVALID_ARGUMENT} 结果，
 *       不允许异常逃逸导致副本 apply 失败分叉；</li>
 *   <li>幂等重复命中返回首次完整结果（含错误码、响应体、cpRev、资源版本），
 *       相同 key 不同 requestHash 返回 {@code IDEMPOTENCY_CONFLICT} 且不执行写入；</li>
 *   <li>响应体超过幂等表上限时返回 {@code INVALID_ARGUMENT} 且不写入幂等表。</li>
 * </ul>
 *
 * <p>线程安全：非线程安全。必须由 Raft apply 线程串行调用（或由调用方加锁），
 * 读快照时可与写并发，因此需要外部同步或在 apply 锁内生成快照。</p>
 */
public final class CpStateMachine {
    /** 日志记录器：记录非法命令等不影响确定性的诊断信息。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(CpStateMachine.class);

    /** 幂等策略（保留窗口、条目上限、响应体上限）。 */
    private final IdempotencyPolicy idempotencyPolicy;
    /** 幂等表（状态机状态的一部分，随快照持久化）。 */
    private final IdempotencyTable idempotencyTable;
    /** 指标注册表，用于写入/GC/超限计数。 */
    private final MetricsRegistry metrics;

    /** 持久实例：实例键 -> 权威记录（按实例键有序）。 */
    private final TreeMap<CpInstanceKey, PersistentInstance> persistentInstances =
            new TreeMap<CpInstanceKey, PersistentInstance>();
    /** 服务策略：服务键 -> 策略（按服务键有序）。 */
    private final TreeMap<CpServiceKey, ServicePolicy> servicePolicies = new TreeMap<CpServiceKey, ServicePolicy>();
    /** 服务级探测策略：服务键 -> 探测策略（按服务键有序；只存配置，不存健康状态）。 */
    private final TreeMap<CpServiceKey, ServiceProbePolicy> probePolicies =
            new TreeMap<CpServiceKey, ServiceProbePolicy>();
    /** 命名空间配置：命名空间名 -> 配置（按名称有序）。 */
    private final TreeMap<String, NamespaceConfig> namespaces = new TreeMap<String, NamespaceConfig>();
    /** ACL 条目：条目标识 -> 条目（按标识有序）。 */
    private final TreeMap<String, AclEntry> aclEntries = new TreeMap<String, AclEntry>();
    /** 配额策略：配额键 -> 策略（按键有序）。 */
    private final TreeMap<String, QuotaPolicy> quotaPolicies = new TreeMap<String, QuotaPolicy>();
    /** 最近已 apply 的 Raft appliedIndex。 */
    private long appliedIndex = 0L;
    /** 最近已 apply 命令的 proposedAtMs 单调水位（防止时钟回拨导致水位倒退）。 */
    private long lastProposedAtMs = 0L;

    /**
     * 构造状态机（使用独立指标注册表）。
     *
     * @param idempotencyPolicy 幂等策略，不能为空
     */
    public CpStateMachine(IdempotencyPolicy idempotencyPolicy) {
        this(idempotencyPolicy, new MetricsRegistry());
    }

    /**
     * 构造状态机。
     *
     * @param idempotencyPolicy 幂等策略，不能为空
     * @param metrics           指标注册表，不能为空
     */
    public CpStateMachine(IdempotencyPolicy idempotencyPolicy, MetricsRegistry metrics) {
        this.idempotencyPolicy = Objects.requireNonNull(idempotencyPolicy, "idempotencyPolicy");
        this.idempotencyTable = new IdempotencyTable(idempotencyPolicy);
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    /**
     * 应用一条已提交的 CP 命令。
     *
     * <p>执行流程：</p>
     * <ol>
     *   <li>校验 appliedIndex 严格递增；</li>
     *   <li>推进 {@code proposedAtMs} 水位并执行幂等表确定性 GC；</li>
     *   <li>若命令启用幂等：查表命中相同 requestHash 返回首次完整结果（replayed=true），
     *       hash 不同返回 {@code IDEMPOTENCY_CONFLICT}；</li>
     *   <li>执行操作，计算 {@code affectedServices}；非法命令转换为 {@code INVALID_ARGUMENT}；</li>
     *   <li>若启用幂等且响应体未超限，写入幂等记录；超限则返回 {@code INVALID_ARGUMENT} 且不记录；</li>
     *   <li>推进 {@code appliedIndex} 并返回 apply 结果。</li>
     * </ol>
     *
     * @param appliedIndex 本条命令对应的 Raft appliedIndex，必须大于上次 apply 值
     * @param command      已解码的 CP 命令，不能为空
     * @return 业务结果 + 受影响服务集合 + 是否幂等重放
     */
    public CpApplyResult apply(long appliedIndex, CpCommand command) {
        Objects.requireNonNull(command, "command");
        if (appliedIndex <= this.appliedIndex) {
            throw new IllegalArgumentException("appliedIndex must strictly increase: " + appliedIndex
                    + " <= " + this.appliedIndex);
        }
        this.appliedIndex = appliedIndex;
        // 水位取 max，避免 Leader 时钟回拨时幂等表水位倒退导致旧记录永不过期或误判。
        long watermark = Math.max(lastProposedAtMs, command.proposedAtMs());
        lastProposedAtMs = watermark;
        long gcBefore = idempotencyTable.totalGcRemoved();
        // 每条命令都推进一次确定性 GC，即使命令本身未启用幂等，也能保证幂等表随时间收敛。
        idempotencyTable.gc(watermark);
        long reportedGc = reportGcDelta(gcBefore);

        IdempotencyKey idempotencyKey = null;
        if (!command.idempotencyKey().isEmpty()) {
            idempotencyKey = IdempotencyKey.of(command.principal(), command.idempotencyKey());
            Optional<IdempotencyRecord> existing = idempotencyTable.find(idempotencyKey);
            if (existing.isPresent()) {
                IdempotencyRecord record = existing.get();
                metrics.increment(MetricNames.CP_WRITE_APPLY_TOTAL);
                if (record.requestHash().equals(command.requestHash())) {
                    // 幂等命中：原样返回首次结果（含原始 code/响应体/cpRev/资源版本），且不触发任何视图变更。
                    return CpApplyResult.of(record.result(), Collections.<CpServiceKey>emptySet(), true);
                }
                return CpApplyResult.of(CpWriteResult.failure(ErrorCode.IDEMPOTENCY_CONFLICT,
                        "idempotencyKey reused with different request"),
                        Collections.<CpServiceKey>emptySet(), false);
            }
        }

        Outcome outcome = execute(command);
        CpWriteResult result = outcome.result;
        if (idempotencyKey != null) {
            if (IdempotencyResponseGuard.exceeds(result, idempotencyPolicy)) {
                // apply 阶段终检：所有副本按同一规则拒绝，不写入幂等表，避免大响应放大状态机/快照。
                metrics.increment(MetricNames.CP_IDEMPOTENCY_OVERSIZED_REJECTED_TOTAL);
                result = CpWriteResult.failure(ErrorCode.INVALID_ARGUMENT,
                        "idempotency response payload exceeds maxResponseBytes");
                outcome = Outcome.of(result, Collections.<CpServiceKey>emptySet());
            } else {
                idempotencyTable.put(idempotencyKey, command.requestHash(), result, command.proposedAtMs());
                reportedGc = reportGcDelta(reportedGc);
            }
        }
        // 兜底上报尚未计入指标的 GC 增量（例如 future 分支新增 GC 触发点时不会漏记）。
        reportGcDelta(reportedGc);
        metrics.increment(MetricNames.CP_WRITE_APPLY_TOTAL);
        return CpApplyResult.of(result, outcome.affectedServices, false);
    }

    /**
     * 推进 appliedIndex 但不执行任何业务写（用于损坏/非法日志条目的确定性空推进）。
     *
     * <p>使用场景：Raft 日志条目字节无法解码为 {@link CpCommand} 时，同一份损坏字节在所有副本上
     * 完全一致，因此各副本按同一规则“跳过业务写 + 推进 appliedIndex + 用当前水位执行一次 GC”。
     * 这样既保证副本间状态不分叉，也让状态机的 {@code appliedIndex} 与 Raft appliedIndex 保持对齐，
     * 避免后续快照恢复或继续 apply 时出现索引断层。</p>
     *
     * <p>本方法不写幂等表、不产生受影响服务、不上报写 apply 指标。</p>
     *
     * @param appliedIndex 该日志条目对应的 Raft appliedIndex，必须严格大于上次 apply 值
     */
    public void advanceWithoutCommand(long appliedIndex) {
        if (appliedIndex <= this.appliedIndex) {
            throw new IllegalArgumentException("appliedIndex must strictly increase: " + appliedIndex
                    + " <= " + this.appliedIndex);
        }
        this.appliedIndex = appliedIndex;
        long gcBefore = idempotencyTable.totalGcRemoved();
        // 即使没有业务命令，也按当前水位执行确定性 GC，保证幂等表清理进度只依赖已 apply 的日志序列。
        idempotencyTable.gc(lastProposedAtMs);
        reportGcDelta(gcBefore);
    }

    /**
     * 生成状态机快照（不可变、字段有序，供 JRaft 快照持久化）。
     *
     * <p>约束：调用方必须在状态机 apply 锁内获取快照，保证快照内容与 {@code appliedIndex}
     * 严格对应（对齐设计 §9.4 的 Watch 快照原子性要求）。</p>
     *
     * @return 当前完整状态快照
     */
    public CpStateSnapshot snapshot() {
        return new CpStateSnapshot(new TreeMap<CpInstanceKey, PersistentInstance>(persistentInstances),
                new TreeMap<CpServiceKey, ServicePolicy>(servicePolicies),
                new TreeMap<String, NamespaceConfig>(namespaces),
                new TreeMap<String, AclEntry>(aclEntries),
                new TreeMap<String, QuotaPolicy>(quotaPolicies),
                new TreeMap<CpServiceKey, ServiceProbePolicy>(probePolicies),
                idempotencyTable.records(),
                idempotencyTable.nextSequence(),
                lastProposedAtMs, appliedIndex);
    }

    /**
     * 从快照恢复状态机全部状态（含幂等表与水位）。
     *
     * <p>恢复后 {@code appliedIndex} 等于快照索引，后续只能 apply 更大的索引。</p>
     *
     * @param snapshot 状态快照，不能为空
     */
    public void restore(CpStateSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        persistentInstances.clear();
        persistentInstances.putAll(snapshot.persistentInstances());
        servicePolicies.clear();
        servicePolicies.putAll(snapshot.servicePolicies());
        probePolicies.clear();
        probePolicies.putAll(snapshot.probePolicies());
        namespaces.clear();
        namespaces.putAll(snapshot.namespaces());
        aclEntries.clear();
        aclEntries.putAll(snapshot.aclEntries());
        quotaPolicies.clear();
        quotaPolicies.putAll(snapshot.quotaPolicies());
        idempotencyTable.restore(snapshot.idempotencyRecords(), snapshot.idempotencySequence());
        this.lastProposedAtMs = snapshot.lastProposedAtMs();
        this.appliedIndex = snapshot.appliedIndex();
    }

    /** @return 最近已 apply 的 Raft appliedIndex */
    public long appliedIndex() {
        return appliedIndex;
    }

    /** @return 最近 apply 命令的 proposedAtMs 水位 */
    public long lastProposedAtMs() {
        return lastProposedAtMs;
    }

    /** @return 幂等表当前条目数（用于 gauges/metrics 暴露） */
    public int idempotencyEntryCount() {
        return idempotencyTable.size();
    }

    /** @return 幂等表当前估算字节数（用于 gauges/metrics 暴露） */
    public long idempotencyEstimatedBytes() {
        return idempotencyTable.estimatedBytes();
    }

    /** @return 幂等策略 */
    public IdempotencyPolicy idempotencyPolicy() {
        return idempotencyPolicy;
    }

    /** @return 某实例键对应的持久实例（不存在返回 null） */
    public PersistentInstance persistentInstance(CpInstanceKey key) {
        return persistentInstances.get(Objects.requireNonNull(key, "key"));
    }

    /** @return 全部持久实例有序只读副本 */
    public Map<CpInstanceKey, PersistentInstance> persistentInstances() {
        return Collections.unmodifiableMap(new TreeMap<CpInstanceKey, PersistentInstance>(persistentInstances));
    }

    /** @return 全部服务策略有序只读副本 */
    public Map<CpServiceKey, ServicePolicy> servicePolicies() {
        return Collections.unmodifiableMap(new TreeMap<CpServiceKey, ServicePolicy>(servicePolicies));
    }

    /** @return 全部命名空间配置有序只读副本 */
    public Map<String, NamespaceConfig> namespaces() {
        return Collections.unmodifiableMap(new TreeMap<String, NamespaceConfig>(namespaces));
    }

    /** @return 全部 ACL 条目有序只读副本 */
    public Map<String, AclEntry> aclEntries() {
        return Collections.unmodifiableMap(new TreeMap<String, AclEntry>(aclEntries));
    }

    /** @return 全部配额策略有序只读副本 */
    public Map<String, QuotaPolicy> quotaPolicies() {
        return Collections.unmodifiableMap(new TreeMap<String, QuotaPolicy>(quotaPolicies));
    }

    /**
     * 把幂等表 GC 累计淘汰值相对上次上报值的增量上报到指标，并返回最新已上报累计值。
     * 同一 apply 内可能经历 lookup 前时间窗口 GC 与写入后数量上限淘汰，必须分段上报避免重复计数。
     */
    private long reportGcDelta(long lastReportedTotal) {
        long currentTotal = idempotencyTable.totalGcRemoved();
        long delta = currentTotal - lastReportedTotal;
        if (delta > 0) {
            metrics.counter(MetricNames.CP_IDEMPOTENCY_GC_TOTAL).add(delta);
        }
        return currentTotal;
    }

    /**
     * 执行具体写操作并计算受影响服务集合。
     *
     * @param command 命令
     * @return 执行结果与受影响服务
     */
    private Outcome execute(CpCommand command) {
        CpWritePayload payload;
        try {
            // 先按操作类型解码载荷；损坏载荷转换为确定性失败结果，绝不抛异常中断 apply。
            payload = CpPayloadCodec.decode(command.operation(), command.payload());
        } catch (RuntimeException e) {
            LOGGER.warn("invalid CP command payload: operation={}, reason={}",
                    command.operation(), e.getClass().getSimpleName());
            return Outcome.failure("invalid CP command payload");
        }
        try {
            return dispatch(command, payload);
        } catch (RuntimeException e) {
            // 参数非法（如负权重、越界端口）由模型构造器抛出；统一映射为确定性失败结果。
            LOGGER.warn("invalid CP command arguments: operation={}, reason={}",
                    command.operation(), e.getClass().getSimpleName());
            return Outcome.failure("invalid CP command arguments");
        }
    }

    /** 按操作类型分发到对应状态变更逻辑。 */
    private Outcome dispatch(CpCommand command, CpWritePayload payload) {
        CpOperation operation = command.operation();
        long proposedAtMs = command.proposedAtMs();
        long cpRev = this.appliedIndex;
        String resourceVersion = Long.toString(cpRev);
        switch (operation) {
            case PUT_NAMESPACE: {
                NamespaceWrite write = (NamespaceWrite) payload;
                Outcome denied = denyIfAclMissing(command, write.namespace(), "*", "ADMIN");
                if (denied != null) {
                    return denied;
                }
                namespaces.put(write.namespace(),
                        NamespaceConfig.of(write.namespace(), write.description(), write.enabled(), proposedAtMs));
                // 命名空间配置会投影到该命名空间下所有既有服务的服务投影中，因此需重建这些服务。
                return new Outcome(success(cpRev, resourceVersion), servicesInNamespace(write.namespace()));
            }
            case PUT_PERSISTENT_INSTANCE: {
                PersistentInstanceWrite write = (PersistentInstanceWrite) payload;
                CpServiceKey serviceKey = write.key().serviceKey();
                Outcome denied = denyIfAclMissing(command, serviceKey.namespace(), serviceKey.serviceName(), "WRITE");
                if (denied != null) {
                    return denied;
                }
                if (!namespaceEnabled(serviceKey.namespace())) {
                    return fail(ErrorCode.PERMISSION_DENIED, "namespace disabled: " + serviceKey.namespace());
                }
                Outcome quotaDenied = checkQuotaForPersistentInstance(serviceKey, write.key());
                if (quotaDenied != null) {
                    return quotaDenied;
                }
                PersistentInstance instance = PersistentInstance.of(write.key(), write.spec(),
                        resourceVersion, proposedAtMs);
                persistentInstances.put(write.key(), instance);
                // 仅所属服务受影响；无关服务不推进 cpRev、不重建投影。
                return new Outcome(success(cpRev, resourceVersion),
                        Collections.singleton(write.key().serviceKey()));
            }
            case DELETE_PERSISTENT_INSTANCE: {
                PersistentInstanceDelete write = (PersistentInstanceDelete) payload;
                CpServiceKey serviceKey = write.key().serviceKey();
                Outcome denied = denyIfAclMissing(command, serviceKey.namespace(), serviceKey.serviceName(), "WRITE");
                if (denied != null) {
                    return denied;
                }
                PersistentInstance removed = persistentInstances.remove(write.key());
                // 删除不存在实例视为幂等成功，且不产生受影响服务，避免无效重算与推送。
                return new Outcome(success(cpRev, resourceVersion),
                        removed == null ? Collections.<CpServiceKey>emptySet()
                                : Collections.singleton(write.key().serviceKey()));
            }
            case PUT_SERVICE_POLICY: {
                ServicePolicyWrite write = (ServicePolicyWrite) payload;
                CpServiceKey serviceKey = write.serviceKey();
                Outcome denied = denyIfAclMissing(command, serviceKey.namespace(), serviceKey.serviceName(), "ADMIN");
                if (denied != null) {
                    return denied;
                }
                if (!namespaceEnabled(serviceKey.namespace())) {
                    return fail(ErrorCode.PERMISSION_DENIED, "namespace disabled: " + serviceKey.namespace());
                }
                Outcome quotaDenied = checkQuotaForServiceCreation(serviceKey);
                if (quotaDenied != null) {
                    return quotaDenied;
                }
                servicePolicies.put(write.serviceKey(), ServicePolicy.of(write.serviceKey(),
                        write.defaultWeight(), write.attributes(), proposedAtMs));
                return new Outcome(success(cpRev, resourceVersion),
                        Collections.singleton(write.serviceKey()));
            }
            case PUT_ACL_ENTRY: {
                AclEntryWrite write = (AclEntryWrite) payload;
                AclEntry entry = write.entry();
                Outcome denied = denyIfAclMissing(command, entry.namespace(), entry.serviceName(), "ADMIN");
                if (denied != null) {
                    return denied;
                }
                aclEntries.put(entry.entryId(), entry);
                // ACL 是全局策略，不改变任何服务的实例/策略投影，故不推进服务 cpRev。
                return new Outcome(success(cpRev, resourceVersion), Collections.<CpServiceKey>emptySet());
            }
            case PUT_QUOTA_POLICY: {
                QuotaPolicyWrite write = (QuotaPolicyWrite) payload;
                QuotaPolicy policy = write.policy();
                Outcome denied = denyIfAclMissing(command, policy.namespace(), policy.serviceName(), "ADMIN");
                if (denied != null) {
                    return denied;
                }
                quotaPolicies.put(policy.key(), policy);
                // 配额通过服务投影暴露给合并视图：只重建被该配额覆盖的既有服务。
                return new Outcome(success(cpRev, resourceVersion), servicesCoveredByQuota(policy));
            }
            case PUT_PROBE_POLICY: {
                ProbePolicyWrite write = (ProbePolicyWrite) payload;
                CpServiceKey serviceKey = write.serviceKey();
                Outcome denied = denyIfAclMissing(command, serviceKey.namespace(), serviceKey.serviceName(), "ADMIN");
                if (denied != null) {
                    return denied;
                }
                if (!namespaceEnabled(serviceKey.namespace())) {
                    return fail(ErrorCode.PERMISSION_DENIED, "namespace disabled: " + serviceKey.namespace());
                }
                // 探测策略属于服务端内部配置：不进入客户端服务投影，不推进任何服务 cpRev；
                // 运行中的探测调度器每次扫描从 CpViewState.probePolicies() 读取最新策略。
                probePolicies.put(serviceKey, ServiceProbePolicy.of(serviceKey, write.enabled(),
                        write.probeType(), write.path(), write.port(), write.grpcService(), write.intervalMs(),
                        write.timeoutMs(), write.failureThreshold(), write.successThreshold(), proposedAtMs));
                return new Outcome(success(cpRev, resourceVersion), Collections.<CpServiceKey>emptySet());
            }
            default:
                return Outcome.failure("unsupported CP operation");
        }
    }

    /** 构造成功写结果：空响应体、当前 appliedIndex 与资源版本。 */
    private static CpWriteResult success(long cpRev, String resourceVersion) {
        return CpWriteResult.ok(new byte[0], cpRev, resourceVersion);
    }

    /** 构造带错误码的确定性失败结果（无受影响服务）。 */
    private static Outcome fail(ErrorCode code, String message) {
        return Outcome.of(CpWriteResult.failure(code, message), Collections.<CpServiceKey>emptySet());
    }

    /**
     * ACL 校验：未配置任何 ACL 时放行（兼容默认行为）；已配置 ACL 时按 {@link AclMatcher} 裁决。
     *
     * @param command     命令（提供 principal）
     * @param namespace   目标命名空间
     * @param serviceName 目标服务名（命名空间级操作传 {@code *}）
     * @param action      动作
     * @return 被拒绝时返回 PERMISSION_DENIED 失败结果；放行返回 null
     */
    private Outcome denyIfAclMissing(CpCommand command, String namespace, String serviceName, String action) {
        if (aclEntries.isEmpty()) {
            return null;
        }
        if (AclMatcher.isAllowed(aclEntries.values(), command.principal(), namespace, serviceName, action)) {
            return null;
        }
        return fail(ErrorCode.PERMISSION_DENIED, "ACL denied: principal=" + command.principal()
                + ", action=" + action + ", namespace=" + namespace + ", service=" + serviceName);
    }

    /** 命名空间未显式配置时默认启用；配置存在且 enabled=false 时拒绝新写入。 */
    private boolean namespaceEnabled(String namespace) {
        NamespaceConfig config = namespaces.get(namespace);
        return config == null || config.enabled();
    }

    /** 解析服务级配额：优先精确匹配，未命中回退命名空间通配 {@code *}。 */
    private QuotaPolicy resolveQuota(String namespace, String serviceName) {
        QuotaPolicy exact = quotaPolicies.get(QuotaPolicy.keyOf(namespace, serviceName));
        if (exact != null) {
            return exact;
        }
        return quotaPolicies.get(QuotaPolicy.keyOf(namespace, "*"));
    }

    /** 校验持久实例写入是否超出命名空间服务数或单服务实例数配额。 */
    private Outcome checkQuotaForPersistentInstance(CpServiceKey serviceKey, CpInstanceKey instanceKey) {
        QuotaPolicy quota = resolveQuota(serviceKey.namespace(), serviceKey.serviceName());
        if (quota == null) {
            return null;
        }
        // maxServices 统计逻辑服务名数量（同一服务不同 group/cluster 不重复占用服务数配额）。
        if (quota.maxServices() >= 0
                && !serviceNamesInNamespace(serviceKey.namespace()).contains(serviceKey.serviceName())
                && countServicesInNamespace(serviceKey.namespace()) >= quota.maxServices()) {
            return fail(ErrorCode.QUOTA_EXCEEDED, "namespace service quota exceeded: namespace="
                    + serviceKey.namespace() + ", maxServices=" + quota.maxServices());
        }
        if (quota.maxInstances() >= 0 && !persistentInstances.containsKey(instanceKey)
                && countPersistentInstances(serviceKey) >= quota.maxInstances()) {
            return fail(ErrorCode.QUOTA_EXCEEDED, "service instance quota exceeded: service="
                    + serviceKey + ", maxInstances=" + quota.maxInstances());
        }
        return null;
    }

    /** 校验服务策略写入是否会新增超出命名空间服务数配额的服务。 */
    private Outcome checkQuotaForServiceCreation(CpServiceKey serviceKey) {
        QuotaPolicy quota = resolveQuota(serviceKey.namespace(), serviceKey.serviceName());
        if (quota == null) {
            return null;
        }
        if (quota.maxServices() >= 0
                && !serviceNamesInNamespace(serviceKey.namespace()).contains(serviceKey.serviceName())
                && countServicesInNamespace(serviceKey.namespace()) >= quota.maxServices()) {
            return fail(ErrorCode.QUOTA_EXCEEDED, "namespace service quota exceeded: namespace="
                    + serviceKey.namespace() + ", maxServices=" + quota.maxServices());
        }
        return null;
    }

    /** 收集命名空间内当前既有逻辑服务名（按服务名去重，不含 group/cluster 维度）。 */
    private TreeSet<String> serviceNamesInNamespace(String namespace) {
        TreeSet<String> names = new TreeSet<String>();
        for (CpServiceKey serviceKey : existingServices()) {
            if (serviceKey.namespace().equals(namespace)) {
                names.add(serviceKey.serviceName());
            }
        }
        return names;
    }

    /** 统计命名空间内当前既有服务数量（按服务名去重）。 */
    private int countServicesInNamespace(String namespace) {
        return serviceNamesInNamespace(namespace).size();
    }

    /** 统计某服务下当前持久实例数量。 */
    private int countPersistentInstances(CpServiceKey serviceKey) {
        int count = 0;
        for (CpInstanceKey key : persistentInstances.keySet()) {
            if (key.serviceKey().equals(serviceKey)) {
                count++;
            }
        }
        return count;
    }

    /** 计算命名空间下所有既有服务（含持久实例或服务策略的服务键）。 */
    private Set<CpServiceKey> servicesInNamespace(String namespace) {
        TreeSet<CpServiceKey> result = new TreeSet<CpServiceKey>();
        for (CpServiceKey serviceKey : existingServices()) {
            if (serviceKey.namespace().equals(namespace)) {
                result.add(serviceKey);
            }
        }
        return result;
    }

    /** 计算配额策略覆盖的既有服务：服务级精确匹配，{@code *} 表示命名空间下全部既有服务。 */
    private Set<CpServiceKey> servicesCoveredByQuota(QuotaPolicy policy) {
        TreeSet<CpServiceKey> result = new TreeSet<CpServiceKey>();
        boolean wildcardService = "*".equals(policy.serviceName());
        for (CpServiceKey serviceKey : existingServices()) {
            if (!serviceKey.namespace().equals(policy.namespace())) {
                continue;
            }
            if (wildcardService || serviceKey.serviceName().equals(policy.serviceName())) {
                result.add(serviceKey);
            }
        }
        return result;
    }

    /** 汇总当前所有既有服务键：持久实例所属服务与服务策略所属服务的并集。 */
    private Set<CpServiceKey> existingServices() {
        TreeSet<CpServiceKey> result = new TreeSet<CpServiceKey>();
        for (CpInstanceKey key : persistentInstances.keySet()) {
            result.add(key.serviceKey());
        }
        result.addAll(servicePolicies.keySet());
        return result;
    }

    /** 一次 apply 的中间结果：业务结果 + 受影响服务集合。 */
    private static final class Outcome {
        /** 业务结果。 */
        private final CpWriteResult result;
        /** 受影响服务集合（有序只读）。 */
        private final Set<CpServiceKey> affectedServices;

        private Outcome(CpWriteResult result, Set<CpServiceKey> affectedServices) {
            this.result = result;
            this.affectedServices = affectedServices == null ? Collections.<CpServiceKey>emptySet()
                    : Collections.unmodifiableSet(new TreeSet<CpServiceKey>(affectedServices));
        }

        /** 构造任意结果与受影响服务集合的中间结果。 */
        static Outcome of(CpWriteResult result, Set<CpServiceKey> affectedServices) {
            return new Outcome(result, affectedServices);
        }

        /** 构造失败结果，无受影响服务。 */
        static Outcome failure(String message) {
            return new Outcome(CpWriteResult.failure(ErrorCode.INVALID_ARGUMENT, message),
                    Collections.<CpServiceKey>emptySet());
        }
    }
}
