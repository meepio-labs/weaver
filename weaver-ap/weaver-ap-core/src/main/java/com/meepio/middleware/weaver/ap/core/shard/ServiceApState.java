package com.meepio.middleware.weaver.ap.core.shard;

import com.meepio.middleware.weaver.ap.core.changelog.OriginChangeLog;
import com.meepio.middleware.weaver.ap.core.instance.RegisterOutcome;
import com.meepio.middleware.weaver.ap.core.api.ApplyResult;
import com.meepio.middleware.weaver.ap.core.listener.ServiceChangeListener;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.health.HealthConvergence;
import com.meepio.middleware.weaver.ap.model.health.HealthKey;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.foundation.collection.PersistentMap;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.hlc.Hlc;
import com.meepio.middleware.weaver.foundation.hlc.HlcClock;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 单个服务的 AP 状态分片：实例账本、健康 overlay、源变更日志、同步锚点、墓碑与 O(1) 快照指针。
 * <p>
 * 并发模型：本类所有变更方法都是 {@code synchronized}，即“同一服务内状态变更串行执行”，
 * 不同服务之间由各自的实例隔离、互不阻塞。这避免了细粒度锁的死锁风险，但也决定了
 * 单服务热点吞吐等于单分片串行上限（设计文档风险表已明确该权衡）。
 * <p>
 * 不可变快照：{@code records}/{@code health}/{@code anchors} 均使用 {@link PersistentMap}，
 * 每次变更产生新的不可变根节点，{@link #publishSnapshot()} 仅替换一个 volatile 引用，
 * 因此 {@link #captureSnapshot()} 是 O(1) 且不会在分片线程中拷贝实例表。
 */
public final class ServiceApState {
    /** 该分片对应的服务键。 */
    private final ServiceKey serviceKey;
    /** 本节点作为源节点的 ID（用于生成本节点事件和本节点 anchor）。 */
    private final String localSourceNodeId;
    /** 本节点 epoch。 */
    private final long localEpoch;
    /** 全局配置。 */
    private final RegistryConfig config;
    /** 注入时钟。 */
    private final Clock clock;
    /** 共享的 HLC 时钟，用于生成本节点事件版本并观察远端事件时钟。 */
    private final HlcClock hlcClock;
    /** 服务视图变更回调；每次 apRev 推进后同步通知，允许为 null（纯内部状态机场景）。 */
    private final ServiceChangeListener changeListener;
    /** 可选指标注册表；null 表示不采集 AP 指标。 */
    private final MetricsRegistry metrics;
    /** 本服务在本节点上的源变更日志，只包含本节点作为 source 产生的事件。 */
    private final OriginChangeLog originLog;
    /** 本地临时实例最近心跳时间（key → 毫秒），仅用于 TTL 兜底与诊断，不参与同步。 */
    private final Map<InstanceKey, Long> localInstanceHeartbeatMs = new HashMap<InstanceKey, Long>();

    /** 实例账本不可变视图（含墓碑），key 为实例键。 */
    private PersistentMap<InstanceKey, InstanceRecord> records = PersistentMap.empty();
    /** 健康 overlay 不可变视图，key 为 (实例, 探测节点)。 */
    private PersistentMap<HealthKey, HealthRecord> health = PersistentMap.empty();
    /** 各源节点同步锚点不可变视图，sourceNodeId → anchor。 */
    private PersistentMap<String, SourceAnchor> anchors;
    /** 本节点作为 source 已分配的最大 seq。 */
    private long lastSeq;
    /** 服务级 AP 本地版本：仅当本服务 AP 状态真正变化时递增。 */
    private long apRev;
    /** 最近一次发布的内部 AP 快照；读路径直接 volatile 读，无需加锁。 */
    private volatile InternalApSnapshot snapshot;

    /** 构造服务状态分片，初始化日志、本节点 anchor 并发布首帧空快照。 */
    public ServiceApState(ServiceKey serviceKey, String localSourceNodeId, long localEpoch,
                          RegistryConfig config, Clock clock, HlcClock hlcClock,
                          ServiceChangeListener changeListener) {
        this(serviceKey, localSourceNodeId, localEpoch, config, clock, hlcClock, changeListener, null);
    }

    /**
     * 构造带指标注册表的服务状态分片。
     *
     * @param serviceKey      服务键，不能为空
     * @param localSourceNodeId 本节点源 ID，不能为空
     * @param localEpoch      本节点 AP epoch
     * @param config          全局配置，不能为空
     * @param clock           注入时钟，不能为空
     * @param hlcClock        HLC 时钟，不能为空
     * @param changeListener  服务变更监听器，可为 null
     * @param metrics         节点级指标注册表，可为 null（不采集 AP 指标）
     */
    public ServiceApState(ServiceKey serviceKey, String localSourceNodeId, long localEpoch,
                          RegistryConfig config, Clock clock, HlcClock hlcClock,
                          ServiceChangeListener changeListener, MetricsRegistry metrics) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.localSourceNodeId = Objects.requireNonNull(localSourceNodeId, "localSourceNodeId");
        this.localEpoch = localEpoch;
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.hlcClock = Objects.requireNonNull(hlcClock, "hlcClock");
        this.changeListener = changeListener;
        this.metrics = metrics;
        this.originLog = new OriginChangeLog(localSourceNodeId, localEpoch, serviceKey, config);
        this.anchors = PersistentMap.<String, SourceAnchor>empty()
                .put(localSourceNodeId, new SourceAnchor(localSourceNodeId, localEpoch, 0L, 0L));
        publishSnapshot();
    }

    /** 返回服务键。 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** 返回当前服务级 AP 版本（需与分片锁互斥读取，保证读到一致值）。 */
    public synchronized long apRev() {
        return apRev;
    }

    /**
     * O(1) 捕获当前内部 AP 快照：直接返回已发布的不可变快照引用，
     * 不做任何实例表拷贝，也不会阻塞分片线程。
     */
    public InternalApSnapshot captureSnapshot() {
        return snapshot;
    }

    /**
     * 捕获“仅包含指定源节点贡献”的内部快照切片，供 {@code (source, service)} 维度的
     * epoch 通告后基线对齐、Gap 升级快照对齐使用。
     * <p>
     * 做法：先 O(1) 读取当前已发布的不可变快照，再在快照之上按源过滤（不触碰分片锁、
     * 不复制可变状态）；返回对象仍是完整的 {@link InternalApSnapshot} 类型，但只含该 source
     * 的实例记录、健康 overlay 与该 source 自己的 anchor。
     *
     * @param sourceNodeId 目标源节点 ID；为 null 时等价于返回整服务快照
     * @return 源维度过滤后的不可变内部快照
     */
    public InternalApSnapshot captureSnapshotForSource(String sourceNodeId) {
        InternalApSnapshot base = snapshot;
        if (sourceNodeId == null) {
            return base;
        }
        PersistentMap<InstanceKey, InstanceRecord> filteredRecords = PersistentMap.empty();
        for (Map.Entry<InstanceKey, InstanceRecord> entry : base.records().entries()) {
            if (entry.getValue().sourceNodeId().equals(sourceNodeId)) {
                filteredRecords = filteredRecords.put(entry.getKey(), entry.getValue());
            }
        }
        PersistentMap<HealthKey, HealthRecord> filteredHealth = PersistentMap.empty();
        for (Map.Entry<HealthKey, HealthRecord> entry : base.health().entries()) {
            if (entry.getValue().healthSourceNodeId().equals(sourceNodeId)) {
                filteredHealth = filteredHealth.put(entry.getKey(), entry.getValue());
            }
        }
        PersistentMap<String, SourceAnchor> filteredAnchors = PersistentMap.empty();
        SourceAnchor anchor = base.anchors().get(sourceNodeId);
        if (anchor != null) {
            filteredAnchors = filteredAnchors.put(sourceNodeId, anchor);
        }
        return new InternalApSnapshot(serviceKey, base.apRev(), filteredRecords, filteredHealth,
                filteredAnchors, base.capturedAtMs());
    }

    /**
     * 安装单源范围的内部快照：仅替换 {@code sourceNodeId} 在服务内的贡献（实例记录、
     * 健康 overlay 与 anchor），其他源（包括本节点）的数据与 anchor 完全不动。
     * <p>
     * 安全校验：
     * <ul>
     *   <li>快照 serviceKey 必须与本分片一致，防止跨服务误装；</li>
     *   <li>禁止用快照覆盖本节点自己的 source（本地写入权威在本地）；</li>
     *   <li>快照必须携带目标 source 的 anchor，安装后 anchor 即该快照锚点；</li>
     *   <li>若本地记录的该 source epoch 已大于快照 anchor 的 epoch（对方快照过期），
     *       拒绝安装，避免新 epoch 的旧数据复活。</li>
     * </ul>
     * 安装成功后 apRev 递增，并触发服务视图变更通知。
     *
     * @param sourceNodeId 目标源节点 ID
     * @param incoming     源范围内部快照（来自对端 FetchInternalSnapshot）
     * @return true 表示已安装（并推进 apRev）；false 表示被校验拒绝
     */
    public synchronized boolean installSourceSnapshot(String sourceNodeId, InternalApSnapshot incoming) {
        Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        Objects.requireNonNull(incoming, "incoming");
        if (!serviceKey.equals(incoming.serviceKey())) {
            return false;
        }
        if (sourceNodeId.equals(localSourceNodeId)) {
            return false;
        }
        SourceAnchor incomingAnchor = incoming.anchors().get(sourceNodeId);
        if (incomingAnchor == null) {
            return false;
        }
        SourceAnchor currentAnchor = anchors.get(sourceNodeId);
        if (currentAnchor != null && incomingAnchor.epoch() < currentAnchor.epoch()) {
            return false;
        }
        // 先移除该 source 的旧记录与旧健康 overlay，再写入快照切片中的该 source 记录。
        records = removeSourceRecords(records, sourceNodeId);
        health = removeSourceHealth(health, sourceNodeId);
        for (Map.Entry<InstanceKey, InstanceRecord> entry : incoming.records().entries()) {
            if (entry.getValue().sourceNodeId().equals(sourceNodeId)) {
                records = records.put(entry.getKey(), entry.getValue());
            }
        }
        for (Map.Entry<HealthKey, HealthRecord> entry : incoming.health().entries()) {
            if (entry.getValue().healthSourceNodeId().equals(sourceNodeId)) {
                health = health.put(entry.getKey(), entry.getValue());
            }
        }
        anchors = anchors.put(sourceNodeId, incomingAnchor);
        apRev++;
        publishSnapshot();
        notifyChanged();
        return true;
    }

    /**
     * 安装整服务 bootstrap 内部快照：替换所有远端源贡献，但严格保留本节点自身的记录、
     * 健康 overlay 与本地 anchor（本地写入权威不来自对端快照）。
     * <p>
     * epoch 防回退：对每个远端源，若本地已记录的 anchor epoch 大于快照 anchor epoch，
     * 则保留本地该源的记录与 anchor，忽略快照中的旧 epoch 切片。
     *
     * @param incoming 对端返回的整服务内部快照
     * @return true 表示已安装；false 表示 serviceKey 不匹配
     */
    public synchronized boolean installBootstrapSnapshot(InternalApSnapshot incoming) {
        Objects.requireNonNull(incoming, "incoming");
        if (!serviceKey.equals(incoming.serviceKey())) {
            return false;
        }
        // 收集需要保留的本地数据：本地 source 始终保留，远端 source 仅在本地 epoch 更新时保留。
        PersistentMap<InstanceKey, InstanceRecord> nextRecords = PersistentMap.empty();
        PersistentMap<HealthKey, HealthRecord> nextHealth = PersistentMap.empty();
        PersistentMap<String, SourceAnchor> nextAnchors = PersistentMap.empty();
        for (Map.Entry<String, SourceAnchor> entry : anchors.entries()) {
            String source = entry.getKey();
            SourceAnchor incomingAnchor = incoming.anchors().get(source);
            if (source.equals(localSourceNodeId) || incomingAnchor == null
                    || entry.getValue().epoch() > incomingAnchor.epoch()) {
                nextAnchors = nextAnchors.put(source, entry.getValue());
            }
        }
        for (Map.Entry<InstanceKey, InstanceRecord> entry : records.entries()) {
            String source = entry.getValue().sourceNodeId();
            SourceAnchor kept = nextAnchors.get(source);
            if (kept != null && kept.epoch() == entry.getValue().epoch()) {
                nextRecords = nextRecords.put(entry.getKey(), entry.getValue());
            }
        }
        for (Map.Entry<HealthKey, HealthRecord> entry : health.entries()) {
            String source = entry.getValue().healthSourceNodeId();
            SourceAnchor kept = nextAnchors.get(source);
            if (kept != null && kept.epoch() == entry.getValue().probeEpoch()) {
                nextHealth = nextHealth.put(entry.getKey(), entry.getValue());
            }
        }
        // 合入快照中的远端源 anchor（不覆盖本节点 anchor，也不回退已知 epoch）。
        for (Map.Entry<String, SourceAnchor> entry : incoming.anchors().entries()) {
            String source = entry.getKey();
            if (source.equals(localSourceNodeId)) {
                continue;
            }
            SourceAnchor existing = nextAnchors.get(source);
            if (existing == null || entry.getValue().epoch() >= existing.epoch()) {
                nextAnchors = nextAnchors.put(source, entry.getValue());
            }
        }
        // 合入快照中的远端实例记录：只接受 epoch 与最终 anchor 一致、且非本地源的切片。
        for (Map.Entry<InstanceKey, InstanceRecord> entry : incoming.records().entries()) {
            InstanceRecord record = entry.getValue();
            if (record.sourceNodeId().equals(localSourceNodeId)) {
                continue;
            }
            SourceAnchor accepted = nextAnchors.get(record.sourceNodeId());
            if (accepted != null && accepted.epoch() == record.epoch()) {
                nextRecords = nextRecords.put(entry.getKey(), record);
            }
        }
        // 合入快照中的远端健康 overlay：同样按 epoch 对齐过滤。
        for (Map.Entry<HealthKey, HealthRecord> entry : incoming.health().entries()) {
            HealthRecord record = entry.getValue();
            if (record.healthSourceNodeId().equals(localSourceNodeId)) {
                continue;
            }
            SourceAnchor accepted = nextAnchors.get(record.healthSourceNodeId());
            if (accepted != null && accepted.epoch() == record.probeEpoch()) {
                nextHealth = nextHealth.put(entry.getKey(), record);
            }
        }
        records = nextRecords;
        health = nextHealth;
        anchors = nextAnchors;
        apRev++;
        publishSnapshot();
        notifyChanged();
        return true;
    }

    /** 查询实例当前记录（含墓碑）；不存在返回 null。 */
    public synchronized InstanceRecord record(InstanceKey key) {
        return records.get(key);
    }

    /** 查询指定源在本服务下的同步锚点；不存在返回 null。 */
    public synchronized SourceAnchor anchor(String sourceNodeId) {
        return anchors.get(sourceNodeId);
    }

    /** 按 (实例, 探测节点) 查询单条健康 overlay 记录。 */
    public synchronized HealthRecord healthRecord(HealthKey key) {
        return health.get(key);
    }

    /** 将某实例的全部健康记录按 HLC 收敛为单一状态，无记录时默认 HEALTHY。 */
    public synchronized HealthStatus resolveHealth(InstanceKey key) {
        return resolveHealthFrom(health, key);
    }

    /**
     * 本地注册入口，处理三种结果：幂等命中 / 元数据更新 / 新注册。心跳永远不会走到这里。
     * <p>
     * 判定逻辑：
     * <ol>
     *   <li>校验注册请求的服务键与本分片一致，否则非法参数；</li>
     *   <li>判断“同归属”：已有记录未删除、源节点/epoch/sessionId 全部一致；</li>
     *   <li>同归属且内容完全相同 → 幂等命中，不分配 seq、不产生事件；</li>
     *   <li>同归属但内容变化 → 生成 METADATA_UPDATE 事件并更新记录；</li>
     *   <li>其他情况（新实例、重归属、覆盖旧墓碑）→ 生成 REGISTER 事件，instanceId 由
     *       source+epoch+seq 拼接保证唯一。</li>
     * </ol>
     * 每次真实变更都会推进 lastSeq、写入源日志、更新 anchor 与 apRev，并重新发布快照。
     */
    public synchronized RegisterOutcome register(String sessionId, InstanceRegistration registration) {
        Objects.requireNonNull(sessionId, "sessionId");
        Objects.requireNonNull(registration, "registration");
        if (!registration.serviceKey().equals(serviceKey)) {
            throw new IllegalArgumentException("registration service mismatch");
        }
        InstanceKey key = registration.instanceKey();
        InstanceRecord existing = records.get(key);
        boolean sameOwner = existing != null && !existing.deleted()
                && existing.sourceNodeId().equals(localSourceNodeId)
                && existing.epoch() == localEpoch
                && existing.sessionId().equals(sessionId);
        if (sameOwner && existing.sameContent(registration)) {
            return RegisterOutcome.idempotent(existing);
        }

        long seq = ++lastSeq;
        Hlc hlc = hlcClock.next();
        EventVersion version = EventVersion.from(hlc, false);
        InstanceRecord next;
        ChangeType type;
        if (sameOwner) {
            next = existing.metadataUpdated(seq, version, registration);
            type = ChangeType.METADATA_UPDATE;
        } else {
            String instanceId = localSourceNodeId + ":" + localEpoch + ":" + seq;
            next = InstanceRecord.registered(key, instanceId, localSourceNodeId, localEpoch, seq, sessionId,
                    registration, version, hlc.physicalMs());
            type = ChangeType.REGISTER;
        }
        ChangeEvent event = ChangeEvent.forRecord(localSourceNodeId, localEpoch, seq, type, next);
        applyLocalRecordEvent(event, next);
        return sameOwner ? RegisterOutcome.metadataUpdated(next) : RegisterOutcome.registered(next);
    }

    /** 主动注销：生成 CLIENT_DEREGISTER 原因的条件删除（内部仍校验归属与事件版本）。 */
    public synchronized InstanceRecord deregister(String sessionId, InstanceKey key) {
        Hlc hlc = hlcClock.next();
        return deleteLocalConditionally(sessionId, localSourceNodeId, localEpoch, key, hlc,
                DeleteReason.CLIENT_DEREGISTER);
    }

    /**
     * 条件删除：宽限期到期、TTL 过期与主动注销共用的核心删除逻辑。
     * <p>
     * 必须同时满足四个条件才真正删除并生成墓碑，否则返回 null：
     * <ol>
     *   <li>记录存在且尚未是墓碑；</li>
     *   <li>删除目标归属本节点（期望 source 与 epoch 与本节点一致）；</li>
     *   <li>记录仍归属给定 sessionId、本节点、本 epoch（防止误删同端点新会话的注册）；</li>
     *   <li>删除 HLC 不低于记录当前事件版本（{@code current <= deleteBase}），
     *       否则说明有更新的元数据写入，本删除已过期，跳过。</li>
     * </ol>
     * 成功时分配新 seq，构造墓碑（事件版本带 deleted 标记位），写入源日志并移除心跳记录。
     */
    public synchronized InstanceRecord deleteLocalConditionally(String sessionId, String expectedSource,
                                                                 long expectedEpoch, InstanceKey key,
                                                                 Hlc deletionHlc, DeleteReason reason) {
        InstanceRecord current = records.get(key);
        if (current == null || current.deleted()) {
            return null;
        }
        if (!localSourceNodeId.equals(expectedSource) || expectedEpoch != localEpoch) {
            return null;
        }
        if (!current.sourceNodeId().equals(localSourceNodeId) || current.epoch() != localEpoch
                || !current.sessionId().equals(sessionId)) {
            return null;
        }
        EventVersion deleteBase = EventVersion.from(deletionHlc, false);
        if (current.eventVersion().compareTo(deleteBase) > 0) {
            return null;
        }
        long seq = ++lastSeq;
        EventVersion tombstoneVersion = EventVersion.from(deletionHlc, true);
        InstanceRecord tombstone = current.asTombstone(seq, tombstoneVersion, reason);
        ChangeEvent event = ChangeEvent.forRecord(localSourceNodeId, localEpoch, seq,
                ChangeType.DEREGISTER, tombstone);
        applyLocalRecordEvent(event, tombstone);
        localInstanceHeartbeatMs.remove(key);
        return tombstone;
    }

    /**
     * 纯本地心跳簿记：只刷新本地实例的心跳时间，不分配 seq、不写日志、不推进 apRev、不推送。
     * 同时校验记录仍归属给定会话/本节点/本 epoch，不满足说明实例已不归该会话所有，返回 false。
     */
    public synchronized boolean touchLocalInstance(String sessionId, InstanceKey key, long nowMs) {
        InstanceRecord current = records.get(key);
        if (current == null || current.deleted() || !current.sourceNodeId().equals(localSourceNodeId)
                || current.epoch() != localEpoch || !current.sessionId().equals(sessionId)) {
            return false;
        }
        localInstanceHeartbeatMs.put(key, nowMs);
        return true;
    }

    /** 查询本地实例最近心跳时间；没有记录返回 null。 */
    public synchronized Long lastLocalHeartbeatMs(InstanceKey key) {
        return localInstanceHeartbeatMs.get(key);
    }

    /**
     * 本地探测健康翻转：只有 HEALTHY 与 UNHEALTHY 之间的真实翻转才分配 seq 并产生 HEALTH_STATUS 事件。
     * <p>
     * 判定关键：比较对象是本探测节点自己产出的 overlay（{@code health.get(key, localSourceNodeId)}），
     * 而不是全局收敛结果——否则远端探测节点的结论会干扰本地翻转判定，导致漏发或误发事件。
     * 本地尚无记录时视为 HEALTHY 基线。UNKNOWN 不允许作为本地翻转目标。
     *
     * @return true 表示发生翻转并生成了事件
     */
    public synchronized boolean applyLocalHealth(InstanceKey key, HealthStatus status) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(status, "status");
        if (status == HealthStatus.UNKNOWN) {
            throw new IllegalArgumentException("local probe flip must be HEALTHY or UNHEALTHY");
        }
        // 与删除并发保护：实例已有墓碑记录（已注销/已过期/已下线）时丢弃探测结果，
        // 避免为已删除实例写回健康 overlay；CP-only 持久实例在 AP 账本中可能无记录（record == null），
        // 该场景仍允许写入健康 overlay，由调度器通过 CP 投影确认实例存在性。
        InstanceRecord current = records.get(key);
        if (current != null && current.deleted()) {
            return false;
        }
        HealthRecord local = health.get(HealthKey.of(key, localSourceNodeId));
        HealthStatus before = local == null ? HealthStatus.HEALTHY : local.status();
        if (before == status) {
            return false;
        }
        long seq = ++lastSeq;
        Hlc hlc = hlcClock.next();
        HealthRecord healthRecord = HealthRecord.of(key, localSourceNodeId, status, hlc, localEpoch, seq);
        ChangeEvent event = ChangeEvent.forHealth(localSourceNodeId, localEpoch, seq, healthRecord);
        originLog.append(event);
        health = health.put(HealthKey.of(key, localSourceNodeId), healthRecord);
        finishLocalMutation(hlc.physicalMs());
        return true;
    }

    /**
     * 应用一条远端源变更事件，是集群同步的核心校验路径。
     * <p>
     * 校验顺序严格固定：
     * <ol>
     *   <li>anchor 不存在时以事件的 epoch 为基线创建临时 anchor（appliedSeq=0）；</li>
     *   <li>事件 epoch 大于 anchor → NEW_EPOCH_REQUIRED（调用方需 resetSourceForNewEpoch 并拉快照）；</li>
     *   <li>事件 epoch 小于 anchor → OLD_EPOCH（旧流残留，丢弃）；</li>
     *   <li>seq 不大于已应用位 → DUPLICATE_SEQ（幂等回放，丢弃）；</li>
     *   <li>seq 不等于 applied+1 → GAP_DETECTED（调用方进入缓冲 + 区间补齐）；</li>
     *   <li>顺序合法后，先观察事件 HLC 更新本地逻辑时钟，再按类型应用：</li>
     *       <ul>
     *         <li>健康事件：同 (实例, 探测节点) 比较 HLC + tie-break，更新则写入，否则 IGNORED_LWW；</li>
     *         <li>实例事件：比较事件版本，更新则写入（含墓碑），否则 IGNORED_LWW；</li>
     *       </ul>
     *   </li>
     * </ol>
     * 注意：即使被 LWW 忽略，anchor 仍推进（事件已处理），只有真正改变状态才推进 apRev。
     */
    public synchronized ApplyResult applyRemoteChange(ChangeEvent event) {
        Objects.requireNonNull(event, "event");
        String source = event.sourceNodeId();
        SourceAnchor anchor = anchors.get(source);
        if (anchor == null) {
            anchor = new SourceAnchor(source, event.epoch(), 0L, 0L);
        }
        if (event.epoch() > anchor.epoch()) {
            return ApplyResult.NEW_EPOCH_REQUIRED;
        }
        if (event.epoch() < anchor.epoch()) {
            return ApplyResult.OLD_EPOCH;
        }
        if (event.seq() <= anchor.appliedSeq()) {
            return ApplyResult.DUPLICATE_SEQ;
        }
        if (event.seq() != anchor.appliedSeq() + 1L) {
            return ApplyResult.GAP_DETECTED;
        }

        observeEventHlc(event);
        boolean stateChanged = false;
        ApplyResult result = ApplyResult.APPLIED;
        if (event.changeType() == ChangeType.HEALTH_STATUS) {
            HealthRecord incoming = event.health();
            if (incoming == null) {
                return ApplyResult.IGNORED_LWW;
            }
            HealthKey hk = HealthKey.of(incoming.instanceKey(), incoming.healthSourceNodeId());
            HealthRecord existing = health.get(hk);
            if (existing == null || HealthConvergence.compare(incoming, existing) > 0) {
                health = health.put(hk, incoming);
                stateChanged = true;
            } else {
                result = ApplyResult.IGNORED_LWW;
            }
        } else {
            InstanceRecord incoming = event.record();
            if (incoming == null) {
                return ApplyResult.IGNORED_LWW;
            }
            InstanceRecord current = records.get(incoming.key());
            if (current == null || incoming.eventVersion().compareTo(current.eventVersion()) > 0) {
                records = records.put(incoming.key(), incoming);
                stateChanged = true;
            } else {
                result = ApplyResult.IGNORED_LWW;
            }
        }
        anchors = anchors.put(source, anchor.applied(event.epoch(), event.seq()));
        if (stateChanged) {
            apRev++;
            publishSnapshot();
            notifyChanged();
        } else {
            publishSnapshot();
        }
        if (metrics != null && result == ApplyResult.APPLIED) {
            // 仅统计正常实时变更应用路径；快照安装/缺口修复延迟由独立路径统计。
            metrics.increment(MetricNames.AP_REMOTE_APPLY_TOTAL);
            long latencyMs = Math.max(0L, clock.currentTimeMillis() - event.createdAtMs());
            metrics.counter(MetricNames.AP_CONVERGENCE_LATENCY).add(latencyMs);
        }
        return result;
    }

    /**
     * 收到某个源节点的新 epoch：按 source scope 清空该源在旧 epoch 下的全部实例记录与健康 overlay，
     * 并把 anchor 重置为 {@code (newEpoch, 0)}。调用方随后拉取该源的内部快照作为基线。
     * <p>
     * 防回退：若传入 newEpoch 不大于已有 anchor 的 epoch，直接返回 false 不做任何改动。
     * 清理范围仅限该 sourceNodeId，不会影响其他源的实例。
     *
     * @return 始终为 true（epoch 合法推进并完成了重置）
     */
    public synchronized boolean resetSourceForNewEpoch(String sourceNodeId, long newEpoch) {
        SourceAnchor anchor = anchors.get(sourceNodeId);
        if (anchor != null && newEpoch <= anchor.epoch()) {
            return false;
        }
        boolean changed = false;
        List<InstanceKey> removeRecords = new ArrayList<InstanceKey>();
        for (Map.Entry<InstanceKey, InstanceRecord> entry : records.entries()) {
            if (entry.getValue().sourceNodeId().equals(sourceNodeId)) {
                removeRecords.add(entry.getKey());
            }
        }
        for (InstanceKey key : removeRecords) {
            records = records.remove(key);
            changed = true;
        }
        List<HealthKey> removeHealth = new ArrayList<HealthKey>();
        for (Map.Entry<HealthKey, HealthRecord> entry : health.entries()) {
            if (entry.getValue().healthSourceNodeId().equals(sourceNodeId)) {
                removeHealth.add(entry.getKey());
            }
        }
        for (HealthKey key : removeHealth) {
            health = health.remove(key);
            changed = true;
        }
        anchors = anchors.put(sourceNodeId, new SourceAnchor(sourceNodeId, newEpoch, 0L, 0L));
        if (sourceNodeId.equals(localSourceNodeId)) {
            localInstanceHeartbeatMs.clear();
        }
        if (changed) {
            apRev++;
            publishSnapshot();
            notifyChanged();
        } else {
            publishSnapshot();
        }
        return true;
    }

    /**
     * 接收端墓碑 GC 闭环：根据源端下发的日志截断水位清理本地墓碑。
     * <p>
     * 校验点：anchor 存在且 epoch 匹配；水位必须严格大于当前 prunedThroughSeq（幂等/防回退）；
     * 清理只移除“本端记录的墓碑中、归属该源该 epoch 且 seq ≤ 水位”的条目，
     * 避免只靠源端截断日志而接收端永久保留多余墓碑、反复摘要不一致。
     */
    public synchronized boolean applyPrunedThroughSeq(String sourceNodeId, long epoch, long watermark) {
        SourceAnchor anchor = anchors.get(sourceNodeId);
        if (anchor == null || anchor.epoch() != epoch) {
            return false;
        }
        if (watermark <= anchor.prunedThroughSeq()) {
            return false;
        }
        SourceAnchor updated = anchor.prunedThrough(watermark);
        anchors = anchors.put(sourceNodeId, updated);
        int beforeSize = records.size();
        records = removeTombstonesUpTo(records, sourceNodeId, epoch, watermark);
        int removed = beforeSize - records.size();
        if (metrics != null && removed > 0) {
            metrics.counter(MetricNames.AP_TOMBSTONE_GC_TOTAL).add(removed);
        }
        publishSnapshot();
        return true;
    }

    /**
     * 源下线驱逐（SWIM DEAD 且宽限期到期后调用）：把指定源在指定 epoch 下的临时实例
     * 转成 {@link DeleteReason#SOURCE_DOWN} 的本地墓碑，同时失效该源产出的健康 overlay。
     * <p>
     * 关键语义（严格对齐设计文档 §5 与源驱逐边界）：
     * <ul>
     *   <li><b>只驱逐临时实例</b>：持久实例归 CP 权威管理，即使源节点死亡也不能由 AP 驱逐；</li>
     *   <li><b>不写源日志、不分配 origin seq</b>：这是本地收敛动作，不是源事件，
     *       因此墓碑沿用原记录的 seq，只把 LWW 版本推进为本节点 HLC + 墓碑标记，
     *       保证覆盖旧活记录且不需要改动源 anchor 的 appliedSeq；</li>
     *   <li><b>严格匹配 epoch</b>：只清理与指定 epoch 相同的记录，避免误删该 source 新 epoch 的实例；</li>
     *   <li><b>epoch 回退保护</b>：若本地 anchor 已推进到更大 epoch，直接拒绝本次驱逐；</li>
     *   <li><b>可恢复</b>：后续 source snapshot 对齐时 {@code installSourceSnapshot} 会整源替换
     *       记录与健康 overlay，本地 SOURCE_DOWN 墓碑随之清除，恢复后的实例自动回到视图。</li>
     * </ul>
     *
     * @param sourceNodeId 被判定 DEAD 的源节点 ID
     * @param epoch        被驱逐的源 epoch
     * @return 本次新生成的墓碑数量（无变化返回 0）
     */
    public synchronized int evictSource(String sourceNodeId, long epoch) {
        if (sourceNodeId == null || sourceNodeId.isEmpty()) {
            return 0;
        }
        // epoch 防回退：本地已记录更大 epoch 说明源已经重启，旧 epoch 的驱逐不再适用。
        SourceAnchor anchor = anchors.get(sourceNodeId);
        if (anchor != null && anchor.epoch() > epoch) {
            return 0;
        }
        List<InstanceKey> targets = new ArrayList<InstanceKey>();
        for (Map.Entry<InstanceKey, InstanceRecord> entry : records.entries()) {
            InstanceRecord record = entry.getValue();
            if (record.deleted()) {
                continue;
            }
            if (!record.sourceNodeId().equals(sourceNodeId) || record.epoch() != epoch) {
                continue;
            }
            if (record.durability() != com.meepio.middleware.weaver.ap.model.instance.Durability.EPHEMERAL) {
                continue;
            }
            targets.add(entry.getKey());
        }
        int evicted = 0;
        for (InstanceKey key : targets) {
            InstanceRecord current = records.get(key);
            if (current == null || current.deleted()) {
                continue;
            }
            // 使用本节点 HLC + 墓碑位构造新版本，确保 LWW 胜过原活记录且不依赖源节点时钟继续前进。
            Hlc deleteHlc = hlcClock.next();
            EventVersion tombstoneVersion = EventVersion.from(deleteHlc, true);
            // 沿用原记录 seq：不分配 origin seq，也不写 origin log，仅作为本地收敛墓碑。
            InstanceRecord tombstone = current.asTombstone(current.seq(), tombstoneVersion,
                    DeleteReason.SOURCE_DOWN);
            records = records.put(key, tombstone);
            localInstanceHeartbeatMs.remove(key);
            evicted++;
        }
        // 探测节点死亡后，它产出的健康 overlay 必须同步失效，否则 UNHEALTHY 结论会被永久保留。
        boolean healthChanged = removeSourceHealthInPlace(sourceNodeId, epoch);
        if (evicted > 0 || healthChanged) {
            apRev++;
            publishSnapshot();
            notifyChanged();
        }
        return evicted;
    }

    /** 就地移除指定源、指定 epoch 产出的健康 overlay，返回是否发生变更。 */
    private boolean removeSourceHealthInPlace(String sourceNodeId, long epoch) {
        List<HealthKey> removeHealth = new ArrayList<HealthKey>();
        for (Map.Entry<HealthKey, HealthRecord> entry : health.entries()) {
            HealthRecord record = entry.getValue();
            if (record.healthSourceNodeId().equals(sourceNodeId) && record.probeEpoch() == epoch) {
                removeHealth.add(entry.getKey());
            }
        }
        for (HealthKey key : removeHealth) {
            health = health.remove(key);
        }
        return !removeHealth.isEmpty();
    }

    /**
     * 周期性或显式触发本节点源日志截断；墓碑跟随日志生命周期同步清理：
     * 清理本地墓碑、推进本节点 anchor 的 prunedThroughSeq，并重新发布快照。
     */
    public synchronized OriginChangeLog.PruneResult pruneOriginLog(long nowMs) {
        OriginChangeLog.PruneResult result = originLog.prune(nowMs);
        if (result.trimmed()) {
            removeLocalTombstones(result.prunedThroughSeq());
            SourceAnchor anchor = anchors.get(localSourceNodeId);
            if (anchor != null) {
                anchors = anchors.put(localSourceNodeId, anchor.prunedThrough(result.prunedThroughSeq()));
            }
            publishSnapshot();
        }
        return result;
    }

    /** 区间拉取本节点源变更日志（供对端 Gap 补齐）。 */
    public synchronized OriginChangeLog.PullResult pullOrigin(long fromExclusive, int maxCount) {
        return originLog.pull(fromExclusive, maxCount);
    }

    /** 返回本节点源变更日志视图（只读诊断/测试用途）。 */
    public synchronized OriginChangeLog originLogView() {
        return originLog;
    }

    /** 本地记录类事件统一提交：写源日志 → 更新账本 → 收尾推进 anchor/apRev 并发布快照。 */
    private void applyLocalRecordEvent(ChangeEvent event, InstanceRecord next) {
        originLog.append(event);
        records = records.put(next.key(), next);
        finishLocalMutation(event.eventVersion().physicalMs());
    }

    /**
     * 本地变更收尾：根据本次事件时间触发日志截断与本地墓碑清理，
     * 更新本节点 anchor 为最新 (lastSeq, prunedThroughSeq)，推进 apRev 并发布新快照。
     */
    private void finishLocalMutation(long nowMs) {
        OriginChangeLog.PruneResult prune = originLog.prune(nowMs);
        if (prune.trimmed() && metrics != null) {
            metrics.increment(MetricNames.AP_CHANGE_LOG_TRIM_TOTAL);
        }
        removeLocalTombstones(originLog.prunedThroughSeq());
        anchors = anchors.put(localSourceNodeId, new SourceAnchor(localSourceNodeId, localEpoch, lastSeq,
                originLog.prunedThroughSeq()));
        apRev++;
        publishSnapshot();
        notifyChanged();
    }

    /** 用给定水位清理本节点产生的本地墓碑。 */
    private void removeLocalTombstones(long watermark) {
        records = removeTombstonesUpTo(records, localSourceNodeId, localEpoch, watermark);
    }

    /** 返回移除指定 source 全部实例记录（含墓碑）后的新不可变映射，不改动入参。 */
    private static PersistentMap<InstanceKey, InstanceRecord> removeSourceRecords(
            PersistentMap<InstanceKey, InstanceRecord> source, String sourceNodeId) {
        PersistentMap<InstanceKey, InstanceRecord> result = source;
        List<InstanceKey> toRemove = new ArrayList<InstanceKey>();
        for (Map.Entry<InstanceKey, InstanceRecord> entry : source.entries()) {
            if (entry.getValue().sourceNodeId().equals(sourceNodeId)) {
                toRemove.add(entry.getKey());
            }
        }
        for (InstanceKey key : toRemove) {
            result = result.remove(key);
        }
        return result;
    }

    /** 返回移除指定探测节点全部健康 overlay 后的新不可变映射，不改动入参。 */
    private static PersistentMap<HealthKey, HealthRecord> removeSourceHealth(
            PersistentMap<HealthKey, HealthRecord> source, String sourceNodeId) {
        PersistentMap<HealthKey, HealthRecord> result = source;
        List<HealthKey> toRemove = new ArrayList<HealthKey>();
        for (Map.Entry<HealthKey, HealthRecord> entry : source.entries()) {
            if (entry.getValue().healthSourceNodeId().equals(sourceNodeId)) {
                toRemove.add(entry.getKey());
            }
        }
        for (HealthKey key : toRemove) {
            result = result.remove(key);
        }
        return result;
    }

    /**
     * 从账本中移除满足条件的墓碑：必须同时满足 deleted、归属指定 source、epoch 匹配且 seq ≤ 水位。
     * 返回新的不可变 map（不修改入参）。
     */
    private PersistentMap<InstanceKey, InstanceRecord> removeTombstonesUpTo(
            PersistentMap<InstanceKey, InstanceRecord> source, String sourceNodeId, long epoch, long watermark) {
        PersistentMap<InstanceKey, InstanceRecord> result = source;
        List<InstanceKey> toRemove = new ArrayList<InstanceKey>();
        for (Map.Entry<InstanceKey, InstanceRecord> entry : source.entries()) {
            InstanceRecord record = entry.getValue();
            if (record.deleted() && record.sourceNodeId().equals(sourceNodeId)
                    && record.epoch() == epoch && record.seq() <= watermark) {
                toRemove.add(entry.getKey());
            }
        }
        for (InstanceKey key : toRemove) {
            result = result.remove(key);
        }
        return result;
    }

    /** 应用远端事件前先用其 HLC 观察本地 HLC 时钟，保证后续本地生成的版本晚于已见证据。 */
    private void observeEventHlc(ChangeEvent event) {
        if (event.health() != null) {
            hlcClock.observe(event.health().eventVersion());
        } else if (event.record() != null) {
            hlcClock.observe(event.record().eventVersion().toHlc());
        } else {
            hlcClock.observe(event.eventVersion().toHlc());
        }
    }

    /** 从健康 overlay 视图中收集某实例所有记录并交给统一收敛逻辑裁决。 */
    private HealthStatus resolveHealthFrom(PersistentMap<HealthKey, HealthRecord> source, InstanceKey key) {
        List<HealthRecord> relevant = new ArrayList<HealthRecord>();
        for (Map.Entry<HealthKey, HealthRecord> entry : source.entries()) {
            if (entry.getValue().instanceKey().equals(key)) {
                relevant.add(entry.getValue());
            }
        }
        return HealthConvergence.resolve(relevant, HealthStatus.HEALTHY);
    }

    /** 发布新快照：仅替换 volatile 引用，内容全部是不可变 map，因此天然线程安全。 */
    private void publishSnapshot() {
        snapshot = new InternalApSnapshot(serviceKey, apRev, records, health, anchors, clock.currentTimeMillis());
    }

    /**
     * 通知下游服务视图已变化；回调异常一律吞掉，保证推送/监控故障不影响 AP 写路径。
     * 监听器契约要求非阻塞，这里只做同步调用，不引入异步线程或锁等待。
     */
    private void notifyChanged() {
        if (changeListener == null) {
            return;
        }
        try {
            changeListener.onServiceChanged(serviceKey, apRev);
        } catch (RuntimeException ignored) {
            // 故障隔离：忽略监听器异常，状态机结果与 apRev 已经生效。
        }
    }
}
