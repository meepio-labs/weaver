package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.core.changelog.OriginChangeLog;
import com.meepio.middleware.weaver.ap.core.instance.RegisterOutcome;
import com.meepio.middleware.weaver.ap.core.listener.ServiceChangeListener;
import com.meepio.middleware.weaver.ap.core.session.IdGenerator;
import com.meepio.middleware.weaver.ap.core.session.SessionExpiry;
import com.meepio.middleware.weaver.ap.core.session.SessionTable;
import com.meepio.middleware.weaver.ap.core.session.UuidIdGenerator;
import com.meepio.middleware.weaver.ap.core.shard.ServiceApState;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.session.SessionState;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.foundation.hlc.Hlc;
import com.meepio.middleware.weaver.foundation.hlc.HlcClock;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * AP 侧应用门面：把会话、临时实例注册/注销、条件删除、健康 overlay、远端变更应用、
 * epoch 重置与内部快照捕获统一收口在一处，是 Discovery 节点单机 AP 状态机的入口。
 * <p>
 * 职责边界：
 * <ul>
 *   <li>会话生命周期与本地实例变更（写路径）；</li>
 *   <li>接收并应用来自其他源节点的变更事件（多节点同步读/回放路径）；</li>
 *   <li>按服务捕获 {@link InternalApSnapshot}（供集群同步 / bootstrap 使用，不直接下发 SDK）。</li>
 * </ul>
 * 本类把服务状态按 {@code ServiceKey} 拆到独立的 {@link ServiceApState} 中，
 * 不同的服务之间互不阻塞；同一服务内的状态变更由 ServiceApState 自身串行化。
 * 时钟与 ID 生成全部注入，禁止直接读系统时钟，保证测试可复现。
 */
public final class ApEngine {
    /** 本节点 ID，即本节点作为“源”的 sourceNodeId。 */
    private final String localSourceNodeId;
    /** 本节点启动 epoch，用于标识本节点产生的变更流纪元。 */
    private final long localEpoch;
    /** 全局配置（超时、保留窗口等）。 */
    private final RegistryConfig config;
    /** 注入的时钟，所有时间判定必须走它，禁止 System.currentTimeMillis。 */
    private final Clock clock;
    /** 可选指标注册表；null 表示不采集 AP 指标（单体测试/嵌入式场景）。 */
    private final MetricsRegistry metrics;
    /** 本节点专属 HLC 时钟，生成事件版本与删除 HLC。 */
    private final HlcClock hlcClock;
    /** 会话表（外层锁，认领会话后到锁外做分片操作）。 */
    private final SessionTable sessionTable;
    /** 服务键 → 该服务的 AP 状态分片，按需懒创建且并发安全。 */
    private final ConcurrentHashMap<ServiceKey, ServiceApState> services =
            new ConcurrentHashMap<ServiceKey, ServiceApState>();
    /**
     * 服务变更监听器列表：写少读多，使用 CopyOnWriteArrayList 保证通知路径无锁读取。
     * 监听器实现必须非阻塞且吞掉异常，不能影响 AP 写路径。
     */
    private final CopyOnWriteArrayList<ServiceChangeListener> changeListeners =
            new CopyOnWriteArrayList<ServiceChangeListener>();

    /**
     * 构造 AP 门面。
     *
     * @param localSourceNodeId 本节点 ID，不能为空
     * @param localEpoch        本节点 epoch，不能为负；重启时由上层保证单调变大
     * @param config            全局配置
     * @param clock             注入时钟
     * @param idGenerator       会话/token 生成器；为 null 时回退到 UUID 生成器
     */
    public ApEngine(String localSourceNodeId, long localEpoch, RegistryConfig config, Clock clock,
                    IdGenerator idGenerator) {
        this(localSourceNodeId, localEpoch, config, clock, idGenerator, null);
    }

    /**
     * 构造带指标注册表的 AP 门面：远端事件应用/收敛延迟/日志截断等指标写入共享注册表。
     *
     * @param localSourceNodeId 本节点 ID，不能为空
     * @param localEpoch        本节点 epoch，不能为负
     * @param config            全局配置，不能为空
     * @param clock             注入时钟，不能为空
     * @param idGenerator       会话/token 生成器；null 回退 UUID 生成器
     * @param metrics           节点级指标注册表，可为 null（不采集 AP 指标）
     */
    public ApEngine(String localSourceNodeId, long localEpoch, RegistryConfig config, Clock clock,
                    IdGenerator idGenerator, MetricsRegistry metrics) {
        if (localSourceNodeId == null || localSourceNodeId.isEmpty()) {
            throw new IllegalArgumentException("localSourceNodeId must not be empty");
        }
        if (localEpoch < 0L) {
            throw new IllegalArgumentException("localEpoch must be non-negative");
        }
        this.localSourceNodeId = localSourceNodeId;
        this.localEpoch = localEpoch;
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.metrics = metrics;
        this.hlcClock = new HlcClock(clock, localSourceNodeId);
        this.sessionTable = new SessionTable(localSourceNodeId, localEpoch, config,
                idGenerator == null ? UuidIdGenerator.INSTANCE : idGenerator);
    }

    /** 返回本节点作为源节点的 ID。 */
    public String localSourceNodeId() {
        return localSourceNodeId;
    }

    /** 返回本节点启动 epoch。 */
    public long localEpoch() {
        return localEpoch;
    }

    /** 返回全局配置。 */
    public RegistryConfig config() {
        return config;
    }

    /** 仅开启新会话（不涉及 resume），供测试或内部直接调用。 */
    public SessionInfo openSession() {
        return sessionTable.open(clock.currentTimeMillis());
    }

    /**
     * Hello / Resume 握手入口。
     * <p>
     * 语义：resume 成功则轮换 token 并返回旧会话（{@code resumed=true}）；
     * 任何 resume 失败（不存在、token 不符、宽限期已过、状态不对）都直接新建会话并返回
     * {@code resumed=false}，整体不抛错——协议不返回 SESSION_NOT_FOUND。
     */
    public HelloResult hello(String resumeSessionId, String resumeToken) {
        long now = clock.currentTimeMillis();
        SessionInfo resumed = sessionTable.resume(resumeSessionId, resumeToken, now);
        if (resumed != null) {
            return new HelloResult(resumed, true);
        }
        return new HelloResult(sessionTable.open(now), false);
    }

    /**
     * 批量注册临时实例：逐实例处理并返回明细结果。
     * <p>
     * 流程要点：
     * <ol>
     *   <li>前置校验会话仍为 ACTIVE；</li>
     *   <li>每个实例先绑定到会话（若会话并发关闭会抛 SESSION_EXPIRED）；</li>
     *   <li>委托对应服务的 {@link ServiceApState#register} 完成幂等判定、事件生成与 apRev 推进。</li>
     * </ol>
     * 批量注册允许部分实例幂等命中、部分实例产生新事件，明细结果用于 RegisterAck 逐条回执。
     */
    public List<RegisterOutcome> register(String sessionId, List<InstanceRegistration> registrations) {
        requireActiveSession(sessionId);
        List<RegisterOutcome> outcomes = new ArrayList<RegisterOutcome>(registrations.size());
        for (InstanceRegistration registration : registrations) {
            InstanceKey key = registration.instanceKey();
            if (!sessionTable.bind(sessionId, key)) {
                throw new RegistryException(ErrorCode.SESSION_EXPIRED, "session closed");
            }
            ServiceApState state = getOrCreateState(registration.serviceKey());
            RegisterOutcome outcome = state.register(sessionId, registration);
            outcomes.add(outcome);
        }
        return outcomes;
    }

    /** 单实例注册的便捷重载，等价于批量注册后取首条结果。 */
    public RegisterOutcome register(String sessionId, InstanceRegistration registration) {
        return register(sessionId, Collections.singletonList(registration)).get(0);
    }

    /**
     * 主动注销实例：委托服务状态做归属校验并生成墓碑，成功后解除会话绑定。
     *
     * @return 成功删除时返回生成的墓碑记录；服务不存在或条件不满足时返回 null
     */
    public InstanceRecord deregister(String sessionId, InstanceKey key) {
        requireSession(sessionId);
        ServiceApState state = services.get(key.serviceKey());
        if (state == null) {
            return null;
        }
        InstanceRecord tombstone = state.deregister(sessionId, key);
        if (tombstone != null) {
            sessionTable.unbind(sessionId, key);
        }
        return tombstone;
    }

    /**
     * 批量心跳。纯续租语义：不分配 seq、不写变更日志、不推进 apRev、不触发推送。
     * <p>
     * 处理步骤：
     * <ol>
     *   <li>刷新会话心跳时间；会话不活跃直接抛 SESSION_EXPIRED；</li>
     *   <li>逐个实例尝试刷新其本地租约时间（校验绑定会话仍归属该实例）；</li>
     *   <li>刷新失败的实例进入 missing 列表——表示服务端已不认为该 source 拥有它
     *       （被 TTL / 源驱逐 / 条件删除），SDK 必须重新注册。</li>
     * </ol>
     */
    public HeartbeatResult heartbeat(String sessionId, List<InstanceKey> keys) {
        long now = clock.currentTimeMillis();
        if (sessionTable.heartbeat(sessionId, now) == null) {
            throw new RegistryException(ErrorCode.SESSION_EXPIRED, "session not active");
        }
        List<InstanceKey> missing = new ArrayList<InstanceKey>();
        for (InstanceKey key : keys) {
            ServiceApState state = services.get(key.serviceKey());
            if (state == null || !state.touchLocalInstance(sessionId, key, now)) {
                missing.add(key);
            }
        }
        return new HeartbeatResult(missing);
    }

    /**
     * Fast path：会话对应的流正常或异常关闭时调用，将会话标记为 DISCONNECTED 并开启宽限期。
     * 同时生成一个断开 HLC，若宽限期结束后未重连，该 HLC 将用作条件删除的事件版本。
     */
    public void disconnectSession(String sessionId) {
        long now = clock.currentTimeMillis();
        Hlc disconnectHlc = hlcClock.next();
        sessionTable.markDisconnected(sessionId, now, disconnectHlc);
    }

    /** 使用注入时钟当前时间触发一次宽限期到期清理。 */
    public int expireDisconnectGrace() {
        return expireDisconnectGrace(clock.currentTimeMillis());
    }

    /** 在给定时间点认领并清理宽限期已到的会话，返回实际删除的实例数量。 */
    public int expireDisconnectGrace(long nowMs) {
        List<SessionExpiry> expiries = sessionTable.claimDueGrace(nowMs);
        return deleteExpired(expiries);
    }

    /**
     * Slow path：用注入时钟触发一次全局 TTL 兜底扫描。
     * 删除事件携带当前（扫描时刻）新 HLC，确保晚于任何历史元数据更新，避免条件删除被 LWW 跳过。
     */
    public int expireSessionTtl() {
        return expireSessionTtl(clock.currentTimeMillis());
    }

    /** 在给定时间点执行 TTL 兜底清理，返回实际删除的实例数量。 */
    public int expireSessionTtl(long nowMs) {
        List<SessionExpiry> expiries = sessionTable.claimDueTtl(nowMs, hlcClock.next());
        return deleteExpired(expiries);
    }

    /**
     * 本地健康探测结论写入（M1 仅提供服务端探测入口，真实探测调度在 M3）。
     * 只有健康状态发生翻转才会产生 HEALTH_STATUS 事件，稳定态重复探测不产生变更。
     *
     * @return true 表示发生了健康翻转并产生了变更事件
     */
    public boolean probeHealth(ServiceKey serviceKey, InstanceKey key, HealthStatus status) {
        return getOrCreateState(serviceKey).applyLocalHealth(key, status);
    }

    /**
     * 应用来自其他源节点的变更事件（集群同步链路入口），按 {@code (epoch, seq)} 与 LWW 校验，
     * 返回值告知调用方是否成功、是否重复、是否跳号需补拉、是否需要因新 epoch 重置。
     */
    public ApplyResult applyRemoteChange(ChangeEvent event) {
        ServiceApState state = getOrCreateState(event.instanceKey().serviceKey());
        return state.applyRemoteChange(event);
    }

    /**
     * 收到某个源节点的新 epoch 时，重置该源在指定服务下的全部状态（旧实例、旧 anchor 等），
     * 之后按新 epoch 的基线快照与实时流重新对齐。返回是否确实执行了重置。
     */
    public boolean resetSourceForNewEpoch(ServiceKey serviceKey, String sourceNodeId, long newEpoch) {
        return getOrCreateState(serviceKey).resetSourceForNewEpoch(sourceNodeId, newEpoch);
    }

    /** 透传源端日志截断水位，让本端推进 anchor 的 prunedThroughSeq 以清理本地墓碑。 */
    public boolean applyPrunedThroughSeq(ServiceKey serviceKey, String sourceNodeId, long epoch, long watermark) {
        return getOrCreateState(serviceKey).applyPrunedThroughSeq(sourceNodeId, epoch, watermark);
    }

    /**
     * 源下线驱逐：SWIM 判定源节点 DEAD 且宽限期到期后，把该源该 epoch 下的临时实例
     * 转为 {@code SOURCE_DOWN} 本地墓碑并失效其健康 overlay。
     * <p>
     * 该动作不写源变更日志、不分配 origin seq，只影响本地收敛视图；
     * 若源节点以更高 epoch 恢复，后续 source snapshot 对齐会自动替换并清除本地墓碑。
     *
     * @param serviceKey   服务键
     * @param sourceNodeId 被判定 DEAD 的源节点 ID
     * @param epoch        被驱逐的源 epoch
     * @return 本次生成的墓碑数量
     */
    public int evictSource(ServiceKey serviceKey, String sourceNodeId, long epoch) {
        ServiceApState state = services.get(serviceKey);
        if (state == null) {
            return 0;
        }
        return state.evictSource(sourceNodeId, epoch);
    }

    /**
     * 对本地持有状态的全部服务执行源下线驱逐，返回总共生成的墓碑数量。
     * <p>
     * 供 SWIM DEAD 驱逐任务调用，避免调用方逐个枚举 {@link #serviceKeys()} 时遗漏新建服务。
     *
     * @param sourceNodeId 被判定 DEAD 的源节点 ID
     * @param epoch        被驱逐的源 epoch
     * @return 所有服务合计驱逐数量
     */
    public int evictSourceEverywhere(String sourceNodeId, long epoch) {
        int total = 0;
        for (ServiceKey serviceKey : serviceKeys()) {
            total += evictSource(serviceKey, sourceNodeId, epoch);
        }
        return total;
    }

    /** 捕获指定服务的内部 AP 快照（O(1) 引用不可变视图，供集群同步，不直接下发 SDK）。 */
    public InternalApSnapshot captureInternalSnapshot(ServiceKey serviceKey) {
        return getOrCreateState(serviceKey).captureSnapshot();
    }

    /**
     * 捕获“仅含指定源节点贡献”的内部快照切片（用于按 source scope 的 epoch/bootstrap 对齐）。
     *
     * @param serviceKey   服务键
     * @param sourceNodeId 目标源节点 ID；null 表示整服务
     * @return 源维度内部快照
     */
    public InternalApSnapshot captureInternalSnapshotForSource(ServiceKey serviceKey, String sourceNodeId) {
        return getOrCreateState(serviceKey).captureSnapshotForSource(sourceNodeId);
    }

    /**
     * 安装单源范围的内部快照：只替换目标 source 的贡献，其他 source 与本地写入不受影响。
     *
     * @param serviceKey   服务键
     * @param sourceNodeId 目标源节点 ID
     * @param snapshot     对端返回的源范围内部快照
     * @return true 表示安装成功并推进 apRev
     */
    public boolean installSourceSnapshot(ServiceKey serviceKey, String sourceNodeId, InternalApSnapshot snapshot) {
        return getOrCreateState(serviceKey).installSourceSnapshot(sourceNodeId, snapshot);
    }

    /**
     * 安装整服务 bootstrap 内部快照：替换远端源贡献并保留本节点自身状态。
     *
     * @param serviceKey 服务键
     * @param snapshot   对端返回的整服务内部快照
     * @return true 表示安装成功并推进 apRev
     */
    public boolean installBootstrapSnapshot(ServiceKey serviceKey, InternalApSnapshot snapshot) {
        return getOrCreateState(serviceKey).installBootstrapSnapshot(snapshot);
    }

    /**
     * 返回本节点当前已创建（持有状态）的全部服务键集合，供摘要校验、日志截断、同步调度遍历。
     * 返回快照副本，调用方遍历期间新增/删除服务不会抛出并发修改异常。
     *
     * @return 服务键集合副本
     */
    public Set<ServiceKey> serviceKeys() {
        return new HashSet<ServiceKey>(services.keySet());
    }

    /** 查询实例当前记录（含墓碑），服务不存在或实例不存在返回 null。 */
    public InstanceRecord record(InstanceKey key) {
        ServiceApState state = services.get(key.serviceKey());
        return state == null ? null : state.record(key);
    }

    /** 查询实例收敛后的健康状态；服务或实例无记录时按默认 HEALTHY 返回。 */
    public HealthStatus resolveHealth(InstanceKey key) {
        ServiceApState state = services.get(key.serviceKey());
        return state == null ? HealthStatus.HEALTHY : state.resolveHealth(key);
    }

    /** 查询服务当前的 AP 本地版本号；服务未创建时返回 0。 */
    public long apRev(ServiceKey serviceKey) {
        ServiceApState state = services.get(serviceKey);
        return state == null ? 0L : state.apRev();
    }

    /** 查询指定源在某服务下的同步锚点；服务不存在返回 null。 */
    public SourceAnchor anchor(ServiceKey serviceKey, String sourceNodeId) {
        ServiceApState state = services.get(serviceKey);
        return state == null ? null : state.anchor(sourceNodeId);
    }

    /** 区间拉取本节点的源变更日志（供对端 Gap 补齐），委托给服务状态。 */
    public OriginChangeLog.PullResult pullOrigin(ServiceKey serviceKey, long fromExclusive, int maxCount) {
        return getOrCreateState(serviceKey).pullOrigin(fromExclusive, maxCount);
    }

    /** 触发指定服务的源变更日志截断，返回截断统计结果。 */
    public OriginChangeLog.PruneResult pruneOriginLog(ServiceKey serviceKey, long nowMs) {
        return getOrCreateState(serviceKey).pruneOriginLog(nowMs);
    }

    /** 查看指定服务的源变更日志对象（只读诊断/测试用途）。 */
    public OriginChangeLog originLogView(ServiceKey serviceKey) {
        return getOrCreateState(serviceKey).originLogView();
    }

    /** 查询会话快照，不存在返回 null。 */
    public SessionInfo session(String sessionId) {
        return sessionTable.get(sessionId);
    }

    /**
     * 返回当前全部会话的不可变快照（按 sessionId 排序），供管理面会话查询复用。
     *
     * <p>只读投影：不修改会话状态、不触达实例分片，管理请求线程可直接调用。</p>
     *
     * @return 会话信息列表副本（永不为 null）
     */
    public List<SessionInfo> sessions() {
        return sessionTable.sessionsSnapshot();
    }

    /**
     * 注册服务级 AP 变更监听器（供推送引擎等下游组件接入）。
     * <p>
     * 约定：监听器在服务分片锁内被同步调用，实现必须只做非阻塞的内存标记，
     * 不得执行 RPC、磁盘 IO、sleep 或等待其他锁；抛出异常会被引擎吞掉。
     *
     * @param listener 监听器，不能为空
     */
    public void addServiceChangeListener(ServiceChangeListener listener) {
        changeListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /**
     * 移除服务级 AP 变更监听器；不存在时静默忽略。
     *
     * @param listener 待移除监听器
     */
    public void removeServiceChangeListener(ServiceChangeListener listener) {
        changeListeners.remove(listener);
    }

    /**
     * 客户端显式 Close 帧语义：立即关闭会话并按 {@code CLIENT_CLOSE} 条件删除其名下全部临时实例。
     * <p>
     * 与普通流断开的差异：流断开只标记 DISCONNECTED 并进入宽限期，允许重连恢复；
     * 显式 Close 表示客户端主动放弃会话，立即生成墓碑并释放实例，不进入宽限期等待。
     * 会话不存在或已关闭时返回 0（幂等）。
     *
     * @param sessionId 要关闭的会话 ID
     * @return 实际删除并生成墓碑的实例数量
     */
    public int closeSession(String sessionId) {
        long now = clock.currentTimeMillis();
        Hlc closeHlc = hlcClock.next();
        SessionExpiry expiry = sessionTable.close(sessionId, closeHlc, DeleteReason.CLIENT_CLOSE);
        if (expiry == null) {
            return 0;
        }
        return deleteExpired(Collections.singletonList(expiry));
    }

    /**
     * 对一批已认领会话执行条件删除：逐个实例调用服务的条件删除逻辑，
     * 仅当删除真正成功（返回墓碑）才解除会话绑定并计数。
     */
    private int deleteExpired(List<SessionExpiry> expiries) {
        int deleted = 0;
        for (SessionExpiry expiry : expiries) {
            for (InstanceKey key : expiry.ownedKeys()) {
                ServiceApState state = services.get(key.serviceKey());
                if (state == null) {
                    continue;
                }
                InstanceRecord tombstone = state.deleteLocalConditionally(expiry.sessionId(),
                        expiry.sourceNodeId(), expiry.epoch(), key, expiry.deletionHlc(), expiry.deleteReason());
                if (tombstone != null) {
                    deleted++;
                    sessionTable.unbind(expiry.sessionId(), key);
                }
            }
        }
        return deleted;
    }

    /** 校验会话存在，否则抛 SESSION_NOT_FOUND（注销路径允许 DISCONNECTED 会话）。 */
    private SessionInfo requireSession(String sessionId) {
        SessionInfo info = sessionTable.get(sessionId);
        if (info == null) {
            throw new RegistryException(ErrorCode.SESSION_NOT_FOUND, "session not found");
        }
        return info;
    }

    /** 校验会话存在且为 ACTIVE，否则抛 SESSION_EXPIRED（注册/心跳路径要求在线会话）。 */
    private SessionInfo requireActiveSession(String sessionId) {
        SessionInfo info = requireSession(sessionId);
        if (info.state() != SessionState.ACTIVE) {
            throw new RegistryException(ErrorCode.SESSION_EXPIRED, "session not active");
        }
        return info;
    }

    /** 获取或原子创建服务状态分片，保证并发首次访问不会创建两份。 */
    private ServiceApState getOrCreateState(ServiceKey serviceKey) {
        Objects.requireNonNull(serviceKey, "serviceKey");
        ServiceApState existing = services.get(serviceKey);
        if (existing != null) {
            return existing;
        }
        ServiceApState created = new ServiceApState(serviceKey, localSourceNodeId, localEpoch, config, clock, hlcClock,
                this::notifyServiceChanged, metrics);
        ServiceApState raced = services.putIfAbsent(serviceKey, created);
        return raced == null ? created : raced;
    }

    /**
     * 向所有监听器广播服务视图变更，单个监听器抛异常或阻塞不影响其他监听器与 AP 写路径。
     * <p>
     * 本方法在服务分片同步方法内被调用，因此只做同步调用；依赖监听器自身的非阻塞契约。
     */
    private void notifyServiceChanged(ServiceKey serviceKey, long apRev) {
        for (ServiceChangeListener listener : changeListeners) {
            try {
                listener.onServiceChanged(serviceKey, apRev);
            } catch (RuntimeException ignored) {
                // 监听器故障隔离：推送/监控等下游异常绝不能反向影响 AP 状态变更结果。
            }
        }
    }
}
