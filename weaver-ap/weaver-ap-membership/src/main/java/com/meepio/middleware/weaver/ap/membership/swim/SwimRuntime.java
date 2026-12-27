package com.meepio.middleware.weaver.ap.membership.swim;

import com.meepio.middleware.weaver.ap.membership.member.MemberRecord;
import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.Clock;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * SWIM 成员运行时：在 {@link MemberStateMerger} 纯裁决逻辑之上，实现探测、怀疑、死亡、
 * 驱逐排期、反驳取消与 Gossip 反熵的完整状态机（设计文档 §5.1 / §5.2）。
 * <p>
 * 关键不变量（实现时必须守住，单测重点覆盖）：
 * <ul>
 *   <li><b>SUSPECT 不驱逐</b>：直接 + 间接探测均失败只标记 SUSPECT 并通知状态变化，
 *       绝不调用 {@link SwimListener#onSourceDead} / {@link SwimListener#onSourceEvictionDue}，
 *       也不触碰 AP 引擎实例与 anchor；</li>
 *   <li><b>DEAD 才进入驱逐链路</b>：SUSPECT 持续满 {@code swimSuspectTimeoutMs}（默认 3s）
 *       才升级 DEAD，通知 {@code onSourceDead}，并在 {@code sourceEvictionGraceMs}（默认 3s）
 *       宽限期到期后再次校验仍为 DEAD 才通知 {@code onSourceEvictionDue}；</li>
 *   <li><b>反驳取消驱逐</b>：宽限期排期中收到更高 {@code (upEpoch, incarnation)} 的 ALIVE 证据，
 *       必须真正取消待执行驱逐任务（清空排期），并通知 {@code onSourceRecovered}；</li>
 *   <li><b>同代次严重度</b>：同一 {@code (upEpoch, incarnation)} 下 {@code DEAD > SUSPECT > ALIVE}，
 *       普通 ALIVE 无法擦除怀疑/死亡证据，节点恢复必须靠自己递增 {@code incarnation} 反驳；</li>
 *   <li><b>DEAD 谣言保留窗口</b>：DEAD 证据只在 {@code swimDeadGossipWindowMs}（默认 6s）内继续
 *       gossip 与接受，超窗的陈旧 DEAD 证据丢弃，避免陈旧证据复活；</li>
 *   <li><b>与 AP epoch 隔离</b>：SWIM 的 {@code upEpoch / incarnation} 与 AP 变更流 {@code epoch}
 *       完全独立，反驳只递增 {@code incarnation}，绝不触发 AP 新 epoch 清理或快照对齐。</li>
 * </ul>
 * 线程模型：所有成员表读写在本实例 monitor 内串行执行；{@link MembershipTransport} 的 RPC
 * 调用（直接探测、间接探测）一律在锁外执行，避免网络超时阻塞 gossip 合并与状态查询。
 * 监听器回调在锁内同步调用，实现方必须遵守非阻塞契约（只做内存标记/指标/异步投递），
 * 不得再次重入本运行时避免死锁。
 */
public final class SwimRuntime {
    /** 本节点 ID。 */
    private final String localNodeId;
    /** 本节点对外暴露的主机地址；允许在监听端口由内核分配时于启动完成后回填。 */
    private String localHost;
    /** 本节点成员端口；允许在 {@code port=0} 绑定完成后由 {@link #updateLocalEndpoint} 回填真实端口。 */
    private int localPort;
    /** 本节点当前 AP 变更流 epoch（只用于成员信息展示与 epoch 通告兜底，不参与 SWIM 裁决）。 */
    private final long localApEpoch;
    /** 本节点 SWIM upEpoch：进程每次重启应递增，用于覆盖旧的成员代次记录。 */
    private final long localUpEpoch;
    /** 冻结的 SWIM 时间参数：SUSPECT 超时与 DEAD 谣言传播窗口。 */
    private final SwimTimings timings;
    /** 间接探测使用的代理节点数量 K（默认 2）。 */
    private final int indirectK;
    /** 每次 gossip 选择的对等目标数量上限（fanout，默认 3）。 */
    private final int fanout;
    /** DEAD 宽限驱逐窗口（默认 3s）：DEAD 判定后等待多久才真正触发源下线驱逐。 */
    private final long evictionGraceMs;
    /** 成员探测与 gossip 传输端口。 */
    private final MembershipTransport transport;
    /** 成员状态变化监听器集合（允许在运行期注册多个观察者）。 */
    private final List<SwimListener> listeners;
    /** 注入时钟，所有时间判定必须走它。 */
    private final Clock clock;
    /** 成员表：按 nodeId 索引，LinkedHashMap 保证诊断与 gossip 输出顺序稳定。 */
    private final Map<String, MemberEntry> members = new LinkedHashMap<String, MemberEntry>();
    /** 本节点当前 incarnation，收到关于自己的 SUSPECT/DEAD 证据时递增用于反驳。 */
    private long localIncarnation;
    /** 探测目标轮转游标，保证每个非 DEAD 成员都能被公平探测。 */
    private int probeCursor;
    /** gossip 目标轮转游标，保证 fanout 覆盖所有存活对等节点。 */
    private int gossipCursor;

    /**
     * 构造 SWIM 成员运行时。
     *
     * @param localNodeId 本节点 ID，不能为空
     * @param localHost   本节点主机地址，不能为空
     * @param localPort   本节点成员端口
     * @param localApEpoch 本节点 AP epoch，不能为负
     * @param localUpEpoch 本节点 SWIM upEpoch，不能为负
     * @param config      全局配置，提供 SWIM 时间/并发/驱逐宽限期参数
     * @param transport   成员传输实现，不能为空
     * @param listener    初始监听器，允许为 null
     * @param clock       注入时钟，不能为空
     */
    public SwimRuntime(String localNodeId, String localHost, int localPort, long localApEpoch,
                       long localUpEpoch, RegistryConfig config, MembershipTransport transport,
                       SwimListener listener, Clock clock) {
        if (localNodeId == null || localNodeId.isEmpty()) {
            throw new IllegalArgumentException("localNodeId must not be empty");
        }
        if (localHost == null) {
            throw new IllegalArgumentException("localHost must not be null");
        }
        if (localApEpoch < 0L || localUpEpoch < 0L) {
            throw new IllegalArgumentException("epoch must be non-negative");
        }
        Objects.requireNonNull(config, "config");
        this.localNodeId = localNodeId;
        this.localHost = localHost;
        this.localPort = localPort;
        this.localApEpoch = localApEpoch;
        this.localUpEpoch = localUpEpoch;
        this.timings = new SwimTimings(config.swimSuspectTimeoutMs(), config.swimDeadGossipWindowMs());
        this.indirectK = config.swimIndirectK();
        this.fanout = config.swimFanout();
        this.evictionGraceMs = config.sourceEvictionGraceMs();
        this.transport = Objects.requireNonNull(transport, "transport");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.listeners = new CopyOnWriteArrayList<SwimListener>();
        if (listener != null) {
            this.listeners.add(listener);
        }
    }

    /** 注册额外的成员变化监听器（诊断、指标、AP 源生命周期驱动）。 */
    public void addListener(SwimListener listener) {
        if (listener != null) {
            listeners.add(listener);
        }
    }

    /** 移除监听器；不存在时静默忽略。 */
    public void removeListener(SwimListener listener) {
        listeners.remove(listener);
    }

    /**
     * 返回本节点当前成员状态（ALIVE + 最新 incarnation），用于 Gossip 帧的 sender 字段。
     *
     * @return 不可变本节点状态
     */
    public synchronized MemberState localState() {
        return localStateLocked(clock.currentTimeMillis());
    }

    /** 在已持有本实例 monitor 的前提下构造本节点状态。 */
    private MemberState localStateLocked(long nowMs) {
        return new MemberState(localNodeId, localHost, localPort, localUpEpoch, localIncarnation,
                MemberStatus.ALIVE, nowMs, localApEpoch);
    }

    /**
     * 回填本节点实际监听地址与端口（用于 {@code port=0} 由内核分配端口的场景）。
     * <p>
     * 必须在服务真正绑定端口之后、开始对外 gossip 之前调用。本方法只修改后续
     * {@code localState()} / Gossip 中广播的本节点元信息，不修改成员代次与状态，
     * 也不会触发任何成员状态迁移；端口非法时拒绝更新并保留原值。
     *
     * @param host 实际监听地址；null 或空串时保持原值
     * @param port 实际监听端口，必须大于 0
     */
    public synchronized void updateLocalEndpoint(String host, int port) {
        if (host != null && !host.trim().isEmpty()) {
            this.localHost = host;
        }
        if (port > 0) {
            this.localPort = port;
        }
    }

    /**
     * 加入一个种子成员（启动引导用）。种子状态按 SWIM 裁决规则合并，不会覆盖更新代次的本地记录。
     *
     * @param seed  种子成员状态
     * @param nowMs 当前时刻（毫秒）
     * @return true 表示成员表发生了变化
     */
    public synchronized boolean addSeed(MemberState seed, long nowMs) {
        Objects.requireNonNull(seed, "seed");
        if (localNodeId.equals(seed.nodeId())) {
            return false;
        }
        return applyIncomingLocked(seed, nowMs).changed;
    }

    /** 查询指定节点的成员状态；不存在返回 null。 */
    public synchronized MemberState member(String nodeId) {
        MemberEntry entry = members.get(nodeId);
        return entry == null ? null : entry.state;
    }

    /** 返回当前所有成员状态快照（不含本节点），诊断与测试用。 */
    public synchronized List<MemberState> membersSnapshot() {
        List<MemberState> result = new ArrayList<MemberState>(members.size());
        for (MemberEntry entry : members.values()) {
            result.add(entry.state);
        }
        return Collections.unmodifiableList(result);
    }

    /**
     * 构造当前可广播的 Gossip 消息（成员向量反熵载荷）：
     * <ul>
     *   <li>sender 为本节点最新状态；</li>
     *   <li>ALIVE / SUSPECT 成员全部携带；</li>
     *   <li>DEAD 成员只在 DEAD 谣言传播保留窗口内携带，窗口到期后不再主动传播该死讯，
     *       本地成员表仍保留 DEAD 状态直到更高代次重新加入；</li>
     *   <li>{@code sentAtMs} 写入当前时刻，接收方据此丢弃超窗的陈旧 DEAD 证据。</li>
     * </ul>
     *
     * @param nowMs 当前时刻（毫秒）
     * @return 不可变 Gossip 消息
     */
    public synchronized GossipMessage gossipMessage(long nowMs) {
        List<MemberState> states = new ArrayList<MemberState>(members.size());
        for (MemberEntry entry : members.values()) {
            if (entry.state.status() == MemberStatus.DEAD && !isDeadEvidenceFreshLocked(entry, nowMs)) {
                // DEAD 谣言传播窗口已过：不再主动扩散该死讯，避免陈旧证据干扰其他节点。
                continue;
            }
            states.add(entry.state);
        }
        return new GossipMessage(localStateLocked(nowMs), states, nowMs);
    }

    /**
     * 选择本轮 Gossip 推送目标（fanout 上限），只选非 DEAD 成员并轮转保证公平覆盖。
     *
     * @param nowMs 当前时刻（毫秒）
     * @return 目标节点 ID 列表（不可修改，可能为空）
     */
    public synchronized List<String> selectGossipTargets(long nowMs) {
        List<String> candidates = new ArrayList<String>();
        for (MemberEntry entry : members.values()) {
            if (entry.state.status() != MemberStatus.DEAD) {
                candidates.add(entry.state.nodeId());
            }
        }
        if (candidates.isEmpty()) {
            return Collections.emptyList();
        }
        int size = candidates.size();
        int count = Math.min(fanout, size);
        int start = Math.floorMod(gossipCursor, size);
        List<String> targets = new ArrayList<String>(count);
        for (int i = 0; i < count; i++) {
            targets.add(candidates.get((start + i) % size));
        }
        // 每次整体平移 fanout，避免长期只 gossip 给同一批对端导致反熵覆盖不均。
        gossipCursor = (start + count) % size;
        return Collections.unmodifiableList(targets);
    }

    /**
     * 处理一次来自对端的 Gossip 消息：先检查是否包含关于本节点的 SUSPECT/DEAD 证据并触发
     * incarnation 反驳，再逐成员按 {@link MemberStateMerger} 裁决合并，维护怀疑/死亡计时器、
     * 取消待执行驱逐并派发监听器事件。
     *
     * @param message     对端 Gossip 消息，不能为空
     * @param receivedAtMs 接收时刻（毫秒），作为本地状态机计时基准
     * @return 本次合并结果摘要（变更数、是否反驳自己、是否取消驱逐）
     */
    public synchronized GossipOutcome handleGossip(GossipMessage message, long receivedAtMs) {
        Objects.requireNonNull(message, "message");
        List<MemberState> incoming = new ArrayList<MemberState>(1 + message.members().size());
        if (message.sender() != null) {
            incoming.add(message.sender());
        }
        incoming.addAll(message.members());
        // 步骤 1：如果消息里有人说自己 SUSPECT/DEAD，立即递增 incarnation 反驳（标准 SWIM 自愈语义）。
        boolean selfRefuted = refuteSelfIfNeededLocked(incoming);
        // 步骤 2：陈旧 DEAD 证据判定：发送时间超过 DEAD 谣言传播窗口的消息，其中 DEAD 条目全部丢弃。
        // 注意只丢弃 DEAD 证据；ALIVE / SUSPECT 没有死亡谣言窗口限制。
        boolean staleDeadEvidence = message.sentAtMs() > 0L
                && receivedAtMs - message.sentAtMs() > timings.deadGossipWindowMs();
        int changed = 0;
        boolean evictionCanceled = false;
        for (MemberState state : incoming) {
            if (localNodeId.equals(state.nodeId())) {
                // 本节点状态以本地 incarnation 为准，不能被他人的自我描述覆盖。
                continue;
            }
            if (staleDeadEvidence && state.status() == MemberStatus.DEAD) {
                continue;
            }
            ApplyOutcome outcome = applyIncomingLocked(state, receivedAtMs);
            if (outcome.changed) {
                changed++;
            }
            if (outcome.evictionCanceled) {
                evictionCanceled = true;
            }
        }
        return new GossipOutcome(changed, selfRefuted, evictionCanceled);
    }

    /**
     * 判断 Gossip 载荷中是否包含针对本节点的 SUSPECT/DEAD 证据；若是，则把本地 incarnation
     * 抬升到证据代次之上并保持 ALIVE。这里只递增 incarnation，绝不修改 upEpoch 或 AP epoch。
     *
     * @return true 表示本节点发生了反驳（incarnation 已递增）
     */
    private boolean refuteSelfIfNeededLocked(List<MemberState> incoming) {
        long maxEvidenceIncarnation = localIncarnation;
        boolean refute = false;
        for (MemberState state : incoming) {
            if (!localNodeId.equals(state.nodeId())) {
                continue;
            }
            if (state.status() == MemberStatus.ALIVE) {
                continue;
            }
            // 只有与本节点同 upEpoch 且代次不低于本地当前 incarnation 的怀疑/死亡证据才构成本地需要反驳的证据；
            // 更低代次的陈旧证据直接忽略，不会推动本节点无意义地抬高 incarnation。
            if (state.upEpoch() == localUpEpoch && state.incarnation() >= localIncarnation) {
                refute = true;
                if (state.incarnation() > maxEvidenceIncarnation) {
                    maxEvidenceIncarnation = state.incarnation();
                }
            }
        }
        if (refute) {
            // 标准 SWIM：被怀疑/判死的节点通过递增 incarnation 发布新的 ALIVE 证据覆盖同代次较严重证据。
            localIncarnation = maxEvidenceIncarnation + 1L;
        }
        return refute;
    }

    /**
     * 合并一条成员状态并推进本地计时器/监听器。返回本次是否发生状态变化及是否取消了驱逐排期。
     */
    private ApplyOutcome applyIncomingLocked(MemberState incoming, long nowMs) {
        MemberEntry entry = members.get(incoming.nodeId());
        if (entry == null) {
            // 首次发现的成员：直接入表并按状态初始化计时器。
            entry = new MemberEntry(incoming);
            initTimersForStatusLocked(entry, incoming.status(), nowMs);
            members.put(incoming.nodeId(), entry);
            notifyStatusChangedLocked(incoming, null);
            if (incoming.status() == MemberStatus.DEAD) {
                notifySourceDeadLocked(incoming);
            }
            return new ApplyOutcome(true, false);
        }
        MemberRecord currentRecord = entry.state.toRecord();
        MemberRecord incomingRecord = incoming.toRecord();
        MemberRecord winner = MemberStateMerger.merge(currentRecord, incomingRecord);
        boolean evictionCanceled = MemberStateMerger.cancelsScheduledEviction(currentRecord, incomingRecord);
        if (winner == currentRecord) {
            // 当前记录胜出：如果 incoming 是同代次同状态但携带更新的 AP epoch，则只刷新元信息，不算状态变更。
            if (incoming.apEpoch() > entry.state.apEpoch()) {
                entry.state = new MemberState(entry.state.nodeId(), entry.state.host(), entry.state.port(),
                        entry.state.upEpoch(), entry.state.incarnation(), entry.state.status(),
                        incoming.lastUpdateMs(), incoming.apEpoch());
                return new ApplyOutcome(true, false);
            }
            return new ApplyOutcome(false, false);
        }
        // incoming 胜出：记录旧状态并替换成员状态（保留并使用 incoming 的元信息）。
        MemberStatus previous = entry.state.status();
        MemberStatus next = winner.status();
        entry.state = incoming;
        boolean changed = previous != next;
        if (next == MemberStatus.DEAD && previous != MemberStatus.DEAD) {
            // DEAD 判定：进入驱逐宽限期排期，同时通知 onSourceDead（尚未驱逐）。
            entry.suspectSinceMs = 0L;
            entry.deadAtMs = nowMs;
            entry.evictionDueAtMs = nowMs + evictionGraceMs;
            entry.evictionFired = false;
        } else if (next == MemberStatus.SUSPECT && previous != MemberStatus.SUSPECT) {
            // 进入怀疑：记录怀疑起点，供 tick 判定 3s 后升级 DEAD；此时不驱逐、不清理 anchor。
            entry.suspectSinceMs = nowMs;
            entry.deadAtMs = 0L;
            entry.evictionDueAtMs = 0L;
            entry.evictionFired = false;
        } else if (next == MemberStatus.ALIVE) {
            // 恢复 ALIVE：清空怀疑/死亡/驱逐排期，真正取消待执行驱逐任务。
            entry.suspectSinceMs = 0L;
            entry.deadAtMs = 0L;
            entry.evictionDueAtMs = 0L;
            entry.evictionFired = false;
        }
        if (changed) {
            notifyStatusChangedLocked(entry.state, previous);
        }
        if (previous != MemberStatus.DEAD && next == MemberStatus.DEAD) {
            notifySourceDeadLocked(entry.state);
        }
        if (previous == MemberStatus.DEAD && next == MemberStatus.ALIVE) {
            // 只有真正取消驱逐排期（或驱逐已完成后的恢复）才触发恢复通知，用于上层做基线快照对齐。
            notifySourceRecoveredLocked(entry.state);
        }
        return new ApplyOutcome(changed, evictionCanceled);
    }

    /** 初始化新成员的计时器字段。 */
    private void initTimersForStatusLocked(MemberEntry entry, MemberStatus status, long nowMs) {
        entry.suspectSinceMs = status == MemberStatus.SUSPECT ? nowMs : 0L;
        entry.deadAtMs = status == MemberStatus.DEAD ? nowMs : 0L;
        entry.evictionDueAtMs = status == MemberStatus.DEAD ? nowMs + evictionGraceMs : 0L;
        entry.evictionFired = false;
    }

    /**
     * 执行一次 SWIM 探测周期：轮转选择一个非 DEAD 目标，先直接 ping；失败则最多通过
     * {@code swimIndirectK} 个其它 ALIVE 成员执行间接探测，任一成功即视为存活；
     * 全部失败才标记 SUSPECT（只标记，不驱逐）。
     * <p>
     * 网络调用全部在锁外执行；状态合并回到锁内完成，保证并发安全。
     *
     * @param nowMs 当前时刻（毫秒）
     * @return 本次探测结论
     */
    public ProbeOutcome probeOnce(long nowMs) {
        MemberState target;
        List<String> proxies;
        synchronized (this) {
            target = nextProbeTargetLocked();
            if (target == null) {
                return ProbeOutcome.NO_PEER;
            }
            proxies = selectProxyCandidatesLocked(target.nodeId());
        }
        // 直接探测：失败不立即判定，仍需走间接探测。
        PingResult direct = safePing(target, false, null);
        if (direct != null && direct.success()) {
            synchronized (this) {
                applyProbeAliveLocked(target, direct, nowMs);
            }
            return ProbeOutcome.PROBED_ALIVE;
        }
        // 间接探测：请求最多 K 个其它 ALIVE 成员代发 ping，任一成功即视为目标存活。
        for (String proxyNodeId : proxies) {
            PingResult indirect = safePing(target, true, proxyNodeId);
            if (indirect != null && indirect.success()) {
                synchronized (this) {
                    applyProbeAliveLocked(target, indirect, nowMs);
                }
                return ProbeOutcome.INDIRECT_ALIVE;
            }
        }
        // 直接 + 间接全部失败：标记 SUSPECT。SUSPECT 仅更新成员状态并通知状态变化，
        // 不触发 onSourceDead/onSourceEvictionDue，也不触碰 AP 实例、anchor 或驱逐排期。
        synchronized (this) {
            markSuspectLocked(target.nodeId(), nowMs);
        }
        return ProbeOutcome.MARKED_SUSPECT;
    }

    /** 直接或间接探测调用统一异常保护：传输实现抛异常视为探测失败，不能拖垮调度线程。 */
    private PingResult safePing(MemberState target, boolean indirect, String proxyNodeId) {
        try {
            if (indirect) {
                return transport.pingVia(proxyNodeId, target.nodeId(), target.host(), target.port(), localNodeId);
            }
            return transport.ping(target.nodeId(), target.host(), target.port(), false, localNodeId);
        } catch (RuntimeException e) {
            return PingResult.failure(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    /** 将探测成功的 ALIVE 证据合并进成员表（同代次不会擦除 SUSPECT/DEAD，仍由反驳机制恢复）。 */
    private void applyProbeAliveLocked(MemberState target, PingResult result, long nowMs) {
        MemberEntry existing = members.get(target.nodeId());
        long upEpoch = result.upEpoch() > 0L ? result.upEpoch()
                : (existing == null ? target.upEpoch() : existing.state.upEpoch());
        long incarnation = (result.upEpoch() > 0L || result.incarnation() > 0L) ? result.incarnation()
                : (existing == null ? target.incarnation() : existing.state.incarnation());
        String host = existing == null ? target.host() : existing.state.host();
        long apEpoch = existing == null ? target.apEpoch() : existing.state.apEpoch();
        MemberState evidence = new MemberState(target.nodeId(), host, target.port(), upEpoch, incarnation,
                MemberStatus.ALIVE, nowMs, apEpoch);
        applyIncomingLocked(evidence, nowMs);
    }

    /** 选择下一个探测目标（非 DEAD 成员轮转）；没有对等节点时返回 null。 */
    private MemberState nextProbeTargetLocked() {
        List<MemberEntry> candidates = new ArrayList<MemberEntry>();
        for (MemberEntry entry : members.values()) {
            if (entry.state.status() != MemberStatus.DEAD) {
                candidates.add(entry);
            }
        }
        if (candidates.isEmpty()) {
            return null;
        }
        int index = Math.floorMod(probeCursor, candidates.size());
        probeCursor = (index + 1) % candidates.size();
        return candidates.get(index).state;
    }

    /** 选择最多 K 个间接探测代理（排除目标自己，只选 ALIVE 成员），按轮转顺序保证公平。 */
    private List<String> selectProxyCandidatesLocked(String targetNodeId) {
        List<String> proxies = new ArrayList<String>();
        if (indirectK <= 0) {
            return proxies;
        }
        List<MemberEntry> alive = new ArrayList<MemberEntry>();
        for (MemberEntry entry : members.values()) {
            if (!targetNodeId.equals(entry.state.nodeId()) && entry.state.status() == MemberStatus.ALIVE) {
                alive.add(entry);
            }
        }
        if (alive.isEmpty()) {
            return proxies;
        }
        int size = alive.size();
        int start = Math.floorMod(probeCursor, size);
        int count = Math.min(indirectK, size);
        for (int i = 0; i < count; i++) {
            proxies.add(alive.get((start + i) % size).state.nodeId());
        }
        return proxies;
    }

    /** 将目标成员从 ALIVE 标记为 SUSPECT；已 SUSPECT/DEAD 时保持原状态与计时器不变。 */
    private void markSuspectLocked(String nodeId, long nowMs) {
        MemberEntry entry = members.get(nodeId);
        if (entry == null || entry.state.status() != MemberStatus.ALIVE) {
            return;
        }
        MemberState previous = entry.state;
        MemberState suspect = new MemberState(previous.nodeId(), previous.host(), previous.port(),
                previous.upEpoch(), previous.incarnation(), MemberStatus.SUSPECT, nowMs, previous.apEpoch());
        entry.state = suspect;
        entry.suspectSinceMs = nowMs;
        entry.deadAtMs = 0L;
        entry.evictionDueAtMs = 0L;
        entry.evictionFired = false;
        // 显式注释（设计文档 §5.2 红线）：SUSPECT 只通知状态变化，不触发任何源下线或实例驱逐。
        notifyStatusChangedLocked(suspect, MemberStatus.ALIVE);
    }

    /**
     * 定时推进 SWIM 计时器：
     * <ol>
     *   <li>SUSPECT 持续满 {@code swimSuspectTimeoutMs} 且未被反驳 → 升级 DEAD，
     *       通知 {@code onMemberStatusChanged} 与 {@code onSourceDead}，并排期驱逐；</li>
     *   <li>DEAD 宽限期到期且二次校验仍为 DEAD（更高 incarnation 反驳会清空排期）→
     *       通知 {@code onSourceEvictionDue} 执行源下线驱逐。</li>
     * </ol>
     *
     * @param nowMs 当前时刻（毫秒）
     * @return 本次触发的状态迁移/驱逐通知数量（诊断/测试断言用）
     */
    public synchronized int tick(long nowMs) {
        int actions = 0;
        for (MemberEntry entry : members.values()) {
            // 第一段：SUSPECT 超时升级 DEAD。只有仍处于 SUSPECT 且计时器未被清除的成员才升级。
            if (entry.state.status() == MemberStatus.SUSPECT
                    && nowMs - entry.suspectSinceMs >= timings.suspectTimeoutMs()) {
                MemberState previous = entry.state;
                MemberState dead = new MemberState(previous.nodeId(), previous.host(), previous.port(),
                        previous.upEpoch(), previous.incarnation(), MemberStatus.DEAD, nowMs, previous.apEpoch());
                entry.state = dead;
                entry.suspectSinceMs = 0L;
                entry.deadAtMs = nowMs;
                entry.evictionDueAtMs = nowMs + evictionGraceMs;
                entry.evictionFired = false;
                notifyStatusChangedLocked(dead, MemberStatus.SUSPECT);
                notifySourceDeadLocked(dead);
                actions++;
            }
            // 第二段：DEAD 宽限期到期，再次校验仍为 DEAD 且驱逐任务尚未因反驳被取消。
            if (entry.state.status() == MemberStatus.DEAD && !entry.evictionFired
                    && entry.evictionDueAtMs > 0L && nowMs >= entry.evictionDueAtMs) {
                entry.evictionFired = true;
                notifySourceEvictionDueLocked(entry.state);
                actions++;
            }
        }
        return actions;
    }

    /** 判断 DEAD 成员的死亡证据是否仍在谣言传播窗口内。 */
    private boolean isDeadEvidenceFreshLocked(MemberEntry entry, long nowMs) {
        if (entry.deadAtMs <= 0L) {
            return true;
        }
        return nowMs - entry.deadAtMs <= timings.deadGossipWindowMs();
    }

    /**
     * 禁用当前节点的 DEAD 成员（运维清理入口）：从成员表移除并取消其驱逐排期，
     * 不触发 onSourceEvictionDue；被移除节点后续 gossip 到本地时会按新证据重新入表。
     *
     * @param nodeId 要移除的节点 ID
     * @return true 表示确实移除了成员
     */
    public synchronized boolean forgetMember(String nodeId) {
        return members.remove(nodeId) != null;
    }

    /** 监听器事件统一派发：单个监听器异常被隔离，不影响其他监听器与状态机。 */
    private void notifyStatusChangedLocked(MemberState member, MemberStatus previous) {
        for (SwimListener listener : listeners) {
            try {
                listener.onMemberStatusChanged(member, previous);
            } catch (RuntimeException ignored) {
                // 监听器故障隔离：监控/指标等下游异常不能破坏成员状态机推进。
            }
        }
    }

    /** 派发成员 DEAD 事件（尚未驱逐实例）。 */
    private void notifySourceDeadLocked(MemberState member) {
        for (SwimListener listener : listeners) {
            try {
                listener.onSourceDead(member);
            } catch (RuntimeException ignored) {
                // 同上：下游异常隔离。
            }
        }
    }

    /** 派发 DEAD 宽限期到期驱逐事件，由上层执行源下线清理。 */
    private void notifySourceEvictionDueLocked(MemberState member) {
        for (SwimListener listener : listeners) {
            try {
                listener.onSourceEvictionDue(member);
            } catch (RuntimeException ignored) {
                // 同上：下游异常隔离。
            }
        }
    }

    /** 派发成员以更高 incarnation 恢复 ALIVE 事件，用于取消驱逐后的恢复快照对齐。 */
    private void notifySourceRecoveredLocked(MemberState member) {
        for (SwimListener listener : listeners) {
            try {
                listener.onSourceRecovered(member);
            } catch (RuntimeException ignored) {
                // 同上：下游异常隔离。
            }
        }
    }

    /** 探测周期结论。 */
    public enum ProbeOutcome {
        /** 当前没有可探测的非 DEAD 对等成员。 */
        NO_PEER,
        /** 直接探测成功，目标保持/恢复 ALIVE。 */
        PROBED_ALIVE,
        /** 直接探测失败但至少一个代理间接探测成功，目标保持/恢复 ALIVE。 */
        INDIRECT_ALIVE,
        /** 直接与间接探测全部失败，目标被标记 SUSPECT（不驱逐）。 */
        MARKED_SUSPECT
    }

    /** Gossip 合并结果摘要。 */
    public static final class GossipOutcome {
        /** 发生状态变化的成员数量。 */
        private final int changedMembers;
        /** 是否因载荷中针对本节点的 SUSPECT/DEAD 证据而递增 incarnation 反驳。 */
        private final boolean selfRefuted;
        /** 是否收到更高代次 ALIVE 证据并取消了 DEAD 驱逐排期。 */
        private final boolean evictionCanceled;

        /** 构造不可变结果。 */
        GossipOutcome(int changedMembers, boolean selfRefuted, boolean evictionCanceled) {
            this.changedMembers = changedMembers;
            this.selfRefuted = selfRefuted;
            this.evictionCanceled = evictionCanceled;
        }

        /** @return 状态变化成员数量 */
        public int changedMembers() {
            return changedMembers;
        }

        /** @return 本节点是否发生 incarnation 反驳 */
        public boolean selfRefuted() {
            return selfRefuted;
        }

        /** @return 是否取消了待执行驱逐 */
        public boolean evictionCanceled() {
            return evictionCanceled;
        }
    }

    /** 内部单次合并结果。 */
    private static final class ApplyOutcome {
        /** 成员状态或元信息是否发生变化。 */
        final boolean changed;
        /** 是否取消了已排期的驱逐任务。 */
        final boolean evictionCanceled;

        ApplyOutcome(boolean changed, boolean evictionCanceled) {
            this.changed = changed;
            this.evictionCanceled = evictionCanceled;
        }
    }

    /** 单个成员的运行期条目：最新状态 + SUSPECT/DEAD/驱逐计时器。 */
    private static final class MemberEntry {
        /** 最新成员状态。 */
        MemberState state;
        /** 进入 SUSPECT 的时刻（毫秒）；非 SUSPECT 时为 0。 */
        long suspectSinceMs;
        /** 判定 DEAD 的时刻（毫秒）；非 DEAD 时为 0。 */
        long deadAtMs;
        /** 计划执行驱逐的时刻（毫秒）；非 DEAD 时为 0。 */
        long evictionDueAtMs;
        /** 驱逐任务是否已触发（防止 tick 重复通知）。 */
        boolean evictionFired;

        MemberEntry(MemberState state) {
            this.state = state;
        }
    }
}

