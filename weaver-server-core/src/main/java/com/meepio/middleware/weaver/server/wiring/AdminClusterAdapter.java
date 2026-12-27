package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.cp.raft.node.JraftCpRaftNode;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterOverview;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterPort;
import com.meepio.middleware.weaver.server.admin.cluster.MemberView;
import com.meepio.middleware.weaver.server.admin.cluster.RaftOverview;
import com.meepio.middleware.weaver.server.cluster.ClusterRuntime;
import com.meepio.middleware.weaver.server.cp.CpRuntime;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * 集群总览只读端口适配器：把 SWIM 成员表、AP epoch 与 CP Raft 状态投影为管理视图。
 *
 * <p>兼容三种部署形态：</p>
 * <ul>
 *   <li><b>单节点（无种子）</b>：不创建 {@link ClusterRuntime}，成员列表仅包含本节点一条 ALIVE 记录，
 *       本节点端口通过 {@code localPortSupplier} 读取真实绑定端口（兼容 {@code port=0}）；</li>
 *   <li><b>集群模式（配置种子）</b>：成员列表来自 SWIM 本节点状态与对等成员快照（含 DEAD 成员），
 *       按 nodeId 稳定排序；</li>
 *   <li><b>CP 开关</b>：启用 CP 时输出 {@link RaftOverview}；未启用时 raft 为 {@code null}，
 *       不伪造全零 Raft 状态。</li>
 * </ul>
 *
 * <p>线程安全：无内部可变状态；SWIM 快照、订阅注册表与 AP 查询均为只读快照语义。</p>
 *
 * @since 0.1.0
 */
public final class AdminClusterAdapter implements ClusterPort {
    /** 成员列表稳定顺序：按 nodeId 字典序。 */
    private static final Comparator<MemberView> NODE_ID_ORDER = new Comparator<MemberView>() {
        @Override
        public int compare(MemberView left, MemberView right) {
            return left.nodeId().compareTo(right.nodeId());
        }
    };

    /** 本地 AP 引擎（节点身份、epoch、服务/会话计数）。 */
    private final ApEngine engine;
    /** 订阅注册表（订阅连接计数）。 */
    private final SubscriptionRegistry subscriptions;
    /** 推送分发器（待推送服务计数）。 */
    private final PushDispatcher dispatcher;
    /** 注入时钟（采集时间与单节点成员最近更新时间）。 */
    private final Clock clock;
    /** 单节点模式下通告的主机地址。 */
    private final String advertiseHost;
    /** 单节点模式下配置的 SWIM upEpoch。 */
    private final long configuredUpEpoch;
    /** 是否处于多节点集群模式（配置了种子节点）。 */
    private final boolean clusterMode;
    /** 本节点 gRPC 实际监听端口供应器（兼容 port=0 动态绑定）。 */
    private final IntSupplier localPortSupplier;
    /** 集群模式下本节点 SWIM 状态供应器；单节点模式为 null。 */
    private final Supplier<MemberState> localMemberSupplier;
    /** 集群模式下对等成员快照供应器；单节点模式为 null。 */
    private final Supplier<List<MemberState>> peerMembersSupplier;
    /** CP Raft 概览供应器；未启用 CP 时为 null。 */
    private final Supplier<RaftOverview> raftSupplier;

    /**
     * 生产构造：直接适配 {@link ClusterRuntime} 与 {@link CpRuntime}。
     *
     * @param engine           本地 AP 引擎，不能为空
     * @param clusterRuntime   集群运行时；单节点模式为 null
     * @param cpRuntime        CP 运行时；未启用 CP 时为 null
     * @param subscriptions    订阅注册表，不能为空
     * @param dispatcher       推送分发器，不能为空
     * @param clock            注入时钟，不能为空
     * @param advertiseHost    本节点对外通告地址，不能为空
     * @param configuredUpEpoch 配置的 SWIM upEpoch，非负
     * @param clusterMode      是否多节点集群模式
     * @param localPortSupplier 本节点实际监听端口供应器，不能为空
     */
    public AdminClusterAdapter(ApEngine engine, final ClusterRuntime clusterRuntime, final CpRuntime cpRuntime,
                               SubscriptionRegistry subscriptions, PushDispatcher dispatcher, Clock clock,
                               String advertiseHost, long configuredUpEpoch, boolean clusterMode,
                               IntSupplier localPortSupplier) {
        this(engine, subscriptions, dispatcher, clock, advertiseHost, configuredUpEpoch, clusterMode,
                localPortSupplier,
                clusterRuntime == null ? null : new Supplier<MemberState>() {
                    @Override
                    public MemberState get() {
                        return clusterRuntime.swimRuntime().localState();
                    }
                },
                clusterRuntime == null ? null : new Supplier<List<MemberState>>() {
                    @Override
                    public List<MemberState> get() {
                        return clusterRuntime.swimRuntime().membersSnapshot();
                    }
                },
                cpRuntime == null ? null : new Supplier<RaftOverview>() {
                    @Override
                    public RaftOverview get() {
                        JraftCpRaftNode node = cpRuntime.raftNode();
                        long appliedIndex = node.appliedIndex();
                        // RaftOverview 约束 appliedIndex 非负；状态机初始水位按 0 兜底，避免脏视图。
                        return new RaftOverview(true, node.isStarted(), node.isLeader(), node.leaderId(),
                                appliedIndex < 0L ? 0L : appliedIndex);
                    }
                });
    }

    /**
     * 包内测试构造：以函数式供应器替代完整集群/CP 运行时，便于单测覆盖多成员与 Raft 视图。
     *
     * @param engine               本地 AP 引擎，不能为空
     * @param subscriptions        订阅注册表，不能为空
     * @param dispatcher           推送分发器，不能为空
     * @param clock                注入时钟，不能为空
     * @param advertiseHost        本节点对外通告地址，不能为空
     * @param configuredUpEpoch    配置的 SWIM upEpoch，非负
     * @param clusterMode          是否多节点集群模式
     * @param localPortSupplier    本节点实际监听端口供应器，不能为空
     * @param localMemberSupplier  本节点 SWIM 状态供应器，可为 null（单节点自造）
     * @param peerMembersSupplier  对等成员快照供应器，可为 null（无对端）
     * @param raftSupplier         CP Raft 概览供应器，可为 null（未启用 CP）
     */
    AdminClusterAdapter(ApEngine engine, SubscriptionRegistry subscriptions, PushDispatcher dispatcher, Clock clock,
                        String advertiseHost, long configuredUpEpoch, boolean clusterMode,
                        IntSupplier localPortSupplier, Supplier<MemberState> localMemberSupplier,
                        Supplier<List<MemberState>> peerMembersSupplier, Supplier<RaftOverview> raftSupplier) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.subscriptions = Objects.requireNonNull(subscriptions, "subscriptions");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (advertiseHost == null || advertiseHost.trim().isEmpty()) {
            throw new IllegalArgumentException("advertiseHost must not be empty");
        }
        if (configuredUpEpoch < 0L) {
            throw new IllegalArgumentException("configuredUpEpoch must be non-negative: " + configuredUpEpoch);
        }
        this.advertiseHost = advertiseHost;
        this.configuredUpEpoch = configuredUpEpoch;
        this.clusterMode = clusterMode;
        this.localPortSupplier = Objects.requireNonNull(localPortSupplier, "localPortSupplier");
        this.localMemberSupplier = localMemberSupplier;
        this.peerMembersSupplier = peerMembersSupplier;
        this.raftSupplier = raftSupplier;
    }

    /**
     * 查询集群总览摘要。
     *
     * <p>局部流程：构建成员列表 → 统计 ALIVE/SUSPECT/DEAD 数量 → 读取（或合成）本节点状态
     * → 读取 CP Raft 概览（可能为 null）→ 聚合数据面只读容量摘要。</p>
     *
     * @return 集群概览，永不为 null
     */
    @Override
    public ClusterOverview overview() {
        long nowMs = clock.currentTimeMillis();
        List<MemberView> members = members();
        int aliveCount = 0;
        int suspectCount = 0;
        int deadCount = 0;
        String localNodeId = engine.localSourceNodeId();
        MemberView local = null;
        for (MemberView member : members) {
            if (MemberStatus.ALIVE.name().equals(member.status())) {
                aliveCount++;
            } else if (MemberStatus.SUSPECT.name().equals(member.status())) {
                suspectCount++;
            } else if (MemberStatus.DEAD.name().equals(member.status())) {
                deadCount++;
            }
            if (localNodeId.equals(member.nodeId())) {
                local = member;
            }
        }
        if (local == null) {
            // 防御分支：members() 必然包含本节点，这里兜底避免极端竞态下 NPE。
            local = toMemberView(localState(nowMs));
        }
        RaftOverview raft = raftSupplier == null ? null : raftSupplier.get();
        return ClusterOverview.builder()
                .localNodeId(localNodeId)
                .localApEpoch(engine.localEpoch())
                .localUpEpoch(local.upEpoch())
                .localIncarnation(local.incarnation())
                .clusterMode(clusterMode)
                .memberCount(members.size())
                .aliveCount(aliveCount)
                .suspectCount(suspectCount)
                .deadCount(deadCount)
                .raft(raft)
                .serviceCount(engine.serviceKeys().size())
                .sessionCount(engine.sessions().size())
                .subscriptionCount(subscriptions.size())
                .pendingPushServices(dispatcher.pendingServices())
                .capturedAtMs(nowMs)
                .build();
    }

    /**
     * 查询成员列表（含本节点），按 nodeId 稳定排序。
     *
     * @return 不可变成员视图列表，永不为 null
     */
    @Override
    public List<MemberView> members() {
        long nowMs = clock.currentTimeMillis();
        // 用 TreeMap 以 nodeId 为主键：同时完成去重与稳定排序，避免对等快照重复包含本节点。
        TreeMap<String, MemberView> byNodeId = new TreeMap<String, MemberView>();
        MemberView local = toMemberView(localState(nowMs));
        byNodeId.put(local.nodeId(), local);
        if (peerMembersSupplier != null) {
            List<MemberState> peers = peerMembersSupplier.get();
            if (peers != null) {
                for (MemberState peer : peers) {
                    if (peer == null || peer.nodeId() == null || peer.nodeId().isEmpty()) {
                        continue;
                    }
                    // 本节点身份以本地状态为准，忽略对等快照里可能出现的同 nodeId 记录。
                    if (byNodeId.containsKey(peer.nodeId())) {
                        continue;
                    }
                    byNodeId.put(peer.nodeId(), toMemberView(peer));
                }
            }
        }
        List<MemberView> members = new ArrayList<MemberView>(byNodeId.values());
        Collections.sort(members, NODE_ID_ORDER);
        return Collections.unmodifiableList(members);
    }

    /**
     * 获取本节点成员状态：集群模式优先读取 SWIM 实时状态，单节点模式合成一条 ALIVE 状态。
     *
     * <p>当 SWIM 状态中的端口尚未回填（{@code <= 0}）时，使用真实 gRPC 绑定端口兜底，
     * 保证管理视图不出现 {@code port=0}。</p>
     *
     * @param nowMs 当前时间
     * @return 本节点成员状态，永不为 null
     */
    private MemberState localState(long nowMs) {
        MemberState state = localMemberSupplier == null ? null : localMemberSupplier.get();
        int boundPort = localPortSupplier.getAsInt();
        if (state == null) {
            return new MemberState(engine.localSourceNodeId(), advertiseHost, boundPort, configuredUpEpoch,
                    0L, MemberStatus.ALIVE, nowMs, engine.localEpoch());
        }
        if (state.port() > 0) {
            return state;
        }
        return new MemberState(state.nodeId(), state.host(), boundPort, state.upEpoch(), state.incarnation(),
                state.status(), state.lastUpdateMs(), state.apEpoch());
    }

    /**
     * 领域成员状态 → 管理面成员视图。
     *
     * @param state 领域成员状态，不能为空
     * @return 成员视图
     */
    private static MemberView toMemberView(MemberState state) {
        return new MemberView(state.nodeId(), state.host(), state.port(), state.status().name(),
                state.upEpoch(), state.incarnation(), state.apEpoch(), state.lastUpdateMs());
    }
}
