package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterOverview;
import com.meepio.middleware.weaver.server.admin.cluster.MemberView;
import com.meepio.middleware.weaver.server.admin.cluster.RaftOverview;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 集群总览适配器单测：覆盖单节点合成成员、集群成员去重排序、统计计数与 Raft 开关边界。
 */
class AdminClusterAdapterTest {
    /** 固定虚拟时间。 */
    private static final long NOW_MS = 2_000_000L;
    /** 本用例虚拟时钟。 */
    private final ManualClock clock = new ManualClock(NOW_MS);
    /** 本用例 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-a", 7L, RegistryConfig.defaults(), clock, null);
    /** 订阅注册表。 */
    private final SubscriptionRegistry registry = new SubscriptionRegistry();
    /** 推送分发器（不启动，仅用于只读计数）。 */
    private final PushDispatcher dispatcher = new PushDispatcher(engine, registry, clock, RegistryConfig.defaults());

    /**
     * 场景：单节点模式（无集群运行时、无 CP）输出本节点唯一 ALIVE 成员，raft 为 null。
     */
    @Test
    void singleNodeOverviewContainsLocalMemberAndNullRaft() {
        engine.openSession();
        AdminClusterAdapter adapter = new AdminClusterAdapter(engine, registry, dispatcher, clock,
                "127.0.0.1", 7L, false, new IntSupplier() {
                    @Override
                    public int getAsInt() {
                        return 19090;
                    }
                }, null, null, null);

        ClusterOverview overview = adapter.overview();
        assertThat(overview.localNodeId()).isEqualTo("node-a");
        assertThat(overview.localApEpoch()).isEqualTo(7L);
        assertThat(overview.localUpEpoch()).isEqualTo(7L);
        assertThat(overview.localIncarnation()).isEqualTo(0L);
        assertThat(overview.clusterMode()).isFalse();
        assertThat(overview.memberCount()).isEqualTo(1);
        assertThat(overview.aliveCount()).isEqualTo(1);
        assertThat(overview.suspectCount()).isEqualTo(0);
        assertThat(overview.deadCount()).isEqualTo(0);
        assertThat(overview.raft()).isNull();
        assertThat(overview.serviceCount()).isEqualTo(0);
        assertThat(overview.sessionCount()).isEqualTo(1);
        assertThat(overview.subscriptionCount()).isEqualTo(0);
        assertThat(overview.pendingPushServices()).isEqualTo(0);
        assertThat(overview.capturedAtMs()).isEqualTo(NOW_MS);

        List<MemberView> members = adapter.members();
        assertThat(members).hasSize(1);
        MemberView local = members.get(0);
        assertThat(local.nodeId()).isEqualTo("node-a");
        assertThat(local.host()).isEqualTo("127.0.0.1");
        assertThat(local.port()).isEqualTo(19090);
        assertThat(local.status()).isEqualTo("ALIVE");
        assertThat(local.upEpoch()).isEqualTo(7L);
        assertThat(local.incarnation()).isEqualTo(0L);
        assertThat(local.apEpoch()).isEqualTo(7L);
        assertThat(local.lastUpdateMs()).isEqualTo(NOW_MS);
    }

    /**
     * 场景：集群模式聚合本节点 + 对等成员（含 SUSPECT/DEAD），去重并输出 Raft 概览。
     */
    @Test
    void clusterOverviewAggregatesMembersAndRaftState() {
        final MemberState local = new MemberState("node-a", "10.0.0.1", 9090, 5L, 3L,
                MemberStatus.ALIVE, 100L, 7L);
        final List<MemberState> peers = Arrays.asList(
                new MemberState("node-c", "10.0.0.3", 9092, 8L, 1L, MemberStatus.DEAD, 90L, 6L),
                new MemberState("node-b", "10.0.0.2", 9091, 6L, 2L, MemberStatus.SUSPECT, 95L, 8L),
                // 防御：对等快照错误携带本节点时，以本地实时状态为准且不重复计数。
                new MemberState("node-a", "10.9.9.9", 1234, 1L, 0L, MemberStatus.DEAD, 1L, 1L));
        final RaftOverview raft = new RaftOverview(true, true, true, "node-a", 88L);
        AdminClusterAdapter adapter = new AdminClusterAdapter(engine, registry, dispatcher, clock,
                "10.0.0.1", 5L, true, new IntSupplier() {
                    @Override
                    public int getAsInt() {
                        return 9090;
                    }
                }, new Supplier<MemberState>() {
                    @Override
                    public MemberState get() {
                        return local;
                    }
                }, new Supplier<List<MemberState>>() {
                    @Override
                    public List<MemberState> get() {
                        return peers;
                    }
                }, new Supplier<RaftOverview>() {
                    @Override
                    public RaftOverview get() {
                        return raft;
                    }
                });

        ClusterOverview overview = adapter.overview();
        assertThat(overview.clusterMode()).isTrue();
        assertThat(overview.localNodeId()).isEqualTo("node-a");
        assertThat(overview.localApEpoch()).isEqualTo(7L);
        assertThat(overview.localUpEpoch()).isEqualTo(5L);
        assertThat(overview.localIncarnation()).isEqualTo(3L);
        assertThat(overview.memberCount()).isEqualTo(3);
        assertThat(overview.aliveCount()).isEqualTo(1);
        assertThat(overview.suspectCount()).isEqualTo(1);
        assertThat(overview.deadCount()).isEqualTo(1);
        assertThat(overview.raft()).isNotNull();
        assertThat(overview.raft().enabled()).isTrue();
        assertThat(overview.raft().started()).isTrue();
        assertThat(overview.raft().leader()).isTrue();
        assertThat(overview.raft().leaderId()).isEqualTo("node-a");
        assertThat(overview.raft().appliedIndex()).isEqualTo(88L);

        List<MemberView> members = adapter.members();
        assertThat(members).extracting(MemberView::nodeId).containsExactly("node-a", "node-b", "node-c");
        MemberView localView = members.get(0);
        assertThat(localView.host()).isEqualTo("10.0.0.1");
        assertThat(localView.status()).isEqualTo("ALIVE");
        assertThat(localView.upEpoch()).isEqualTo(5L);
        assertThat(localView.incarnation()).isEqualTo(3L);
        assertThat(localView.apEpoch()).isEqualTo(7L);
        assertThat(members.get(1).status()).isEqualTo("SUSPECT");
        assertThat(members.get(2).status()).isEqualTo("DEAD");
    }

    /**
     * 场景：SWIM 状态端口尚未回填（port<=0）时使用真实 gRPC 绑定端口兜底，避免输出 port=0。
     */
    @Test
    void localMemberPortFallsBackToBoundPortWhenSwimEndpointNotBackfilled() {
        final MemberState notBackfilled = new MemberState("node-a", "10.0.0.1", 0, 1L, 1L,
                MemberStatus.ALIVE, 10L, 7L);
        AdminClusterAdapter adapter = new AdminClusterAdapter(engine, registry, dispatcher, clock,
                "10.0.0.1", 1L, true, new IntSupplier() {
                    @Override
                    public int getAsInt() {
                        return 28080;
                    }
                }, new Supplier<MemberState>() {
                    @Override
                    public MemberState get() {
                        return notBackfilled;
                    }
                }, null, null);

        List<MemberView> members = adapter.members();
        assertThat(members).hasSize(1);
        assertThat(members.get(0).port()).isEqualTo(28080);
        assertThat(members.get(0).incarnation()).isEqualTo(1L);
    }
}
