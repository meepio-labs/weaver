package com.meepio.middleware.weaver.server.cluster;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.ap.membership.swim.GossipMessage;
import com.meepio.middleware.weaver.ap.membership.swim.SwimRuntime;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.server.grpc.transport.ClusterPeerResolver;
import com.meepio.middleware.weaver.server.grpc.transport.PeerEndpoint;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ClusterRuntime} 双节点进程内集成测试：使用 in-process gRPC 通道把两个完整集群运行时
 * （{@link ApEngine} + {@link ClusterRuntime} + 真实 {@code ClusterServiceImpl}）串起来，
 * 验证 M1b 集群接线的端到端行为。
 * <p>
 * 覆盖场景：
 * <ol>
 *   <li><b>注册 → 推送收敛</b>：节点 A 注册产生 seq=1，经 AnnounceEpoch 与异步增量推送到达节点 B，
 *       节点 B 首帧因缺 anchor 进入快照对齐、拉取单源内部快照并回放缓冲；随后 seq=2 增量直接应用；</li>
 *   <li><b>epoch 通告重置</b>：节点 A 以更大 epoch 重启，节点 B 收到 AnnounceEpoch 后清理旧 epoch
 *       实例与 anchor，再通过快照对齐把 anchor 推进到新 epoch；</li>
 *   <li><b>DEAD 宽限期驱逐</b>：探测失败 → SUSPECT → 满 3s 升级 DEAD → 宽限期内不驱逐 → 宽限期到期
 *       后由调度线程执行源下线驱逐，实例转为 {@code SOURCE_DOWN} 墓碑；</li>
 *   <li><b>更高 incarnation 反驳取消驱逐</b>：DEAD 宽限期内收到更高 incarnation 的 ALIVE 证据，
 *       必须取消待执行驱逐任务，原驱逐截止时间过后实例仍在。</li>
 * </ol>
 * <p>
 * 时间驱动：统一使用 {@link ManualClock} 手动推进，测例不依赖真实等待（仅对异步推送/异步驱逐使用
 * 轮询超时）；SWIM 与摘要周期设为大间隔，避免后台调度与手动驱动相互干扰。
 */
class ClusterRuntimeIntegrationTest {
    /** 节点 A 标识。 */
    private static final String NODE_A = "node-a";
    /** 节点 B 标识。 */
    private static final String NODE_B = "node-b";
    /** 节点 A 测试端口。 */
    private static final int PORT_A = 7001;
    /** 节点 B 测试端口。 */
    private static final int PORT_B = 7002;
    /** 测试通告地址：两个节点同机不同端口，解析器按 host:port 区分通道。 */
    private static final String HOST = "127.0.0.1";
    /** SWIM 怀疑超时（毫秒）。 */
    private static final long SUSPECT_TIMEOUT_MS = 3_000L;
    /** 源下线宽限期（毫秒）。 */
    private static final long EVICTION_GRACE_MS = 3_000L;
    /** 异步断言轮询超时（毫秒，真实时间）。 */
    private static final long AWAIT_TIMEOUT_MS = 5_000L;

    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("orders");
    /** 全局逻辑时钟：两个节点共享，保证跨节点事件时间口径一致。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 全局配置：SWIM 怀疑/宽限期显式缩短，周期任务设为大间隔由测试手动驱动。 */
    private final RegistryConfig config = RegistryConfig.builder()
            .swimGossipIntervalMs(600_000L)
            .digestIntervalMs(600_000L)
            .swimSuspectTimeoutMs(SUSPECT_TIMEOUT_MS)
            .swimDeadGossipWindowMs(6_000L)
            .sourceEvictionGraceMs(EVICTION_GRACE_MS)
            .build();
    /** 用例内创建的全部节点环境，统一在 {@link #tearDown()} 释放。 */
    private final List<NodeEnv> nodes = new ArrayList<NodeEnv>();

    /** 清理所有节点：关闭运行时、关闭 in-process 服务端与通道。 */
    @AfterEach
    void tearDown() {
        for (NodeEnv env : nodes) {
            env.close();
        }
        nodes.clear();
    }

    /**
     * 场景 1：节点 A 注册 → 节点 B 通过快照 bootstrap 收敛 → 后续增量直接应用。
     * <p>
     * 验证点：首次未知 source 的增量帧不会直接应用而是触发单源快照对齐；对齐完成后后续 seq 连续；
     * 节点 B 的 anchor 精确推进到节点 A 的最新 seq。
     */
    @Test
    void registrationConvergesToPeerThenAppliesIncrementalChanges() throws Exception {
        final NodeEnv nodeA = newNode(NODE_A, PORT_A, 1L, 1L);
        final NodeEnv nodeB = newNode(NODE_B, PORT_B, 2L, 2L);
        link(nodeA, nodeB);
        seedMember(nodeA, NODE_B, PORT_B);
        seedMember(nodeB, NODE_A, PORT_A);

        // 节点 A 本地注册第一个实例，产生 seq=1 的源变更。
        String sessionId = nodeA.engine.openSession().sessionId();
        final InstanceRegistration first = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        final InstanceKey firstKey = InstanceKey.of(service, "10.0.0.1", 8080);
        nodeA.engine.register(sessionId, first);

        // 节点 A 同步周期：发送 epoch 通告 + 异步推送 seq=1 批次。
        nodeA.runtime.runSyncCycle();
        // 节点 B 反复推进同步周期：先收到批次进入快照对齐，再拉取单源快照并回放缓冲。
        await("node-b converged first instance from node-a", new Condition() {
            @Override
            public boolean test() {
                nodeB.runtime.runSyncCycle();
                return nodeB.engine.record(firstKey) != null;
            }
        });

        assertThat(nodeB.engine.record(firstKey).sourceNodeId()).isEqualTo(NODE_A);
        assertThat(nodeB.engine.anchor(service, NODE_A)).isNotNull();
        assertThat(nodeB.engine.anchor(service, NODE_A).epoch()).isEqualTo(1L);
        assertThat(nodeB.engine.anchor(service, NODE_A).appliedSeq()).isEqualTo(1L);

        // 再注册第二个实例（seq=2）：节点 B 已有连续 anchor，应直接增量应用。
        final InstanceRegistration second = InstanceFixtures.registration(service, "10.0.0.2", 8080);
        final InstanceKey secondKey = InstanceKey.of(service, "10.0.0.2", 8080);
        nodeA.engine.register(sessionId, second);
        nodeA.runtime.runSyncCycle();
        await("node-b applied incremental seq=2", new Condition() {
            @Override
            public boolean test() {
                return nodeB.engine.record(secondKey) != null;
            }
        });

        assertThat(nodeB.engine.record(secondKey).sourceNodeId()).isEqualTo(NODE_A);
        assertThat(nodeB.engine.anchor(service, NODE_A).appliedSeq()).isEqualTo(2L);
    }

    /**
     * 场景 2：节点 A 以更大 epoch 重启，节点 B 收到 AnnounceEpoch 后按 source scope 清理旧流。
     * <p>
     * 验证点：旧 epoch 实例被清除、anchor 重置为新 epoch、随后快照对齐把 anchor 推进到新 epoch 的
     * 基线（空实例 + appliedSeq=0），旧实例不会复活。
     */
    @Test
    void newEpochAnnouncementResetsPeerSourceStateAndRealigns() throws Exception {
        final NodeEnv nodeA = newNode(NODE_A, PORT_A, 1L, 1L);
        final NodeEnv nodeB = newNode(NODE_B, PORT_B, 2L, 2L);
        link(nodeA, nodeB);
        seedMember(nodeA, NODE_B, PORT_B);
        seedMember(nodeB, NODE_A, PORT_A);

        // 先在 epoch=1 下完成一次收敛，制造旧流状态。
        String sessionId = nodeA.engine.openSession().sessionId();
        final InstanceRegistration oldInstance = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        final InstanceKey oldKey = InstanceKey.of(service, "10.0.0.1", 8080);
        nodeA.engine.register(sessionId, oldInstance);
        nodeA.runtime.runSyncCycle();
        await("node-b converged epoch=1 instance", new Condition() {
            @Override
            public boolean test() {
                nodeB.runtime.runSyncCycle();
                return nodeB.engine.record(oldKey) != null;
            }
        });
        assertThat(nodeB.engine.anchor(service, NODE_A).epoch()).isEqualTo(1L);

        // 模拟节点 A 重启并以 epoch=2 上线（同 nodeId / 同地址，新引擎无任何实例）。
        nodeA.close();
        final NodeEnv restarted = newNode(NODE_A, PORT_A, 2L, 2L);
        seedMember(restarted, NODE_B, PORT_B);
        restarted.resolver.putChannel(NODE_B, HOST, PORT_B, nodeB.channel);
        // 节点 B 的解析器指向新的节点 A 通道（覆盖旧通道）。
        nodeB.resolver.putChannel(NODE_A, HOST, PORT_A, restarted.channel);

        // 新节点 A 同步周期：主动 AnnounceEpoch(epoch=2) 到节点 B。
        restarted.runtime.runSyncCycle();

        // AnnounceEpoch 被接受后，节点 B 立即按 source scope 清理旧 epoch 实例与 anchor 并重置为 epoch=2。
        assertThat(nodeB.engine.anchor(service, NODE_A).epoch()).isEqualTo(2L);
        assertThat(nodeB.engine.anchor(service, NODE_A).appliedSeq()).isEqualTo(0L);
        assertThat(nodeB.engine.record(oldKey)).isNull();

        // 节点 B 继续同步，拉取新节点的单源内部快照完成对齐，状态回到 LIVE。
        await("node-b realigned to node-a epoch=2", new Condition() {
            @Override
            public boolean test() {
                nodeB.runtime.runSyncCycle();
                return nodeB.coordinatorState(NODE_A, service)
                        == com.meepio.middleware.weaver.ap.sync.api.SyncState.LIVE;
            }
        });
        assertThat(nodeB.engine.record(oldKey)).isNull();
        assertThat(nodeB.engine.anchor(service, NODE_A).epoch()).isEqualTo(2L);
        assertThat(nodeB.engine.anchor(service, NODE_A).appliedSeq()).isEqualTo(0L);
    }

    /**
     * 场景 3：DEAD 判定与宽限期驱逐。
     * <p>
     * 验证点：SUSPECT 只标记不驱逐；满怀疑超时升级 DEAD 但宽限期内实例仍在；宽限期到期后调度线程
     * 执行驱逐，实例转为 {@code SOURCE_DOWN} 墓碑。
     */
    @Test
    void deadMemberEvictedOnlyAfterGracePeriod() throws Exception {
        final NodeEnv nodeA = newNode(NODE_A, PORT_A, 1L, 1L);
        // 预置一条来自 node-b 的临时实例，模拟已完成同步的远端记录。
        final InstanceKey remoteKey = InstanceKey.of(service, "10.0.0.9", 9090);
        applyRemoteEphemeral(nodeA.engine, NODE_B, remoteKey, 2L, 1L);
        // 手动补种成员（本用例没有配置种子列表），随后启动运行时以启用调度线程执行异步驱逐。
        seedMember(nodeA, NODE_B, PORT_B);
        // 启动运行时以启用调度线程（SWIM 监听器的驱逐任务经调度器异步执行）。
        nodeA.runtime.start();
        long base = clock.currentTimeMillis();

        // 节点 B 未登记任何通道：探测必定失败 → SUSPECT。
        nodeA.runtime.runSwimCycle();
        assertThat(nodeA.runtime.swimRuntime().member(NODE_B).status()).isEqualTo(MemberStatus.SUSPECT);
        // SUSPECT 阶段绝不驱逐。
        assertThat(nodeA.engine.record(remoteKey)).isNotNull();
        assertThat(nodeA.engine.record(remoteKey).deleted()).isFalse();

        // 推进满怀疑超时：tick 升级 DEAD，但宽限期尚未到期，实例仍在。
        clock.advance(SUSPECT_TIMEOUT_MS);
        nodeA.runtime.runSwimCycle();
        assertThat(nodeA.runtime.swimRuntime().member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);
        assertThat(nodeA.engine.record(remoteKey).deleted()).isFalse();

        // 宽限期内（只过 1s < 3s）：仍不驱逐。
        clock.advance(1_000L);
        nodeA.runtime.runSwimCycle();
        assertThat(nodeA.engine.record(remoteKey).deleted()).isFalse();

        // 超过驱逐截止时间（base + 6000ms）：tick 触发 onSourceEvictionDue，调度线程异步执行驱逐。
        clock.advance(2_000L);
        nodeA.runtime.runSwimCycle();
        await("node-b source evicted after grace", new Condition() {
            @Override
            public boolean test() {
                InstanceRecord record = nodeA.engine.record(remoteKey);
                return record != null && record.deleted();
            }
        });
        assertThat(nodeA.engine.record(remoteKey).deleteReason()).isEqualTo(DeleteReason.SOURCE_DOWN);
        assertThat(nodeA.engine.record(remoteKey).epoch()).isEqualTo(2L);
    }

    /**
     * 场景 4：DEAD 宽限期内收到更高 incarnation 的 ALIVE 证据，必须取消待执行驱逐任务。
     * <p>
     * 验证点：合并结果为 ALIVE 且 {@code evictionCanceled=true}；原驱逐截止时间过后再次 tick，
     * 不触发任何驱逐，实例保持存活。
     */
    @Test
    void higherIncarnationAliveCancelsScheduledEviction() throws Exception {
        final NodeEnv nodeA = newNode(NODE_A, PORT_A, 1L, 1L);
        final InstanceKey remoteKey = InstanceKey.of(service, "10.0.0.9", 9090);
        applyRemoteEphemeral(nodeA.engine, NODE_B, remoteKey, 2L, 1L);
        seedMember(nodeA, NODE_B, PORT_B);
        nodeA.runtime.start();

        // 探测失败 → SUSPECT → 满怀疑超时升级 DEAD。
        nodeA.runtime.runSwimCycle();
        clock.advance(SUSPECT_TIMEOUT_MS);
        nodeA.runtime.runSwimCycle();
        assertThat(nodeA.runtime.swimRuntime().member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);

        // 宽限期内（+1s）收到 node-b 更高 incarnation 的 ALIVE 证据。
        clock.advance(1_000L);
        long now = clock.currentTimeMillis();
        MemberState revived = new MemberState(NODE_B, HOST, PORT_B, 0L, 1L, MemberStatus.ALIVE, now, 2L);
        SwimRuntime.GossipOutcome outcome = nodeA.runtime.swimRuntime().handleGossip(
                new GossipMessage(null, Collections.singletonList(revived), now), now);

        assertThat(outcome.evictionCanceled()).isTrue();
        assertThat(nodeA.runtime.swimRuntime().member(NODE_B).status()).isEqualTo(MemberStatus.ALIVE);

        // 推进超过原驱逐截止时间（DEAD 于 base+3000ms，截止 base+6000ms；这里推进到 base+9000ms）。
        clock.advance(5_000L);
        int actions = nodeA.runtime.swimRuntime().tick(clock.currentTimeMillis());
        // 短真实等待，确保即便有误排期的异步任务也有机会执行。
        Thread.sleep(100L);
        assertThat(actions).isZero();
        assertThat(nodeA.engine.record(remoteKey)).isNotNull();
        assertThat(nodeA.engine.record(remoteKey).deleted()).isFalse();
    }

    // ---------------------------------------------------------------------
    // 测试装配与工具
    // ---------------------------------------------------------------------

    /**
     * 构造一个完整集群节点环境：引擎 + 解析器 + 运行时 + in-process 服务端与通道。
     *
     * @param nodeId  节点 ID
     * @param port    测试通告端口
     * @param epoch   节点 AP epoch
     * @param upEpoch SWIM upEpoch
     * @return 节点环境
     */
    private NodeEnv newNode(String nodeId, int port, long epoch, long upEpoch) throws Exception {
        ApEngine engine = new ApEngine(nodeId, epoch, config, clock, null);
        TestPeerResolver resolver = new TestPeerResolver();
        ClusterRuntime runtime = new ClusterRuntime(engine, config, clock, HOST, port, upEpoch,
                Collections.emptyList(), resolver);
        String serverName = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(serverName)
                .directExecutor()
                .addService(runtime.service())
                .build()
                .start();
        ManagedChannel channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
        NodeEnv env = new NodeEnv(nodeId, port, engine, resolver, runtime, server, channel);
        nodes.add(env);
        return env;
    }

    /** 双向注册通道：让两个节点互相可达。 */
    private static void link(NodeEnv first, NodeEnv second) {
        first.resolver.putChannel(second.nodeId, HOST, second.port, second.channel);
        second.resolver.putChannel(first.nodeId, HOST, first.port, first.channel);
    }

    /**
     * 不做 start() 时手动向 SWIM 成员表添加对等节点（等价于 start() 内注册种子）。
     * <p>
     * 同步收敛用例不启动后台调度器，避免 500ms 同步周期与手动 {@code runSyncCycle} 并发干扰；
     * 因此这里直接补种成员，供 {@code livePeerIds()} 发现对端。
     */
    private void seedMember(NodeEnv env, String peerNodeId, int peerPort) {
        long now = clock.currentTimeMillis();
        env.runtime.swimRuntime().addSeed(new MemberState(peerNodeId, HOST, peerPort, 0L, 0L,
                MemberStatus.ALIVE, now, 0L), now);
    }

    /** 直接向本地引擎注入一条来自远端节点的临时实例（REGISTER 事件），用于驱逐类用例。 */
    private void applyRemoteEphemeral(ApEngine engine, String sourceNodeId, InstanceKey key,
                                      long epoch, long seq) {
        InstanceRecord record = InstanceRecord.registered(key, sourceNodeId + ":" + epoch + ":" + seq,
                sourceNodeId, epoch, seq, "remote-session",
                InstanceFixtures.registration(service, key.host(), key.port()),
                EventVersion.of(10L, 0L, sourceNodeId, false), 10L);
        engine.applyRemoteChange(ChangeEvent.forRecord(sourceNodeId, epoch, seq, ChangeType.REGISTER, record));
    }

    /** 轮询等待条件成立；超时抛出断言错误，附带描述信息。 */
    private static void await(String description, Condition condition) {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT_MS;
        while (System.currentTimeMillis() < deadline) {
            if (condition.test()) {
                return;
            }
            try {
                Thread.sleep(10L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while awaiting: " + description, interrupted);
            }
        }
        throw new AssertionError("timed out waiting for: " + description);
    }

    /** 轮询条件。 */
    private interface Condition {
        /** @return true 表示条件已满足 */
        boolean test();
    }

    /** 单节点测试环境：封装引擎、解析器、运行时、in-process 服务端与通道，统一关闭。 */
    private static final class NodeEnv implements AutoCloseable {
        /** 节点 ID。 */
        private final String nodeId;
        /** 测试通告端口。 */
        private final int port;
        /** 本地 AP 引擎。 */
        private final ApEngine engine;
        /** 测试解析器（可精确控制可达性）。 */
        private final TestPeerResolver resolver;
        /** 集群运行时。 */
        private final ClusterRuntime runtime;
        /** in-process gRPC 服务端。 */
        private final Server server;
        /** in-process gRPC 通道（其他节点解析器持有的就是它）。 */
        private final ManagedChannel channel;

        /** 构造节点环境。 */
        private NodeEnv(String nodeId, int port, ApEngine engine, TestPeerResolver resolver,
                        ClusterRuntime runtime, Server server, ManagedChannel channel) {
            this.nodeId = nodeId;
            this.port = port;
            this.engine = engine;
            this.resolver = resolver;
            this.runtime = runtime;
            this.server = server;
            this.channel = channel;
        }

        /** 查询某 source 在指定服务上的协调器同步状态（诊断用）。 */
        private com.meepio.middleware.weaver.ap.sync.api.SyncState coordinatorState(String source,
                                                                                  ServiceKey serviceKey) {
            return runtime.coordinator().status(source, serviceKey).state();
        }

        @Override
        public void close() {
            try {
                runtime.stop();
            } catch (RuntimeException ignored) {
                // 运行时未启动或已关闭：忽略重复关闭异常。
            }
            try {
                server.shutdownNow();
            } catch (RuntimeException ignored) {
                // 已关闭的服务端忽略。
            }
            try {
                channel.shutdownNow();
            } catch (RuntimeException ignored) {
                // 已关闭的通道忽略。
            }
            resolver.close();
        }
    }

    /**
     * 测试用 {@link ClusterPeerResolver}：通道与端点均由用例显式装配，可随时移除某节点通道
     * 模拟网络不可达；支持同 nodeId 重启后覆盖指向新通道。
     */
    private static final class TestPeerResolver implements ClusterPeerResolver {
        /** nodeId → 通道。 */
        private final Map<String, ManagedChannel> channelsByNode =
                new ConcurrentHashMap<String, ManagedChannel>();
        /** host:port → 通道（SWIM 直接探测使用）。 */
        private final Map<String, ManagedChannel> channelsByAddress =
                new ConcurrentHashMap<String, ManagedChannel>();
        /** nodeId → 端点。 */
        private final Map<String, PeerEndpoint> endpoints = new ConcurrentHashMap<String, PeerEndpoint>();

        /** 预置某节点通道与地址；同 nodeId 再次调用会覆盖（模拟节点重启）。 */
        void putChannel(String nodeId, String host, int port, ManagedChannel channel) {
            channelsByNode.put(nodeId, channel);
            channelsByAddress.put(host + ":" + port, channel);
            endpoints.put(nodeId, new PeerEndpoint(host, port));
        }

        /** 模拟节点不可达：移除通道映射；端点信息保留（避免影响成员表记录）。 */
        void removeChannel(String nodeId) {
            ManagedChannel removed = channelsByNode.remove(nodeId);
            PeerEndpoint endpoint = endpoints.get(nodeId);
            if (removed != null && endpoint != null) {
                channelsByAddress.remove(endpoint.host() + ":" + endpoint.port());
            }
        }

        @Override
        public PeerEndpoint endpoint(String nodeId) {
            // 仅当通道存在时才认为端点可用，便于测试通过移除通道模拟不可达。
            return channelsByNode.containsKey(nodeId) ? endpoints.get(nodeId) : null;
        }

        @Override
        public void register(String nodeId, String host, int port) {
            endpoints.putIfAbsent(nodeId, new PeerEndpoint(host, port));
        }

        @Override
        public boolean registerIfAbsent(String nodeId, String host, int port) {
            return endpoints.putIfAbsent(nodeId, new PeerEndpoint(host, port)) == null;
        }

        @Override
        public Set<String> nodeIds() {
            return new HashSet<String>(endpoints.keySet());
        }

        @Override
        public ManagedChannel channel(String nodeId) {
            return channelsByNode.get(nodeId);
        }

        @Override
        public ManagedChannel channelFor(String host, int port) {
            return channelsByAddress.get(host + ":" + port);
        }

        @Override
        public void close() {
            // 通道生命周期由用例统一关闭，这里不重复关闭。
        }
    }
}
