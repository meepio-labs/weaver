package com.meepio.middleware.weaver.ap.membership.swim;

import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link SwimRuntime} 单测：覆盖 SWIM 运行时的全部红线行为——
 * 直接/间接探测、SUSPECT 不驱逐、3s 升级 DEAD、3s 驱逐宽限期、更高 incarnation/upEpoch
 * 反驳真正取消排期驱逐、同代次 ALIVE 不能擦除怀疑/死亡证据、自我反驳、DEAD 谣言 6s 窗口。
 * <p>
 * 所有时间推进都通过 {@link ManualClock} 显式驱动，禁止 sleep，保证确定性。
 */
class SwimRuntimeTest {
    /** 本节点 ID。 */
    private static final String SELF = "node-a";
    /** 对端节点 B。 */
    private static final String NODE_B = "node-b";
    /** 对端节点 C。 */
    private static final String NODE_C = "node-c";
    /** 对端节点 D。 */
    private static final String NODE_D = "node-d";
    /** 初始虚拟时间。 */
    private static final long T0 = 1_000_000L;

    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(T0);
    /** 可控成员传输替身。 */
    private final RecordingTransport transport = new RecordingTransport();
    /** 记录监听器事件的监听器。 */
    private final RecordingListener listener = new RecordingListener();
    /** 被测运行时。 */
    private SwimRuntime runtime;

    /** 每个用例重建运行时，避免计时器/成员表串扰。 */
    @BeforeEach
    void setUp() {
        runtime = new SwimRuntime(SELF, "10.0.0.1", 7001, 10L, 1L, RegistryConfig.defaults(),
                transport, listener, clock);
    }

    /** 构造一个 ALIVE 成员状态。 */
    private static MemberState alive(String nodeId, int port, long upEpoch, long incarnation) {
        return new MemberState(nodeId, "10.0.0." + port, port, upEpoch, incarnation, MemberStatus.ALIVE,
                T0, 10L);
    }

    /** 构造针对某个成员的状态证据，便于直接喂给 handleGossip。 */
    private static MemberState stateOf(String nodeId, int port, long upEpoch, long incarnation,
                                       MemberStatus status) {
        return new MemberState(nodeId, "10.0.0." + port, port, upEpoch, incarnation, status, T0, 10L);
    }

    /** 直接探测成功：目标保持 ALIVE，不触发任何死亡/驱逐事件。 */
    @Test
    void directProbeSuccessKeepsMemberAlive() {
        runtime.addSeed(alive(NODE_B, 7002, 1L, 0L), T0);
        transport.nextDirectSuccess = true;

        SwimRuntime.ProbeOutcome outcome = runtime.probeOnce(T0);

        assertThat(outcome).isEqualTo(SwimRuntime.ProbeOutcome.PROBED_ALIVE);
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.ALIVE);
        assertThat(transport.directCalls).containsExactly(NODE_B);
        assertThat(transport.indirectCalls).isEmpty();
        assertThat(listener.deadEvents).isEmpty();
        assertThat(listener.evictionEvents).isEmpty();
    }

    /** 直接探测失败时走间接探测：最多 K=2 个不同代理，任一成功即视为存活。 */
    @Test
    void directFailureFallsBackToAtMostKDistinctProxiesAndSucceeds() {
        runtime.addSeed(alive(NODE_B, 7002, 1L, 0L), T0);
        runtime.addSeed(alive(NODE_C, 7003, 1L, 0L), T0);
        runtime.addSeed(alive(NODE_D, 7004, 1L, 0L), T0);
        transport.directFails = true;
        transport.indirectSuccessProxy = NODE_C;

        SwimRuntime.ProbeOutcome outcome = runtime.probeOnce(T0);

        assertThat(outcome).isEqualTo(SwimRuntime.ProbeOutcome.INDIRECT_ALIVE);
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.ALIVE);
        assertThat(transport.indirectCalls).isNotEmpty().hasSizeLessThanOrEqualTo(2);
        // 代理必须去重、且不能是目标自己或本节点。
        assertThat(transport.indirectProxies).doesNotHaveDuplicates()
                .doesNotContain(SELF, NODE_B);
        assertThat(listener.deadEvents).isEmpty();
    }

    /** 直接 + 间接探测全部失败：只标记 SUSPECT，绝不触发源下线/驱逐。 */
    @Test
    void directAndIndirectFailureOnlyMarksSuspectAndNeverEvicts() {
        runtime.addSeed(alive(NODE_B, 7002, 1L, 0L), T0);
        runtime.addSeed(alive(NODE_C, 7003, 1L, 0L), T0);
        runtime.addSeed(alive(NODE_D, 7004, 1L, 0L), T0);
        transport.directFails = true;
        transport.indirectFails = true;

        SwimRuntime.ProbeOutcome outcome = runtime.probeOnce(T0);

        assertThat(outcome).isEqualTo(SwimRuntime.ProbeOutcome.MARKED_SUSPECT);
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.SUSPECT);
        assertThat(listener.statusChanges).contains("node-b:SUSPECT<-ALIVE");
        assertThat(listener.deadEvents).isEmpty();
        assertThat(listener.evictionEvents).isEmpty();
        assertThat(listener.recoveredEvents).isEmpty();
        // SUSPECT 持续未满 3s：tick 不升级、不驱逐。
        assertThat(runtime.tick(T0 + 2_999L)).isZero();
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.SUSPECT);
    }

    /** SUSPECT 满 3s 升级 DEAD，DEAD 后宽限 3s 才执行驱逐，且驱逐只触发一次。 */
    @Test
    void suspectTransitionsToDeadAfterThreeSecondsAndEvictsAfterGrace() {
        runtime.addSeed(alive(NODE_B, 7002, 1L, 0L), T0);
        transport.directFails = true;
        transport.indirectFails = true;
        assertThat(runtime.probeOnce(T0)).isEqualTo(SwimRuntime.ProbeOutcome.MARKED_SUSPECT);

        // 2.999s：仍为 SUSPECT。
        assertThat(runtime.tick(T0 + 2_999L)).isZero();
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.SUSPECT);
        // 满 3s：升级 DEAD，通知 onSourceDead，但还不驱逐。
        assertThat(runtime.tick(T0 + 3_000L)).isEqualTo(1);
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);
        assertThat(listener.deadEvents).containsExactly(NODE_B + ":DEAD");
        assertThat(listener.evictionEvents).isEmpty();
        // DEAD 后 2.999s：宽限期未到，不驱逐。
        assertThat(runtime.tick(T0 + 5_999L)).isZero();
        assertThat(listener.evictionEvents).isEmpty();
        // 满 3s 宽限：二次校验仍为 DEAD，执行驱逐且只通知一次。
        assertThat(runtime.tick(T0 + 6_000L)).isEqualTo(1);
        assertThat(listener.evictionEvents).containsExactly(NODE_B + ":DEAD");
        assertThat(runtime.tick(T0 + 7_000L)).isZero();
        assertThat(listener.evictionEvents).hasSize(1);
    }

    /** 宽限期排期中收到更高 incarnation 的 ALIVE：状态恢复并真正取消待执行驱逐。 */
    @Test
    void higherIncarnationAliveCancelsScheduledEvictionAndNotifiesRecovery() {
        runtime.addSeed(alive(NODE_B, 7002, 1L, 0L), T0);
        transport.directFails = true;
        transport.indirectFails = true;
        runtime.probeOnce(T0);
        runtime.tick(T0 + 3_000L);
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);

        // DEAD 宽限期内（+4s）收到更高 incarnation 的 ALIVE 反驳。
        MemberState refute = stateOf(NODE_B, 7002, 1L, 1L, MemberStatus.ALIVE);
        SwimRuntime.GossipOutcome outcome = runtime.handleGossip(
                new GossipMessage(refute, Collections.singletonList(refute), T0 + 4_000L), T0 + 4_000L);

        assertThat(outcome.selfRefuted()).isFalse();
        assertThat(outcome.evictionCanceled()).isTrue();
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.ALIVE);
        assertThat(runtime.member(NODE_B).incarnation()).isEqualTo(1L);
        assertThat(listener.recoveredEvents).containsExactly(NODE_B + ":ALIVE");
        // 越过原驱逐排期时刻：因排期已取消，绝不能再触发驱逐。
        assertThat(runtime.tick(T0 + 6_000L)).isZero();
        assertThat(listener.evictionEvents).isEmpty();
    }

    /** 同代次普通 ALIVE 不能擦除 SUSPECT/DEAD 证据（必须靠更高 incarnation 反驳）。 */
    @Test
    void sameGenerationAliveCannotEraseSuspectOrDead() {
        runtime.addSeed(alive(NODE_B, 7002, 1L, 0L), T0);
        transport.directFails = true;
        transport.indirectFails = true;
        runtime.probeOnce(T0);
        MemberState sameGenAlive = stateOf(NODE_B, 7002, 1L, 0L, MemberStatus.ALIVE);

        // 同代次 ALIVE 不能清除 SUSPECT。
        SwimRuntime.GossipOutcome suspectOutcome = runtime.handleGossip(
                new GossipMessage(sameGenAlive, Collections.<MemberState>emptyList(), T0 + 100L), T0 + 100L);
        assertThat(suspectOutcome.evictionCanceled()).isFalse();
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.SUSPECT);

        // 升级 DEAD 后再收同代次 ALIVE，仍然保持 DEAD，驱逐照常执行。
        runtime.tick(T0 + 3_000L);
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);
        SwimRuntime.GossipOutcome deadOutcome = runtime.handleGossip(
                new GossipMessage(sameGenAlive, Collections.<MemberState>emptyList(), T0 + 4_000L), T0 + 4_000L);
        assertThat(deadOutcome.evictionCanceled()).isFalse();
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);
        assertThat(runtime.tick(T0 + 6_000L)).isEqualTo(1);
        assertThat(listener.evictionEvents).containsExactly(NODE_B + ":DEAD");
    }

    /** Gossip 载荷里出现关于本节点的 SUSPECT 证据：本地递增 incarnation 反驳并保持 ALIVE。 */
    @Test
    void gossipSuspectAboutSelfTriggersHigherIncarnationRefutation() {
        // 对端转发了一条“node-a 同代次 SUSPECT”的谣言。
        MemberState selfSuspect = stateOf(SELF, 7001, 1L, 0L, MemberStatus.SUSPECT);
        SwimRuntime.GossipOutcome outcome = runtime.handleGossip(
                new GossipMessage(selfSuspect, Collections.<MemberState>emptyList(), T0), T0);

        assertThat(outcome.selfRefuted()).isTrue();
        assertThat(runtime.localState().incarnation()).isEqualTo(1L);
        assertThat(runtime.localState().status()).isEqualTo(MemberStatus.ALIVE);
        assertThat(runtime.localState().upEpoch()).isEqualTo(1L);
        // 反驳只递增 incarnation，AP epoch 保持不变（绝不触发 AP 新 epoch 清理）。
        assertThat(runtime.localState().apEpoch()).isEqualTo(10L);
        // 后续 gossip 载荷携带新的 incarnation。
        assertThat(runtime.gossipMessage(T0 + 1L).sender().incarnation()).isEqualTo(1L);

        // 关于自己的 ALIVE 载荷不会触发无意义反驳。
        MemberState selfAlive = stateOf(SELF, 7001, 1L, 1L, MemberStatus.ALIVE);
        assertThat(runtime.handleGossip(
                new GossipMessage(selfAlive, Collections.<MemberState>emptyList(), T0 + 2L), T0 + 2L)
                .selfRefuted()).isFalse();
        assertThat(runtime.localState().incarnation()).isEqualTo(1L);
    }

    /** DEAD 谣言只在 6s 保留窗口内继续传播；超窗到达的陈旧 DEAD 证据被丢弃。 */
    @Test
    void deadEvidenceRespectsSixSecondGossipWindow() {
        runtime.addSeed(alive(NODE_B, 7002, 1L, 0L), T0);
        transport.directFails = true;
        transport.indirectFails = true;
        runtime.probeOnce(T0);
        runtime.tick(T0 + 3_000L);
        assertThat(runtime.gossipMessage(T0 + 9_000L).members()).hasSize(1);
        // 超过 deadAt(+3s) + 6s = +9s 后，不再主动携带该 DEAD 证据，但本地仍保留 DEAD。
        assertThat(runtime.gossipMessage(T0 + 9_001L).members()).isEmpty();
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);

        // 新节点收到一条发送于 7s 前、携带 DEAD 证据的消息：超窗，丢弃。
        SwimRuntime fresh = new SwimRuntime(SELF, "10.0.0.1", 7001, 10L, 1L, RegistryConfig.defaults(),
                new RecordingTransport(), new RecordingListener(), clock);
        MemberState deadB = stateOf(NODE_B, 7002, 1L, 0L, MemberStatus.DEAD);
        fresh.handleGossip(new GossipMessage(deadB, Collections.singletonList(deadB), T0 - 7_000L), T0);
        assertThat(fresh.member(NODE_B)).isNull();
        // 窗口内到达的 DEAD 证据正常生效并排期驱逐。
        fresh.handleGossip(new GossipMessage(deadB, Collections.singletonList(deadB), T0 - 3_000L), T0);
        assertThat(fresh.member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);
    }

    /** 更高 upEpoch 的 ALIVE 无条件覆盖旧 DEAD 并取消驱逐排期。 */
    @Test
    void higherUpEpochAliveOverridesDeadAndCancelsEviction() {
        runtime.addSeed(alive(NODE_B, 7002, 1L, 5L), T0);
        transport.directFails = true;
        transport.indirectFails = true;
        runtime.probeOnce(T0);
        runtime.tick(T0 + 3_000L);
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.DEAD);

        MemberState newProcess = stateOf(NODE_B, 7002, 2L, 0L, MemberStatus.ALIVE);
        SwimRuntime.GossipOutcome outcome = runtime.handleGossip(
                new GossipMessage(newProcess, Collections.<MemberState>emptyList(), T0 + 3_500L), T0 + 3_500L);

        assertThat(outcome.evictionCanceled()).isTrue();
        assertThat(runtime.member(NODE_B).status()).isEqualTo(MemberStatus.ALIVE);
        assertThat(runtime.member(NODE_B).upEpoch()).isEqualTo(2L);
        assertThat(runtime.tick(T0 + 6_000L)).isZero();
        assertThat(listener.evictionEvents).isEmpty();
    }

    /** Gossip 目标选择受 fanout 限制、排除 DEAD 成员，并且多轮轮转覆盖全部存活成员。 */
    @Test
    void gossipTargetsAreBoundedByFanoutAndRotate() {
        for (int i = 0; i < 5; i++) {
            runtime.addSeed(alive("node-" + (char) ('b' + i), 7002 + i, 1L, 0L), T0);
        }
        List<String> first = runtime.selectGossipTargets(T0);
        assertThat(first).hasSize(3);
        List<String> second = runtime.selectGossipTargets(T0);
        assertThat(second).hasSize(3);
        List<String> union = new ArrayList<String>(first);
        for (String target : second) {
            if (!union.contains(target)) {
                union.add(target);
            }
        }
        assertThat(union).hasSize(5);

        // 把其中一个成员标为 DEAD：不再作为 gossip 目标。
        runtime.addSeed(alive("node-x", 7010, 1L, 0L), T0);
        MemberState deadX = stateOf("node-x", 7010, 1L, 1L, MemberStatus.DEAD);
        runtime.handleGossip(new GossipMessage(deadX, Collections.<MemberState>emptyList(), T0), T0);
        for (int i = 0; i < 10; i++) {
            assertThat(runtime.selectGossipTargets(T0)).doesNotContain("node-x");
        }
    }

    /** 可编程成员传输替身：记录调用并按要求返回成功/失败。 */
    private static final class RecordingTransport implements MembershipTransport {
        /** 直接探测是否全部成功。 */
        boolean nextDirectSuccess;
        /** 直接探测是否全部失败（优先于 nextDirectSuccess 的判断流程由测试显式设置）。 */
        boolean directFails;
        /** 间接探测是否全部失败。 */
        boolean indirectFails;
        /** 仅该代理节点的间接探测返回成功；null 表示不指定。 */
        String indirectSuccessProxy;
        /** 直接探测目标记录。 */
        final List<String> directCalls = new ArrayList<String>();
        /** 间接探测调用的代理节点记录。 */
        final List<String> indirectProxies = new ArrayList<String>();
        /** 间接探测调用记录（proxy->target）。 */
        final List<String> indirectCalls = new ArrayList<String>();

        @Override
        public PingResult ping(String targetNodeId, String host, int port, boolean proxy, String requesterNodeId) {
            directCalls.add(targetNodeId);
            if (directFails) {
                return PingResult.failure("timeout");
            }
            if (nextDirectSuccess) {
                return PingResult.success(targetNodeId, 1L, 0L, T0);
            }
            return PingResult.failure("no response");
        }

        @Override
        public PingResult pingVia(String proxyNodeId, String targetNodeId, String host, int port,
                                  String requesterNodeId) {
            indirectProxies.add(proxyNodeId);
            indirectCalls.add(proxyNodeId + "->" + targetNodeId);
            if (indirectFails) {
                return PingResult.failure("proxy failed");
            }
            if (indirectSuccessProxy == null || indirectSuccessProxy.equals(proxyNodeId)) {
                return PingResult.success(targetNodeId, 1L, 0L, T0);
            }
            return PingResult.failure("proxy failed");
        }

        @Override
        public GossipMessage gossip(String peerNodeId, GossipMessage request) {
            return null;
        }
    }

    /** 记录所有成员事件的监听器替身。 */
    private static final class RecordingListener implements SwimListener {
        /** 状态变化记录，格式 {@code nodeId:NEW<-PREVIOUS}。 */
        final List<String> statusChanges = new ArrayList<String>();
        /** onSourceDead 事件记录。 */
        final List<String> deadEvents = new ArrayList<String>();
        /** onSourceEvictionDue 事件记录。 */
        final List<String> evictionEvents = new ArrayList<String>();
        /** onSourceRecovered 事件记录。 */
        final List<String> recoveredEvents = new ArrayList<String>();

        @Override
        public void onMemberStatusChanged(MemberState member, MemberStatus previous) {
            statusChanges.add(member.nodeId() + ":" + member.status() + "<-" + previous);
        }

        @Override
        public void onSourceDead(MemberState member) {
            deadEvents.add(member.nodeId() + ":" + member.status());
        }

        @Override
        public void onSourceEvictionDue(MemberState member) {
            evictionEvents.add(member.nodeId() + ":" + member.status());
        }

        @Override
        public void onSourceRecovered(MemberState member) {
            recoveredEvents.add(member.nodeId() + ":" + member.status());
        }
    }
}

