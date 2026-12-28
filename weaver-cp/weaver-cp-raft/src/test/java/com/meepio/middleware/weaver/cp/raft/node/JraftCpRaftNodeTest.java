package com.meepio.middleware.weaver.cp.raft.node;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.raft.config.CpRaftOptions;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyPolicy;
import com.meepio.middleware.weaver.cp.raft.internal.codec.CpCommandCodec;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * JRaft 单节点集成测试：真实启动内嵌 JRaft，验证 Leader 选举、提案与幂等重放、
 * 默认 ReadIndex、本地缓存读、LeaseRead 降级、参数校验与幂等关闭。
 */
class JraftCpRaftNodeTest {
    /** 测试命名空间。 */
    private static final String NAMESPACE = "ns";
    /** 测试服务键。 */
    private static final CpServiceKey SERVICE = CpServiceKey.of(NAMESPACE, "default", "service-a");
    /** 测试持久实例键。 */
    private static final CpInstanceKey INSTANCE = CpInstanceKey.of(SERVICE, "10.0.0.1", 8080);

    /** 当前测试启动的节点，用于每个用例后强制回收端口与线程。 */
    private JraftCpRaftNode node;

    /** 用例结束统一关闭节点，避免 RPC 端口与 JRaft 线程泄漏影响后续用例。 */
    @AfterEach
    void tearDown() {
        if (node != null) {
            node.shutdown();
            node = null;
        }
    }

    /** 单节点完整链路：选主、提案、幂等重放、ReadIndex、本地读与幂等关闭。 */
    @Test
    void singleNodeProposeReadAndShutdown(@TempDir Path tempDir) throws Exception {
        node = startSingleNode(tempDir, false);
        waitForLeader(node, 15000L);

        CpCommand command = instanceCommand("idem-1", 1000L);
        CpApplyResult first = node.propose(command);
        assertThat(first.replayed()).isFalse();
        assertThat(first.result().code()).isEqualTo(ErrorCode.OK);
        assertThat(first.result().cpRev()).isGreaterThanOrEqualTo(1L);
        assertThat(first.affectedServices()).containsExactly(SERVICE);

        // 相同幂等键重放：返回与首次完全一致的结果，不重复修改状态。
        CpApplyResult replay = node.propose(command);
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.result()).isEqualTo(first.result());
        assertThat(replay.affectedServices()).isEmpty();

        // 投影视图随 apply 更新，读路径可见持久实例。
        CpServiceProjection projection = node.projectionCache().state().projection(SERVICE);
        assertThat(projection.cpRev()).isGreaterThanOrEqualTo(1L);
        assertThat(projection.persistentInstances()).containsOnlyKeys(INSTANCE);
        PersistentInstance stored = node.stateMachine().stateMachine().persistentInstance(INSTANCE);
        assertThat(stored).isNotNull();
        assertThat(stored.weight()).isEqualTo(100);

        // 默认 ReadIndex 与本地缓存读均可返回不小于提案进度的索引。
        long readIndex = node.readIndex(ConsistencyLevel.READ_INDEX, 5000L);
        assertThat(readIndex).isGreaterThanOrEqualTo(node.appliedIndex());
        assertThat(node.readIndex(ConsistencyLevel.LOCAL_CACHE_READ, 1000L))
                .isEqualTo(node.appliedIndex());
        // LeaseRead 开关默认关闭：请求 LeaseRead 自动降级为 ReadIndex，而不是失败。
        assertThat(node.readIndex(ConsistencyLevel.LEASE_READ, 5000L)).isGreaterThanOrEqualTo(1L);
        // null 等价于默认 ReadIndex。
        assertThat(node.readIndex(null, 5000L)).isGreaterThanOrEqualTo(1L);

        // 提案超时必须为正数，非法参数统一映射 INVALID_ARGUMENT。
        assertThatThrownBy(() -> node.propose(command, 0L))
                .isInstanceOf(RegistryException.class)
                .satisfies(e -> assertThat(((RegistryException) e).code())
                        .isEqualTo(ErrorCode.INVALID_ARGUMENT));

        // 手动触发快照不应抛出异常（异步执行）。
        node.triggerSnapshot();

        assertThat(node.isStarted()).isTrue();
        assertThat(node.leaderId()).isNotNull();
        node.shutdown();
        // shutdown 幂等：重复调用安全；关闭后拒绝新提案。
        node.shutdown();
        assertThat(node.isStarted()).isFalse();
        assertThatThrownBy(() -> node.propose(command))
                .isInstanceOf(RegistryException.class)
                .satisfies(e -> assertThat(((RegistryException) e).code()).isEqualTo(ErrorCode.UNAVAILABLE));
    }

    /** 开启 LeaseRead 开关的节点同样可以完成提案与读（租约有效时走 LeaseBased，JRaft 内部自动兜底）。 */
    @Test
    void leaseReadEnabledNodeCanProposeAndRead(@TempDir Path tempDir) throws Exception {
        node = startSingleNode(tempDir, true);
        waitForLeader(node, 15000L);

        CpApplyResult result = node.propose(instanceCommand("idem-lease", 2000L));
        assertThat(result.result().code()).isEqualTo(ErrorCode.OK);
        long leaseReadIndex = node.readIndex(ConsistencyLevel.LEASE_READ, 5000L);
        assertThat(leaseReadIndex).isGreaterThanOrEqualTo(1L);
    }

    /**
     * 重启恢复测试：同一 dataDir、相同 groupId/peer 重启后，JRaft 通过日志重放恢复状态机与投影缓存，
     * 并且幂等表同样随日志重放恢复，重复 key 返回与首次完全一致的结果。
     */
    @Test
    void restartsFromSameDataDirAndRecoversAppliedState(@TempDir Path tempDir) throws Exception {
        String peer = "127.0.0.1:" + freePort();
        String groupId = "weaver-cp-restart-" + System.nanoTime();
        node = startNode(tempDir, peer, groupId, false);
        waitForLeader(node, 15000L);

        CpCommand command = instanceCommand("idem-restart", 3000L);
        CpApplyResult first = node.propose(command);
        assertThat(first.result().code()).isEqualTo(ErrorCode.OK);
        long firstCpRev = first.result().cpRev();
        node.shutdown();

        // 使用完全相同的 dataDir、peer 与 groupId 重启，验证 JRaft 日志重放恢复。
        node = startNode(tempDir, peer, groupId, false);
        waitForLeader(node, 15000L);
        // 选主完成后 JRaft 异步重放已提交日志，轮询等待 apply 追平首次提交索引。
        waitForApplied(node, firstCpRev, 15000L);
        assertThat(node.appliedIndex()).isGreaterThanOrEqualTo(firstCpRev);

        CpServiceProjection projection = node.projectionCache().state().projection(SERVICE);
        assertThat(projection.cpRev()).isEqualTo(firstCpRev);
        assertThat(projection.persistentInstances()).containsOnlyKeys(INSTANCE);

        // 幂等记录属于状态机状态：重启后重放同一 key 仍返回首次结果，不重复修改状态。
        CpApplyResult replay = node.propose(command);
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.result()).isEqualTo(first.result());
    }

    /** 启动单节点配置（临时目录 + 空闲端口）。 */
    private static JraftCpRaftNode startSingleNode(Path tempDir, boolean leaseReadEnabled) throws IOException {
        String groupId = "weaver-cp-test-" + System.nanoTime();
        return startNode(tempDir, "127.0.0.1:" + freePort(), groupId, leaseReadEnabled);
    }

    /** 按显式 peer/groupId 启动单节点，供重启恢复测试复用同一 Raft 组标识。 */
    private static JraftCpRaftNode startNode(Path tempDir, String peer, String groupId,
                                             boolean leaseReadEnabled) {
        CpRaftOptions options = CpRaftOptions.builder()
                .groupId(groupId)
                .selfPeerId(peer)
                .initialPeers(Collections.singletonList(peer))
                .dataDir(tempDir.resolve("raft"))
                .electionTimeoutMs(300)
                // 关闭自动快照，避免测试中后台快照线程干扰断言。
                .snapshotIntervalSecs(0)
                .proposeTimeoutMs(5000L)
                .readIndexTimeoutMs(5000L)
                .leaseReadEnabled(leaseReadEnabled)
                .build();
        IdempotencyPolicy policy = IdempotencyPolicy.of(86_400_000L, 1000, 64 * 1024);
        return JraftCpRaftNode.createAndStart(options, policy, new MetricsRegistry());
    }

    /** 轮询等待节点选主成功；超时直接失败，避免后续断言在不稳定状态下误判。 */
    private static void waitForLeader(CpRaftNode raftNode, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (raftNode.isLeader()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("CP raft node did not become leader within " + timeoutMs + " ms");
    }

    /** 轮询等待本地状态机 apply 进度追平目标索引（日志重放为异步过程）。 */
    private static void waitForApplied(CpRaftNode raftNode, long targetIndex, long timeoutMs)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (raftNode.appliedIndex() >= targetIndex) {
                return;
            }
            Thread.sleep(20L);
        }
        throw new AssertionError("CP raft node did not apply index " + targetIndex
                + " within " + timeoutMs + " ms, appliedIndex=" + raftNode.appliedIndex());
    }

    /** 申请一个当前空闲的本地端口供 JRaft RPC 使用。 */
    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    /** 构造一条持久实例写入命令。 */
    private static CpCommand instanceCommand(String idempotencyKey, long proposedAtMs) {
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-1", true, 100,
                Collections.singletonMap("version", "v1"), "http", "az1", "bj", "1.0.0", "default");
        return CpCommandCodec.createCommand("alice", idempotencyKey, proposedAtMs,
                PersistentInstanceWrite.of(INSTANCE, spec));
    }
}
