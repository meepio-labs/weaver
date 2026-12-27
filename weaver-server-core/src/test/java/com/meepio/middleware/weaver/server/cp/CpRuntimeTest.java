package com.meepio.middleware.weaver.server.cp;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.raft.codec.CpWritePayloadCodec;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CpRuntime} 单测：验证 CP 运行时能装配单节点 Raft、选出 Leader、执行真实 CP 写，
 * 并把结果同步到注入推送链路的投影缓存。
 */
class CpRuntimeTest {
    /** JUnit 临时目录：每个用例独立 dataDir，避免 Raft 日志互相污染。 */
    @TempDir
    Path tempDir;

    /** 申请一个本地空闲端口用于 CP Raft RPC。 */
    private static int freePort() throws IOException {
        ServerSocket socket = new ServerSocket(0);
        try {
            return socket.getLocalPort();
        } finally {
            socket.close();
        }
    }

    /** 构造启用 CP 的启动选项（单节点 Raft 组）。 */
    private ServerOptions cpOptions() throws IOException {
        return ServerOptions.builder()
                .nodeId("node-cp")
                .epoch(1L)
                .host("127.0.0.1")
                .port(0)
                .config(RegistryConfig.defaults())
                .cpEnabled(true)
                .cpDataDir(tempDir.resolve("cp-raft").toString())
                .cpGroupId("weaver-cp-test-" + UUID.randomUUID())
                .cpPeerId("127.0.0.1:" + freePort())
                .build();
    }

    /** 轮询等待单节点选主成功，超时直接失败。 */
    private static void awaitLeader(CpRuntime runtime, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (runtime.raftNode().isLeader()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("CP raft node did not become leader within " + timeoutMs + " ms");
    }

    /** 启动单节点 CP 运行时后可完成真实写，投影缓存与状态同步更新。 */
    @Test
    void startsSingleNodeAndAppliesCpWriteToProjectionCache() throws Exception {
        ManualClock clock = new ManualClock(2_000_000L);
        ApEngine engine = new ApEngine("node-cp", 1L, RegistryConfig.defaults(), clock, null);
        CpRuntime runtime = new CpRuntime(engine, cpOptions(), clock);
        runtime.start();
        try {
            awaitLeader(runtime, 15_000L);
            byte[] payload = CpWritePayloadCodec.encode(NamespaceWrite.of("prod", "production", true));
            CpWriteOutcome outcome = runtime.controlService().write(
                    CpWriteInput.of("PUT_NAMESPACE", payload, "idem-cp-runtime-1", "", ""));

            assertThat(outcome.result().success()).isTrue();
            assertThat(runtime.projectionCache().state().namespaces()).containsKey("prod");
            assertThat(runtime.projectionCache().appliedIndex()).isEqualTo(outcome.result().cpRev());
        } finally {
            runtime.stop();
        }
    }

    /** stop 幂等；关闭后禁止再次启动；未启用 CP 的选项构造即失败。 */
    @Test
    void stopIsIdempotentAndRejectsRestart() throws Exception {
        ManualClock clock = new ManualClock(2_000_000L);
        ApEngine engine = new ApEngine("node-cp", 1L, RegistryConfig.defaults(), clock, null);
        CpRuntime runtime = new CpRuntime(engine, cpOptions(), clock);
        runtime.start();
        runtime.stop();
        runtime.stop();

        assertThatThrownBy(runtime::start).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stopped");

        ServerOptions disabled = ServerOptions.builder().nodeId("node-a").epoch(1L).build();
        assertThatThrownBy(() -> new CpRuntime(engine, disabled, clock))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not enabled");
    }
}
