package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link NodeEpochStore} 与 {@link NodeEpochBootstrap} 单测。
 *
 * <p>覆盖：首次创建、重启自动单调递增（含时钟回拨）、显式 epoch/upEpoch 回退拒绝、
 * 数据目录与 nodeId 绑定、损坏状态文件拒绝、启动选项回填与未配置 dataDir 的无状态兼容。</p>
 */
class NodeEpochStoreTest {
    /** JUnit 临时目录（每个用例独立，避免用例间污染）。 */
    @TempDir
    Path tempDir;

    /** 首次启动创建状态文件；重启即使时钟回拨也严格递增 epoch/upEpoch。 */
    @Test
    void allocatesMonotonicEpochAcrossRestartsEvenWhenClockMovesBackward() {
        NodeEpochStore store = NodeEpochStore.open(tempDir);
        assertThat(store.readState()).isNull();

        NodeEpochStore.NodeEpochAllocation first = store.allocate("node-a", null, null, 1_000_000L);
        assertThat(first.created()).isTrue();
        assertThat(first.previous()).isNull();
        assertThat(first.current().nodeId()).isEqualTo("node-a");
        assertThat(first.current().epoch()).isEqualTo(1_000_000L);
        assertThat(first.current().upEpoch()).isEqualTo(1_000_000L);
        assertThat(first.current().updatedAtMs()).isEqualTo(1_000_000L);
        assertThat(Files.exists(store.stateFile())).isTrue();
        assertThat(store.readState().epoch()).isEqualTo(1_000_000L);

        // 同一时刻重启：epoch/upEpoch 仍必须严格 +1。
        NodeEpochStore.NodeEpochAllocation second = store.allocate("node-a", null, null, 1_000_000L);
        assertThat(second.created()).isFalse();
        assertThat(second.previous().epoch()).isEqualTo(1_000_000L);
        assertThat(second.current().epoch()).isEqualTo(1_000_001L);
        assertThat(second.current().upEpoch()).isEqualTo(1_000_001L);

        // 时钟回拨到更早时间：仍取 persisted+1，不允许回退。
        NodeEpochStore.NodeEpochAllocation third = store.allocate("node-a", null, null, 500_000L);
        assertThat(third.current().epoch()).isEqualTo(1_000_002L);
        assertThat(third.current().upEpoch()).isEqualTo(1_000_002L);
        assertThat(third.current().updatedAtMs()).isEqualTo(500_000L);
    }

    /** 显式 epoch/upEpoch 必须严格大于已持久化水位；更大的显式值会被持久化。 */
    @Test
    void explicitEpochAndUpEpochMustStrictlyIncrease() {
        NodeEpochStore store = NodeEpochStore.open(tempDir);
        store.allocate("node-a", null, null, 1_000_000L);

        assertThatThrownBy(() -> store.allocate("node-a", 1_000_000L, null, 1_000_001L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("rollback")
                .hasMessageContaining("new nodeId");
        assertThatThrownBy(() -> store.allocate("node-a", 999_999L, null, 1_000_001L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("rollback");

        NodeEpochStore.NodeEpochAllocation advanced = store.allocate("node-a", 1_000_010L, null, 1_000_001L);
        assertThat(advanced.current().epoch()).isEqualTo(1_000_010L);
        // 未显式传 upEpoch：取 max(epoch, previous.upEpoch + 1) = 1_000_010。
        assertThat(advanced.current().upEpoch()).isEqualTo(1_000_010L);

        assertThatThrownBy(() -> store.allocate("node-a", null, 1_000_010L, 1_000_020L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("upEpoch rollback");
        NodeEpochStore.NodeEpochAllocation explicitUp = store.allocate("node-a", null, 1_000_100L, 1_000_020L);
        assertThat(explicitUp.current().epoch()).isEqualTo(1_000_020L);
        assertThat(explicitUp.current().upEpoch()).isEqualTo(1_000_100L);
    }

    /** 之前显式设置过更高 upEpoch 时，后续自动分配 upEpoch 仍保持在其之上且不小于 epoch。 */
    @Test
    void autoUpEpochStaysAbovePreviouslyHigherUpEpoch() {
        NodeEpochStore store = NodeEpochStore.open(tempDir);
        NodeEpochStore.NodeEpochAllocation first = store.allocate("node-a", 5L, 100L, 1_000L);
        assertThat(first.current().epoch()).isEqualTo(5L);
        assertThat(first.current().upEpoch()).isEqualTo(100L);

        NodeEpochStore.NodeEpochAllocation second = store.allocate("node-a", null, null, 2_000L);
        assertThat(second.current().epoch()).isEqualTo(2_000L);
        assertThat(second.current().upEpoch()).isEqualTo(2_000L);
    }

    /** 数据目录与 nodeId 强绑定：其它 nodeId 复用同一目录必须启动失败。 */
    @Test
    void rejectsDataDirectoryBoundToDifferentNodeId() {
        NodeEpochStore store = NodeEpochStore.open(tempDir);
        store.allocate("node-a", null, null, 1_000L);

        assertThatThrownBy(() -> store.allocate("node-b", null, null, 2_000L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("belongs to nodeId=node-a")
                .hasMessageContaining("node-b");
        // 校验失败不得覆盖原状态。
        assertThat(store.readState().nodeId()).isEqualTo("node-a");
    }

    /** 损坏或版本不支持的状态文件必须失败启动，不能静默覆盖导致水位丢失。 */
    @Test
    void rejectsCorruptOrUnsupportedStateFile() throws IOException {
        Path stateFile = tempDir.resolve(NodeEpochStore.STATE_FILE_NAME);
        Files.write(stateFile, "not-a-valid-line\n".getBytes(StandardCharsets.UTF_8));
        NodeEpochStore store = NodeEpochStore.open(tempDir);
        assertThatThrownBy(store::readState)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("corrupt epoch state file");

        Files.write(stateFile, ("formatVersion=99\nnodeId=bm9kZS1h\nepoch=1\nupEpoch=1\nupdatedAtMs=1\n")
                .getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(store::readState)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unsupported epoch state formatVersion=99");
    }

    /** 启动引导：配置 dataDir 时解析并回填 epoch/upEpoch；未配置时原样返回选项。 */
    @Test
    void bootstrapResolvesEpochWhenDataDirConfigured() {
        ManualClock clock = new ManualClock(2_000_000L);
        // 使用 Builder 等价构造“CLI 未显式指定 epoch + 配置 dataDir”的启动选项（CLI 解析由 ServerArgsTest 单独覆盖）。
        ServerOptions parsed = ServerOptions.builder()
                .nodeId("node-a")
                .defaultEpoch(1_000_000L)
                .dataDir(tempDir.toString())
                .build();
        assertThat(parsed.dataDir()).isEqualTo(tempDir.toString());
        assertThat(parsed.epochExplicit()).isFalse();
        assertThat(parsed.upEpochExplicit()).isFalse();

        ServerOptions resolved = NodeEpochBootstrap.resolve(parsed, clock);
        assertThat(resolved.epoch()).isEqualTo(2_000_000L);
        assertThat(resolved.upEpoch()).isEqualTo(2_000_000L);
        assertThat(NodeEpochStore.open(tempDir).readState().epoch()).isEqualTo(2_000_000L);

        // 第二次以更早的默认 epoch 启动：自动分配仍推进到 persisted+1。
        ServerOptions parsedAgain = ServerOptions.builder()
                .nodeId("node-a")
                .defaultEpoch(1_000_000L)
                .dataDir(tempDir.toString())
                .build();
        ServerOptions resolvedAgain = NodeEpochBootstrap.resolve(parsedAgain, new ManualClock(1_000_000L));
        assertThat(resolvedAgain.epoch()).isEqualTo(2_000_001L);
        assertThat(resolvedAgain.upEpoch()).isEqualTo(2_000_001L);

        // CLI 显式传入更小 epoch 必须被拒绝。
        ServerOptions rollback = ServerOptions.builder()
                .nodeId("node-a")
                .epoch(5L)
                .dataDir(tempDir.toString())
                .build();
        assertThat(rollback.epochExplicit()).isTrue();
        assertThatThrownBy(() -> NodeEpochBootstrap.resolve(rollback, new ManualClock(1_000L)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("rollback");

        // 未配置 dataDir：保持无状态旧行为，原样返回同一对象。
        ServerOptions stateless = ServerOptions.builder()
                .nodeId("node-a")
                .defaultEpoch(1_000_000L)
                .build();
        assertThat(stateless.dataDir()).isNull();
        assertThat(NodeEpochBootstrap.resolve(stateless, clock)).isSameAs(stateless);
    }
}
