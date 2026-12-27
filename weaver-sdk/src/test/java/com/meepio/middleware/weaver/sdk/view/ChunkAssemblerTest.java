package com.meepio.middleware.weaver.sdk.view;

import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ChunkAssembler} 单元测试：覆盖分片乱序、重复、轮次切换、元数据一致性与校验和失败回退。
 */
class ChunkAssemblerTest {
    /** 乱序与重复分片：重复分片被忽略，集齐后按索引顺序还原并校验通过。 */
    @Test
    void assemblesOutOfOrderChunksAndIgnoresDuplicates() {
        ChunkAssembler assembler = new ChunkAssembler(8);
        byte[] part0 = "hello ".getBytes(StandardCharsets.UTF_8);
        byte[] part1 = "weaver ".getBytes(StandardCharsets.UTF_8);
        byte[] part2 = "registry".getBytes(StandardCharsets.UTF_8);
        String checksum = StableSerializer.sha256Hex(concat(part0, part1, part2));

        assertThat(assembler.addChunk("s1", 2, 3, checksum, part2)).isNull();
        assertThat(assembler.isInProgress()).isTrue();
        assertThat(assembler.currentSnapshotId()).isEqualTo("s1");
        assertThat(assembler.receivedChunks()).isEqualTo(1);
        // 重复分片 2：忽略，不重复计数。
        assertThat(assembler.addChunk("s1", 2, 3, checksum, part2)).isNull();
        assertThat(assembler.receivedChunks()).isEqualTo(1);
        assertThat(assembler.addChunk("s1", 0, 3, checksum, part0)).isNull();
        byte[] assembled = assembler.addChunk("s1", 1, 3, checksum, part1);

        assertThat(new String(assembled, StandardCharsets.UTF_8)).isEqualTo("hello weaver registry");
        assertThat(assembler.isInProgress()).isFalse();
        assertThat(assembler.receivedChunks()).isZero();
    }

    /** snapshotId 变化时丢弃上一轮未完成分片，直接开始新一轮。 */
    @Test
    void switchingSnapshotIdDiscardsPreviousRound() {
        ChunkAssembler assembler = new ChunkAssembler(4);
        byte[] payload = "new-view".getBytes(StandardCharsets.UTF_8);
        String checksum = StableSerializer.sha256Hex(payload);

        assertThat(assembler.addChunk("old", 0, 2, checksum, new byte[]{1, 2, 3})).isNull();
        assertThat(assembler.receivedChunks()).isEqualTo(1);

        byte[] result = assembler.addChunk("new", 0, 1, checksum, payload);

        assertThat(result).isEqualTo(payload);
    }

    /** 同一轮内 chunkCount 或 checksum 不一致：判定完整性错误并重置状态。 */
    @Test
    void rejectsInconsistentMetadataWithinSameSnapshot() {
        ChunkAssembler assembler = new ChunkAssembler(4);
        byte[] payload = new byte[]{1};
        String checksum = StableSerializer.sha256Hex(payload);
        assembler.addChunk("s1", 0, 2, checksum, payload);

        assertThatThrownBy(() -> assembler.addChunk("s1", 1, 3, checksum, payload))
                .isInstanceOf(SnapshotIntegrityException.class)
                .hasMessageContaining("inconsistent");
        assertThat(assembler.isInProgress()).isFalse();

        byte[] other = new byte[]{2};
        String otherChecksum = StableSerializer.sha256Hex(other);
        assembler.addChunk("s2", 0, 2, otherChecksum, other);
        assertThatThrownBy(() -> assembler.addChunk("s2", 1, 2, checksum, other))
                .isInstanceOf(SnapshotIntegrityException.class);
        assertThat(assembler.isInProgress()).isFalse();
    }

    /** 集齐后校验和不匹配：抛出完整性异常并重置为干净状态。 */
    @Test
    void rejectsChecksumMismatchAndResets() {
        ChunkAssembler assembler = new ChunkAssembler(4);
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
        String wrongChecksum = StableSerializer.sha256Hex("other".getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> assembler.addChunk("s1", 0, 1, wrongChecksum, payload))
                .isInstanceOf(SnapshotIntegrityException.class)
                .hasMessageContaining("checksum");
        assertThat(assembler.isInProgress()).isFalse();
        assertThat(assembler.receivedChunks()).isZero();
    }

    /** 基础元数据非法（缺 id/校验和、越界、超上限）一律触发完整性异常。 */
    @Test
    void rejectsInvalidChunkMetadata() {
        ChunkAssembler assembler = new ChunkAssembler(2);
        byte[] payload = new byte[]{1};
        String checksum = StableSerializer.sha256Hex(payload);

        assertThatThrownBy(() -> assembler.addChunk("", 0, 1, checksum, payload))
                .isInstanceOf(SnapshotIntegrityException.class);
        assertThatThrownBy(() -> assembler.addChunk("s", 0, 0, checksum, payload))
                .isInstanceOf(SnapshotIntegrityException.class);
        assertThatThrownBy(() -> assembler.addChunk("s", 0, 3, checksum, payload))
                .isInstanceOf(SnapshotIntegrityException.class);
        assertThatThrownBy(() -> assembler.addChunk("s", 2, 2, checksum, payload))
                .isInstanceOf(SnapshotIntegrityException.class);
        assertThatThrownBy(() -> assembler.addChunk("s", 0, 1, "", payload))
                .isInstanceOf(SnapshotIntegrityException.class);
        assertThatThrownBy(() -> assembler.addChunk("s", 0, 1, checksum, null))
                .isInstanceOf(SnapshotIntegrityException.class);
    }

    /** 显式 reset 可丢弃进行中的重组并释放分片引用。 */
    @Test
    void resetClearsInProgressState() {
        ChunkAssembler assembler = new ChunkAssembler(4);
        byte[] payload = new byte[]{1};
        assembler.addChunk("s1", 0, 2, "checksum", payload);

        assembler.reset();

        assertThat(assembler.isInProgress()).isFalse();
        assertThat(assembler.currentSnapshotId()).isNull();
        assertThat(assembler.receivedChunks()).isZero();
        assertThat(assembler.receivedIndexes()).isEmpty();
    }

    /** 构造参数 maxChunks 必须为正数。 */
    @Test
    void requiresPositiveMaxChunks() {
        assertThatThrownBy(() -> new ChunkAssembler(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChunkAssembler(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    /** 拼接字节数组：测试辅助，仅用于构造期望校验和。 */
    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] part : parts) {
            total += part.length;
        }
        byte[] result = new byte[total];
        int offset = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, result, offset, part.length);
            offset += part.length;
        }
        return result;
    }
}
