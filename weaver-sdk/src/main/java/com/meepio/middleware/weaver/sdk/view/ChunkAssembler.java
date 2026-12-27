package com.meepio.middleware.weaver.sdk.view;

import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;

import java.util.Arrays;
import java.util.Objects;

/**
 * 快照分片重组器：把服务端按 {@code snapshotChunkBytes} 切分的快照分片（推送帧或主动拉取分片）
 * 重组为完整 payload，并在完成时校验 SHA-256 校验和。
 *
 * <p>状态机与边界规则：</p>
 * <ul>
 *   <li>首次收到分片或 {@code snapshotId} 变化时开启新一轮重组；切换 snapshotId 会丢弃上一轮未完成分片；</li>
 *   <li>同一轮内 {@code chunkCount} 与 {@code checksum} 必须保持一致，否则判定为完整性错误；</li>
 *   <li>重复到达的同一 {@code chunkIndex} 直接忽略（保留先到分片），不会重复计字节；</li>
 *   <li>分片数量上限由构造参数约束，防止异常服务端响应导致数组膨胀；</li>
 *   <li>所有分片集齐后按索引顺序拼接并校验 SHA-256，失败时清空状态并抛
 *       {@link SnapshotIntegrityException}，调用方应触发完整快照拉取。</li>
 * </ul>
 *
 * <p>线程安全：所有公开方法以对象内置锁同步；实例只服务于单个订阅/单次拉取，禁止跨服务复用。</p>
 */
public final class ChunkAssembler {
    /** 单次快照允许的最大分片数。 */
    private final int maxChunks;
    /** 当前正在重组的分片标识；null 表示没有进行中的重组。 */
    private String snapshotId;
    /** 当前快照总分片数。 */
    private int chunkCount;
    /** 当前快照整体校验和（SHA-256 十六进制）。 */
    private String checksum;
    /** 分片内容数组，长度等于 chunkCount；未收到的槽位为 null。 */
    private byte[][] chunks;
    /** 分片是否已收到的标记数组，用于识别重复分片。 */
    private boolean[] received;
    /** 已收到的不重复分片数量。 */
    private int receivedCount;
    /** 已累计的分片字节数，用于完成时一次性分配精确数组。 */
    private long totalBytes;

    /**
     * 构造分片重组器。
     *
     * @param maxChunks 单个快照允许的最大分片数，必须为正数
     */
    public ChunkAssembler(int maxChunks) {
        if (maxChunks <= 0) {
            throw new IllegalArgumentException("maxChunks must be positive");
        }
        this.maxChunks = maxChunks;
    }

    /**
     * 接收一个分片：未集齐返回 null；集齐并校验通过返回完整 payload 字节数组。
     *
     * <p>处理流程：校验元数据 -> 必要时切换/开启快照轮次 -> 忽略重复分片并登记新分片 ->
     * 未集齐直接返回 -> 集齐后拼接、校验 SHA-256、清空状态并返回。</p>
     *
     * @param snapshotId 快照标识，不能为空
     * @param chunkIndex 分片序号，范围 {@code [0, chunkCount)}
     * @param chunkCount 总分片数，范围 {@code [1, maxChunks]}
     * @param checksum   整体 SHA-256 十六进制校验和，不能为空
     * @param payload    分片字节，不能为 null（空分片允许零长度数组）
     * @return 集齐并通过校验时的完整 payload；否则返回 null
     * @throws SnapshotIntegrityException 分片元数据非法、不一致或校验失败时（并已重置状态）
     */
    public synchronized byte[] addChunk(String snapshotId, int chunkIndex, int chunkCount, String checksum,
                                        byte[] payload) {
        // 1. 基础元数据校验：非法分片无法参与重组，直接判定完整性错误。
        if (snapshotId == null || snapshotId.isEmpty()) {
            reset();
            throw new SnapshotIntegrityException("snapshotId is required");
        }
        if (chunkCount <= 0 || chunkCount > maxChunks) {
            reset();
            throw new SnapshotIntegrityException("invalid chunkCount: " + chunkCount);
        }
        if (chunkIndex < 0 || chunkIndex >= chunkCount) {
            reset();
            throw new SnapshotIntegrityException("chunkIndex out of range: " + chunkIndex + "/" + chunkCount);
        }
        if (checksum == null || checksum.isEmpty()) {
            reset();
            throw new SnapshotIntegrityException("checksum is required");
        }
        if (payload == null) {
            reset();
            throw new SnapshotIntegrityException("chunk payload is required");
        }

        // 2. 轮次切换：首次接收或 snapshotId 变化时丢弃旧轮次。
        if (this.snapshotId == null || !this.snapshotId.equals(snapshotId)) {
            reset();
            this.snapshotId = snapshotId;
            this.chunkCount = chunkCount;
            this.checksum = checksum;
            this.chunks = new byte[chunkCount][];
            this.received = new boolean[chunkCount];
        } else if (this.chunkCount != chunkCount || !Objects.equals(this.checksum, checksum)) {
            // 同一 snapshotId 的分片元数据不一致：无法可靠重组，按完整性错误回退。
            reset();
            throw new SnapshotIntegrityException("inconsistent chunk metadata for snapshot " + snapshotId);
        }

        // 3. 重复分片：保留先到内容，不重复累计字节数。
        if (received[chunkIndex]) {
            return null;
        }
        chunks[chunkIndex] = payload;
        received[chunkIndex] = true;
        receivedCount++;
        totalBytes += payload.length;

        // 4. 尚未集齐：继续等待后续分片。
        if (receivedCount < chunkCount) {
            return null;
        }

        // 5. 集齐：按索引顺序拼接。超过 int 上限视为异常响应，避免溢出分配错误数组。
        if (totalBytes > Integer.MAX_VALUE) {
            reset();
            throw new SnapshotIntegrityException("snapshot payload too large: " + totalBytes);
        }
        byte[] assembled = new byte[(int) totalBytes];
        int offset = 0;
        for (int i = 0; i < chunkCount; i++) {
            byte[] chunk = chunks[i];
            System.arraycopy(chunk, 0, assembled, offset, chunk.length);
            offset += chunk.length;
        }
        String expected = this.checksum;
        // 无论校验成功与否都先清空状态，保证下一次快照从干净状态开始。
        reset();
        String actual = StableSerializer.sha256Hex(assembled);
        if (!expected.equals(actual)) {
            throw new SnapshotIntegrityException(
                    "snapshot checksum mismatch: expected " + expected + ", actual " + actual);
        }
        return assembled;
    }

    /**
     * 清空当前重组状态，释放分片引用。可在连接切换、拉取失败或关闭时主动调用。
     */
    public synchronized void reset() {
        snapshotId = null;
        chunkCount = 0;
        checksum = null;
        chunks = null;
        received = null;
        receivedCount = 0;
        totalBytes = 0L;
    }

    /** @return 是否存在尚未完成的重组轮次 */
    public synchronized boolean isInProgress() {
        return snapshotId != null;
    }

    /** @return 当前进行中的快照标识；无进行中轮次时返回 null */
    public synchronized String currentSnapshotId() {
        return snapshotId;
    }

    /** @return 当前轮次已收到的分片数量 */
    public synchronized int receivedChunks() {
        return receivedCount;
    }

    /** 仅用于测试/排障：复制当前已收到分片索引，避免暴露内部数组。 */
    synchronized int[] receivedIndexes() {
        if (received == null) {
            return new int[0];
        }
        int[] indexes = new int[receivedCount];
        int cursor = 0;
        for (int i = 0; i < received.length; i++) {
            if (received[i]) {
                indexes[cursor++] = i;
            }
        }
        return Arrays.copyOf(indexes, cursor);
    }
}
