package com.meepio.middleware.weaver.server.bootstrap;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 节点 epoch 持久化存储：把 {@code nodeId / epoch / upEpoch} 原子落盘到数据目录，
 * 保证节点重启时 AP epoch 与 SWIM upEpoch 严格单调递增且不会误用其它节点的数据目录。
 *
 * <p>设计背景（设计基线 §3 / §20）：</p>
 * <ul>
 *   <li>epoch 是节点变更流的纪元标识，重启必须严格大于历史值；回退会被集群 {@code EpochRegistry}
 *       拒绝（{@code EPOCH_ROLLBACK}），且不能靠简单重试恢复，需要运维换新 {@code nodeId} 重新加入；</li>
 *   <li>数据目录丢失导致 epoch 水位丢失时，禁止静默用更小 epoch 启动，因此本存储把水位与
 *       {@code nodeId} 绑定在同一个 {@code epoch.state} 文件中；</li>
 *   <li>文件写入必须原子替换 + fsync，防止进程崩溃/掉电时留下半截文件导致下一次启动无法判断水位。</li>
 * </ul>
 *
 * <p>文件格式（UTF-8 文本，固定 5 行）：</p>
 * <pre>
 * formatVersion=1
 * nodeId=&lt;base64url(nodeId)&gt;
 * epoch=123
 * upEpoch=123
 * updatedAtMs=1700000000000
 * </pre>
 *
 * <p>冲突与回退保护：</p>
 * <ul>
 *   <li>数据目录中已存在其它 {@code nodeId} 的状态 → 拒绝启动（避免误用旧节点数据目录）；</li>
 *   <li>显式传入的 {@code epoch}/{@code upEpoch} 不大于已持久化值 → 拒绝启动（epoch 回退拒绝）；</li>
 *   <li>未显式传入时自动取 {@code max(当前时钟, 已持久化值 + 1)}，时钟回拨也不会回退 epoch。</li>
 * </ul>
 *
 * <p>线程安全：实例方法无共享可变状态，调用方应在启动阶段单线程调用；文件写入本身为原子替换。</p>
 *
 * @since 0.1.0
 */
public final class NodeEpochStore {
    /** 数据目录下的 epoch 状态文件名。 */
    public static final String STATE_FILE_NAME = "epoch.state";
    /** 当前状态文件格式版本。 */
    public static final String FORMAT_VERSION = "1";

    /** 数据目录。 */
    private final Path dataDir;
    /** 状态文件路径（{@code <dataDir>/epoch.state}）。 */
    private final Path stateFile;

    private NodeEpochStore(Path dataDir) {
        this.dataDir = dataDir;
        this.stateFile = dataDir.resolve(STATE_FILE_NAME);
    }

    /**
     * 打开指定数据目录对应的 epoch 状态存储（只构造路径，不创建目录、不写文件）。
     *
     * @param dataDir 数据目录，不能为空
     * @return epoch 状态存储
     */
    public static NodeEpochStore open(Path dataDir) {
        Objects.requireNonNull(dataDir, "dataDir");
        return new NodeEpochStore(dataDir);
    }

    /** @return 数据目录 */
    public Path dataDir() {
        return dataDir;
    }

    /** @return epoch 状态文件路径 */
    public Path stateFile() {
        return stateFile;
    }

    /**
     * 读取当前已持久化的节点状态；状态文件不存在时返回 {@code null}。
     *
     * @return 已持久化状态或 null
     * @throws IllegalStateException 状态文件损坏、格式版本不支持或字段非法时
     */
    public NodeEpochState readState() {
        if (!Files.exists(stateFile)) {
            return null;
        }
        if (!Files.isRegularFile(stateFile)) {
            throw new IllegalStateException("epoch state path is not a regular file: " + stateFile);
        }
        final List<String> lines;
        try {
            lines = Files.readAllLines(stateFile, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("failed to read epoch state file " + stateFile, e);
        }
        Map<String, String> values = new LinkedHashMap<String, String>();
        for (String rawLine : lines) {
            String line = rawLine == null ? "" : rawLine.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int sep = line.indexOf('=');
            if (sep <= 0) {
                throw new IllegalStateException("corrupt epoch state file " + stateFile + ": invalid line");
            }
            String key = line.substring(0, sep).trim();
            String value = line.substring(sep + 1).trim();
            values.put(key, value);
        }
        String version = requireValue(values, "formatVersion");
        if (!FORMAT_VERSION.equals(version)) {
            throw new IllegalStateException("unsupported epoch state formatVersion=" + version
                    + " in " + stateFile);
        }
        String encodedNodeId = requireValue(values, "nodeId");
        final String nodeId;
        try {
            nodeId = new String(Base64.getUrlDecoder().decode(encodedNodeId), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("corrupt nodeId encoding in epoch state file " + stateFile, e);
        }
        if (nodeId.isEmpty()) {
            throw new IllegalStateException("empty nodeId in epoch state file " + stateFile);
        }
        long epoch = parseNonNegativeLong(values, "epoch", stateFile);
        long upEpoch = parseNonNegativeLong(values, "upEpoch", stateFile);
        long updatedAtMs = parseNonNegativeLong(values, "updatedAtMs", stateFile);
        return new NodeEpochState(nodeId, epoch, upEpoch, updatedAtMs);
    }

    /**
     * 为节点分配本轮启动使用的 epoch/upEpoch，并把新水位原子持久化到数据目录。
     *
     * <p>分配流程：</p>
     * <ol>
     *   <li>读取已有状态；不存在则视为首次启动；</li>
     *   <li>校验已有状态的 {@code nodeId} 与本次节点一致；</li>
     *   <li>计算 epoch：显式传入时必须严格大于已有值；未传入时取
     *       {@code max(nowMs, 已有 epoch + 1)}；</li>
     *   <li>计算 upEpoch：显式传入时必须严格大于已有值；未传入时取
     *       {@code max(epoch, 已有 upEpoch + 1)}（首次启动等于 epoch）；</li>
     *   <li>原子写入新状态并返回分配结果（包含上一次状态，便于启动日志审计）。</li>
     * </ol>
     *
     * @param nodeId           节点永久身份，不能为空
     * @param requestedEpoch   显式指定的 AP epoch；null 表示自动单调分配
     * @param requestedUpEpoch 显式指定的 SWIM upEpoch；null 表示自动单调分配
     * @param nowMs            当前时间（注入时钟毫秒，用于自动分配 epoch 与记录 updatedAtMs）
     * @return 分配结果（包含新状态与上一状态）
     * @throws IllegalStateException 数据目录属于其它节点、显式 epoch/upEpoch 回退、状态损坏或落盘失败时
     */
    public NodeEpochAllocation allocate(String nodeId, Long requestedEpoch, Long requestedUpEpoch, long nowMs) {
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        if (requestedEpoch != null && requestedEpoch.longValue() < 0L) {
            throw new IllegalArgumentException("requestedEpoch must be non-negative");
        }
        if (requestedUpEpoch != null && requestedUpEpoch.longValue() < 0L) {
            throw new IllegalArgumentException("requestedUpEpoch must be non-negative");
        }
        NodeEpochState previous = readState();
        if (previous != null && !previous.nodeId().equals(nodeId)) {
            throw new IllegalStateException("epoch data directory " + dataDir + " belongs to nodeId="
                    + previous.nodeId() + ", refusing to start nodeId=" + nodeId
                    + "; use a new data directory or new nodeId");
        }
        long epoch = resolveEpoch(previous, requestedEpoch, nowMs);
        long upEpoch = resolveUpEpoch(previous, requestedUpEpoch, epoch);
        long updatedAtMs = Math.max(0L, nowMs);
        NodeEpochState next = new NodeEpochState(nodeId, epoch, upEpoch, updatedAtMs);
        persist(next);
        return new NodeEpochAllocation(previous, next);
    }

    /** 计算本轮 epoch：显式值必须严格大于历史值，自动值保证单调且不回退。 */
    private static long resolveEpoch(NodeEpochState previous, Long requestedEpoch, long nowMs) {
        if (requestedEpoch != null) {
            long requested = requestedEpoch.longValue();
            if (previous != null && requested <= previous.epoch()) {
                throw new IllegalStateException("epoch rollback rejected: requested=" + requested
                        + " must be greater than persisted=" + previous.epoch()
                        + "; if the data directory was lost, restart with a new nodeId");
            }
            return requested;
        }
        long clockValue = Math.max(0L, nowMs);
        if (previous == null) {
            return clockValue;
        }
        if (previous.epoch() == Long.MAX_VALUE) {
            throw new IllegalStateException("persisted epoch reached Long.MAX_VALUE; cannot allocate next epoch");
        }
        return Math.max(clockValue, previous.epoch() + 1L);
    }

    /** 计算本轮 upEpoch：显式值必须严格大于历史值；自动值不小于 epoch 且高于历史值。 */
    private static long resolveUpEpoch(NodeEpochState previous, Long requestedUpEpoch, long epoch) {
        if (requestedUpEpoch != null) {
            long requested = requestedUpEpoch.longValue();
            if (previous != null && requested <= previous.upEpoch()) {
                throw new IllegalStateException("upEpoch rollback rejected: requested=" + requested
                        + " must be greater than persisted=" + previous.upEpoch());
            }
            return requested;
        }
        if (previous == null) {
            return epoch;
        }
        if (previous.upEpoch() == Long.MAX_VALUE) {
            throw new IllegalStateException("persisted upEpoch reached Long.MAX_VALUE; cannot allocate next upEpoch");
        }
        return Math.max(epoch, previous.upEpoch() + 1L);
    }

    /**
     * 原子持久化状态：写入同目录临时文件 → fsync 文件 → 原子 rename 覆盖 → 尽力 fsync 目录。
     *
     * @param state 新状态，不能为空
     */
    private void persist(NodeEpochState state) {
        String content = serialize(state);
        Path tmp = null;
        try {
            Files.createDirectories(dataDir);
            tmp = Files.createTempFile(dataDir, STATE_FILE_NAME + ".", ".tmp");
            restrictPermissions(tmp);
            byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
            try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                // 强制刷盘，确保 rename 之前数据已经落到稳定存储。
                channel.force(true);
            }
            try {
                Files.move(tmp, stateFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException unsupported) {
                // 个别文件系统不支持原子移动；退化为同目录 rename 覆盖，并保留原异常语义不吞掉。
                Files.move(tmp, stateFile, StandardCopyOption.REPLACE_EXISTING);
            }
            fsyncDirectoryBestEffort(dataDir);
            tmp = null;
        } catch (IOException e) {
            throw new IllegalStateException("failed to persist epoch state to " + stateFile, e);
        } finally {
            if (tmp != null) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException ignored) {
                    // 清理临时文件失败不覆盖主流程异常。
                }
            }
        }
    }

    /** 序列化状态为固定格式文本。 */
    private static String serialize(NodeEpochState state) {
        String encodedNodeId = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(state.nodeId().getBytes(StandardCharsets.UTF_8));
        return "# Weaver node epoch state; do not edit manually\n"
                + "formatVersion=" + FORMAT_VERSION + "\n"
                + "nodeId=" + encodedNodeId + "\n"
                + "epoch=" + state.epoch() + "\n"
                + "upEpoch=" + state.upEpoch() + "\n"
                + "updatedAtMs=" + state.updatedAtMs() + "\n";
    }

    /** 尽力把状态文件权限收敛为 0600（仅 POSIX 文件系统支持）。 */
    private static void restrictPermissions(Path path) {
        try {
            Set<PosixFilePermission> permissions = PosixFilePermissions.fromString("rw-------");
            Files.setPosixFilePermissions(path, permissions);
        } catch (UnsupportedOperationException ignored) {
            // 非 POSIX 文件系统：沿用平台默认权限。
        } catch (IOException ignored) {
            // 权限收紧失败不阻断持久化（文件内容本身不含凭据）。
        }
    }

    /** 尽力 fsync 数据目录，保证 rename 元数据落盘；不支持目录 fsync 的平台忽略。 */
    private static void fsyncDirectoryBestEffort(Path directory) {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException ignored) {
            // 某些平台/文件系统不支持对目录 fsync，文件级已 fsync 与原子 rename 仍可保证一致性。
        }
    }

    /** 读取必填字段，缺失或空白视为损坏。 */
    private static String requireValue(Map<String, String> values, String key) {
        String value = values.get(key);
        if (value == null || value.isEmpty()) {
            throw new IllegalStateException("corrupt epoch state file: missing " + key);
        }
        return value;
    }

    /** 解析非负 long 字段，非法数字视为损坏。 */
    private static long parseNonNegativeLong(Map<String, String> values, String key, Path file) {
        String raw = requireValue(values, key);
        final long value;
        try {
            value = Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalStateException("corrupt epoch state file " + file + ": invalid " + key, e);
        }
        if (value < 0L) {
            throw new IllegalStateException("corrupt epoch state file " + file + ": negative " + key);
        }
        return value;
    }

    /**
     * 已持久化的节点 epoch 状态快照（不可变值对象）。
     */
    public static final class NodeEpochState {
        /** 节点永久身份。 */
        private final String nodeId;
        /** AP epoch。 */
        private final long epoch;
        /** SWIM upEpoch。 */
        private final long upEpoch;
        /** 最近一次持久化时间（毫秒）。 */
        private final long updatedAtMs;

        /**
         * 构造状态快照。
         *
         * @param nodeId      节点 ID
         * @param epoch       AP epoch
         * @param upEpoch     SWIM upEpoch
         * @param updatedAtMs 更新时间
         */
        public NodeEpochState(String nodeId, long epoch, long upEpoch, long updatedAtMs) {
            this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
            this.epoch = epoch;
            this.upEpoch = upEpoch;
            this.updatedAtMs = updatedAtMs;
        }

        /** @return 节点 ID */
        public String nodeId() {
            return nodeId;
        }

        /** @return AP epoch */
        public long epoch() {
            return epoch;
        }

        /** @return SWIM upEpoch */
        public long upEpoch() {
            return upEpoch;
        }

        /** @return 最近持久化时间（毫秒） */
        public long updatedAtMs() {
            return updatedAtMs;
        }
    }

    /**
     * 一次 epoch 分配结果：记录上一状态（首次启动为 null）与本轮生效的新状态。
     */
    public static final class NodeEpochAllocation {
        /** 分配前的已持久化状态；首次启动为 null。 */
        private final NodeEpochState previous;
        /** 本轮分配并已持久化的新状态。 */
        private final NodeEpochState current;

        private NodeEpochAllocation(NodeEpochState previous, NodeEpochState current) {
            this.previous = previous;
            this.current = current;
        }

        /** @return 上一状态；首次启动为 null */
        public NodeEpochState previous() {
            return previous;
        }

        /** @return 本轮最终生效并持久化的状态 */
        public NodeEpochState current() {
            return current;
        }

        /** @return 是否首次创建状态文件 */
        public boolean created() {
            return previous == null;
        }
    }
}
