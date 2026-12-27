package com.meepio.middleware.weaver.cp.raft.config;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.raft.node.CpRaftNode;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

/**
 * CP Raft 节点启动参数（不可变配置值对象）。
 *
 * <p>本类只描述节点运行所需的静态配置，不依赖任何 JRaft 类型，方便接入层（{@code weaver-server}）
 * 在不感知 Raft 实现细节的情况下构造；真正的 JRaft {@code NodeOptions} 由
 * {@link CpRaftNode} 实现按本配置组装。</p>
 *
 * <p>关键约束：</p>
 * <ul>
 *   <li>{@code selfPeerId} 必须使用 {@code host:port} 格式，且必须包含在 {@code initialPeers} 中，
 *       避免节点启动后不属于初始成员组而无法参与选举；</li>
 *   <li>{@code dataDir} 为 CP Raft 数据根目录（日志、元数据、快照分别落在其 {@code log/meta/snapshot}
 *       子目录），节点重启必须复用同一目录，否则相当于丢失 Raft 状态；</li>
 *   <li>{@code leaseReadEnabled} 默认关闭；只有业务显式开启且接受“依赖集群时钟漂移有界”时才启用
 *       LeaseRead，租约失效时 JRaft 自动降级为 ReadIndex（安全优先，见设计 §8.5）。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpRaftOptions {
    /** 默认 Raft groupId。 */
    public static final String DEFAULT_GROUP_ID = "weaver-cp";
    /** 默认选举超时（毫秒）。 */
    public static final int DEFAULT_ELECTION_TIMEOUT_MS = 1000;
    /** 默认自动快照间隔（秒）。 */
    public static final int DEFAULT_SNAPSHOT_INTERVAL_SECS = 300;
    /** 默认 CP 写提案超时（毫秒）。 */
    public static final long DEFAULT_PROPOSE_TIMEOUT_MS = 5000L;
    /** 默认 ReadIndex 超时（毫秒）。 */
    public static final long DEFAULT_READ_INDEX_TIMEOUT_MS = 3000L;

    /** Raft 组标识，非空。 */
    private final String groupId;
    /** 本节点 Raft RPC 地址（host:port），非空。 */
    private final String selfPeerId;
    /** 初始成员地址列表（有序、去重、不可变）。 */
    private final List<String> initialPeers;
    /** CP Raft 数据根目录，非空。 */
    private final Path dataDir;
    /** 选举超时（毫秒）。 */
    private final int electionTimeoutMs;
    /** 自动快照间隔（秒）；0 表示仅手动触发快照。 */
    private final int snapshotIntervalSecs;
    /** CP 写提案等待超时（毫秒）。 */
    private final long proposeTimeoutMs;
    /** ReadIndex 等待超时（毫秒）。 */
    private final long readIndexTimeoutMs;
    /** LeaseRead 可选开关，默认 false。 */
    private final boolean leaseReadEnabled;

    private CpRaftOptions(Builder builder) {
        this.groupId = builder.groupId;
        this.selfPeerId = builder.selfPeerId;
        this.initialPeers = Collections.unmodifiableList(new ArrayList<String>(builder.initialPeers));
        this.dataDir = builder.dataDir;
        this.electionTimeoutMs = builder.electionTimeoutMs;
        this.snapshotIntervalSecs = builder.snapshotIntervalSecs;
        this.proposeTimeoutMs = builder.proposeTimeoutMs;
        this.readIndexTimeoutMs = builder.readIndexTimeoutMs;
        this.leaseReadEnabled = builder.leaseReadEnabled;
    }

    /**
     * 创建配置构建器。
     *
     * @return 新的构建器
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 从全局注册中心配置生成默认 JRaft 参数。
     *
     * <p>只读取与 CP 读一致性相关的全局开关（LeaseRead、ReadIndex 超时），其余 Raft 参数使用默认值，
     * 调用方仍可通过返回的 {@link Builder} 覆盖 peer/dataDir 等部署参数。</p>
     *
     * @param config      注册中心全局配置，不能为空
     * @param selfPeerId  本节点 Raft RPC 地址（host:port）
     * @param initialPeers 初始成员地址列表（须包含 selfPeerId）
     * @param dataDir     CP Raft 数据根目录
     * @return 预填全局开关的构建器
     */
    public static Builder from(RegistryConfig config, String selfPeerId, List<String> initialPeers, Path dataDir) {
        Objects.requireNonNull(config, "config");
        return builder()
                .selfPeerId(selfPeerId)
                .initialPeers(initialPeers)
                .dataDir(dataDir)
                .readIndexTimeoutMs(config.cpReadIndexTimeoutMs())
                .leaseReadEnabled(config.cpLeaseReadEnabled());
    }

    /** @return Raft 组标识 */
    public String groupId() {
        return groupId;
    }

    /** @return 本节点 Raft RPC 地址 */
    public String selfPeerId() {
        return selfPeerId;
    }

    /** @return 初始成员地址列表（不可变） */
    public List<String> initialPeers() {
        return initialPeers;
    }

    /** @return CP Raft 数据根目录 */
    public Path dataDir() {
        return dataDir;
    }

    /** @return 选举超时（毫秒） */
    public int electionTimeoutMs() {
        return electionTimeoutMs;
    }

    /** @return 自动快照间隔（秒） */
    public int snapshotIntervalSecs() {
        return snapshotIntervalSecs;
    }

    /** @return CP 写提案超时（毫秒） */
    public long proposeTimeoutMs() {
        return proposeTimeoutMs;
    }

    /** @return ReadIndex 超时（毫秒） */
    public long readIndexTimeoutMs() {
        return readIndexTimeoutMs;
    }

    /** @return 是否开启 LeaseRead 可选能力 */
    public boolean leaseReadEnabled() {
        return leaseReadEnabled;
    }

    /**
     * {@link CpRaftOptions} 构建器；所有 setter 执行参数校验并返回自身，便于链式调用。
     */
    public static final class Builder {
        /** Raft 组标识（默认 {@link #DEFAULT_GROUP_ID}）。 */
        private String groupId = DEFAULT_GROUP_ID;
        /** 本节点 Raft RPC 地址（必填）。 */
        private String selfPeerId;
        /** 初始成员地址列表（有序去重）。 */
        private final LinkedHashSet<String> initialPeers = new LinkedHashSet<String>();
        /** CP Raft 数据根目录（必填）。 */
        private Path dataDir;
        /** 选举超时（毫秒）。 */
        private int electionTimeoutMs = DEFAULT_ELECTION_TIMEOUT_MS;
        /** 自动快照间隔（秒）。 */
        private int snapshotIntervalSecs = DEFAULT_SNAPSHOT_INTERVAL_SECS;
        /** CP 写提案超时（毫秒）。 */
        private long proposeTimeoutMs = DEFAULT_PROPOSE_TIMEOUT_MS;
        /** ReadIndex 超时（毫秒）。 */
        private long readIndexTimeoutMs = DEFAULT_READ_INDEX_TIMEOUT_MS;
        /** LeaseRead 可选开关。 */
        private boolean leaseReadEnabled = false;

        private Builder() {
        }

        /** @param groupId Raft 组标识，非空 @return 当前构建器 */
        public Builder groupId(String groupId) {
            requireNonEmpty(groupId, "groupId");
            this.groupId = groupId;
            return this;
        }

        /** @param selfPeerId 本节点 Raft RPC 地址（host:port） @return 当前构建器 */
        public Builder selfPeerId(String selfPeerId) {
            requireNonEmpty(selfPeerId, "selfPeerId");
            this.selfPeerId = selfPeerId;
            return this;
        }

        /**
         * 设置初始成员地址列表（覆盖已有列表，自动去重保持顺序）。
         *
         * @param peers 成员地址集合，不能为空
         * @return 当前构建器
         */
        public Builder initialPeers(List<String> peers) {
            Objects.requireNonNull(peers, "initialPeers");
            this.initialPeers.clear();
            for (String peer : peers) {
                requireNonEmpty(peer, "peer");
                this.initialPeers.add(peer);
            }
            return this;
        }

        /** @param dataDir CP Raft 数据根目录，不能为空 @return 当前构建器 */
        public Builder dataDir(Path dataDir) {
            Objects.requireNonNull(dataDir, "dataDir");
            this.dataDir = dataDir;
            return this;
        }

        /**
         * 便捷设置数据目录路径字符串。
         *
         * @param dataDir 数据根目录路径，非空
         * @return 当前构建器
         */
        public Builder dataDir(String dataDir) {
            requireNonEmpty(dataDir, "dataDir");
            return dataDir(Paths.get(dataDir));
        }

        /** @param electionTimeoutMs 选举超时（毫秒），必须大于 0 @return 当前构建器 */
        public Builder electionTimeoutMs(int electionTimeoutMs) {
            if (electionTimeoutMs <= 0) {
                throw new IllegalArgumentException("electionTimeoutMs must be positive: " + electionTimeoutMs);
            }
            this.electionTimeoutMs = electionTimeoutMs;
            return this;
        }

        /** @param snapshotIntervalSecs 自动快照间隔（秒），不能为负 @return 当前构建器 */
        public Builder snapshotIntervalSecs(int snapshotIntervalSecs) {
            if (snapshotIntervalSecs < 0) {
                throw new IllegalArgumentException("snapshotIntervalSecs must be non-negative: "
                        + snapshotIntervalSecs);
            }
            this.snapshotIntervalSecs = snapshotIntervalSecs;
            return this;
        }

        /** @param proposeTimeoutMs 提案超时（毫秒），必须大于 0 @return 当前构建器 */
        public Builder proposeTimeoutMs(long proposeTimeoutMs) {
            if (proposeTimeoutMs <= 0L) {
                throw new IllegalArgumentException("proposeTimeoutMs must be positive: " + proposeTimeoutMs);
            }
            this.proposeTimeoutMs = proposeTimeoutMs;
            return this;
        }

        /** @param readIndexTimeoutMs 读索引超时（毫秒），必须大于 0 @return 当前构建器 */
        public Builder readIndexTimeoutMs(long readIndexTimeoutMs) {
            if (readIndexTimeoutMs <= 0L) {
                throw new IllegalArgumentException("readIndexTimeoutMs must be positive: " + readIndexTimeoutMs);
            }
            this.readIndexTimeoutMs = readIndexTimeoutMs;
            return this;
        }

        /** @param leaseReadEnabled 是否开启 LeaseRead 可选能力 @return 当前构建器 */
        public Builder leaseReadEnabled(boolean leaseReadEnabled) {
            this.leaseReadEnabled = leaseReadEnabled;
            return this;
        }

        /**
         * 构建并校验不可变配置。
         *
         * @return 校验通过的配置
         */
        public CpRaftOptions build() {
            requireNonEmpty(selfPeerId, "selfPeerId");
            Objects.requireNonNull(dataDir, "dataDir");
            if (initialPeers.isEmpty()) {
                throw new IllegalArgumentException("initialPeers must not be empty");
            }
            if (!initialPeers.contains(selfPeerId)) {
                throw new IllegalArgumentException("selfPeerId must be contained in initialPeers: " + selfPeerId);
            }
            return new CpRaftOptions(this);
        }

        /** 校验字符串非空。 */
        private static void requireNonEmpty(String value, String field) {
            if (value == null || value.isEmpty()) {
                throw new IllegalArgumentException(field + " must not be empty");
            }
        }
    }
}
