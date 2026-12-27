package com.meepio.middleware.weaver.common.config;

/**
 * 协议接入配置分段（不可变值对象）：协议版本、单帧注册批次上限、单会话实例上限与快照分片大小。
 *
 * <p>这些参数共同约束客户端接入帧大小与连接资源占用，属于接入层限流边界。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class ProtocolConfig {
    /** 协议版本号。 */
    private final int protocolVersion;
    /** 单帧注册批次上限。 */
    private final int maxRegisterBatch;
    /** 单会话可绑定实例数上限。 */
    private final int maxInstancesPerSession;
    /** 客户端快照分片大小（字节）。 */
    private final int snapshotChunkBytes;

    private ProtocolConfig(Builder b) {
        this.protocolVersion = b.protocolVersion;
        this.maxRegisterBatch = b.maxRegisterBatch;
        this.maxInstancesPerSession = b.maxInstancesPerSession;
        this.snapshotChunkBytes = b.snapshotChunkBytes;
    }

    /** @return 新的构造器（默认值取中心冻结基线） */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 协议版本号 */
    public int protocolVersion() {
        return protocolVersion;
    }

    /** @return 单帧注册批次上限 */
    public int maxRegisterBatch() {
        return maxRegisterBatch;
    }

    /** @return 单会话可绑定实例数上限 */
    public int maxInstancesPerSession() {
        return maxInstancesPerSession;
    }

    /** @return 客户端快照分片大小（字节） */
    public int snapshotChunkBytes() {
        return snapshotChunkBytes;
    }

    /** {@link ProtocolConfig} 的可变构造器；所有参数必须为正数。 */
    public static final class Builder {
        /** 默认协议版本 1。 */
        private int protocolVersion = RegistryConfig.DEFAULT_PROTOCOL_VERSION;
        /** 默认单帧注册批次 1000。 */
        private int maxRegisterBatch = RegistryConfig.DEFAULT_MAX_REGISTER_BATCH;
        /** 默认单会话实例上限 10000。 */
        private int maxInstancesPerSession = RegistryConfig.DEFAULT_MAX_INSTANCES_PER_SESSION;
        /** 默认快照分片 256KB。 */
        private int snapshotChunkBytes = RegistryConfig.DEFAULT_SNAPSHOT_CHUNK_BYTES;

        private Builder() {
        }

        /** 设置协议版本号，必须为正数。 */
        public Builder protocolVersion(int v) {
            this.protocolVersion = ConfigValidation.positive(v, "protocolVersion");
            return this;
        }

        /** 设置单帧注册批次上限，必须为正数。 */
        public Builder maxRegisterBatch(int v) {
            this.maxRegisterBatch = ConfigValidation.positive(v, "maxRegisterBatch");
            return this;
        }

        /** 设置单会话可绑定实例数上限，必须为正数。 */
        public Builder maxInstancesPerSession(int v) {
            this.maxInstancesPerSession = ConfigValidation.positive(v, "maxInstancesPerSession");
            return this;
        }

        /** 设置客户端快照分片大小（字节），必须为正数。 */
        public Builder snapshotChunkBytes(int v) {
            this.snapshotChunkBytes = ConfigValidation.positive(v, "snapshotChunkBytes");
            return this;
        }

        /** 构建不可变协议接入配置。 */
        public ProtocolConfig build() {
            return new ProtocolConfig(this);
        }
    }
}
