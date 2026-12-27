package com.meepio.middleware.weaver.server.admin.sync;

import com.meepio.middleware.weaver.server.admin.service.ServiceId;

/**
 * 集群同步状态只读视图（设计 §12.4 同步与一致性页面）。
 *
 * <p>字段口径：{@code epoch/appliedSeq/prunedThroughSeq} 来自 AP 内部快照的 source anchor 向量；
 * {@code syncState/bufferedEvents/retries/lastError} 来自同步协调器的 per-{@code (source, service)}
 * 状态机。anchor 缺失时（例如仅存在待办同步任务）对应字段为 0。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class SyncStatusView {
    /** 源节点 ID。 */
    private final String sourceNodeId;
    /** 服务标识。 */
    private final ServiceId service;
    /** 当前追踪的源 epoch。 */
    private final long epoch;
    /** 已应用的最大 seq。 */
    private final long appliedSeq;
    /** 源端已截断的 seq 水位。 */
    private final long prunedThroughSeq;
    /** 同步状态名（LIVE / GAP_BUFFERING / SNAPSHOT_SYNCING）。 */
    private final String syncState;
    /** 缓冲事件条数。 */
    private final int bufferedEvents;
    /** 连续重试次数。 */
    private final int retries;
    /** 最近一次错误描述。 */
    private final String lastError;
    /** 视图采集时间（毫秒）。 */
    private final long capturedAtMs;

    /** 私有构造，统一校验与归一化。 */
    private SyncStatusView(Builder builder) {
        this.sourceNodeId = requireText(builder.sourceNodeId, "sourceNodeId");
        this.service = java.util.Objects.requireNonNull(builder.service, "service");
        this.epoch = builder.epoch;
        this.appliedSeq = builder.appliedSeq;
        this.prunedThroughSeq = builder.prunedThroughSeq;
        this.syncState = requireText(builder.syncState, "syncState");
        this.bufferedEvents = builder.bufferedEvents;
        this.retries = builder.retries;
        this.lastError = builder.lastError == null ? "" : builder.lastError;
        this.capturedAtMs = builder.capturedAtMs;
    }

    /** 校验必填文本。 */
    private static String requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }

    /** @return 同步状态视图构造器 */
    public static Builder builder() { return new Builder(); }
    /** @return 源节点 ID */
    public String sourceNodeId() { return sourceNodeId; }
    /** @return 服务标识 */
    public ServiceId service() { return service; }
    /** @return 源 epoch */
    public long epoch() { return epoch; }
    /** @return 已应用 seq */
    public long appliedSeq() { return appliedSeq; }
    /** @return 源端截断水位 */
    public long prunedThroughSeq() { return prunedThroughSeq; }
    /** @return 同步状态名 */
    public String syncState() { return syncState; }
    /** @return 缓冲事件条数 */
    public int bufferedEvents() { return bufferedEvents; }
    /** @return 重试次数 */
    public int retries() { return retries; }
    /** @return 最近错误描述 */
    public String lastError() { return lastError; }
    /** @return 采集时间 */
    public long capturedAtMs() { return capturedAtMs; }

    /** 同步状态视图构造器。 */
    public static final class Builder {
        /** 源节点 ID。 */
        private String sourceNodeId;
        /** 服务标识。 */
        private ServiceId service;
        /** 源 epoch。 */
        private long epoch;
        /** 已应用 seq。 */
        private long appliedSeq;
        /** 源端截断水位。 */
        private long prunedThroughSeq;
        /** 同步状态名。 */
        private String syncState = "LIVE";
        /** 缓冲事件条数。 */
        private int bufferedEvents;
        /** 重试次数。 */
        private int retries;
        /** 最近错误描述。 */
        private String lastError = "";
        /** 采集时间。 */
        private long capturedAtMs;

        private Builder() {
        }

        /** 设置源节点 ID。 */
        public Builder sourceNodeId(String sourceNodeId) { this.sourceNodeId = sourceNodeId; return this; }
        /** 设置服务标识。 */
        public Builder service(ServiceId service) { this.service = service; return this; }
        /** 设置源 epoch。 */
        public Builder epoch(long epoch) { this.epoch = epoch; return this; }
        /** 设置已应用 seq。 */
        public Builder appliedSeq(long appliedSeq) { this.appliedSeq = appliedSeq; return this; }
        /** 设置源端截断水位。 */
        public Builder prunedThroughSeq(long prunedThroughSeq) { this.prunedThroughSeq = prunedThroughSeq; return this; }
        /** 设置同步状态名。 */
        public Builder syncState(String syncState) { this.syncState = syncState; return this; }
        /** 设置缓冲事件条数。 */
        public Builder bufferedEvents(int bufferedEvents) { this.bufferedEvents = bufferedEvents; return this; }
        /** 设置重试次数。 */
        public Builder retries(int retries) { this.retries = retries; return this; }
        /** 设置最近错误描述。 */
        public Builder lastError(String lastError) { this.lastError = lastError; return this; }
        /** 设置采集时间。 */
        public Builder capturedAtMs(long capturedAtMs) { this.capturedAtMs = capturedAtMs; return this; }

        /** @return 构建后的不可变视图 */
        public SyncStatusView build() { return new SyncStatusView(this); }
    }
}
