package com.meepio.middleware.weaver.cp.raft.idempotency;

import com.meepio.middleware.weaver.common.config.RegistryConfig;

import java.util.Objects;

/**
 * CP 幂等表策略：保留时间窗口、条目上限与单条响应体上限。
 *
 * <p>三个阈值均参与确定性 apply 规则：</p>
 * <ul>
 *   <li>保留窗口：以命令内 {@code proposedAtMs} 水位判定过期，禁止使用本地墙钟；</li>
 *   <li>条目上限：超出时按 {@code (proposedAtMs, recordSeq)} 最旧优先淘汰；</li>
 *   <li>响应体上限：超过上限的 CP 写不写入幂等表并返回 {@code INVALID_ARGUMENT}，
 *       防止大响应放大状态机与 Raft 快照体积。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class IdempotencyPolicy {
    /** 幂等记录保留时间窗口（毫秒）。 */
    private final long retentionMs;
    /** 幂等表最大条目数。 */
    private final int maxEntries;
    /** 单条幂等响应体（{@code CpWriteResult.payload}）最大字节数。 */
    private final int maxResponseBytes;

    private IdempotencyPolicy(long retentionMs, int maxEntries, int maxResponseBytes) {
        if (retentionMs <= 0L) {
            throw new IllegalArgumentException("retentionMs must be positive: " + retentionMs);
        }
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive: " + maxEntries);
        }
        if (maxResponseBytes <= 0) {
            throw new IllegalArgumentException("maxResponseBytes must be positive: " + maxResponseBytes);
        }
        this.retentionMs = retentionMs;
        this.maxEntries = maxEntries;
        this.maxResponseBytes = maxResponseBytes;
    }

    /**
     * 构造策略。
     *
     * @param retentionMs      保留时间窗口（毫秒），必须为正
     * @param maxEntries       最大条目数，必须为正
     * @param maxResponseBytes 单条响应体上限（字节），必须为正
     * @return 不可变策略
     */
    public static IdempotencyPolicy of(long retentionMs, int maxEntries, int maxResponseBytes) {
        return new IdempotencyPolicy(retentionMs, maxEntries, maxResponseBytes);
    }

    /**
     * 从全局配置读取 CP 幂等默认策略。
     *
     * @param config 注册中心配置，不能为空
     * @return 不可变策略
     */
    public static IdempotencyPolicy from(RegistryConfig config) {
        Objects.requireNonNull(config, "config");
        return new IdempotencyPolicy(config.cpIdempotencyRetentionMs(), config.cpIdempotencyMaxEntries(),
                config.cpIdempotencyMaxResponseBytes());
    }

    /** @return 保留时间窗口（毫秒） */
    public long retentionMs() {
        return retentionMs;
    }

    /** @return 最大条目数 */
    public int maxEntries() {
        return maxEntries;
    }

    /** @return 单条响应体上限（字节） */
    public int maxResponseBytes() {
        return maxResponseBytes;
    }

    /**
     * 判断某条记录在给定水位下是否过期。
     *
     * @param watermarkProposedAtMs 当前命令的 {@code proposedAtMs} 水位
     * @param recordProposedAtMs    记录写入时的 {@code proposedAtMs}
     * @return true 表示超过保留窗口，应被确定性 GC 清理
     */
    public boolean isExpired(long watermarkProposedAtMs, long recordProposedAtMs) {
        // 用差值而非绝对值比较；水位回退（时钟回拨）时差值为负，不会误删尚未过期的记录。
        return watermarkProposedAtMs - recordProposedAtMs > retentionMs;
    }
}
