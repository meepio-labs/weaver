package com.meepio.middleware.weaver.ap.sync.api;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

import java.util.Objects;

/**
 * Gap 补齐时向源节点请求区间增量的命令对象。
 * <p>
 * {@code toSeqInclusive = 0} 约定为“不设上界，由源端按 maxCount 尽量返回”。
 */
public final class PullChangesCommand {
    /** 源节点 ID。 */
    private final String sourceNodeId;
    /** 服务键。 */
    private final ServiceKey serviceKey;
    /** 期望拉取的 epoch（与本地 anchor epoch 一致）。 */
    private final long epoch;
    /** 拉取起点（不包含），通常为本地 appliedSeq。 */
    private final long fromSeqExclusive;
    /** 拉取终点（包含）；0 表示不设上界。 */
    private final long toSeqInclusive;
    /** 单次最多返回事件条数。 */
    private final int maxCount;

    /** 构造拉取命令并校验必填字段与 maxCount 为正。 */
    public PullChangesCommand(String sourceNodeId, ServiceKey serviceKey, long epoch,
                              long fromSeqExclusive, long toSeqInclusive, int maxCount) {
        if (sourceNodeId == null || sourceNodeId.isEmpty()) {
            throw new IllegalArgumentException("sourceNodeId must not be empty");
        }
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be positive");
        }
        this.sourceNodeId = sourceNodeId;
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.epoch = epoch;
        this.fromSeqExclusive = fromSeqExclusive;
        this.toSeqInclusive = toSeqInclusive;
        this.maxCount = maxCount;
    }

    /** @return 源节点 ID */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** @return 服务键 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return epoch */
    public long epoch() {
        return epoch;
    }

    /** @return 拉取起点（不含） */
    public long fromSeqExclusive() {
        return fromSeqExclusive;
    }

    /** @return 拉取终点（含，0 表示无上界） */
    public long toSeqInclusive() {
        return toSeqInclusive;
    }

    /** @return 单次最大条数 */
    public int maxCount() {
        return maxCount;
    }
}
