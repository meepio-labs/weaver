package com.meepio.middleware.weaver.ap.membership.epoch;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import java.util.HashMap;
import java.util.Map;

/**
 * 按节点记录已见最大 AP epoch 的注册表，用于 {@code AnnounceEpoch} 协议帧的防回退校验。
 * <p>
 * 背景：源节点启动时会生成更大的 epoch 并主动通告。若某节点因 dataDir 丢失导致重启后
 * 生成的 epoch 反而小于集群已记录值，继续接受会造成旧流/旧临时实例复活。
 * 因此这里拒绝回退并返回 {@code EPOCH_ROLLBACK}，要求运维以全新 nodeId 重新加入集群。
 * 注意本注册表持有的是节点自报 epoch 的历史水位，不是动态成员状态，启动时需要从持久化状态恢复。
 */
public final class EpochRegistry {
    /** nodeId → 已接受的最大 epoch。 */
    private final Map<String, Long> maxEpochByNode = new HashMap<String, Long>();

    /**
     * 处理一次 epoch 通告：
     * <ul>
     *   <li>apEpoch 小于已记录值 → 拒绝，返回 EPOCH_ROLLBACK；</li>
     *   <li>apEpoch 等于已记录值 → 幂等接受，不修改水位；</li>
     *   <li>apEpoch 大于已记录值（或首次出现）→ 推进水位并接受。</li>
     * </ul>
     */
    public synchronized AnnounceDecision announce(String nodeId, long apEpoch) {
        Long recorded = maxEpochByNode.get(nodeId);
        long recordedEpoch = recorded == null ? 0L : recorded.longValue();
        if (apEpoch < recordedEpoch) {
            return new AnnounceDecision(false, recordedEpoch, ErrorCode.EPOCH_ROLLBACK,
                    "epoch rollback rejected; rejoin with a new nodeId");
        }
        if (recorded == null || apEpoch > recordedEpoch) {
            maxEpochByNode.put(nodeId, apEpoch);
        }
        return new AnnounceDecision(true, Math.max(recordedEpoch, apEpoch), ErrorCode.OK, "");
    }

    /** 查询某节点当前已记录的最大 epoch；未知节点返回 0。 */
    public synchronized long recordedEpoch(String nodeId) {
        Long recorded = maxEpochByNode.get(nodeId);
        return recorded == null ? 0L : recorded.longValue();
    }

    /** epoch 通告的处理结论。 */
    public static final class AnnounceDecision {
        /** 是否接受本次通告。 */
        private final boolean accepted;
        /** 处理后集群记录的该节点最大 epoch。 */
        private final long recordedEpoch;
        /** 业务错误码：接受为 OK，回退为 EPOCH_ROLLBACK。 */
        private final ErrorCode code;
        /** 可读说明，回退场景给出运维处理提示。 */
        private final String message;

        /** 内部构造，由 announce 生成。 */
        AnnounceDecision(boolean accepted, long recordedEpoch, ErrorCode code, String message) {
            this.accepted = accepted;
            this.recordedEpoch = recordedEpoch;
            this.code = code;
            this.message = message;
        }

        /** 是否接受。 */
        public boolean accepted() {
            return accepted;
        }

        /** 返回记录的 epoch 水位。 */
        public long recordedEpoch() {
            return recordedEpoch;
        }

        /** 返回业务错误码。 */
        public ErrorCode code() {
            return code;
        }

        /** 返回说明信息。 */
        public String message() {
            return message;
        }
    }
}
