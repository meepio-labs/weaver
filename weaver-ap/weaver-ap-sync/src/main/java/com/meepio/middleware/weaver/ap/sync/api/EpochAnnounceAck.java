package com.meepio.middleware.weaver.ap.sync.api;

import com.meepio.middleware.weaver.common.error.ErrorCode;

/**
 * epoch 通告确认结果（领域模型）。
 * <p>
 * 回退场景 {@code accepted=false, code=EPOCH_ROLLBACK}：对端记录的该 nodeId 最大 epoch
 * 大于本次通告值，必须运维以全新 nodeId 重新加入，禁止重试恢复。
 */
public final class EpochAnnounceAck {
    /** 是否接受。 */
    private final boolean accepted;
    /** 对端记录的该 nodeId 最大 epoch。 */
    private final long recordedEpoch;
    /** 错误码。 */
    private final ErrorCode code;
    /** 说明信息。 */
    private final String message;

    /** 构造确认结果。 */
    public EpochAnnounceAck(boolean accepted, long recordedEpoch, ErrorCode code, String message) {
        this.accepted = accepted;
        this.recordedEpoch = recordedEpoch;
        this.code = code == null ? (accepted ? ErrorCode.OK : ErrorCode.INTERNAL) : code;
        this.message = message == null ? "" : message;
    }

    /** @return 是否接受 */
    public boolean accepted() {
        return accepted;
    }

    /** @return 对端记录的 epoch 水位 */
    public long recordedEpoch() {
        return recordedEpoch;
    }

    /** @return 错误码 */
    public ErrorCode code() {
        return code;
    }

    /** @return 说明信息 */
    public String message() {
        return message;
    }
}
