package com.meepio.middleware.weaver.cp.raft.idempotency;

import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;

import java.util.Objects;

/**
 * 幂等响应体大小终检守卫。
 *
 * <p>幂等记录需要完整保存并重放首次业务结果，因此超过上限的响应体不得写入幂等表。
 * 真实响应大小只有 apply 阶段才能确定，本类作为状态机的全副本一致判定入口：
 * 超限时由状态机统一转换为 {@code INVALID_ARGUMENT} 且不记录幂等条目。</p>
 */
public final class IdempotencyResponseGuard {
    private IdempotencyResponseGuard() {
    }

    /**
     * 判断响应体是否超过幂等表允许的上限。
     *
     * @param result 业务结果，不能为空
     * @param policy 幂等策略，不能为空
     * @return true 表示超限，应拒绝写入幂等表并返回 INVALID_ARGUMENT
     */
    public static boolean exceeds(CpWriteResult result, IdempotencyPolicy policy) {
        Objects.requireNonNull(result, "result");
        Objects.requireNonNull(policy, "policy");
        return result.payloadLength() > policy.maxResponseBytes();
    }
}
