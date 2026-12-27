package com.meepio.middleware.weaver.cp.model.command.payload;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;

import java.util.Objects;

/**
 * 配额策略写入载荷：按 {@code (namespace, serviceName)} 创建或覆盖一条配额策略。
 */
public final class QuotaPolicyWrite implements CpWritePayload {
    /** 配额策略，非空。 */
    private final QuotaPolicy policy;

    private QuotaPolicyWrite(QuotaPolicy policy) {
        this.policy = Objects.requireNonNull(policy, "policy");
    }

    /**
     * 构造配额策略写入载荷。
     *
     * @param policy 配额策略，非空
     * @return 不可变载荷
     */
    public static QuotaPolicyWrite of(QuotaPolicy policy) {
        return new QuotaPolicyWrite(policy);
    }

    @Override
    public CpOperation operation() {
        return CpOperation.PUT_QUOTA_POLICY;
    }

    /** @return 配额策略 */
    public QuotaPolicy policy() {
        return policy;
    }
}
