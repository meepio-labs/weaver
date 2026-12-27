package com.meepio.middleware.weaver.cp.service.api;

import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;

import java.util.Objects;

/**
 * CP 写入服务的出参：状态机业务结果 + 是否命中幂等重放。
 *
 * <p>业务失败（如 {@code INVALID_ARGUMENT}、{@code IDEMPOTENCY_CONFLICT}）同样通过
 * {@link CpWriteResult#code()} 表达，而不是抛异常；只有传输/共识层错误（非 Leader、超时、
 * 节点不可用）才以 {@code RegistryException} 向上抛出。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpWriteOutcome {
    /** 状态机返回的业务结果，不能为空。 */
    private final CpWriteResult result;
    /** 是否命中幂等表并原样重放首次结果。 */
    private final boolean replayed;

    private CpWriteOutcome(CpWriteResult result, boolean replayed) {
        this.result = Objects.requireNonNull(result, "result");
        this.replayed = replayed;
    }

    /**
     * 构造写入出参。
     *
     * @param result   状态机业务结果，不能为空
     * @param replayed 是否幂等重放
     * @return 不可变出参
     */
    public static CpWriteOutcome of(CpWriteResult result, boolean replayed) {
        return new CpWriteOutcome(result, replayed);
    }

    /** @return 状态机业务结果 */
    public CpWriteResult result() {
        return result;
    }

    /** @return 是否幂等重放 */
    public boolean replayed() {
        return replayed;
    }
}

