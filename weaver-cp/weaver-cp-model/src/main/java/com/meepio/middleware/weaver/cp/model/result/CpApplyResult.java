package com.meepio.middleware.weaver.cp.model.result;

import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;

import java.util.Collections;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * 状态机 apply 的完整输出：业务结果 + 受影响服务集合 + 是否幂等重放标记。
 *
 * <p>{@code affectedServices} 是 CP 投影缓存推进 per-service {@code cpRev} 与触发合并视图重算的唯一依据：
 * 只有本次命令实际影响的服务的 {@code cpRev} 才推进，无关服务的版本与投影保持不变，
 * 避免无关 CP 写造成伪更新与推送放大。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpApplyResult {
    /** 业务写结果，不能为空。 */
    private final CpWriteResult result;
    /** 受影响的服务键集合（有序不可变）。 */
    private final Set<CpServiceKey> affectedServices;
    /** 是否为幂等重放（true 表示命中幂等表，未重新执行状态变更）。 */
    private final boolean replayed;

    private CpApplyResult(CpWriteResult result, Set<CpServiceKey> affectedServices, boolean replayed) {
        this.result = Objects.requireNonNull(result, "result");
        TreeSet<CpServiceKey> copy = new TreeSet<CpServiceKey>();
        if (affectedServices != null) {
            copy.addAll(affectedServices);
        }
        this.affectedServices = Collections.unmodifiableSet(copy);
        this.replayed = replayed;
    }

    /**
     * 构造 apply 结果。
     *
     * @param result           业务结果，不能为空
     * @param affectedServices 受影响服务集合，可为 null（表示无服务受影响）
     * @param replayed         是否幂等重放
     * @return 不可变 apply 结果
     */
    public static CpApplyResult of(CpWriteResult result, Set<CpServiceKey> affectedServices, boolean replayed) {
        return new CpApplyResult(result, affectedServices, replayed);
    }

    /** @return 业务写结果 */
    public CpWriteResult result() {
        return result;
    }

    /** @return 受影响服务键不可变集合 */
    public Set<CpServiceKey> affectedServices() {
        return affectedServices;
    }

    /** @return 是否幂等重放 */
    public boolean replayed() {
        return replayed;
    }
}
