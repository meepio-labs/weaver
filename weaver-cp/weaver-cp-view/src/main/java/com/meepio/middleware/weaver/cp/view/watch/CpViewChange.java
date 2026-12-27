package com.meepio.middleware.weaver.cp.view.watch;

import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;

import java.util.Collections;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * CP 投影变更事件：一次状态机 apply 后通知监听者，仅包含受影响服务与新的状态引用。
 *
 * <p>监听者（例如 AP+CP 合并视图/推送引擎）应按 {@link #affectedServices()} 只重算受影响服务，
 * 避免无关 CP 写触发全量重算与推送。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpViewChange {
    /** 本次 apply 的 appliedIndex。 */
    private final long appliedIndex;
    /** 受影响服务有序只读集合。 */
    private final Set<CpServiceKey> affectedServices;
    /** apply 后的完整只读视图状态。 */
    private final CpViewState state;

    private CpViewChange(long appliedIndex, Set<CpServiceKey> affectedServices, CpViewState state) {
        this.appliedIndex = appliedIndex;
        TreeSet<CpServiceKey> copy = new TreeSet<CpServiceKey>();
        if (affectedServices != null) {
            copy.addAll(affectedServices);
        }
        this.affectedServices = Collections.unmodifiableSet(copy);
        this.state = Objects.requireNonNull(state, "state");
    }

    /**
     * 构造变更事件。
     *
     * @param appliedIndex     本次 apply 的 appliedIndex
     * @param affectedServices 受影响服务集合
     * @param state            新视图状态，不能为空
     * @return 不可变事件
     */
    public static CpViewChange of(long appliedIndex, Set<CpServiceKey> affectedServices, CpViewState state) {
        return new CpViewChange(appliedIndex, affectedServices, state);
    }

    /** @return 本次 apply 的 appliedIndex */
    public long appliedIndex() {
        return appliedIndex;
    }

    /** @return 受影响服务只读集合 */
    public Set<CpServiceKey> affectedServices() {
        return affectedServices;
    }

    /** @return apply 后的完整只读视图状态 */
    public CpViewState state() {
        return state;
    }
}
