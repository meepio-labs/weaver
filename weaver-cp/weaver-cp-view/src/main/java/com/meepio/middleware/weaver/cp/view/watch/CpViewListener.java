package com.meepio.middleware.weaver.cp.view.watch;

/**
 * CP 投影变更监听器：由推送/合并视图等下游订阅 CP 投影变化。
 *
 * <p>约束：回调在状态机 apply 线程上同步执行，实现方必须快速返回（只做标记/入队），
 * 禁止阻塞 IO、RPC 或 sleep，避免拖慢 Raft apply；重活交给各自异步线程处理。</p>
 */
public interface CpViewListener {
    /**
     * 收到一次 CP 投影变更。
     *
     * @param change 不可变变更事件（含受影响服务与新状态引用）
     */
    void onCpViewChanged(CpViewChange change);
}
