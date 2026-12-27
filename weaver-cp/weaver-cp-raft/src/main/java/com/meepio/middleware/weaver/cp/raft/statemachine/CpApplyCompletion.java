package com.meepio.middleware.weaver.cp.raft.statemachine;

import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;

/**
 * CP 状态机 apply 结果回填钩子。
 *
 * <p>JRaft 的 {@code Closure} 只携带 {@code Status}，无法直接携带业务结果；
 * 为了让同步提案的调用方拿回本次 apply 产生的 {@link CpApplyResult}（包含首次幂等结果、
 * 受影响服务集合等），状态机在回调 {@code Closure.run(Status)} 之前，若发现闭包实现了本接口，
 * 会先把业务结果回填进去，再通知提案完成。</p>
 *
 * <p>实现约束：</p>
 * <ul>
 *   <li>回填与 {@code run(Status)} 由 FSM 线程按日志 apply 顺序串行调用；</li>
 *   <li>实现必须线程安全，保证等待提案的线程能看到回填后的结果；</li>
 *   <li>损坏日志条目无法解码时，回填的应为确定性失败结果，不能阻塞提案线程。</li>
 * </ul>
 */
public interface CpApplyCompletion {
    /**
     * 回填本条日志对应的 apply 结果。
     *
     * @param result 状态机 apply 结果，不能为空
     */
    void complete(CpApplyResult result);
}
