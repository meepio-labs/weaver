package com.meepio.middleware.weaver.server.admin.sync;

import com.meepio.middleware.weaver.server.admin.service.ServiceId;

/**
 * 受控同步动作端口：触发摘要校验与快照对齐（设计 §12.3 管理操作）。
 *
 * <p>边界：动作只做「投递/登记」，必须异步执行，禁止在管理请求线程内发起对端 RPC 或等待同步完成；
 * 动作本身不直接修改 AP 状态，实际同步由数据面调度器按协议执行。</p>
 *
 * @since 0.1.0
 */
public interface SyncActionPort {
    /**
     * 触发指定服务的摘要校验与修复。
     *
     * @param service 目标服务，不能为空
     * @return 动作受理结果
     */
    SyncActionResult triggerDigestCheck(ServiceId service);

    /**
     * 触发指定服务的整源快照对齐。
     *
     * @param service 目标服务，不能为空
     * @return 动作受理结果
     */
    SyncActionResult triggerSnapshotSync(ServiceId service);
}
