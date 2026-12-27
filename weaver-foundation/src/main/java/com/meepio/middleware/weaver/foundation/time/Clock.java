package com.meepio.middleware.weaver.foundation.time;

/**
 * 可注入的墙上时钟抽象（毫秒）。
 *
 * <p>线程模型：实现必须可被多线程并发调用，且不应持有外部锁。
 * 设计约束：领域逻辑（会话 TTL、HLC 物理时间、快照时间戳、日志保留窗口等）只能通过本接口取时间，
 * 禁止直接调用 {@code System.currentTimeMillis()}，以便测试用 {@code ManualClock} 精确驱动时间推进、
 * 验证宽限期/TTL 边界。物理时间只用于展示与 HLC 物理分量，跨节点比较必须结合 HLC 逻辑分量与 nodeId。</p>
 */
public interface Clock {
    /**
     * 返回当前墙上时间。
     *
     * @return 自 Unix epoch 起的毫秒数
     */
    long currentTimeMillis();
}
