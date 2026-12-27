package com.meepio.middleware.weaver.ap.model.health;

import java.util.ArrayList;
import java.util.List;

/**
 * 健康 overlay 收敛裁决的唯一实现（设计文档 §4.4 / §8.6）。
 * <p>
 * 裁决规则：
 * <ol>
 *   <li>比较两条健康记录的 HLC，物理时间与逻辑计数更新的获胜；</li>
 *   <li>HLC 完全相同时，按 {@code healthSourceNodeId} 字典序更大者获胜，保证所有节点裁决结果一致；</li>
 *   <li>实例没有任何健康记录时，回退到调用方给定的默认状态（通常为 HEALTHY）。</li>
 * </ol>
 * 把规则收敛在这个纯函数类里，避免状态机、快照装配、测试各自实现一份导致语义漂移。
 */
public final class HealthConvergence {
    /** 工具类，不允许实例化。 */
    private HealthConvergence() {
    }

    /**
     * 比较两条健康记录的优先顺序，返回值语义与 {@link Comparable#compareTo} 一致：
     * 大于 0 表示 left 更新/更应胜出。
     */
    public static int compare(HealthRecord left, HealthRecord right) {
        int cmp = left.eventVersion().compareTo(right.eventVersion());
        if (cmp != 0) {
            return cmp;
        }
        return left.healthSourceNodeId().compareTo(right.healthSourceNodeId());
    }

    /**
     * 返回两条记录中的胜者；任一侧为 null 时直接返回另一侧，便于在迭代中做累进归并。
     */
    public static HealthRecord winner(HealthRecord left, HealthRecord right) {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        return compare(left, right) >= 0 ? left : right;
    }

    /**
     * 将一组健康记录收敛为单一健康状态；集合为空时返回 {@code defaultStatus}。
     */
    public static HealthStatus resolve(Iterable<HealthRecord> records, HealthStatus defaultStatus) {
        HealthRecord best = null;
        for (HealthRecord record : records) {
            best = winner(best, record);
        }
        return best == null ? defaultStatus : best.status();
    }

    /**
     * 过滤出属于指定实例的全部健康记录，供实例视图装配或测试断言使用。
     * 注意：返回值是新列表，调用方修改不会影响源集合。
     */
    public static List<HealthRecord> collectForInstance(Iterable<HealthRecord> records,
                                                       com.meepio.middleware.weaver.ap.model.instance.InstanceKey key) {
        List<HealthRecord> result = new ArrayList<HealthRecord>();
        for (HealthRecord record : records) {
            if (record.instanceKey().equals(key)) {
                result.add(record);
            }
        }
        return result;
    }
}
