package com.meepio.middleware.weaver.cp.view.digest;

import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;

/**
 * CP 服务投影摘要工具：对单个服务的 CP 投影生成稳定 SHA-256 摘要，用于一致性诊断与 DELTA 基线校验。
 *
 * <p>输入全部来自有序不可变结构（实例按 {@link CpInstanceKey} 排序、metadata 按 key 排序、
 * 策略属性按 key 排序），因此相同投影在不同节点上得到相同摘要。</p>
 */
public final class CpViewDigest {
    private CpViewDigest() {
    }

    /**
     * 计算服务投影摘要。
     *
     * <p>拼接顺序固定为：服务键 → cpRev → 默认权重 → 策略属性 → 每个持久实例的键/标识/启停/权重/
     * 协议/zone/region/version/资源版本/metadata。任何字段变化都会改变摘要。</p>
     *
     * @param projection 服务投影，不能为空
     * @return 64 位小写十六进制 SHA-256 摘要
     */
    public static String digest(CpServiceProjection projection) {
        Objects.requireNonNull(projection, "projection");
        StringBuilder sb = new StringBuilder();
        sb.append(projection.serviceKey()).append('|').append(projection.cpRev());
        if (projection.servicePolicy().isPresent()) {
            ServicePolicy policy = projection.servicePolicy().get();
            sb.append("|policy:").append(policy.defaultWeight());
            for (Map.Entry<String, String> attr : policy.attributes().entrySet()) {
                sb.append('|').append(attr.getKey()).append('=').append(attr.getValue());
            }
        } else {
            sb.append("|policy:none");
        }
        for (Map.Entry<CpInstanceKey, PersistentInstance> entry : projection.persistentInstances().entrySet()) {
            PersistentInstance instance = entry.getValue();
            sb.append("|i:").append(entry.getKey()).append('|').append(instance.instanceId())
                    .append('|').append(instance.enabled()).append('|').append(instance.weight())
                    .append('|').append(instance.protocol()).append('|').append(instance.zone())
                    .append('|').append(instance.region()).append('|').append(instance.version())
                    .append('|').append(instance.resourceVersion());
            for (Map.Entry<String, String> meta : instance.metadata().entrySet()) {
                sb.append('|').append(meta.getKey()).append('=').append(meta.getValue());
            }
        }
        return StableSerializer.sha256Hex(sb.toString().getBytes(StandardCharsets.UTF_8));
    }
}
