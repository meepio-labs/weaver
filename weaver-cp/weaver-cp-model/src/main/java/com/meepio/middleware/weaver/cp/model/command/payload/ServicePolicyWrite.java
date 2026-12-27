package com.meepio.middleware.weaver.cp.model.command.payload;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 服务策略写入载荷：声明服务默认权重与有序扩展属性。
 *
 * <p>扩展属性拷贝为按 key 排序的不可变 Map，保证编码顺序稳定；
 * {@code updatedAtMs} 由状态机使用日志 {@code proposedAtMs} 生成。</p>
 */
public final class ServicePolicyWrite implements CpWritePayload {
    /** 所属服务键，非空。 */
    private final CpServiceKey serviceKey;
    /** 默认权重，非负。 */
    private final int defaultWeight;
    /** 扩展策略属性（有序不可变）。 */
    private final Map<String, String> attributes;

    private ServicePolicyWrite(CpServiceKey serviceKey, int defaultWeight, Map<String, String> attributes) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        if (defaultWeight < 0) {
            throw new IllegalArgumentException("defaultWeight must be non-negative: " + defaultWeight);
        }
        this.defaultWeight = defaultWeight;
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (attributes != null) {
            for (Map.Entry<String, String> entry : attributes.entrySet()) {
                copy.put(String.valueOf(entry.getKey()), entry.getValue() == null ? "" : entry.getValue());
            }
        }
        this.attributes = Collections.unmodifiableMap(copy);
    }

    /**
     * 构造服务策略写入载荷。
     *
     * @param serviceKey    服务键，非空
     * @param defaultWeight 默认权重，非负
     * @param attributes    扩展属性，可为 null
     * @return 不可变载荷
     */
    public static ServicePolicyWrite of(CpServiceKey serviceKey, int defaultWeight, Map<String, String> attributes) {
        return new ServicePolicyWrite(serviceKey, defaultWeight, attributes);
    }

    @Override
    public CpOperation operation() {
        return CpOperation.PUT_SERVICE_POLICY;
    }

    /** @return 服务键 */
    public CpServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 默认权重 */
    public int defaultWeight() {
        return defaultWeight;
    }

    /** @return 扩展属性有序只读映射 */
    public Map<String, String> attributes() {
        return attributes;
    }
}
