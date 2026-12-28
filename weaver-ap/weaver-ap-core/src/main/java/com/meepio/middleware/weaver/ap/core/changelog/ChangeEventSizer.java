package com.meepio.middleware.weaver.ap.core.changelog;

import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * 变更日志字节预算的确定性估算器。
 * <p>
 * 日志截断采用“字节为主阈值、条数为辅”的双阈值策略，因此需要在不真正序列化 protobuf
 * 的情况下快速估算单条事件占用：按 UTF-8 字节数累加各字符串字段并加上固定结构开销。
 * 关键点：
 * <ul>
 *   <li>显式指定 {@link StandardCharsets#UTF_8}，避免不同机器默认字符集差异导致预算漂移；</li>
 *   <li>结果只用于预算判断与告警，不要求与实际编码字节完全一致，因此采用近似估算；</li>
 *   <li>纯函数无状态，可在分片线程中安全调用。</li>
 * </ul>
 */
public final class ChangeEventSizer {
    /** 每条事件的固定结构开销估算值（对象头、时间戳、枚举、基本字段与 protobuf tag 的近似值）。 */
    private static final int BASE_OVERHEAD = 96;

    /** 工具类，不允许实例化。 */
    private ChangeEventSizer() {
    }

    /**
     * 估算单条变更事件占用字节数：基础开销 + 源节点/实例键字符串 + 实例字段与 metadata +
     * 健康负载字段。空值按 0 处理，不抛异常。
     */
    public static long estimateBytes(ChangeEvent event) {
        long bytes = BASE_OVERHEAD;
        bytes += utf8(event.sourceNodeId());
        bytes += utf8(event.instanceKey().serviceKey().toString());
        bytes += utf8(event.instanceKey().host());
        if (event.record() != null) {
            InstanceRecord record = event.record();
            bytes += utf8(record.instanceId());
            bytes += utf8(record.sessionId());
            bytes += utf8(record.protocol());
            bytes += utf8(record.zone());
            bytes += utf8(record.region());
            bytes += utf8(record.version());
            bytes += utf8(record.cluster());
            for (Map.Entry<String, String> entry : record.metadata().entrySet()) {
                bytes += utf8(entry.getKey()) + utf8(entry.getValue()) + 8L;
            }
        }
        if (event.health() != null) {
            HealthRecord health = event.health();
            bytes += utf8(health.healthSourceNodeId()) + 24L;
        }
        return bytes;
    }

    /** 计算字符串 UTF-8 字节数；null 视为 0 字节。 */
    private static long utf8(String value) {
        return value == null ? 0L : value.getBytes(StandardCharsets.UTF_8).length;
    }
}
