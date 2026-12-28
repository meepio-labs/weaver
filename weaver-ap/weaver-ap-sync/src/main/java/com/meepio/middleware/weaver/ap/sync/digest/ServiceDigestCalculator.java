package com.meepio.middleware.weaver.ap.sync.digest;

import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.health.HealthKey;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 内部 AP 服务状态摘要计算器（设计 §7.5）：对实例记录（含墓碑）、健康 overlay、
 * source anchor 向量做确定性编码后取 SHA-256。
 * <p>
 * 为什么必须确定性：不同节点的 {@code PersistentMap} 遍历顺序、对象默认 hash 都不可依赖；
 * 因此本类显式按 key 字典序排序、metadata map 按 key 排序、所有字段以固定分隔符写入
 * UTF-8 字节，再统一经 {@link StableSerializer#sha256Hex(byte[])} 计算摘要。
 * 同一状态在任意节点必须得到完全相同的摘要，否则会触发无意义的快照对齐。
 * <p>
 * 本类是无状态工具，线程安全。
 */
public final class ServiceDigestCalculator {
    /** 空值占位符，避免 null 与字符串 {@code "null"} 混淆。 */
    private static final String NULL_TOKEN = "<null>";
    /** 字段分隔符：选用不可见控制字符，避免与业务 metadata 值冲突。 */
    private static final char FIELD_SEPARATOR = '\u001f';
    /** 行分隔符。 */
    private static final char ENTRY_SEPARATOR = '\u001e';

    private ServiceDigestCalculator() {
    }

    /**
     * 计算给定内部快照的服务摘要。
     *
     * @param snapshot 内部 AP 快照，不能为空
     * @return 64 位小写十六进制 SHA-256 摘要
     */
    public static String digest(InternalApSnapshot snapshot) {
        StringBuilder canonical = new StringBuilder(256);
        ServiceKey serviceKey = snapshot.serviceKey();
        // ServiceKey.toString() 在默认 group 时保持历史格式（摘要不变），非默认 group 追加 #group 参与摘要。
        appendField(canonical, "service", serviceKey.toString());
        // 实例记录：按 InstanceKey 字典序排列；字段顺序与序列化格式固定。
        List<Map.Entry<InstanceKey, InstanceRecord>> records =
                new ArrayList<Map.Entry<InstanceKey, InstanceRecord>>(snapshot.records().entries());
        Collections.sort(records, (left, right) -> left.getKey().compareTo(right.getKey()));
        for (Map.Entry<InstanceKey, InstanceRecord> entry : records) {
            appendField(canonical, "record", canonicalRecord(entry.getKey(), entry.getValue()));
        }
        // 健康 overlay：按 HealthKey 字典序排列。
        List<Map.Entry<HealthKey, HealthRecord>> health =
                new ArrayList<Map.Entry<HealthKey, HealthRecord>>(snapshot.health().entries());
        Collections.sort(health, (left, right) -> left.getKey().compareTo(right.getKey()));
        for (Map.Entry<HealthKey, HealthRecord> entry : health) {
            appendField(canonical, "health", canonicalHealth(entry.getValue()));
        }
        // anchor 向量：按 sourceNodeId 字典序排列。
        TreeMap<String, SourceAnchor> anchors = new TreeMap<String, SourceAnchor>();
        for (Map.Entry<String, SourceAnchor> entry : snapshot.anchors().entries()) {
            anchors.put(entry.getKey(), entry.getValue());
        }
        for (Map.Entry<String, SourceAnchor> entry : anchors.entrySet()) {
            SourceAnchor anchor = entry.getValue();
            appendField(canonical, "anchor", entry.getKey() + "," + anchor.epoch() + ","
                    + anchor.appliedSeq() + "," + anchor.prunedThroughSeq());
        }
        return StableSerializer.sha256Hex(canonical.toString().getBytes(StandardCharsets.UTF_8));
    }

    /** 编码单条实例记录（含墓碑与元数据，元数据按 key 排序）。 */
    private static String canonicalRecord(InstanceKey key, InstanceRecord record) {
        StringBuilder sb = new StringBuilder(128);
        appendField(sb, key.host() + ":" + key.port());
        appendField(sb, record.instanceId());
        appendField(sb, record.sourceNodeId());
        appendField(sb, String.valueOf(record.epoch()));
        appendField(sb, String.valueOf(record.seq()));
        appendField(sb, record.sessionId());
        appendField(sb, String.valueOf(record.durability()));
        appendField(sb, record.protocol());
        appendField(sb, record.zone());
        appendField(sb, record.region());
        appendField(sb, record.version());
        appendField(sb, record.cluster());
        appendField(sb, String.valueOf(record.eventVersion().physicalMs()));
        appendField(sb, String.valueOf(record.eventVersion().logical()));
        appendField(sb, record.eventVersion().sourceNodeId());
        appendField(sb, String.valueOf(record.eventVersion().tombstone()));
        appendField(sb, String.valueOf(record.createdAtMs()));
        appendField(sb, String.valueOf(record.deleted()));
        appendField(sb, String.valueOf(record.deleteReason()));
        TreeMap<String, String> metadata = new TreeMap<String, String>();
        if (record.metadata() != null) {
            metadata.putAll(record.metadata());
        }
        for (Map.Entry<String, String> meta : metadata.entrySet()) {
            appendField(sb, meta.getKey() + "=" + meta.getValue());
        }
        return sb.toString();
    }

    /** 编码单条健康 overlay 记录。 */
    private static String canonicalHealth(HealthRecord record) {
        StringBuilder sb = new StringBuilder(64);
        appendField(sb, record.instanceKey().host() + ":" + record.instanceKey().port());
        appendField(sb, record.healthSourceNodeId());
        appendField(sb, String.valueOf(record.status()));
        appendField(sb, String.valueOf(record.eventVersion().physicalMs()));
        appendField(sb, String.valueOf(record.eventVersion().logical()));
        appendField(sb, record.eventVersion().nodeId());
        appendField(sb, String.valueOf(record.probeEpoch()));
        appendField(sb, String.valueOf(record.probeSeq()));
        return sb.toString();
    }

    /** 追加一个字段与字段分隔符；null 写占位符保证编码无歧义。 */
    private static void appendField(StringBuilder sb, String value) {
        if (value == null) {
            sb.append(NULL_TOKEN);
        } else {
            sb.append(value);
        }
        sb.append(FIELD_SEPARATOR);
    }

    /**
     * 追加带类型标签的字段：先写标签再写值，两者都以字段分隔符结尾。
     * <p>用于区分摘要顶层不同类型的条目（record / health / anchor），避免不同条目
     * 拼接后产生歧义。</p>
     */
    private static void appendField(StringBuilder sb, String label, String value) {
        appendField(sb, label);
        appendField(sb, value);
    }
}
