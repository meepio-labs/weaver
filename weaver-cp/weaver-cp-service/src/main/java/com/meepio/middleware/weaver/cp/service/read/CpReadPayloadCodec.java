package com.meepio.middleware.weaver.cp.service.read;

import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * CP 读结果载荷的确定性二进制编码器。
 *
 * <p>为什么不用 protobuf：{@code weaver-cp-service} 不依赖 {@code weaver-proto}，
 * 且载荷是服务层与适配层之间的稳定字节契约；这里采用固定字段顺序 + 长度前缀字符串
 * + 排序 Map 的自定义二进制格式，跨 JVM/平台确定一致，便于客户端缓存比对与测试校验。</p>
 *
 * <p>通用帧格式：</p>
 * <pre>
 * byte format_version = 1
 * byte query_kind     1=SERVICE, 2=NAMESPACE, 3=QUOTA, 4=ACL, 5=PROBE
 * &lt;body&gt;               各 query_kind 固定字段顺序，详见各编码方法注释
 * </pre>
 *
 * <p>基础类型编码：</p>
 * <ul>
 *   <li>string：int 字节长度（UTF-8 字节数）+ UTF-8 字节；null 归一化为空串；</li>
 *   <li>string map：int 条目数 + 按 key 字典序排列的若干 (key, value)；</li>
 *   <li>boolean/int/long：DataOutputStream 大端固定宽度编码（1/4/8 字节）。</li>
 * </ul>
 *
 * <p>线程安全：无状态工具类。</p>
 */
public final class CpReadPayloadCodec {
    /** 当前载荷格式版本；v3 ServiceKey 收敛为 namespace/serviceName/group，cluster 下沉到实例属性。 */
    public static final byte FORMAT_VERSION = 3;
    /** 查询类型编码：单服务 CP 投影。 */
    public static final byte KIND_SERVICE = 1;
    /** 查询类型编码：命名空间配置。 */
    public static final byte KIND_NAMESPACE = 2;
    /** 查询类型编码：配额策略。 */
    public static final byte KIND_QUOTA = 3;
    /** 查询类型编码：ACL 条目列表。 */
    public static final byte KIND_ACL = 4;
    /** 查询类型编码：服务级探测策略。 */
    public static final byte KIND_PROBE = 5;

    private CpReadPayloadCodec() {
    }

    /**
     * 编码单服务 CP 投影。
     *
     * <p>Body 字段顺序：</p>
     * <ol>
     *   <li>serviceKey：namespace、serviceName、group；</li>
     *   <li>servicePolicy：boolean has → defaultWeight(int)、updatedAtMs(long)、attributes(map)；</li>
     *   <li>namespaceConfig：boolean has → namespace、description、enabled(boolean)、updatedAtMs(long)；</li>
     *   <li>quotaPolicy：boolean has → namespace、serviceName、maxInstances(int)、maxServices(int)；</li>
     *   <li>persistentInstances：int count → 按 {@link CpInstanceKey} 升序的实例：
     *       host、port(int)、instanceId、enabled(boolean)、weight(int)、protocol、zone、region、
     *       version、cluster、resourceVersion、updatedAtMs(long)、metadata(map)。</li>
     * </ol>
     *
     * @param projection 服务投影，不能为空
     * @return 确定性编码字节
     */
    public static byte[] encodeServiceProjection(CpServiceProjection projection) {
        Objects.requireNonNull(projection, "projection");
        return encode(out -> {
            out.writeByte(FORMAT_VERSION);
            out.writeByte(KIND_SERVICE);
            writeString(out, projection.serviceKey().namespace());
            writeString(out, projection.serviceKey().serviceName());
            writeString(out, projection.serviceKey().group());
            writeServicePolicy(out, projection.servicePolicy().orElse(null));
            writeNamespaceConfig(out, projection.namespaceConfig().orElse(null));
            writeQuotaPolicy(out, projection.quotaPolicy().orElse(null));
            Map<CpInstanceKey, PersistentInstance> instances = projection.persistentInstances();
            out.writeInt(instances.size());
            // CpServiceProjection 内部已是 TreeMap；这里仍按实例键显式遍历，避免依赖上游结构。
            for (Map.Entry<CpInstanceKey, PersistentInstance> entry : instances.entrySet()) {
                writeInstance(out, entry.getKey(), entry.getValue());
            }
        });
    }

    /**
     * 编码命名空间配置查询结果。
     *
     * <p>Body：boolean found；found=true 时依次为 namespace、description、enabled、updatedAtMs。</p>
     *
     * @param config 命名空间配置，可为 null（表示未找到）
     * @return 确定性编码字节
     */
    public static byte[] encodeNamespace(NamespaceConfig config) {
        return encode(out -> {
            out.writeByte(FORMAT_VERSION);
            out.writeByte(KIND_NAMESPACE);
            writeNamespaceConfig(out, config);
        });
    }

    /**
     * 编码配额策略查询结果。
     *
     * <p>Body：boolean found；found=true 时依次为 namespace、serviceName、maxInstances、maxServices。</p>
     *
     * @param policy 生效配额策略，可为 null（表示未配置）
     * @return 确定性编码字节
     */
    public static byte[] encodeQuotaPolicy(QuotaPolicy policy) {
        return encode(out -> {
            out.writeByte(FORMAT_VERSION);
            out.writeByte(KIND_QUOTA);
            writeQuotaPolicy(out, policy);
        });
    }

    /**
     * 编码全部 ACL 条目。
     *
     * <p>Body：int count → 按 entryId 字典序升序的条目：
     * entryId、principal、namespace、serviceName、action、allow(boolean)。</p>
     *
     * @param entries ACL 条目集合，不能为空（可为空集合）
     * @return 确定性编码字节
     */
    public static byte[] encodeAclEntries(Collection<AclEntry> entries) {
        Objects.requireNonNull(entries, "entries");
        return encode(out -> {
            out.writeByte(FORMAT_VERSION);
            out.writeByte(KIND_ACL);
            TreeMap<String, AclEntry> sorted = new TreeMap<String, AclEntry>();
            for (AclEntry entry : entries) {
                if (entry != null) {
                    sorted.put(entry.entryId(), entry);
                }
            }
            out.writeInt(sorted.size());
            for (AclEntry entry : sorted.values()) {
                writeString(out, entry.entryId());
                writeString(out, entry.principal());
                writeString(out, entry.namespace());
                writeString(out, entry.serviceName());
                writeString(out, entry.action());
                out.writeBoolean(entry.allow());
            }
        });
    }

    /**
     * 编码服务级探测策略查询结果。
     *
     * <p>Body：boolean found；found=true 时依次为 serviceKey（namespace、serviceName、group）、
     * enabled、probeType、path、port(int)、grpcService、intervalMs(long)、timeoutMs(long)、
     * failureThreshold(int)、successThreshold(int)、updatedAtMs(long)。</p>
     *
     * @param policy 探测策略，可为 null（表示该服务未配置策略）
     * @return 确定性编码字节
     */
    public static byte[] encodeProbePolicy(ServiceProbePolicy policy) {
        return encode(out -> {
            out.writeByte(FORMAT_VERSION);
            out.writeByte(KIND_PROBE);
            writeProbePolicy(out, policy);
        });
    }

    /** 写服务策略段：先写 has 标记，再按固定字段顺序写内容。 */
    private static void writeServicePolicy(DataOutputStream out, ServicePolicy policy) throws IOException {
        out.writeBoolean(policy != null);
        if (policy == null) {
            return;
        }
        out.writeInt(policy.defaultWeight());
        out.writeLong(policy.updatedAtMs());
        writeStringMap(out, policy.attributes());
    }

    /** 写命名空间配置段：先写 found/has 标记，再按固定字段顺序写内容。 */
    private static void writeNamespaceConfig(DataOutputStream out, NamespaceConfig config) throws IOException {
        out.writeBoolean(config != null);
        if (config == null) {
            return;
        }
        writeString(out, config.namespace());
        writeString(out, config.description());
        out.writeBoolean(config.enabled());
        out.writeLong(config.updatedAtMs());
    }

    /** 写配额策略段：先写 found/has 标记，再按固定字段顺序写内容。 */
    private static void writeQuotaPolicy(DataOutputStream out, QuotaPolicy policy) throws IOException {
        out.writeBoolean(policy != null);
        if (policy == null) {
            return;
        }
        writeString(out, policy.namespace());
        writeString(out, policy.serviceName());
        out.writeInt(policy.maxInstances());
        out.writeInt(policy.maxServices());
    }

    /** 写服务级探测策略段：先写 found 标记，再按固定字段顺序写内容。 */
    private static void writeProbePolicy(DataOutputStream out, ServiceProbePolicy policy) throws IOException {
        out.writeBoolean(policy != null);
        if (policy == null) {
            return;
        }
        writeString(out, policy.serviceKey().namespace());
        writeString(out, policy.serviceKey().serviceName());
        writeString(out, policy.serviceKey().group());
        out.writeBoolean(policy.enabled());
        writeString(out, policy.probeType());
        writeString(out, policy.path());
        out.writeInt(policy.port());
        writeString(out, policy.grpcService());
        out.writeLong(policy.intervalMs());
        out.writeLong(policy.timeoutMs());
        out.writeInt(policy.failureThreshold());
        out.writeInt(policy.successThreshold());
        out.writeLong(policy.updatedAtMs());
    }

    /** 写单条持久实例：自然键 + 全部业务属性 + 状态元数据（不含墓碑等内部字段）。 */
    private static void writeInstance(DataOutputStream out, CpInstanceKey key, PersistentInstance instance)
            throws IOException {
        writeString(out, key.host());
        out.writeInt(key.port());
        writeString(out, instance.instanceId());
        out.writeBoolean(instance.enabled());
        out.writeInt(instance.weight());
        writeString(out, instance.protocol());
        writeString(out, instance.zone());
        writeString(out, instance.region());
        writeString(out, instance.version());
        writeString(out, instance.cluster());
        writeString(out, instance.resourceVersion());
        out.writeLong(instance.updatedAtMs());
        writeStringMap(out, instance.metadata());
    }

    /** 写 UTF-8 长度前缀字符串；null 统一写为空串，保证编码不会因空值抛异常。 */
    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] bytes = (value == null ? "" : value).getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    /** 写按 key 字典序排列的字符串 Map：固定先写条目数，再顺序写 (key, value)。 */
    private static void writeStringMap(DataOutputStream out, Map<String, String> map) throws IOException {
        TreeMap<String, String> sorted = new TreeMap<String, String>();
        if (map != null) {
            for (Map.Entry<String, String> entry : map.entrySet()) {
                sorted.put(entry.getKey() == null ? "" : entry.getKey(),
                        entry.getValue() == null ? "" : entry.getValue());
            }
        }
        out.writeInt(sorted.size());
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            writeString(out, entry.getKey());
            writeString(out, entry.getValue());
        }
    }

    /**
     * 通用编码模板：创建流、执行写入动作、返回字节；IOException 在本场景属于不可恢复的内部错误。
     *
     * @param body 写入动作
     * @return 编码字节
     */
    private static byte[] encode(IoBody body) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        DataOutputStream out = new DataOutputStream(bytes);
        try {
            body.write(out);
            out.flush();
        } catch (IOException e) {
            throw new IllegalStateException("unexpected CP read payload encoding failure", e);
        }
        return bytes.toByteArray();
    }

    /** 编码动作函数式接口（自建，兼容 JDK 8 且避免受检异常外泄）。 */
    private interface IoBody {
        /** 执行写入。 */
        void write(DataOutputStream out) throws IOException;
    }
}
