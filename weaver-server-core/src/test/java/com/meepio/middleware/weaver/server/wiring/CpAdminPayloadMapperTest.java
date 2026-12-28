package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.AclEntryWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceDelete;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ProbePolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.QuotaPolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ServicePolicyWrite;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CpAdminPayloadMapper} 单测：覆盖七类 CP 写载荷的默认值、全字段映射、严格类型校验与错误码口径。
 */
class CpAdminPayloadMapperTest {

    /** 测试用快捷构造：按 key/value 交替创建有序 Map，避免测试代码重复样板。 */
    private static Map<String, Object> payload(Object... keyValues) {
        Map<String, Object> result = new LinkedHashMap<String, Object>();
        for (int i = 0; i < keyValues.length; i += 2) {
            result.put((String) keyValues[i], keyValues[i + 1]);
        }
        return result;
    }

    /** 断言映射抛出的异常是带指定权威错误码的 RegistryException。 */
    private static void assertInvalid(CpOperation operation, Map<String, Object> payload, ErrorCode expected) {
        assertThatThrownBy(() -> CpAdminPayloadMapper.map(operation, payload))
                .isInstanceOf(RegistryException.class)
                .satisfies(error -> assertThat(((RegistryException) error).code()).isEqualTo(expected));
    }

    // ------------------------------------------------------------------
    // PUT_NAMESPACE
    // ------------------------------------------------------------------

    /** 仅填必填 namespace 时，description 归一化为空串、enabled 默认 true，并去除首尾空白。 */
    @Test
    void putNamespaceAppliesDefaultsAndTrimsNamespace() {
        NamespaceWrite write = (NamespaceWrite) CpAdminPayloadMapper.map(CpOperation.PUT_NAMESPACE,
                payload("namespace", "  prod  "));

        assertThat(write.namespace()).isEqualTo("prod");
        assertThat(write.description()).isEmpty();
        assertThat(write.enabled()).isTrue();
    }

    /** 显式 description / enabled 应完整映射。 */
    @Test
    void putNamespaceMapsExplicitDescriptionAndEnabled() {
        NamespaceWrite write = (NamespaceWrite) CpAdminPayloadMapper.map(CpOperation.PUT_NAMESPACE,
                payload("namespace", "prod", "description", "  production  ", "enabled", Boolean.FALSE));

        assertThat(write.namespace()).isEqualTo("prod");
        assertThat(write.description()).isEqualTo("production");
        assertThat(write.enabled()).isFalse();
    }

    // ------------------------------------------------------------------
    // PUT_PERSISTENT_INSTANCE
    // ------------------------------------------------------------------

    /** 仅填必填字段时，持久实例的默认权重/启用状态/可选文本应保持权威默认值。 */
    @Test
    void putPersistentInstanceAppliesDefaults() {
        PersistentInstanceWrite write = (PersistentInstanceWrite) CpAdminPayloadMapper.map(
                CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "cluster", "default", "port", Integer.valueOf(8080), "instanceId", "orders-1"));

        assertThat(write.key().serviceKey().namespace()).isEqualTo("prod");
        assertThat(write.key().serviceKey().serviceName()).isEqualTo("orders");
        assertThat(write.key().host()).isEqualTo("10.0.0.1");
        assertThat(write.key().port()).isEqualTo(8080);
        PersistentInstanceSpec spec = write.spec();
        assertThat(spec.instanceId()).isEqualTo("orders-1");
        assertThat(spec.enabled()).isTrue();
        assertThat(spec.weight()).isEqualTo(100);
        assertThat(spec.metadata()).isEmpty();
        assertThat(spec.protocol()).isEmpty();
        assertThat(spec.zone()).isEmpty();
        assertThat(spec.region()).isEmpty();
        assertThat(spec.version()).isEmpty();
        assertThat(spec.cluster()).isEqualTo("default");
    }

    /** 所有可选字段应完整映射，metadata 保留字符串键值并由模型稳定排序。 */
    @Test
    void putPersistentInstanceMapsAllFields() {
        Map<String, Object> metadata = new LinkedHashMap<String, Object>();
        metadata.put("b", "2");
        metadata.put(" a ", "1");

        PersistentInstanceWrite write = (PersistentInstanceWrite) CpAdminPayloadMapper.map(
                CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "cluster", "blue",
                        "host", "10.0.0.1", "port", Integer.valueOf(8443), "instanceId", "orders-1",
                        "enabled", Boolean.FALSE, "weight", Integer.valueOf(50), "metadata", metadata,
                        "protocol", "grpc", "zone", "zone-a", "region", "cn-north", "version", "v1"));

        assertThat(write.key().port()).isEqualTo(8443);
        PersistentInstanceSpec spec = write.spec();
        assertThat(spec.cluster()).isEqualTo("blue");
        assertThat(spec.enabled()).isFalse();
        assertThat(spec.weight()).isEqualTo(50);
        assertThat(spec.metadata()).containsEntry("a", "1").containsEntry("b", "2");
        assertThat(spec.metadata().keySet()).containsExactly("a", "b");
        assertThat(spec.protocol()).isEqualTo("grpc");
        assertThat(spec.zone()).isEqualTo("zone-a");
        assertThat(spec.region()).isEqualTo("cn-north");
        assertThat(spec.version()).isEqualTo("v1");
    }

    // ------------------------------------------------------------------
    // DELETE_PERSISTENT_INSTANCE
    // ------------------------------------------------------------------

    /** 删除载荷只需要定位实例的自然键（服务三元组 + host + port）。 */
    @Test
    void deletePersistentInstanceMapsNaturalKey() {
        PersistentInstanceDelete delete = (PersistentInstanceDelete) CpAdminPayloadMapper.map(
                CpOperation.DELETE_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default",
                        "host", "10.0.0.2", "port", Integer.valueOf(9090)));

        assertThat(delete.key().serviceKey().namespace()).isEqualTo("prod");
        assertThat(delete.key().serviceKey().serviceName()).isEqualTo("orders");
        assertThat(delete.key().serviceKey().group()).isEqualTo("default");
        assertThat(delete.key().host()).isEqualTo("10.0.0.2");
        assertThat(delete.key().port()).isEqualTo(9090);
    }

    // ------------------------------------------------------------------
    // PUT_SERVICE_POLICY
    // ------------------------------------------------------------------

    /** 服务策略权重与属性应完整映射。 */
    @Test
    void putServicePolicyMapsWeightAndAttributes() {
        Map<String, Object> attributes = new LinkedHashMap<String, Object>();
        attributes.put("canary", "true");

        ServicePolicyWrite write = (ServicePolicyWrite) CpAdminPayloadMapper.map(CpOperation.PUT_SERVICE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "group", "default",
                        "defaultWeight", Integer.valueOf(80), "attributes", attributes));

        assertThat(write.serviceKey().namespace()).isEqualTo("prod");
        assertThat(write.serviceKey().serviceName()).isEqualTo("orders");
        assertThat(write.serviceKey().group()).isEqualTo("default");
        assertThat(write.defaultWeight()).isEqualTo(80);
        assertThat(write.attributes()).containsEntry("canary", "true");
    }

    /** 服务策略默认权重缺省（必填字段缺失）必须拒绝。 */
    @Test
    void putServicePolicyRequiresDefaultWeight() {
        assertInvalid(CpOperation.PUT_SERVICE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "group", "default"), ErrorCode.INVALID_ARGUMENT);
    }

    // ------------------------------------------------------------------
    // PUT_ACL_ENTRY
    // ------------------------------------------------------------------

    /** ACL 的 namespace/serviceName 缺省归一化为通配符，allow 必须是布尔值。 */
    @Test
    void putAclEntryDefaultsWildcards() {
        AclEntryWrite write = (AclEntryWrite) CpAdminPayloadMapper.map(CpOperation.PUT_ACL_ENTRY,
                payload("entryId", "e-1", "principal", "alice", "action", "READ", "allow", Boolean.TRUE));

        AclEntry entry = write.entry();
        assertThat(entry.entryId()).isEqualTo("e-1");
        assertThat(entry.principal()).isEqualTo("alice");
        assertThat(entry.namespace()).isEqualTo("*");
        assertThat(entry.serviceName()).isEqualTo("*");
        assertThat(entry.action()).isEqualTo("READ");
        assertThat(entry.allow()).isTrue();
    }

    /** ACL 显式通配字段不能为空白；allow 缺失必须拒绝。 */
    @Test
    void putAclEntryRejectsBlankWildcardAndMissingAllow() {
        assertInvalid(CpOperation.PUT_ACL_ENTRY,
                payload("entryId", "e-1", "principal", "alice", "action", "READ", "allow", Boolean.TRUE,
                        "namespace", "   "),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_ACL_ENTRY,
                payload("entryId", "e-1", "principal", "alice", "action", "READ"),
                ErrorCode.INVALID_ARGUMENT);
    }

    // ------------------------------------------------------------------
    // PUT_QUOTA_POLICY
    // ------------------------------------------------------------------

    /** 配额上限允许负数（表示不限制），serviceName 缺省为通配符。 */
    @Test
    void putQuotaPolicyAllowsNegativeLimitsAndDefaultsServiceName() {
        QuotaPolicyWrite write = (QuotaPolicyWrite) CpAdminPayloadMapper.map(CpOperation.PUT_QUOTA_POLICY,
                payload("namespace", "prod", "maxInstances", Integer.valueOf(-1),
                        "maxServices", Integer.valueOf(-1)));

        QuotaPolicy policy = write.policy();
        assertThat(policy.namespace()).isEqualTo("prod");
        assertThat(policy.serviceName()).isEqualTo("*");
        assertThat(policy.key()).isEqualTo("prod|*");
        assertThat(policy.maxInstances()).isEqualTo(-1);
        assertThat(policy.maxServices()).isEqualTo(-1);
    }

    /** 配额上限必须是整数，数字字符串与小数值都拒绝。 */
    @Test
    void putQuotaPolicyRejectsNonIntegerLimits() {
        assertInvalid(CpOperation.PUT_QUOTA_POLICY,
                payload("namespace", "prod", "maxInstances", "10", "maxServices", Integer.valueOf(10)),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_QUOTA_POLICY,
                payload("namespace", "prod", "maxInstances", Double.valueOf(10.0),
                        "maxServices", Integer.valueOf(10)),
                ErrorCode.INVALID_ARGUMENT);
    }

    // ------------------------------------------------------------------
    // 通用严格校验
    // ------------------------------------------------------------------

    /** 任何未知字段都必须拒绝，避免拼写错误被静默忽略。 */
    @Test
    void rejectsUnknownFields() {
        assertInvalid(CpOperation.PUT_NAMESPACE,
                payload("namespace", "prod", "enabld", Boolean.FALSE), ErrorCode.INVALID_ARGUMENT);
    }

    /** 严格 JSON 类型：字符串字段不接受数字、整数字段不接受字符串/布尔、布尔字段不接受字符串。 */
    @Test
    void rejectsTypeCoercion() {
        assertInvalid(CpOperation.PUT_NAMESPACE,
                payload("namespace", Integer.valueOf(123)), ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "port", "8080", "instanceId", "orders-1"),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "port", Integer.valueOf(8080), "instanceId", "orders-1", "enabled", "true"),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_ACL_ENTRY,
                payload("entryId", "e-1", "principal", "alice", "action", "READ", "allow", "true"),
                ErrorCode.INVALID_ARGUMENT);
    }

    /** 模型层的范围/非空校验异常也应转换为 INVALID_ARGUMENT。 */
    @Test
    void rejectsInvalidModelValues() {
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "port", Integer.valueOf(70000), "instanceId", "orders-1"),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "port", Integer.valueOf(8080), "instanceId", "orders-1", "weight", Integer.valueOf(-1)),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_NAMESPACE,
                payload("namespace", "   "), ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_NAMESPACE, payload(), ErrorCode.INVALID_ARGUMENT);
    }

    /** metadata / attributes 必须是扁平字符串映射，拒绝嵌套对象、非字符串值与空键。 */
    @Test
    void rejectsInvalidStringMaps() {
        Map<String, Object> nested = new LinkedHashMap<String, Object>();
        nested.put("inner", payload("k", "v"));
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "port", Integer.valueOf(8080), "instanceId", "orders-1", "metadata", nested),
                ErrorCode.INVALID_ARGUMENT);

        Map<String, Object> nonStringValue = new LinkedHashMap<String, Object>();
        nonStringValue.put("k", Integer.valueOf(1));
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "port", Integer.valueOf(8080), "instanceId", "orders-1", "metadata", nonStringValue),
                ErrorCode.INVALID_ARGUMENT);

        Map<String, Object> blankKey = new LinkedHashMap<String, Object>();
        blankKey.put("   ", "v");
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "port", Integer.valueOf(8080), "instanceId", "orders-1", "metadata", blankKey),
                ErrorCode.INVALID_ARGUMENT);
    }

    /** 显式传入 null 的可选字段应拒绝，而不是静默按缺省值处理。 */
    @Test
    void rejectsExplicitNullOptionalField() {
        assertInvalid(CpOperation.PUT_NAMESPACE,
                payload("namespace", "prod", "description", null), ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "host", "10.0.0.1",
                        "port", Integer.valueOf(8080), "instanceId", "orders-1", "metadata", null),
                ErrorCode.INVALID_ARGUMENT);
    }

    /** 服务键相关 CP 写载荷必须显式携带非空 group，缺失 group 直接拒绝。 */
    @Test
    void serviceKeyPayloadsRequireExplicitGroup() {
        assertInvalid(CpOperation.PUT_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "host", "10.0.0.1",
                        "port", Integer.valueOf(8080), "instanceId", "orders-1"),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.DELETE_PERSISTENT_INSTANCE,
                payload("namespace", "prod", "serviceName", "orders", "host", "10.0.0.1",
                        "port", Integer.valueOf(8080)),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_SERVICE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "defaultWeight", Integer.valueOf(10)),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PROBE_POLICY,
                payload("namespace", "prod", "serviceName", "orders"),
                ErrorCode.INVALID_ARGUMENT);
    }

    // ------------------------------------------------------------------
    // PUT_PROBE_POLICY
    // ------------------------------------------------------------------

    /** 仅填必填字段时，探测策略使用权威默认值，且命名空间/服务名去除首尾空白。 */
    @Test
    void putProbePolicyAppliesDefaults() {
        ProbePolicyWrite write = (ProbePolicyWrite) CpAdminPayloadMapper.map(CpOperation.PUT_PROBE_POLICY,
                payload("namespace", "  prod ", "serviceName", " orders ", "group", " default "));

        assertThat(write.serviceKey().namespace()).isEqualTo("prod");
        assertThat(write.serviceKey().serviceName()).isEqualTo("orders");
        assertThat(write.serviceKey().group()).isEqualTo("default");
        assertThat(write.enabled()).isTrue();
        assertThat(write.probeType()).isEqualTo("tcp");
        assertThat(write.path()).isEqualTo("/");
        assertThat(write.port()).isZero();
        assertThat(write.grpcService()).isEmpty();
        assertThat(write.intervalMs()).isEqualTo(5_000L);
        assertThat(write.timeoutMs()).isEqualTo(1_000L);
        assertThat(write.failureThreshold()).isEqualTo(3);
        assertThat(write.successThreshold()).isEqualTo(2);
    }

    /** 全部字段显式传入：探测类型/路径归一化后完整映射。 */
    @Test
    void putProbePolicyMapsAllFieldsAndNormalizes() {
        ProbePolicyWrite write = (ProbePolicyWrite) CpAdminPayloadMapper.map(CpOperation.PUT_PROBE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "group", "default",
                        "enabled", Boolean.FALSE, "probeType", " gRPC ", "path", "healthz",
                        "port", Integer.valueOf(9090), "grpcService", " orders.Orders ",
                        "intervalMs", Long.valueOf(2000), "timeoutMs", Integer.valueOf(300),
                        "failureThreshold", Integer.valueOf(4), "successThreshold", Integer.valueOf(2)));

        assertThat(write.serviceKey().group()).isEqualTo("default");
        assertThat(write.enabled()).isFalse();
        assertThat(write.probeType()).isEqualTo("grpc");
        assertThat(write.path()).isEqualTo("/healthz");
        assertThat(write.port()).isEqualTo(9090);
        assertThat(write.grpcService()).isEqualTo("orders.Orders");
        assertThat(write.intervalMs()).isEqualTo(2_000L);
        assertThat(write.timeoutMs()).isEqualTo(300L);
        assertThat(write.failureThreshold()).isEqualTo(4);
        assertThat(write.successThreshold()).isEqualTo(2);
    }

    /** 非法探测策略字段、未知字段与错误类型统一拒绝为 INVALID_ARGUMENT。 */
    @Test
    void putProbePolicyRejectsInvalidFields() {
        assertInvalid(CpOperation.PUT_PROBE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "probeType", "udp"),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PROBE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "port", Integer.valueOf(70000)),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PROBE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "intervalMs", Integer.valueOf(0)),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PROBE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "unknown", "x"),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PROBE_POLICY,
                payload("namespace", "prod", "serviceName", "orders", "group", "default", "timeoutMs", "1000"),
                ErrorCode.INVALID_ARGUMENT);
        assertInvalid(CpOperation.PUT_PROBE_POLICY,
                payload("serviceName", "orders", "group", "default"), ErrorCode.INVALID_ARGUMENT);
    }
}
