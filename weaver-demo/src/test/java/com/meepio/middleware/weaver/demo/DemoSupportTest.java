package com.meepio.middleware.weaver.demo;

import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DemoSupport} 单测：覆盖命令行参数解析、范围校验、SDK 选项构造与 proto 键构造。
 */
class DemoSupportTest {
    /** 解析 {@code --key value} 参数：缺失返回默认值，重复出现时后者生效。 */
    @Test
    void parsesStringArgumentsAndDefaults() {
        String[] args = new String[] {"--endpoint", "10.0.0.1:9090", "--service", "orders"};
        assertThat(DemoSupport.arg(args, "--endpoint", "127.0.0.1:9090")).isEqualTo("10.0.0.1:9090");
        assertThat(DemoSupport.arg(args, "--service", "demo-orders")).isEqualTo("orders");
        assertThat(DemoSupport.arg(args, "--namespace", "default")).isEqualTo("default");
        assertThat(DemoSupport.wantsHelp(new String[] {"--port", "8080", "--help"})).isTrue();
        assertThat(DemoSupport.wantsHelp(new String[] {"--port", "8080"})).isFalse();
    }

    /** 参数缺值、类型错误或越界一律抛出 IllegalArgumentException，便于脚本 fail-fast。 */
    @Test
    void rejectsMissingOrInvalidArguments() {
        assertThatThrownBy(() -> DemoSupport.arg(new String[] {"--endpoint"}, "--endpoint", "x"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing value");
        assertThatThrownBy(() -> DemoSupport.arg(new String[] {"--endpoint", "--service", "x"},
                "--endpoint", "x")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DemoSupport.intArg(new String[] {"--port", "abc"}, "--port", 8080, 1, 65535))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DemoSupport.intArg(new String[] {"--port", "70000"}, "--port", 8080, 1, 65535))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("between");
        assertThatThrownBy(() -> DemoSupport.nonNegativeLongArg(new String[] {"--duration-seconds", "-1"},
                "--duration-seconds", 0L)).isInstanceOf(IllegalArgumentException.class);
    }

    /** SDK 选项包含端点/客户端标识，且仅在显式传入缓存目录时开启磁盘缓存。 */
    @Test
    void buildsClientOptionsWithOptionalDiskCache() {
        SdkOptions plain = DemoSupport.clientOptions("127.0.0.1:9090", "demo-client", "");
        assertThat(plain.clientId()).isEqualTo("demo-client");
        assertThat(plain.protocolVersion()).isEqualTo(1);
        assertThat(plain.rpcTimeoutMs()).isEqualTo(5_000L);
        assertThat(plain.localSnapshotDir()).isNull();
        assertThat(plain.allowStaleOnStartup()).isFalse();

        SdkOptions cached = DemoSupport.clientOptions("127.0.0.1:9090", "demo-client", "/tmp/demo-cache");
        assertThat(cached.localSnapshotDir()).isEqualTo("/tmp/demo-cache");
        assertThat(cached.allowStaleOnStartup()).isTrue();
    }

    /** proto 服务键/实例键构造字段正确，空字段拒绝。 */
    @Test
    void buildsProtoKeys() {
        ServiceKey key = DemoSupport.serviceKey("prod", "orders", "gray");
        assertThat(key.getNamespace()).isEqualTo("prod");
        assertThat(key.getServiceName()).isEqualTo("orders");
        assertThat(key.getCluster()).isEqualTo("gray");
        assertThat(DemoSupport.instanceKey(key, "10.0.0.1", 8080).getPort()).isEqualTo(8080);
        assertThatThrownBy(() -> DemoSupport.serviceKey(" ", "orders", "gray"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
