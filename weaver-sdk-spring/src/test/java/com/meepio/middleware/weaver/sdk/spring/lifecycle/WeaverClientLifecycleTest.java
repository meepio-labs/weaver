package com.meepio.middleware.weaver.sdk.spring.lifecycle;

import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link WeaverClientLifecycle} 单元测试：覆盖构造参数校验、已关闭客户端不可再启动、
 * 生命周期状态查询以及 stop 幂等语义（不启动真实网络）。
 */
class WeaverClientLifecycleTest {

    @Test
    void rejectsNullClient() {
        DiscoveryProperties props = properties();
        assertThatThrownBy(() -> new WeaverClientLifecycle(null, props))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("client must not be null");
    }

    @Test
    void rejectsNullProperties() {
        WeaverClient client = newClient();
        try {
            assertThatThrownBy(() -> new WeaverClientLifecycle(client, (DiscoveryProperties) null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("properties must not be null");
        } finally {
            client.close();
        }
    }

    @Test
    void startFailsFastWhenClientAlreadyClosed() {
        WeaverClient client = newClient();
        client.close();
        WeaverClientLifecycle lifecycle = new WeaverClientLifecycle(client, properties());

        assertThatThrownBy(lifecycle::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already closed");
        assertThat(lifecycle.isRunning()).isFalse();
    }

    @Test
    void exposesAutoStartupAndPhaseFromConfiguration() {
        WeaverClient client = newClient();
        try {
            DiscoveryProperties props = properties();
            props.setAutoStartup(false);
            WeaverClientLifecycle lifecycle = new WeaverClientLifecycle(client, props);

            assertThat(lifecycle.isAutoStartup()).isFalse();
            assertThat(lifecycle.getPhase()).isEqualTo(org.springframework.context.SmartLifecycle.DEFAULT_PHASE);
            assertThat(lifecycle.getClient()).isSameAs(client);
        } finally {
            client.close();
        }

        WeaverClient defaultClient = newClient();
        try {
            WeaverClientLifecycle lifecycle = new WeaverClientLifecycle(defaultClient, properties());
            assertThat(lifecycle.isAutoStartup()).isTrue();
            assertThat(lifecycle.getPhase()).isEqualTo(org.springframework.context.SmartLifecycle.DEFAULT_PHASE);
        } finally {
            defaultClient.close();
        }
    }

    @Test
    void stopClosesClientAndIsIdempotentWithCallback() {
        WeaverClient client = newClient();
        WeaverClientLifecycle lifecycle = new WeaverClientLifecycle(client, properties());
        final AtomicBoolean callbackInvoked = new AtomicBoolean(false);

        lifecycle.stop(new Runnable() {
            @Override
            public void run() {
                callbackInvoked.set(true);
            }
        });
        lifecycle.stop();
        lifecycle.stop(new Runnable() {
            @Override
            public void run() {
                callbackInvoked.set(true);
            }
        });

        assertThat(client.isClosed()).isTrue();
        assertThat(lifecycle.isRunning()).isFalse();
        assertThat(callbackInvoked).isTrue();
    }

    /** 构造仅含单 endpoint 的最小配置（不启用自动注册）。 */
    private static DiscoveryProperties properties() {
        DiscoveryProperties props = new DiscoveryProperties();
        props.setEndpoints(Collections.singletonList("in-process://unused"));
        return props;
    }

    /** 构造未启动的客户端：本测试只验证状态机，不建立真实连接。 */
    private static WeaverClient newClient() {
        return new WeaverClient(SdkOptions.forEndpoint("in-process://unused"));
    }
}
