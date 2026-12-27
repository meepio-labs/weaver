package com.meepio.middleware.weaver.server.spring.config;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.SystemClock;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link WeaverServerProperties} 单测：覆盖默认值转换、CP/Admin/集群配置映射与缺失 node-id 的快速失败。
 */
class WeaverServerPropertiesTest {
    /** 测试临时目录：避免 epoch.state 写入固定路径导致重复执行时水位冲突。 */
    @TempDir
    Path tempDir;

    /** 默认配置转换：节点身份、监听、管理面与 CP 默认关闭。 */
    @Test
    void convertsDefaultsToServerOptions() {
        WeaverServerProperties properties = new WeaverServerProperties();
        properties.setNodeId("boot-node-1");
        ServerOptions options = properties.toServerOptions(RegistryConfig.defaults(), SystemClock.INSTANCE);

        assertThat(options.nodeId()).isEqualTo("boot-node-1");
        assertThat(options.host()).isEqualTo(ServerOptions.DEFAULT_HOST);
        assertThat(options.port()).isEqualTo(ServerOptions.DEFAULT_PORT);
        assertThat(options.cpEnabled()).isFalse();
        assertThat(options.adminEnabled()).isFalse();
        assertThat(options.seeds()).isEmpty();
        assertThat(options.epoch()).isPositive();
    }

    /** 全字段映射：种子、CP、管理面令牌与审计文件全部进入 ServerOptions。 */
    @Test
    void mapsAllNestedFields() {
        WeaverServerProperties properties = new WeaverServerProperties();
        properties.setNodeId("node-2");
        properties.setHost("127.0.0.1");
        properties.setPort(19090);
        properties.setAdvertiseHost("10.0.0.2");
        properties.setEpoch(123456789L);
        properties.setUpEpoch(7L);
        properties.setDataDir(tempDir.resolve("node-1").toString());
        properties.setSeeds(Collections.singletonList("node-1=10.0.0.1:9090"));

        WeaverServerProperties.Cp cp = properties.getCp();
        cp.setEnabled(true);
        cp.setDataDir(tempDir.resolve("cp-1").toString());
        cp.setGroupId("demo-cp");
        cp.setPeerId("127.0.0.1:19092");
        cp.setPeers(Arrays.asList("127.0.0.1:19092", "10.0.0.2:19092"));

        WeaverServerProperties.Admin admin = properties.getAdmin();
        admin.setEnabled(true);
        admin.setHost("127.0.0.1");
        admin.setPort(19091);
        admin.setTokens(Arrays.asList("viewer:VIEWER:demo-viewer-token", "ops:OPERATOR:demo-ops-token"));
        admin.setAuditFile("/tmp/weaver-admin-audit.jsonl");

        ServerOptions options = properties.toServerOptions(RegistryConfig.defaults(), SystemClock.INSTANCE);

        assertThat(options.nodeId()).isEqualTo("node-2");
        assertThat(options.port()).isEqualTo(19090);
        assertThat(options.advertiseHost()).isEqualTo("10.0.0.2");
        assertThat(options.epoch()).isEqualTo(123456789L);
        assertThat(options.upEpoch()).isEqualTo(7L);
        assertThat(options.seeds()).hasSize(1);
        assertThat(options.cpEnabled()).isTrue();
        assertThat(options.cpDataDir()).isEqualTo(tempDir.resolve("cp-1").toString());
        assertThat(options.cpGroupId()).isEqualTo("demo-cp");
        assertThat(options.cpPeerId()).isEqualTo("127.0.0.1:19092");
        assertThat(options.cpPeers()).containsExactly("127.0.0.1:19092", "10.0.0.2:19092");
        assertThat(options.adminEnabled()).isTrue();
        assertThat(options.adminHost()).isEqualTo("127.0.0.1");
        assertThat(options.adminPort()).isEqualTo(19091);
        assertThat(options.adminTokens()).hasSize(2);
        assertThat(options.adminAuditLogFile()).isEqualTo("/tmp/weaver-admin-audit.jsonl");
    }

    /** node-id 缺失、CP 缺目录等非法配置启动期 fail-fast。 */
    @Test
    void rejectsMissingRequiredFields() {
        WeaverServerProperties noNode = new WeaverServerProperties();
        assertThatThrownBy(() -> noNode.toServerOptions(RegistryConfig.defaults(), SystemClock.INSTANCE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("weaver.server.node-id");

        WeaverServerProperties badCp = new WeaverServerProperties();
        badCp.setNodeId("node-cp");
        badCp.getCp().setEnabled(true);
        assertThatThrownBy(() -> badCp.toServerOptions(RegistryConfig.defaults(), SystemClock.INSTANCE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cp.data-dir");
    }
}
