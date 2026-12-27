package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.server.cluster.SeedNode;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ServerArgs} 单测：覆盖默认值、全量参数解析与非法参数拒绝。
 */
class ServerArgsTest {
    /** 仅提供必填 node-id 时，其余参数使用默认值，epoch 使用调用方缺省值。 */
    @Test
    void parsesRequiredNodeIdWithDefaults() {
        ServerOptions options = ServerArgs.parse(new String[]{"--node-id", "node-a"},
                RegistryConfig.defaults(), 123L);

        assertThat(options.nodeId()).isEqualTo("node-a");
        assertThat(options.epoch()).isEqualTo(123L);
        assertThat(options.host()).isEqualTo(ServerOptions.DEFAULT_HOST);
        assertThat(options.port()).isEqualTo(ServerOptions.DEFAULT_PORT);
    }

    /** 全量参数按命令行顺序解析，epoch/port/host 覆盖默认值。 */
    @Test
    void parsesAllArguments() {
        ServerOptions options = ServerArgs.parse(new String[]{
                "--node-id", "node-b",
                "--host", "127.0.0.1",
                "--port", "19090",
                "--epoch", "99"
        }, RegistryConfig.defaults(), 1L);

        assertThat(options.nodeId()).isEqualTo("node-b");
        assertThat(options.host()).isEqualTo("127.0.0.1");
        assertThat(options.port()).isEqualTo(19090);
        assertThat(options.epoch()).isEqualTo(99L);
    }

    /** 缺少必填 node-id 必须失败，避免进程以空身份启动。 */
    @Test
    void rejectsMissingNodeId() {
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--port", "9090"},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--node-id");
    }

    /** 未知参数必须失败，避免运维把参数拼错后静默忽略。 */
    @Test
    void rejectsUnknownArgument() {
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--node-id", "node-a", "--unknown", "x"},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown argument");
    }

    /** 缺值参数必须失败，不能把后续参数误吞为值。 */
    @Test
    void rejectsMissingValue() {
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--node-id"},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing value");
    }

    /** 非数字端口必须失败并指出参数名。 */
    @Test
    void rejectsNonNumericPort() {
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--node-id", "node-a", "--port", "not-a-port"},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--port");
    }

    /** 集群相关参数：advertise-host、up-epoch 与可重复 seed 正确解析并进入不可变选项。 */
    @Test
    void parsesClusterArguments() {
        ServerOptions options = ServerArgs.parse(new String[]{
                "--node-id", "node-a",
                "--epoch", "10",
                "--advertise-host", "10.0.0.1",
                "--up-epoch", "12",
                "--seed", "node-b=10.0.0.2:9090",
                "--seed", "node-c=10.0.0.3:9091"
        }, RegistryConfig.defaults(), 1L);

        assertThat(options.advertiseHost()).isEqualTo("10.0.0.1");
        assertThat(options.upEpoch()).isEqualTo(12L);
        assertThat(options.seeds()).containsExactly(
                new SeedNode("node-b", "10.0.0.2", 9090),
                new SeedNode("node-c", "10.0.0.3", 9091));
    }

    /** 未显式配置时：advertiseHost 回落到 host，upEpoch 回落到 AP epoch，seed 保持空。 */
    @Test
    void clusterDefaultsFallBackToEpochHostAndEmptySeeds() {
        ServerOptions options = ServerArgs.parse(new String[]{
                "--node-id", "node-a",
                "--host", "127.0.0.1",
                "--epoch", "7"
        }, RegistryConfig.defaults(), 1L);

        assertThat(options.advertiseHost()).isEqualTo("127.0.0.1");
        assertThat(options.upEpoch()).isEqualTo(7L);
        assertThat(options.seeds()).isEmpty();
    }

    /** 非法 seed 或负数 up-epoch 必须失败并给出明确原因。 */
    @Test
    void rejectsInvalidClusterArguments() {
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--seed", "bad-seed"
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("seed");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--up-epoch", "-1"
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("upEpoch");
    }

    /** CP 相关参数：开关、数据目录、组标识、本节点地址与可重复成员正确解析。 */
    @Test
    void parsesCpArguments() {
        ServerOptions options = ServerArgs.parse(new String[]{
                "--node-id", "node-a",
                "--cp", "true",
                "--cp-data-dir", "/tmp/weaver-cp",
                "--cp-group-id", "weaver-cp-prod",
                "--cp-peer-id", "10.0.0.1:9100",
                "--cp-peer", "10.0.0.1:9100",
                "--cp-peer", "10.0.0.2:9100"
        }, RegistryConfig.defaults(), 1L);

        assertThat(options.cpEnabled()).isTrue();
        assertThat(options.cpDataDir()).isEqualTo("/tmp/weaver-cp");
        assertThat(options.cpGroupId()).isEqualTo("weaver-cp-prod");
        assertThat(options.cpPeerId()).isEqualTo("10.0.0.1:9100");
        assertThat(options.cpPeers()).containsExactly("10.0.0.1:9100", "10.0.0.2:9100");
    }

    /** 未配置 CP 成员时默认退化为仅本节点的单节点 Raft 组；未开启时保持关闭。 */
    @Test
    void cpDefaultsToDisabledAndSingleNodeWhenEnabled() {
        ServerOptions disabled = ServerArgs.parse(new String[]{"--node-id", "node-a"},
                RegistryConfig.defaults(), 1L);
        assertThat(disabled.cpEnabled()).isFalse();
        assertThat(disabled.cpPeers()).isEmpty();
        assertThat(disabled.cpGroupId()).isEqualTo(ServerOptions.DEFAULT_CP_GROUP_ID);

        ServerOptions single = ServerArgs.parse(new String[]{
                "--node-id", "node-a",
                "--cp", "true",
                "--cp-data-dir", "/tmp/weaver-cp",
                "--cp-peer-id", "127.0.0.1:9100"
        }, RegistryConfig.defaults(), 1L);
        assertThat(single.cpEnabled()).isTrue();
        assertThat(single.cpPeers()).containsExactly("127.0.0.1:9100");
    }

    /** 非法布尔值、开启 CP 但缺数据目录或本节点地址必须失败。 */
    @Test
    void rejectsInvalidCpArguments() {
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--cp", "maybe"
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--cp");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--cp", "true", "--cp-peer-id", "127.0.0.1:9100"
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cpDataDir");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--cp", "true", "--cp-data-dir", "/tmp/weaver-cp"
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cpPeerId");
    }

    /** 管理 HTTP 参数：开关、监听地址、端口与可重复令牌规格正确解析。 */
    @Test
    void parsesAdminHttpArguments() {
        ServerOptions options = ServerArgs.parse(new String[]{
                "--node-id", "node-a",
                "--admin-http", "true",
                "--admin-host", "10.0.0.1",
                "--admin-port", "19091",
                "--admin-token", "viewer:VIEWER:viewer-token",
                "--admin-token", "ops:OPERATOR:ops-token"
        }, RegistryConfig.defaults(), 1L);

        assertThat(options.adminEnabled()).isTrue();
        assertThat(options.adminHost()).isEqualTo("10.0.0.1");
        assertThat(options.adminPort()).isEqualTo(19091);
        assertThat(options.adminTokens()).containsExactly(
                "viewer:VIEWER:viewer-token", "ops:OPERATOR:ops-token");
    }

    /** 未显式配置管理 HTTP 时默认关闭、仅本机回环监听且令牌列表为空（默认拒绝全部请求）。 */
    @Test
    void adminDefaultsToDisabledLoopbackAndEmptyTokens() {
        ServerOptions options = ServerArgs.parse(new String[]{"--node-id", "node-a"},
                RegistryConfig.defaults(), 1L);

        assertThat(options.adminEnabled()).isFalse();
        assertThat(options.adminHost()).isEqualTo(ServerOptions.DEFAULT_ADMIN_HOST);
        assertThat(options.adminHost()).isEqualTo("127.0.0.1");
        assertThat(options.adminPort()).isEqualTo(ServerOptions.DEFAULT_ADMIN_PORT);
        assertThat(options.adminPort()).isEqualTo(9091);
        assertThat(options.adminTokens()).isEmpty();
    }

    /** 非法管理 HTTP 参数必须失败并指出参数名。 */
    @Test
    void rejectsInvalidAdminHttpArguments() {
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--admin-http", "maybe"
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--admin-http");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--admin-port", "not-a-port"
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--admin-port");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--admin-port", "70000"
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("adminPort");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--admin-host", "   "
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("adminHost");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--admin-token", "   "
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("adminToken");
    }

    /** data-dir 参数解析；未配置时为 null；空白路径拒绝。 */
    @Test
    void parsesAndValidatesDataDir() {
        ServerOptions options = ServerArgs.parse(new String[]{
                "--node-id", "node-a",
                "--data-dir", "/var/lib/weaver/node-a"
        }, RegistryConfig.defaults(), 1L);
        assertThat(options.dataDir()).isEqualTo("/var/lib/weaver/node-a");
        assertThat(options.epochExplicit()).isFalse();
        assertThat(options.upEpochExplicit()).isFalse();

        ServerOptions defaultOptions = ServerArgs.parse(new String[]{"--node-id", "node-a"},
                RegistryConfig.defaults(), 1L);
        assertThat(defaultOptions.dataDir()).isNull();

        assertThatThrownBy(() -> ServerArgs.parse(new String[]{
                "--node-id", "node-a", "--data-dir", "   "
        }, RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dataDir");
    }

    /** 显式 --epoch / --up-epoch 标记为显式；未传时使用默认 epoch 且不标记显式。 */
    @Test
    void tracksExplicitEpochFlagsForPersistenceBootstrap() {
        ServerOptions defaults = ServerArgs.parse(new String[]{"--node-id", "node-a"},
                RegistryConfig.defaults(), 123L);
        assertThat(defaults.epoch()).isEqualTo(123L);
        assertThat(defaults.epochExplicit()).isFalse();
        assertThat(defaults.upEpochExplicit()).isFalse();

        ServerOptions explicit = ServerArgs.parse(new String[]{
                "--node-id", "node-a",
                "--epoch", "456",
                "--up-epoch", "789"
        }, RegistryConfig.defaults(), 123L);
        assertThat(explicit.epoch()).isEqualTo(456L);
        assertThat(explicit.epochExplicit()).isTrue();
        assertThat(explicit.upEpoch()).isEqualTo(789L);
        assertThat(explicit.upEpochExplicit()).isTrue();
    }
}
