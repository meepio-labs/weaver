package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.server.cluster.SeedNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ServerConfigFile} 与 {@link ServerArgs} {@code --config} 合并单测。
 *
 * <p>覆盖：Properties 文件加载、服务端参数与 {@code weaver.registry.*} 覆盖、命令行优先级、
 * 列表参数整体覆盖语义、未知键/非法值/文件缺失 fail-fast。</p>
 */
class ServerConfigFileTest {
    /** JUnit 临时目录。 */
    @TempDir
    Path tempDir;

    /** 写入配置文件并返回路径（UTF-8）。 */
    private Path writeConfig(String name, String content) throws IOException {
        Path file = tempDir.resolve(name);
        Files.write(file, content.getBytes(StandardCharsets.UTF_8));
        return file;
    }

    /** 完整配置文件：服务参数 + 集中配置覆盖全部生效；命令行未显式列表时使用文件列表。 */
    @Test
    void parsesConfigFileValuesAndRegistryOverrides() throws IOException {
        Path file = writeConfig("weaver.properties", ""
                + "# server options\n"
                + "weaver.nodeId=node-file\n"
                + "weaver.host=10.0.0.1\n"
                + "weaver.port=19090\n"
                + "weaver.epoch=1234\n"
                + "weaver.upEpoch=2345\n"
                + "weaver.dataDir=/var/lib/weaver/node-file\n"
                + "weaver.advertiseHost=10.0.0.1\n"
                + "weaver.seed=node-b=10.0.0.2:9090,node-c=10.0.0.3:9090\n"
                + "weaver.cp.enabled=true\n"
                + "weaver.cp.dataDir=/var/lib/weaver/cp\n"
                + "weaver.cp.groupId=weaver-cp-file\n"
                + "weaver.cp.peerId=10.0.0.1:9100\n"
                + "weaver.cp.peers=10.0.0.1:9100,10.0.0.2:9100\n"
                + "weaver.admin.enabled=true\n"
                + "weaver.admin.host=127.0.0.1\n"
                + "weaver.admin.port=19091\n"
                + "weaver.admin.tokens=viewer:VIEWER:vtoken,ops:OPERATOR:otoken\n"
                + "weaver.admin.auditFile=/var/log/weaver/admin-audit.jsonl\n"
                + "# registry overrides\n"
                + "weaver.registry.heartbeatIntervalMs=6000\n"
                + "weaver.registry.pushCoalesceWindowMs=300\n"
                + "weaver.registry.swimFanout=4\n"
                + "weaver.registry.probeEnabled=true\n"
                + "weaver.registry.probeIntervalMs=2000\n"
                + "weaver.registry.probeJitterPercent=0\n");

        ServerConfigFile parsedFile = ServerConfigFile.load(file);
        assertThat(parsedFile.source()).isEqualTo(file);
        assertThat(parsedFile.contains(ServerConfigFile.KEY_NODE_ID)).isTrue();
        assertThat(parsedFile.getList(ServerConfigFile.KEY_ADMIN_TOKENS))
                .containsExactly("viewer:VIEWER:vtoken", "ops:OPERATOR:otoken");

        RegistryConfig config = parsedFile.applyRegistryConfig(RegistryConfig.defaults());
        assertThat(config.heartbeatIntervalMs()).isEqualTo(6_000L);
        assertThat(config.pushCoalesceWindowMs()).isEqualTo(300L);
        assertThat(config.swimFanout()).isEqualTo(4);
        assertThat(config.probeEnabled()).isTrue();
        assertThat(config.probeIntervalMs()).isEqualTo(2_000L);
        assertThat(config.probeJitterPercent()).isEqualTo(0);
        // 未在文件覆盖的字段保持默认值。
        assertThat(config.sessionTtlMs()).isEqualTo(RegistryConfig.DEFAULT_SESSION_TTL_MS);

        ServerOptions options = ServerArgs.parse(new String[]{"--config", file.toString()},
                RegistryConfig.defaults(), 999L);
        assertThat(options.nodeId()).isEqualTo("node-file");
        assertThat(options.host()).isEqualTo("10.0.0.1");
        assertThat(options.port()).isEqualTo(19090);
        assertThat(options.epoch()).isEqualTo(1234L);
        assertThat(options.epochExplicit()).isTrue();
        assertThat(options.upEpoch()).isEqualTo(2345L);
        assertThat(options.upEpochExplicit()).isTrue();
        assertThat(options.dataDir()).isEqualTo("/var/lib/weaver/node-file");
        assertThat(options.advertiseHost()).isEqualTo("10.0.0.1");
        assertThat(options.seeds()).containsExactly(
                new SeedNode("node-b", "10.0.0.2", 9090), new SeedNode("node-c", "10.0.0.3", 9090));
        assertThat(options.cpEnabled()).isTrue();
        assertThat(options.cpDataDir()).isEqualTo("/var/lib/weaver/cp");
        assertThat(options.cpGroupId()).isEqualTo("weaver-cp-file");
        assertThat(options.cpPeerId()).isEqualTo("10.0.0.1:9100");
        assertThat(options.cpPeers()).containsExactly("10.0.0.1:9100", "10.0.0.2:9100");
        assertThat(options.adminEnabled()).isTrue();
        assertThat(options.adminHost()).isEqualTo("127.0.0.1");
        assertThat(options.adminPort()).isEqualTo(19091);
        assertThat(options.adminTokens()).containsExactly("viewer:VIEWER:vtoken", "ops:OPERATOR:otoken");
        assertThat(options.adminAuditLogFile()).isEqualTo("/var/log/weaver/admin-audit.jsonl");
        assertThat(options.config().heartbeatIntervalMs()).isEqualTo(6_000L);
        assertThat(options.config().probeEnabled()).isTrue();
    }

    /** 命令行显式参数优先于配置文件；可重复列表参数由命令行整体覆盖。 */
    @Test
    void cliOverridesConfigFileScalarsAndLists() throws IOException {
        Path file = writeConfig("override.properties", ""
                + "weaver.nodeId=node-file\n"
                + "weaver.host=10.0.0.1\n"
                + "weaver.port=19090\n"
                + "weaver.epoch=100\n"
                + "weaver.seed=node-b=10.0.0.2:9090\n"
                + "weaver.cp.peers=10.0.0.1:9100,10.0.0.2:9100\n"
                + "weaver.admin.tokens=viewer:VIEWER:file-token\n"
                + "weaver.admin.auditFile=/var/log/weaver/file-audit.jsonl\n"
                + "weaver.registry.heartbeatIntervalMs=7000\n");

        ServerOptions options = ServerArgs.parse(new String[]{
                "--config", file.toString(),
                "--node-id", "node-cli",
                "--host", "127.0.0.1",
                "--port", "29090",
                "--epoch", "200",
                "--seed", "node-c=10.0.0.3:9090",
                "--admin-token", "ops:OPERATOR:cli-token",
                "--admin-audit-file", "/var/log/weaver/cli-audit.jsonl"
        }, RegistryConfig.defaults(), 1L);

        assertThat(options.nodeId()).isEqualTo("node-cli");
        assertThat(options.host()).isEqualTo("127.0.0.1");
        assertThat(options.port()).isEqualTo(29090);
        assertThat(options.epoch()).isEqualTo(200L);
        assertThat(options.epochExplicit()).isTrue();
        // CLI 未传 upEpoch：文件未设置，回退到 epoch 默认且标记非显式。
        assertThat(options.upEpoch()).isEqualTo(200L);
        assertThat(options.upEpochExplicit()).isFalse();
        // 命令行提供 seed/admin-token → 整体覆盖文件列表。
        assertThat(options.seeds()).containsExactly(new SeedNode("node-c", "10.0.0.3", 9090));
        assertThat(options.adminTokens()).containsExactly("ops:OPERATOR:cli-token");
        assertThat(options.adminAuditLogFile()).isEqualTo("/var/log/weaver/cli-audit.jsonl");
        // 命令行未提供 cp-peer → 保留文件列表。
        assertThat(options.cpPeers()).containsExactly("10.0.0.1:9100", "10.0.0.2:9100");
        // 配置文件中的 registry 覆盖仍然生效。
        assertThat(options.config().heartbeatIntervalMs()).isEqualTo(7_000L);
    }

    /** 文件未提供 nodeId 且命令行也未提供：仍然报必填缺失。 */
    @Test
    void stillRequiresNodeIdWhenConfigFileOmitsIt() throws IOException {
        Path file = writeConfig("no-node.properties", "weaver.port=9099\n");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--config", file.toString()},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--node-id");
    }

    /** 未知键、未知 registry 字段、非法数值/布尔与缺失文件均 fail-fast 并带清晰上下文。 */
    @Test
    void rejectsUnknownKeysAndInvalidValues() throws IOException {
        Path unknown = writeConfig("unknown.properties", "weaver.nodeId=n\nweaver.unknownKey=1\n");
        assertThatThrownBy(() -> ServerConfigFile.load(unknown))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown config key")
                .hasMessageContaining("weaver.unknownKey");

        Path unknownRegistry = writeConfig("unknown-registry.properties",
                "weaver.nodeId=n\nweaver.registry.notAConfigField=1\n");
        assertThatThrownBy(() -> ServerConfigFile.load(unknownRegistry))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown registry config key")
                .hasMessageContaining("notAConfigField");

        Path badPort = writeConfig("bad-port.properties", "weaver.nodeId=n\nweaver.port=abc\n");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--config", badPort.toString()},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("weaver.port");

        Path badBoolean = writeConfig("bad-bool.properties",
                "weaver.nodeId=n\nweaver.admin.enabled=maybe\n");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--config", badBoolean.toString()},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("weaver.admin.enabled");

        Path badRegistry = writeConfig("bad-registry.properties",
                "weaver.nodeId=n\nweaver.registry.heartbeatIntervalMs=-1\n");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--config", badRegistry.toString()},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("weaver.registry.heartbeatIntervalMs")
                .hasMessageContaining("heartbeatIntervalMs must be positive");

        Path missing = tempDir.resolve("missing.properties");
        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--config", missing.toString()},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("failed to load config file");

        assertThatThrownBy(() -> ServerArgs.parse(new String[]{"--config", "   "},
                RegistryConfig.defaults(), 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("config path must not be empty");
    }

    /** 列表解析裁剪空白、过滤空项；缺失返回空列表。 */
    @Test
    void listParsingTrimsAndFiltersEmptyValues() throws IOException {
        Path file = writeConfig("list.properties", "weaver.nodeId=n\nweaver.seed= a , ,b \n");
        ServerConfigFile parsed = ServerConfigFile.load(file);
        List<String> values = parsed.getList(ServerConfigFile.KEY_SEEDS);
        assertThat(values).containsExactly("a", "b");
        assertThat(parsed.getList(ServerConfigFile.KEY_ADMIN_TOKENS)).isEmpty();
    }
}
