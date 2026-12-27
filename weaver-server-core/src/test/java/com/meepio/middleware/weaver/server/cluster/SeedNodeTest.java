package com.meepio.middleware.weaver.server.cluster;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link SeedNode} 单测：覆盖 {@code nodeId=host:port} 解析、IPv6 字面量目标串规范化、
 * 批量解析以及非法格式拒绝。
 */
class SeedNodeTest {
    /** 普通主机种子解析为 nodeId/host/port 三段并生成 host:port 目标串。 */
    @Test
    void parsesHostPortSeed() {
        SeedNode seed = SeedNode.parse("node-a=10.0.0.1:9090");

        assertThat(seed.nodeId()).isEqualTo("node-a");
        assertThat(seed.host()).isEqualTo("10.0.0.1");
        assertThat(seed.port()).isEqualTo(9090);
        assertThat(seed.target()).isEqualTo("10.0.0.1:9090");
        assertThat(seed.toString()).isEqualTo("node-a=10.0.0.1:9090");
    }

    /** IPv6 字面量去掉方括号存储，但 target() 必须自动补回方括号避免端口歧义。 */
    @Test
    void normalizesIpv6TargetWithBrackets() {
        SeedNode seed = SeedNode.parse("node-v6=[::1]:19090");

        assertThat(seed.host()).isEqualTo("::1");
        assertThat(seed.port()).isEqualTo(19090);
        assertThat(seed.target()).isEqualTo("[::1]:19090");
    }

    /** 批量解析保持输入顺序并返回不可修改列表。 */
    @Test
    void parsesAllInOrder() {
        List<SeedNode> seeds = SeedNode.parseAll(Arrays.asList(
                "node-a=10.0.0.1:9090", "node-b=10.0.0.2:9091"));

        assertThat(seeds).containsExactly(
                new SeedNode("node-a", "10.0.0.1", 9090),
                new SeedNode("node-b", "10.0.0.2", 9091));
        assertThatThrownBy(() -> seeds.add(new SeedNode("node-c", "10.0.0.3", 9092)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    /** 空集合/null 返回空列表。 */
    @Test
    void parseAllAllowsEmptyInput() {
        assertThat(SeedNode.parseAll(null)).isEmpty();
        assertThat(SeedNode.parseAll(Arrays.asList())).isEmpty();
    }

    /** 各类非法种子格式必须显式失败，不能静默忽略错误配置。 */
    @Test
    void rejectsMalformedSeeds() {
        assertThatThrownBy(() -> SeedNode.parse(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SeedNode.parse("node-a"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SeedNode.parse("=10.0.0.1:9090"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SeedNode.parse("node-a=10.0.0.1"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SeedNode.parse("node-a=10.0.0.1:not-a-port"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SeedNode("node-a", "10.0.0.1", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SeedNode("node-a", " ", 9090))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SeedNode(" ", "10.0.0.1", 9090))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
