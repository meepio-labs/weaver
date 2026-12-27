package com.meepio.middleware.weaver.server.cluster;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * 集群种子节点描述：{@code nodeId + host + port}。
 * <p>
 * 作用与生命周期：
 * <ul>
 *   <li>启动时由命令行 {@code --seed nodeId=host:port}（可重复）解析得到；</li>
 *   <li>作为 SWIM 成员引导与集群同步的初始对等节点集合，解决"第一个节点如何发现其他节点"的问题；</li>
 *   <li>启动后通过 Gossip 学习到的成员会补充进端点表，种子仅用于冷启动引导，不要求全量配置；</li>
 *   <li>种子描述本身不包含代次信息，SWIM 成员状态由 {@code SwimRuntime.addSeed} 以初始 ALIVE、
 *       {@code upEpoch=0}、{@code incarnation=0} 加入，随后被真实 Gossip 证据覆盖。</li>
 * </ul>
 * <p>
 * 不可变值对象，可安全跨线程共享。
 */
public final class SeedNode {
    /** 对端节点 ID，非空。 */
    private final String nodeId;
    /** 对端 gRPC 监听地址，非空。 */
    private final String host;
    /** 对端 gRPC 监听端口，1~65535。 */
    private final int port;

    /**
     * 构造种子节点描述。
     *
     * @param nodeId 节点 ID，不能为空
     * @param host   主机名或 IP，不能为空
     * @param port   端口，合法范围 1~65535
     */
    public SeedNode(String nodeId, String host, int port) {
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("seed nodeId must not be empty");
        }
        if (host == null || host.trim().isEmpty()) {
            throw new IllegalArgumentException("seed host must not be empty");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("seed port must be between 1 and 65535: " + port);
        }
        this.nodeId = nodeId.trim();
        this.host = host.trim();
        this.port = port;
    }

    /**
     * 解析命令行种子参数值，格式固定为 {@code nodeId=host:port}。
     * <p>
     * 解析规则：第一个 {@code '='} 切分 nodeId 与地址；地址按最后一个 {@code ':'} 切分 host 与端口，
     * 兼容 IPv6 字面量（如 {@code node-a=[::1]:9090}，host 保留方括号）。任何格式错误都抛出
     * {@link IllegalArgumentException}，避免错误的种子配置被静默忽略。
     *
     * @param raw 原始参数值
     * @return 解析后的种子节点
     */
    public static SeedNode parse(String raw) {
        if (raw == null) {
            throw new IllegalArgumentException("seed must not be null");
        }
        int eq = raw.indexOf('=');
        if (eq <= 0 || eq == raw.length() - 1) {
            throw new IllegalArgumentException("invalid seed, expected nodeId=host:port: " + raw);
        }
        String nodeId = raw.substring(0, eq).trim();
        String address = raw.substring(eq + 1).trim();
        int colon = address.lastIndexOf(':');
        if (colon <= 0 || colon == address.length() - 1) {
            throw new IllegalArgumentException("invalid seed address, expected host:port: " + raw);
        }
        String host = address.substring(0, colon).trim();
        String portText = address.substring(colon + 1).trim();
        // host 若为 IPv6 字面量会带方括号，去掉后便于 gRPC 目标串统一处理。
        if (host.startsWith("[") && host.endsWith("]") && host.length() > 2) {
            host = host.substring(1, host.length() - 1);
        }
        int port;
        try {
            port = Integer.parseInt(portText);
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("invalid seed port: " + raw, invalid);
        }
        return new SeedNode(nodeId, host, port);
    }

    /**
     * 解析命令行中全部种子参数值（允许 null/空列表）。
     *
     * @param rawSeeds 原始种子参数值列表
     * @return 不可变种子列表
     */
    public static List<SeedNode> parseAll(List<String> rawSeeds) {
        if (rawSeeds == null || rawSeeds.isEmpty()) {
            return Collections.emptyList();
        }
        List<SeedNode> seeds = new ArrayList<SeedNode>(rawSeeds.size());
        for (String raw : rawSeeds) {
            seeds.add(parse(raw));
        }
        return Collections.unmodifiableList(seeds);
    }

    /** @return 节点 ID */
    public String nodeId() {
        return nodeId;
    }

    /** @return 主机地址 */
    public String host() {
        return host;
    }

    /** @return 端口 */
    public int port() {
        return port;
    }

    /**
     * @return gRPC 目标串：普通主机为 {@code host:port}，IPv6 字面量自动补方括号为
     *         {@code [host]:port}，避免目标串歧义
     */
    public String target() {
        if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
            return "[" + host + "]:" + port;
        }
        return host + ":" + port;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SeedNode)) {
            return false;
        }
        SeedNode that = (SeedNode) o;
        return port == that.port && nodeId.equals(that.nodeId) && host.equals(that.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(nodeId, host, port);
    }

    @Override
    public String toString() {
        return nodeId + "=" + target();
    }
}
