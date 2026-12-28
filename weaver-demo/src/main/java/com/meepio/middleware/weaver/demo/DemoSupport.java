package com.meepio.middleware.weaver.demo;

import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;

import java.util.List;

/**
 * Demo 公共工具：命令行参数解析、SDK 选项构造、proto 键构造与快照/回执打印。
 *
 * <p>保持零额外依赖与纯 Java 8 实现，Provider / Consumer 示例只依赖公开 SDK API，
 * 方便业务直接复制改造为真实接入代码。</p>
 *
 * <p>线程安全：无状态工具类。</p>
 *
 * @since 0.1.0
 */
final class DemoSupport {
    /** 默认服务端 gRPC 地址。 */
    static final String DEFAULT_ENDPOINT = "127.0.0.1:9090";
    /** 默认命名空间。 */
    static final String DEFAULT_NAMESPACE = "default";
    /** 默认逻辑分组/别名。 */
    static final String DEFAULT_GROUP = "default";
    /** 默认服务名。 */
    static final String DEFAULT_SERVICE = "demo-orders";
    /** 默认集群。 */
    static final String DEFAULT_CLUSTER = "default";
    /** 默认注册主机。 */
    static final String DEFAULT_HOST = "127.0.0.1";
    /** 默认注册起始端口。 */
    static final int DEFAULT_PORT = 8080;

    /** 工具类禁止实例化。 */
    private DemoSupport() {
    }

    /**
     * 是否请求帮助输出（支持 {@code --help} / {@code -h}）。
     *
     * @param args 命令行参数
     * @return true 表示仅打印用法后退出
     */
    static boolean wantsHelp(String[] args) {
        if (args == null) {
            return false;
        }
        for (String arg : args) {
            if ("--help".equals(arg) || "-h".equals(arg)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 读取 {@code --key value} 形式的字符串参数；未提供时返回默认值。
     *
     * <p>若参数出现但缺少值（末尾或后跟另一个 {@code --} 参数）立即抛出参数异常，
     * 避免静默吞掉错误用法。</p>
     *
     * @param args         命令行参数
     * @param name         参数名（含 {@code --} 前缀）
     * @param defaultValue 缺失时的默认值
     * @return 参数值
     */
    static String arg(String[] args, String name, String defaultValue) {
        String result = defaultValue;
        if (args == null) {
            return result;
        }
        for (int i = 0; i < args.length; i++) {
            if (!name.equals(args[i])) {
                continue;
            }
            if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                throw new IllegalArgumentException("missing value for argument " + name);
            }
            result = args[i + 1];
            i++;
        }
        return result;
    }

    /**
     * 读取整型参数并做范围校验。
     *
     * @param args         命令行参数
     * @param name         参数名
     * @param defaultValue 默认值
     * @param min          最小值（含）
     * @param max          最大值（含）
     * @return 校验通过的整数
     */
    static int intArg(String[] args, String name, int defaultValue, int min, int max) {
        String raw = arg(args, name, Integer.toString(defaultValue));
        int value;
        try {
            value = Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid integer for " + name + ": " + raw);
        }
        if (value < min || value > max) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max + ": " + value);
        }
        return value;
    }

    /**
     * 读取非负长整型参数（例如演示运行秒数，0 表示持续运行直到 Ctrl+C）。
     *
     * @param args         命令行参数
     * @param name         参数名
     * @param defaultValue 默认值
     * @return 非负长整数
     */
    static long nonNegativeLongArg(String[] args, String name, long defaultValue) {
        String raw = arg(args, name, Long.toString(defaultValue));
        long value;
        try {
            value = Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid long for " + name + ": " + raw);
        }
        if (value < 0L) {
            throw new IllegalArgumentException(name + " must be non-negative: " + value);
        }
        return value;
    }

    /**
     * 构造演示用 SDK 选项：单/多节点地址、客户端标识、合理超时与重连参数；
     * 可选开启本地磁盘缓存（仅当 dir 非空时）。
     *
     * @param endpoint 服务端地址（host:port）
     * @param clientId 客户端标识
     * @param cacheDir 本地磁盘缓存目录，可为空（不开启）
     * @return SDK 选项
     */
    static SdkOptions clientOptions(String endpoint, String clientId, String cacheDir) {
        SdkOptions.Builder builder = SdkOptions.builder()
                .addEndpoint(endpoint)
                .clientId(clientId)
                .protocolVersion(1)
                .rpcTimeoutMs(5_000L)
                .reconnectInitialDelayMs(500L)
                .reconnectMaxDelayMs(5_000L)
                .retryInitialDelayMs(200L)
                .retryMaxDelayMs(5_000L);
        if (cacheDir != null && !cacheDir.trim().isEmpty()) {
            // 显式开启磁盘缓存并允许冷启动 stale 视图；默认关闭，demo 仅在传入 --cache-dir 时启用。
            builder.localSnapshotDir(cacheDir.trim()).allowStaleOnStartup(true);
        }
        return builder.build();
    }

    /**
     * 构造 proto {@link ServiceKey}。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空
     * @param group       逻辑分组/别名，空值归一化为 default
     * @return 服务键
     */
    static ServiceKey serviceKey(String namespace, String serviceName, String group) {
        requireText(namespace, "namespace");
        requireText(serviceName, "serviceName");
        String normalizedGroup = group == null || group.trim().isEmpty() ? DEFAULT_GROUP : group.trim();
        return ServiceKey.newBuilder()
                .setNamespace(namespace)
                .setGroup(normalizedGroup)
                .setServiceName(serviceName)
                .build();
    }

    /**
     * 构造 proto {@link InstanceKey}。
     *
     * @param serviceKey 服务键
     * @param host       主机
     * @param port       端口
     * @return 实例键
     */
    static InstanceKey instanceKey(ServiceKey serviceKey, String host, int port) {
        return InstanceKey.newBuilder().setServiceKey(serviceKey).setHost(host).setPort(port).build();
    }

    /**
     * 打印注册/注销回执，便于观察逐条结果（批量注册允许部分成功）。
     *
     * @param label 标签
     * @param acks  回执列表
     */
    static void printAcks(String label, List<InstanceAck> acks) {
        System.out.println(label + " (共 " + acks.size() + " 条):");
        for (InstanceAck ack : acks) {
            InstanceKey key = ack.getKey();
            System.out.println("  - " + key.getServiceKey().getNamespace() + "/"
                    + key.getServiceKey().getGroup() + "/"
                    + key.getServiceKey().getServiceName()
                    + " @ " + key.getHost() + ":" + key.getPort()
                    + " accepted=" + ack.getAccepted()
                    + " code=" + ack.getCode()
                    + " message=" + ack.getMessage()
                    + " instanceId=" + ack.getInstanceId());
        }
    }

    /**
     * 打印服务视图快照摘要（版本、实例数、逐实例关键字段）。
     *
     * @param label    标签
     * @param snapshot 服务视图快照，可为 null
     */
    static void printSnapshot(String label, ServiceViewSnapshot snapshot) {
        if (snapshot == null) {
            System.out.println(label + ": <暂无视图，等待首帧快照或服务端存在实例>");
            return;
        }
        ServiceKey key = snapshot.serviceKey();
        System.out.println(label + ": service=" + key.getNamespace() + "/" + key.getGroup() + "/"
                + key.getServiceName()
                + " apRev=" + snapshot.apRev() + " cpRev=" + snapshot.cpRev()
                + " instances=" + snapshot.instances().size() + " stale=" + snapshot.isStale());
        for (InstanceView instance : snapshot.instances()) {
            InstanceKey instanceKey = instance.getKey();
            System.out.println("  - " + instanceKey.getHost() + ":" + instanceKey.getPort()
                    + " instanceId=" + instance.getInstanceId()
                    + " cluster=" + instance.getCluster()
                    + " health=" + instance.getHealth()
                    + " weight=" + instance.getWeight()
                    + " protocol=" + instance.getProtocol());
        }
    }

    /** 校验必填文本非空，统一参数错误消息。 */
    private static void requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
    }
}
