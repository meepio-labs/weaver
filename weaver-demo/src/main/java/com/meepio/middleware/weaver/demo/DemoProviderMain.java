package com.meepio.middleware.weaver.demo;

import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 服务提供方 Demo：连接注册中心、批量注册临时实例、依赖 SDK 心跳续租，退出时注销并关闭。
 *
 * <p>演示流程：</p>
 * <ol>
 *   <li>解析命令行参数（endpoint / namespace / group / service / cluster / host / port / instances / duration）；</li>
 *   <li>用公开 SDK 启动会话（OpenSession + Hello）；</li>
 *   <li>批量注册 N 个临时实例并打印逐条回执（accepted/code/message）；</li>
 *   <li>运行期间 SDK 后台按服务端下发的心跳间隔自动续租；</li>
 *   <li>Ctrl+C 或达到运行时长后注销实例并关闭客户端（即使注销失败，Close 帧也会触发实例清理）。</li>
 * </ol>
 *
 * <p>用法：{@code java ... DemoProviderMain --endpoint 127.0.0.1:9090 --instances 2}。</p>
 *
 * @since 0.1.0
 */
public final class DemoProviderMain {
    /** 工具类形式入口禁止实例化。 */
    private DemoProviderMain() {
    }

    /**
     * 演示入口。
     *
     * @param args 命令行参数；支持 {@code --help} 查看用法
     */
    public static void main(String[] args) {
        if (DemoSupport.wantsHelp(args)) {
            printUsage();
            return;
        }
        try {
            run(args);
        } catch (IllegalArgumentException e) {
            System.err.println("[DemoProvider] 参数错误: " + e.getMessage());
            printUsage();
            System.exit(2);
        } catch (Exception e) {
            System.err.println("[DemoProvider] 运行失败: " + e.getClass().getSimpleName() + ": " + e.getMessage());
            System.exit(1);
        }
    }

    /** 执行提供方演示主流程。 */
    private static void run(String[] args) throws Exception {
        String endpoint = DemoSupport.arg(args, "--endpoint", System.getenv().getOrDefault(
                "WEAVER_ENDPOINT", DemoSupport.DEFAULT_ENDPOINT));
        String namespace = DemoSupport.arg(args, "--namespace", DemoSupport.DEFAULT_NAMESPACE);
        String serviceName = DemoSupport.arg(args, "--service", DemoSupport.DEFAULT_SERVICE);
        String group = DemoSupport.arg(args, "--group", DemoSupport.DEFAULT_GROUP);
        String cluster = DemoSupport.arg(args, "--cluster", DemoSupport.DEFAULT_CLUSTER);
        String host = DemoSupport.arg(args, "--host", DemoSupport.DEFAULT_HOST);
        int basePort = DemoSupport.intArg(args, "--port", DemoSupport.DEFAULT_PORT, 1, 65535);
        int instanceCount = DemoSupport.intArg(args, "--instances", 1, 1, 100);
        long durationSeconds = DemoSupport.nonNegativeLongArg(args, "--duration-seconds", 0L);
        String clientId = DemoSupport.arg(args, "--client-id", "weaver-demo-provider");

        final ServiceKey serviceKey = DemoSupport.serviceKey(namespace, serviceName, group);
        final List<InstanceKey> registeredKeys = new ArrayList<InstanceKey>();
        final List<InstanceRegistration> registrations = new ArrayList<InstanceRegistration>();
        for (int i = 0; i < instanceCount; i++) {
            int port = basePort + i;
            if (port > 65535) {
                throw new IllegalArgumentException("instance port out of range: " + port);
            }
            InstanceRegistration registration = InstanceRegistration.newBuilder()
                    .setServiceKey(serviceKey)
                    .setHost(host)
                    .setPort(port)
                    .setCluster(cluster)
                    .setProtocol("http")
                    .setZone("demo-az")
                    .setRegion("demo-region")
                    .setVersion("1.0.0")
                    .putMetadata("env", "demo")
                    .putMetadata("service", serviceName)
                    .build();
            registrations.add(registration);
            registeredKeys.add(DemoSupport.instanceKey(serviceKey, host, port));
        }

        SdkOptions options = DemoSupport.clientOptions(endpoint, clientId, null);
        final WeaverClient client = new WeaverClient(options);
        final AtomicBoolean cleaned = new AtomicBoolean(false);
        final CountDownLatch stopped = new CountDownLatch(1);
        final Runnable cleanup = new Runnable() {
            @Override
            public void run() {
                if (!cleaned.compareAndSet(false, true)) {
                    return;
                }
                try {
                    if (!client.isClosed()) {
                        List<InstanceAck> acks = client.deregister(registeredKeys);
                        DemoSupport.printAcks("[DemoProvider] 注销回执", acks);
                    }
                } catch (RuntimeException e) {
                    System.err.println("[DemoProvider] 注销失败（Close 帧仍会清理临时实例）: " + e.getMessage());
                } finally {
                    client.close();
                    stopped.countDown();
                }
            }
        };
        Runtime.getRuntime().addShutdownHook(new Thread(cleanup, "weaver-demo-provider-shutdown"));

        System.out.println("[DemoProvider] 连接注册中心 " + endpoint + "，clientId=" + clientId);
        client.start();
        try {
            System.out.println("[DemoProvider] 会话已建立，sessionId=" + client.sessionId());
            List<InstanceAck> acks = client.register(registrations);
            DemoSupport.printAcks("[DemoProvider] 注册回执", acks);
        } catch (RuntimeException e) {
            cleanup.run();
            throw e;
        }

        System.out.println("[DemoProvider] 已注册 " + instanceCount + " 个实例，服务="
                + namespace + "/" + group + "/" + serviceName + "，cluster=" + cluster + "，SDK 心跳自动续租；"
                + (durationSeconds > 0L ? "运行 " + durationSeconds + " 秒后自动退出" : "按 Ctrl+C 停止"));
        if (durationSeconds > 0L) {
            Thread.sleep(durationSeconds * 1000L);
            cleanup.run();
        } else {
            stopped.await();
        }
    }

    /** 打印 DemoProvider 用法说明。 */
    private static void printUsage() {
        System.out.println("用法: DemoProviderMain [选项]");
        System.out.println("  --endpoint <host:port>      注册中心 gRPC 地址（默认 127.0.0.1:9090 或环境变量 WEAVER_ENDPOINT）");
        System.out.println("  --namespace <ns>            命名空间（默认 default）");
        System.out.println("  --group <group>             逻辑分组/别名（默认 default）");
        System.out.println("  --service <name>            服务名（默认 demo-orders）");
        System.out.println("  --cluster <cluster>         集群（默认 default）");
        System.out.println("  --host <host>               注册实例主机（默认 127.0.0.1）");
        System.out.println("  --port <port>               起始端口（默认 8080，多实例递增）");
        System.out.println("  --instances <n>             批量注册实例数（默认 1，范围 1..100）");
        System.out.println("  --duration-seconds <sec>    运行秒数（默认 0 表示持续运行直到 Ctrl+C）");
        System.out.println("  --client-id <id>            客户端标识（默认 weaver-demo-provider）");
        System.out.println("  --help, -h                  打印本帮助");
    }
}
