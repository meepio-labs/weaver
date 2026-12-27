package com.meepio.middleware.weaver.demo;

import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.subscription.ServiceViewListener;
import com.meepio.middleware.weaver.sdk.subscription.SubscriptionHandle;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 服务消费方 Demo：订阅服务视图、实时打印变更、主动拉取一次完整快照并展示本地缓存。
 *
 * <p>演示流程：</p>
 * <ol>
 *   <li>解析命令行参数（endpoint / namespace / service / cluster / duration / cache-dir）；</li>
 *   <li>在 {@code start()} 前注册 {@link ServiceViewListener}（建立订阅流后先收基线快照）；</li>
 *   <li>启动 SDK 后主动 {@code fetchServiceSnapshot} 拉取一次完整快照，并打印本地缓存视图；</li>
 *   <li>持续接收实时推送（完整快照，版本递增）；</li>
 *   <li>Ctrl+C 或达到运行时长后取消订阅并关闭客户端。</li>
 * </ol>
 *
 * <p>注意：监听器回调线程禁止阻塞（同步 RPC/IO/sleep），示例只做打印。</p>
 *
 * @since 0.1.0
 */
public final class DemoConsumerMain {
    /** 工具类形式入口禁止实例化。 */
    private DemoConsumerMain() {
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
            System.err.println("[DemoConsumer] 参数错误: " + e.getMessage());
            printUsage();
            System.exit(2);
        } catch (Exception e) {
            System.err.println("[DemoConsumer] 运行失败: " + e.getClass().getSimpleName() + ": " + e.getMessage());
            System.exit(1);
        }
    }

    /** 执行消费方演示主流程。 */
    private static void run(String[] args) throws Exception {
        String endpoint = DemoSupport.arg(args, "--endpoint", System.getenv().getOrDefault(
                "WEAVER_ENDPOINT", DemoSupport.DEFAULT_ENDPOINT));
        String namespace = DemoSupport.arg(args, "--namespace", DemoSupport.DEFAULT_NAMESPACE);
        String serviceName = DemoSupport.arg(args, "--service", DemoSupport.DEFAULT_SERVICE);
        String cluster = DemoSupport.arg(args, "--cluster", DemoSupport.DEFAULT_CLUSTER);
        long durationSeconds = DemoSupport.nonNegativeLongArg(args, "--duration-seconds", 0L);
        String clientId = DemoSupport.arg(args, "--client-id", "weaver-demo-consumer");
        String cacheDir = DemoSupport.arg(args, "--cache-dir", "");

        final ServiceKey serviceKey = DemoSupport.serviceKey(namespace, serviceName, cluster);
        SdkOptions options = DemoSupport.clientOptions(endpoint, clientId, cacheDir);
        final WeaverClient client = new WeaverClient(options);

        // 允许在 start() 之前订阅：会话建立并收到首帧基线后开始回调；同一服务多监听器共享一条订阅流。
        final SubscriptionHandle handle = client.subscribe(serviceKey, new ServiceViewListener() {
            @Override
            public void onServiceView(ServiceViewSnapshot snapshot) {
                // 回调在 SDK 内部单线程串行执行，示例仅打印；耗时处理应转交业务线程池。
                DemoSupport.printSnapshot("[DemoConsumer] 实时推送", snapshot);
            }
        });
        final AtomicBoolean cleaned = new AtomicBoolean(false);
        final CountDownLatch stopped = new CountDownLatch(1);
        final Runnable cleanup = new Runnable() {
            @Override
            public void run() {
                if (!cleaned.compareAndSet(false, true)) {
                    return;
                }
                try {
                    handle.unsubscribe();
                } catch (RuntimeException e) {
                    System.err.println("[DemoConsumer] 取消订阅失败: " + e.getMessage());
                } finally {
                    client.close();
                    stopped.countDown();
                }
            }
        };
        Runtime.getRuntime().addShutdownHook(new Thread(cleanup, "weaver-demo-consumer-shutdown"));

        System.out.println("[DemoConsumer] 连接注册中心 " + endpoint + "，订阅 "
                + namespace + "/" + serviceName + "/" + cluster + "，clientId=" + clientId);
        client.start();
        try {
            System.out.println("[DemoConsumer] 会话已建立，sessionId=" + client.sessionId());
            // 诊断/主动补齐：阻塞拉取完整快照；不能在监听器回调线程中调用。
            ServiceViewSnapshot fetched = client.fetchServiceSnapshot(serviceKey);
            DemoSupport.printSnapshot("[DemoConsumer] 主动拉取快照", fetched);
            DemoSupport.printSnapshot("[DemoConsumer] 本地缓存视图", client.getServiceView(serviceKey));
        } catch (RuntimeException e) {
            cleanup.run();
            throw e;
        }

        System.out.println("[DemoConsumer] 已订阅，等待变更推送；"
                + (durationSeconds > 0L ? "运行 " + durationSeconds + " 秒后自动退出" : "按 Ctrl+C 停止"));
        if (durationSeconds > 0L) {
            Thread.sleep(durationSeconds * 1000L);
            cleanup.run();
        } else {
            stopped.await();
        }
    }

    /** 打印 DemoConsumer 用法说明。 */
    private static void printUsage() {
        System.out.println("用法: DemoConsumerMain [选项]");
        System.out.println("  --endpoint <host:port>      注册中心 gRPC 地址（默认 127.0.0.1:9090 或环境变量 WEAVER_ENDPOINT）");
        System.out.println("  --namespace <ns>            命名空间（默认 default）");
        System.out.println("  --service <name>            服务名（默认 demo-orders）");
        System.out.println("  --cluster <cluster>         集群（默认 default）");
        System.out.println("  --duration-seconds <sec>    运行秒数（默认 0 表示持续运行直到 Ctrl+C）");
        System.out.println("  --client-id <id>            客户端标识（默认 weaver-demo-consumer）");
        System.out.println("  --cache-dir <dir>           可选：开启 SDK 本地磁盘缓存目录（默认关闭）");
        System.out.println("  --help, -h                  打印本帮助");
    }
}
