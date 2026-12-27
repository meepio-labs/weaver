package com.meepio.middleware.weaver.server.probe;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * gRPC 健康协议探测单测：覆盖标准 protobuf 请求/响应编解码、in-process 服务端 SERVING / NOT_SERVING
 * 响应判定、目标元数据（覆盖端口与健康检查服务名）传递以及通道异常转为失败结果。
 */
class GrpcHealthProbeTransportTest {
    /** 测试服务键。 */
    private static final ServiceKey ORDERS = ServiceKey.of("ns", "orders", "default");

    /** 协议消息编解码：空/非空 service 请求编码、SERVING/NOT_SERVING/未知字段响应解码与截断拒绝。 */
    @Test
    void encodesRequestAndDecodesResponseStatus() {
        assertThat(GrpcHealthProbeTransport.encodeHealthCheckRequest(""))
                .isEmpty();
        assertThat(GrpcHealthProbeTransport.encodeHealthCheckRequest(null))
                .isEmpty();

        byte[] request = GrpcHealthProbeTransport.encodeHealthCheckRequest("orders");
        // field 1 (string): tag 0x0A + length 6 + UTF-8 "orders"。
        assertThat(request).hasSize(1 + 1 + 6);
        assertThat(request[0]).isEqualTo((byte) 0x0A);
        assertThat(request[1]).isEqualTo((byte) 6);
        assertThat(new String(request, 2, 6, StandardCharsets.UTF_8)).isEqualTo("orders");

        // field 1 (varint): tag 0x08 + value 1/2/3。
        assertThat(GrpcHealthProbeTransport.decodeHealthCheckStatus(new byte[] {0x08, 0x01})).isEqualTo(1);
        assertThat(GrpcHealthProbeTransport.decodeHealthCheckStatus(new byte[] {0x08, 0x02})).isEqualTo(2);
        assertThat(GrpcHealthProbeTransport.decodeHealthCheckStatus(new byte[] {0x08, 0x03})).isEqualTo(3);
        // 未知字段（field 2 varint=99）应被跳过，后续 field 1 正常解析。
        assertThat(GrpcHealthProbeTransport.decodeHealthCheckStatus(
                new byte[] {0x10, 0x63, 0x08, 0x01})).isEqualTo(1);
        assertThat(GrpcHealthProbeTransport.decodeHealthCheckStatus(new byte[0])).isZero();
        assertThat(GrpcHealthProbeTransport.servingStatusName(1)).isEqualTo("SERVING");
        assertThat(GrpcHealthProbeTransport.servingStatusName(2)).isEqualTo("NOT_SERVING");

        assertThatThrownBy(() -> GrpcHealthProbeTransport.decodeHealthCheckStatus(new byte[] {0x08}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GrpcHealthProbeTransport.decodeHealthCheckStatus(new byte[] {0x16}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** in-process gRPC 服务端返回 SERVING：探测成功，请求携带目标 gRPC 服务名并拨号到覆盖端口。 */
    @Test
    void servingResponseSucceedsWithGrpcServiceAndOverriddenPort() throws Exception {
        String serverName = InProcessServerBuilder.generateName();
        SeenProbe seen = new SeenProbe();
        Server server = startServer(serverName, new byte[] {0x08, 0x01}, seen);
        try {
            final String targetServerName = serverName;
            GrpcHealthProbeTransport transport = new GrpcHealthProbeTransport(
                    new GrpcHealthProbeTransport.ChannelFactory() {
                        @Override
                        public ManagedChannel create(String host, int port) {
                            seen.host = host;
                            seen.port = port;
                            return InProcessChannelBuilder.forName(targetServerName).directExecutor().build();
                        }
                    });
            ProbeTarget target = target("orders.Orders", 9090);

            ProbeResult result = transport.probe(target, 1_000L);

            assertThat(result.success()).isTrue();
            assertThat(seen.host).isEqualTo("127.0.0.1");
            // 覆盖端口来自 ProbeTarget.probePort()（probe.port 元数据），不影响实例键注册端口 8080。
            assertThat(seen.port).isEqualTo(9090);
            assertThat(seen.request.get())
                    .isEqualTo(GrpcHealthProbeTransport.encodeHealthCheckRequest("orders.Orders"));
        } finally {
            server.shutdownNow();
        }
    }

    /** 服务端返回 NOT_SERVING：探测失败并在详情中带状态名与数值，便于排障。 */
    @Test
    void notServingResponseFailsWithStatusDetail() throws Exception {
        String serverName = InProcessServerBuilder.generateName();
        SeenProbe seen = new SeenProbe();
        Server server = startServer(serverName, new byte[] {0x08, 0x02}, seen);
        try {
            GrpcHealthProbeTransport transport = inProcessTransport(serverName, seen);
            ProbeResult result = transport.probe(target("", 8080), 1_000L);

            assertThat(result.success()).isFalse();
            assertThat(result.detail()).contains("NOT_SERVING").contains("2");
        } finally {
            server.shutdownNow();
        }
    }

    /** 通道创建异常转为失败结果，不向探测调度器抛异常。 */
    @Test
    void channelFactoryFailureIsReturnedAsFailedResult() {
        GrpcHealthProbeTransport transport = new GrpcHealthProbeTransport(
                new GrpcHealthProbeTransport.ChannelFactory() {
                    @Override
                    public ManagedChannel create(String host, int port) {
                        throw new IllegalStateException("dial failed");
                    }
                });
        ProbeResult result = transport.probe(target("orders", 9090), 500L);
        assertThat(result.success()).isFalse();
        assertThat(result.detail()).contains("dial failed");
    }

    /** 构造探测目标：实例注册端口 8080，元数据中带 grpcService 与覆盖端口 9090。 */
    private static ProbeTarget target(String grpcService, int probePort) {
        InstanceKey key = InstanceKey.of(ORDERS, "127.0.0.1", 8080);
        TreeMap<String, String> metadata = new TreeMap<String, String>();
        metadata.put(ProbeTarget.METADATA_PROBE_TYPE, "grpc");
        if (grpcService != null && !grpcService.isEmpty()) {
            metadata.put(ProbeTarget.METADATA_PROBE_GRPC_SERVICE, grpcService);
        }
        if (probePort != 8080) {
            metadata.put(ProbeTarget.METADATA_PROBE_PORT, Integer.toString(probePort));
        }
        return new ProbeTarget(key, "grpc", metadata);
    }

    /** 构造使用 in-process 通道工厂的探测器，并记录实际拨号目标。 */
    private static GrpcHealthProbeTransport inProcessTransport(final String serverName, final SeenProbe seen) {
        return new GrpcHealthProbeTransport(new GrpcHealthProbeTransport.ChannelFactory() {
            @Override
            public ManagedChannel create(String host, int port) {
                seen.host = host;
                seen.port = port;
                return InProcessChannelBuilder.forName(serverName).directExecutor().build();
            }
        });
    }

    /** 启动一个同协议 in-process 健康服务端：收到请求后记录原始字节并返回预设响应。 */
    private static Server startServer(String serverName, final byte[] response, final SeenProbe seen)
            throws Exception {
        ServerServiceDefinition definition = ServerServiceDefinition.builder("grpc.health.v1.Health")
                .addMethod(GrpcHealthProbeTransport.healthCheckMethod(),
                        ServerCalls.asyncUnaryCall(new ServerCalls.UnaryMethod<byte[], byte[]>() {
                            @Override
                            public void invoke(byte[] request, StreamObserver<byte[]> responseObserver) {
                                seen.request.set(request);
                                responseObserver.onNext(response);
                                responseObserver.onCompleted();
                            }
                        }))
                .build();
        return InProcessServerBuilder.forName(serverName).directExecutor()
                .addService(definition).build().start();
    }

    /** 记录测试服务端/通道工厂观察到的调用信息。 */
    private static final class SeenProbe {
        /** 服务端收到的原始请求字节。 */
        private final AtomicReference<byte[]> request = new AtomicReference<byte[]>();
        /** 通道工厂收到的目标主机。 */
        private String host;
        /** 通道工厂收到的目标端口。 */
        private int port;
    }
}
