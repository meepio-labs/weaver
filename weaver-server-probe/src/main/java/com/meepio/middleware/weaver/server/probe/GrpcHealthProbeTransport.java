package com.meepio.middleware.weaver.server.probe;

import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * gRPC 健康检查协议探测实现：调用标准 {@code grpc.health.v1.Health/Check} 一元方法，
 * 响应状态为 {@code SERVING} 时视为健康，其余状态或调用异常均视为失败。
 *
 * <p>为什么不依赖 {@code io.grpc:grpc-services}：本工程使用离线依赖仓库，引入额外 grpc-services
 * 会带来 grpc 版本对齐风险；而标准健康检查协议请求/响应都是极简 protobuf 消息：</p>
 * <pre>
 * message HealthCheckRequest  { string service = 1; }
 * message HealthCheckResponse { ServingStatus status = 1; } // 0 UNKNOWN, 1 SERVING, 2 NOT_SERVING, 3 SERVICE_UNKNOWN
 * </pre>
 * <p>因此这里用原生 {@link MethodDescriptor} + 手工 protobuf 编解码实现，不修改 proto 契约、
 * 不增加运行时依赖。</p>
 *
 * <p>探测目标解析约定：</p>
 * <ul>
 *   <li>主机取 {@link ProbeTarget#host()}，端口取 {@link ProbeTarget#probePort()}（支持策略覆盖端口）；</li>
 *   <li>健康检查服务名取 {@link ProbeTarget#grpcService()}（空串表示检查服务端整体健康）；</li>
 *   <li>使用明文 HTTP/2（{@code usePlaintext()}）；如需 TLS 终止代理，应在后续版本通过显式配置扩展，
 *       本实现不根据实例元数据隐式启用 TLS，避免误判安全边界。</li>
 * </ul>
 *
 * <p>线程安全：无可变状态；每次探测独立创建并在结束时关闭 {@link ManagedChannel}，
 * 不共享长连接，避免目标下线后连接残留与状态串扰。</p>
 *
 * @since 0.1.0
 */
public final class GrpcHealthProbeTransport implements ProbeTransport {
    /** 标准 gRPC 健康检查方法全名。 */
    private static final String HEALTH_CHECK_METHOD_NAME = "grpc.health.v1.Health/Check";
    /** protobuf 字段 1、长度分隔（string）的 tag 字节。 */
    private static final int FIELD1_LENGTH_DELIMITED_TAG = 0x0A;
    /** HealthCheckResponse.status 枚举值：SERVING。 */
    private static final int STATUS_SERVING = 1;
    /** HealthCheckResponse.status 枚举值：NOT_SERVING。 */
    private static final int STATUS_NOT_SERVING = 2;
    /** HealthCheckResponse.status 枚举值：SERVICE_UNKNOWN。 */
    private static final int STATUS_SERVICE_UNKNOWN = 3;

    /** 原始字节编解码器：请求/响应字节不经额外包装，直接交给 MethodDescriptor。 */
    private static final MethodDescriptor.Marshaller<byte[]> BYTE_ARRAY_MARSHALLER =
            new MethodDescriptor.Marshaller<byte[]>() {
                @Override
                public InputStream stream(byte[] value) {
                    return new ByteArrayInputStream(value == null ? new byte[0] : value);
                }

                @Override
                public byte[] parse(InputStream stream) {
                    try {
                        ByteArrayOutputStream out = new ByteArrayOutputStream();
                        byte[] buffer = new byte[256];
                        int read;
                        while ((read = stream.read(buffer)) != -1) {
                            out.write(buffer, 0, read);
                        }
                        return out.toByteArray();
                    } catch (IOException e) {
                        throw new IllegalStateException("failed to read gRPC health response bytes", e);
                    }
                }
            };

    /** 健康检查一元方法描述符（原始字节请求/响应）。 */
    private static final MethodDescriptor<byte[], byte[]> HEALTH_CHECK_METHOD =
            MethodDescriptor.<byte[], byte[]>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName(HEALTH_CHECK_METHOD_NAME)
                    .setRequestMarshaller(BYTE_ARRAY_MARSHALLER)
                    .setResponseMarshaller(BYTE_ARRAY_MARSHALLER)
                    .build();

    /** 通道工厂；生产使用真实网络通道，单测注入 in-process 通道。 */
    private final ChannelFactory channelFactory;

    /**
     * 生产构造：使用默认的明文 Netty 通道工厂。
     */
    public GrpcHealthProbeTransport() {
        this(new ChannelFactory() {
            @Override
            public ManagedChannel create(String host, int port) {
                return ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
            }
        });
    }

    /**
     * 包内测试构造：允许注入自定义通道工厂（例如 gRPC in-process 通道）。
     *
     * @param channelFactory 通道工厂，不能为空
     */
    GrpcHealthProbeTransport(ChannelFactory channelFactory) {
        this.channelFactory = Objects.requireNonNull(channelFactory, "channelFactory");
    }

    /**
     * 执行一次 gRPC 健康检查探测。
     *
     * <p>流程：按目标创建通道 → 编码 HealthCheckRequest → 带 deadline 调用 Check →
     * 解码 status → 关闭通道。任何异常都转换为失败结果并记录异常摘要，不向外抛出。</p>
     *
     * @param target    探测目标，不能为空
     * @param timeoutMs 超时（毫秒）；小于等于 0 时按 1ms 处理
     * @return 成功（SERVING）或失败结果
     */
    @Override
    public ProbeResult probe(ProbeTarget target, long timeoutMs) {
        long startNanos = System.nanoTime();
        ManagedChannel channel = null;
        try {
            channel = channelFactory.create(target.host(), target.probePort());
            byte[] request = encodeHealthCheckRequest(target.grpcService());
            long effectiveTimeoutMs = Math.max(1L, timeoutMs);
            byte[] response = ClientCalls.blockingUnaryCall(channel, HEALTH_CHECK_METHOD,
                    CallOptions.DEFAULT.withDeadlineAfter(effectiveTimeoutMs, TimeUnit.MILLISECONDS), request);
            int status = decodeHealthCheckStatus(response == null ? new byte[0] : response);
            long latencyMs = elapsedMs(startNanos);
            if (status == STATUS_SERVING) {
                return ProbeResult.success(latencyMs);
            }
            return ProbeResult.failure(latencyMs, "grpc health status " + servingStatusName(status)
                    + " (" + status + ")");
        } catch (RuntimeException e) {
            return ProbeResult.failure(elapsedMs(startNanos),
                    e.getClass().getSimpleName() + ": " + e.getMessage());
        } finally {
            if (channel != null) {
                // 探测结束立即关闭通道，释放连接与线程资源，不把失败目标的长连接拖到下一轮。
                channel.shutdownNow();
            }
        }
    }

    /**
     * 包内可见的标准健康检查方法描述符，供热更新测试注册同协议服务端使用。
     *
     * @return 原始字节请求/响应的一元方法描述符
     */
    static MethodDescriptor<byte[], byte[]> healthCheckMethod() {
        return HEALTH_CHECK_METHOD;
    }

    /**
     * 编码 {@code HealthCheckRequest}：仅包含可选 field 1（string service）。
     *
     * @param service 健康检查服务名，null/空串编码为空消息（protobuf 默认值省略）
     * @return protobuf 编码字节
     */
    static byte[] encodeHealthCheckRequest(String service) {
        if (service == null || service.isEmpty()) {
            return new byte[0];
        }
        byte[] raw = service.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream(1 + 5 + raw.length);
        out.write(FIELD1_LENGTH_DELIMITED_TAG);
        writeVarint(out, raw.length);
        out.write(raw, 0, raw.length);
        return out.toByteArray();
    }

    /**
     * 解码 {@code HealthCheckResponse} 并读取 field 1 的 {@code ServingStatus} 枚举值。
     *
     * <p>按 protobuf wire format 逐字段解析：field 1 varint 作为 status，未知字段按 wire type
     * 跳过；截断或非法 wire type 抛 {@link IllegalArgumentException}，由探测入口转换为失败结果。</p>
     *
     * @param response 响应字节，不能为空（空数组表示未知状态 0）
     * @return 状态枚举数值（0..3，未知数值原样返回）
     */
    static int decodeHealthCheckStatus(byte[] response) {
        Objects.requireNonNull(response, "response");
        int status = 0;
        int pos = 0;
        while (pos < response.length) {
            Varint tag = readVarint(response, pos);
            pos = tag.nextPos;
            int fieldNumber = (int) (tag.value >>> 3);
            int wireType = (int) (tag.value & 0x07);
            if (fieldNumber == 1 && wireType == 0) {
                Varint statusValue = readVarint(response, pos);
                status = (int) statusValue.value;
                pos = statusValue.nextPos;
            } else {
                pos = skipField(response, pos, wireType);
            }
        }
        return status;
    }

    /**
     * 可读的 gRPC 标准健康状态名称，用于失败详情展示。
     *
     * @param status 状态枚举数值
     * @return 状态名称；未知数值返回 {@code UNKNOWN_VALUE} 加数值
     */
    static String servingStatusName(int status) {
        switch (status) {
            case 0:
                return "UNKNOWN";
            case STATUS_SERVING:
                return "SERVING";
            case STATUS_NOT_SERVING:
                return "NOT_SERVING";
            case STATUS_SERVICE_UNKNOWN:
                return "SERVICE_UNKNOWN";
            default:
                return "UNKNOWN_VALUE";
        }
    }

    /**
     * 读取 protobuf varint，返回解析值与下一读取位置（不可变结果避免共享可变状态，保证并发安全）。
     *
     * @param data 数据
     * @param pos  起始位置
     * @return 解析结果（value + nextPos）
     */
    private static Varint readVarint(byte[] data, int pos) {
        long result = 0L;
        int shift = 0;
        int cursor = pos;
        while (true) {
            if (cursor >= data.length) {
                throw new IllegalArgumentException("truncated protobuf varint");
            }
            int b = data[cursor++] & 0xFF;
            result |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return new Varint(result, cursor);
            }
            shift += 7;
            if (shift >= 64) {
                throw new IllegalArgumentException("malformed protobuf varint");
            }
        }
    }

    /** 向输出流写入 protobuf varint（用于请求编码长度前缀）。 */
    private static void writeVarint(ByteArrayOutputStream out, int value) {
        int remaining = value;
        while ((remaining & ~0x7F) != 0) {
            out.write((remaining & 0x7F) | 0x80);
            remaining >>>= 7;
        }
        out.write(remaining);
    }

    /**
     * 跳过未知 protobuf 字段值（支持 varint/fixed64/length-delimited/fixed32）。
     *
     * @param data     数据
     * @param pos      值起始位置
     * @param wireType wire type
     * @return 跳过后的新位置
     */
    private static int skipField(byte[] data, int pos, int wireType) {
        switch (wireType) {
            case 0:
                return readVarint(data, pos).nextPos;
            case 1:
                return requireBytes(data, pos, 8);
            case 2: {
                Varint lengthField = readVarint(data, pos);
                long length = lengthField.value;
                if (length < 0 || length > data.length) {
                    throw new IllegalArgumentException("invalid protobuf length: " + length);
                }
                return requireBytes(data, lengthField.nextPos, (int) length);
            }
            case 5:
                return requireBytes(data, pos, 4);
            default:
                throw new IllegalArgumentException("unsupported protobuf wire type: " + wireType);
        }
    }

    /** 校验剩余字节足够并返回跳过后的位置。 */
    private static int requireBytes(byte[] data, int pos, int length) {
        if (pos + length > data.length) {
            throw new IllegalArgumentException("truncated protobuf field");
        }
        return pos + length;
    }

    /** 计算纳秒起点到当前的毫秒耗时（单调时钟）。 */
    private static long elapsedMs(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }

    /** varint 解析结果（不可变，避免静态/共享可变字段造成并发探测竞态）。 */
    private static final class Varint {
        /** 解析出的无符号数值（long 位模式）。 */
        private final long value;
        /** 解析完成后的下一读取位置。 */
        private final int nextPos;

        private Varint(long value, int nextPos) {
            this.value = value;
            this.nextPos = nextPos;
        }
    }

    /** 通道工厂：把目标 host/port 转为 gRPC 通道，便于测试替换 in-process 通道。 */
    interface ChannelFactory {
        /**
         * 创建连接到目标的通道。
         *
         * @param host 目标主机
         * @param port 目标端口
         * @return gRPC 通道，不能为空
         */
        ManagedChannel create(String host, int port);
    }
}
