package com.meepio.middleware.weaver.server.grpc.mapping;

import com.meepio.middleware.weaver.cp.service.api.CpReadInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesQuery;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceRef;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.proto.ConsistencyMode;
import com.meepio.middleware.weaver.proto.CpReadRequest;
import com.meepio.middleware.weaver.proto.CpWriteRequest;
import com.meepio.middleware.weaver.proto.ListServicesRequest;

/**
 * CP 控制面 proto 消息与 {@code weaver-cp-service} 领域入参之间的映射器。
 *
 * <p>本类只做协议字段到领域对象的“翻译”，不承担任何业务校验（如操作名合法性、查询语法、
 * 分页上限），这些规则统一由 {@code CpControlService} 实现层负责，保证 gRPC / HTTP 适配层
 * 共享同一套业务校验逻辑（对齐设计 §20.1.1 服务端分层约束）。</p>
 *
 * <p>枚举映射为双向显式列举：新增 proto 枚举值时必须同步补充 switch 分支，
 * 避免版本不一致时静默落入错误语义。</p>
 */
public final class CpProtoMapper {
    /** 工具类，禁止实例化。 */
    private CpProtoMapper() {
    }

    /**
     * 将 {@code CpWriteRequest} 映射为领域写入入参。
     *
     * <p>注意：{@code principal} 在当前协议版本中尚未随请求携带，接入层统一传空串，
     * 由 {@code CpWriteService} 归一化为匿名主体；后续 ACL 接入后由认证上下文注入真实主体。</p>
     *
     * @param request proto 写请求，不能为空
     * @return 领域写入入参
     */
    public static CpWriteInput toWriteInput(CpWriteRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("cp write request is required");
        }
        return CpWriteInput.of(request.getOperation(), request.getPayload().toByteArray(),
                request.getIdempotencyKey(), request.getRequestHash(), "");
    }

    /**
     * 将 {@code CpReadRequest} 映射为领域读取入参。
     *
     * @param request proto 读请求，不能为空
     * @return 领域读取入参
     */
    public static CpReadInput toReadInput(CpReadRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("cp read request is required");
        }
        return CpReadInput.of(request.getQuery(), toConsistencyLevel(request.getConsistency()));
    }

    /**
     * 将 {@code ListServicesRequest} 映射为服务目录查询条件。
     *
     * <p>proto {@code page_size} 为 {@code uint32}，Java 侧以有符号 int 承载：
     * 超出 int 范围的值按无符号解析后无法表示，直接判定为非法参数并交由外层映射 INVALID_ARGUMENT。</p>
     *
     * @param request proto 查询请求，不能为空
     * @return 领域查询条件
     */
    public static ListServicesQuery toListServicesQuery(ListServicesRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("list services request is required");
        }
        long unsignedPageSize = Integer.toUnsignedLong(request.getPageSize());
        if (unsignedPageSize > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("page_size out of range: " + unsignedPageSize);
        }
        return ListServicesQuery.of(request.getNamespace(), request.getGroup(), request.getPrefix(),
                (int) unsignedPageSize,
                request.getPageToken());
    }

    /**
     * proto {@link ConsistencyMode} → 领域 {@link ConsistencyLevel}。
     *
     * <p>{@code CONSISTENCY_MODE_UNSPECIFIED} 与无法识别的枚举值返回 {@code null}，
     * 交由读取服务按默认模式（{@code READ_INDEX}）处理，兼容旧客户端。</p>
     *
     * @param mode proto 一致性模式
     * @return 领域一致性等级，未指定时为 null
     */
    public static ConsistencyLevel toConsistencyLevel(ConsistencyMode mode) {
        if (mode == null) {
            return null;
        }
        switch (mode) {
            case READ_INDEX:
                return ConsistencyLevel.READ_INDEX;
            case LOCAL_CACHE:
                return ConsistencyLevel.LOCAL_CACHE_READ;
            case LEASE:
                return ConsistencyLevel.LEASE_READ;
            case CONSISTENCY_MODE_UNSPECIFIED:
            case UNRECOGNIZED:
            default:
                return null;
        }
    }

    /**
     * 领域 {@link ConsistencyLevel} → proto {@link ConsistencyMode}。
     *
     * @param level 领域一致性等级，不能为空
     * @return proto 一致性模式
     */
    public static ConsistencyMode toConsistencyMode(ConsistencyLevel level) {
        if (level == null) {
            throw new IllegalArgumentException("consistency level is required");
        }
        switch (level) {
            case READ_INDEX:
                return ConsistencyMode.READ_INDEX;
            case LOCAL_CACHE_READ:
                return ConsistencyMode.LOCAL_CACHE;
            case LEASE_READ:
                return ConsistencyMode.LEASE;
            default:
                throw new IllegalArgumentException("unsupported consistency level: " + level);
        }
    }

    /**
     * 目录服务引用 {@link ServiceRef} → proto {@code ServiceKey}。
     *
     * @param ref 服务引用，不能为空
     * @return proto 服务键
     */
    public static com.meepio.middleware.weaver.proto.ServiceKey toProto(ServiceRef ref) {
        if (ref == null) {
            throw new IllegalArgumentException("service ref is required");
        }
        return com.meepio.middleware.weaver.proto.ServiceKey.newBuilder()
                .setNamespace(ref.namespace())
                .setGroup(ref.group())
                .setServiceName(ref.serviceName())
                .build();
    }
}
