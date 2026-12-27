package com.meepio.middleware.weaver.cp.service.read;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;

/**
 * CP 查询路径解析器：把协议层字符串解析为结构化 {@link CpQuery}。
 *
 * <p>语法（严格匹配，不做 trim/大小写归一化）：</p>
 * <pre>
 * service/{namespace}/{serviceName}            单服务 CP 投影（CP 默认 cluster = 空串）
 * service/{namespace}/{serviceName}/{cluster}  指定 cluster 的单服务 CP 投影
 * namespace/{namespace}                        命名空间配置
 * quota/{namespace}/{serviceName}              生效配额（serviceName 可为 *）
 * acl                                          全部 ACL 条目
 * probe/{namespace}/{serviceName}              服务级探测策略（CP 默认 cluster = 空串）
 * probe/{namespace}/{serviceName}/{cluster}    指定 cluster 的服务级探测策略
 * </pre>
 *
 * <p>任何空段、段数不符或未知前缀都抛 {@code INVALID_ARGUMENT}，不尝试猜测调用方意图。</p>
 *
 * <p>线程安全：无状态工具类。</p>
 */
public final class CpQueryParser {
    private CpQueryParser() {
    }

    /**
     * 解析查询表达式。
     *
     * @param query 查询表达式，可为 null/空（将按参数非法拒绝）
     * @return 结构化查询对象
     * @throws RegistryException 语法非法或未知前缀时抛出 {@code INVALID_ARGUMENT}
     */
    public static CpQuery parse(String query) {
        if (query == null || query.isEmpty()) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT, "query must not be empty");
        }
        // split 保留尾部空段，便于把 "service/ns/svc/" 这类畸形输入识别为非法而不是忽略。
        String[] segments = query.split("/", -1);
        for (String segment : segments) {
            if (segment.isEmpty()) {
                throw invalid(query);
            }
        }
        String head = segments[0];
        if ("acl".equals(head)) {
            if (segments.length != 1) {
                throw invalid(query);
            }
            return CpQuery.acl();
        }
        if ("namespace".equals(head)) {
            if (segments.length != 2) {
                throw invalid(query);
            }
            return CpQuery.namespace(segments[1]);
        }
        if ("quota".equals(head)) {
            if (segments.length != 3) {
                throw invalid(query);
            }
            return CpQuery.quota(segments[1], segments[2]);
        }
        if ("service".equals(head)) {
            if (segments.length != 3 && segments.length != 4) {
                throw invalid(query);
            }
            // 未指定 cluster 时服务默认使用 CP 默认 cluster（空串），而不是 AP 的 "default"。
            String cluster = segments.length == 4 ? segments[3] : "";
            return CpQuery.service(segments[1], segments[2], cluster);
        }
        if ("probe".equals(head)) {
            if (segments.length != 3 && segments.length != 4) {
                throw invalid(query);
            }
            // 与 service 查询保持相同 cluster 口径：未显式指定时使用 CP 默认空 cluster。
            String cluster = segments.length == 4 ? segments[3] : "";
            return CpQuery.probe(segments[1], segments[2], cluster);
        }
        throw invalid(query);
    }

    /** 构造统一的参数非法异常，避免在多个分支重复拼接错误信息。 */
    private static RegistryException invalid(String query) {
        return new RegistryException(ErrorCode.INVALID_ARGUMENT, "unsupported CP query: " + query);
    }
}
