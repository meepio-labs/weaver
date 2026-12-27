package com.meepio.middleware.weaver.ap.sync.api;

import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.common.error.ErrorCode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 服务摘要响应（领域模型）：摘要值 + 版本 + per-source anchor 向量 + 截断水位。
 * <p>
 * 对应设计文档 §7.5 摘要修复输入：接收端逐 source 比较 anchor，
 * 落后且区间可拉取时走 PullChanges 增量修复，否则升级快照对齐。
 */
public final class ServiceDigestResult {
    /** 服务键。 */
    private final ServiceKey serviceKey;
    /** 服务内部状态摘要（SHA-256 hex）。 */
    private final String digest;
    /** 对端服务级 AP 版本。 */
    private final long apRev;
    /** 对端 CP appliedIndex（M1 固定 0）。 */
    private final long cpRev;
    /** 对端各 source 的同步 anchor 向量。 */
    private final Map<String, SourceAnchor> anchors;
    /** 对端统一透出的截断水位（与 anchors 中最大 prunedThroughSeq 对齐）。 */
    private final long prunedThroughSeq;
    /** 业务错误码，成功为 OK。 */
    private final ErrorCode code;
    /** 错误说明。 */
    private final String message;

    /** 构造成功响应；anchor 向量做防御性拷贝。 */
    public ServiceDigestResult(ServiceKey serviceKey, String digest, long apRev, long cpRev,
                               Map<String, SourceAnchor> anchors, long prunedThroughSeq,
                               ErrorCode code, String message) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.digest = digest == null ? "" : digest;
        this.apRev = apRev;
        this.cpRev = cpRev;
        this.anchors = anchors == null ? Collections.<String, SourceAnchor>emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<String, SourceAnchor>(anchors));
        this.prunedThroughSeq = prunedThroughSeq;
        this.code = code == null ? ErrorCode.OK : code;
        this.message = message == null ? "" : message;
    }

    /** 构造成功响应（简化参数，错误码固定 OK）。 */
    public static ServiceDigestResult success(ServiceKey serviceKey, String digest, long apRev, long cpRev,
                                             Map<String, SourceAnchor> anchors, long prunedThroughSeq) {
        return new ServiceDigestResult(serviceKey, digest, apRev, cpRev, anchors, prunedThroughSeq, ErrorCode.OK, "");
    }

    /** 构造失败响应。 */
    public static ServiceDigestResult failure(ServiceKey serviceKey, ErrorCode code, String message) {
        return new ServiceDigestResult(serviceKey, "", 0L, 0L, null, 0L, code, message);
    }

    /** @return 服务键 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 摘要值 */
    public String digest() {
        return digest;
    }

    /** @return AP 版本 */
    public long apRev() {
        return apRev;
    }

    /** @return CP 版本 */
    public long cpRev() {
        return cpRev;
    }

    /** @return anchor 向量（不可修改） */
    public Map<String, SourceAnchor> anchors() {
        return anchors;
    }

    /** @return 统一截断水位 */
    public long prunedThroughSeq() {
        return prunedThroughSeq;
    }

    /** @return 错误码 */
    public ErrorCode code() {
        return code;
    }

    /** @return 错误说明 */
    public String message() {
        return message;
    }

    /** @return 是否成功 */
    public boolean ok() {
        return code == ErrorCode.OK;
    }
}
