package com.meepio.middleware.weaver.cp.service.catalog;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * 服务目录查询服务：合并 AP 活跃服务与 CP 投影服务，输出稳定排序的分页结果。
 *
 * <p>实现要点：</p>
 * <ol>
 *   <li><b>合并去重</b>：AP 侧服务引用与 CP 侧服务投影按 {@link ServiceRef} 求并集；
 *       CP 侧空 cluster 归一化为 {@link ServiceRef#DEFAULT_CLUSTER}，与 AP 默认 cluster 对齐；</li>
 *   <li><b>稳定排序</b>：按 {@link ServiceRef#compareTo(ServiceRef)} 全序排序（namespace → serviceName → cluster）；</li>
 *   <li><b>游标分页</b>：{@code pageToken} 编码“上一页最后一条服务引用”，下一页从该游标之后继续，
 *       翻页过程不依赖 offset，避免并发新增/删除造成重复或漏项；</li>
 *   <li><b>同帧版本一致</b>：CP 投影在方法开始时读取一次 {@link CpProjectionCache#state()} 不可变引用，
 *       同一页内所有条目的 CP 版本来自同一份视图状态；AP 版本按条目逐服务读取。</li>
 * </ol>
 *
 * <p>线程安全：无可变状态，可多线程并发调用。</p>
 */
public final class ServiceCatalogService {
    /** 默认每页条数：调用方未指定 pageSize（0）时使用。 */
    public static final int DEFAULT_PAGE_SIZE = 100;
    /** 每页条数上限：超过上限直接拒绝，避免一次拉取过多服务拖慢节点。 */
    public static final int MAX_PAGE_SIZE = 1000;
    /** 分页令牌版本前缀；未来令牌格式变更时用于兼容识别。 */
    private static final String TOKEN_VERSION = "v1";

    /** AP 服务目录数据源（由服务端注入适配），不能为空。 */
    private final ServiceCatalogSource apSource;
    /** CP 投影缓存，不能为空。 */
    private final CpProjectionCache cpCache;

    /**
     * 构造服务目录查询服务。
     *
     * @param apSource AP 服务目录数据源，不能为空
     * @param cpCache  CP 投影缓存，不能为空
     */
    public ServiceCatalogService(ServiceCatalogSource apSource, CpProjectionCache cpCache) {
        this.apSource = Objects.requireNonNull(apSource, "apSource");
        this.cpCache = Objects.requireNonNull(cpCache, "cpCache");
    }

    /**
     * 执行服务目录分页查询。
     *
     * <p>完整流程：</p>
     * <ol>
     *   <li>参数校验：pageSize 为负或超上限、pageToken 非法均抛 {@code INVALID_ARGUMENT}；</li>
     *   <li>解码游标：空令牌表示从头开始；</li>
     *   <li>合并服务集合：AP 引用 + CP 投影服务，放入 {@link TreeSet} 去重排序；</li>
     *   <li>按 namespace/prefix 过滤并要求 {@code ref > cursor}；</li>
     *   <li>截取一页；若后面还有满足条件的条目则生成 nextPageToken；</li>
     *   <li>逐条填充 apRev / cpRev 生成条目列表。</li>
     * </ol>
     *
     * @param query 查询条件，不能为空
     * @return 当前页结果与下一页令牌
     * @throws RegistryException 参数非法时抛出 {@code INVALID_ARGUMENT}
     */
    public ListServicesPage list(ListServicesQuery query) {
        Objects.requireNonNull(query, "query");
        if (query.pageSize() < 0) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "page_size must not be negative: " + query.pageSize());
        }
        int pageSize = query.pageSize() == 0 ? DEFAULT_PAGE_SIZE : query.pageSize();
        if (pageSize > MAX_PAGE_SIZE) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "page_size exceeds limit " + MAX_PAGE_SIZE + ": " + pageSize);
        }
        // 令牌非法属于调用方参数错误；在读取任何状态前先完成解码，快速失败。
        ServiceRef cursor = query.pageToken().isEmpty() ? null : decodeToken(query.pageToken());
        // 读取一次 CP 视图不可变引用，保证同一页内 cpRev 来自同一个 appliedIndex。
        CpViewState cpState = cpCache.state();
        TreeSet<ServiceRef> merged = new TreeSet<ServiceRef>();
        Set<ServiceRef> apRefs = apSource.serviceRefs();
        if (apRefs != null) {
            merged.addAll(apRefs);
        }
        for (java.util.Map.Entry<CpServiceKey, CpServiceProjection> entry : cpState.services().entrySet()) {
            // 空投影墓碑只用于保持 cpRev 单调，不携带可见 CP 数据，不进入服务目录。
            if (!entry.getValue().hasVisibleData()) {
                continue;
            }
            merged.add(toServiceRef(entry.getKey()));
        }
        String namespaceFilter = query.namespace();
        String prefixFilter = query.prefix();
        List<ServiceListEntry> entries = new ArrayList<ServiceListEntry>(Math.min(pageSize, merged.size()));
        boolean hasMore = false;
        for (ServiceRef ref : merged) {
            if (cursor != null && ref.compareTo(cursor) <= 0) {
                continue;
            }
            if (!namespaceFilter.isEmpty() && !ref.namespace().equals(namespaceFilter)) {
                continue;
            }
            if (!prefixFilter.isEmpty() && !ref.serviceName().startsWith(prefixFilter)) {
                continue;
            }
            if (entries.size() == pageSize) {
                // 已装满一页且后面还有满足条件的条目：标记有下一页，当前条目丢弃。
                hasMore = true;
                break;
            }
            long apRev = apSource.apRev(ref);
            long cpRev = cpRevOf(cpState, ref);
            entries.add(ServiceListEntry.of(ref, apRev, cpRev));
        }
        String nextToken = hasMore ? encodeToken(entries.get(entries.size() - 1).ref()) : "";
        return ListServicesPage.of(entries, nextToken);
    }

    /**
     * 把 CP 服务键转换为统一服务引用：空 cluster 归一化为默认集群。
     *
     * @param key CP 服务键，不能为空
     * @return 统一服务引用
     */
    static ServiceRef toServiceRef(CpServiceKey key) {
        return ServiceRef.of(key.namespace(), key.serviceName(), key.cluster());
    }

    /**
     * 解析服务引用对应的 CP 版本。
     *
     * <p>查找顺序：先按显式 cluster 精确查找；若引用是默认集群（{@code "default"}），
     * 再回退查找 CP 的空 cluster 投影（CP 默认 cluster 为空串）。未找到返回 0。</p>
     *
     * @param state CP 视图状态，不能为空
     * @param ref   服务引用，不能为空
     * @return CP 版本，未找到时为 0
     */
    private static long cpRevOf(CpViewState state, ServiceRef ref) {
        CpServiceProjection projection = state.services().get(
                CpServiceKey.of(ref.namespace(), ref.serviceName(), ref.cluster()));
        if (projection != null) {
            return projection.cpRev();
        }
        if (ServiceRef.DEFAULT_CLUSTER.equals(ref.cluster())) {
            CpServiceProjection defaultProjection = state.services().get(
                    CpServiceKey.of(ref.namespace(), ref.serviceName(), ""));
            if (defaultProjection != null) {
                return defaultProjection.cpRev();
            }
        }
        return 0L;
    }

    /**
     * 编码分页游标：{@code base64url(v1 + NUL + namespace + NUL + serviceName + NUL + cluster)}。
     *
     * <p>使用 NUL 分隔字段：服务名/命名空间来自业务标识，不含 NUL；base64url 去掉填充符，
     * 可直接放入 proto string 字段与 HTTP query 参数。</p>
     *
     * @param ref 游标指向的服务引用，不能为空
     * @return 分页令牌（非空）
     */
    private static String encodeToken(ServiceRef ref) {
        String raw = TOKEN_VERSION + '\u0000' + ref.namespace() + '\u0000' + ref.serviceName()
                + '\u0000' + ref.cluster();
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 解码分页游标。
     *
     * <p>任何格式异常（base64 非法、版本不匹配、字段数不对、服务引用字段非法）
     * 统一转换为 {@code INVALID_ARGUMENT}，不向调用方泄漏底层异常类型。</p>
     *
     * @param token 分页令牌，不能为空
     * @return 游标服务引用
     * @throws RegistryException 令牌非法时抛出 {@code INVALID_ARGUMENT}
     */
    private static ServiceRef decodeToken(String token) {
        try {
            String raw = new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8);
            String[] parts = raw.split("\u0000", -1);
            if (parts.length != 4 || !TOKEN_VERSION.equals(parts[0])) {
                throw new IllegalArgumentException("unexpected token format");
            }
            return ServiceRef.of(parts[1], parts[2], parts[3]);
        } catch (RuntimeException e) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT, "invalid page_token");
        }
    }
}
