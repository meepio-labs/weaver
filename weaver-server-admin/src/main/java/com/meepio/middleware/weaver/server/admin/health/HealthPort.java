package com.meepio.middleware.weaver.server.admin.health;

/**
 * 节点健康/就绪只读端口：由服务端组合根适配管理 HTTP 的健康探针接口。
 *
 * <p>实现约束：只读、线程安全、不得在探针请求中触发阻塞式初始化或修改 AP/CP 状态；
 * 健康探针服务不可用不应反向影响数据面。</p>
 *
 * @since 0.1.0
 */
public interface HealthPort {
    /**
     * 采集当前健康/就绪快照。
     *
     * @return 健康视图，永不为 null
     */
    HealthView snapshot();
}
