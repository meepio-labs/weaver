package com.meepio.middleware.weaver.sdk.session;

import com.meepio.middleware.weaver.proto.InstanceKey;

import java.util.Collections;
import java.util.List;

/**
 * 会话生命周期监听器：把“连接建立/断开、心跳缺失实例”等会话事件分发给注册管理器与订阅管理器。
 *
 * <p>线程与阻塞约定：</p>
 * <ul>
 *   <li>{@link #onSessionEstablished} 在初始启动线程或重连工作线程调用，实现必须快速返回，
 *       禁止在回调内同步等待 RPC（避免阻塞会话状态通知）；</li>
 *   <li>{@link #trackedInstanceKeys} 与 {@link #onMissingInstances} 在心跳调度线程调用，
 *       实现应返回快速快照，并把耗时的重新注册逻辑提交到独立工作线程；</li>
 *   <li>{@link #onSessionLost} 在检测到连接断开时调用，实现不得在其中调用阻塞的会话请求。</li>
 * </ul>
 *
 * <p>默认方法提供空实现，方便只关心其中一部分事件的监听器按需覆写。</p>
 */
public interface SessionListener {
    /**
     * 返回当前希望纳入批量心跳的实例键列表。
     *
     * @return 实例键列表；没有注册实例时返回空列表
     */
    default List<InstanceKey> trackedInstanceKeys() {
        return Collections.emptyList();
    }

    /**
     * 服务端心跳回执指出一批实例已不在本会话名下（被 TTL/源驱逐/条件删除等），
     * 监听器应负责按最新注册内容重新注册这些实例。
     *
     * @param missing 缺失实例键列表（不可变副本，非空）
     */
    default void onMissingInstances(List<InstanceKey> missing) {
        // 默认不处理：没有注册管理能力的监听器可忽略该事件。
    }

    /**
     * 新会话连接建立成功（首次连接成功后亦会触发）。
     *
     * @param generation 新连接代次，单调递增，用于丢弃旧连接的回调与异步结果
     * @param resumed    服务端是否成功恢复旧会话（resume 失败时为 false，表示全新会话）
     * @param initial    true 表示客户端启动后的首次连接；false 表示断线重连成功
     */
    default void onSessionEstablished(long generation, boolean resumed, boolean initial) {
        // 默认不处理：注册管理器依赖后续心跳发现缺失实例，无需在此触发动作。
    }

    /**
     * 会话连接断开（非显式关闭，即将进入后台重连流程）。
     *
     * @param generation 断开的连接代次
     * @param cause      断开原因，可能为 null（例如服务端正常结束流）
     */
    default void onSessionLost(long generation, Throwable cause) {
        // 默认不处理：订阅流内部自行感知断流并按退避重建。
    }
}
