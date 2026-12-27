package com.meepio.middleware.weaver.server.grpc.support;

import io.grpc.stub.StreamObserver;

import java.util.ArrayList;
import java.util.List;

/**
 * 测试用 {@link StreamObserver}：记录所有 onNext 值、onError 异常与 onCompleted 标记，
 * 直接同步返回，不启动真实 gRPC 传输，便于单测服务端帧处理逻辑。
 *
 * @param <T> 响应消息类型
 */
public final class RecordingObserver<T> implements StreamObserver<T> {
    /** 收到的所有响应消息（按回调顺序）。 */
    public final List<T> values = new ArrayList<T>();
    /** 收到的异常；未出错时为 null。 */
    public Throwable error;
    /** 是否收到 onCompleted。 */
    public boolean completed;

    @Override
    public synchronized void onNext(T value) {
        values.add(value);
    }

    @Override
    public synchronized void onError(Throwable t) {
        this.error = t;
    }

    @Override
    public synchronized void onCompleted() {
        this.completed = true;
    }
}
