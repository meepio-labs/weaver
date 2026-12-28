package com.meepio.middleware.weaver.demo.boot;

import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.subscription.ServiceViewListener;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Spring Boot Demo 业务接口：展示注入的 {@link WeaverClient} 会话状态与订阅到的服务视图。
 *
 * <p>接口：</p>
 * <ul>
 *   <li>{@code GET /hello}：返回应用状态、SDK 会话 ID 与当前服务键；</li>
 *   <li>{@code GET /view}：返回当前服务视图的实例列表（来自 SDK 实时快照缓存）。</li>
 * </ul>
 *
 * @since 0.1.0
 */
@RestController
public class DemoController {
    /** SDK 客户端（由 weaver-sdk-spring-boot-starter 自动创建并启动）。 */
    private final WeaverClient client;
    /** 演示服务键（与 SDK 自动注册的 discovery.instances[0] 保持一致）。 */
    private final ServiceKey serviceKey;

    /**
     * 构造控制器。
     *
     * @param client      自动装配的 SDK 客户端
     * @param namespace   演示命名空间
     * @param group       演示逻辑分组/别名
     * @param serviceName 演示服务名
     */
    public DemoController(WeaverClient client,
                          @Value("${weaver.demo.namespace:default}") String namespace,
                          @Value("${weaver.demo.group:default}") String group,
                          @Value("${weaver.demo.service-name:demo-boot-service}") String serviceName) {
        this.client = client;
        this.serviceKey = ServiceKey.newBuilder()
                .setNamespace(namespace)
                .setGroup(group)
                .setServiceName(serviceName)
                .build();
        // 允许在 start() 之前订阅：客户端启动并收到首帧快照后填充本地视图缓存，供 /view 展示。
        this.client.subscribe(this.serviceKey, new ServiceViewListener() {
            @Override
            public void onServiceView(ServiceViewSnapshot snapshot) {
                // Demo 仅依赖 SDK 内部缓存；业务可在监听器中刷新本地负载均衡表。
            }
        });
    }

    /**
     * GET /hello：返回应用与 SDK 会话概览。
     *
     * @return 应用状态、会话 ID、是否就绪与服务键
     */
    @GetMapping("/hello")
    public Map<String, Object> hello() {
        Map<String, Object> result = new LinkedHashMap<String, Object>();
        result.put("status", "UP");
        result.put("framework", "Spring Boot 2");
        result.put("sessionId", client.sessionId());
        result.put("ready", Boolean.valueOf(client.isReady()));
        result.put("service", serviceKey.getNamespace() + "/" + serviceKey.getGroup() + "/"
                + serviceKey.getServiceName());
        result.put("hint", "访问 /view 查看订阅到的服务实例；管理控制台 http://127.0.0.1:19091/");
        return result;
    }

    /**
     * GET /view：返回当前服务视图的实例列表。
     *
     * @return 视图版本与逐实例关键字
     */
    @GetMapping("/view")
    public Map<String, Object> view() {
        Map<String, Object> result = new LinkedHashMap<String, Object>();
        ServiceViewSnapshot snapshot = client.getServiceView(serviceKey);
        result.put("service", serviceKey.getNamespace() + "/" + serviceKey.getGroup() + "/"
                + serviceKey.getServiceName());
        if (snapshot == null) {
            result.put("available", Boolean.FALSE);
            result.put("instances", new ArrayList<Map<String, Object>>());
            result.put("hint", "尚未收到首帧快照，稍后重试");
            return result;
        }
        result.put("available", Boolean.TRUE);
        result.put("apRev", Long.valueOf(snapshot.apRev()));
        result.put("cpRev", Long.valueOf(snapshot.cpRev()));
        result.put("stale", Boolean.valueOf(snapshot.isStale()));
        List<Map<String, Object>> instances = new ArrayList<Map<String, Object>>();
        for (InstanceView instance : snapshot.instances()) {
            Map<String, Object> item = new LinkedHashMap<String, Object>();
            item.put("host", instance.getKey().getHost());
            item.put("port", Integer.valueOf(instance.getKey().getPort()));
            item.put("instanceId", instance.getInstanceId());
            item.put("health", instance.getHealth().name());
            item.put("weight", Integer.valueOf(instance.getWeight()));
            item.put("protocol", instance.getProtocol());
            instances.add(item);
        }
        result.put("instances", instances);
        return result;
    }
}
