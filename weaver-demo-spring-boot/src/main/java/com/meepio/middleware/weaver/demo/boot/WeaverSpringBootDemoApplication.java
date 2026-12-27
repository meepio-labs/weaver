package com.meepio.middleware.weaver.demo.boot;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Weaver Spring Boot 2 演示应用入口。
 *
 * <p>一个进程同时演示两件事：</p>
 * <ol>
 *   <li><b>服务端 Spring Boot 启动</b>：通过 {@code weaver-server-spring-boot-starter} 按
 *       {@code weaver.server.*} 配置自动装配并启动内嵌 Discovery Node（gRPC 19090 + 管理 HTTP 19091）；</li>
 *   <li><b>业务应用 Spring Boot 接入</b>：通过 {@code weaver-sdk-spring-boot-starter} 按 {@code discovery.*}
 *       创建 SDK 客户端、连接同一进程内嵌服务端并自动注册 {@code demo-boot-service}。</li>
 * </ol>
 *
 * <p>服务端生命周期 phase 低于 SDK 客户端，容器启动时会先绑定服务端端口，再启动客户端连接；
 * 容器关闭时先关闭客户端，再停止 Discovery Node。</p>
 *
 * @since 0.1.0
 */
@SpringBootApplication
public class WeaverSpringBootDemoApplication {
    /** 工具类形式入口禁止实例化（Spring Boot 约定保留无参构造）。 */
    public WeaverSpringBootDemoApplication() {
    }

    /**
     * 应用入口。
     *
     * @param args 命令行参数
     */
    public static void main(String[] args) {
        SpringApplication.run(WeaverSpringBootDemoApplication.class, args);
    }
}
