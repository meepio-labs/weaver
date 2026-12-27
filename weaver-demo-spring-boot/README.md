# Weaver Spring Boot 2 Demo

本模块演示 **Spring Boot 方式启动 Weaver Server** 以及 **业务 Spring Boot 应用接入 SDK**（二者在同一个进程中运行）：

- `weaver-server-spring-boot-starter`：按 `weaver.server.*` 自动装配并启停内嵌 Discovery Node（gRPC `127.0.0.1:19090`、管理 HTTP `127.0.0.1:19091`）；
- `weaver-sdk-spring-boot-starter`：按 `discovery.*` 创建并启动 SDK 客户端，自动注册 `default/demo-boot-service/default`（`127.0.0.1:18080`）；
- 业务 Web 端口 `18080`：
  - `GET http://127.0.0.1:18080/hello`：应用与 SDK 会话状态；
  - `GET http://127.0.0.1:18080/view`：SDK 订阅到的服务视图实例；
- 管理控制台页面：`http://127.0.0.1:19091/`（内置 `weaver-console` 页面）。

## 运行方式

IDEA：启动共享配置 `WeaverSpringBootDemo`（模块 `weaver-demo-spring-boot`），或直接运行：

```java
com.meepio.middleware.weaver.demo.boot.WeaverSpringBootDemoApplication
```

命令行（需先构建依赖类路径）：

```bash
mvn -o -q -pl weaver-demo-spring-boot -am -DskipTests compile dependency:build-classpath \
  -Dmdep.outputFile=target/runtime-cp.txt
CUSTOM_CP="weaver-demo-spring-boot/target/classes:$(cat weaver-demo-spring-boot/target/runtime-cp.txt)"
java -Dfile.encoding=UTF-8 -cp "$CUSTOM_CP" com.meepio.middleware.weaver.demo.boot.WeaverSpringBootDemoApplication
```

> 兼容 JDK 8+（Spring Boot 2.7.18）；Boot 3 应用请使用 `weaver-server-spring-boot3-starter`，并保持 JDK 17+。

## 关键配置（application.properties）

```properties
server.port=18080
# 内嵌 Discovery Node（server starter）
weaver.server.enabled=true
weaver.server.node-id=boot-demo-node-1
weaver.server.host=127.0.0.1
weaver.server.port=19090
weaver.server.data-dir=weaver-demo-spring-boot/work/node-1
weaver.server.admin.enabled=true
weaver.server.admin.port=19091
weaver.server.admin.tokens=viewer:VIEWER:demo-viewer-token,ops:OPERATOR:demo-ops-token,admin:ADMIN:demo-admin-token
# SDK 客户端（sdk starter）
discovery.enabled=true
discovery.endpoints=127.0.0.1:19090
discovery.auto-register=true
discovery.instances[0].service-name=demo-boot-service
discovery.instances[0].host=127.0.0.1
discovery.instances[0].port=18080
```

如需只使用 SDK（连接外部已有 Server），设置 `weaver.server.enabled=false` 并将 `discovery.endpoints` 指向外部节点即可。
