# Weaver Demo 服务端镜像（多阶段构建；构建上下文必须为仓库根目录）
# 示例：docker build -f weaver-demo/Dockerfile -t weaver-demo:local .

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /workspace
COPY . .
# 首次构建需要能访问 Maven 仓库；如只使用本地缓存可改为离线构建并挂载 ~/.m2。
RUN mvn -q -Dmaven.test.skip=true install \
    && mvn -q -o -pl weaver-server dependency:copy-dependencies -DoutputDirectory=/tmp/lib

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /tmp/lib /app/lib
COPY --from=build /workspace/weaver-server/target/weaver-server-0.1.0-SNAPSHOT.jar /app/app.jar
ENTRYPOINT ["java", "-cp", "/app/app.jar:/app/lib/*", "com.meepio.middleware.weaver.server.WeaverServerMain"]
