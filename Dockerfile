# 构建上下文=仓库根目录（先 mvn clean package 再 docker build）
# 基础镜像用 eclipse-temurin（openjdk 官方镜像已废弃，加速器拉取 403）
FROM eclipse-temurin:21-jre
# 时区：东八区
RUN ln -sf /usr/share/zoneinfo/Asia/Shanghai /etc/localtime
# 工作目录；dev profile 的 WAL/审计相对路径 ./data/* 解析到 /app/data（k8s 挂 PVC 到该路径）
RUN mkdir -p /app
WORKDIR /app
# fat jar（spring-boot repackage 产物，target 下唯一 *.jar）
COPY target/*.jar app.jar
# 所有 profile 统一 8080（application.yml server.port）
EXPOSE 8080
# 堆 1G：网关 IO 密集（虚拟线程），无重查询负载；k8s limit 2Gi 留足堆外余量防 OOMKill
ENTRYPOINT ["java", \
  "-Xms256m", \
  "-Xmx1024m", \
  "-Xss640k", \
  "-XX:MaxMetaspaceSize=256m", \
  "-XX:MaxDirectMemorySize=256m", \
  "-XX:ReservedCodeCacheSize=64m", \
  "-Djava.security.egd=file:/dev/./urandom", \
  "-jar", "app.jar"]
