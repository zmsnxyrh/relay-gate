# SeaweedFS 服务器本地构建（2026-11-17：MinIO 社区版已归档 + Docker Hub 对社区仓取消匿名拉取）
# 用法（weed 二进制先放本目录，来源 github.com/seaweedfs/seaweedfs releases）：
#   docker build -t seaweedfs/local:4.54 .
# 基底用服务器本地已有的 redis:7-alpine（仅为拿 musl 底座与调试 shell；weed 为静态 Go 二进制，FROM scratch 亦可）
FROM redis:7-alpine
COPY weed /usr/bin/weed
ENTRYPOINT ["weed"]
