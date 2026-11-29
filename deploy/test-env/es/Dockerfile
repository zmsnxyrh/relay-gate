# ES 8.17 + IK 分词本地构建
# 基底从 docker.elastic.co 拉（Elastic 自家 registry，匿名可拉——2026-11-17 实测 manifest 200）
# IK zip 部署时放入本目录，来源 release.infinilabs.com/analysis-ik/stable/，版本必须与 ES 精确匹配
# 用法：docker build -t relay-es:8.17.0-ik .
# 注意：elasticsearch-plugin 拒绝以 root 运行，RUN 前必须 USER elasticsearch（踩坑记录 2026-11-17）
FROM docker.elastic.co/elasticsearch/elasticsearch:8.17.0
COPY elasticsearch-analysis-ik-8.17.0.zip /tmp/
USER elasticsearch
RUN elasticsearch-plugin install --batch file:///tmp/elasticsearch-analysis-ik-8.17.0.zip
