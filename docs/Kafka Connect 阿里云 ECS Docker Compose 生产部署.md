# Kafka Connect 阿里云 ECS Docker Compose 生产部署

> AWS EKS 部署请参见《[Kafka Connect EKS 生产部署](Kafka%20Connect%20EKS%20生产部署.md)》与《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》；本篇 ECS/Compose 操作继续保留。

本文档描述在阿里云 ECS（Ubuntu 22.04.4 LTS）上，用 Docker Compose 部署分布式 Kafka Connect 的生产要点：目录与插件镜像、`compose` 编排、内部 Topic、对接阿里云 Kafka / Schema Registry / OSS、安全组、高可用与验收。配置语义与《[Kafka Connect EC2 生产部署](./Kafka%20Connect%20EC2%20生产部署.md)》对齐，部署形态改为容器；国内落地默认使用 Confluent S3 Sink + OSS Endpoint（与《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》阶段 A 一致）。

连接器 JSON、Debezium / Avro / OSS 参数与端到端链路以国内实践文档及仓库 `templates/kafka-connector/` 为准。

---

## 1. 范围与前置


| 项               | 要求                                                                                                                                                   |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| OS              | Ubuntu 22.04.4 LTS（阿里云 ECS）                                                                                                                          |
| 容器              | Docker Engine 24+、Docker Compose 插件 v2                                                                                                               |
| Kafka           | 阿里云消息队列 Kafka（2.6.2 / 3.3.1）或自建；Worker 可达接入点                                                                                                         |
| Schema Registry | 已部署（见《[Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署](./Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》）；HTTP(S) 可达 |
| 网络              | Connect → Kafka / Registry / MySQL / OSS 内网 Endpoint 可达                                                                                              |
| 版本              | Connect 镜像与 Registry 同 Confluent 小版本（示例 `7.7.0`）；Debezium、S3 Sink 版本变更单锁定                                                                            |
| 身份              | 生产用专用目录与受控 `.env`；**禁止** 长期用 root 交互跑生产连接器配置                                                                                                         |




### 1.1 MySQL 源端前置（Debezium MySQL 必读）

与 EC2 文档 [1.1 节](./Kafka%20Connect%20EC2%20生产部署.md#11-mysql-源端前置使用-debezium-mysql-时必读) 相同，摘要如下：

- `log_bin=ON`，`binlog_format=ROW`，建议 `binlog_row_image=FULL`
- CDC 账号最小权限：`SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT`
- `server_id` / 连接器 `database.server.id` 在拓扑内唯一
- 阿里云 RDS / PolarDB：核对参数组、binlog 保留与白名单



### 1.2 与其它文档的关系

- **裸机对照**：《[Kafka Connect EC2 生产部署](./Kafka%20Connect%20EC2%20生产部署.md)》
- **Registry**：《[Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署](./Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- **国内全链路**：《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》
- **连接器模板**：`templates/kafka-connector/cdc2kafka-*.json`、`kafka2oss-*.json`

---



## 2. ECS 与安全组



### 2.1 规格建议

- 单 Worker 起步：4 vCPU / 16 GiB（堆建议 6～8 GiB，见第 7 节）；连接器与吞吐压测后调整。
- 生产 2N：至少 2 台 ECS，同一 `group.id`，REST 可前置 SLB（仅运维面）或各节点独立宣告主机名。
- 系统盘 ≥ 40 GiB；插件构建缓存与日志建议独立云盘挂载 `/data/kafka-connect`。



### 2.2 安全组


| 方向  | 端口              | 来源 / 目的               |
| --- | --------------- | --------------------- |
| 出站  | Kafka 9092/9093 | 阿里云 Kafka             |
| 出站  | 8081            | Schema Registry / SLB |
| 出站  | 3306（或实际端口）     | RDS / MySQL           |
| 出站  | 443             | OSS 内网 Endpoint       |
| 入站  | 8083            | 运维网段、同集群其它 Worker、SLB |
| 入站  | 9101（若开 JMX Exporter） | 仅监控采集网段（见 10.4）        |
| 入站  | 22              | 仅跳板机                  |


**禁止** 公网暴露 Connect REST。JMX 若开启，仅监控网段。

---



## 3. 安装 Docker

与 Schema Registry 文档第 3 节相同（Ubuntu 22.04.4 + Docker CE + Compose 插件）。两台角色可共用同一套安装步骤；生产建议开启镜像加速后拉取 `confluentinc/cp-kafka-connect`。

```bash
docker compose version
```

---



## 4. 目录布局

```bash
sudo mkdir -p /opt/kafka-connect/{compose,docker,scripts} \
  /data/kafka-connect/{plugins,logs,secrets,jmx}
sudo chmod -R 750 /opt/kafka-connect
sudo chown -R root:docker /opt/kafka-connect
# 容器内默认 UID 1000 写日志
sudo chown -R 1000:1000 /data/kafka-connect/logs
sudo chmod 700 /data/kafka-connect/secrets
sudo chmod 755 /data/kafka-connect/jmx
```


| 路径                             | 用途                             |
| ------------------------------ | ------------------------------ |
| `/opt/kafka-connect/compose/`  | `docker-compose.yml`、`.env`    |
| `/opt/kafka-connect/docker/`   | 自定义 `Dockerfile`（打入插件）         |
| `/data/kafka-connect/plugins/` | 可选：外挂插件卷（若不用自定义镜像）             |
| `/data/kafka-connect/logs/`    | Connect 日志                     |
| `/data/kafka-connect/secrets/` | OSS / Kafka SASL 等敏感文件（权限 700） |
| `/data/kafka-connect/jmx/`     | JMX Exporter 的 jar 与模型配置（只读挂载；见 10.4） |


---



## 5. 内部 Topic（生产必显式创建）

分布式 Connect 依赖三个 compact Topic；生产**勿**依赖隐式自动创建。阿里云控制台或临时客户端创建（`RF` 与 Broker 数、SLA 一致，常见 3）：

```bash
# 访问 Docker Hub 超时，可以用以下镜像源
# sudo docker pull docker.m.daocloud.io/confluentinc/cp-kafka:7.7.0
# sudo docker tag docker.m.daocloud.io/confluentinc/cp-kafka:7.7.0 \
#   confluentinc/cp-kafka:7.7.0


BOOTSTRAP="alikafka-pre-cn-xxxx-1-vpc.alikafka.aliyuncs.com:9092,..."
RF=3
CP_VERSION=7.7.0

# PLAINTEXT 示例；SASL 时加 --command-config
docker run --rm confluentinc/cp-kafka:${CP_VERSION} bash -c "
kafka-topics --bootstrap-server '$BOOTSTRAP' --create --if-not-exists \
  --topic connect-configs --partitions 1 --replication-factor $RF \
  --config cleanup.policy=compact
kafka-topics --bootstrap-server '$BOOTSTRAP' --create --if-not-exists \
  --topic connect-offsets --partitions 25 --replication-factor $RF \
  --config cleanup.policy=compact
kafka-topics --bootstrap-server '$BOOTSTRAP' --create --if-not-exists \
  --topic connect-status --partitions 5 --replication-factor $RF \
  --config cleanup.policy=compact
kafka-topics --bootstrap-server '$BOOTSTRAP' --create --if-not-exists \
  --topic debezium-signals --partitions 1 --replication-factor $RF \
  --config cleanup.policy=delete \
  --config retention.ms=86400000
"
```

另需按实例创建 Debezium `schema.history.internal.kafka.topic`（含 Instance，勿与 `_schemas` 混淆），见全链路 / 国内实践文档。

**多环境隔离**：`group.id` 与三内部 Topic 名成套变更，禁止只改 `group.id` 共用旧 Topic。

---



## 6. 插件镜像（推荐：自定义 Dockerfile）

官方 `cp-kafka-connect` 已含 Avro 相关组件路径，但仍建议用 Hub 整包锁定 Avro Converter，并安装 Debezium MySQL、S3 Sink（OSS 兼容）。生产**固定版本号**，与 Registry 的 `CP_VERSION` 对齐。

**注意**：Confluent Hub 上的 Debezium MySQL **没有** `2.5.x` / `2.7.x`（Hub 常见如 `2.4.2`、`3.0.8`，以 [Hub 版本列表](https://api.hub.confluent.io/api/plugins/debezium/debezium-connector-mysql/versions) 为准）。生产锁定 **`2.7.4.Final`**（含大事务 GTID 反序列化修复 DBZ-7757；现网从 `2.5.4.Final` 升级见《[Kafka Connect Debezium 2.5 至 2.7 升级指导](./Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)》），须从 Maven Central 解压 `*-plugin.tar.gz`，勿对不存在的 Hub 版本执行 `confluent-hub install`。

### 6.1 `/opt/kafka-connect/docker/Dockerfile`

```dockerfile
# 访问 Docker Hub 超时，可以用以下镜像源
# sudo docker pull docker.m.daocloud.io/confluentinc/cp-kafka-connect:7.7.0
# sudo docker tag docker.m.daocloud.io/confluentinc/cp-kafka-connect:7.7.0 \
#   confluentinc/cp-kafka-connect:7.7.0

ARG CP_VERSION=7.7.0
FROM confluentinc/cp-kafka-connect:${CP_VERSION}

# Maven 坐标带 .Final；Hub 上无 2.5.x / 2.7.x，勿改用 confluent-hub install
ARG DEBEZIUM_VER=2.7.4.Final
ARG CONFLUENT_VER=7.7.0
ARG S3_CONNECTOR_VER=10.5.25

USER root
RUN mkdir -p /usr/share/confluent-hub-components/debezium-connector-mysql \
 && curl -fsSL \
      "https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/${DEBEZIUM_VER}/debezium-connector-mysql-${DEBEZIUM_VER}-plugin.tar.gz" \
    | tar -xzf - -C /usr/share/confluent-hub-components/debezium-connector-mysql --strip-components=1 \
 && confluent-hub install --no-prompt \
      "confluentinc/kafka-connect-avro-converter:${CONFLUENT_VER}" \
 && confluent-hub install --no-prompt \
      "confluentinc/kafka-connect-s3:${S3_CONNECTOR_VER}"

# Hub / 手工解压均落在 /usr/share/confluent-hub-components
ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"

USER appuser
```

说明：

- Debezium：Maven `*-plugin.tar.gz`。若坚持走 Hub，只能选 Hub 上真实存在的版本（如 `2.4.2` / `3.0.8`），**不能**写 `2.5.4` / `2.7.4`。新装勿再用 `2.5.4.Final`（大事务 GTID 会反序列化失败）。
- Avro Converter / S3：Hub 坐标；安装前可用 `GET https://api.hub.confluent.io/api/plugins/<owner>/<name>/versions/<ver>` 校验版本是否存在。
- `S3_CONNECTOR_VER` 与 `CONFLUENT_VER` 不必相同；以 Hub 当前稳定版为准。
- 构建机需能访问 Hub / Maven；内网环境先同步到 ACR 再 `FROM` 私有仓库。



### 6.2 构建并推送到 ACR（示例）

```bash
cd /opt/kafka-connect/docker
export CP_VERSION=7.7.0
# ECS 同地域拉取用 VPC 域名；公网推送可用不带 -vpc 的域名（同一仓库）
export ACR_REPO=lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/cp-kafka-connect-cdc

sudo docker build \
  --build-arg CP_VERSION=${CP_VERSION} \
  --build-arg CONFLUENT_VER=${CP_VERSION} \
  -t ${ACR_REPO}:${CP_VERSION} .

sudo docker push ${ACR_REPO}:${CP_VERSION}
```

---



## 7. Compose 编排



### 7.1 `/opt/kafka-connect/compose/.env`

```bash
CONNECT_IMAGE=lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/cp-kafka-connect-cdc:7.7.0

# 本 Worker 对其它节点 / 客户端宣告的主机名（内网 DNS 或私网 IP）
CONNECT_REST_ADVERTISED_HOST_NAME=connect-worker-1.internal
CONNECT_GROUP_ID=connect-cluster-prod

KAFKA_BOOTSTRAP=alikafka-pre-cn-xxxx-1-vpc.alikafka.aliyuncs.com:9092,alikafka-pre-cn-xxxx-2-vpc.alikafka.aliyuncs.com:9092,alikafka-pre-cn-xxxx-3-vpc.alikafka.aliyuncs.com:9092

SCHEMA_REGISTRY_URL=http://schema-registry-slb.internal:8081

CONNECT_CONFIG_STORAGE_TOPIC=connect-configs
CONNECT_OFFSET_STORAGE_TOPIC=connect-offsets
CONNECT_STATUS_STORAGE_TOPIC=connect-status

# 与已创建 Topic 的 RF / 分区一致
CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR=3
CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR=3
CONNECT_STATUS_STORAGE_REPLICATION_FACTOR=3
CONNECT_OFFSET_STORAGE_PARTITIONS=25
CONNECT_STATUS_STORAGE_PARTITIONS=5

# 大消息与 Broker / 阿里云实例「消息最大长度」对齐（示例 5MB / 6MB）
CONNECT_PRODUCER_MAX_REQUEST_SIZE=5242880
CONNECT_CONSUMER_FETCH_MAX_BYTES=6291456
CONNECT_CONSUMER_MAX_PARTITION_FETCH_BYTES=6291456

# 堆固定 6g（对应 4vCPU/16GiB 单 Worker）；GC 日志落盘到挂载卷，便于事后回溯（见 10.2）
KAFKA_HEAP_OPTS=-Xms6g -Xmx6g -Xlog:gc*:file=/var/log/kafka-connect/gc.log:time,uptime,level,tags:filecount=5,filesize=50m

# JMX Exporter（可选，见 10.4）：启用时取消注释，jar 与配置放 /data/kafka-connect/jmx
# KAFKA_OPTS=-javaagent:/etc/kafka-connect/jmx/jmx_prometheus_javaagent.jar=9101:/etc/kafka-connect/jmx/kafka-connect.yml

# OSS（S3 Sink）；RAM 用户 AK/SK，见 7.4 节；勿提交真实密钥
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
AWS_REGION=cn-shenzhen
```

`sudo chmod 640 .env`。生产填入 RAM 用户 AK/SK 后勿入库；轮换时改 `.env` 并 `docker compose up -d`。

### 7.2 `/opt/kafka-connect/compose/docker-compose.yml`（VPC PLAINTEXT + Avro）

```yaml
services:
  kafka-connect:
    image: ${CONNECT_IMAGE}
    container_name: kafka-connect
    hostname: ${CONNECT_REST_ADVERTISED_HOST_NAME}
    restart: unless-stopped
    ports:
      - "8083:8083"
      # JMX Exporter（见 10.4）；安全组仅放监控网段
      - "9101:9101"
    environment:
      CONNECT_BOOTSTRAP_SERVERS: ${KAFKA_BOOTSTRAP}
      CONNECT_GROUP_ID: ${CONNECT_GROUP_ID}
      CONNECT_CONFIG_STORAGE_TOPIC: ${CONNECT_CONFIG_STORAGE_TOPIC}
      CONNECT_OFFSET_STORAGE_TOPIC: ${CONNECT_OFFSET_STORAGE_TOPIC}
      CONNECT_STATUS_STORAGE_TOPIC: ${CONNECT_STATUS_STORAGE_TOPIC}
      CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR: ${CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR}
      CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR: ${CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR}
      CONNECT_STATUS_STORAGE_REPLICATION_FACTOR: ${CONNECT_STATUS_STORAGE_REPLICATION_FACTOR}
      CONNECT_OFFSET_STORAGE_PARTITIONS: ${CONNECT_OFFSET_STORAGE_PARTITIONS}
      CONNECT_STATUS_STORAGE_PARTITIONS: ${CONNECT_STATUS_STORAGE_PARTITIONS}

      CONNECT_REST_ADVERTISED_HOST_NAME: ${CONNECT_REST_ADVERTISED_HOST_NAME}
      CONNECT_REST_PORT: 8083
      CONNECT_LISTENERS: http://0.0.0.0:8083

      CONNECT_KEY_CONVERTER: io.confluent.connect.avro.AvroConverter
      CONNECT_VALUE_CONVERTER: io.confluent.connect.avro.AvroConverter
      CONNECT_KEY_CONVERTER_SCHEMA_REGISTRY_URL: ${SCHEMA_REGISTRY_URL}
      CONNECT_VALUE_CONVERTER_SCHEMA_REGISTRY_URL: ${SCHEMA_REGISTRY_URL}

      CONNECT_PLUGIN_PATH: /usr/share/java,/usr/share/confluent-hub-components

      CONNECT_PRODUCER_MAX_REQUEST_SIZE: ${CONNECT_PRODUCER_MAX_REQUEST_SIZE}
      CONNECT_PRODUCER_COMPRESSION_TYPE: lz4
      CONNECT_CONSUMER_FETCH_MAX_BYTES: ${CONNECT_CONSUMER_FETCH_MAX_BYTES}
      CONNECT_CONSUMER_MAX_PARTITION_FETCH_BYTES: ${CONNECT_CONSUMER_MAX_PARTITION_FETCH_BYTES}

      # 业务 Topic：国内默认由平台/连接器治理；需要自动创建时再开
      CONNECT_TOPIC_CREATION_ENABLE: "true"
      CONNECT_TOPIC_CREATION_DEFAULT_PARTITIONS: 3
      CONNECT_TOPIC_CREATION_DEFAULT_REPLICATION_FACTOR: 3

      KAFKA_HEAP_OPTS: ${KAFKA_HEAP_OPTS}
      # 可选：JMX Exporter 的 -javaagent（.env 未启用时为空）
      KAFKA_OPTS: ${KAFKA_OPTS:-}

      # OSS：S3 Sink 读 AWS_*（见 7.4）
      AWS_ACCESS_KEY_ID: ${AWS_ACCESS_KEY_ID}
      AWS_SECRET_ACCESS_KEY: ${AWS_SECRET_ACCESS_KEY}
      AWS_REGION: ${AWS_REGION}
    volumes:
      - /data/kafka-connect/logs:/var/log/kafka-connect
      - /data/kafka-connect/secrets:/etc/kafka-connect/secrets:ro
      - /data/kafka-connect/jmx:/etc/kafka-connect/jmx:ro
    logging:
      driver: json-file
      options:
        max-size: "200m"
        max-file: "10"
    ulimits:
      nofile:
        soft: 1048576
        hard: 1048576
    healthcheck:
      test: ["CMD", "curl", "-sf", "http://127.0.0.1:8083/"]
      interval: 30s
      timeout: 5s
      retries: 5
      start_period: 60s
```

**说明**：

- 环境变量映射：`bootstrap.servers` → `CONNECT_BOOTSTRAP_SERVERS`；`key.converter.schema.registry.url` → `CONNECT_KEY_CONVERTER_SCHEMA_REGISTRY_URL`（点改下划线、前缀 `CONNECT_`）。
- Apache 文档中的 `rest.advertised.listener=http` 在 Confluent 镜像里常用 `CONNECT_REST_ADVERTISED_HOST_NAME` + `CONNECT_REST_PORT`；以所选镜像版本文档为准。
- Worker 级统一 AvroConverter 后，连接器 JSON 可不重复 converter（与主文档 / 国内实践约定一致）。
- `9101` 为可选 JMX Exporter 端点（见 10.4）；不启用时 `.env` 中 `KAFKA_OPTS` 保持注释，compose 传入空值不影响启动。
- `KAFKA_HEAP_OPTS` 中的 `-Xlog:gc*` 为 Java 9+ 语法（CP 7.7 镜像为 Java 17）；若换用更低版本镜像，改用对应的 `-XX:+PrintGCDetails` 系列参数。



### 7.3 Kafka SASL_SSL

与 Registry 文档相同，在 `environment` 增加 `CONNECT_SECURITY_PROTOCOL`、`CONNECT_SASL_MECHANISM`、`CONNECT_SASL_JAAS_CONFIG`、`CONNECT_SSL_TRUSTSTORE_*`；并对 Producer/Consumer 使用镜像支持的 `CONNECT_PRODUCER_*` / `CONNECT_CONSUMER_*` 同源配置（或 `CONNECT_CONSUMER_OVERRIDE_*`，以版本文档为准）。信任库挂载到 `/etc/kafka-connect/secrets`。

### 7.4 OSS 凭证（S3 Sink）

国内链路使用 `io.confluent.connect.s3.S3SinkConnector`，`store.url` 指向 OSS Endpoint（见 `templates/kafka-connector/kafka2oss-*.json`）。

**默认用法：RAM 用户 AK/SK**（S3 Sink 走 AWS SDK 凭证链，直接认环境变量，最简单）。

1. 控制台创建专用 RAM 用户（禁用控制台登录），仅授予落地前缀权限，例如 `oss:PutObject` / `oss:AbortMultipartUpload` / `oss:ListParts`，Resource 限 `cdc/`、`schema_changes/`（按实际 `topics.dir` 收紧）。
2. 在 `.env` 填入：
  ```bash
   AWS_ACCESS_KEY_ID=<AccessKeyId>
   AWS_SECRET_ACCESS_KEY=<AccessKeySecret>
   AWS_REGION=<与 bucket 同地域，如 cn-hangzhou>
  ```
3. `sudo chmod 640 .env`；**禁止** 写入 Git、连接器 JSON 或镜像。可选：改为挂载 `/data/kafka-connect/secrets/` 再由入口脚本 `export`，compose 中勿明文备份第二份。
4. 验通（主机上，勿把输出贴到工单）：
  ```bash
   echo probe | aws s3 cp - "s3://${BUCKET}/_ak_probe.txt" \
     --endpoint-url https://oss-cn-hangzhou-internal.aliyuncs.com \
     --region cn-hangzhou
  ```
   （需本机已装 AWS CLI 且 `AWS_*` 已 export；也可用 `ossutil`。）

ECS 实例 RAM 角色：阿里云元数据与 AWS SDK 默认链不兼容，需自建 STS 桥接；本方案**不采用**。

连接器侧关键项（创建时 POST，非 compose）：

- `store.url`：地域 Endpoint，如 `https://oss-cn-shenzhen-internal.aliyuncs.com`（**不要**把 bucket 写进 URL）
- `s3.bucket.name` / `s3.region`（如 `cn-shenzhen`）
- `s3.path.style.access.enabled`：`false`（**必填**；Confluent 默认 `true` 走 path-style，OSS 会报 `SecondLevelDomainForbidden`。参数名是 `…enabled`，不是 `s3.path.style.access`）
- `format.class`：Parquet 或 Avro（国内 3.3.x 默认 Parquet，见国内实践文档）



### 7.5 启动

```bash
cd /opt/kafka-connect/compose
sudo docker compose --env-file .env pull
sudo docker compose --env-file .env up -d
sudo docker compose ps
curl -sf http://127.0.0.1:8083/connector-plugins | grep -E 'MySqlConnector|S3SinkConnector'
```

期望包含：

- `io.debezium.connector.mysql.MySqlConnector`
- `io.confluent.connect.s3.S3SinkConnector`

可选 systemd 单元（与 Registry 文档同结构，`WorkingDirectory=/opt/kafka-connect/compose`）。

---



## 8. 部署连接器（摘要）

Worker 健康后，按国内实践顺序：**Schema Registry → Debezium Source → OSS Parquet/JSON Sink**。

```bash
# 示例：提交 Source（正文用仓库模板替换变量）
curl -s -X POST -H "Content-Type: application/json" \
  --data @/path/to/cdc2kafka-${instance}-${schema}.json \
  http://127.0.0.1:8083/connectors

curl -s -X POST -H "Content-Type: application/json" \
  --data @/path/to/kafka2oss-${instance}-${schema}.json \
  http://127.0.0.1:8083/connectors

curl -sf http://127.0.0.1:8083/connectors
curl -sf "http://127.0.0.1:8083/connectors/<name>/status"
```

密码类字段使用 Connect Config Provider 或部署前本地渲染，**不要** 把生产密码写入仓库模板。

---



## 9. 高可用与扩容

- **多 Worker**：相同 `CONNECT_GROUP_ID`、相同三内部 Topic；每台 `CONNECT_REST_ADVERTISED_HOST_NAME` 为本机地址。
- **Debezium MySQL**：单 binlog 流常见 `tasks.max=1`；扩吞吐优先拆连接器，勿盲目加大 `tasks.max`。
- **滚动重启**：一次一台 `docker compose up -d`（或 `restart`），观察 rebalance 与消费 Lag。
- **同名 init connector 清 offset**：Connect ≥ 3.6 可用 offsets REST；更低版本用唯一新名称（见测试用例文档 I-REUSE-*）。

---



## 10. 观测与告警


| 观测项  | 手段                                                |
| ---- | ------------------------------------------------- |
| 容器存活 | `docker compose ps`、健康检查、云监控                      |
| 资源占用 | `docker stats` + cgroup 内存（见 10.1）                 |
| JVM  | GC 日志 / `jcmd` / `jstat`（见 10.2）                   |
| 任务吞吐 | JMX Exporter → Prometheus（见 10.4）                  |
| 任务失败 | `GET /connectors/{name}/status` → `FAILED`        |
| Lag  | 阿里云 Kafka 消费组 Lag（Connect / Debezium 相关 group）    |
| 大消息  | `RECORD_TOO_LARGE`；核对实例消息上限与 `CONNECT_PRODUCER_*` |
| 日志   | `docker compose logs` / SLS；关键字 `ERROR`           |

任务变慢时按 **10.1 → 10.2 → 10.3** 顺序取证：容器级数值只能说明"资源吃紧"，无法区分"CPU 打满"与"在等外部依赖"，必须结合 GC 与线程栈。

### 10.1 容器 CPU / 内存

```bash
cd /opt/kafka-connect/compose

# 快照：CPU% 以单核为 100%，持续贴近 100% 说明存在单线程热点
sudo docker stats --no-stream --format \
  "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.NetIO}}\t{{.BlockIO}}\t{{.PIDs}}" \
  kafka-connect

# 趋势观察（默认 1s 一次）
sudo docker stats kafka-connect
```

compose 未设 `mem_limit`，`MemPerc` 以宿主机总内存为分母，**不可用于判断容器内存压力**；容器内存直接读 cgroup：

```bash
CID=$(sudo docker inspect -f '{{.Id}}' kafka-connect)
CGROUP=/sys/fs/cgroup/system.slice/docker-${CID}.scope   # cgroup v2；v1 为 /sys/fs/cgroup/memory/docker/${CID}

cat ${CGROUP}/memory.current    # 当前用量
cat ${CGROUP}/memory.peak       # 峰值（内核 ≥ 5.19）
cat ${CGROUP}/memory.stat       # anon≈堆/直接内存驻留，file=页缓存
cat ${CGROUP}/memory.events     # max / oom / oom_kill 计数

# 是否被 OOM 杀过
sudo docker inspect -f 'RestartCount={{.RestartCount}} OOMKilled={{.State.OOMKilled}}' kafka-connect

# 判断 cgroup 版本（输出 cgroup2fs 即 v2）
stat -fc %T /sys/fs/cgroup
```

进程 / 线程级与宿主机：

```bash
sudo docker top kafka-connect -eo pid,pcpu,pmem,rss,etimes,cmd
sudo docker exec -it kafka-connect top -H -b -n 1 | head -40   # 线程级 CPU
uptime; vmstat 1 5; iostat -x 1                                # 宿主机（iostat 需 sysstat）
```

`top -H` 中高占用线程的 PID 转十六进制后，可与 10.2 线程栈里的 `nid=0x...` 对应，定位到具体 task 线程。

### 10.2 JVM（GC 与线程栈）

`.env` 的 `KAFKA_HEAP_OPTS` 已开启 GC 日志，落盘到挂载卷（宿主机 `/data/kafka-connect/logs/gc.log`）：

```bash
tail -f /data/kafka-connect/logs/gc.log
grep -c "Pause Full" /data/kafka-connect/logs/gc.log   # Full GC 次数，持续增长=堆不足
```

在线取证（先确认镜像是否带 JDK 工具）：

```bash
sudo docker exec kafka-connect bash -lc 'command -v jcmd jstat'

sudo docker exec kafka-connect jcmd 1 GC.heap_info
sudo docker exec kafka-connect jcmd 1 VM.flags | tr ' ' '\n' | grep -i xmx   # 核对 6g 已生效
sudo docker exec kafka-connect jstat -gcutil 1 1000 10                       # FGC/FGCT 增长=堆不足
sudo docker exec kafka-connect jcmd 1 Thread.print > /tmp/connect-td.txt
grep -nE "source|sink|Worker|RUNNABLE|socketRead|WAITING" /tmp/connect-td.txt | head -60
```

镜像仅含 JRE 时，借一个 JDK 容器挂同一 PID 命名空间取证，**无需改镜像**：

```bash
sudo docker run --rm -it --pid=container:kafka-connect --net=container:kafka-connect \
  eclipse-temurin:17-jdk bash -c "jcmd 1 GC.heap_info && jstat -gcutil 1 1000 10"
```

线程栈判读：大量 `RUNNABLE` 停在业务反序列化 / 压缩 → CPU 瓶颈（Debezium 大事务反序列化、Parquet 压缩均为单线程）；大量 `socketRead0` / `postFetch` / Registry HTTP 调用 → 外部依赖慢，不是本地资源问题。

### 10.3 慢任务定位顺序

1. `docker stats` CPU 贴近单核 100% → 单线程热点；先看 GC（10.2），再考虑拆连接器分摊。
2. `jstat -gcutil` 的 `FGC` / `FGCT` 持续增长 → 堆不足；调大 `KAFKA_HEAP_OPTS`，或降低单 Worker 承载的连接器数（16GiB 机型建议堆 6～8g，需留出 Metaspace、直接内存与页缓存）。
3. 线程栈长期停在网络读 → 核 Registry / Kafka / OSS 侧；S3 Sink 的 `store.url` 必须用 `oss-cn-*-internal.aliyuncs.com` 内网 Endpoint（见 7.4）。
4. 资源空闲但 Lag 上涨 → 并行度不足：Sink 侧核对 `tasks.max` 与业务 Topic 分区数；Source 侧 Debezium 单 binlog 流**不能**靠加大 `tasks.max` 提速（见第 9 节），应拆连接器。
5. 以上均正常 → 调 Sink 批量参数（`flush.size`、`rotate.interval.ms`、`s3.part.size`）与压缩类型；批量过小会放大 OSS 请求数与端到端延迟。
6. 反复 rebalance 也常表现为"任务慢 / 卡住"：`sudo docker compose logs --since 1h kafka-connect | grep -iE "rebalance|revoked|assigned"`。

任务状态与失败原因：

```bash
curl -s http://127.0.0.1:8083/connectors | jq -r '.[]' | while read -r c; do
  echo "== $c"
  curl -s "http://127.0.0.1:8083/connectors/$c/status" \
    | jq '{connector: .connector.state, tasks: [.tasks[] | {id, state, worker_id, trace}]}'
done

sudo docker compose logs --since 30m kafka-connect \
  | grep -E "ERROR|Retriable|RECORD_TOO_LARGE|Timeout"
```

### 10.4 JMX Exporter（task 级吞吐 / 延迟）

容器级指标看不到"哪个连接器的哪个 task 慢"，需导出 Connect 的 JMX 指标（[jmx_exporter](https://github.com/prometheus/jmx_exporter)）。

**① 准备 jar 与模型配置**（目录见第 4 节；版本号固定，勿用 latest）：

```bash
cd /data/kafka-connect/jmx
sudo curl -fsSLO https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar
sudo mv jmx_prometheus_javaagent-1.0.1.jar jmx_prometheus_javaagent.jar
```

`/data/kafka-connect/jmx/kafka-connect.yml`：

```yaml
lowercaseOutputName: true
rules:
  - pattern: 'kafka.connect<type=connect-metrics, *(\w+):'
    name: kafka_connect_$1
  - pattern: 'kafka.connect<type=connect-worker-metrics, *(\w+):'
    name: kafka_connect_worker_$1
  - pattern: 'kafka.connect<type=connect-worker-rebalance-metrics, *(\w+):'
    name: kafka_connect_worker_rebalance_$1
  - pattern: 'kafka.connect<type=connector-metrics, connector=([^,]+), *(\w+):'
    name: kafka_connect_connector_$2
    labels:
      connector: "$1"
  - pattern: 'kafka.connect<type=source-task-metrics, connector=([^,]+), task=([^,]+), *(\w+):'
    name: kafka_connect_source_task_$3
    labels:
      connector: "$1"
      task: "$2"
  - pattern: 'kafka.connect<type=sink-task-metrics, connector=([^,]+), task=([^,]+), *(\w+):'
    name: kafka_connect_sink_task_$3
    labels:
      connector: "$1"
      task: "$2"
```

**② `.env` 启用**（`-javaagent` 走 `KAFKA_OPTS`，勿混入 `KAFKA_HEAP_OPTS`）：

```bash
KAFKA_OPTS=-javaagent:/etc/kafka-connect/jmx/jmx_prometheus_javaagent.jar=9101:/etc/kafka-connect/jmx/kafka-connect.yml
```

compose 侧变更（已含于 7.2）：`KAFKA_OPTS: ${KAFKA_OPTS:-}`、`/data/kafka-connect/jmx:/etc/kafka-connect/jmx:ro`、`9101:9101`。

**③ 生效与验证**：

```bash
cd /opt/kafka-connect/compose
sudo docker compose --env-file .env up -d
curl -s http://127.0.0.1:9101/metrics | grep -E '^kafka_connect_(source|sink)_task_' | head
```

Prometheus 抓取 `http://<worker-ip>:9101/metrics`；**安全组仅放监控采集网段**（见 2.2），禁止公网暴露。指标名以实际转换结果为准，接入前先 `grep` 校对。

关键指标：

| 维度          | 指标                                                                                             | 用途                       |
| ----------- | ---------------------------------------------------------------------------------------------- | ------------------------ |
| Worker      | `kafka_connect_worker_connector_count` / `..._task_count`                                       | 单 Worker 承载规模，判断是否过载      |
| Worker      | `kafka_connect_worker_task_startup_failure_total`                                                | 任务启动失败次数                 |
| Rebalance   | `kafka_connect_worker_rebalance_rebalance_avg_time_ms` / `..._completed_total` / `..._failed_total` | 频繁 rebalance 是"任务慢"的常见诱因 |
| Source task | `kafka_connect_source_task_source_record_poll_rate` / `..._poll_total`                          | 采集速率                     |
| Source task | `kafka_connect_source_task_poll_batch_avg_time_ms` / `..._max_time_ms`                          | 单批耗时，突增即大事务 / 慢查询        |
| Sink task   | `kafka_connect_sink_task_sink_record_send_rate` / `..._read_rate`                               | 写入速率，与源端 poll 速率对比可判瓶颈侧  |
| Sink task   | `kafka_connect_sink_task_put_batch_avg_time_ms` / `..._max_time_ms`                             | 写 OSS / 下游耗时             |
| Sink task   | `kafka_connect_sink_task_offset_commit_avg_time_ms`                                             | 提交慢 → 内部 Topic / Kafka 侧问题 |

**告警建议**：`task_startup_failure_total`、`rebalance_failed_total` 增量 > 0；`poll_batch_max_time_ms`、`put_batch_max_time_ms` 超阈值；Full GC 次数增长率；`memory.current` 持续接近堆上限 + Metaspace / 直接内存余量。


---



## 11. 升级与变更

1. 预发用同版本 Kafka + Registry 验证自定义镜像。
2. 改 `CP_VERSION` / 插件 ARG → 重建推送 ACR → 滚动更新 Worker。仅升 Debezium（Registry / CP 小版本不动）见《[Kafka Connect Debezium 2.5 至 2.7 升级指导](./Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)》；镜像 tag 建议带插件后缀（如 `7.7.0-dbz2.7.4`），保留旧 tag 回滚。
3. Broker 大版本变更前查阅阿里云与 Kafka 客户端兼容性；Connect 客户端 3.x 可连 2.6.2 Broker（协议兼容），但仍需联调大消息与 SASL。
4. 保留旧镜像 tag 至回滚窗口结束。

---



## 12. 交付检查清单

- Docker / 自定义镜像已构建；`connector-plugins` 含 MySqlConnector 与 S3SinkConnector
- MySQL 1.1 节条件满足；`database.server.id` 唯一
- 内部三 Topic + `debezium-signals` + schema history Topic 已创建，RF/分区正确
- `bootstrap`、`group.id`、REST 宣告、Registry URL 正确
- AvroConverter 与 Registry 小版本对齐；无 `NoClassDefFoundError`
- OSS Endpoint / Bucket；AK/SK 仅在 `.env`（权限仅限落地前缀）；无 AK 入库或进连接器 JSON
- 安全组最小化；REST 未对公网开放
- 2N Worker 同组；滚动重启与 status 巡检已接入
- GC 日志已开启并落盘挂载卷；`docker stats` / cgroup 内存、Lag、任务失败与 JMX 指标（若启用）已接入监控
- 连接器按国内实践模板创建，Lag / Parquet 落盘验收通过

---



## 13. 参考

- 《[Kafka Connect EC2 生产部署](./Kafka%20Connect%20EC2%20生产部署.md)》
- 《[Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署](./Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- 《[Kafka Connect Debezium 2.5 至 2.7 升级指导](./Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)》
- 《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》
- [Kafka Connect Configs](https://kafka.apache.org/documentation/#connectconfigs)
- [Docker Image Configuration Reference](https://docs.confluent.io/platform/current/installation/docker/config-reference.html)

---

*文档版本：与 Confluent Platform 7.7.x、*`cp-kafka-connect` *官方镜像、阿里云 Kafka 2.6.2/3.3.1 及国内 OSS Sink 实践对齐；具体环境变量以所选镜像版本文档为准。*