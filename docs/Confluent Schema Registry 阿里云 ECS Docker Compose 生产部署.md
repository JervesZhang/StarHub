# Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署

> AWS EKS 部署请参见《[Confluent Schema Registry EKS 生产部署](Confluent%20Schema%20Registry%20EKS%20生产部署.md)》与《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》；本篇 ECS/Compose 操作继续保留。

本文档描述在阿里云 ECS（Ubuntu 22.04.4 LTS）上，用 Docker Compose 部署 Confluent Schema Registry 的生产要点：目录与权限、`compose` 编排、对接阿里云 Kafka、安全组、高可用与验收。配置语义与《[Confluent Schema Registry EC2 生产部署](./Confluent%20Schema%20Registry%20EC2%20生产部署.md)》对齐，部署形态改为容器。

与国内 CDC 链路的关系：作为《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》阶段 A 的 Registry；Connect Worker 部署见《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](./Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》。

---

## 1. 前置条件


| 项     | 说明                                                                                    |
| ----- | ------------------------------------------------------------------------------------- |
| OS    | Ubuntu 22.04.4 LTS（阿里云 ECS 公共镜像）                                                      |
| 容器    | Docker Engine 24+、Docker Compose 插件 `docker compose`（v2）                              |
| Kafka | 阿里云消息队列 Kafka（建议 2.6.2 / 3.3.1）或自建集群；Registry 到接入点端口可达                                |
| 网络    | ECS 与 Kafka、Connect 同 VPC（或对等连接）；安全组放行 8081（仅白名单）                                     |
| 版本    | Confluent Platform 镜像小版本固定（示例 `7.7.0`）；与 Connect / AvroConverter 的 `CONFLUENT_VER` 一致 |
| 兼容性   | 全局 `schema.compatibility.level` 建议 `BACKWARD`（与国内 CDC 文档一致；EC2 文档示例 `FULL` 可按组织策略二选一） |


**重要**：`SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS` **必须** 指向 Kafka 集群接入点（多节点逗号分隔），**不要** 写容器内 `localhost`，除非 Broker 与 Registry 同 compose 网络且确为单点联调。

**说明（阿里云 Kafka）**：接入点、SASL 用户名密码、TLS 证书以控制台「接入点」页为准；下文 PLAINTEXT / SASL_SSL 为常见两种形态，勿混用协议与端口。

---



## 2. ECS 与安全组



### 2.1 规格建议

- 生产单实例起步：2 vCPU / 4 GiB（QPS 低时可 2 GiB，压测后再调）。
- 2N+ 高可用：至少 2 台 ECS，前置阿里云 SLB（TCP 8081 或 HTTPS 443）。
- 系统盘 ≥ 40 GiB；日志卷可挂独立云盘至 `/data/schema-registry`。



### 2.2 安全组（最小化）


| 方向  | 端口                        | 来源 / 目的                            |
| --- | ------------------------- | ---------------------------------- |
| 入站  | 8081                      | Connect Worker 网段、运维堡垒机、SLB 后端健康检查 |
| 出站  | Kafka 接入端口（如 9092 / 9093） | 至阿里云 Kafka 实例                      |
| 入站  | 22                        | 仅运维跳板机（或走 Session Manager，关闭公网 22） |


**禁止** `0.0.0.0/0` 直连 8081。公网若必须访问：SLB + TLS + IP 白名单 / mTLS，**不要** 公网裸跑 PLAINTEXT。

---



## 3. 安装 Docker（Ubuntu 22.04.4）

以下以 Docker 官方 apt 源为例；若使用阿里云镜像加速，将 `download.docker.com` 换为组织审批过的镜像站。

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg

sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
  | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
sudo chmod a+r /etc/apt/keyrings/docker.gpg

echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/ubuntu \
  $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
# 重新登录后 docker 无需 sudo
docker compose version

# 配置 docker
sudo mkdir -p /data/docker
sudo mkdir -p /etc/docker
sudo tee /etc/docker/daemon.json <<EOF
{
  "data-root": "/data/docker",
  "log-driver": "json-file",
  "log-opts": {
    "max-size": "150m",
    "max-file": "3"
  }
}
EOF
sudo systemctl restart docker
```

生产建议启用阿里云容器镜像加速（Container Registry / 公共加速器），拉取 `confluentinc/*` 前确认可访问 Docker Hub 或已同步到 ACR。

---



## 4. 目录与权限

```bash
sudo mkdir -p /opt/schema-registry/{compose,config,ssl} \
  /data/schema-registry/logs
sudo useradd --system --home-dir /opt/schema-registry --shell /usr/sbin/nologin schema-registry || true
sudo chown -R root:docker /opt/schema-registry
sudo chmod -R 750 /opt/schema-registry
sudo chown -R 1000:1000 /data/schema-registry/logs
```

说明：Confluent 官方镜像进程 UID 常见为 `1000`（以镜像 `id` 为准）；日志目录属主需与容器内用户一致，避免写日志失败。

建议布局：


| 路径                              | 用途                          |
| ------------------------------- | --------------------------- |
| `/opt/schema-registry/compose/` | `docker-compose.yml`、`.env` |
| `/opt/schema-registry/config/`  | 可选挂载覆盖配置（一般用环境变量即可）         |
| `/opt/schema-registry/ssl/`     | HTTPS / Kafka 信任库（若启用）      |
| `/data/schema-registry/logs/`   | 容器日志卷                       |


---



## 5. Compose 编排



### 5.1 `/opt/schema-registry/compose/.env`

```bash
# 固定小版本；与 Connect 侧 CONFLUENT_VER 一致
CP_VERSION=7.7.0

# 本机对其他节点 / 客户端宣告的主机名（内网 DNS 或私网 IP）
SR_HOST_NAME=schema-registry-1.internal

# Kafka：按控制台接入点填写（示例为 VPC PLAINTEXT）
KAFKA_BOOTSTRAP=PLAINTEXT://alikafka-pre-cn-xxxx-1-vpc.alikafka.aliyuncs.com:9092,PLAINTEXT://alikafka-pre-cn-xxxx-2-vpc.alikafka.aliyuncs.com:9092,PLAINTEXT://alikafka-pre-cn-xxxx-3-vpc.alikafka.aliyuncs.com:9092

# _schemas 副本因子：≤ Broker 数；阿里云三节点常见 3
KAFKASTORE_RF=3

# 与国内 CDC 默认一致；组织若要求 FULL 可改
SCHEMA_COMPATIBILITY=BACKWARD

# 堆：2～4G 按规格调整
SCHEMA_REGISTRY_HEAP_OPTS=-Xms2g -Xmx2g
```

权限：`sudo chmod 640 /opt/schema-registry/compose/.env`，属主 `root:docker`。**勿** 将含密码的 `.env` 提交 Git。

### 5.2 `/opt/schema-registry/compose/docker-compose.yml`（VPC PLAINTEXT）

适用于 VPC 内网、安全组已收紧的可信平面。

```yaml
services:
  schema-registry:
    image: confluentinc/cp-schema-registry:${CP_VERSION}
    container_name: schema-registry
    hostname: ${SR_HOST_NAME}
    restart: unless-stopped
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: ${SR_HOST_NAME}
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081

      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: ${KAFKA_BOOTSTRAP}
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC: _schemas
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: ${KAFKASTORE_RF}
      SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL: ${SCHEMA_COMPATIBILITY}
      SCHEMA_REGISTRY_DEBUG: "false"
      SCHEMA_REGISTRY_HEAP_OPTS: ${SCHEMA_REGISTRY_HEAP_OPTS}
    volumes:
      - /data/schema-registry/logs:/var/log/schema-registry
    logging:
      driver: json-file
      options:
        max-size: "100m"
        max-file: "7"
    healthcheck:
      # 勿用 /subjects：会列出全部 Subject，上千表时响应过大；探活用根路径即可
      test: ["CMD", "curl", "-sf", "http://127.0.0.1:8081/"]
      interval: 30s
      timeout: 5s
      retries: 5
      start_period: 40s
```

环境变量映射规则：properties 键 `kafkastore.bootstrap.servers` → `SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS`（详见 [Confluent Docker 配置参考](https://docs.confluent.io/platform/current/installation/docker/config-reference.html)）。

### 5.3 SASL_SSL（阿里云 Kafka 常见生产形态）

在 `.env` 增加（口令用密钥管理，勿入库）：

```bash
KAFKA_BOOTSTRAP=SASL_SSL://alikafka-pre-cn-xxxx-1-vpc.alikafka.aliyuncs.com:9093,SASL_SSL://alikafka-pre-cn-xxxx-2-vpc.alikafka.aliyuncs.com:9093,SASL_SSL://alikafka-pre-cn-xxxx-3-vpc.alikafka.aliyuncs.com:9093
KAFKA_SASL_USERNAME=alice
KAFKA_SASL_PASSWORD=REPLACE_ME
# 阿里云提供的 CA；路径挂载到容器内
KAFKA_TRUSTSTORE_LOCATION=/etc/schema-registry/ssl/kafka.truststore.jks
KAFKA_TRUSTSTORE_PASSWORD=CHANGE_ME
```

`docker-compose.yml` 的 `environment` 追加：

```yaml
      SCHEMA_REGISTRY_KAFKASTORE_SECURITY_PROTOCOL: SASL_SSL
      SCHEMA_REGISTRY_KAFKASTORE_SASL_MECHANISM: PLAIN
      SCHEMA_REGISTRY_KAFKASTORE_SASL_JAAS_CONFIG: org.apache.kafka.common.security.plain.PlainLoginModule required username="${KAFKA_SASL_USERNAME}" password="${KAFKA_SASL_PASSWORD}";
      SCHEMA_REGISTRY_KAFKASTORE_SSL_TRUSTSTORE_LOCATION: ${KAFKA_TRUSTSTORE_LOCATION}
      SCHEMA_REGISTRY_KAFKASTORE_SSL_TRUSTSTORE_PASSWORD: ${KAFKA_TRUSTSTORE_PASSWORD}
```

并挂载证书目录：

```yaml
    volumes:
      - /data/schema-registry/logs:/var/log/schema-registry
      - /opt/schema-registry/ssl:/etc/schema-registry/ssl:ro
```

机制名（`PLAIN` / `SCRAM-SHA-256` 等）、是否需关闭主机名校验，以阿里云当前实例文档为准。JKS 生成与权限可参考 EC2 文档 [4.2.1～4.2.2 节](./Confluent%20Schema%20Registry%20EC2%20生产部署.md#421-registry-httpsregistrykeystorejks--registrytruststorejks-怎么生成)。

### 5.4 Registry 对外 HTTPS（可选）

优先在 SLB 终结 TLS，容器仍监听 `http://0.0.0.0:8081`。若必须进程内 HTTPS，参考 EC2 文档 4.2 节配置 `listeners=https://...` 与 keystore，环境变量前缀改为 `SCHEMA_REGISTRY_LISTENERS`、`SCHEMA_REGISTRY_LISTENERS_HTTPS_SSL_*`（键名转换规则同官方文档）。

### 5.5 启动与开机自启

```bash
cd /opt/schema-registry/compose

# 访问 Docker Hub 超时
# sudo docker compose --env-file .env pull

# 从其它国内镜像源下载
sudo docker pull docker.m.daocloud.io/confluentinc/cp-schema-registry:7.7.0
sudo docker tag docker.m.daocloud.io/confluentinc/cp-schema-registry:7.7.0 \
  confluentinc/cp-schema-registry:7.7.0

sudo docker compose --env-file .env up -d
sudo docker compose ps
sudo docker compose logs -f --tail=200
```

Docker 已 `enable` 时，`restart: unless-stopped` 即随主机重启拉起容器。可选 systemd 包装：

```ini
# /etc/systemd/system/schema-registry-compose.service
[Unit]
Description=Schema Registry (Docker Compose)
Requires=docker.service
After=docker.service network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/opt/schema-registry/compose
ExecStart=/usr/bin/docker compose --env-file .env up -d
ExecStop=/usr/bin/docker compose --env-file .env down
TimeoutStartSec=120

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now schema-registry-compose
```

---



## 6. `_schemas` Topic

一般由 Schema Registry 首次启动自动创建（需集群允许自动建 Topic，或控制台已放行）。生产建议事后核对：

- 副本因子 = `KAFKASTORE_RF`
- `cleanup.policy` 符合 Registry 要求（通常 compact）
- ISR / `min.insync.replicas` 与 Kafka 治理策略一致

也可在控制台或临时容器预先创建（接入参数与生产一致）：

```bash
docker run --rm confluentinc/cp-kafka:${CP_VERSION} \
  kafka-topics --bootstrap-server "<接入点>" \
  --create --if-not-exists \
  --topic _schemas --partitions 1 --replication-factor 3 \
  --config cleanup.policy=compact
```

SASL 场景需追加 `--command-config` 客户端属性文件。

---



## 7. 健康检查与兼容性策略

探活 / SLB 健康检查用轻量接口（**不要**用 `/subjects` 做周期探活；上千表时会拉全量 Subject 列表，CPU/网络成本高）：

```bash
# 推荐：根路径或全局 config（响应体小）
curl -sf http://127.0.0.1:8081/ && echo OK
# 或
curl -sf http://127.0.0.1:8081/config && echo OK

# 与国内 CDC 默认 BACKWARD 对齐（若启动参数已设可跳过）
curl -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "BACKWARD"}' \
  http://127.0.0.1:8081/config
```

`/subjects` 仅用于偶发验收或运维排查（如抽样确认某表 Subject 存在），不要配进 Docker `healthcheck` 或 SLB 高频探针。

HTTPS / SLB 场景改用对外域名，并带上证书校验参数。

---



## 8. 高可用（2N+）

- 多台 ECS 使用**相同**的 `KAFKA_BOOTSTRAP`、安全协议、`_schemas` 相关配置；每台 `SR_HOST_NAME` 为本机可解析主机名。
- 元数据在 Kafka `_schemas`；实例相对无状态，前置 SLB（TCP/HTTPS）即可水平扩展。
- 客户端（Connect `*.schema.registry.url`）写 **SLB DNS**，禁止写死单台 ECS 私网 IP。
- 滚动升级：SLB 摘除 → `docker compose pull && up -d` → 健康检查通过 → 下一台。

---



## 9. 观测、备份与升级


| 项       | 建议                                                            |
| ------- | ------------------------------------------------------------- |
| 进程 / 容器 | `docker compose ps`、健康检查、云监控进程存活                              |
| HTTP    | 探活用 `/` 或 `/config` 非 5xx；SLB 同路径，勿用 `/subjects`              |
| JVM     | 堆与 GC；OOM 时查 `docker logs`                                    |
| 备份      | 定期 API 导出 subject/version；物理依赖 Kafka `_schemas` DR            |
| 升级      | 预发验证 → 改 `CP_VERSION` → 滚动 `pull` + `up -d`；保留旧镜像 tag 至回滚窗口结束。**仅升 Debezium MySQL 插件时不要改本 Registry**（见《[Kafka Connect Debezium 2.5 至 2.7 升级指导](./Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)》） |


密钥与口令：使用阿里云 KMS / 密钥管理或主机侧受控 `.env`（`640`），**禁止** 写入 Git 或世界可读文件。

---



## 10. 交付检查清单

- Docker / Compose 已安装；镜像版本锁定为 `CP_VERSION`
- `.env` 中 bootstrap、RF、兼容性与国内 CDC / Connect 约定一致
- 安全组最小化；8081 未对公网放开
- `curl /` 或 `/config` 返回 200；`_schemas` 为 Compact（若实例支持）；偶发抽查 `/subjects` 可见预期表 Subject
- 从 Connect 网段可注册与拉取 Schema
- 2N 时客户端指向 SLB；滚动升级演练通过
- 日志卷可写；磁盘与 5xx / 重启告警已接入

---



## 11. 参考

- 《[Confluent Schema Registry EC2 生产部署](./Confluent%20Schema%20Registry%20EC2%20生产部署.md)》（裸机配置语义、HTTPS/JKS）
- 《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](./Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- 《[Kafka Connect Debezium 2.5 至 2.7 升级指导](./Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)》（只升 Debezium 时不改本 Registry）
- 《[Confluent Schema Registry 兼容性策略详解](./Confluent%20Schema%20Registry%20兼容性策略详解.md)》
- [Schema Registry Configuration](https://docs.confluent.io/platform/current/schema-registry/installation/config.html)
- [Docker Image Configuration Reference](https://docs.confluent.io/platform/current/installation/docker/config-reference.html)

---

*文档版本：与 Confluent Platform 7.7.x 官方镜像、阿里云 Kafka 2.6.2/3.3.1 客户端兼容说明对齐；具体键名以所选镜像版本文档为准。*