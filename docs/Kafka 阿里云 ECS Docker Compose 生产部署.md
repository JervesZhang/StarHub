# Kafka 阿里云 ECS Docker Compose 生产部署

本文档描述在阿里云 ECS（Ubuntu 22.04.4 LTS）上，用 Docker Compose 部署 **KRaft**（不部署 ZooKeeper）Kafka 集群的生产要点：ECS 与云盘、目录与权限、`server.properties`、`compose` 编排、集群 ID 与元数据初始化、网络与安全组、CDC 大消息参数、SASL_SSL 与验收。配置语义与《[Kafka EC2 生产部署](./Kafka%20EC2%20生产部署.md)》对齐；部署形态为 **Apache Kafka 官方二进制镜像 + host 网络 + 挂载** `server.properties`（非 Confluent `cp-kafka` 环境变量注入）。下游 Connect / Schema Registry 见同系列 ECS 文档。

与国内 CDC 链路的关系：作为《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》阶段 A 的 **自建 Kafka** 选项；若使用阿里云消息队列 Kafka，可跳过本文，直接对接 Connect / Registry 文档中的接入点。

仓库根目录提供与线上一致的参考文件：`[server.properties](../server.properties)`、`[docker-compose.yml](../docker-compose.yml)`（节点 2 示例；部署时按节点改 `node.id` / `advertised.listeners` / `broker.rack`）。

---



## 1. 范围与前置


| 项   | 要求                                                                                           |
| --- | -------------------------------------------------------------------------------------------- |
| OS  | Ubuntu 22.04.4 LTS（阿里云 ECS 公共镜像）                                                             |
| 容器  | Docker Engine 24+、Docker Compose 插件 v2                                                       |
| 镜像  | ACR：`lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/kafka:3.9.0`（Apache Kafka 3.9.0） |
| 元数据 | **KRaft only**：`process.roles=broker,controller`，无 ZooKeeper                                 |
| 拓扑  | 生产至少 **3 台 ECS**（奇数 Controller Quorum），跨可用区部署                                                |
| 网络  | `network_mode: host`；三台 ECS 同 VPC；9092 / 9093 内网互通；客户端仅访问 9092                               |
| 配置  | 宿主机 `/opt/kafka/config/server.properties` 只读挂载进容器；**不以** `KAFKA_`* 环境变量覆盖 Broker 参数          |




### 1.1 角色与拓扑

- **组合节点**（下文主示例）：每台 ECS 同时承担 Broker 与 Controller（`broker,controller`），适合控制 ECS 数量、与国内三节点常见规模一致。
- **分离节点**：独立 Controller 集群 + Broker 集群，故障域更好；仅改 `process.roles` 与 `listeners`，初始化与 Compose 思路相同。



### 1.2 与其它文档的关系

- **裸机对照**：《[Kafka EC2 生产部署](./Kafka%20EC2%20生产部署.md)》
- **Schema Registry**：《[Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署](./Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- **Connect**：《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](./Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- **国内全链路**：《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》

---



## 2. ECS、云盘与安全组



### 2.1 规格建议

- **单 Broker 起步**：8 vCPU / 32 GiB（堆 `6g`，与 Compose `mem_limit` 规划见第 7、8.1 节；余量留给 OS 页缓存）；分区数、吞吐压测后再调。
- **三节点**：3 台同规格 ECS，分布至少 2 个可用区（推荐 3 AZ 各 1 台）。
- **系统盘**：≥ 40 GiB，仅 OS 与 Docker；**数据盘**单独挂载 ESSD（如 PL1/PL2），承载分区日志与元数据（示例按 **1TB** 规划保留策略）。
- **文件系统**：`ext4` 或 `xfs`；挂载选项按团队规范（如 `noatime`）。

云盘挂载示例（设备名以控制台为准）：

```bash
sudo mkfs.ext4 /dev/vdb
sudo mkdir -p /data/kafka
echo '/dev/vdb /data/kafka ext4 defaults,noatime 0 2' | sudo tee -a /etc/fstab
sudo mount -a
```



### 2.2 多可用区与机架感知

跨 AZ 时，每台 Broker 配置唯一 `broker.rack`，与实例所在可用区一一对应（全集群规则须一致），例如：

- `cn-shenzhen-e` / `cn-shenzhen-f` / `cn-shenzhen-g`（当前节点 2 示例为 `cn-shenzhen-f`）
- 或阿里云可用区 ID（控制台可查）

以便副本按机架分散；不配置时副本可能挤在同一 AZ。

### 2.3 安全组（最小化）


| 方向  | 端口   | 来源 / 目的                              |
| --- | ---- | ------------------------------------ |
| 入站  | 9092 | Connect / Registry / 应用子网、同集群 Broker |
| 入站  | 9093 | **仅** 同集群 Kafka ECS（Controller 互通）   |
| 入站  | 22   | 仅跳板机                                 |
| 出站  | 全部   | 按最小化原则（NTP、镜像拉取等）                    |


**禁止** 公网暴露 9092 / 9093。`advertised.listeners` **必须** 为客户端与其它 Broker 可达的稳定私网 IP（或内网 DNS）；**禁止** 使用 `127.0.0.1` 作为对外宣告。

当前生产示例使用私网 IP（三台一致写入 `controller.quorum.voters`）：


| node.id | 私网 IP         | advertised.listeners           |
| ------- | ------------- | ------------------------------ |
| 1       | `172.17.23.2` | `PLAINTEXT://172.17.23.2:9092` |
| 2       | `172.17.23.3` | `PLAINTEXT://172.17.23.3:9092` |
| 3       | `172.17.23.4` | `PLAINTEXT://172.17.23.4:9092` |


`controller.quorum.voters`：

```text
1@172.17.23.2:9093,2@172.17.23.3:9093,3@172.17.23.4:9093
```

若改用内网域名，须保证 PrivateZone 或三台一致的 `/etc/hosts` 可解析，且 voters / advertised 同步替换。

---



## 3. 安装 Docker

与 Schema Registry 文档 [第 3 节](./Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md#3-安装-dockerubuntu-22044) 相同（Ubuntu 22.04.4 + Docker CE + Compose 插件）。三台 ECS 共用同一套安装步骤。

```bash
docker compose version
```

镜像从 VPC 内 ACR 拉取（`lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com`）；ECS 须能访问该 Registry（同地域 VPC 或已配置免密拉取）。

---



## 4. 目录布局

每台 ECS 执行（路径与云盘挂载一致）：

```bash
sudo mkdir -p /opt/kafka/{compose,config} \
  /data/kafka/{data,metadata,logs}

KAFKA_IMAGE=lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/kafka:3.9.0
docker pull "${KAFKA_IMAGE}"

# 不硬编码 1000；读取当前镜像实际运行用户的 UID/GID
KAFKA_UID=$(docker run --rm --entrypoint /bin/sh "${KAFKA_IMAGE}" -c 'id -u')
KAFKA_GID=$(docker run --rm --entrypoint /bin/sh "${KAFKA_IMAGE}" -c 'id -g')
echo "kafka uid=${KAFKA_UID}, gid=${KAFKA_GID}"

# ecs-user 通过 docker 组管理 Compose；Kafka 容器只需读取 config
sudo chown root:root /opt/kafka
sudo chmod 751 /opt/kafka
sudo chown root:docker /opt/kafka/compose
sudo chmod 750 /opt/kafka/compose
sudo chown root:"${KAFKA_GID}" /opt/kafka/config
sudo chmod 750 /opt/kafka/config

# 数据目录由镜像内 Kafka 用户读写
sudo chown -R "${KAFKA_UID}:${KAFKA_GID}" /data/kafka
sudo chmod 750 /data/kafka /data/kafka/data /data/kafka/metadata /data/kafka/logs
```


| 路径                                    | 用途                                      |
| ------------------------------------- | --------------------------------------- |
| `/opt/kafka/compose/`                 | `docker-compose.yml`                    |
| `/opt/kafka/config/server.properties` | Broker / Controller 配置（只读挂载）            |
| `/data/kafka/data/`                   | 分区日志（`log.dirs`）                        |
| `/data/kafka/metadata/`               | KRaft 元数据（`metadata.log.dir`，与 data 分离） |
| `/data/kafka/logs/`                   | 容器内 `/opt/kafka/logs`（Kafka 进程日志）       |


容器内路径与宿主机数据路径一致（`/data/kafka/data`、`/data/kafka/metadata`），避免再映射到 `/var/lib/kafka/...`。

---



## 5. `server.properties`（按节点）

三节点**生产配置**中仅改 `node.id`、`advertised.listeners`、`broker.rack`；`controller.quorum.voters` 与 Topic / CDC 参数全集群相同。单节点测试配置见 **5.1**，不要把三节点的副本参数直接用于单节点。

以下为 **节点 1** 的线上示例（与仓库文件一致）：

```properties
# ─── KRaft 模式 ────────────────────────────────────────────
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@172.17.23.2:9093,2@172.17.23.3:9093,3@172.17.23.4:9093
controller.listener.names=CONTROLLER

# ─── 监听器 ────────────────────────────────────────────────
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://172.17.23.2:9092
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT

# ─── 存储 ─────────────────────────────────────────────────
log.dirs=/data/kafka/data
metadata.log.dir=/data/kafka/metadata

broker.rack=cn-shenzhen-f

# ─── Topic 默认参数 ────────────────────────────────────────
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2

# ─── 日志保留（7天，适配 1TB 磁盘）──────────────────────────
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000

# ─── 性能调优 ─────────────────────────────────────────────
num.network.threads=8
num.io.threads=16
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600

message.max.bytes=5242880
replica.fetch.max.bytes=6291456

compression.type=producer

unclean.leader.election.enable=false

auto.create.topics.enable=false
```

节点差异速查：


| 项                      | 节点 1                           | 节点 2                           | 节点 3                           |
| ---------------------- | ------------------------------ | ------------------------------ | ------------------------------ |
| `node.id`              | `1`                            | `2`                            | `3`                            |
| `advertised.listeners` | `PLAINTEXT://172.17.23.2:9092` | `PLAINTEXT://172.17.23.3:9092` | `PLAINTEXT://172.17.23.4:9092` |
| `broker.rack`          | `cn-shenzhen-f`（示例）            | 本机 AZ                          | 本机 AZ                          |


权限：`sudo chmod 640 /opt/kafka/config/server.properties`，属主 `root:docker`（或保证容器内进程可读）。**勿** 将含密码的配置提交 Git。

---



## 6. 集群 ID 与存储格式化

Apache Kafka 镜像**不会**因环境变量自动 `format`；须在空数据目录上手动执行一次（与 EC2 文档一致）。

在**任意一台**（或运维机）生成全集群共用的 Cluster ID：

```bash
KAFKA_IMAGE=lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/kafka:3.9.0

docker run --rm ${KAFKA_IMAGE} \
  /opt/kafka/bin/kafka-storage.sh random-uuid
```

记下输出，例如 `xh6OwqZ9R...`（示例，勿照抄）。

**每台**在首次启动前格式化（`server.properties` 已就位，且 `/data/kafka/data`、`/data/kafka/metadata` 为空）。格式化前重新取得镜像 UID/GID，并验证配置可读、数据目录可写：

```bash
(
set -euo pipefail

KAFKA_IMAGE=lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/kafka:3.9.0
CLUSTER_ID='<上一步的UUID>'

KAFKA_UID=$(docker run --rm --entrypoint /bin/sh "${KAFKA_IMAGE}" -c 'id -u')
KAFKA_GID=$(docker run --rm --entrypoint /bin/sh "${KAFKA_IMAGE}" -c 'id -g')

sudo chown root:"${KAFKA_GID}" /opt/kafka/config /opt/kafka/config/server.properties
sudo chmod 750 /opt/kafka/config
sudo chmod 640 /opt/kafka/config/server.properties
sudo chown -R "${KAFKA_UID}:${KAFKA_GID}" /data/kafka/data /data/kafka/metadata
sudo chmod 750 /data/kafka/data /data/kafka/metadata

sudo docker run --rm \
  --entrypoint /bin/sh \
  -v /opt/kafka/config/server.properties:/opt/kafka/config/server.properties:ro \
  -v /data/kafka/data:/data/kafka/data \
  -v /data/kafka/metadata:/data/kafka/metadata \
  "${KAFKA_IMAGE}" \
  -c 'test -r /opt/kafka/config/server.properties && test -w /data/kafka/data && test -w /data/kafka/metadata'

sudo docker run --rm \
  -v /opt/kafka/config/server.properties:/opt/kafka/config/server.properties:ro \
  -v /data/kafka/data:/data/kafka/data \
  -v /data/kafka/metadata:/data/kafka/metadata \
  "${KAFKA_IMAGE}" \
  /opt/kafka/bin/kafka-storage.sh format -t "${CLUSTER_ID}" \
  -c /opt/kafka/config/server.properties
)
```

- 三台使用**同一个** `CLUSTER_ID`；每台 `node.id` 与 voters 中 id 对应。
- **仅** 全新集群、空数据目录执行；误删数据卷后改 ID 或重复 format 会导致元数据不一致 / 数据损坏。
- 格式化后再 `docker compose up`。

若报 `java.nio.file.AccessDeniedException: /opt/kafka/config/server.properties`，说明容器用户没有读取该 bind mount 文件的 Unix 权限。先执行上面的 `KAFKA_GID`、`chown`、`chmod` 和 `test -r` 预检，不要通过 `--user root` 或 `chmod 777` 绕过；Compose 正式启动时仍会以镜像默认 Kafka 用户运行。

---



## 7. Compose 编排



### 7.1 `/opt/kafka/compose/docker-compose.yml`

三台文件相同；节点差异只在 `server.properties`

```yaml
services:
  kafka:
    image: lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/kafka:3.9.0
    container_name: kafka
    network_mode: host
    restart: unless-stopped
    entrypoint: ["/opt/kafka/bin/kafka-server-start.sh"]
    command: ["/opt/kafka/config/server.properties"]
    environment:
      KAFKA_HEAP_OPTS: "-Xms6g -Xmx6g"
      KAFKA_JVM_PERFORMANCE_OPTS: "-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 -Djava.awt.headless=true"
    volumes:
      - /opt/kafka/config/server.properties:/opt/kafka/config/server.properties:ro
      - /data/kafka/data:/data/kafka/data
      - /data/kafka/metadata:/data/kafka/metadata
      - /data/kafka/logs:/opt/kafka/logs
    mem_limit: 6g
    memswap_limit: 6g   # 与 mem_limit 相同 → 禁止容器使用 swap（Kafka GC 对 swap 极敏感）
    ulimits:
      nofile:
        soft: 100000
        hard: 100000
    logging:
      driver: json-file
      options:
        max-size: "200m"
        max-file: "5"
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 > /dev/null 2>&1"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
```

**说明**：

- `network_mode: host`：容器直接使用宿主机网络栈，监听本机 9092 / 9093；无需 `ports:` 映射。`advertised.listeners` 使用宿主机私网 IP。
- **配置来源**：`entrypoint` + `command` 显式启动 `kafka-server-start.sh`，只读挂载 `server.properties`；堆与 GC 仅通过 `KAFKA_HEAP_OPTS` / `KAFKA_JVM_PERFORMANCE_OPTS` 注入。
- `mem_limit` **=** `memswap_limit`：禁止容器 swap；取值须 **小于整机内存**，为宿主机 OS 页缓存留余量（页缓存无单独配置项，见 **8.1**）。生产起步示例为堆 `6g` + `mem_limit: 6g`（整机建议 ≥ 32 GiB）；4C16G 轻量场景改为堆 `4g` + `mem_limit: 6g`，使约 8G 留作页缓存。
- 三台 `controller.quorum.voters` **必须** 完全一致；每台 `node.id` 唯一且与 voters 中 id 对应。



### 7.2 启动顺序与验收

1. 三台均完成目录、`server.properties`、`docker-compose.yml`、存储 format。
2. 先并行或短间隔启动三台（Quorum 需多数节点在线）：

```bash
cd /opt/kafka/compose
sudo docker compose pull
sudo docker compose up -d
sudo docker compose ps
sudo docker compose logs -f --tail=200
```

1. 在任意一台验证：

```bash
docker exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server 172.17.23.2:9092
docker exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server 172.17.23.2:9092 describe --status
```

期望：Quorum 有 Active Controller；三台均为 `broker,controller` 角色在线。

可选 systemd 包装：

```ini
# /etc/systemd/system/kafka-compose.service
[Unit]
Description=Kafka KRaft (Docker Compose)
Requires=docker.service
After=docker.service network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/opt/kafka/compose
ExecStart=/usr/bin/docker compose up -d
ExecStop=/usr/bin/docker compose down
TimeoutStartSec=180

[Install]
WantedBy=multi-user.target
```

---



## 8. JVM 与操作系统调优



### 8.1 内存与 OS 页缓存规划

Kafka Broker **读盘性能主要依赖 Linux OS 页缓存**（`Cached`），而非把堆做大。堆只服务请求处理、元数据与部分网络缓冲；分区日志热数据应尽量留在宿主机剩余内存中。

> **页缓存不是一项可填写的配置。** 没有 `page_cache=8g`、也没有 Kafka / Compose 参数去“开通 8G 页缓存”。内核会把宿主机上**尚未被进程占用的空闲内存**自动用作磁盘页缓存。表中「预期页缓存余量 ~8G」只是 **16G 机型在按表约束堆与 `mem_limit` 之后，算出来大约还能剩多少给内核**，用 `free -h` 的 `buff/cache` / `available` 观察，而不是去配一个 8G 开关。

**如何“得到”约 8G 页缓存（4C16G 示例，算术预留）**

```text
整机 16G
  − 容器 mem_limit 6G          ← Compose 显式配置（内含堆 4G + 堆外）
  − OS / Docker / 其它 ≈ 1.5～2G
  ≈ 剩余 8G+                   ← 内核自动拿去当页缓存（无需也不应再写死）
```

对应 **唯一需要改的配置** 在 `docker-compose.yml`（见第 7 节），例如轻量 16G：

```yaml
environment:
  KAFKA_HEAP_OPTS: "-Xms4g -Xmx4g"   # 只配堆；不要配成接近整机内存
mem_limit: 6g                        # 容器上限；故意小于 16G，把余量留给宿主机
memswap_limit: 6g
```

| 规格（单 Broker 示例） | 堆 `KAFKA_HEAP_OPTS`（Compose） | 容器 `mem_limit` / `memswap_limit` | 预期页缓存余量（推算，非配置项） |
| --- | --- | --- | --- |
| 8 vCPU / 32 GiB（生产起步，见 2.1） | `-Xms6g -Xmx6g` | `6g`（堆外吃紧时改为 `8g`） | ≥ 20 GiB（OS + Docker 后） |
| 4 vCPU / 16 GiB（轻量 / 联调） | `-Xms4g -Xmx4g` | `6g` | ≈ 8 GiB |

要点：

- **用缩小堆 / `mem_limit` 来“留”页缓存**，而不是新增页缓存配置；堆越大、容器限得越满，页缓存越少。
- **页缓存在宿主机侧**：`mem_limit` 限制容器；容器外的宿主机空闲内存即页缓存来源（磁盘 IO 走宿主机缓存）。
- **禁止挤占**：同机再跑重内存服务、盲目加大堆、依赖 swap。
- **8.2 的 sysctl / THP**：只改善换出与脏页行为，**不会**把页缓存固定成 8G。


### 8.2 OS 页缓存相关设置步骤（每台 Broker ECS）

在 **启动 Kafka 容器前** 于宿主机执行；三台保持一致。

**1）确认 / 关闭 swap（避免 GC 与页缓存被换出）**

```bash
free -h
swapon --show
# 若存在 swap，按变更窗口关闭（示例；设备名以实际为准）
# sudo swapoff -a
# 并注释 /etc/fstab 中 swap 行后再次 mount -a 校验
```

**2）写入 sysctl（降低换出倾向，兼顾脏页回写）**

```bash
sudo tee /etc/sysctl.d/99-kafka-pagecache.conf <<'EOF'
# 尽量不换出匿名页，保护堆与页缓存命中
vm.swappiness = 1
# 脏页回写：避免瞬时刷盘拖垮吞吐（可按盘性能微调）
vm.dirty_ratio = 80
vm.dirty_background_ratio = 5
vm.dirty_expire_centisecs = 12000
vm.dirty_writeback_centisecs = 500
# 过期 inode/dentry 回收略积极，利于长期运行后的缓存结构
vm.vfs_cache_pressure = 50
EOF

sudo sysctl --system
# 或仅加载本文件：
# sudo sysctl -p /etc/sysctl.d/99-kafka-pagecache.conf
```

**3）关闭 Transparent Huge Pages（降低延迟抖动；重启后仍生效）**

```bash
# 当前生效
echo never | sudo tee /sys/kernel/mm/transparent_hugepage/enabled
echo never | sudo tee /sys/kernel/mm/transparent_hugepage/defrag

# 开机持久化（Ubuntu 22.04）
sudo tee /etc/systemd/system/disable-thp.service <<'EOF'
[Unit]
Description=Disable Transparent Huge Pages (Kafka)
After=multi-user.target

[Service]
Type=oneshot
ExecStart=/bin/sh -c 'echo never > /sys/kernel/mm/transparent_hugepage/enabled && echo never > /sys/kernel/mm/transparent_hugepage/defrag'

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now disable-thp.service
cat /sys/kernel/mm/transparent_hugepage/enabled   # 期望含 [never]
```

**4）验收：确认“余量”已被内核用作页缓存（不是去查某个 8G 配置）**

```bash
free -h
# 期望：used（含容器）明显小于整机；buff/cache 或 available 随读写升高
# 16G + mem_limit 6g 时：启动后 available / buff/cache 合计量级应接近「整机 − 容器 − OS」
grep -E '^(Cached|Buffers|MemAvailable|SwapTotal):' /proc/meminfo
```

业务压测或 CDC 跑稳后：若 `Cached` 长期接近 0 且磁盘 `util` 高，说明余量被挤光——优先 **升配内存** 或 **减小堆 / mem_limit**，而不是寻找“加大页缓存”的配置项。


### 8.3 JVM、ulimit 与时间同步

- **堆**：生产起步 `KAFKA_HEAP_OPTS=-Xms6g -Xmx6g`，与第 7 节 `mem_limit` 规划对齐；为页缓存预留宿主机剩余内存（建议整机 ≥ 32 GiB）。
- **GC**：`KAFKA_JVM_PERFORMANCE_OPTS` 使用 G1（与 EC2 文档 systemd 单元一致）。
- `ulimits.nofile`：Compose 中为 `100000`；高连接场景确认宿主机 `limits.conf` 一致。
- **禁止容器 swap**：`memswap_limit` 与 `mem_limit` 相同。
- **时间同步**：启用 `chrony`（或 systemd-timesyncd），保证集群时间偏差可控。

---



## 9. 安全（生产必选项）

当前交付示例为 VPC 内 `PLAINTEXT`。生产加固时启用 SASL_SSL / ACL，顺序与 EC2 文档 [第 8 节](./Kafka%20EC2%20生产部署.md#8-安全生产必选项) 相同：先 PLAINTEXT 跑通 → 写入 SCRAM 用户 → 改 `listeners` / JAAS → 滚动重启 → 客户端与 Connect 同步。


| 能力   | 说明                                                                                                               |
| ---- | ---------------------------------------------------------------------------------------------------------------- |
| 传输加密 | 业务监听 `SASL_SSL`（SCRAM-SHA-512）或 `SSL`；Controller 9093 可与业务面分离，VPC 内可暂用 `PLAINTEXT`，强安全需为 inter-controller 配置 TLS |
| 授权   | KRaft 推荐 `org.apache.kafka.metadata.authorizer.StandardAuthorizer`；启用后使用 `kafka-acls.sh`                         |
| 凭据   | JKS / SCRAM 密码不落 Git；挂载 `/opt/kafka/config/ssl` 或 `/data/kafka/secrets`                                          |


在 `server.properties` 中调整监听器（节点 2 示例）：

```properties
listeners=SASL_SSL://:9092,CONTROLLER://:9093
advertised.listeners=SASL_SSL://172.17.23.3:9092
listener.security.protocol.map=CONTROLLER:PLAINTEXT,SASL_SSL:SASL_SSL
inter.broker.listener.name=SASL_SSL
sasl.enabled.mechanisms=SCRAM-SHA-512
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-512
listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="broker" password="REPLACE_ME";
ssl.keystore.location=/etc/kafka/secrets/kafka.keystore.jks
ssl.keystore.password=REPLACE_ME
ssl.key.password=REPLACE_ME
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
ssl.truststore.password=REPLACE_ME
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
```

Compose 追加只读证书卷：

```yaml
    volumes:
      - /opt/kafka/config/server.properties:/opt/kafka/config/server.properties:ro
      - /data/kafka/data:/data/kafka/data
      - /data/kafka/metadata:/data/kafka/metadata
      - /data/kafka/logs:/opt/kafka/logs
      - /opt/kafka/config/ssl:/etc/kafka/secrets:ro
```

SCRAM 用户创建（集群可访问后，在一台 Broker 容器内；PLAINTEXT 阶段先创建再切 SASL）：

```bash
docker exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server 172.17.23.2:9092 \
  --alter --add-config 'SCRAM-SHA-512=[password=强密码]' \
  --entity-type users --entity-name broker
```

Connect / Registry 侧 SASL 配置见各自 ECS 文档；`bootstrap.servers` 改为对应私网地址与协议。

---



## 10. Topic 治理与 CDC 对齐

生产**建议**显式创建业务 Topic 与 Connect 内部 Topic（`auto.create.topics.enable=false`，与 Connect ECS 文档第 5 节一致）。Bootstrap 指向本集群：

```bash
BOOTSTRAP="172.17.23.2:9092,172.17.23.3:9092,172.17.23.4:9092"
RF=3

docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic connect-configs --partitions 1 --replication-factor $RF \
  --config cleanup.policy=compact
# connect-offsets、connect-status、debezium-signals 等同 Connect 文档
```

**大消息对齐**（与 EC2 文档 5.1 节表一致；Broker 侧已在 `server.properties` 固定）：


| 组件                  | 参数                                                                                                 |
| ------------------- | -------------------------------------------------------------------------------------------------- |
| Broker              | `message.max.bytes=5242880`、`replica.fetch.max.bytes=6291456`、`socket.request.max.bytes=104857600` |
| Connect             | `CONNECT_PRODUCER_MAX_REQUEST_SIZE`、`CONNECT_CONSUMER_*`                                           |
| Producer / Consumer | `max.request.size`、`fetch.max.bytes`、`max.partition.fetch.bytes`                                   |


---



## 11. 高可用、监控与备份



### 11.1 高可用

- 三节点 Quorum：允许 1 台 ECS 故障仍选主；`min.insync.replicas=2` 与 `default.replication.factor=3` 配套。
- **滚动重启**：逐台 `docker compose up -d`（或 `restart`），每台确认 ISR / Under-replicated partitions 恢复后再下一台。
- **禁止** 对已有数据目录更换 Cluster ID 或再次执行 `kafka-storage.sh format`。



### 11.2 监控


| 观测项   | 手段                                                                              |
| ----- | ------------------------------------------------------------------------------- |
| 容器存活  | `docker compose ps`、健康检查、云监控                                                    |
| 副本    | JMX Exporter / 自建 Prometheus；Under-replicated partitions、OfflinePartitionsCount |
| KRaft | ActiveControllerCount、Quorum 状态（`kafka-metadata-quorum.sh describe`）            |
| 磁盘    | 云盘使用率告警；`/data/kafka` 与系统盘分离                                                    |
| 日志    | `docker compose logs`、`/data/kafka/logs`、SLS 采集                                 |




### 11.3 备份

- **云盘快照**：对挂载 `/data/kafka` 的 ESSD 按 RPO 定期快照；跨地域复制与恢复演练按变更流程执行。
- 恢复后**须**验证 ISR、高水位与 KRaft 元数据一致性；必要时对照 EC2 文档灾备章节做一致性检查。

---



## 12. 升级与变更

1. 预发用同版本 Connect / Registry 对接验证。
2. 改镜像 tag（如 `kafka:3.9.x`）→ 三台滚动 `pull` + `up -d`；阅读 [Apache Kafka Release Notes](https://kafka.apache.org/downloads)，跨大版本可能需中间版本。
3. 保留旧镜像 tag 至回滚窗口结束。
4. 变更 `controller.quorum.voters`、`node.id`、数据目录路径须评审与演练。

---



## 13. 分离 Controller 与 Broker（简述）

- **Controller 节点**：`process.roles=controller`，`listeners` 至少包含 `CONTROLLER://:9093`。
- **Broker 节点**：`process.roles=broker`，对外 `PLAINTEXT` / `SASL_SSL`；仍须配置相同的 `controller.quorum.voters` 指向 Controller 集合。
- 具体 listener 组合以当前 Kafka 小版本文档为准：[KRaft](https://kafka.apache.org/documentation/#kraft)。

---



## 14. 交付检查清单

- Docker / Compose 已安装；镜像为 ACR `kafka:3.9.0`，与联调/生产约定一致
- 三台 `controller.quorum.voters` 一致且为奇数；`node.id` 唯一
- 全集群共用同一 Cluster ID；数据目录为空且仅 `format` 一次
- `server.properties` 已按镜像内 Kafka 实际 GID 设置为 `root:<KAFKA_GID>`、`640`，且容器内 `test -r` 通过
- data / metadata / logs 已按镜像内 Kafka 实际 UID/GID 授权，未硬编码假定为 `1000:1000`
- `advertised.listeners`、voters 中私网 IP（或 DNS）可达；`network_mode: host`
- 安全组：9093 仅集群内；9092 仅业务网段
- 跨 AZ：`broker.rack` 已配置；RF / min ISR / offsets / transaction 内部 Topic 参数一致
- CDC 大消息：Broker 与 Connect `CONNECT_PRODUCER_*` 已对齐
- `auto.create.topics.enable=false`；Connect 内部 Topic 已显式创建
- 堆 / `mem_limit` / `memswap_limit` 按 8.1 对齐（生产起步多为堆 6g）；nofile=100000
- 宿主机已执行 8.2：`vm.swappiness=1`、脏页参数、THP=`never`；swap 已关或未使用；`free -h` 可见页缓存余量
- chrony、磁盘告警、Quorum / ISR 监控已接入
- 从 Connect 网段可 `kafka-broker-api-versions`；Registry / Connect bootstrap 已指向本集群

---



## 15. 参考

- 《[Kafka EC2 生产部署](./Kafka%20EC2%20生产部署.md)》
- 《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](./Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- 《[Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署](./Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- [Apache Kafka — KRaft](https://kafka.apache.org/documentation/#kraft)
- [Apache Kafka 3.9.0](https://kafka.apache.org/39/documentation.html)

---

*文档版本：KRaft + Apache Kafka 3.9.0（ACR* `rootdata/kafka`*）、host 网络、挂载* `server.properties`*、Ubuntu 22.04.4 阿里云 ECS；具体参数以压测与组织规范为准。*
