# Kafka EC2 生产部署

本文档给出使用 KRaft（不部署 ZooKeeper）的生产向安装要点：目录与权限、集群元数据格式化、`server.properties`、systemd、网络端口、JVM 与运维检查项。

---

## 1. 架构与版本前提

| 项     | 建议                                                          |
| ------ | ------------------------------------------------------------- |
| OS     | Amazon Linux 2023                                             |
| JDK    | 17（Amazon Corretto）                                         |
| Kafka  | 例如 `kafka_2.13-3.9.0`；以官方发布为准                       |
| 元数据 | **KRaft only**：由 Controller Quorum 管理元数据，无 ZooKeeper |

### 角色与拓扑

- **组合节点**（`process.roles=broker,controller`）：每台同时跑 Broker 与 Controller，适合中小规模、控制 EC2 数量；生产常见至少 3 台（奇数 quorum，跨 AZ）。
- **分离节点**：独立 Controller 集群（仅 `controller`）+ Broker 集群（仅 `broker`），故障域与资源隔离更好；配置思路相同，仅 `process.roles` 与 `listeners` 拆分。

下文以 3 台组合节点为主示例；分离拓扑在文末简述。

---

## 2. 实例与磁盘

- **实例类型**：按吞吐与分区数选型；CPU、网络、磁盘 IOPS 需压测验证。
- **系统盘**：OS 与安装包；数据盘单独挂载（如 `gp3`），承载 `log.dirs`（日志与分区数据）。元数据可与数据同盘（组合目录）或单独 `metadata.log.dir`（大集群或对元数据 I/O 敏感时推荐独立卷）。
- **文件系统**：`ext4` 或 `xfs`；挂载选项按团队规范（如 `noatime`）。
- **多 AZ / 机架感知**：跨可用区部署时，每台 Broker 应配置 `broker.rack`，取值与故障域一一对应（AWS 上常用 AZ ID，可在控制台或 API 查询，如 `use1-az1`；若统一用区域名称如 `us-east-1a` 亦可，全集群需一致规则）。以便副本机架感知分散；不配置时副本可能挤在同一 AZ，削弱多 AZ 意义。
- **目录规划示例**：

```text
/opt/kafka                    # 安装目录
/var/lib/kafka/data           # log.dirs（分区日志）
/var/lib/kafka/metadata       # metadata.log.dir（可选，与 data 分离时创建）
/var/log/kafka                # 若脚本/重定向写文件日志
```

---

## 3. 安装包、系统用户与权限

```bash
sudo useradd -r -s /sbin/nologin -d /opt/kafka kafka
sudo mkdir -p /opt/kafka /var/lib/kafka/data /var/lib/kafka/metadata /var/log/kafka
# 将官方包解压到 /opt/kafka（内容在 kafka 根目录下，与 tar 包内结构一致）
sudo wget https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz
sudo tar -xzf kafka_2.13-3.9.0.tgz -C /opt/kafka --strip-components=1
sudo chown -R kafka:kafka /opt/kafka /var/lib/kafka /var/log/kafka
```

JDK：

```bash
sudo dnf install -y java-17-amazon-corretto-devel
```

---

## 4. 网络与安全组

- **端口**（示例与下文 `listeners` 一致）
  - **9092**：`PLAINTEXT`（或替换为 `SSL`）——客户端与副本流量。
  - **9093**：Controller 监听——仅集群节点之间互通，不对业务客户端开放。
- **安全组**：同一集群内节点互放 9092、9093（若使用 TLS，则对应端口与协议）；对应用子网仅开放其需要的 Broker 9092（或 SSL 端口）。
- `advertised.listeners`：**必须** 为客户端与其它 Broker 可解析、可达的内网 DNS 或稳定私网 IP；**禁止** 用 `127.0.0.1` 作为对外宣告。
- Controller 之间通过 `controller.quorum.voters` 中的 `host:port` 互通，主机名解析须在生产侧可靠（Private DNS 或 `/etc/hosts` 一致性方案）。

---

## 5. KRaft：`server.properties` 与元数据格式化

### 5.1 三节点组合模式示例（每台修改 `node.id` 与 `advertised.listeners`）

以节点 1 为例（`kafka-1.internal.example.com`，`node.id=1`）：

```ini
############################# KRaft #############################
process.roles=broker,controller
node.id=1

controller.quorum.voters=1@kafka-1.internal.example.com:9093,2@kafka-2.internal.example.com:9093,3@kafka-3.internal.example.com:9093
controller.listener.names=CONTROLLER

listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://kafka-1.internal.example.com:9092
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT

############################# Log #############################
log.dirs=/var/lib/kafka/data
metadata.log.dir=/var/lib/kafka/metadata

# 多 AZ：每台唯一，与实例所在 AZ（或机架）一致；单机架可省略
# broker.rack=use1-az1

############################# Broker 生产常用 #############################
num.network.threads=8
num.io.threads=16
# 套接字缓冲：适度加大可改善大吞吐下的网络表现，但解决不了「单条消息超过上限」类错误
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
# 单个 Socket 请求上限（含批量 Produce）；应 ≥ 客户端 max.request.size
socket.request.max.bytes=104857600

# Binlog/CDC 大字段场景：真正限制单条 Record 的是下面两项（默认约 5MB 会截断大行）
# replica.fetch.max.bytes 须 ≥ message.max.bytes，并宜略大以覆盖协议/批次开销，否则副本同步失败
message.max.bytes=5242880
replica.fetch.max.bytes=6291456

log.retention.hours=168
# 单条消息大小须小于 log.segment.bytes（默认 1GB 一般足够；若把 message.max.bytes 提到接近 1GB 需同步加大 segment）
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000

compression.type=producer

default.replication.factor=3
min.insync.replicas=2

# 内部 topic（offsets、事务日志等）在三 broker 集群上建议与 RF=3 对齐，避免默认过小
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2

unclean.leader.election.enable=false

auto.create.topics.enable=false
```

**关于 socket 缓冲 / `message.max.bytes` 等与 binlog / CDC 大消息**

| 参数                                                       | 与「消息太大发不出去/收不到」的关系                                                                                                                                          |
| ---------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `socket.send.buffer.bytes` / `socket.receive.buffer.bytes` | 主要是 TCP 读写缓冲，不是单条消息硬上限；略调大可改善吞吐，不能替代 `message.max.bytes` 等。                                                                                 |
| `socket.request.max.bytes`                                 | 限制整次请求（如一批 Produce）的最大字节数；单条很大或批次很大时需保证 ≥ Producer 的 `max.request.size`，否则请求直接被拒。                                                  |
| `log.retention.hours` / `log.retention.check.interval.ms`  | 只影响保留多久、多久检查一次，与单条消息能否写入无关。                                                                                                                       |
| `log.segment.bytes`                                        | 分段滚动大小；Kafka 要求单条消息小于 segment，常规 CDC 把 `message.max.bytes` 提到数 MB～数十 MB 时，默认 1GB segment 仍够用；若把单条上限提到接近 segment，需同步加大本项。 |

CDC 场景还**必须** 在 Broker 以外对齐上限，否则一端放大仍会失败：Producer（如 Debezium / `connect-distributed` 内嵌 Producer）配置 `max.request.size`；Consumer（如 Flink / Spark / 自研）配置 `fetch.max.bytes`、`max.partition.fetch.bytes`。Connect 常用 `producer.override.*` 写入 worker 或 connector 配置，与 Broker `message.max.bytes`、`replica.fetch.max.bytes` 一致或略小留余量。

`message.max.bytes` 与 `replica.fetch.max.bytes` 示例为 5MB / 6MB（单条上限 5MB，副本拉取略大留余量），请按表行最大宽度（含 `after` 整行 JSON、BLOB 等）再评估；过大单条会占用更多堆与网络缓冲，需在延迟、内存与失败重试之间折中。

节点 2：`node.id=2`，`advertised.listeners` 指向 `kafka-2...`；节点 3 同理。三台 `controller.quorum.voters` **必须** 完全一致。

### 5.2 生成集群 ID 并格式化存储（每个节点执行一次）

在任意一台生成 UUID（整个集群共用同一个）：

```bash
sudo -u kafka /opt/kafka/bin/kafka-storage.sh random-uuid
```

记下输出，例如 `xh6OwqZ9R...`（示例，勿照抄）。

在每一台上对应当前机器的 `server.properties` 执行格式化（仅全新集群、未写过数据的目录；误执行会毁数据）：

```bash
sudo -u kafka /opt/kafka/bin/kafka-storage.sh format -t <上一步的UUID> -c /opt/kafka/config/server.properties
```

格式化会初始化 `metadata.log.dir`（及 `log.dirs` 下元数据相关结构）。若未配置 `metadata.log.dir`，元数据落在 `log.dirs` 指定路径下，仍**须** 执行上述 `format`。

### 5.3 启动顺序

先在三台完成 format，再依次或并行 `systemctl start kafka`。Quorum 选举完成后集群即可对外服务。

---

## 6. systemd 托管

仅 Kafka 一个服务（无 ZooKeeper）。KRaft 也没有独立进程或单独 systemd 单元：元数据 Controller 与数据面 Broker 由 `kafka-server-start.sh` 拉起的同一个 JVM 按 `process.roles` 承担（组合模式为 `broker,controller` 同台；分离拓扑时仍是每台机器一个 kafka 进程，只是配置里角色不同）。因此生产上只需托管 `kafka.service`，无需再启「KRaft 服务」或第二套守护进程。

`/etc/systemd/system/kafka.service`：

```ini
[Unit]
Description=Apache Kafka (KRaft)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=kafka
Group=kafka
Environment="JAVA_HOME=/usr/lib/jvm/java-17-amazon-corretto"
Environment="KAFKA_HEAP_OPTS=-Xms6g -Xmx6g"
Environment="KAFKA_JVM_PERFORMANCE_OPTS=-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 -Djava.awt.headless=true"
ExecStart=/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties
ExecStop=/opt/kafka/bin/kafka-server-stop.sh
Restart=on-failure
RestartSec=10
LimitNOFILE=100000

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now kafka
sudo systemctl status kafka
```

若环境中 `network-online.target` 导致开机明显等待，可改为 `After=network.target`（与云厂商 / 运维规范二选一）。

---

## 7. JVM 与操作系统调优（摘要）

- `KAFKA_HEAP_OPTS`：一般为可用内存的一部分，为页缓存留足空间；过大易挤占 OS 缓存。
- **GC**：常用 G1；更大堆再评估版本支持的 GC 策略。升级 JDK 时请对照当前 Apache Kafka / 发行版运维建议复核 `KAFKA_JVM_PERFORMANCE_OPTS`，避免照搬旧版本中的过时开关（例如部分环境曾用的 `-XX:+ExplicitGCInvokesConcurrent` 在 G1 上可无必要）。
- `LimitNOFILE`：高连接场景在 systemd 或 `limits.d` 中调高。
- `vm.swappiness`：Broker 主机通常建议偏低，减少 swap 抖动（按变更流程执行）。
- **时间同步**：生产节点启用 `chrony`（或等价 NTP），保证集群间时间偏差可控；TLS 证书校验、日志与排障依赖正确时间。

---

## 8. 安全（生产必选项）

| 能力       | 说明                                                                                                                                                                                                    |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 传输加密   | `SSL` 仅 TLS；`SASL_SSL` 为 TLS + SASL 账号密码/票据，生产业务监听常用后者。                                                                                                                            |
| Controller | 9093 上 `CONTROLLER` 监听可与业务面分离；VPC 内可暂用 `PLAINTEXT`，强安全需按官方为 KRaft inter-controller 配置 SSL/SASL_SSL（与业务 `listeners` 类似，使用独立 `listener.security.protocol.map` 项）。 |
| 授权       | 配置 Authorizer（KRaft 推荐见 8.2）后使用 `kafka-acls.sh`；JMX、Admin 不对公网；凭据不落版本库。                                                                                                        |

以下为 业务面 `SASL_SSL` + 副本走同一监听、Controller 仍走内网 `CONTROLLER:PLAINTEXT` 的常见写法（与第 5 节 KRaft 端口模型一致）；证书与账号以你方 PKI / 账号流程为准。

### 8.0 启用 SASL_SSL（SCRAM）的推荐顺序

避免「已打开 Broker 间 SASL，但 SCRAM 用户尚未写入」导致集群不可用，建议固定顺序（可按组织窗口合并步骤）：

1. 集群先以 `PLAINTEXT`（或仅 SSL、无 SASL）跑通，并完成 `kafka-storage.sh format` 与首次启动。
2. 使用 `kafka-configs.sh` 为 broker 间认证用户（示例名 `broker`）及业务用户写入 SCRAM-SHA-512 密码（见 8.3）。
3. 再按 8.2 将 `listeners` / `inter.broker.listener.name` 等改为 `SASL_SSL`，补全 JAAS、Authorizer（8.2）与 `ssl.*`，滚动重启 Broker。
4. 客户端与 Connect 同步改 `client.properties` / override（8.7）。

已在线上且需从 PLAINTEXT 迁往 SASL 时，**务必** 在变更窗口内完成用户创建 → 配置切换 → 验证副本与消费，**勿** 在中途单独关闭旧监听，除非已确认全量客户端已切换（更稳妥做法是新增监听、双栈并行一段时间，见 8.4）。

### 8.1 TLS 证书（Broker）

- 使用组织 CA 签发 Broker 服务端证书，CN/SAN 须覆盖 `advertised.listeners` 里的主机名（及内网访问名）。
- 每台 Broker 准备 keystore（私钥 + 服务端证书链）与 truststore（信任签发 CA；若只做服务端校验客户端可仅用 CA 根）。
- 典型路径（示例）：`/etc/kafka/ssl/kafka.keystore.jks`、`/etc/kafka/ssl/kafka.truststore.jks`，权限 `kafka:kafka`、0600。

自签/实验可用 `keytool` 生成 JKS（生产替换为正式证书）：

```bash
# 示例：生成 keystore 与 CSR，再用企业 CA 签名后导入链（步骤按 PKI 规范执行）
keytool -keystore kafka.keystore.jks -alias localhost -validity 365 -genkey -keyalg RSA
```

### 8.2 Broker：`server.properties`（SASL_SSL + SCRAM-SHA-512 示例）

在保留第 5 节 KRaft、`log.dirs`、`message.max.bytes` 等配置的前提下，将对外与副本改为 `SASL_SSL`（`inter.broker.listener.name` 与业务使用同一监听名，以便副本也走 TLS+SASL）：

```ini
listeners=SASL_SSL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
advertised.listeners=SASL_SSL://kafka-1.internal.example.com:9092
listener.security.protocol.map=SASL_SSL:SASL_SSL,CONTROLLER:PLAINTEXT
inter.broker.listener.name=SASL_SSL
controller.listener.names=CONTROLLER

ssl.keystore.location=/etc/kafka/ssl/kafka.keystore.jks
ssl.keystore.password=<keystore密码>
ssl.key.password=<key密码>
ssl.truststore.location=/etc/kafka/ssl/kafka.truststore.jks
ssl.truststore.password=<truststore密码>
ssl.client.auth=none

sasl.enabled.mechanisms=SCRAM-SHA-512
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-512

# KRaft 下使用基于元数据的 ACL（具体类名以当前小版本官方文档为准）
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
```

若环境仍使用旧类名 `kafka.security.authorizer.AclAuthorizer`，**须** 以 Kafka 与同集群模式（KRaft）兼容性说明为准，优先采用官方为 KRaft 推荐的 StandardAuthorizer。

### 8.3 JAAS（Broker 身份 + SCRAM）

推荐把 JAAS 写在 `server.properties` 的 listener 前缀下（避免把密码打进全局 `KAFKA_OPTS` 日志）。`username` / `password` **必须** 与集群中已存在的 SCRAM 用户一致（该用户用于 Broker 之间以及本机作为服务端校验时的逻辑主体，与 `kafka-acls` 中的 principal 对应）。

```ini
listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
    username="broker" \
    password="<与 kafka-configs 写入的 SCRAM 密码一致>";
```

**SCRAM 用户创建**（在集群已能访问的管理端执行；首启若尚无 SASL，可先仅 SSL 或按组织规定的 bootstrap 窗口创建用户后再打开 SASL）：

```bash
/opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka-1.internal.example.com:9092 \
  --alter --add-config 'SCRAM-SHA-512=[password=强密码]' \
  --entity-type users --entity-name broker
```

业务用户同样用 `--entity-name <用户名>` 添加；再用 `kafka-acls.sh` 授予 `READ`/`WRITE`/`DESCRIBE` 等。

**可选**：使用独立 JAAS 文件 `/etc/kafka/kafka_server_jaas.conf`，在 systemd 中增加：

`Environment="KAFKA_OPTS=-Djava.security.auth.login.config=/etc/kafka/kafka_server_jaas.conf"`

文件内 `KafkaServer { ... }` 块与官方 [SASL 文档](https://kafka.apache.org/documentation/#security_sasl_config) 一致；与 `listener.name.*.sasl.jaas.config` 二选一即可，避免重复配置。

### 8.4 仅 TLS、不校验 SASL 的变体（`SSL`）

若暂时只要加密、不要 SASL：在 `listeners` / `advertised.listeners` / `listener.security.protocol.map` 中为业务面使用 `SSL`，删除 `sasl.*` 与 JAAS，并配置 `ssl.*`。

已有集群上从 `PLAINTEXT` / `SASL_SSL` 调整时，**不建议** 对配置文件做「全局字符串替换」后直接重载；更稳妥是新增一套 `SSL` 或 `SASL_SSL` 监听（可用不同端口）、逐步迁移客户端与副本相关配置，验证无误后再下线旧监听，并按官方 [Operations](https://kafka.apache.org/documentation/#operations) 中关于 Listeners / rolling restart 的说明执行。后续再叠加 SASL 时改为 `SASL_SSL` 并补全本节。

### 8.5 `PLAIN` 说明（不推荐默认用于生产）

`SASL_PLAINTEXT` / `SASL_SSL` + `PLAIN` 在密码哈希与防重放方面弱于 SCRAM；若仅在已隔离 VPC + 审计下使用，**须** 在 `listener.name.sasl_ssl.plain.sasl.jaas.config` 中配置 `PlainLoginModule` 的用户表，并仍依赖 TLS（即 `SASL_SSL`）保护信道。

### 8.6 systemd 与 SASL_SSL

若 JAAS 已全部写在 `server.properties`，无需改 `ExecStart`；仅需保证 kafka 用户可读 keystore/truststore 与配置文件。若使用 `KAFKA_OPTS` 指向 JAAS 文件，在 `[Service]` 中增加一行 `Environment=...` 即可（见 8.3）。

### 8.7 客户端 / Kafka Connect

客户端 `client.properties`（或 Connect `consumer.override.*` / `producer.override.*` / `admin.*`）需与 Broker 一致，例如：

```ini
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="app_user" \
  password="<应用密码>";

ssl.truststore.location=/path/to/client.truststore.jks
ssl.truststore.password=<密码>
# 若 Broker 校验客户端证书再打开：
# ssl.keystore.location=...
# ssl.keystore.password=...
```

`bootstrap.servers` 使用 `SASL_SSL` 监听的主机:9092；`ssl.endpoint.identification.algorithm=https`（默认）时，证书须匹配主机名。

### 8.8 参考

- [Kafka Security — SSL](https://kafka.apache.org/documentation/#security_ssl)
- [Kafka Security — SASL](https://kafka.apache.org/documentation/#security_sasl)

---

## 9. 监控与日志

- **指标**：JMX Exporter / 云监控；关注 Under-replicated partitions、OfflinePartitionsCount、Controller 状态、请求队列、磁盘与 GC。
- **日志**：集中路径 + logrotate 或等价策略；避免数据盘与仅日志盘同时打满无告警。
- **KRaft 相关**：关注 ActiveControllerCount、Controller 迁移、元数据应用延迟（名称以当前 Broker JMX / Prometheus 导出器为准）、Quorum 健康；与 ZK 模式下指标集合有差异， dashboards 需按 KRaft 校对。

---

## 10. 升级与变更

- **滚动重启**：逐台进行，确认副本与 ISR 正常后再下一台。
- **版本升级**：阅读 Release notes；跨大版本可能需中间版本。
- **破坏性变更**：`log.dirs`、`metadata.log.dir`、`node.id`、`controller.quorum.voters` 变更需评审与演练；勿对已有数据目录误执行 `kafka-storage.sh format`。
- **备份与灾备**：分区数据在 `log.dirs`；KRaft 集群元数据在 `metadata.log.dir`（或 `log.dirs` 内元数据）。EBS 卷定期快照、跨区域复制与恢复演练按 RPO/RTO 与变更流程执行；恢复后**须** 验证 ISR、高水位与元数据一致性。

---

## 11. 上线前检查清单（节选）

- 三台（或更多）`controller.quorum.voters` 一致且奇数
- 每台 `node.id` 唯一，与 voters 中 id 一致
- 已用同一 cluster UUID 完成 `kafka-storage.sh format`（新集群）
- `advertised.listeners` 与 9093 互通主机名在生产 DNS/解析下正确
- 安全组：9093 仅集群内；客户端仅访问业务监听
- 跨 AZ：`broker.rack` 已按故障域配置；`default.replication.factor` / `min.insync.replicas` 符合 RPO/RTO
- `offsets.topic.replication.factor`、`transaction.state.log.*` 等与集群规模、`min.insync.replicas` 一致
- 启用 ACL：`authorizer.class.name` 已配置且 `kafka-acls.sh` 策略已评审
- `unclean.leader.election.enable=false`（除非书面接受风险）
- `auto.create.topics.enable` 与团队规范一致
- 节点 NTP/chrony、systemd、`LimitNOFILE`、监控与告警已就绪

---

## 12. 分离 Controller 与 Broker（简述）

- **Controller 节点**：`process.roles=controller`，`listeners` 至少包含 CONTROLLER（如 `:9093`），不配对外 `PLAINTEXT` 业务端口亦可（按官方示例）。
- **Broker 节点**：`process.roles=broker`，`listeners` 以 9092（或 SSL）对外；不包含 Controller 对外选举端口时，仍**须** 在配置中指定 `controller.quorum.voters` 指向专用 Controller 集合。
- 具体键名与 listener 组合以当前 Kafka 小版本文档为准：[KRaft](https://kafka.apache.org/documentation/#kraft)。

---

## 13. 参考链接

- [Apache Kafka — KRaft](https://kafka.apache.org/documentation/#kraft)
- [Kafka Operations](https://kafka.apache.org/documentation/#operations)
- 若需 ZooKeeper 模式单独文档，请在仓库内检索；与本文 KRaft 流程不可混用同一套初始化步骤。

---

_文档版本：KRaft + Kafka 3.9 / AL2023 场景；具体参数以压测与组织规范为准。_
