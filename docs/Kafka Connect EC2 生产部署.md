# Kafka Connect EC2 生产部署

> **版本边界**　下文 2.5.4 为存量 EC2 示例。2.7.4 新基线及已有集群切换见[升级指导](./Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)。新装 Source 种子使用 no_data，按实际插件版本核对。

本文档给出 Amazon Linux 2023 上可落地的生产级安装、systemd 托管、权限与目录、插件安装、内部 Topic、JVM、网络与安全、观测与变更规范。使用 Debezium MySQL 时 MySQL 源端条件见第 1.1 节；插件目录、`plugin.path` 与三类插件落盘见第 2、3、5 节。连接器具体 JSON、Debezium 参数与端到端 CDC 链路以《MySQL CDC 全链路生产实践》为准；发行包自官方渠道获取。

---

## 1. 范围与前置


| 项     | 要求                                                                                |
| ----- | --------------------------------------------------------------------------------- |
| OS    | Amazon Linux 2023                                                                 |
| JDK   | 17（与 Kafka 安装一致）                                                                  |
| Kafka | 已安装，示例 `/opt/kafka`（如 `kafka_2.13-3.9.0`）                                         |
| 网络    | Worker 可达 Kafka `bootstrap.servers`、MySQL（如 3306）；若用 Schema Registry 则可达其 HTTP 端口 |
| 身份    | 生产建议专用系统用户运行 Connect，**禁止** 长期用 root 或共享个人账号                                      |


### 1.1 MySQL 源端前置（使用 Debezium MySQL 时必读）

在 Worker 与插件就绪前，源库**必须** 满足以下条件（否则连接器无法稳定读取 binlog 或做快照）。

**Binlog 与实例参数**（以实际参数名与版本文档为准）：

- `log_bin=ON`
- `binlog_format=ROW`
- 建议 `binlog_row_image=FULL`（便于 UPDATE/DELETE 下游处理）

**CDC 账号**（示例；生产请按最小权限与网络来源收紧，密码走密钥系统）：

```sql
CREATE USER 'cdc_user'@'%' IDENTIFIED BY 'REPLACE_WITH_SECRET';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc_user'@'%';
FLUSH PRIVILEGES;
```

**版本与云厂商**：具体权限名、是否需额外 `LOCK TABLES` 等以当前 MySQL 小版本及 [Debezium MySQL 连接器官方文档](https://debezium.io/documentation/reference/stable/connectors/mysql.html#setting-up-mysql) 为准；与 DBA 评审时请附带本文与官方对照表。Amazon RDS for MySQL 等托管实例还须满足参数组（binlog、保留策略等）与厂商对复制账号的约束。

**唯一性**：

- MySQL `server_id` 在复制拓扑内**必须** 唯一。
- 连接器配置中的 `database.server.id` 为 Debezium 使用的逻辑复制 ID，须与拓扑内其它 Debezium 实例及其它复制用途的 ID 不冲突。

---

**与其它文档的关系**（本文已覆盖 Connect Worker 从目录到插件、内部 Topic、托管与安全的闭环；不依赖其它 Kafka Connect 入门稿）：

- **连接器 JSON、Debezium / Avro / S3 参数与全链路排障**：《[MySQL CDC 全链路生产实践](https://hapa8fkuicz.feishu.cn/wiki/XwTwweeo3iCmHMkZhJecSUVdnGJ)》。
- Kafka **Broker / KRaft 或 ZK** 生产部署：《[Kafka-on-EC2-生产部署](https://hapa8fkuicz.feishu.cn/wiki/Wsd3wjbNhi4ie1k4f2VcHsUjnOb)》。
- **Schema Registry** 生产安装与 TLS：《[Confluent Schema Registry EC2 生产部署](https://hapa8fkuicz.feishu.cn/wiki/GbWhwHsb1i8xNekFgUkc2PZgn2n)》；版本号与本文 3.2 节 `CONFLUENT_VER` 对齐。

若某链接在本地仓库中不存在，以团队 Wiki、制品库或内部归档中的同名文档为准。

---

## 2. 操作系统用户与目录

### 2.1 专用用户（示例：`kafka-connect`）

```bash
sudo useradd --system --home-dir /opt/kafka-connect --no-create-home \
  --shell /sbin/nologin kafka-connect
```

### 2.2 目录布局（建议）


| 路径                           | 用途                                               |
| ---------------------------- | ------------------------------------------------ |
| `/opt/kafka`                 | Kafka 发行版（只读给 connect 用户；或整体属主为同一 `kafka` 用户，见下） |
| `/opt/kafka/connect-plugins` | 插件根目录（`plugin.path` 指向此处）                        |
| `/var/lib/kafka-connect`     | 可选本地状态/暂存（若使用需文件类插件）                             |
| `/var/log/kafka-connect`     | 应用日志目录                                           |
| `/etc/kafka-connect`         | Worker 配置、`connect-log4j` 覆盖等                    |


```bash
sudo mkdir -p /opt/kafka/connect-plugins \
  /var/log/kafka-connect \
  /var/lib/kafka-connect \
  /etc/kafka-connect

# 若 Connect 与 Broker 分用户：将插件与日志目录属主给 connect 用户
sudo chown -R kafka-connect:kafka-connect /var/log/kafka-connect /var/lib/kafka-connect /etc/kafka-connect
# 插件目录需可读；若由 root 安装插件，至少：
sudo chmod -R a+rX /opt/kafka/connect-plugins
```

**说明**：若全栈统一由同一 `kafka` 用户运行 Broker 与 Connect，可省略 `kafka-connect` 用户，但生产上进程隔离（不同用户 / 不同实例）更利于权限最小化与排障。

---

## 3. 插件安装（Debezium MySQL、Confluent AvroConverter、S3 Sink）

安装前确认 **第 1.1 节** MySQL 条件已满足。生产请在变更单中固定版本号（`DEBEZIUM_VER`、`CONFLUENT_VER`、`S3_CONNECTOR_VER`），并与 Kafka、MySQL、Schema Registry 的兼容性说明一并归档。

**共同约定**：

- `plugin.path` 指向 `/opt/kafka/connect-plugins` 这一层；其下每个插件一个独立子目录，**勿** 将多个插件的 jar 混在同一扁平目录。
- 安装完成后对新增目录执行 `chmod -R a+rX`（或 `chown` 给运行用户），保证 Worker 进程可读。
- 增删插件后须重启全部 Connect Worker（生产用滚动重启），否则 classpath 不生效。

### 3.1 Debezium MySQL Connector

从 [Maven Central - debezium-connector-mysql](https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/) 下载与 MySQL 主版本、Debezium 发行说明匹配的 `*-plugin.tar.gz`（示例版本为占位，请替换为锁定版本）。

```bash
sudo mkdir -p /opt/kafka/connect-plugins
cd /opt/kafka/connect-plugins

DEBEZIUM_VER=2.5.4.Final
sudo wget "https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/${DEBEZIUM_VER}/debezium-connector-mysql-${DEBEZIUM_VER}-plugin.tar.gz"
sudo tar -xzf "debezium-connector-mysql-${DEBEZIUM_VER}-plugin.tar.gz"
sudo chmod -R a+rX /opt/kafka/connect-plugins/debezium-connector-mysql
```

解压后应出现目录 `debezium-connector-mysql`（内含 jar）。`plugin.path` 只需包含 `connect-plugins`，Connect 会扫描其下各子目录。

### 3.2 Confluent Avro Converter（Hub 整包）

`io.confluent.connect.avro.AvroConverter` 依赖 kafka-connect-avro-data、kafka-schema-converter、kafka-schema-serializer、kafka-avro-serializer、kafka-schema-registry-client 及 Avro、Guava、Jackson、commons-compress 等传递依赖；仅手工拷贝少数 jar 易导致 `ClassNotFoundException` / `NoClassDefFoundError`，生产**务必** 使用 Confluent Hub 发布的 Avro Converter 归档 一次解压完整依赖。

**版本对齐**：`CONFLUENT_VER` **必须** 与 Schema Registry 的 Confluent 小版本一致（例如 Registry 为 `7.7.0` 时此处也用 `7.7.0`，勿混用 `7.7` 与 `7.9` 等不兼容组合）。以《Confluent Schema Registry EC2 生产部署.md》中实际安装的 Registry 版本为准。

```bash
cd /opt/kafka/connect-plugins
sudo mkdir -p confluentinc-kafka-connect-avro-converter
cd confluentinc-kafka-connect-avro-converter
# 部署前：export CONFLUENT_VER=7.x.x
sudo wget -O "confluentinc-kafka-connect-avro-converter-${CONFLUENT_VER}.zip" \
  "https://api.hub.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${CONFLUENT_VER}/archive"
sudo unzip -o "confluentinc-kafka-connect-avro-converter-${CONFLUENT_VER}.zip"
sudo chmod -R a+rX .
```

也可从 [Confluent Hub - Avro Converter](https://www.confluent.io/hub/confluentinc/kafka-connect-avro-converter/) 页面下载与上述 API 相同的 zip，再上传至服务器解压（适合无外网或需安全扫描的流程）。

**说明**：`GET /connector-plugins` 不会列出 Converter（Converter 不是 Connector）；是否安装成功以连接器配置中使用 `io.confluent.connect.avro.AvroConverter` 且 Worker 日志无相关 `NoClassDefFoundError` 为准。

### 3.3 Confluent S3 Sink Connector（Hub 整包）

将 Topic 数据写入 S3 时需安装 `io.confluent.connect.s3.S3SinkConnector`。S3 连接器在 Hub 上使用独立版本号 `S3_CONNECTOR_VER`，不必与 `CONFLUENT_VER` 相同；当前推荐版本见 [Confluent Hub - S3 Sink](https://www.confluent.io/hub/confluentinc/kafka-connect-s3/)（示例占位如 `10.5.25`）。

```bash
cd /opt/kafka/connect-plugins
sudo mkdir -p confluentinc-kafka-connect-s3
cd confluentinc-kafka-connect-s3
# 部署前：export S3_CONNECTOR_VER=10.x.x
sudo wget -O "confluentinc-kafka-connect-s3-${S3_CONNECTOR_VER}.zip" \
  "https://api.hub.confluent.io/api/plugins/confluentinc/kafka-connect-s3/versions/${S3_CONNECTOR_VER}/archive"
sudo unzip -o "confluentinc-kafka-connect-s3-${S3_CONNECTOR_VER}.zip"
sudo cp confluentinc-kafka-connect-avro-converter/confluentinc-kafka-connect-avro-converter-${CONFLUENT_VER}/lib/kafka-schema-*.jar confluentinc-kafka-connect-s3/confluentinc-kafka-connect-s3-${S3_CONNECTOR_VER}/lib/
sudo chmod -R a+rX .
```

**Avro 与 S3 并用**：S3 Sink 与 Debezium Source 的键/值编码须与 Topic 内一致；全链路在 **第 5.1 节** 为 Worker 设置同一套 `key.converter` / `value.converter` 与 `*.schema.registry.url` 时，连接器 JSON 可不重复（与《[MySQL CDC 全链路生产实践](https://hapa8fkuicz.feishu.cn/wiki/XwTwweeo3iCmHMkZhJecSUVdnGJ)》阶段 A 模板一致）。若某 Topic 为历史 JSON 等需单独 `StringConverter`，再在该连接器内覆盖。若运行时仍报 schema 相关类缺失，可将 Avro Converter 解压目录 `lib/` 下与 `kafka-schema-*.jar` 匹配的 jar 复制到 S3 插件目录中 Connect 实际加载的 `lib/`（或按发行版 classpath 规则放置）；首选仍是两处插件均保留 Hub 解压后的完整 `lib/`，避免只拷部分 jar 导致依赖链断裂。

**AWS 凭证**：EC2 上优先实例 IAM 角色，避免在连接器 JSON 中长期存放 `aws.access.key.id` / `aws.secret.access.key`。

### 3.4 安装后自检

**执行顺序**：下列命令假设已完成 **第 5 节** Worker 配置与 **第 7 节** systemd；若尚在搭建流程中，可改用前台启动验证后再装服务：`sudo -u kafka-connect /opt/kafka/bin/connect-distributed.sh /etc/kafka-connect/connect-distributed.properties`（另开终端再 `curl`）。

```bash
sudo systemctl restart kafka-connect

curl -s http://127.0.0.1:8083/connector-plugins | grep -E 'MySqlConnector|S3SinkConnector'
# 期望：io.debezium.connector.mysql.MySqlConnector
# 期望：io.confluent.connect.s3.S3SinkConnector
```

若列表中无 `MySqlConnector`：检查 `plugin.path`、解压目录是否在 `connect-plugins` 下、目录权限及是否已重启全部 Worker。

---

## 4. 内部 Topic（生产必显式创建）

分布式 Connect 依赖三个 compact 主题，生产环境**应关闭对关键 Topic 的自动创建依赖**，在集群侧预先创建并设定副本与分区。

**副本因子**：与集群可用 broker 数及 SLA 一致，常见为 3（下文以 `RF=3` 为例；双 AZ/三 AZ 需与 Kafka 运维策略一致）。

```bash
BOOTSTRAP="kafka1.internal:9092,kafka2.internal:9092,kafka3.internal:9092"
RF=3

cd /opt/kafka

sudo -u kafka bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic connect-configs --partitions 1 --replication-factor "$RF" \
  --config cleanup.policy=compact

sudo -u kafka bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic connect-offsets --partitions 25 --replication-factor "$RF" \
  --config cleanup.policy=compact

sudo -u kafka bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic connect-status --partitions 5 --replication-factor "$RF" \
  --config cleanup.policy=compact

sudo -u kafka bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic debezium-signals --partitions 1 --replication-factor "$RF" \
  --config cleanup.policy=delete \
  --config retention.ms=86400000 \
  --config segment.bytes=26214400
```

**分区数**：

- `connect-configs`：保持 1（配置存储语义要求；高可用由副本保证）。
- `connect-offsets` / `connect-status`：随 Worker 与连接器规模调整；可先从 25 / 5 分区作为经验起点，扩容前评估再调大（需按 Kafka 与 Connect 版本说明处理变更方式）。

**命名空间**：多环境共用集群时，为每组 Worker 使用成套隔离： `group.id` 与 `config.storage.topic` / `offset.storage.topic` / `status.storage.topic`（完整 topic 名）同步变更，且与第 4 节 Kafka 侧已创建 topic 一致；勿只改 `group.id` 而沿用旧内部 topic，否则配置与 offset 会混写或读到错误状态。

---

## 5. Worker 配置要点（生产）

配置文件建议放在 `/etc/kafka-connect/connect-distributed.properties`，与发行版自带样例分离，便于升级替换 `/opt/kafka` 时不丢配置。

### 5.1 必配项清单

```properties
# 集群入口（内网 LB 或 broker 列表）
bootstrap.servers=kafka1.internal:9092,kafka2.internal:9092,kafka3.internal:9092

plugin.path=/opt/kafka/connect-plugins

# 同集群内所有 Connect Worker 必须相同
group.id=connect-cluster-prod

config.storage.topic=connect-configs
offset.storage.topic=connect-offsets
status.storage.topic=connect-status

config.storage.replication.factor=3
offset.storage.replication.factor=3
status.storage.replication.factor=3

offset.storage.partitions=25
status.storage.partitions=5

# REST：监听与对外宣告分离（Apache Kafka Connect 语义）
listeners=http://0.0.0.0:8083

# rest.advertised.listener 只能是 listeners 里用到的协议名，禁止写完整 URL（写 http://host:port 会启动报错）
rest.advertised.listener=http
rest.advertised.host.name=connect-worker-1.internal
rest.advertised.port=8083

# kafka 生产消费统一配置
key.converter=io.confluent.connect.avro.AvroConverter
value.converter=io.confluent.connect.avro.AvroConverter
key.converter.schema.registry.url=https://schema-registry-host:8081
value.converter.schema.registry.url=https://schema-registry-host:8081

# kafka 生产端统一配置
producer.max.request.size=5242880
producer.compression.type=lz4

# kafka 消费端统一配置
consumer.fetch.max.bytes=6291456
consumer.max.partition.fetch.bytes=6291456

# 允许 Kafka Connect 自动创建 Topic（Kafka 2.6+ 支持，默认 true）
topic.creation.enable = true

# 【关键】默认创建规则（所有 connector 未指定时用此）（实测必须在 connector 配置中指定，否则 topic 无法自动创建）
topic.creation.default.partitions = 1       # CDC 数据 Topic 统一单分区：Source 读 binlog 单线程、单分区吞吐足够；表级严格有序、Sink 少产小文件；并行度靠 topic 数量
topic.creation.default.replication.factor = 3 # 副本数（≤ broker 节点数）
```

**说明**：

- `rest.advertised.listener` 在 Apache Kafka 发行版中表示选用 `listeners` 中的哪一种协议（`http` 或 `https`），不是 `http://主机:端口` 整条 URI；主机与端口用 `rest.advertised.host.name`、`rest.advertised.port` 单独指定（须为其它 Worker / 客户端实际可路由的内网 DNS、私网 IP 或 LB 地址）。
- 若 Kafka 启用 SASL_SSL / TLS，在本文件追加与 Broker 一致的 `security.protocol`、`sasl.mechanism`、`ssl.truststore.`* 等；**勿** 在仓库或明文文件中提交密钥库密码，使用 IAM/Secrets Manager 或启动时注入。
- **Confluent 与 Apache 配置键差异**：以当前运行版本官方文档为准；升级大版本前做配置 diff。

**与《[MySQL CDC 全链路生产实践](https://hapa8fkuicz.feishu.cn/wiki/XwTwweeo3iCmHMkZhJecSUVdnGJ)》的约定**（同集群、同 Connect Worker 上跑 Debezium MySQL Source + S3 Sink 时）：

- 上表中的 `key.converter` / `value.converter` / `*.schema.registry.url` 为所有连接器的默认转换器与 Registry 地址；连接器 JSON 可不再重复；若仅某个连接器需 `StringConverter` 或其它 Registry，在该连接器配置中写 `key.converter` 等覆盖 Worker 默认值即可。
- `producer.`*、`consumer.*` 分别作用于 Source 内嵌 Producer 与 Sink 内嵌 Consumer 的默认 Kafka 客户端配置（与 [Kafka Connect 文档](https://kafka.apache.org/documentation/#connectconfigs) 一致）。若仅某连接器需不同 `max.request.size` 等，在该连接器的配置中使用 `producer.override.*` / `consumer.override.*` 覆盖。
- 大消息/压缩/拉取与 Broker `message.max.bytes`、`socket.request.max.bytes` 等的整链对齐说明，以全链路文档 [第 3.2.1 节](https://hapa8fkuicz.feishu.cn/wiki/XwTwweeo3iCmHMkZhJecSUVdnGJ#321-kafka-消息上限与-connect-生产消费配置与-broker-对齐) 与《[Kafka-on-EC2-生产部署](https://hapa8fkuicz.feishu.cn/wiki/Wsd3wjbNhi4ie1k4f2VcHsUjnOb)》**第 5.1 节** 为准；**勿** 只调 Broker 或只调连接器一侧。

### 5.2 生产建议追加项（按版本支持情况启用）

- `topic.creation.enable=false`（若版本支持且策略为「业务 Topic 全部由平台创建」）：强制 Topic 治理，避免误开自动创建。
- **消费者/生产者重试与超时**：与跨 AZ 延迟、Broker 维护窗口对齐，避免短暂抖动即判死。
- `errors.`* 与 DLQ：sink 类连接器配置死信与容忍策略；source（如 Debezium）按官方建议处理错误与恢复。

具体键名以所安装 `kafka_*.tgz` 中 `connect-distributed.properties` 注释与 [Kafka Connect 文档](https://kafka.apache.org/documentation/#connect) 为准。

---

## 6. JVM 与进程资源

### 6.1 Heap

- 经验起点：4–8 GB（`-Xmx`/`-Xms` 一致），以连接器数量、单任务吞吐、Avro 序列化开销为准压测调整。
- **禁止** 无上限堆或远大于实例内存；为页缓存与 OS 预留内存。

### 6.2 环境变量文件 `/etc/kafka-connect/connect.env`（示例）

```bash
# 由 systemd EnvironmentFile 加载；权限 640，属主 root:kafka-connect
KAFKA_HEAP_OPTS="-Xms6g -Xmx6g"
#KAFKA_JVM_PERFORMANCE_OPTS="-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35"
# 可选：GC 日志、OOM 时 heap dump（路径需可写且定期清理）
KAFKA_JVM_PERFORMANCE_OPTS="-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 -Xlog:gc*:file=/var/log/kafka-connect/gc.log:time,uptime:filecount=5,filesize=64M"
LOG_DIR=/var/log/kafka-connect
# JMX：Apache 发行版脚本未必识别单独 JMX_PORT；常用做法为 KAFKA_JMX_OPTS（示例端口按需改）
#KAFKA_JMX_OPTS='-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Dcom.sun.management.jmxremote.port=9999 -Dcom.sun.management.jmxremote.local.only=false'
#JMX_PORT=9999
KAFKA_LOG4J_OPTS=-Dlog4j.configuration=file:/etc/kafka-connect/connect-log4j.properties

```

**JMX**：生产以 `KAFKA_JMX_OPTS` 显式配置监听端口与 TLS/认证为准，并核对 `connect-distributed.sh` 是否传入 JVM；**勿** 假设仅设置 `JMX_PORT` 即生效。仅绑定回环或内网安全组，配合 Prometheus JMX exporter 或云监控；**勿** 对公网暴露。

---

## 7. systemd 单元（推荐）

### 7.1 `/etc/systemd/system/kafka-connect.service`

```ini
[Unit]
Description=Apache Kafka Connect (distributed)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=kafka-connect
Group=kafka-connect
EnvironmentFile=-/etc/kafka-connect/local.env
EnvironmentFile=/etc/kafka-connect/connect.env
WorkingDirectory=/opt/kafka

ExecStart=/opt/kafka/bin/connect-distributed.sh /etc/kafka-connect/connect-distributed.properties

SuccessExitStatus=0 143
Restart=on-failure
RestartSec=10

# 安全加固（按需调整）
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=/var/log/kafka-connect /var/lib/kafka-connect /tmp
ProtectHome=true

LimitNOFILE=1048576

TimeoutStopSec=120
KillMode=mixed
KillSignal=SIGTERM

[Install]
WantedBy=multi-user.target
```

**说明**：

- `connect-distributed.sh` 会继承 `KAFKA_HEAP_OPTS` 等环境变量。
- 可选 `EnvironmentFile=-/etc/kafka-connect/local.env` 存放非密钥的公共变量；密码用 `ExecStartPre` 从 Secrets Manager 拉取写入内存文件系统（如 `/run/kafka-connect/secret.env`）且 `chmod 400`，单元内再 `EnvironmentFile=` 该路径——实现方式依云厂商 CLI/SDK 而定，此处不展开脚本。
- `kafka-connect` 用户需对 `/opt/kafka` 具备读与执行（目录 `x`、脚本与 `libs/` 可读），插件目录可读；若发行版属主为 root，常见做法为 `chmod -R a+rX /opt/kafka`（在可接受风险下由安全团队收紧）。
- `ReadWritePaths` 须覆盖进程实际写入的路径：日志目录、`/tmp`（若使用）、heap dump / GC 日志等自定义路径，以及第 **2.2 节** `/var/lib/kafka-connect`（若启用）；若 `connect-log4j` 写其他目录，一并加入。

### 7.2 log4j（可选覆盖）

以下约定与第 **2.2 节** 一致：日志文件写入 `/var/log/kafka-connect`，log4j 配置文件放在 `/etc/kafka-connect/`。`connect-distributed.sh` 经 `kafka-run-class.sh` 会读取 `KAFKA_LOG4J_OPTS`（若未设置则回落到安装包内默认 `config/connect-log4j.properties`）。

#### 7.2.1 `/etc/kafka-connect/connect-log4j.properties`

示例在 log4j 1.x 语法下与当前 Apache Kafka 发行包中 `config/connect-log4j.properties` 习惯一致（Kafka 3.9.x 常见）；若你方包已改为 log4j2 / YAML，以包内 `config/` 与 [Kafka 文档](https://kafka.apache.org/documentation/) 为准改写本节。

```properties
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

log4j.rootLogger=INFO, stdout, connectAppender

# Send the logs to the console.
#
log4j.appender.stdout=org.apache.log4j.ConsoleAppender
log4j.appender.stdout.layout=org.apache.log4j.PatternLayout

# Send the logs to a file, rolling the file at midnight local time. For example, the `File` option specifies the
# location of the log files (e.g. ${kafka.logs.dir}/connect.log), and at midnight local time the file is closed
# and copied in the same directory but with a filename that ends in the `DatePattern` option.
#
log4j.appender.connectAppender=org.apache.log4j.DailyRollingFileAppender
log4j.appender.connectAppender.DatePattern='.'yyyy-MM-dd-HH
log4j.appender.connectAppender.File=/var/log/kafka-connect/connect.log
log4j.appender.connectAppender.layout=org.apache.log4j.PatternLayout

# The `%X{connector.context}` parameter in the layout includes connector-specific and task-specific information
# in the log messages, where appropriate. This makes it easier to identify those log messages that apply to a
# specific connector.
#
connect.log.pattern=[%d] %p %X{connector.context}%m (%c:%L)%n

log4j.appender.stdout.layout.ConversionPattern=${connect.log.pattern}
log4j.appender.connectAppender.layout.ConversionPattern=${connect.log.pattern}

log4j.logger.org.reflections=ERROR
```

将上述内容保存为 `/etc/kafka-connect/connect-log4j.properties`，权限与属主建议：`root:kafka-connect`、`640`（与第 **2.2** 节目录属主一致即可）。也可先 `sudo cp /opt/kafka/config/connect-log4j.properties /etc/kafka-connect/connect-log4j.properties`，再把 `connectAppender.File` 改为 `/var/log/kafka-connect/connect.log`。

#### 7.2.2 `/etc/kafka-connect/connect.env`（节选）

在已有 `EnvironmentFile=/etc/kafka-connect/connect.env` 的前提下增加一行（**勿** 在 shell 里给路径加引号，以免把整个字符串当作单个无效路径）：

```bash
KAFKA_LOG4J_OPTS=-Dlog4j.configuration=file:/etc/kafka-connect/connect-log4j.properties
```

保存后执行 `sudo systemctl daemon-reload`（若仅改 env 内容可省略）、`sudo systemctl restart kafka-connect`。

#### 7.2.3 与 7.1 的对应关系

- 第 **7.1** 节 `ReadWritePaths` 已包含 `/var/log/kafka-connect`；若你为 GC / heap dump 另设路径，须同步追加。
- `connect-log4j.properties` 仅属配置文本，默认 `640`、`root:kafka-connect` 即可；进程不需要写该文件。
- 落盘后的 logrotate 与磁盘告警见 7.2.4；思路与《[Confluent Schema Registry EC2 生产部署](https://hapa8fkuicz.feishu.cn/wiki/GbWhwHsb1i8xNekFgUkc2PZgn2n)》**第 6 节** 一致，仅目录与运行用户不同。

#### 7.2.4 logrotate（`/etc/logrotate.d`）

在 **2.2** 节、**7.1** 节、**7.2.1** 已把 Connect 主日志指到 `/var/log/kafka-connect` 的前提下，使用 `/etc/logrotate.d/kafka-connect`（与 Schema Registry 文档中 `confluent-schema-registry` 的轮转块同结构，路径与 `su` 用户替换为下例）：

```text
/var/log/kafka-connect/*.log {
    daily
    rotate 14
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
    su kafka-connect kafka-connect
}
```

- `*.log`：覆盖当前 `connect.log` 以及 DailyRollingFileAppender 按 `DatePattern` 生成的、带日期的历史文件；若你额外配置了其它根路径下的 `*.log`，按实际路径增写多行或单块内用空格分隔多个通配（以本机 `logrotate` 版本支持为准）。
- `copytruncate`：复制后截断原文件，无需为截断而重启 `kafka-connect`；在极高并发写日志场景下理论上有极少行丢失风险。若需更保守，可评估为 log4j 改用按大小/索引滚动的 appender 并由进程自行切换文件，或改为 仅 stdout + journald 等采集方式。
- **采集与告警**：生产可优先把日志送入 journald / CloudWatch Logs / 自建 ELK，与 Registry 同级的统一观测；对磁盘空间、`ERROR` 与 `FAILED` 关键字做告警（与第 **11** 节呼应）。

**校验**（与 Registry 一样，变更后手跑一轮）：

```bash
sudo logrotate -d /etc/logrotate.d/kafka-connect
sudo logrotate -f /etc/logrotate.d/kafka-connect
```

### 7.3 启用与开机自启

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now kafka-connect
sudo systemctl status kafka-connect
```

**健康检查**：

```bash
curl -sf http://127.0.0.1:8083/ | head
curl -sf http://127.0.0.1:8083/connectors
```

---

## 8. 网络与安全组


| 方向  | 端口                       | 来源/目的                               |
| --- | ------------------------ | ----------------------------------- |
| 出站  | Broker 协议端口（如 9092/9093） | 至 Kafka 集群                          |
| 出站  | 3306（或 MySQL 实际端口）       | 至 RDS / MySQL                       |
| 出站  | 8081                     | 至 Schema Registry（若用 AvroConverter） |
| 入站  | 8083                     | 仅限运维网段、LB、或同 VPC 内需要调 REST 的组件      |
| 入站  | 9999（若开 JMX）             | 仅限监控采集网段                            |


- **NLB/ALB**：对 REST 做 TLS 终结与健康检查路径 `/` 或专用探针。
- **Kafka ACL**：为 Connect 使用的 principal 授权读写下述 Topic：内部三主题、Debezium schema history、业务 topic 前缀、消费者组（按集群 ACL 模型配置）。

---

## 9. 高可用与扩容

- **多 Worker**：同一 `group.id`、相同 `config/offset/status` topic 配置；水平加机器即可参与 rebalance。
- **Debezium MySQL 连接器**：针对同一 binlog 流的任务通常须保持顺序，连接器内常见为 `tasks.max=1`；若业务上可拆分库/表为多连接器，再分别设置任务数。吞吐扩展优先多连接器拆分、读写分离或官方推荐拓扑，**不要** 在单连接器上盲目增大 `tasks.max` 破坏顺序假设。
- **滚动重启**：一次一台 Worker，`systemctl restart kafka-connect`，观察 rebalance 与 lag。

---

## 10. 密钥与连接器配置

- **数据库密码、Kafka SASL 密码**：使用 Connect 配置提供者（如 Kafka `FileConfigProvider` 仅作过渡）或 AWS Secrets Manager / SSM Parameter Store 等外部化；**禁止** 将生产密码写入 Git 或全局可读文件。
- **IAM**：S3 Sink 等优先 EC2 实例角色，不在 JSON 里长期保存 `aws.access.key.id`。

---

## 11. 观测与告警


| 观测项      | 手段                                               |
| -------- | ------------------------------------------------ |
| 进程存活     | systemd、`curl` REST                              |
| JVM      | JMX / GC 日志                                      |
| 任务失败     | `GET /connectors/{name}/status` 中 `FAILED` state |
| 消费滞后     | Kafka 消费者 lag（Connect 内部 consumer group）         |
| 日志 ERROR | 日志采集 + 关键字告警                                     |


**强烈建议** 将 `GET /connectors/{name}/status` 或等价巡检纳入自动化；失败时附带 `trace` 字段便于关联 Debezium/MySQL 侧问题（排查思路见《[MySQL CDC 全链路生产实践](https://hapa8fkuicz.feishu.cn/wiki/XwTwweeo3iCmHMkZhJecSUVdnGJ)》）。

---

## 12. 升级与变更

1. **备份**：内部三 topic 与业务策略由 Kafka 团队负责；连接器配置可从 `connect-configs` 导出或依赖 IaC。
2. **插件**：新版本解压至新子目录，确认 `plugin.path` 可见后滚动重启 Worker；保留旧目录直至回滚窗口结束。
3. **Kafka / Connect 协议**：升级 Broker 前查阅兼容性矩阵；Connect Worker 版本一般与集群 Kafka 版本对齐或按官方说明。

---

## 13. 交付检查清单（摘要）

- 专用用户、目录权限、`plugin.path` 与解压结构正确
- 使用 Debezium MySQL 时，第 **1.1** 节源库 binlog、CDC 账号与 `server_id` / `database.server.id` 唯一性已核验
- 已按第 3 节安装 Debezium MySQL、Confluent Avro Converter（Hub 包）、Confluent S3 Sink（Hub 包）；`connector-plugins` 中含 `MySqlConnector` 与 `S3SinkConnector`；使用 `AvroConverter` 的连接器无 classpath 相关报错
- 内部三 Topic 已创建，`cleanup.policy=compact`，RF 与分区符合规范；多环境隔离时 `group.id` 与三内部 topic 名成套 且与 Worker 配置一致
- `bootstrap.servers`、`group.id`、REST 宣告（`rest.advertised.listener` 为 `http`/`https`，与 `rest.advertised.host.name` / `rest.advertised.port`）正确
- systemd 启用，`TimeoutStopSec` 与优雅下线验证
- 安全组最小化；Kafka/MySQL/Registry ACL 已授权
- 密钥外置；无明文密码入库
- 第 **7.2.4** 节 logrotate 已配置；磁盘与日志关键字告警已接入
- 健康检查与 `GET /connector-plugins` 返回含预期类（见本文第 3、5、11 节）

---

*文档版本：与 Kafka 3.9.x、分布式 Connect 通用实践对齐；具体配置键以所安装发行版为准。*
