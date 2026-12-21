# Confluent Schema Registry EC2 生产部署

本文档给出面向生产环境的目录规划、配置要点、systemd 托管、安全与高可用建议。操作系统以 Amazon Linux 2023 为例。

---

## 1. 前置条件

| 项         | 说明                                                                                                                                                                                     |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| OS         | Amazon Linux 2023                                                                                                                                                                        |
| Kafka 集群 | 生产应为多 Broker；`_schemas` 一般由 Schema Registry 自动创建（需集群允许创建主题）或预先手动创建。创建后核对副本因子、ISR、`min.insync.replicas` 等与集群策略一致，避免与生产治理冲突。 |
| 网络       | EC2 安全组放行 8081（或你自定义的监听端口）；Registry 到各 Broker 9092/9093 等端口可达。                                                                                                 |
| JDK        | JDK 17（与 Kafka 文档一致），`java -version` 可验证。                                                                                                                                    |
| 版本       | 与 Confluent Platform 包版本一致（示例 7.7.0）；与 Kafka Connect / 客户端 Avro 序列化器版本策略对齐。                                                                                    |

**重要**：`kafkastore.bootstrap.servers` **必须** 指向 Kafka 集群（多节点逗号分隔），**不要** 写单点 `localhost`，除非你真的只有本机单 Broker。

**说明（AWS MSK）**：若使用 MSK + IAM 等认证，Broker 安全协议与 `kafkastore.*` 需与 MSK 配置一致（例如 IAM 机制、信任链），而不能照搬下文 SCRAM 示例；以 [MSK](https://docs.aws.amazon.com/msk/) 与 Confluent 当前版本文档为准。

---

## 2. 用户、目录与权限

避免用 root 长期运行；专用系统用户便于权限隔离与审计。

```bash
sudo useradd -r -s /sbin/nologin -d /opt/confluent confluent || true

sudo mkdir -p /opt/confluent /var/log/confluent/schema-registry
sudo chown -R confluent:confluent /opt/confluent /var/log/confluent
```

安装包下载、校验与解压见 **第 3 节**（完成后应存在目录 `/opt/confluent/app`）。

建议布局：

- 安装目录：`/opt/confluent/app`（只读升级替换）
- 配置覆盖：`/etc/schema-registry/`（properties 或 include）
- 日志：`/var/log/confluent/schema-registry/`

---

## 3. 安装包（与测试文档对齐）

在第 2 节已创建用户与目录的前提下执行（避免与上文重复解压）。

```bash
cd /tmp
sudo wget https://packages.confluent.io/archive/7.7/confluent-7.7.0.tar.gz

# 包完整性校验（变更流程必做）：将下载页公布的 SHA512 保存为单行文件，或与官网逐字符比对后再解压
sha512sum confluent-7.7.0.tar.gz
# echo "<官方 SHA512>  confluent-7.7.0.tar.gz" | sha512sum -c

sudo tar -zxvf confluent-7.7.0.tar.gz -C /opt
sudo mv /opt/confluent-7.7.0 /opt/confluent/app
sudo chown -R confluent:confluent /opt/confluent/app
```

若使用内网镜像离线包，将 `confluent-7.7.0.tar.gz` 放到本机已知路径后，从 `sha512sum` / `tar` 步骤起执行即可，无需 `wget`。生产环境仍建议将 SHA512/GPG 校验纳入变更流程；固定小版本号，升级走变更窗口。

---

## 4. 生产配置要点

将业务配置放在独立文件，便于 Git 管理与权限控制（示例路径 `/etc/schema-registry/schema-registry.properties`）。可通过 `include` 引用默认文件，或完全自管一份。

### 4.1 仅 PLAINTEXT（内网、已隔离网段）

适用于 VPC 内 且已通过安全组 / NACL 严格限制源的可信平面。**不要** 对公网暴露 PLAINTEXT。

```properties
# 监听：内网网卡或全接口按安全组约束
listeners=http://0.0.0.0:8081
host.name=host_name

# Kafka 集群（示例 3 Broker）
kafkastore.bootstrap.servers=PLAINTEXT://kafka-1.internal:9092,PLAINTEXT://kafka-2.internal:9092,PLAINTEXT://kafka-3.internal:9092

kafkastore.topic=_schemas
# 与集群规模一致，通常 >= 3 且 <= broker 数
kafkastore.topic.replication.factor=3

# 可选：与集群默认兼容策略一致
schema.compatibility.level=FULL

debug=false
```

若 Registry 与 Kafka 不在同一主机，确保 `advertised.listeners`（在 Broker 侧）对 Registry 所在子网可解析且可达。

### 4.2 HTTPS + Kafka 侧 SASL_SSL（常见生产组合）

以下为示意：证书路径、SASL 机制（`PLAIN` / `SCRAM-*`）需与 Broker 实际配置一致；密钥文件权限仅 `confluent` 用户可读。

```properties
listeners=https://0.0.0.0:8081
listeners.https.ssl.keystore.location=/etc/schema-registry/ssl/registry.keystore.jks
listeners.https.ssl.keystore.password=changeit
listeners.https.ssl.key.password=changeit
listeners.https.ssl.truststore.location=/etc/schema-registry/ssl/registry.truststore.jks
listeners.https.ssl.truststore.password=changeit

kafkastore.bootstrap.servers=SASL_SSL://kafka-1.internal:9093,SASL_SSL://kafka-2.internal:9093,SASL_SSL://kafka-3.internal:9093
kafkastore.security.protocol=SASL_SSL
kafkastore.sasl.mechanism=SCRAM-SHA-512
kafkastore.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="sr-user" \
  password="REPLACE_ME";

# 与 Broker 建立 TLS 时信任其证书链（与企业 CA 或集群签发链一致；文件名仅示例）
kafkastore.ssl.truststore.location=/etc/schema-registry/ssl/kafka.truststore.jks
kafkastore.ssl.truststore.password=CHANGE_ME
# 若 Broker 证书 SAN 与 bootstrap 主机名不一致，按安全策略决定是否关闭主机名校验（默认通常为校验）
# kafkastore.ssl.endpoint.identification.algorithm=

kafkastore.topic=_schemas
kafkastore.topic.replication.factor=3
```

#### 4.2.1 Registry HTTPS：`registry.keystore.jks` / `registry.truststore.jks` 怎么生成

`listeners.https.ssl.keystore.*` 指向 Java Keystore（JKS 或 PKCS12），内放服务端证书 + 私钥。`listeners.https.ssl.truststore.*` 在双向 TLS（mTLS） 时用于 Registry 校验客户端证书；仅单向 HTTPS 时是否配置 listener 侧 truststore 依版本与场景而定，以 keystore 与服务端链为主。下文自签示例里将证书导入 `registry.truststore.jks`，多用于演示自签链或与少数工具配合；若你只做单向 HTTPS，可按官方示例仅保留 keystore，不必照搬 truststore 步骤。

调用方（`curl`、JVM、Connect 等）要在本机或 JVM 信任服务端证书，属于客户端 truststore / CA 导入问题，与上一段 Registry 进程内 `listeners.https.ssl.truststore` 不是同一个文件。

**生产建议**：用企业 PKI、内部 CA 或公有云证书（若在 NLB/ALB 终结 TLS，实例可只监听内网 HTTP，则不必在 Registry 进程上配 HTTPS，按架构二选一）。

##### 路径一：自签名 JKS（内网 / 验证环境）

把 `CN`、`SAN` 换成 Registry 的主机名或 NLB DNS（客户端 `curl`/JVM 校验时会核对 SAN）。

```bash
sudo mkdir -p /etc/schema-registry/ssl
cd /etc/schema-registry/ssl

STORE_PASS='请替换为强口令'
KEY_PASS="$STORE_PASS"
SR_HOST='schema-registry.internal.example.com'

sudo keytool -genkeypair -alias registry \
  -keyalg RSA -keysize 2048 -validity 825 \
  -keystore registry.keystore.jks -storetype JKS \
  -storepass "$STORE_PASS" -keypass "$KEY_PASS" \
  -dname "CN=${SR_HOST}, OU=Platform, O=Example, C=CN" \
  -ext "SAN=DNS:${SR_HOST},DNS:localhost,IP:127.0.0.1"

# 导出公钥证书，再导入为 truststore（自签：客户端信任该证书）
sudo keytool -exportcert -alias registry -keystore registry.keystore.jks \
  -storepass "$STORE_PASS" -file registry.crt
sudo keytool -importcert -alias registry-ca -file registry.crt \
  -keystore registry.truststore.jks -storetype JKS \
  -storepass "$STORE_PASS" -noprompt
```

配置里把 `listeners.https.ssl.keystore.password` / `key.password` / `truststore.password` 与上面口令一致；**不要** 把口令提交到 Git，可用 systemd `EnvironmentFile=/etc/schema-registry/schema-registry.env`（权限 `640`，属主 `root:confluent`）注入后再在 properties 中引用占位或 Confluent 支持的环境变量覆盖方式（不同版本可用 `config.providers`；最简做法仍是受控权限的本地 properties）。

##### 路径二：已有 PEM（私钥 + 全链证书，例如 Let’s Encrypt / 内部 Nginx 证书）转成 PKCS12 再转 JKS

```bash
# fullchain.pem = 服务端证书 + 中间 CA；privkey.pem = 私钥
openssl pkcs12 -export -in fullchain.pem -inkey privkey.pem \
  -out registry.p12 -name registry -password pass:"$STORE_PASS"

sudo keytool -importkeystore \
  -srckeystore registry.p12 -srcstoretype PKCS12 -srcstorepass "$STORE_PASS" \
  -destkeystore registry.keystore.jks -deststoretype JKS -deststorepass "$STORE_PASS"

# truststore：导入你信任的根 CA / 中间 CA（单张 PEM）。若 PEM 内含多段证书，
# 可拆成多个文件后分别 import，或只导入签发该服务端证书的根 CA。
sudo keytool -importcert -alias corp-root -file ca-root.pem \
  -keystore registry.truststore.jks -storetype JKS -storepass "$STORE_PASS" -noprompt
```

若希望直接使用 PKCS12 作为 keystore，可把文件存为 `registry.keystore.p12`，并在 `schema-registry.properties` 增加：

```properties
listeners.https.ssl.keystore.type=PKCS12
listeners.https.ssl.truststore.type=PKCS12
```

并把 `listeners.https.ssl.keystore.location` 指到 `.p12` 文件。

##### 文件权限

```bash
sudo chown root:confluent /etc/schema-registry/ssl/*
sudo chmod 640 /etc/schema-registry/ssl/registry.keystore.jks \
  /etc/schema-registry/ssl/registry.truststore.jks
```

**说明**：

- Registry 对外 HTTPS 与连 Kafka SASL_SSL 是两套 TLS/认证，需分别配置。
- 在负载均衡 / 多实例场景下，客户端通常访问 LB 的 HTTPS；各实例仍各自连 Kafka。

#### 4.2.2 连接 Kafka（`kafkastore`）的 Broker TLS 信任

当 `kafkastore.security.protocol` 为 `SASL_SSL` 或 `SSL` 时，须让 JVM 信任 Broker 出示的证书链。将集群 CA 或完整链导入独立于 Registry HTTPS 的 truststore（上例 `kafka.truststore.jks`），仅授予 `confluent` 用户读权限。

```bash
sudo mkdir -p /etc/schema-registry/ssl
# 示例：将企业或集群根 CA（或与 Broker listener 匹配的链）导入空 truststore
sudo keytool -importcert -alias kafka-ca -file /path/to/broker-ca.pem \
  -keystore /etc/schema-registry/ssl/kafka.truststore.jks -storetype JKS \
  -storepass "$KAFKA_TS_PASS" -noprompt
sudo chown root:confluent /etc/schema-registry/ssl/kafka.truststore.jks
sudo chmod 640 /etc/schema-registry/ssl/kafka.truststore.jks
```

口令与路径与 `schema-registry.properties` 中 `kafkastore.ssl.truststore.*` 一致；**勿** 将口令提交到 Git，可配合 `EnvironmentFile` 或发行版支持的配置注入方式。

### 4.3 资源与 JVM

在 systemd 或环境文件中设置堆内存，避免默认过大或过小。堆变量名以发行版脚本为准，部署后可执行 `grep -E 'HEAP|JVM' /opt/confluent/app/bin/schema-registry-start` 核对本包实际读取的环境变量（常见为 `SCHEMA_REGISTRY_HEAP_OPTS`）。

```bash
# 示例：2～4G 按实例规格与 QPS 调整
SCHEMA_REGISTRY_HEAP_OPTS="-Xms2g -Xmx2g"
```

---

## 5. systemd 托管（推荐）

**单元文件路径**：`/etc/systemd/system/confluent-schema-registry.service`

```ini
[Unit]
Description=Confluent Schema Registry
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=confluent
Group=confluent
Environment="LOG_DIR=/var/log/confluent/schema-registry"
Environment="SCHEMA_REGISTRY_HEAP_OPTS=-Xms2g -Xmx2g -Xlog:gc*:file=/var/log/confluent/schema-registry/gc.log:time,uptime:filecount=5,filesize=64M"
ExecStart=/opt/confluent/app/bin/schema-registry-start /etc/schema-registry/schema-registry.properties
ExecStop=/opt/confluent/app/bin/schema-registry-stop
Restart=on-failure
RestartSec=10
# 避免配置错误导致短时间内无限重启（可按需调整）
StartLimitIntervalSec=300
StartLimitBurst=5
LimitNOFILE=100000

[Install]
WantedBy=multi-user.target
```

**启用与启停**：

```bash
sudo systemctl daemon-reload
sudo systemctl enable confluent-schema-registry
sudo systemctl start confluent-schema-registry
sudo systemctl status confluent-schema-registry
```

**健康检查**：

```bash
curl -sf http://127.0.0.1:8081/subjects >/dev/null && echo OK
# 亦可使用 GET /（返回 API 根元数据，依版本而定）
```

HTTPS 时改用 `https://` 并带上证书校验参数（或 LB 健康检查路径）。

**配置Schema 演进策略**：

```bash
curl -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "FULL"}' \
  http://127.0.0.1:8081/config
```

---

## 6. 日志与轮转

将 `LOG_DIR` 指到 `/var/log/confluent/schema-registry`（见 systemd）。`/etc/logrotate.d/confluent-schema-registry` 示例：

```text
/var/log/confluent/schema-registry/*.log {
    daily
    rotate 14
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
    su confluent confluent
}
```

`copytruncate` 实现简单，极端高并发写日志时理论上有极少量丢失风险；若需更稳妥，可改为 `postrotate` 中对进程发信号（视发行版是否支持 USR）或 journald 采集。

生产更推荐 journald 统一采集，或接入 CloudWatch Logs / 自建 ELK；关键指标：`5xx`、GC 停顿、到 Kafka 的请求超时。

---

## 7. 安全组与暴露面

- **8081/443**：仅允许 Connect 集群、Flink/Databricks 运行平面、运维堡垒机等白名单源；**禁止** `0.0.0.0/0` 直连管理面。
- **出站**：到 Kafka Broker 端口、以及若使用 Confluent Cloud / 外部 DNS 的相应规则。
- 公网若必须访问：前置 NLB/ALB + TLS + mTLS 或 IP 限制，**不要** 在公网裸跑 PLAINTEXT。

---

## 8. 高可用（多实例）

- Schema Registry 多实例时，元数据在 Kafka 的 `_schemas` 主题中；实例为无状态（相对），前面加 NLB（TCP）或 ALB（HTTPS）即可水平扩展。
- 所有实例的 `kafkastore.bootstrap.servers`、安全协议、`listeners`（及 Registry HTTPS 时证书 SAN 是否覆盖 LB DNS）、`_schemas` 相关配置须一致。
- 客户端应连接 LB VIP / DNS，**不要** 写死单台 EC2 IP；若 Registry 对外 HTTPS，证书 CN/SAN 需包含客户端实际访问的主机名（常为 LB 域名）。
- 滚动升级：一次停一台，确认 LB 摘除后再启新版本。
- 与 Leader/监听相关的细节以当前 Confluent Platform 版本的 Schema Registry 多节点说明为准（发行版变更时优先查阅 Release Notes / 配置参考）。

---

## 9. 备份与灾备

- **逻辑备份**：定期导出 subject/version（API 或专用脚本）；灾难恢复时可回放注册。
- **物理备份**：对 `_schemas` 主题做与 Kafka 集群一致的备份/跨区复制策略（依赖你方 Kafka DR 方案）。
- 变更 `_schemas` 副本因子、清理策略前需变更评审，避免误删历史版本。

---

## 10. 升级与回滚

1. 阅读 Confluent 7.x Release Notes 中与 Schema Registry、Wire protocol 相关的变更。
2. 在预发环境用同版本 Kafka + 同配置验证。
3. 升级：替换 `/opt/confluent/app` 目录或新版本路径，保留 `/etc/schema-registry/`；滚动重启实例。
4. 回滚：恢复旧包与配置快照；确认 `_schemas` 无破坏性变更。

---

## 11. 快速验收清单

- `systemctl status` 为 active，无频繁重启。
- `curl` `/subjects` 返回 200（或 HTTPS 等价）。
- `_schemas` 在 Kafka 上副本数、ISR 符合预期。
- 从 Connect / 生产者 同一网络路径注册与拉取 schema 成功。
- 监控与告警已接入（进程、端口、HTTP、JVM、Kafka 请求错误率）。

---

## 12. 参考

- 官方配置说明以当前版本为准：[Schema Registry Configuration](https://docs.confluent.io/platform/current/schema-registry/installation/config.html)
