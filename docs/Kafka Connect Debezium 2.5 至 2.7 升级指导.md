# Kafka Connect Debezium MySQL 2.5.4 → 2.7.4 升级指导

> 旧值 schema_only 只用于存量升级语境。当前两套控制面的新装种子使用 no_data，独立初始化使用 initial_only。插件升级时不要重置已有增量位点。

> 已采用 EKS StatefulSet 的环境，请使用《[Kafka Connect Debezium 2.5 至 2.7 EKS 升级指导](Kafka%20Connect%20Debezium%202.5%20至%202.7%20EKS%20升级指导.md)》。版本变更边界与故障背景仍以本文为基准。

本文在现网《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](./Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》《[Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署](./Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》锁定的组件版本上，**只升级 Debezium MySQL 插件**，用于修复大事务 GTID 反序列化失败（`Stumbled upon long even though int expected`，[DBZ-7757](https://issues.redhat.com/browse/DBZ-7757)）。

**Schema Registry、Connect Worker 的 Confluent 小版本、Avro Converter、S3 Sink、阿里云 Kafka 均不升级。**

---

## 1. 背景与范围


| 项        | 说明                                                                                                                                                          |
| -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 故障现象     | Source 位点钉死；`failed to poll records from SourceTask`；根因是 `GtidEventDataDeserializer` 用 `readPackedInteger` 读大事务 `transaction_length`                     |
| 修复版本     | Debezium **2.7.0+** 将 `mysql-binlog-connector-java` 升至 **0.29.1**；本变更单锁定 **2.7.4.Final**（2.7 系列最后一版补丁，2024-12-11）                                         |
| 安装形态     | 与现网一致：自定义 `cp-kafka-connect` 镜像，Maven Central 解压 `debezium-connector-mysql-*-plugin.tar.gz`（Hub 无 2.5.x / 2.7.x，**不要** `confluent-hub install 2.7.4`） |
| 不改连接器 JSON | 现网模板 `snapshot.mode=schema_only` 在 2.7 仍可用（已弃用，别名 `no_data`）。本轮**不必**改 `cdc2kafka-*.json`，避免与插件升级耦合                                                              |


### 1.1 版本变更单（相对现网安装手册）


| 组件                                      | 现网锁定                         | 本轮目标                         | 是否变更   |
| --------------------------------------- | ---------------------------- | ---------------------------- | ------ |
| Schema Registry 镜像                      | `cp-schema-registry:7.7.0`   | `7.7.0`                      | **否**  |
| Connect 基础镜像                            | `cp-kafka-connect:7.7.0`     | `7.7.0`                      | **否**  |
| Avro Converter                          | Hub `7.7.0`                  | `7.7.0`                      | **否**  |
| S3 Sink                                 | Hub `10.5.25`                | `10.5.25`                    | **否**  |
| Debezium MySQL                          | Maven `2.5.4.Final`          | Maven **`2.7.4.Final`**      | **是**  |
| 阿里云 Kafka                               | 2.6.2 / 3.3.1                | 不变                           | **否**  |
| 自定义镜像 tag                               | `cp-kafka-connect-cdc:7.7.0` | **`7.7.0-dbz2.7.4`**（保留旧 tag） | **是**  |
| `CONNECT_GROUP_ID` / 三内部 Topic / `_schemas` | 现网值                          | 不变                           | **否**  |


不升 3.0.8（Hub 有此版本）的原因：3.x 删除 `schema_only`、连接器配置面更大，超出本故障修复范围。后续若要上 3.x，另开变更单。

2.7 与现网栈兼容：官方 2.7 系列要求 Java 11+、Kafka Connect 2.x/3.x；CP 7.7 Worker 为 Java 17 + Connect 3.7，已满足。

---

## 2. 前置检查

在**预发**与生产各做一次，结果写入变更单。

```bash
# Registry 仍为 7.7.0（本轮不改）
curl -sf http://<schema-registry-slb>:8081/config
# 期望 JSON 含 compatibility 等；HTTP 200 即可

# Connect 插件与 Worker
curl -sf http://127.0.0.1:8083/
curl -sf http://127.0.0.1:8083/connector-plugins | grep -E 'MySqlConnector|S3SinkConnector'

# 现网 Debezium / binlog 客户端（容器内）
docker exec kafka-connect bash -lc \
  'ls /usr/share/confluent-hub-components/debezium-connector-mysql | grep -E "debezium-connector-mysql|mysql-binlog"'
```

升级前典型为 `debezium-connector-mysql-2.5.4.Final.jar` + 低于 `0.29.1` 的 `mysql-binlog-connector-java-*.jar`。

```bash
# 钉死中的 Source 不要 DELETE、不要清 connect-offsets
curl -sf http://127.0.0.1:8083/connectors/cdc2kafka-i010-e_luteos/status

# 源库 binlog 是否仍覆盖故障位点（以当时 file/pos 为准）
# SHOW BINARY LOGS;  确认 mysql-bin.286191（或当前卡住的 file）未被 purge
```

若故障位点所在 binlog **已被 purge**：升级只能避免再中招，**不能**从该 GTID 续读，需按全量初始化 / `schema_only_recovery` 另案处理。本指导假定 binlog 仍在。

构建机需能访问 Maven Central（或已把 `plugin.tar.gz` 同步到内网）；ACR 推送权限与现网安装手册 6.2 节相同。

---

## 3. 构建新镜像（只改 DEBEZIUM_VER 与 tag）

`/opt/kafka-connect/docker/Dockerfile` 与安装手册 6.1 节相同，仅替换 Debezium 版本。**不要**改 `FROM` 的 `CP_VERSION`、不要改 Avro / S3 坐标。

```dockerfile
ARG CP_VERSION=7.7.0
FROM confluentinc/cp-kafka-connect:${CP_VERSION}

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

ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"
USER appuser
```

构建并推送（**新 tag，保留 `7.7.0` 供回滚**）：

```bash
cd /opt/kafka-connect/docker
export CP_VERSION=7.7.0
export DEBEZIUM_VER=2.7.4.Final
export IMAGE_TAG=7.7.0-dbz2.7.4
export ACR_REPO=lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/cp-kafka-connect-cdc

# 先确认包存在（HTTP 200）
curl -sI \
  "https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/${DEBEZIUM_VER}/debezium-connector-mysql-${DEBEZIUM_VER}-plugin.tar.gz" \
  | head -n 1

sudo docker build \
  --build-arg CP_VERSION=${CP_VERSION} \
  --build-arg DEBEZIUM_VER=${DEBEZIUM_VER} \
  --build-arg CONFLUENT_VER=${CP_VERSION} \
  -t ${ACR_REPO}:${IMAGE_TAG} .

sudo docker push ${ACR_REPO}:${IMAGE_TAG}
```

镜像内验收（构建机或预发）：

```bash
sudo docker run --rm --entrypoint bash ${ACR_REPO}:${IMAGE_TAG} -lc \
  'ls /usr/share/confluent-hub-components/debezium-connector-mysql | grep -E "2\.7\.4|mysql-binlog"'
```

期望看到 `debezium-connector-mysql-2.7.4.Final.jar`，且 `mysql-binlog-connector-java` **≥ 0.29.1**。

---

## 4. 预发验证

预发 Worker 与生产相同：`CP 7.7.0`、同一 Registry 小版本、同一阿里云 Kafka 协议。将预发 `/opt/kafka-connect/compose/.env` 的 `CONNECT_IMAGE` 改为新 tag：

```bash
CONNECT_IMAGE=lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/cp-kafka-connect-cdc:7.7.0-dbz2.7.4
```

```bash
cd /opt/kafka-connect/compose
sudo docker compose --env-file .env pull
sudo docker compose --env-file .env up -d
sudo docker compose ps
curl -sf http://127.0.0.1:8083/connector-plugins | grep MySqlConnector
```

用**非生产库**或可丢弃的预发连接器验证：

1. 现网模板 `cdc2kafka-*`（`schema_only`）能 RUNNING，binlog 位点前进。
2. 人为制造或等待一笔 **binlog 跨度 > 约 16MB** 的事务（GTID `transaction_length` 走 packed long 的触发条件），日志中**不得**再出现 `Stumbled upon long even though int expected`。
3. Avro 写 Registry、S3/OSS Sink 落盘仍成功（本轮未改 Converter / Sink）。
4. Schema Registry 探活仍 200；**不要**改 Registry 的 `CP_VERSION`。

通过后再做生产。

---

## 5. 生产滚动（Connect Worker）

安装手册第 9 节：2N 时**一次一台**。Registry **不**纳入本窗口。

1. 变更窗口内暂停对该集群的连接器配置变更（不要 PUT/DELETE connector）。
2. **不要** DELETE 钉死的 Source，**不要** 重置 `connect-offsets`。2.7 会从已提交的 binlog/GTID 位点续读，用新客户端解开原先失败的 GTID 事件。
3. 每台 Worker：

```bash
cd /opt/kafka-connect/compose
# 编辑 .env：CONNECT_IMAGE=...:7.7.0-dbz2.7.4
sudo docker compose --env-file .env pull
sudo docker compose --env-file .env up -d
sudo docker compose ps
curl -sf http://127.0.0.1:8083/
docker exec kafka-connect bash -lc \
  'ls /usr/share/confluent-hub-components/debezium-connector-mysql | grep 2.7.4'
```

4. 等待 `GET /connectors?expand=status` 中 Debezium 任务回到 `RUNNING`（`tasks.max=1` 会在 Worker 间 rebalance，允许短暂 `UNASSIGNED`）。
5. 再滚下一台。全部 Worker 的镜像 tag 一致后，禁止集群内 2.5.4 与 2.7.4 混跑。

单 Worker：同上 `pull` + `up -d`。连接器定义在 `connect-configs`，位点在 `connect-offsets`，容器重建后会自动拉起。

---

## 6. 钉死连接器恢复验收

以 `cdc2kafka-i010-e_luteos` 为例（名称按实际替换）。日志时间为容器 UTC，`collect_ts` 为 UTC。

```bash
# 任务应 RUNNING，不再每 ~18s 一次 failed to poll
curl -sf http://127.0.0.1:8083/connectors/cdc2kafka-i010-e_luteos/status

docker compose logs kafka-connect --since "15m" 2>&1 \
| grep -E 'cdc2kafka-i010-e_luteos' \
| grep -E 'failed to poll|Stumbled upon long|Committing offsets|Snapshot ended'

# 成功续读时：出现 Snapshot SKIPPED（已有 offset，正常），随后 Committing offsets 的 N>0
# 失败时：仍反复 RetriableException + GtidEventDataDeserializer
```

`cdc_binlog_offset_history` 中该 `connector_name` 的 `binlog_file`/`binlog_pos` 应开始前进，`behind_bytes` 下降。允许追赶期间 `caught_up=0`。

**禁止**：`event.processing.failure.handling.mode=skip` 跳过该 GTID（会丢整笔事务并弄乱 GTID 集合）。

---

## 7. 回滚

回滚只改 Connect 镜像 tag，Registry 无变更。

```bash
# .env
CONNECT_IMAGE=lute-registry-vpc.cn-shenzhen.cr.aliyuncs.com/rootdata/cp-kafka-connect-cdc:7.7.0

cd /opt/kafka-connect/compose
sudo docker compose --env-file .env pull
sudo docker compose --env-file .env up -d
```

2.5.4 无法解析那条大事务 GTID，回滚后该 Source **会再次钉死**。仅用于新镜像无法启动、Avro/`NoClassDefFoundError` 等插件加载失败。数据面问题优先查 2.7.4 插件是否打进镜像，而不是回退客户端。

旧 tag 保留至回滚窗口结束（安装手册第 11 节）。

---

## 8. Schema Registry（本轮明确不做）

Registry 安装手册锁定 `CP_VERSION=7.7.0`，与 Connect `CONFLUENT_VER`、Avro Converter 对齐。本故障在 Debezium binlog 客户端，**不**改：

- `/opt/schema-registry/compose/.env` 的 `CP_VERSION`
- `_schemas`、兼容性 `BACKWARD`
- SLB / 证书

Connect 滚动期间 Registry 保持服务即可。若误把 Registry 升到与 `7.7.0` 不同的小版本，Avro 序列化会出兼容问题，且与本修复无关。

---

## 9. 交付检查清单

- [ ] 变更单：Debezium `2.5.4.Final` → `2.7.4.Final`；CP / Registry / S3 仍为手册版本
- [ ] 镜像 tag `7.7.0-dbz2.7.4` 已推 ACR；旧 tag `7.7.0` 仍可 pull
- [ ] 镜像内 `mysql-binlog-connector-java` ≥ 0.29.1
- [ ] 预发：大事务 GTID 可解析；Sink 落盘正常
- [ ] 生产 Worker 全部切到新 tag，无 2.5/2.7 混部
- [ ] 未 DELETE Source、未清 offset
- [ ] 原钉死连接器 `RUNNING`，位点前进，日志无 `Stumbled upon long`
- [ ] Registry `/` 探活 200，`CP_VERSION` 未改
- [ ] 连接器 JSON 本轮未强制修改（`schema_only` 仍可用）

---

## 10. 后续（不在本窗口）

- 安装手册 Dockerfile 默认 `DEBEZIUM_VER` 改为 `2.7.4.Final`，新环境不要再装 2.5.4。
- 模板可将 `snapshot.mode` 从 `schema_only` 改为 `no_data`（2.7 推荐名，语义相同）；3.x 再单独立项。
- 全量 init 的 `initial_only` 在 2.5.4 上偶发不自动 STOPPED（见《MySQL CDC 全量初始化&校正方案》7.7 节），2.7 上需预发回归后再改运行手册。

---

## 11. 参考

- 《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](./Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》第 6、9、11 节
- 《[Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署](./Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》第 9 节
- [Debezium 2.7 发行说明（DBZ-7757）](https://debezium.io/releases/2.7/release-notes)
- [DBZ-7757](https://issues.redhat.com/browse/DBZ-7757) / [mysql-binlog-connector-java#140](https://github.com/osheroff/mysql-binlog-connector-java/issues/140)

---

*与现网 Confluent Platform 7.7.0、阿里云 Kafka 2.6.2/3.3.1、Debezium Maven 插件安装路径对齐；本轮仅修复 GTID 大事务反序列化。*
