# MySQL 8.0.36 阿里云 ECS Docker Compose 生产部署

本文档描述在阿里云 ECS（Ubuntu 22.04 LTS）上，使用 Docker Compose 部署 **MySQL 8.0.36** 的生产基线，覆盖 ECS 与 ESSD 规划、目录与权限、配置文件、密钥管理、CDC/binlog 参数、`cdc-manager` 元数据库初始化、备份恢复、主从扩展、监控与验收。

本文默认同一实例可承担以下一种或两种角色：

1. **CDC 源库**：供 Debezium MySQL Connector 读取 ROW binlog。
2. **CDC 控制面元数据库**：保存 `cdc-manager` 的实例、任务、位点、就绪状态与告警数据，默认库名为 `lute_cdc_metadata`。

> MySQL 8.0.36 是本文明确锁定的版本。生产镜像应同步到企业 ACR 并固定 digest；不要把 `mysql:8.0` 这种可漂移标签作为可重复部署依据。Docker Compose 只负责单机进程拉起，不等于数据库高可用；核心生产库优先评估阿里云 RDS/PolarDB，或按第 11 节建设独立 ECS 主从与故障切换。

与本仓库其它文档的关系：

- Kafka Connect：《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](./Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- 国内 CDC 全链路：《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》
- 控制面说明：`../cdc-manager/README.md`
- 控制面建库脚本：`../cdc-manager/sql/mysql_schema.sql`

---

## 1. 范围与部署拓扑

### 1.1 前置条件

| 项 | 要求 |
| --- | --- |
| OS | Ubuntu 22.04 LTS；其它发行版需等价调整 Docker、磁盘和 systemd 命令 |
| 容器 | Docker Engine 24+、Docker Compose 插件 v2 |
| 镜像 | 从 `m.daocloud.io/docker.io/library/mysql:8.0.36` 拉取，推送至 `lute-registry.cn-shenzhen.cr.aliyuncs.com/rootdata/mysql:8.0.36`，生产验证后固定 digest |
| 网络 | MySQL、Kafka Connect、`cdc-manager` 位于同 VPC；3306 仅向业务和运维白名单开放 |
| 存储 | 数据目录使用独立 ESSD 云盘；系统盘不承载数据库数据 |
| 时钟 | ECS 启用 chrony/systemd-timesyncd；数据库与控制面元数据统一使用 UTC |
| 备份 | 上线前完成一次备份、恢复和 binlog/PITR 演练 |

### 1.2 推荐拓扑

**最小生产基线**：1 台 ECS + 1 块独立 ESSD + 定时备份。该形态可快速恢复，但 ECS/云盘/数据库实例故障期间会中断服务。

**推荐生产形态**：

- 主库、只读从库分别部署在不同 ECS，尽量跨可用区；
- 两台 ECS 各挂独立 ESSD，不共享 `/var/lib/mysql`；
- 使用 GTID 异步复制；
- 故障切换由经验证的 DBA 流程、Orchestrator/ProxySQL 或云数据库能力完成；
- `cdc-manager`、Connect 和业务侧通过稳定 DNS/VIP 连接，不直接固化容器 IP。

不要在同一台 ECS 的一个 Compose 文件中启动“主库 + 从库”并把它称为高可用：宿主机、系统盘、Docker 和网络仍是共同故障点。

---

## 2. ECS、ESSD 与安全组

### 2.1 规格建议

| 场景 | ECS 起步规格 | 数据盘建议 | 说明 |
| --- | --- | --- | --- |
| 仅 `cdc-manager` 元数据库 | 4 vCPU / 16 GiB | 200 GiB ESSD PL1 | 位点历史、告警和任务表增长后再按监控扩容 |
| 中小型 CDC 源库 | 8 vCPU / 32 GiB | 500 GiB～1 TiB ESSD PL1/PL2 | 以业务 TPS、热数据和 binlog 保留量压测 |
| 高吞吐源库 | 16 vCPU / 64 GiB 起 | 独立高 IOPS ESSD | 优先 RDS/PolarDB 或经验证的物理机/云盘架构 |

容量至少包含：

```text
数据文件 + 索引 + 临时空间 + 未来增长 + binlog 保留 + 备份中转 + 30% 安全余量
```

binlog 粗略容量可按“峰值每小时 binlog × 保留小时数 × 1.2”估算。CDC 消费停滞时，保留窗口必须覆盖最长故障恢复时间，否则 Debezium 位点对应的 binlog 被清理后只能重新初始化。

### 2.2 云盘挂载

设备名以 ECS 控制台为准，以下仅示例：

```bash
sudo mkfs.xfs /dev/vdb
sudo mkdir -p /data/mysql
sudo blkid /dev/vdb

# 将实际 UUID 写入 /etc/fstab；不要直接依赖可能变化的 /dev/vdb 名称
UUID=<实际UUID> /data/mysql xfs defaults,noatime 0 2

sudo mount -a
findmnt /data/mysql
```

生产启用阿里云云盘自动快照策略，但快照不能替代数据库一致性备份和恢复演练。

### 2.3 安全组

| 方向 | 端口 | 来源 / 目的 |
| --- | --- | --- |
| 入站 | 3306 | `cdc-manager`、Kafka Connect、业务应用、受控运维网段 |
| 入站 | 22 | 仅堡垒机/运维网段；优先云助手或企业运维通道 |
| 出站 | 443 | ACR、备份对象存储、监控平台 |
| 出站 | DNS/NTP | 企业 DNS 与时间服务 |

要求：

- 禁止 `0.0.0.0/0` 暴露 3306；
- Compose 端口绑定 ECS **私网 IP**，不要绑定公网 IP；
- 数据库账号 host、ECS 安全组、操作系统防火墙三层同时收敛；
- 跨 VPC/公网链路必须使用 TLS，并验证 CA 与主机名。

---

## 3. 安装 Docker

阿里云中国内地 ECS 访问 `download.docker.com` 可能出现 TLS reset。本文优先使用阿里云 Docker CE 镜像源；企业环境可替换为组织审批的内部 apt/ACR 镜像源。

> 复制命令时只复制下面代码块中的纯文本 URL。不要把 Markdown 的 `[URL](URL)` 或转义后的 `\|` 粘贴进 Shell。

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg

sudo install -m 0755 -d /etc/apt/keyrings

# 清理由前一次 curl 失败产生的空/无效 key 文件
sudo rm -f /etc/apt/keyrings/docker.gpg

# 阿里云 Docker CE 镜像源 GPG key
curl --retry 5 --retry-delay 3 --connect-timeout 15 -fsSL \
  https://mirrors.aliyun.com/docker-ce/linux/ubuntu/gpg \
  | sudo gpg --dearmor --yes -o /etc/apt/keyrings/docker.gpg
sudo chmod a+r /etc/apt/keyrings/docker.gpg

# 确认 key 文件不是空文件
test -s /etc/apt/keyrings/docker.gpg

. /etc/os-release
echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://mirrors.aliyun.com/docker-ce/linux/ubuntu \
  ${VERSION_CODENAME} stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null

sudo apt-get update
sudo apt-get install -y \
  docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"

# 当前会话可临时刷新 docker 组；生产 SSH 会话也可直接退出后重新登录
newgrp docker

docker version
docker compose version
```

若 `mirrors.aliyun.com` 也不可达，先检查 ECS DNS、默认路由、NAT/公网带宽和安全组出站 443，不要继续执行 `gpg --dearmor`。也可使用 Ubuntu 仓库中的 Docker 包作为应急方案：

```bash
sudo rm -f /etc/apt/sources.list.d/docker.list
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
```

安装后必须以 `docker compose version` 验证 Compose v2；如果发行版仓库不提供 `docker-compose-v2`，应修复企业/阿里云 Docker CE apt 源，而不是下载来源不明的二进制。

Docker 数据根目录不要与 MySQL 数据目录混在同一个小系统盘上。若 Docker 也迁移到数据盘，需单独规划容量和 IOPS，避免镜像、容器日志抢占数据库空间。

---

## 4. 目录、镜像与密钥

### 4.1 目录布局

```bash
sudo mkdir -p \
  /opt/mysql/compose \
  /opt/mysql/conf.d \
  /opt/mysql/secrets \
  /opt/mysql/initdb \
  /data/mysql/data \
  /data/mysql/logs \
  /data/mysql/backup
```

| 路径 | 用途 |
| --- | --- |
| `/opt/mysql/compose/` | `docker-compose.yml` 与不含密码的 `.env` |
| `/opt/mysql/conf.d/` | 只读挂载的 MySQL 配置 |
| `/opt/mysql/secrets/` | root、应用账号密码文件，不提交 Git |
| `/opt/mysql/initdb/` | 仅首次空数据目录执行的初始化脚本 |
| `/data/mysql/data/` | InnoDB、系统库、redo、undo、binlog |
| `/data/mysql/logs/` | error log、slow log |
| `/data/mysql/backup/` | 临时备份落地点；最终应复制到异机/OSS |

### 4.2 从 DaoCloud 拉取并推送到 ACR

国内 ECS 不直接依赖 Docker Hub。本方案固定从 DaoCloud 代理地址拉取 MySQL 8.0.36，再将同一镜像标记并推送到深圳 ACR：

```text
源镜像：m.daocloud.io/docker.io/library/mysql:8.0.36
目标镜像：lute-registry.cn-shenzhen.cr.aliyuncs.com/rootdata/mysql:8.0.36
```

执行前先在 ACR 控制台创建 `rootdata/mysql` 仓库，并确认当前 ECS 架构：

```bash
uname -m
# x86_64 使用 linux/amd64；aarch64/arm64 使用 linux/arm64
```

在 ECS 或其它能够访问 DaoCloud 和 ACR 的 Docker 主机执行：

```bash
(
set -euo pipefail

SOURCE_IMAGE=m.daocloud.io/docker.io/library/mysql:8.0.36
TARGET_IMAGE=lute-registry.cn-shenzhen.cr.aliyuncs.com/rootdata/mysql:8.0.36
TARGET_PLATFORM=linux/amd64       # 按部署 ECS 的 uname -m 调整
ACR_HOST=lute-registry.cn-shenzhen.cr.aliyuncs.com

# 先拉取并检查源镜像；pull 失败时不会继续 tag、push 或 chown
docker pull --platform "${TARGET_PLATFORM}" "${SOURCE_IMAGE}"
docker image inspect "${SOURCE_IMAGE}" \
  --format 'id={{.Id}} platform={{.Os}}/{{.Architecture}}'

# 使用 ACR 控制台提供的用户名，交互输入密码
docker login "${ACR_HOST}" --username '<ACR用户名>'
docker tag "${SOURCE_IMAGE}" "${TARGET_IMAGE}"
docker push "${TARGET_IMAGE}"

docker image inspect "${TARGET_IMAGE}" \
  --format '{{range .RepoDigests}}{{println .}}{{end}}'
docker logout "${ACR_HOST}"
)
```

如果通过密码管理器或 CI 登录，可使用 `--password-stdin`；不要把密码提交到 Git、写进命令行参数或长期保存在环境文件中。

推送完成后，从目标 ACR 镜像执行 UID/GID 检查和目录授权：

```bash
(
set -euo pipefail

MYSQL_IMAGE=lute-registry.cn-shenzhen.cr.aliyuncs.com/rootdata/mysql:8.0.36
ACR_HOST=lute-registry.cn-shenzhen.cr.aliyuncs.com

# 私有仓库需要登录；已登录且凭据有效时可省略
# docker login "${ACR_HOST}" --username '<ACR用户名>'
docker pull "${MYSQL_IMAGE}"

docker image inspect "${MYSQL_IMAGE}" \
  --format 'id={{.Id}} platform={{.Os}}/{{.Architecture}}{{println}}{{range .RepoDigests}}{{println .}}{{end}}'

MYSQL_UID=$(docker run --rm "${MYSQL_IMAGE}" id -u mysql)
MYSQL_GID=$(docker run --rm "${MYSQL_IMAGE}" id -g mysql)
echo "mysql uid=${MYSQL_UID}, gid=${MYSQL_GID}"

sudo chown -R "${MYSQL_UID}:${MYSQL_GID}" /data/mysql/data /data/mysql/logs
sudo chmod 750 /data/mysql/data /data/mysql/logs /data/mysql/backup
sudo chmod 750 /opt/mysql/secrets
)
```

首次验证后，将 `docker image inspect` 输出中属于 ACR 的 `仓库@sha256:...` 写入 `.env`，例如：

```text
MYSQL_IMAGE=lute-registry.cn-shenzhen.cr.aliyuncs.com/rootdata/mysql@sha256:<已验证的ACR镜像digest>
```

升级时显式修改版本或 digest，禁止后台自动漂移。若 ACR 暂时不可用，可从 DaoCloud 源镜像制作离线包：

```bash
TARGET_PLATFORM=linux/amd64       # 按 ECS 架构调整
SOURCE_IMAGE=m.daocloud.io/docker.io/library/mysql:8.0.36

docker pull --platform "${TARGET_PLATFORM}" "${SOURCE_IMAGE}"
docker save "${SOURCE_IMAGE}" | gzip > mysql-8.0.36-linux-amd64.tar.gz
sha256sum mysql-8.0.36-linux-amd64.tar.gz \
  > mysql-8.0.36-linux-amd64.tar.gz.sha256
```

通过受控通道把两个文件传到 ECS，在 ECS 校验并导入：

```bash
sha256sum -c mysql-8.0.36-linux-amd64.tar.gz.sha256
gunzip -c mysql-8.0.36-linux-amd64.tar.gz | docker load

docker image inspect m.daocloud.io/docker.io/library/mysql:8.0.36
MYSQL_IMAGE=m.daocloud.io/docker.io/library/mysql:8.0.36

MYSQL_UID=$(docker run --rm "${MYSQL_IMAGE}" id -u mysql)
MYSQL_GID=$(docker run --rm "${MYSQL_IMAGE}" id -g mysql)
sudo chown -R "${MYSQL_UID}:${MYSQL_GID}" /data/mysql/data /data/mysql/logs
sudo chmod 750 /data/mysql/data /data/mysql/logs /data/mysql/backup
sudo chmod 750 /opt/mysql/secrets
```

离线导入只适合临时恢复部署能力；生产 Compose 应使用已推送到 ACR 的目标镜像，并在验证后固定 digest。

### 4.3 密钥文件

```bash
openssl rand -base64 36 | tr -d '\n' | sudo tee /opt/mysql/secrets/mysql_root_password >/dev/null
openssl rand -base64 36 | tr -d '\n' | sudo tee /opt/mysql/secrets/mysql_cdc_password >/dev/null
sudo chown root:root /opt/mysql/secrets/*
sudo chmod 600 /opt/mysql/secrets/*
```

注意：

- Compose secrets 在单机模式本质上仍是宿主机文件挂载，应依赖宿主机权限、云盘加密和运维审计保护；
- `MYSQL_ROOT_PASSWORD_FILE`、`MYSQL_PASSWORD_FILE` **只在空数据目录首次初始化时生效**；后续修改文件不会自动修改数据库内密码；
- 密码轮换必须执行 `ALTER USER`，再同步更新 secret 文件和客户端配置；
- 不要把密码写进 `docker-compose.yml`、`.env`、Shell history 或 Git。

---

## 5. MySQL 生产配置

创建 `/opt/mysql/conf.d/zz-production.cnf`：

```ini
[client]
default-character-set = utf8mb4

[mysqld]
# ─── 基础 ────────────────────────────────────────────────
server_id = 1001
port = 3306
bind_address = 0.0.0.0
skip_name_resolve = ON
default_time_zone = +00:00
character_set_server = utf8mb4
collation_server = utf8mb4_unicode_ci
max_connections = 500
max_allowed_packet = 128M
open_files_limit = 65535
table_open_cache = 4096
thread_cache_size = 100
local_infile = OFF

# ─── InnoDB：以下按 8 vCPU / 32 GiB ECS、24 GiB 容器上限示例 ─────
innodb_buffer_pool_size = 16G
innodb_buffer_pool_instances = 8
innodb_redo_log_capacity = 8G
innodb_flush_method = O_DIRECT
innodb_flush_log_at_trx_commit = 1
innodb_io_capacity = 2000
innodb_io_capacity_max = 4000
innodb_file_per_table = ON

# ─── CDC / GTID / binlog ─────────────────────────────────
log_bin = mysql-bin
binlog_format = ROW
binlog_row_image = FULL
binlog_expire_logs_seconds = 1209600
sync_binlog = 1
gtid_mode = ON
enforce_gtid_consistency = ON
log_replica_updates = ON
binlog_transaction_compression = OFF

# ─── 日志与诊断 ──────────────────────────────────────────
log_error = /var/log/mysql/error.log
log_timestamps = UTC
slow_query_log = ON
slow_query_log_file = /var/log/mysql/slow.log
long_query_time = 1
log_queries_not_using_indexes = OFF
performance_schema = ON
```

权限：

```bash
sudo chown root:root /opt/mysql/conf.d/zz-production.cnf
sudo chmod 640 /opt/mysql/conf.d/zz-production.cnf
```

关键说明：

1. `server_id` 在复制拓扑中必须唯一；不要与其它 MySQL 实例重复。
2. Debezium 源库使用 `ROW + FULL`，不要改为 `STATEMENT`/`MIXED`；`binlog_transaction_compression` 保持关闭，避免连接器不支持压缩事务事件。
3. `binlog_expire_logs_seconds=1209600` 为 14 天示例，应按磁盘容量与最坏恢复时长调整，并监控实际 binlog 生成速度。
4. `innodb_buffer_pool_size` 不应机械照抄。专用数据库主机通常可从容器内存上限的 60%～70% 起步，同时为连接、临时表、Performance Schema、备份和 OS 留足空间。
5. `innodb_io_capacity` 必须根据 ESSD 规格和实测 IOPS 调整，过大可能制造突发刷盘延迟。
6. `default_time_zone=+00:00` 与 `cdc-manager` 的 UTC `DATETIME` 约定一致。若该实例同时承载依赖会话默认时区的业务，应用应显式设置会话时区，并在变更前回归测试。
7. 不设置 `lower_case_table_names`。该参数与初始化时的数据字典绑定，跨平台迁移前必须单独评估。

如果实例仅用作 `cdc-manager` 元数据库，也建议保留 binlog 和 GTID，以支持审计、PITR 和未来主从；如容量压力较大，可缩短保留时间，但不能在没有备份策略的情况下关闭 binlog。

---

## 6. Docker Compose 编排

### 6.1 `/opt/mysql/compose/.env`

```bash
# 使用第 4.2 节已推送到 ACR 的目标镜像；验证后替换为 @sha256 digest
MYSQL_IMAGE=lute-registry.cn-shenzhen.cr.aliyuncs.com/rootdata/mysql:8.0.36

# 必须是本机 ECS 私网 IP；不要写公网 IP
MYSQL_BIND_IP=172.17.23.10
MYSQL_PORT=3306

MYSQL_DATABASE=lute_cdc_metadata
MYSQL_USER=cdc

# 与第 5 节 innodb_buffer_pool_size 配套调整
MYSQL_CPU_LIMIT=8
MYSQL_MEMORY_LIMIT=24g
```

```bash
sudo chown root:docker /opt/mysql/compose/.env
sudo chmod 640 /opt/mysql/compose/.env
```

### 6.2 `/opt/mysql/compose/docker-compose.yml`

```yaml
services:
  mysql:
    image: ${MYSQL_IMAGE}
    container_name: mysql80
    hostname: mysql80
    restart: unless-stopped
    init: true
    ports:
      - "${MYSQL_BIND_IP}:${MYSQL_PORT}:3306"
    environment:
      TZ: UTC
      MYSQL_ROOT_PASSWORD_FILE: /run/secrets/mysql_root_password
      MYSQL_DATABASE: ${MYSQL_DATABASE}
      MYSQL_USER: ${MYSQL_USER}
      MYSQL_PASSWORD_FILE: /run/secrets/mysql_cdc_password
    secrets:
      - mysql_root_password
      - mysql_cdc_password
    volumes:
      - /data/mysql/data:/var/lib/mysql
      - /data/mysql/logs:/var/log/mysql
      - /opt/mysql/conf.d/zz-production.cnf:/etc/mysql/conf.d/zz-production.cnf:ro
      - /opt/mysql/initdb:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test:
        - CMD-SHELL
        - >-
          mysql --protocol=TCP -h 127.0.0.1 -uroot
          -p"$$(cat /run/secrets/mysql_root_password)"
          -Nse "SELECT 1" >/dev/null 2>&1
      interval: 20s
      timeout: 5s
      retries: 10
      start_period: 90s
    stop_grace_period: 2m
    shm_size: 1g
    cpus: ${MYSQL_CPU_LIMIT}
    mem_limit: ${MYSQL_MEMORY_LIMIT}
    ulimits:
      nofile:
        soft: 65535
        hard: 65535
    logging:
      driver: json-file
      options:
        max-size: 100m
        max-file: "5"

secrets:
  mysql_root_password:
    file: /opt/mysql/secrets/mysql_root_password
  mysql_cdc_password:
    file: /opt/mysql/secrets/mysql_cdc_password
```

说明：

- 数据、配置、日志和密钥均使用绝对路径，避免从错误工作目录启动时挂载到意外位置；
- 不为容器设置 `privileged`，不挂载 Docker socket；
- 不手工指定容器 `user`，官方 entrypoint 首次初始化需要完成目录检查后再降权；
- `depends_on` 只能表达启动顺序，不能替代客户端重试。`cdc-manager` 和 Connect 必须有连接重试/连接池回收策略；
- 容器日志只保留 entrypoint/stdout，MySQL error/slow log 在 `/data/mysql/logs`，两处都要设置采集和保留策略。

---

## 7. 首次启动与验收

### 7.1 启动前检查

```bash
cd /opt/mysql/compose

docker compose config
sudo test -s /opt/mysql/secrets/mysql_root_password
sudo test -s /opt/mysql/secrets/mysql_cdc_password
sudo test -w /data/mysql/data
sudo test -w /data/mysql/logs
df -h /data/mysql
docker compose pull
```

确认 `docker compose config` 展开后的 `ports` 是私网 IP，且输出中没有明文密码。

### 7.2 首次启动

```bash
cd /opt/mysql/compose
docker compose up -d
docker compose ps
docker compose logs --tail=200 mysql
```

首次初始化时间取决于云盘性能。只有在 healthcheck 为 `healthy` 后再执行建库、授权和应用启动。

### 7.3 基础验收

```bash
cd /opt/mysql/compose

docker compose exec mysql sh -c '
  exec mysql -uroot -p"$(cat /run/secrets/mysql_root_password)" -e "
    SELECT VERSION() AS version, @@server_id AS server_id, @@time_zone AS time_zone;
    SHOW VARIABLES WHERE Variable_name IN (
      '\''log_bin'\'', '\''binlog_format'\'', '\''binlog_row_image'\'',
      '\''binlog_expire_logs_seconds'\'', '\''gtid_mode'\'',
      '\''enforce_gtid_consistency'\'', '\''max_connections'\''
    );
    SHOW MASTER STATUS;
  "
'
```

期望：

- `VERSION()` 为 `8.0.36`；
- `log_bin=ON`；
- `binlog_format=ROW`；
- `binlog_row_image=FULL`；
- `gtid_mode=ON`、`enforce_gtid_consistency=ON`；
- `server_id` 与规划一致；
- 容器为 `healthy`，error log 无持续报错。

### 7.4 重启与开机自启验证

```bash
docker compose restart mysql
docker compose ps
sudo systemctl is-enabled docker
```

Compose 的 `restart: unless-stopped` 在 Docker 服务恢复后自动拉起容器。仍需验证 ECS 重启后云盘已先挂载；`/etc/fstab` 应使用 UUID 并保持失败关闭；不要为数据库数据盘配置会让挂载失败后继续启动 Docker 的 `nofail`。通过开机演练确认数据盘先于 Docker 就绪，避免在系统盘同名空目录上初始化新实例。

---

## 8. 初始化 `cdc-manager` 元数据库

`MYSQL_DATABASE=lute_cdc_metadata` 和 `MYSQL_USER=cdc` 会在**空数据目录首次启动**时创建数据库和用户，并对该数据库授权。随后执行仓库中的建表/种子脚本：

```bash
cd /opt/mysql/compose

docker compose exec -T mysql sh -c '
  exec mysql -ucdc -p"$(cat /run/secrets/mysql_cdc_password)"
' < /opt/databricks-cdc/cdc-manager/sql/mysql_schema.sql
```

校验：

```bash
docker compose exec mysql sh -c '
  exec mysql -ucdc -p"$(cat /run/secrets/mysql_cdc_password)" \
    -D lute_cdc_metadata -e "
      SELECT COUNT(*) AS table_count
      FROM information_schema.tables
      WHERE table_schema = '\''lute_cdc_metadata'\'';
      SELECT name, role FROM cdc_connector_template ORDER BY name;
    "
'
```

`cdc-manager/.env` 示例：

```bash
MYSQL_DSN=mysql+pymysql://cdc:<URL编码后的密码>@172.17.23.10:3306/lute_cdc_metadata?charset=utf8mb4
MYSQL_POOL_SIZE=10
MYSQL_MAX_OVERFLOW=20
MYSQL_POOL_TIMEOUT_SEC=10
MYSQL_POOL_RECYCLE_SEC=3600
```

注意：

- DSN 中的特殊字符必须 URL 编码；不要直接把原始密码拼进 URL；
- 单个 `cdc-manager` 进程最大连接数为 `MYSQL_POOL_SIZE + MYSQL_MAX_OVERFLOW`；多 worker 时再乘 worker 数，并为 DBA、备份、监控和其它应用预留连接；
- 初始化脚本可重复执行的部分使用 `IF NOT EXISTS`/幂等种子，但生产升级仍应先备份并按 `cdc-manager/README.md` 的迁移说明执行；
- `cdc` 账号只需对 `lute_cdc_metadata.*` 有权限，不授予全局管理权限。

---

## 9. 创建 Debezium CDC 账号

仅当该 MySQL 实例作为 Debezium 源库时执行。先限制允许连接的 Connect ECS 子网，再授权：

```sql
CREATE USER 'debezium'@'172.17.24.%'
  IDENTIFIED BY '<从密钥系统生成并下发的强密码>';

GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE,
      REPLICATION CLIENT, LOCK TABLES
ON *.* TO 'debezium'@'172.17.24.%';

SHOW GRANTS FOR 'debezium'@'172.17.24.%';
```

权限说明：

- `SELECT`：读取快照数据；若安全要求更高，可按业务 schema/table 精细授权，但新增表时必须同步维护；
- `RELOAD`、`LOCK TABLES`：用于需要锁的快照流程；本仓库常规增量模板为 `snapshot.locking.mode=none`，保留权限便于初始化和故障处置；
- `REPLICATION SLAVE`、`REPLICATION CLIENT`：读取 binlog 和查询复制/binlog 状态；
- 不授予 `SUPER`、`FILE`、`PROCESS`、`CREATE USER` 或 DDL 权限；
- 不使用 root 运行 Connector。

连接器验收前执行：

```sql
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
SHOW VARIABLES LIKE 'binlog_row_image';
SHOW VARIABLES LIKE 'binlog_expire_logs_seconds';
SHOW BINARY LOGS;
SHOW MASTER STATUS;
```

然后使用 `debezium` 账号从 Kafka Connect ECS 测试 3306 连通和 TLS/认证，最后再创建 Connector。连接器 `database.server.id` 由本项目控制面统一分配，不要与 MySQL `server_id` 或其它复制客户端 ID 冲突。

### 9.1 TLS（生产推荐）

MySQL 容器首次初始化后通常可生成自签名 TLS 材料，但生产跨主机连接建议使用企业 CA 签发证书并挂载到专用只读目录，在配置中显式设置 `ssl_ca`、`ssl_cert`、`ssl_key`，随后：

```sql
SHOW VARIABLES LIKE 'have_ssl';
ALTER USER 'debezium'@'172.17.24.%' REQUIRE SSL;
```

同时在 Debezium Connector 配置中设置与证书体系匹配的 `database.ssl.mode` 和信任库。启用 `REQUIRE SSL` 前必须先完成 Connect 侧联调，否则会直接中断采集。

---

## 10. 操作系统与运行参数

### 10.1 内核基线

创建 `/etc/sysctl.d/99-mysql.conf`：

```conf
vm.swappiness = 1
fs.file-max = 1048576
```

应用：

```bash
sudo sysctl --system
```

数据库专用 ECS 建议关闭 Transparent Huge Pages，并通过 systemd 单元持久化，而不是只执行一次临时命令。变更前按企业内核基线验证。

### 10.2 时间同步

```bash
timedatectl status
systemctl status systemd-timesyncd --no-pager || systemctl status chrony --no-pager
```

MySQL 日志和控制面 `DATETIME` 使用 UTC；业务分区时间仍由本项目 `PARTITION_TIMEZONE`、Sink `timezone`、OSS `hr=` 和 Dataphin 调度共同定义，不要用 ECS 本地时区替代业务时区配置。

### 10.3 连接数规划

```text
max_connections >=
  cdc-manager 进程数 × (pool_size + max_overflow)
  + Kafka Connect/Debezium 连接
  + 业务应用连接池
  + 备份、监控、DBA 预留
```

不要只提高 `max_connections` 而不核算每连接内存、线程和应用连接池。连接数达到 70%/85% 时应告警并定位连接泄漏或慢 SQL。

---

## 11. 主从与高可用扩展

Docker Compose 单机部署不提供自动故障转移。若采用两台 ECS，至少完成以下设计。

### 11.1 从库附加配置

从库使用独立数据盘、独立 Compose 和唯一 `server_id`，额外挂载 `/opt/mysql/conf.d/zz-replica.cnf`：

```ini
[mysqld]
server_id = 1002
read_only = ON
super_read_only = ON
relay_log = relay-bin
relay_log_recovery = ON
skip_replica_start = ON
```

主库创建复制账号，host 限制为从库私网地址/子网：

```sql
CREATE USER 'repl'@'172.17.23.11' IDENTIFIED BY '<强密码>';
GRANT REPLICATION SLAVE ON *.* TO 'repl'@'172.17.23.11';
```

通过一致性备份初始化从库后，使用 GTID 自动定位：

```sql
CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = '172.17.23.10',
  SOURCE_PORT = 3306,
  SOURCE_USER = 'repl',
  SOURCE_PASSWORD = '<强密码>',
  SOURCE_AUTO_POSITION = 1,
  GET_SOURCE_PUBLIC_KEY = 1;

START REPLICA;
SHOW REPLICA STATUS\G
```

若配置 TLS，应改为验证 CA 的复制连接，不依赖 `GET_SOURCE_PUBLIC_KEY` 作为传输安全方案。

### 11.2 切换要求

上线前必须书面化并演练：

1. 如何确认旧主不可写，防止双主；
2. 如何检查从库 `Seconds_Behind_Source`、SQL/IO thread、GTID 缺口；
3. 如何提升从库、关闭 `read_only/super_read_only`；
4. 如何切换 DNS/VIP/代理；
5. 如何让 Debezium 在主库地址变化后安全恢复，而不重复初始化；
6. 如何把旧主重新作为从库接回；
7. RPO/RTO、决策人和回滚条件。

只部署从库但没有仲裁、fencing、切换和回切流程，仍不构成可用的 HA 方案。

---

## 12. 备份、恢复与 PITR

### 12.1 备份原则

采用“数据库备份 + binlog + 异地副本”组合：

- 小型 `lute_cdc_metadata`：每日逻辑全备，binlog 连续保留并异地复制；
- 大型源库：使用与 MySQL 8.0.36 验证兼容的物理热备工具，定期全备 + 增量备份；
- 备份文件加密后上传 OSS，并启用生命周期与不可变/防误删策略；
- 至少每季度在隔离环境执行完整恢复和 PITR 演练；
- ECS 云盘快照作为补充，不作为唯一数据库备份。

### 12.2 `cdc-manager` 元数据库逻辑备份示例

```bash
cd /opt/mysql/compose
BACKUP=/data/mysql/backup/lute_cdc_metadata_$(date -u +%Y%m%dT%H%M%SZ).sql

docker compose exec -T mysql sh -c '
  exec mysqldump -ucdc -p"$(cat /run/secrets/mysql_cdc_password)" \
    --single-transaction \
    --quick \
    --routines \
    --events \
    --triggers \
    --hex-blob \
    --no-tablespaces \
    --set-gtid-purged=OFF \
    lute_cdc_metadata
' > "${BACKUP}"

gzip "${BACKUP}"
sha256sum "${BACKUP}.gz" > "${BACKUP}.gz.sha256"
```

将 `.gz` 和校验文件复制到异机/OSS。若备份脚本失败、文件为 0 字节或上传失败，必须告警。

### 12.3 恢复演练

恢复必须在独立 MySQL 实例或隔离库中验证：

```bash
docker compose exec mysql sh -c '
  exec mysql -uroot -p"$(cat /run/secrets/mysql_root_password)" \
    -e "CREATE DATABASE IF NOT EXISTS lute_cdc_metadata_restore \
        DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
'

gunzip -c /path/to/lute_cdc_metadata_*.sql.gz \
  | docker compose exec -T mysql sh -c '
      exec mysql -uroot -p"$(cat /run/secrets/mysql_root_password)" \
        lute_cdc_metadata_restore
    '
```

验收至少包括：表数量、关键表行数、模板 JSON、最新 connector/offset/readiness 记录、应用只读查询和必要的写入回滚测试。PITR 还需基于全备 GTID/binlog 位点回放到目标时间，并验证没有越过误操作时间点。

---

## 13. 监控与告警

### 13.1 必监控项

| 类别 | 指标 / 检查 | 建议告警 |
| --- | --- | --- |
| 存储 | `/data/mysql` 使用率、inode、IOPS、吞吐、await | 70% 预警、80% 高、90% 严重；IO 延迟按 ESSD 基线 |
| 可用性 | 容器状态、healthcheck、3306、`SELECT 1` | 连续 2～3 个周期失败 |
| 连接 | `Threads_connected`、`Max_used_connections`、连接错误 | 使用率 70%/85% |
| InnoDB | buffer pool 命中、脏页、redo、行锁等待、死锁 | 按业务基线和趋势 |
| SQL | 慢查询数量、P95/P99、临时表、全表扫描 | 按 SLO 与基线 |
| binlog | 每小时增量、最早/最新文件、剩余磁盘、保留天数 | 保留窗口低于恢复目标立即告警 |
| CDC | Debezium 位点推进、连接器状态、source lag | 与 `cdc-manager` 停滞检测联动 |
| 复制 | IO/SQL thread、复制延迟、错误、GTID 缺口 | thread 非运行或延迟超阈值 |
| 备份 | 最近成功时间、文件大小、校验、上传、恢复演练 | 超过备份周期或校验失败 |

### 13.2 日志轮转

MySQL slow/error log 写入宿主机文件，不受 Docker `json-file` 轮转控制。应使用 logrotate 或日志采集 Agent 管理 `/data/mysql/logs/*.log`，轮转后通过 `mysqladmin flush-logs` 或 MySQL 日志刷新机制安全重开文件；不要直接长期 `copytruncate` 大日志而不做压测。

### 13.3 常用检查

```sql
SHOW GLOBAL STATUS LIKE 'Threads_connected';
SHOW GLOBAL STATUS LIKE 'Max_used_connections';
SHOW GLOBAL STATUS LIKE 'Created_tmp_disk_tables';
SHOW GLOBAL STATUS LIKE 'Innodb_buffer_pool%';
SHOW ENGINE INNODB STATUS\G
SHOW BINARY LOGS;
SELECT @@GLOBAL.gtid_executed;
```

---

## 14. 升级与变更

1. 在测试环境用生产数据量级验证目标版本、SQL、连接器和备份工具；
2. 完成全备，确认 binlog 和恢复点；
3. 记录当前镜像 digest、配置和 `SHOW VARIABLES`；
4. 若有从库，优先滚动升级从库并观察，再计划主从切换；
5. 单机实例需安排维护窗，`docker compose down` 时**禁止**附带 `-v`；
6. 修改 `.cnf` 后先用候选容器验证配置，再重启；
7. 升级完成后复核版本、GTID、binlog、字符集、时区、应用写入、Debezium 位点和备份任务；
8. 不执行跨大版本原地回退。回退依赖升级前备份恢复或已验证的蓝绿方案。

配置变更前可验证：

```bash
docker run --rm \
  -v /opt/mysql/conf.d/zz-production.cnf:/etc/mysql/conf.d/zz-production.cnf:ro \
  "$(grep '^MYSQL_IMAGE=' /opt/mysql/compose/.env | cut -d= -f2-)" \
  mysqld --validate-config
```

对于 MySQL 8.0.36 不识别的参数，容器会在启动阶段失败。必须先在测试环境和候选镜像上执行验证。

---

## 15. 常见故障

### 15.1 容器反复重启

```bash
docker compose ps
docker compose logs --tail=300 mysql
sudo tail -n 300 /data/mysql/logs/error.log
sudo ls -ld /data/mysql/data /data/mysql/logs
```

常见原因：目录 UID/GID 不匹配、配置参数拼写错误、数据盘未挂载、磁盘满、已有数据目录与镜像版本不兼容。

### 15.2 修改 secret 后密码未变化

这是官方 entrypoint 的预期行为：初始化环境变量只处理空数据目录。应登录数据库执行：

```sql
ALTER USER 'cdc'@'%' IDENTIFIED BY '<新密码>';
```

随后原子替换宿主机 secret 文件，更新 `cdc-manager` DSN，并滚动重启客户端。账号 host 以实际 `mysql.user` 为准。

### 15.3 Debezium 报找不到 binlog

1. 查看连接器记录的 `file/pos` 或 GTID；
2. 执行 `SHOW BINARY LOGS`，确认目标文件是否仍存在；
3. 若已被 purge，不要盲目反复重启；按全量初始化/校正方案重新建立一致性快照；
4. 增加 binlog 保留时间或磁盘容量，并修复消费停滞告警。

### 15.4 ECS 重启后出现“全新数据库”

优先检查 `/data/mysql` 云盘是否挂载。若数据盘未挂载，Docker 可能在系统盘同名目录创建新数据目录。立即停止容器，挂载正确云盘后核对数据；不要在两个目录之间直接覆盖复制正在使用的数据文件。

---

## 16. 交付检查清单

- [ ] ECS 使用私网地址，3306 未暴露公网
- [ ] MySQL 镜像固定为 `8.0.36`，生产已同步 ACR 并记录 digest
- [ ] 数据、日志位于独立 ESSD，`fstab` 使用 UUID，重启挂载已验证
- [ ] 密钥文件权限为 `600`，未写入 Compose、`.env` 或 Git
- [ ] `server_id` 唯一，`log_bin=ON`、`ROW`、`FULL`、GTID 开启
- [ ] binlog 容量和保留窗口覆盖最坏恢复时间
- [ ] `innodb_buffer_pool_size`、容器内存和 ECS 内存三者留有余量
- [ ] Compose healthcheck 为 healthy，ECS 重启后可恢复
- [ ] `cdc-manager` schema 与 Connector 模板初始化完成
- [ ] `cdc-manager` 连接池总量未超过 MySQL 连接预算
- [ ] Debezium 使用专用最小权限账号，未使用 root
- [ ] error/slow log、磁盘、连接、binlog、复制和备份均有监控告警
- [ ] 数据库备份已复制到异机/OSS，校验和成功
- [ ] 已在隔离环境完成恢复和 PITR 演练
- [ ] 若部署从库，已演练 fencing、提升、DNS/VIP 切换与回切
- [ ] 已记录配置、镜像 digest、账号归属、RPO/RTO 和应急联系人

---

## 17. 参考

- [MySQL 8.0 Reference Manual：Using MySQL as a Docker Container](https://dev.mysql.com/doc/refman/8.0/en/linux-installation-docker.html)
- [MySQL 8.0 Reference Manual：Binary Logging Options and Variables](https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html)
- [MySQL 8.0 Reference Manual：GTID Options and Variables](https://dev.mysql.com/doc/refman/8.0/en/replication-options-gtids.html)
- [MySQL 8.0 Reference Manual：Privileges Provided by MySQL](https://dev.mysql.com/doc/refman/8.0/en/privileges-provided.html)
- [Docker Official Image：mysql](https://hub.docker.com/_/mysql)
- [DaoCloud 社区镜像站](https://docs.daocloud.io/community/mirror/)
- [Docker CLI：docker image save](https://docs.docker.com/reference/cli/docker/image/save/)
- [Docker CLI：docker image load](https://docs.docker.com/reference/cli/docker/image/load/)
- 《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](./Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》
- 《[MySQL CDC 全量初始化&校正方案](./MySQL%20CDC%20全量初始化%26校正方案.md)》

---

*文档版本：2026-09-24。本文按兼容性要求固定 MySQL 8.0.36，并不表示该版本是当前最新补丁；若无强制版本约束，应通过安全评审选择仍受支持且包含最新安全修复的版本。*
