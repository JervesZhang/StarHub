# Schema 元数据 MySQL 统一切换与验收手册

日期：2026-12-15（Asia/Shanghai）

## 0. 状态与安全边界

控制面 MySQL 是唯一 schema 元数据源；不保留旧运行模式、开关、双写或自动回退。先在测试环境进行真实验收及迁移预演，通过后才申请上线停止窗口并迁移数据。本手册不是环境执行记录；本次未执行真实环境 DDL、历史导入、数据回填、业务表重建、Dataphin 任务重发或 Git 提交。

**不能只部署 ingestion writer，也不能混用新旧模板。** 后端查询、实例 ingestion、各库 evolve/ODS/DWD，以及 registry audit、tinyint1 audit、datetime repair 必须统一部署本次版本并连接同一控制面。StarRocks 仍负责业务表 DDL、加载和物理核验，不再维护 schema 元数据。

切换前必须由环境负责人授权、准备备份和停止窗口，并记录实例、库、任务、模板 ID、预期版本与负责人。原始设计文档 schema_metadata_mysql_design.md / sql/mysql_schema_metadata_design.sql 是只读基线，不是本次安装脚本。

## 1. 准备与结构升级（人工）

1. 在隔离环境完成第 5 节验收；预演停机窗口、导入数量及物理核验时间。
2. 停止涉及实例的 ingestion 和所有消费者/辅助修复任务；保存任务参数、代码版本、调度依赖、最近成功加载账本、源位点及旧元数据导出。保留旧 history/latest/registry，不删除。
3. 备份控制面和必要业务数据。确认 MySQL 8.0/InnoDB、页大小及账号权限满足安装要求；不可用 CREATE IF NOT EXISTS 判断原表结构正确。
4. 新装使用 sql/mysql_schema.sql；既有基线使用 sql/mysql_alter_schema_metadata.sql，先人工确认 USE 的库名、所有列/索引和当前升级状态。专用 ALTER 是一次性脚本，部分成功后逐条核对，不盲目重跑、不再重复加列。
5. 实际核对 cdc_schema_history 20 字段、cdc_schema_latest 12 字段、各业务唯一键、JSON/unsigned id/DATETIME(3)/event_id ASCII，以及 cdc_table/cdc_dwd_table 各五个成功字段。后端池连接与 Dataphin runtime 的 UTC session 应为 +00:00；它影响连接上所有控制面表的 SQL 默认/自动更新时间，而非仅 schema 表。DATETIME 不自动转换，历史时间需另行核对实际时区，不能把会话设置视为历史归一化。
6. 结构完成后才部署扩展 ORM 后端。保持全链停止，完成导入和所有模板/任务统一发布后再逐步恢复；没有旧权威配置可供新版本回退。

## 2. 审核旧数据导出与幂等导入

导入只写 MySQL history/latest，不连接仓库、不执行物理 DDL、不根据 registry 或 last_evolved_at 猜成功。存量迁移先用导出脚本从旧 StarRocks `mysql_schema_history` / `mysql_schema_latest` / `cdc_column_registry` 生成审核 JSON；旧 `mysql_schema_latest` 无 binlog 坐标，导出时按 `event_id` 从 history 回填，无法回填的表写入 `latest_warnings`，须人工补齐后再导入。

JSON 顶层为对象，history/latest 为数组，registry 可选、仅参考。示例：

~~~json
{
  "history": [{
    "event_id": "retained-event-id",
    "instance_name": "mysql_a", "database_name": "sales", "table_name": "orders",
    "event_ts": "2026-12-15T00:00:00.123Z", "ddl_type": "ALTER", "ddl_sql": null,
    "table_comment": "", "primary_keys": ["id"],
    "columns_json": [{"name": "id", "position": 1, "typeName": "BIGINT", "comment": ""}],
    "source_file": "mysql-bin.000010", "source_pos": 120,
    "schema_evolved": 0, "comment_synced": 0
  }],
  "latest": [{
    "instance_name": "mysql_a", "database_name": "sales", "table_name": "orders",
    "event_ts": "2026-12-15T00:00:00.123Z", "table_comment": "", "primary_keys": ["id"],
    "columns_json": [{"name": "id", "position": 1, "typeName": "BIGINT", "comment": ""}],
    "source_file": "mysql-bin.000010", "source_pos": 120
  }],
  "registry": []
}
~~~

规则：

- event_id 保留旧算法/旧值；不导入物理自增 id。不将 hash/event_id、历史 ID 或时间用作源顺序。
- latest 需要完整源列、有效主键、已知字符串表注释及可靠 binlog 文件/位置。缺坐标时必须从可信源事件/备份恢复，不能由 registry 或事件时间构造。
- 首次导入 latest.version=1，配置成功状态仍为 0/NULL。旧 history 的审计可保留，但不能提升目标成功版本；已有事件载荷冲突或已有 latest 不同会拒绝整事务。重复导入不覆盖新运行时写出的审计。
- 初次演进时物理目标可能含已删除源列。必须导入这些列最后出现时的可信完整 history，且坐标不晚于 latest。恢复按数值文件后缀/位置选择，不按 history.id；同坐标冲突拒绝。无可信证据则失败，不从目标 DATETIME 猜 TIMESTAMP。
- 所有时间应明确 UTC 或带时区，避免把业务当地时间当 UTC。导入保留原始列对象和参数，不用类型映射后的 registry 代替。

从旧 StarRocks 元数据导出（需配置 STARROCKS_*；默认库 `ingestion_cdc`；只读、不写 MySQL）：

~~~powershell
$env:PYTHONDONTWRITEBYTECODE='1'
# 确认 STARROCKS_HOST/PORT/USER/PASSWORD/DB 指向仍保留旧元数据表的集群。
& .\cdc-manager\.venv\Scripts\python.exe .\cdc-manager\scripts\export_schema_metadata.py 'D:\reviewed-export.json'
# 可选：--meta-db ingestion_cdc --instance mysql_a --database sales --table orders
# latest_warnings 非空时退出码 2；先按 history/备份补齐坐标或人工修订 JSON，再导入。
# registry 仅作首次物理核验参考，导入不会写入成功状态。
~~~

导入（路径用审核后的绝对路径）：

~~~powershell
$env:PYTHONDONTWRITEBYTECODE='1'
& .\cdc-manager\.venv\Scripts\python.exe .\cdc-manager\scripts\import_schema_metadata.py 'D:\reviewed-export.json'
# 默认 dry-run：真实校验后 rollback，报告 committed=false。
# 仅审核通过并授权后执行同一文件：
& .\cdc-manager\.venv\Scripts\python.exe .\cdc-manager\scripts\import_schema_metadata.py 'D:\reviewed-export.json' --apply
~~~

检查每类 inserted/existing 数量、latest_skipped 必须为空，以及审核文件校验和。latest_skipped 会返回退出码 2；注意 --apply 的实现仍可提交其余合法行，不能只凭 committed=true 认定完整迁移。先 dry-run 消除所有 skipped，再 apply；保留报告。SQL/数据冲突则回滚，不猜测覆盖。

## 3. 更新模板、重发任务与首次核验

1. 运行 bundle/check 确认六个单文件模板与共享运行时和后端校验契约一致：

~~~powershell
& .\cdc-manager\.venv\Scripts\python.exe .\templates\dataphin\tools\bundle_schema_metadata.py
& .\cdc-manager\.venv\Scripts\python.exe .\templates\dataphin\tools\bundle_schema_metadata.py --check
~~~

2. 将 ingestion 与六个消费者模板更新到对应 Dataphin 模板 ID；辅助任务也必须更新参数。保留恢复用的旧代码/参数/依赖快照。
3. 删除旧 authority 参数/环境变量，核对后端及所有任务的 MySQL 控制面连接、仓库目标库和 partition_timezone。本次版本没有 authority 开关，不应再发布旧参数。
4. **明确更新并重新提交/发布已有任务。** 普通历史任务同步可跳过已发布节点，不能代替迁移重发；仅更新本地 expected specs 或模板内容不证明线上依赖已改变。核对实际线上代码、参数和依赖。
5. 现行 DAG：ingestion → ODS/DWD load（并行）。两个 load 都依赖同实例同周期 ingestion 成功；DWD 不整库依赖 ODS 任务，保留按表 ODS/前置模式账本门禁。独立调度的 schema_evolve 已下线，演进在各自 load 内完成本层追齐。调度成功不能替代逐层成功快照核验。
6. 先运行 ingestion，检查 complete latest 与可信坐标；再跑 ODS/DWD load 做首次物理核验与加载。版本 0 / evolved_version=0 不因“表存在”“registry 有列”“last_evolved_at 有值”而自动成功。
7. binlog 核验创建/兼容加宽、异步 DDL 完成、实际业务列/类型后发布五字段；列注释/表注释尽力同步，仅记录修改/读取/核验错误，不阻断。数仓每轮独立扫描六模式，只消费 binlog 成功快照；各模式 business_db 与 business_db_dev 两库业务结构一致后单独发布，只有 comment 差异不阻断。
8. 核对目标快照不包含模式技术列：dh/ds/eff_start_ts/eff_end_ts/is_current 及 __ 前缀列；业务列与技术列冲突不能静默通过。删除源列在物理目标保留最后已知 source_type。
9. 启动 ODS/DWD 正常调度，观察逐表/模式失败与重试。ingestion 失败会阻断两个下游；即使任务已成功，竞态下未发布的新 schema 仍会被逐层门禁拒绝，而不是用过期结构加载。模式成功快照仍独立保存，不因其他模式失败被清空。存量 evolve 节点应在 Dataphin 下线/删除并重发 load 依赖为 ingestion。

## 4. 成功、失败与恢复规则

- latest 只存源快照/version；cdc_table 与每个 cdc_dwd_table 各持有独立完整成功五字段。未知表注释为 NULL，确认无注释为 ""；不互相替代。
- 加载绑定一次一致快照，完成后 fresh 重检；写账本时锁定有效 source→latest→mode 再重检，和账本同短事务。源变化/禁用/目标身份改变转 failed；沿用旧账本中仍有效的成功 KEEP 规则，不抢外层非 autocommit 事务所有权。
- 1205/1213 有限重试整个短元数据事务；DDL/物理加载在事务外，不因重试重复。DDL 无法随元数据 rollback 回滚，失败后检查实际状态再重试。
- 迟到且可靠的旧 history 在已对齐版本下只补审计；不再 DDL、不增 latest.version，不把不可比较/冲突事件无限制归为成功。
- 模式成功才更新 last_evolved_at，成功发布不改配置 updated_at。失败保留旧成功快照和已成功审计，不用失败覆盖其旗标。
- 暂停/软删/再加入保留五字段、last_evolved_at 和保留目标的账本。真实恢复/更新接口拒绝换库和改主键；保留原 first_hour_key 与跨小时账本责任边界。
- 已成功目标丢失、源主键改变、目标换库、类型不兼容均不自动重建/降级。由负责人审核恢复物理目标或设计专门迁移，不清空成功状态“绕过门禁”。
- registry audit 只读对照 binlog/模式成功与物理目标，不生成 registry 修复 SQL；tinyint1 与 datetime repair 使用已消费语义。datetime repair 有物理写入，须另行授权；修复后快照改变时人工检查受影响行。
- 源 API 只读 MySQL latest/history，无源库或旧仓库兜底。源 latest 不依赖 history 保留；模式历史按已发布版本/完整成功归因，非时间比较。ODS/DWD 明细按请求附目标列，STG 不冒充 binlog 成功。

## 5. 真实环境验收（本次未执行）

### 5.1 显式启用的专用数据库测试

仅在负责人指定的隔离 MySQL/StarRocks 主机和账号下设置测试 DSN。测试忽略 DSN 中的数据库名，创建/删除随机 cdc_schema_acceptance_<uuid> 专用库；StarRocks 另建同名 _dev。**仍包含真实 DDL，需要授权；禁止把生产连接交给测试。** 默认不启用，skip 不是验收通过。

~~~powershell
$env:PYTHONPATH='D:\program\databricks-cdc\cdc-manager'
$env:PYTHONDONTWRITEBYTECODE='1'
# 先安全配置 CDC_METADATA_TEST_DSN=mysql+pymysql://...，不要在提交文件/日志中写凭据。
$env:CDC_METADATA_LIVE_TESTS='1'
& .\cdc-manager\.venv\Scripts\python.exe -m pytest cdc-manager/tests/test_schema_metadata_mysql_acceptance.py -q -p no:cacheprovider
# 单独配置 CDC_METADATA_SR_TEST_DSN=mysql+pymysql://... 后：
$env:CDC_METADATA_SR_LIVE_TESTS='1'
& .\cdc-manager\.venv\Scripts\python.exe -m pytest templates/dataphin/tests/test_schema_metadata_starrocks_acceptance.py -q -p no:cacheprovider
# 结束后移除显式启用标志与测试 DSN，避免影响普通回归。
~~~

MySQL 测试覆盖 UTC/毫秒、发布原子回滚、六模式 stale capture、真实 1205/1213 整事务重试、账本绑定重检/rollback。StarRocks 测试覆盖六模式双库实际 DDL、异步等待与确认空注释。它们不等于完整 Dataphin 链，也不代替安装升级 SQL 的人工核验。

### 5.2 Dataphin 端到端验收矩阵

| 场景 | 必须验证的结果 |
| --- | --- |
| 首次导入/版本 0/已存在目标 | 必须物理核验后成功，不复制 registry 或旧时间为成功；两库缺一不发布 |
| 新增列/兼容加宽 | 结构 DDL 完成、完整五字段与真实物理业务列一致、成功记录时间 UTC 毫秒 |
| comment 修改/清空失败或双库仅 comment 差异 | 只记录 warning/审计结果，结构成功照常发布并加载；未同步不可误标为 comment_synced=1 |
| 删除 TIMESTAMP/DATETIME 列 | 保留目标列，source_type 来自最后可信源历史，加载转换不猜测 |
| 源在 DDL/加载中推进 | 旧捕获不能发布/写成功账本；下一次重试新版本 |
| 单模式结构 DDL 失败 | 本轮其他模式继续核验并独立发布成功快照；evolve 任务失败阻断两个 load；重试追齐失败模式后恢复原 DAG，不清空既有成功 |
| 无新 binlog、只有模式落后 | 每轮独立发现并追齐，不能依赖 binlog 待办触发 |
| 迟到 history、清理后重放 | 已覆盖事件只补审计、不增版本/不重复 DDL；不可比较/冲突保留未成功 |
| 暂停、软删、再加入与跨小时 | 通过真实 create/update 服务保留成功/时间/账本，不重复 first hour；落后时安全补齐 |
| 换库、改 PK、目标丢失 | 显式拒绝；无自动重建/错误成功 |
| ODS/DWD 与昨日回填 | 本层成功门禁、旧 KEEP 规则、前置账本与物理结果一致 |
| 源/ODS/DWD/STG 查询及辅助任务 | 无旧权威回退、无时间推断、列明细按需、辅助不绕过成功门禁 |
| 真实任务重发/依赖/参数 | 线上代码与模板版本一致；ingestion → evolve → ODS/DWD load，两个 load 的同周期上游均为 evolve；DWD 保留逐表 ODS 账本门禁；无旧 authority 参数 |

保存测试输出、实际 SQL/DDL job、源/目标版本和账本证据，逐场景由负责人签字。SQLite/Mock 和默认 skip 不能填充此表为已通过。

## 6. 失败处置与禁止操作

本次版本**没有配置开关回退路径**。测试未通过则修复后重验，不能上线；生产停止窗口中任一步失败则保持停链，保存日志、源位点、实际 DDL job、目标结构与已写入数据证据，由负责人按已审批预案恢复审核备份/版本/任务/数据，并重新完成一致性验证。

保存旧版本和旧数据用于灾难恢复，不等于本次版本保留旧兼容模式。恢复旧版本必须评估新运行期间的源推进、加载账本和业务数据；不能靠切换变量继续运行。物理 DDL、加载和 repair 不随 MySQL 元数据事务自动回滚，仓库没有通用自动反向迁移/回滚能力。

旧 StarRocks 元数据可保留为审核导出参考，不再作为运行时读取或写入目标。两个旧 meta_ddl.sql 部署文件已移除；不得再据此安装旧元数据表。

禁止未经审核清空五字段、把目标 DATETIME 猜成源 TIMESTAMP、删除旧证据、清理/重建业务目标、篡改源坐标/主键、用总任务成功代替每层成功，或把失败的物理修复声称为已回滚。本手册提供执行条件，不授予生产操作权限。

## 加载端演进与 DAG 简化（现行）

现行 DAG：`ingestion → ODS/DWD load`（并行）。独立调度的 `schema_evolve` 已下线；模板仅作物理 helper / bundle 源码。ODS 每表先演进 binlog/ODS；DWD 每模式先演进业务库与 `_dev` 双库；核验和原子发布成功后才绑定快照、加载或进入已加载/空小时/日内跳过/KEEP/回填判断。

物理 helper 从当前 evolve AST 自动抽取并内嵌。DWD 仅等待未对齐上游，不代替 ODS 做 binlog DDL；演进失败按表/模式隔离。ingestion 失败阻断两个下游；加载端独立门禁仍防止调度成功后的结构竞态。`db.py` UTC 会话契约、两份原始设计基线不变。

线上须下线/删除存量 evolve 节点，并将 ODS/DWD 上游改为同周期 ingestion 后重发。测试验收覆盖：源 DDL 推进后各 load 本层追齐、已加载重跑、空小时、日内 di/df 跳过、双库一端失败、单模式重试、上游暂未对齐及超时。


## 最新口径：load 内演进与 comment 非阻断（2026-12-15）

ODS/DWD load 使用与 evolve 模板同源的最新物理 helper 与 metadata runtime，在各自加载前完成本层演进、结构核验和原子发布。结构失败返回码保持不变。DWD 两条演进入口都从 capture 的最新配置解析 `partition_live_number`，不使用过期枚举值。

- 表/列 comment 修改、读取、等待、核验错误只写 warning/审计结果，不加入结构失败、不阻断发布或加载。
- 双库仅 comment 差异不构成结构不一致；缺列、类型不兼容/收窄、保留列语义冲突、目标身份变化、结构 DDL 失败、源版本过期仍阻断。
- `schema_evolved` 与 `comment_synced` 分开记录。未同步的 comment 保持 `comment_synced=0`、记录 `not_synced`，不误记成功；同版本/history-only 发布保留已有 comment 结果，不伪造本轮同步证据。
- 先前文档中“注释核验失败阻断”以及“DDL/注释失败”合并验收口径均由本节替代；两份原始设计基线仍只读，未恢复旧 StarRocks 元数据请求或兼容模式。


## 最新确认：ODS/DWD load 分层演进（2026-12-16）

按用户最新要求，各 load 只负责自己的物理层，成功后才执行该层加载：

| 入口 | 负责的物理演进 | 不负责的范围 |
| --- | --- | --- |
| ODS load | `SR_DB` 下对应源表的 ODS/binlog 表 | 数仓业务表及 `_dev`，不枚举 DWD 模式 |
| DWD load | `business_db` 及对应 `_dev` 下本模式数仓业务表 | 上游 ODS/binlog 表；只探测 binlog 就绪，未对齐时等待或超时失败 |

用户所说的“ODS（数仓）”沿用当前 `business_db` 业务层实现，不改物理表命名或六模式数据加载 SQL；`_dev` 仅演进结构，不写业务数据。现行 DAG 为 ingestion → ODS/DWD load；`schema_evolve` 模板保留作 helper 源码，不再单独调度。comment 修改/读取/等待/核验失败仍只记录，不阻断结构成功发布或加载。

打包工具 `load_evolution_source(layer)` 必须显式选择 `ods` 或 `dwd`。ODS 内嵌物理 runtime 不包含数仓演进入口、数仓 DDL helper 或 `DwdTableConfig`；DWD 不包含 binlog 演进入口或 binlog 建表/ALTER helper。保留两层共享的 MySQL metadata runtime 契约，不引入兼容别名、旧 StarRocks 元数据请求或 authority/fallback 开关。物理 helper 仍从最新 `schema_evolve` AST 按本层依赖闭包抽取，不手改 generated block。

新增自动化检查覆盖：生成模块及实际加载模块的层入口/DDL helper 隔离、非法/合并 layer 拒绝、ODS 实际目标仅为 binlog、六模式 DWD 目标仅为业务库及 `_dev`、binlog 就绪探测只访问元数据且不创建 StarRocks 客户端。既有上游未就绪等待/超时、结构失败隔离、comment 非阻断及已加载/空小时/日内跳过/KEEP/回填门禁回归保持通过。

### 测试环境必须增加的分层验收证据

1. ODS load 单独运行时，只出现本源表 binlog 目标的 DDL，不出现 `business_db` 或 `_dev` 业务表 DDL。
2. DWD load 单独运行时，只出现本模式数仓业务库/`_dev` 目标的 DDL，不出现 `SR_DB` 下 binlog 目标的 DDL；`_dev` 无业务数据写入。
3. binlog 成功快照未对齐时，DWD 只等待或有界失败，不代替 ODS 建表、ALTER 或发布上游成功。
4. 源版本在 evolve 后推进时，按 ODS/binlog → DWD/业务层顺序分别补齐；每层结构核验与原子发布成功后才允许本层加载，保留加载后 fresh 重检。
5. 验证各 load 本层 helper 与 `schema_evolve` 源码一致，DAG 为 ingestion → ODS/DWD；comment 失败只记 warning/审计，不误记 comment 成功，也不阻断结构发布或加载。

本轮离线结果为 1054 passed / 18 skipped / 1051 subtests、0 failed；跳过的真实 MySQL、StarRocks 与既有 SDK 测试不计为验收完成。测试通过并签字后，按本手册统一部署、重发任务与执行已审批的数据迁移；不保留旧兼容模式。本次未执行任何真实 DDL、任务重发、导入 apply 或生产迁移。
