# Schema 元数据重构审核关闭记录

日期：2026-12-15（Asia/Shanghai）。范围：控制面后端、MySQL DDL/导入、实例 ingestion、六个 Dataphin 消费者、调度、部署引用与测试；二次审核扩展至全部 Dataphin 模板及国内实现说明。原始 schema_metadata_mysql_design.md 和 ../sql/mysql_schema_metadata_design.sql 为只读设计基线，本次未覆盖。

## 结论与部署边界

控制面 MySQL 为唯一 schema 元数据源；旧 authority 配置、StarRocks 元数据读写、消费者 fallback 和两个旧部署 SQL 已移除。不保留旧兼容模式，不双写，不通过配置变量回退。StarRocks 继续承担业务 DDL/加载/物理核验。

代码实现及离线审核项已关闭；真实环境验收、生产上线和数据迁移尚未执行，不能宣称已验收。流程为测试环境验收/迁移预演 → 负责人签字 → 授权停止窗口统一部署与数据迁移。禁止混用新旧模板或仅替换 writer。

## 已关闭实现项

| 审核项 | 处理与验证 |
| --- | --- |
| 元数据唯一权威 | 删除后端设置、任务参数、旧 SR 查询/采集 writer、旧 runtime 分支及旧安装 SQL；增加无兼容路径契约测试 |
| 模型/DDL 一致 | history 20 字段、latest 12 字段；cdc_table/cdc_dwd_table 独立五字段；唯一键、JSON、unsigned id、UTC 毫秒及一次性人工升级 |
| 幂等采集 | 保留原始载荷/event_id；数值文件后缀+位置排序；迟到不增版本；非法/冲突/不可比较事件不覆盖 latest |
| 共享单文件模板 | AST 提取后端共享契约并 bundle 六消费者；--check 检测漂移，generated block 不手改 |
| 演进安全 | 真实 DDL/异步等待后完整物理核验，再短事务重检发布；失败不覆盖成功；仅 1205/1213 整短事务有限重试 |
| 超时重试凭据 | capture 读取 MySQL history note；重试先等原 JobId，缺失/取消/歧义阻断，目标消失也不能绕过原任务去 CREATE |
| 重试失败仍阻断 | record_failure 保留无可恢复 JobId 的原 note，避免第二轮把安全错误覆盖成可放行普通错误；多轮回归验证且不无限嵌套 |
| 六模式独立追齐 | 每轮枚举全部启用模式；业务库+_dev 双库核验，独立成功发布；不再依赖更新时间或有新 binlog 才触发 |
| 加载/账本一致 | ODS/DWD/昨日回填绑定成功快照，加载后 fresh 重检，短事务锁 source→latest→mode 再记账；保留 KEEP/前置账本边界 |
| 源语义/保留列 | 删除列保留最后可信 source_type，首次可由可靠 history 坐标恢复；不从 SR DATETIME 猜 TIMESTAMP；技术列显式排除 |
| 恢复与目标身份 | 真实 create/update 保留五字段/last_evolved_at/账本/first_hour_key，拒绝换库与改 PK；已成功目标丢失不自动重建 |
| 查询完整性 | 源 latest/history 仅 MySQL；模式按版本及完整成功归因，大 JSON 按需；STG 不附 binlog 成功；删除旧 source API 参数 |
| 辅助消费者 | audit 只读核验成功快照/双库六模式，无修复 registry SQL；tinyint/repair 用已消费源语义，repair 不重建目标 |
| 导入与编排 | reviewed JSON 默认 dry-run rollback，apply 明确提交，registry 仅参考；保留 ingestion → evolve → ODS/DWD load，独立成功快照与逐表账本门禁不替代 DAG |
| 交付一致性 | 清 dead helper/import、统一源/成功列 helper 命名；七模板 README/.env/上线手册均无旧模式指引 |

## 验证证据

最终实测结果见 [实施进度](schema_metadata_refactor_progress.md)。测试分组独立进程执行，禁用缓存和字节码；bundle --check、UTF-8/AST、pyflakes 和 git diff --check 纳入收尾检查。默认 skip 不计为环境验收通过。

## 必须在环境执行的上线门禁（非代码遗漏）

- 测试环境授权运行真实 MySQL/StarRocks 专用库验收，并核对安装/升级后的真实结构。
- 审核旧数据导出与可信位点/删除列历史，预演 dry-run 无 skipped 再 apply，保存数量/校验和。
- 统一重发测试 Dataphin 任务，核对实际代码/参数/依赖，完成单模式失败、并发推进、暂停/软删恢复、跨小时及辅助任务矩阵。
- 验收签字后授权生产停止窗口，备份版本/任务/位点/数据，再统一部署和迁移；失败停链按已审批恢复预案处理，不存在配置开关回退。

执行入口：[统一上线与验收手册](schema_metadata_cutover_runbook.md)。本地没有执行真实数据库 DDL、历史 apply、任务重发、生产迁移或 Git 提交。

## 二次审核：旧 StarRocks 元数据请求与废弃代码（2026-12-15）

### 审核结果

未发现当前国内运行代码仍请求旧 `mysql_schema_history`、`mysql_schema_latest` 或 `cdc_column_registry` 的路径。
MySQL 是唯一 schema 元数据源，缺快照、无责任表、表停用及控制面请求错误均不会回退至 StarRocks 或实时源库。
二次审核发现并关闭了如下废弃残留；本节结论仅针对代码与离线验证，不表示存量已发布任务或真实环境已完成切换。

| 发现 | 关闭处理 |
| --- | --- |
| 后端旧 SELECT 字段拼接常量与旧 applied 状态集合 | 删除 MYSQL_LATEST_META_COLS / MYSQL_LATEST_COLS / MYSQL_HISTORY_COLS / _APPLIED_STATUSES；保留新 MySQL 查询使用的 DTO 投影 helper |
| ingestion 的旧 payload 压缩 helper 与批量 SQL 常量 | 删除 compact_columns 及旧分片/日志常量；删除已无客户端的 StarRocks 段标题和 opt-in writer 说明 |
| evolve 的旧批量元数据插入客户端入口与无调用流程 helper | 删除 execute_values、execute_long、对应分片常量及旧 DDL 启发式/验证常量；移除测试中已无作用的旧验证配置 patch |
| audit / repair 的旧 SQL 分片/校验常量 | 删除 SAFE_SR_TYPE_RE / CHUNK_SIZE / SQL_VALUES_CHUNK / IN_CHUNK_SIZE 等无调用定义 |
| 九个 MySQL 元数据 helper 仍携带旧 sr 客户端参数 | 删除 sr 参数及所有生产/测试调用传参；去掉 TIMESTAMP helper 无调用的物理类型参数；统一 load_success_column_types / load_source_columns_batch 命名，无兼容 alias |
| 模板注释、日志及国内实现说明仍指向旧 registry 或错误并行 DAG | 同步为本层成功快照、原 ingestion → evolve → ODS/DWD DAG、每轮独立追齐；国内说明删除旧元数据表和 VARCHAR 载荷部署指导，并明确未上线/未验收 |

### 请求边界与防回归

- 扫描后端 app/scripts、全部 Dataphin 运行模板（包括 STG/就绪辅助任务）与完整内嵌 runtime；旧表名、开关与拆分 SQL 片段均纳入禁用检测。
- AST 限定后端 schema_query 的 StarRocks 请求仅可出现在 `_load_physical_columns` / `_show_tables_map`；源 latest/history 的空/停用/错误状态均有禁止 SR 请求的回归。
- 完整 runtime 的连接参数限定为 cfg.mysql_*；sr 仅用于 sync_comments / physical_targets 两个物理操作 helper。
- 九个 MySQL helper 不允许再接受 sr 客户端，旧部署 SQL、旧 helper 和批量 writer 入口缺席均有测试。
- backend 新增 9 个用例，portable 新增 6 个用例；完整四组重新执行结果为 **915 passed / 18 skipped / 1035 subtests passed，0 failed**。
- bundle --check、UTF-8/AST/compile、pyflakes（含完整注入 runtime）、文档相对链接与 CRLF-aware git diff --check 均通过。

### 正常保留的边界

StarRocks 业务表 DDL、加载、SHOW ALTER / SHOW TABLES、information_schema 物理核验及独立 readiness 副本不属于旧 schema 元数据请求。
仓库中的 Databricks/Delta 示例、原始只读设计基线、导入手册的历史导出来源，以及测试中的禁用字符串不代表兼容运行路径；本次没有改写两份原始设计文件。
沿用 registry_audit / audit_legacy_tinyint1 任务名称及 API registry 投影字段不意味着读取旧 registry 表。

仍须按统一手册完成真实环境验收、统一重发存量任务及授权上线/迁移；本次未执行这些操作。

## 用户复核纠偏：保留原 DAG（2026-12-15）

- 元数据迁移不要求调整调度拓扑。此前改成三个任务直接依赖 ingestion 的实现已撤回，恢复 `ingestion → evolve → ODS/DWD load`；依赖生成函数与 Git 原版本 AST 一致。
- 首次创建、手工发布/重试及实际 SDK SubmitCommand 的上游统一使用原 DAG。SQLite 队列测试验证 evolve pending/running/failed/cancelled 阻断两个 load；DWD 不整库依赖 ODS，仍逐表等待 ODS 账本。
- 每模式仍独立核验/发布成功快照，不因其他模式失败撤销成功；evolve 任务失败仍会阻断下游，调度成功也不能代替逐层门禁。同步修正模板头、README、国内 Mermaid/DAG、切换步骤及单模式失败验收口径。
- 保留 `db.py` 的 MySQL SESSION UTC 设置，修正误导性的 DATETIME 注释；对齐 `app.tz.now_utc_naive`、既有 DDL 的 UTC 默认时间和 portable runtime。影响本连接所有表的 SQL 默认/自动时间及 TIMESTAMP 会话转换，不改 GLOBAL、不转换 DATETIME 历史值，不替代业务时区或数据迁移。新增非 MySQL 不监听、监听仅注册一次与失败关闭 cursor/原异常传播测试；真实 MySQL 后端会话断言仍默认跳过。
- 本轮完整实测 **917 passed / 18 skipped / 1051 subtests passed，0 failed**；定向 **217 passed / 75 subtests passed**。18 个 skip 不能计为环境验收，未执行真实 DDL、任务重发、历史 apply、生产迁移或 Git 提交。
- 静态收尾通过：bundle --check 与完整内嵌 runtime pyflakes、26 个生产/工具文件及 5 个变更测试的 UTF-8/AST/compile/pyflakes、11 份文档相对链接、运行代码旧 StarRocks 元数据请求/开关/部署残留扫描、CRLF-aware git diff --check。清除变更测试内 4 个已无调用的 import，不改变运行逻辑。

## 加载端追加演进确认（2026-12-15）

按最新用户指示，`schema_evolve` **先不动，保留当前完整演进逻辑**，DAG 仍为 ingestion → evolve → ODS/DWD load。本轮仅在 ODS / DWD load 追加本层演进，不迁走或废弃 evolve 职责。ODS 每表先演进 binlog/ODS；DWD 每模式先演进业务库与 `_dev` 双库；核验和原子发布成功后才绑定快照、加载或进入已加载/空小时/日内跳过/KEEP/回填判断。

物理 helper 从当前 evolve AST 自动抽取并内嵌，加载端与现有演进使用同一实现。DWD 仅等待未对齐上游，不代替 ODS 做 binlog DDL；演进失败按表/模式隔离。原 DAG 的 evolve 全局失败阻断行为保持，不把加载端独立门禁误称为调度拓扑解耦。`db.py` UTC 会话契约、两份原始设计基线不变。

测试环境验收需新增：源 DDL 在 evolve 之后推进、已加载重跑、空小时、日内 di/df 跳过、双库一端失败、单模式重试、上游暂未对齐及超时、加载过程中源再推进。仍须统一重发模板与参数，真实验收和迁移预演后才上线；本地不执行真实 DDL、生产任务重发或数据迁移。

### 本轮加载端追加演进验证结果

四组独立进程回归（2026-12-15）：

| 范围 | 结果 |
| --- | --- |
| cdc-manager/tests | 766 passed / 6 skipped / 896 subtests |
| templates/dataphin/tests（新增 74 项加载端演进回归） | 159 passed / 12 skipped / 52 subtests |
| cdc_schema_evolve/tests（保留原演进安全测试） | 42 passed / 42 subtests |
| schema_registry_audit + ods_load/tests | 24 passed / 61 subtests |
| 合计 | **991 passed / 18 skipped / 1051 subtests，0 failed** |

18 skipped 为未授权/未配置的真实 MySQL 6、真实 StarRocks 6，以及缺 boto3 的既有 S3 SDK 测试 6；不计为测试环境验收通过。后端有 1 条既有 Starlette/httpx 弃用警告，不影响回归结果。

静态验证通过：metadata / load-evolution 两份完整内嵌 runtime 的 compile 与 pyflakes、29 个生产/工具/测试文件 UTF-8/AST/compile/pyflakes、11 份相关交付文档链接、86 个国内运行源的旧 StarRocks 元数据/authority/fallback 残留扫描、bundle --check 和 CRLF-aware git diff --check。生成演进 helper 与当前 schema_evolve AST 逐项相等；未改其完整两层演进入口或调度依赖。

证据日志：`.cdc-review-runtime/backend-load-append.log`、`portable-load-append.log`、`evolve-load-append.log`、`audit-ods-load-append.log`、`load-append-new-tests.log`、`static-load-append.log`。此前 DAG 恢复阶段的 917 passed 为历史基线，本节才是追加加载端演进后的最新离线结果。


## 最新口径：schema_evolve 与 load 同步实现、comment 非阻断（2026-12-15）

在 load 中追加演进不替代 `schema_evolve`，也不冻结其旧实现。`schema_evolve` 继续按最新 MySQL 元数据方案完成 binlog/ODS 及六模式业务库、`_dev` 双库演进、结构核验和原子发布；ODS/DWD load 使用同一套最新物理 helper 与 metadata runtime，在各自加载前补充本层演进。原 ingestion → evolve → ODS/DWD load DAG 及结构失败返回码保持不变。DWD 两条演进入口都从 capture 的最新配置解析 `partition_live_number`，不使用过期枚举值。

- 表/列 comment 修改、读取、等待、核验错误只写 warning/审计结果，不加入结构失败、不阻断发布或加载。
- 双库仅 comment 差异不构成结构不一致；缺列、类型不兼容/收窄、保留列语义冲突、目标身份变化、结构 DDL 失败、源版本过期仍阻断。
- `schema_evolved` 与 `comment_synced` 分开记录。未同步的 comment 保持 `comment_synced=0`、记录 `not_synced`，不误记成功；同版本/history-only 发布保留已有 comment 结果，不伪造本轮同步证据。
- 先前文档中“注释核验失败阻断”以及“DDL/注释失败”合并验收口径均由本节替代；两份原始设计基线仍只读，未恢复旧 StarRocks 元数据请求或兼容模式。


### 本轮最终离线验证（2026-12-15）

| 范围 | 结果 |
| --- | --- |
| cdc-manager/tests | 767 passed / 6 skipped / 896 subtests |
| templates/dataphin/tests | 212 passed / 12 skipped / 52 subtests |
| cdc_schema_evolve/tests | 42 passed / 42 subtests |
| schema_registry_audit + ods_load/tests | 24 passed / 61 subtests |
| 合计 | **1045 passed / 18 skipped / 1051 subtests，0 failed** |

新回归覆盖：表/列 comment ALTER 失败、读取失败、等待失败、核验差异、双库仅 comment 不一致；scheduled evolve 与 load 的六模式最新配置一致性；schema/comment 分开审计；同版本/history-only 不伪造 comment 成功。既有结构演进安全、异步任务重试、源快照/目标身份门禁、空小时与已加载/日内跳过/回填等回归全部通过。

bundle --check、两份完整内嵌 runtime compile/pyflakes、29 个文件 UTF-8/AST/compile/pyflakes、11 份交付文档链接、86 个国内运行源的旧 StarRocks 元数据/authority/fallback 残留扫描及 CRLF-aware git diff --check 均通过。

证据：`.cdc-review-runtime/backend-comment.log`、`portable-comment.log`、`evolve-comment.log`、`audit-ods-comment.log`、`comment-focused.log`、`static-comment.log`。此前 991 项是加载端追加阶段历史基线，本节为最新 comment 语义和两条入口一致性修正后的结果。18 个 skipped 仍为真实 MySQL 6、真实 StarRocks 6、缺 boto3 的既有 S3 SDK 6，不能计为环境验收通过；后端仍有 1 条既有 Starlette/httpx 弃用 warning。未执行真实 DDL、任务重发、导入 apply、生产迁移或 Git 提交。


## 最新确认：ODS/DWD load 分层演进（2026-12-16）

按用户最新要求，各 load 只负责自己的物理层，成功后才执行该层加载：

| 入口 | 负责的物理演进 | 不负责的范围 |
| --- | --- | --- |
| ODS load | `SR_DB` 下对应源表的 ODS/binlog 表 | 数仓业务表及 `_dev`，不枚举 DWD 模式 |
| DWD load | `business_db` 及对应 `_dev` 下本模式数仓业务表 | 上游 ODS/binlog 表；只探测 binlog 就绪，未对齐时等待或超时失败 |

用户所说的“ODS（数仓）”沿用当前 `business_db` 业务层实现，不改物理表命名或六模式数据加载 SQL；`_dev` 仅演进结构，不写业务数据。原 ingestion → evolve → ODS/DWD load DAG 不变，`schema_evolve` 继续完整实现最新方案，不删除、不降级或冻结其两层演进能力。comment 修改/读取/等待/核验失败仍只记录，不阻断结构成功发布或加载。

打包工具 `load_evolution_source(layer)` 必须显式选择 `ods` 或 `dwd`。ODS 内嵌物理 runtime 不包含数仓演进入口、数仓 DDL helper 或 `DwdTableConfig`；DWD 不包含 binlog 演进入口或 binlog 建表/ALTER helper。保留两层共享的 MySQL metadata runtime 契约，不引入兼容别名、旧 StarRocks 元数据请求或 authority/fallback 开关。物理 helper 仍从最新 `schema_evolve` AST 按本层依赖闭包抽取，不手改 generated block。

新增自动化检查覆盖：生成模块及实际加载模块的层入口/DDL helper 隔离、非法/合并 layer 拒绝、ODS 实际目标仅为 binlog、六模式 DWD 目标仅为业务库及 `_dev`、binlog 就绪探测只访问元数据且不创建 StarRocks 客户端。既有上游未就绪等待/超时、结构失败隔离、comment 非阻断及已加载/空小时/日内跳过/KEEP/回填门禁回归保持通过。

### 本次分层隔离后的离线验证

| 范围 | 本轮实际结果 |
| --- | --- |
| cdc-manager/tests | 767 passed / 6 skipped / 896 subtests |
| templates/dataphin/tests | 221 passed / 12 skipped / 52 subtests |
| cdc_schema_evolve/tests | 42 passed / 42 subtests |
| schema_registry_audit + ods_load/tests | 24 passed / 61 subtests |
| 合计 | **1054 passed / 18 skipped / 1051 subtests，0 failed** |

定向 `test_schema_load_evolution.py` 为 125 passed，已包含在 templates/dataphin/tests 内，不重复计入合计。bundle --check、完整 metadata / ODS 物理 / DWD 物理三份内嵌 runtime compile/pyflakes、29 个文件 UTF-8/AST/compile/pyflakes、11 份交付文档链接、86 个国内运行源旧 StarRocks 元数据残留扫描、CRLF-aware git diff --check 全部通过。

证据：`.cdc-review-runtime/layer-focused.log`、`backend-layer.log`、`portable-layer.log`、`evolve-layer.log`、`audit-ods-layer.log`、`static-layer.log`。此前 1045 项等为历史阶段结果，本节为分层打包完成后的最新结果。18 个 skipped 仍为真实 MySQL 6、真实 StarRocks 6、缺 boto3 的既有 S3 SDK 6，不计为环境验收通过。既有 Starlette/httpx 弃用警告和 oss2 转义 SyntaxWarning 不属于本次重构范围。

未执行真实 DDL、生产任务重发、导入 apply、生产数据迁移或 Git 提交。真实测试环境验收及迁移预演仍须按手册执行并签字后再上线；离线代码项关闭不代表环境验收完成。
