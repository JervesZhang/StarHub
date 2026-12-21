# Schema 元数据重构实施进度

日期：2026-12-15（Asia/Shanghai）。设计基线为 schema_metadata_mysql_design.md 与 ../sql/mysql_schema_metadata_design.sql，两份原文件未改。

## 当前状态

**代码实现/离线审核项已关闭；真实测试环境验收及生产迁移未执行。** MySQL 是唯一元数据源，没有旧运行模式、开关、双写或自动回退。按用户要求，测试验收通过后再统一上线并做数据迁移。此记录不授予真实 DDL、业务重建、历史 apply 或任务重发权限。

**现行 DAG（2026-12-17）：** `ingestion → ODS/DWD load`；独立调度的 `schema_evolve` 已从控制面创建链移除（模板仅作 helper/bundle 源码）。存量 evolve 节点须在 Dataphin 下线并重发 load 上游为 ingestion。

## 完成交付

1. history/latest 模型与 MySQL 安装/升级；两层独立五字段成功状态。
2. 原始 schema 幂等采集、可靠源坐标/version、完整载荷校验与有限短事务重试。
3. 后端共享契约、portable runtime、六消费者可单文件 bundle 及 --check。
4. 真实结构演进与完整核验、comment 尽力同步及非阻断记录、短事务原子发布；迟到 history audit-only。
5. 超时 JobId 恢复、缺失/取消/歧义阻断；保留原失败 note，重复重试不消除阻断，目标消失不绕过旧任务。
6. 六模式每轮独立扫描，业务库+_dev 双库核验与独立成功发布。
7. ODS/DWD/昨日回填成功快照绑定、加载后 fresh 重检和账本锁内重检；保留 KEEP/前置模式边界。
8. 删除列最后可信源语义、技术列排除、恢复时拒绝换库/改 PK，保留成功/账本/first_hour_key。
9. MySQL 单源查询及 STG 成功边界；只读 audit、tinyint/repair 成功语义门禁。
10. reviewed JSON dry-run/apply；保留原 ingestion → evolve → ODS/DWD load 依赖；七模板部署文档和无兼容路径测试。
11. 二次审核清除旧 SELECT 字段/状态常量、旧批量 writer 和无调用 helper；九个 MySQL helper 不再接受 sr 客户端，统一生产/测试调用及国内说明，新增 15 个请求边界/无残留用例。
12. 按用户指示恢复原 ingestion → evolve → ODS/DWD DAG，统一首次创建、手工发布/重试、实际 SDK 上游、模板及文档；保留独立成功快照和逐表 ODS 账本门禁。补充 MySQL 专属连接监听/异常关闭测试，明确 UTC 会话不转换 DATETIME 历史值。

## 最终回归（2026-12-15 原 DAG 恢复与时区复核后重新执行）

| 范围 | 结果 |
| --- | --- |
| cdc-manager/tests | 766 passed / 6 skipped / 896 subtests passed |
| templates/dataphin/tests | 85 passed / 12 skipped / 52 subtests passed |
| cdc_schema_evolve/tests | 42 passed / 42 subtests passed |
| registry_audit + ods_load/tests | 24 passed / 61 subtests passed |

**合计：917 passed / 18 skipped / 1051 subtests passed，0 failed。**

真实 MySQL 6、真实 StarRocks 6、既有缺 boto3 的 S3 SDK 6 默认跳过，不计为验收通过。既有 Starlette 测试客户端弃用警告及 oss2 的转义 SyntaxWarning 不在本次重构范围。

## 下一步：环境验收后再上线迁移

执行 [统一上线与验收手册](schema_metadata_cutover_runbook.md)：隔离环境真实验收及迁移预演 → 负责人签字 → 生产授权停止窗口/备份 → 安装升级并核对实际结构 → 部署后端及审核导入 dry-run/apply → 全部模板/参数/依赖统一重发 → 首次 binlog/双库六模式物理核验 → 恢复链并观察。

普通历史同步可能跳过已发布任务，不能据本地 expected specs 宣布线上完成。失败停链按已批准恢复预案处理；本次代码不提供旧模式开关或通用自动反向迁移。未执行真实环境 DDL、历史 apply、生产数据迁移、任务重发或 Git 提交。

## 本轮纠偏：原 DAG 与 MySQL 会话时区

此前把 evolve/ODS/DWD 都直接依赖 ingestion 的实现扩大了元数据重构范围，本轮已撤回。`expected_schema_chain` 的依赖生成逻辑恢复为原版本：evolve → ingestion，ODS/DWD → evolve；没有增加 DWD → 整库 ODS 的依赖。evolve 内部继续独立发布各模式成功快照，但任务失败会阻断两个下游；逐层成功门禁仍用于防止调度成功后结构竞态。

保留后端和 portable runtime 的 MySQL UTC 会话设置，以对齐既有 UTC-naive 时间契约与 SQL 的默认/自动时间。它是本应用新建连接的 SESSION 设置，影响连接上所有表，不改变 GLOBAL/其他客户端，不把 DATETIME 自动转时区，也不修正历史数据或改变 CDC 业务时区。上线前须核对既有时间实际语义，历史归一化单独审核。

本轮定向测试 217 passed / 75 subtests passed；完整回归见上表。新增真实 MySQL 后端会话断言，但本地默认跳过，仍未执行真实环境验收。静态验证结果另见审核关闭记录。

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
