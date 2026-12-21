# cdc_dwd_load_{instance}_{schema}

## 元数据与部署约束

控制面 MySQL 是唯一 schema 元数据源；没有旧运行模式、authority 开关、双写或回退。StarRocks 仅负责业务表 DDL、加载与物理核验。先在测试环境完成真实 MySQL/StarRocks/Dataphin 验收及迁移预演，通过后统一上线与数据迁移，不混用新旧模板。

模板已内嵌共享 runtime，可单文件部署。修改共享契约后须运行 `python templates/dataphin/tools/bundle_schema_metadata.py` 和 `--check`；不得手改 generated block。安装/升级、审核导入和任务重发见[统一上线与验收手册](../../../cdc-manager/docs/schema_metadata_cutover_runbook.md)。

## 模式与加载契约

从控制面启用的 cdc_dwd_table 枚举模式，ODS → `business_db`；不向 _dev 写业务数据。

| 模式 | 加载方式 |
| --- | --- |
| cur | 当前态 PK UPSERT，__cdc_seq 保护乱序补数 |
| chain | 拉链临时表、关链 UPDATE、开链 INSERT，比较 __row_hash |
| hi / di | 小时/天增量，窗口内按 PK 折叠 |
| hf / df | 上一分区与当前窗口合并、按 PK 取最新的全量快照 |

业务列与类型只来自本模式 target_columns_json；模式技术列显式排除。必须 binlog 与当前 latest 对齐，模式成功版本/源快照与 binlog 完整一致，且保留类型语义一致；不能用 last_evolved_at 或表存在代替成功。

先完成本模式双库物理演进与原子发布，再绑定 binlog/模式的一致成功快照后加载，加载后 fresh 重检；写 `cdc_load_record(layer=dwd_{mode})` 时按 source→latest→mode 加锁并重检，同一短事务记账。源推进、禁用、目标身份或模式快照改变转 failed，不清空旧成功来绕过门禁。

现行 DAG：`ingestion → (ODS load / DWD load)`。本任务依赖同实例同周期 ingestion 成功，不整库依赖 ODS load；加载前完成本模式双库演进。运行时保留本模式成功快照、逐表 ODS、前置模式/分区和昨日回填账本门禁及既有 KEEP 规则。ingestion 失败会阻断两个下游；单模式失败不撤销其他模式已独立发布的成功快照。1205/1213 仅整短事务重试，不重放物理加载。

## 参数与 DATETIME 语义

| 参数 | 说明 |
| --- | --- |
| SRC_INSTANCE / SRC_SCHEMA / SRC_TABLES | 有效实例、库、表 |
| BIZDATE / BIZHOUR | 对齐 ODS __oss_part_ts |
| MYSQL_* / MYSQL_DB | 配置、成功快照和加载账本 |
| SR_* / SR_DB | StarRocks FE 与 ODS 库；业务目标来自 business_db |
| DATETIME_SHIFT_HOURS | 无时区 DATETIME 墙钟纠偏，默认 -8；0 关闭 |
| CONTINUE_ON_TABLE_ERROR / MAX_WORKERS | 逐表/模式失败策略与并发 |

DATETIME/TIMESTAMP 来自已消费成功快照的 source_type，包括保留的删除列。仅源 DATETIME（含精度）纠偏，TIMESTAMP/DATE/__cdc_ts/eff_start_ts 不转；缺可信语义拒绝猜测。主键 DATETIME 不直接平移，以免改变行身份。历史已加载数据不自动修复，另行审核 repair 或重载范围。

启用/暂停/软删恢复保留五字段、last_evolved_at、目标账本和 first_hour_key 责任边界。真实配置服务拒绝换库及改主键；已成功目标丢失不自动重建。原有受控重建业务规则不作为 schema 门禁回退或迁移捷径。

## 加载端追加演进（2026-12-15）

独立调度的 `schema_evolve` 已下线；DWD load 负责各模式的 `business_db` 与 `_dev` 双库结构演进和物理核验，结构一致后原子发布本模式快照；comment 尽力同步，修改/读取/核验失败及双库仅 comment 差异均只记录，不阻断发布或加载；`_dev` 仅 DDL，不写业务数据。不演进 binlog/ODS，不读取未对齐 latest 来构造数仓列。

逐源表等待 binlog 成功快照对齐；已就绪模式立即进入原 ODS/前序账本流程，不等待整库。一个模式演进失败只阻断该模式，其他已就绪模式继续；上游未对齐按既有 readiness 间隔等待并有界超时。ingestion 失败由调度器阻断两个下游。

本层演进在已加载账本、日内 di/df 跳过、KEEP、昨日回填和正常加载之前执行；跳过也绑定成功快照并在记账事务内重检。保留六模式数据 SQL、首次责任小时、旧账本保留规则、前置分区和回填边界。

物理 helper 从当前 `schema_evolve` AST 抽取，编排来自 `../schema_load_evolution.py`，由 `../tools/bundle_schema_metadata.py` 内嵌到单文件模板，避免独立复制后漂移。任务新增 `replication_num=1`、`schema_change_wait_timeout_sec=7200`、`schema_change_warn_after_sec=1800`，与 evolve / ODS 统一配置；分区生命周期读取 `cdc_dwd_table.partition_live_number`，沿用小时 720、日 90、cur/chain 无分区的规则。

## 分层演进边界（2026-12-16）

按 `dwd` 层单独打包物理 runtime，仅包含数仓业务库/`_dev` 演进入口及 binlog 就绪探测，不内嵌 binlog 建表/ALTER helper。DWD load 只对 `business_db` 和对应 `_dev` 下本模式业务表演进；上游 binlog 未对齐时只等待或超时失败，绝不代做 binlog DDL。

两层均先完成自己的结构演进、核验与原子发布，再加载。数仓表沿用现有 `business_db` 及物理命名；现行 DAG 为 ingestion → ODS/DWD load；comment 失败仍只记录、不阻断。
