# cdc_schema_registry_audit 只读一致性审核

## 元数据与部署约束

控制面 MySQL 是唯一 schema 元数据源；没有旧运行模式、authority 开关、双写或回退。StarRocks 仅负责业务表 DDL、加载与物理核验。先在测试环境完成真实 MySQL/StarRocks/Dataphin 验收及迁移预演，通过后统一上线与数据迁移，不混用新旧模板。

模板已内嵌共享 runtime，可单文件部署。修改共享契约后须运行 `python templates/dataphin/tools/bundle_schema_metadata.py` 和 `--check`；不得手改 generated block。安装/升级、审核导入和任务重发见[统一上线与验收手册](../../../cdc-manager/docs/schema_metadata_cutover_runbook.md)。

## 审核范围

名称沿用任务标识，但不再查询、维护或修复旧 registry。从控制面有效实例/库/表读取 binlog 成功快照和每个启用 DWD 模式成功快照，对照 ODS 及 business_db、business_db_dev 两库。

检查完整成功门禁、重复列、缺失/多余业务列、严格类型长度/精度、列注释和表注释；模式技术列显式排除。一模式失败继续检查其他模式，不以 aggregate evolve 成功代替独立状态。

类型展示归一化允许整型 display width、已知 LARGEINT 展示及 STRING 别名差异，不掩盖 BOOLEAN 与 TINYINT(1) 源语义冲突；DECIMAL 完整精度、标度与 VARCHAR 长度必须一致。仅对物理元数据中有明确 NUMERIC_PRECISION/NUMERIC_SCALE 的裸 DECIMAL 恢复完整类型，缺失信息不猜测，也不写回数据库。

## 参数与退出码

MYSQL_* / MYSQL_DB 指向控制面；SR_* / SR_DB 指向 FE/ODS 库。有效范围来自控制面配置，不用物理库全表冒充接入范围。

- 0：本次有效范围核验通过。
- 2：发现未对齐/物理不一致，输出 FAILED 和重试 evolve 指引。
- 未捕获配置/连接异常：进程失败；不作为审核通过。

严格只读：不发布成功、不打印补 registry SQL、不清账本、不重建业务表。发现问题交由负责人检查源/目标/DDL job，必要时安排已批准修复。

回归：`python -m pytest templates/dataphin/cdc_schema_registry_audit/tests -q -p no:cacheprovider`。无真实连接的测试不能替代双库六模式环境验收。
