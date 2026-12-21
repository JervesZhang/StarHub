# 存量 TINYINT(1) → BOOLEAN 只读审计

## 元数据与部署约束

控制面 MySQL 是唯一 schema 元数据源；没有旧运行模式、authority 开关、双写或回退。StarRocks 仅负责业务表 DDL、加载与物理核验。先在测试环境完成真实 MySQL/StarRocks/Dataphin 验收及迁移预演，通过后统一上线与数据迁移，不混用新旧模板。

模板已内嵌共享 runtime，可单文件部署。修改共享契约后须运行 `python templates/dataphin/tools/bundle_schema_metadata.py` 和 `--check`；不得手改 generated block。安装/升级、审核导入和任务重发见[统一上线与验收手册](../../../cdc-manager/docs/schema_metadata_cutover_runbook.md)。

## 语义与范围

按 SRC_INSTANCE/SRC_SCHEMA/SRC_TABLES 审计 ODS。源类型来自已成功且与当前 latest 对齐的 binlog target_columns_json.source_type，包括保留的删除列；不读取旧 registry 或旧 StarRocks latest。

只报告源 TINYINT(1) 被物理映射为 BOOLEAN 的候选。显式 BOOL/BOOLEAN 源别名不是整数候选；unsigned 整数预期映射另行区分。物理展示 tinyint(1) 不能单独证明源是 BOOL，候选仍须核对原始 DDL，尤其 Debezium 可能规范化别名。

## 配置与安全

MYSQL_* / MYSQL_DB 为必需控制面连接；SR_* / SR_DB 为 FE/ODS 库。沿用 TINYINT1_REPAIR_MODE=audit，只读，不允许利用此任务修复或建表。

只有 SELECT/SHOW 与日志输出；不调用 schema evolve、不发布成功、不修改目标、元数据或账本。发现误映射由负责人安排审核后的专门迁移/重建/初始化，不能直接改 registry 或清成功状态。

退出 0 表示审计任务运行完毕（**不表示没有候选**）；异常退出 1。缺物理表/列会警告审计不完整，验收必须人工确认无不完整项，不能只看退出码。未对齐/缺少成功语义拒绝运行，不回退猜测。
