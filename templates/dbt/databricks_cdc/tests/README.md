# dbt 阻断质量测试

| 文件 | 检查范围 |
| --- | --- |
| [ods_event_contract.sql](ods_event_contract.sql) | ODS（binlog）事件字段、操作与坐标内容 |
| [ods_hour_contract.sql](ods_hour_contract.sql) | 所选 ODS 小时输入范围 |
| [warehouse_event_contract.sql](warehouse_event_contract.sql) | ODS（数仓）事件与删除标记内容 |
| [warehouse_key_contract.sql](warehouse_key_contract.sql) | `cur` 源主键非空且唯一 |

4 个 singular tests 均 severity=error，随对应模型 blocking build；不采用成功 run + 可选 test 放行。测试 SQL/构建产物不证明数据源认证、完整历史基线、原 run/lease 或物理提交。

目前数仓唯一性是 `cur` 的 PK 唯一，不适用于 `hi/di/hf/df` 多分区表。后续需要按 `(dh|ds, PK)` 唯一、分区窗口、快照完整性、日终责任小时、删除/空窗口/回补等增加测试；当前独立生成器只提供内容级 preflight SQL，未执行真实 Warehouse SQL。

运行与未接线说明见 [项目 README](../README.md)。
