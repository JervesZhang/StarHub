# 数据集成文档导航

选择对应控制面后再使用操作手册。仓库代码基线为 `oversea@5cc7342`。已批准但尚未实现的要求列在[海外入湖契约与实施计划](./海外入湖契约与实施计划.md)。历史验收记录只描述当时的代码与环境。

| 用途 | 国内 cdc-manager | 海外 StarHub |
| --- | --- | --- |
| 架构 | [MySQL CDC 系统架构](./MySQL%20CDC%20系统架构.md) | [数据集成平台架构](./数据集成平台架构设计.md) |
| 运行链路 | [Dataphin 与 StarRocks 入仓](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md) | [S3、Airflow 与 Databricks](./MySQL%20CDC%20海外%20S3%20Airflow%20dbt%20Databricks%20实现方案.md) |
| 就绪和重跑 | [表分区就绪](./MySQL%20CDC%20表分区数据就绪判定方案（Dataphin%20StarRocks）.md) | [分区关闭、Schema 依赖与结果回写](./海外入湖契约与实施计划.md) |
| 部署与权限 | [CDC Manager](../cdc-manager/README.md)、[控制台手册](../cdc-manager-front/public/user-guide/CDC%20控制台用户操作手册.md) | [账号与权限](./组件对接与账号权限配置指导.md)、[运行包部署](../templates/airflow/STARHUB_DEPLOYMENT.md) |
| 汇报 | [技术](./国内%20MySQL%20CDC%20架构-技术汇报.html)、[项目](./国内%20MySQL%20CDC%20架构-项目汇报.html)、[交互图](./canvas/mysql-cdc-dataphin-starrocks-architecture.html) | [项目](./数据集成平台架构-项目汇报.html) |

## 操作和验收

- [登录与账号](./前后端登录方案.md) · [新库](./新增库接入指导.md) · [加表](./新增表接入指导.md) · [全量初始化与校正](./MySQL%20CDC%20全量初始化%26校正方案.md)
- [现行验收矩阵与历史用例](./MySQL%20CDC%20全链路测试用例文档.md)。海外采用统一 Landing 交付，CDC 要求同实例同小时 Schema 成功，done 只发布一次。数据成功以 Delta Commit 和经核验的 S3 签名回执为准，MySQL 账本用于查询和统计。Airflow 最终加载 Task 须等 Manager 确认持久化后才能成功，回写失败只补账。对应实现尚未全部完成。
- [AWS EKS 总览](./AWS%20EKS%20CDC%20部署总览.md)和 Kite 系列的应用示例针对 cdc-manager。中间件按 EKS、EC2、阿里云 ECS 各自版本适用。不能把原控制台镜像直接当作 StarHub 交付。

## 历史资料

旧 STG Delta、Auto Loader、流式 Pipeline、Delta 注释元仓和自动合并思考用于设计追溯。手工 Blocking Snapshot 保留风险分析。原 dbt 提案见 Git 基线及[阶段移交](./海外CDC-阶段结束与移交-20261215.md)。海外早期采购、官方复核、多轮验证和阶段验收保留当时的结论。立项书、Databricks 选型汇报、Data_AI_Infra 草图及 Iceberg 实验按规划或实验阅读。
