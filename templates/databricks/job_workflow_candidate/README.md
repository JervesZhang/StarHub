# 多表小时 Job workflow 内容候选（不可部署）

> **2026-12-15 最新检查点：第103轮RuntimeSpec.document目录引用隔离R122；adapter0.1.43。专项修订前7FAIL/0ERROR/3PASS，修订后10PASS；默认回归与依赖以round103实际封版报告为准。6类101case实际重跑，另8类63case仅保留新鲜度复验，合计14类164case。真实Cloud/runtime/schema/adapter写入及publish仍UNWIRED，总体NOT_ACCEPTED；I01–I07 OPEN、G1–G10 PENDING/evidence=null。第102轮及以前为封存历史。**


本候选保留首选 Job dbt Task → SQL Warehouse：schema_evolve → 每表 ODS(binlog)
blocking dbt build → **所有 ODS build 的 ALL_SUCCESS** → 每表 ODS(数仓) blocking
build。dbt build包含模型及对应两个error-severity tests；不是run+可选test。
49个source是本候选的保守本地上限，不是官网Jobs产品上限。

SourceScope固定完整源身份和两类物理目标，任务key由固定源身份生成；同catalog/schema
内的全部target须唯一并绑定完整Job leases。CLI只带现有10个固定摘要身份+stage+parent/task，
不带表名、SQL、target、批准、baseline。源表必须由可信runtime根据实际task key/run固定解析；
目前该runtime和adapter registry尚未实现，不能靠caller变量或反查自述receipt开启。

为独立adapter明确提供manual profiles_directory模式；dbt_task不混入warehouse_id/catalog/schema，
SQL Warehouse host/id/catalog/schema写入独立审核的profiles.yml，token仅引用DBT_ACCESS_TOKEN。
profile_bytes仅生成内容，须在固定Git提交的profiles目录提供完全相同文件；模板不含真实endpoint
或凭据。Databricks Job自定义profile/adapter支持、RunAs注入、依赖私仓分发均须P0实际验证；
真实SDK序列化通过不证明产品执行兼容。

schema_entry.py明确UNWIRED失败，不调用本地Worker、不进行任何演进/写入。
现有Cloud assembly/controller不接受WorkflowRelease；原single DbtTaskRelease及wheel0.1.1
不变，本候选没有接入写入或publish。不要直接上传job_settings.json、解除DAG暂停或声称已上线。

verify_task_artifacts仅核对每表目标、完整固定CLI、实际build模型/test结果及error severity；
结果显式CONTENT_ONLY，不能替代真实任务身份/GetRun、artifact认证、baseline、物理commit
fencing或全ODS运行质量屏障。不得用别的source成功artifact借全局target allowlist通过。

Job图之前仍必须由Airflow承载业务/Schema各自数据目录done检测及schema_ingestion，
向共享Schema两表固定A/V/C并发布不可变内容；本候选不把目录ready搬回cdc-manager。
本文任务图是演进之后的依赖建模，不证明前置InputAuthority已实现。


## 第55轮：整次完成运行内容核验（仍不可部署）

verify_completed_content消费完整分页/含history的GetRun内容及所有逐task artifacts，
精确核对5task双源图（一般为1+2N）、original attempt、固定Git used_commit、ONE_TIME、
唯一parent/task run id、每任务成功、完整依赖/compute/libs/timeout、resolved CLI及每表build。
拒绝partial/repair/retry/skip/warn/重复task或invocation/弱化全ODS依赖；仍不发API请求、
不认证inputs/artifacts、不核验物理提交或历史baseline、不授予写入或释放lease/publish。
RunTask不提供内部retry settings，必须另行验证精确JobSettings；观察到依赖和结果也不证明
运行期间Job编辑fencing或事务隔离。当前只支持空repair_history或精确ORIGINAL marker，
完整历史字段、SDK空数组省略及真实GetRun shape必须在P0复核，不能靠本地fixture绕过。

R75复现：document曾暴露SourceScope的__dict__，修改返回文档会改变已构建release及digest。
现使用asdict返回深复制的序列化快照；不声称Python frozen对象构成安全边界或认证批准。

## Multi-source hydration candidate (round 56)

`stage_input.py` matches the entire source/target map and reconstructs one task's
full model SQL/variables/relation from fixed load inputs. Candidate adapter 0.1.2
bundles this bridge. The task key must come from a future independent actual
GetRun task lookup, never caller CLI. This is CONTENT ONLY, not authentication,
live fencing, baseline, write authorization or quality/publication evidence.
The independent adapter and example materialization still ALWAYS reject writes.

## Round 57 read-only actual-task content path

Candidate 0.1.3 bundles `read_context.py`. It checks independent load inputs before
I/O, retrieves exact complete pinned Job settings and fully paginated original
GetRun with history/resolved values, derives task key ONLY from actual task run id,
and hydrates the selected fixed stage. Parent/selected task must be RUNNING; all
fixed predecessor tasks must have successful original content (warehouse depends
on ALL ODS, not only its own source). Unstarted tasks may have no run identity;
no identity/history/CLI is invented. Input content is rechecked after read APIs.

This explicit candidate is not registered in default runtime services. Synthetic
GET transport used in local installed-wheel tests is NOT authentication. Live
REST OAuth, approved release/input bootstrap, physical schema/commit/fencing,
quality artifacts and baseline still need implementation/integration evidence.
Settings checks are not Job edit fencing, predecessor SUCCESS is not a quality
barrier. The candidate adapter/materialization still refuse every write.

The candidate adapter library version is now an explicit fixed WorkflowRelease
field in serialized release bytes/digest. Missing/older version is rejected rather
than silently inheriting changed code defaults. This closes the adapter-pin digest
gap only; a digest is not approval, and artifact/wheel/Git contents still require
an independently authenticated deployment registry.

### 第58轮分页内容保全候选（2026-12-15）

独立发行adapter0.1.4，版本进入WorkflowRelease字节。GetRun仅合并四类官方数组和分页字段；其余全部父级envelope须逐页canonical完全相同，不能丢弃后续页新增/删除/变化的trigger、override或未知身份字段。运行时metrics变化也保守拒绝，需重新观察；不声称原子远程快照或真实分页可用性已验收。只读内容仍不授权写，默认services仍UNWIRED，G1–G10仍PENDING。


## 第59轮：显式小时 Cloud workflow 候选（仍不可部署）

独立 adapter 0.1.5 进入固定 WorkflowRelease，保留 0.1.4 历史 wheel。
`assemble_workflow` 在 Secret 查询前检查完整 source→两类 ODS 映射、目标集合及 host；
WorkflowHourlyController 与旧路径共享持久 slot/readiness/lease 流程，使用固定 REST bridge
验证完整原始任务图及所有已运行/成功任务的前置依赖。排队且已分配 run_id 不被误判为已执行。
remote SUCCESS 仍不释放 lease、不发布；FAILED 内容拒绝后仍停 SUBMITTED，需可信恢复机制。
这是本地候选进展，不是可信 bootstrap、InputAuthority、schema 入口或实际 Cloud 接线。
默认 services UNWIRED、adapter 拒写和 G1–G10 待验收状态不变。


## 第60轮：原始终态失败持久化（仍不可部署）

固定 adapter 0.1.6 与 release 字节一致，0.1.5 历史 wheel 不覆盖。
完整固定 JobSettings、Git、原始 history、任务配置及 resolved CLI 验证后，
终态失败父级要求所有已启动任务也终态；未执行下游只接受明确 skipped 内容，
不制造 run_id/attempt/resolved_values。未知状态、repair、矛盾图或缺任务保持拒绝。
完整失败观察通过现有 coordinator/MySQLRunStore 先持久化 FAILED 再使 Airflow 失败；
重启遇 FAILED 不再 HTTP/提交/repair。终态 UPDATE 故障回滚保留 SUBMITTED 后重查同一 run。
FAILED 与 SUCCESS 均不释放 lease、不发布；失败解除、人工重放、认证来源仍需真实 G7/G8/G9。
本地冻结 SDK0.63 状态词表只用于候选内容，未来新增码保守拒绝；不声称实时官网兼容。
默认 services/schema_entry UNWIRED、materialization 拒写以及所有真实集成闸门待验收不变。


## 第61轮：演进前 schema 上下文与持久启动候选（仍不可部署）

独立 adapter 0.1.7 进入固定 WorkflowRelease，历史 wheel 不覆盖。
`schema_context` 根据独立 FrozenPlan/目录、完整 source→两类 ODS 映射及固定 A/V/C，
在无 load plan、footer 或已演进 Delta 表的前提下生成全历史超集内容；
实际 `schema_evolve` 的完整原始 Job/GetRun lookup 与 dbt task scope 严格隔离。
`WorkflowSchemaStartupGate` 每 poke 重核内容/GET/持久 owner，继承有界 wait：
INTENT 仅等待、不 adopt；同一原始 run 的 SUBMITTED 仅表示启动就绪，不授权 DDL。
SQL-shape/SDK 合成 transport 不证明真实 MySQL/Cloud；默认 schema_entry/services
仍 UNWIRED，materialization 拒写，可信输入/DDL入口及物理 fencing 尚缺，G1–G10 全待验收。


## 第62轮：Delta 演进完整预检与最终精确列集（仍不可部署）

独立 adapter0.1.8 与固定 WorkflowRelease 一致，历史发行不覆盖。
DeltaTarget 在 describe/CREATE 前验证完整目标/业务列/固定两类系统列/类型/注释，
在 ADD/comment DDL 前验证全部已存在列身份及类型，阻断已知冲突导致的部分写。
最终复验要求物理列无重复/大小写别名、完整精确集合、类型/注释一致，
不再用数量或字典合并掩盖缺失列；保留实表列序供位置加载。
这些是本地内容算法，不是远程认证、DDL 授权或原子物理 fencing。
默认 services/schema_entry UNWIRED、materialization 拒写及 G1–G10 待验收不变。


## 第63轮：固定发布内容预检（仍不可部署）

独立adapter0.1.9与WorkflowRelease固定字节一致，历史发行不覆盖。
共享publish在事务前detach固定快照/列/overrides；全历史和retained超集逐列比对
类型/注释，保留实表列序，精确current版本与显式C id/坐标拒绝非法输入。
内容匹配不是物理复验、输入认证或写授权；不提供两层可信DDL执行器。
默认schema_entry/services仍UNWIRED、materialization拒写，G1–G10仍PENDING。


## 第64轮：跨目标演进预检与最终复验（2026-12-15）

- 既有单target串行算法会先修改ODS(binlog)，后发现ODS(数仓)已知类型冲突；后target写后，前target的中间验证也不能代表全局最终状态。新增专项校正fixture后，原算法5项actual FAIL，日志保留。
- `DeltaTarget.preflight`只读允许缺表/缺列，但完整验证已有物理列；`verify`重新核验精确列集合、类型、表/业务列注释并保持该target物理列序；`reconcile_batch`是显式opt-in底层候选，所有请求detach/验证后再做所有target预检，逐target重读、每DDL前回调，再在所有DDL后逐target最终复验。CREATE仍USING DELTA且无LOCATION。
- 20项新专项与既有18项Delta预检均actual PASS。含后target已知冲突零DDL、每条CREATE/ADD/comment检查、部分失败原异常传播/重试幂等、两层不同物理业务列序、callback不能改变固定请求、最终漂移拒绝以及默认schema入口仍UNWIRED。合成describe/DDL不是live UC/Delta证据。
- 该低层API不自行选择FrozenPlan、不鉴权、不授予物理fencing、不读写latest/history/cdc_dwd_table/lease。回调返回不代表授权；可信Runtime必须独立建立身份、原始RUNNING任务/持续owner与物理写隔离。已知冲突预检不消除并发TOCTOU窗口。
- 下一步仍需可信首选schema执行器，从独立固定A/V/C与完整source→两target映射构建批次，完成全target复验后再发布固定V/显式C及复用cdc_dwd_table进度；禁止重新capture current latest或调用只接受已收敛源的旧capture_warehouse充作pending演进。Delta DDL与MySQL元数据不原子，部分失败不得发布或释放所有权。
- 保留单done同数据目录/Parquet/小时调度/无STG/两类DeltaManaged/Airflow readiness基线。仅本地修订，不宣布无已知未关闭缺陷。I01–I07 OPEN、G1–G10 PENDING。

## 第65轮：固定pending版本数仓进度候选（2026-12-15）

- `capture_warehouse_fixed`在DDL前只读现有cdc_dwd_table，接受独立固定pending A/V/C；`publish_warehouse_fixed`在两层完整列类型/注释内容匹配且binlog固定V已发布之后，仅推进该表evolved_schema_version。当前latest V+1不复制为V+1，未来history不消费，固定A之前/相同位置的pending history阻断。
- 不增加源/模式进度表，不放宽旧capture_warehouse/validate_warehouse及load屏障。配置停用、删除、变更、进度倒退/超前拒绝；同版本重试不重置。两target物理列序可不同，已发布binlog列序必须精确一致。
- 29新专项加22既有专项51实际PASS；660默认回归实际PASS。扩展测试的共享COLUMNS污染及FakeDb路由错误单独保留日志，不算产品缺陷；history非法容器的真实异常边界已修复为I/O前ContractError。实际schema publish→warehouse publish及部分失败重试仅为合成事务测试。
- 底层内容数组不是物理核验、完整覆盖、身份或fencing证明；Delta/schema/progress并非同一事务。可信运行时仍需全target最终复验、原始SUBMITTED持久owner、实际RUNNING身份及物理写隔离，默认schema/services/materialization继续fail-closed。
- 独立adapter0.1.11实际禁网build/install及受影响依赖离线回归必须封存；最终状态以round65_template_review_local_result.json、round65_final_static_result.json、round65_actual_recheck.json、round65_snapshot_validation.json为准。本轮官方search/open未取得可用正文，没有新增实时官方兼容性声明。
- I01–I07 OPEN、G1–G10 PENDING/null，目标ACTIVE，整体NOT_ACCEPTED；真实Cloud/Databricks/S3/MySQL闸门不得被本地回归替代。


## 第66轮：固定双层 schema 执行候选及完整发布集合屏障（2026-12-15）

- 新增显式opt-in `schema_execution.py`：固定全部source/cur配置预检，所有目标预检与逐DDL身份/owner复验，完整最终target复验后才发布固定V/C及现有cdc_dwd_table progress。SchemaIsolation只有抽象部署接缝，不提供真实物理隔离、可信bootstrap或写授权。
- R86扩展回归实际FAIL：后target返回无效业务列内容时前source metadata已提交；修复为完整集合publication_content校验/detach在任何metadata commit之前。失败/修复日志保留；32执行专项含V+1、late/future C、取消/repair/paging、partial DDL/progress retry、owner丢失和隔离异常。合成测试不替代真实鉴权/DDL/MySQL/fencing证据。
- 不做自动submit/adopt/release、latest重捕获、进度重置或默认入口接线。Delta/schema/progress并非一个事务，隔离退出或最终owner失败仍返回失败，即使已有局部提交。默认schema/services/materialization仍UNWIRED。
- 独立adapter更新0.1.12，实际禁网build/install及受影响真实SDK/dbt离线回归须封存。本轮官方search/open未返回可用正文，不新增官方兼容性确认。
- 最终本地数值以round66_template_review_local_result.json、round66_final_static_result.json、round66_actual_recheck.json、round66_snapshot_validation.json为准。I01–I07 OPEN，G1–G10 PENDING/null，目标ACTIVE，总体NOT_ACCEPTED；不得宣布无已知未关闭缺陷验收。


## 第67轮：同会话发布事务守卫（2026-12-15）

- R87：首批5测试均实际FAIL，schema/progress事务内owner失效/取消后当前事务仍可提交。显式执行候选现在要求ledger与演进元仓使用同一专用non-autocommit MySQL会话；cursor级守卫先锁ledger及全部有序lease，后锁metadata，逐发布写及提交前复验原始运行，守卫不begin/commit、不重领lease。
- before测试是分会话合成fixture；after改为同会话SQL路由与SQLite rollback，并扩展12项专项。只证明本地顺序/错误传播/回滚，不是实际MySQL锁、外部并发、鉴权或物理隔离证明。已提交的前source/schema不能回滚；Delta/schema/progress仍非原子事务。
- 远程GET仍有最后观察→commit的TOCTOU窗口，数据库锁不隔离Delta外部writer；真实MySQL锁顺序/死锁/连接失败/Cloud取消与SchemaIsolation须G4/G7/G8实测。多次GET会延长持锁时间，真实延迟与超时预算仍需闸门证据。旧publish调用默认不带守卫，不能作为受保护Cloud入口。
- 独立adapter升0.1.13，默认schema/services/runtime/materialization继续UNWIRED。I01–I07 OPEN，G1–G10 PENDING/null。官方网页本轮未返回可用正文，不新增官方兼容性声明，总体NOT_ACCEPTED。


## 第68轮：发布会话活动事务约束（2026-12-15）

- R88首批4项专项均真实FAIL：cursor在事务外/commit后仍可返回owner；自动提交连接与发布中事务提前结束未阻止成功。显式执行候选入口要求同会话idle、精确False的get_autocommit及有界整数server_status；每次cursor守卫要求活动事务位且非自动提交。不会自行关闭autocommit、恢复事务、重连或重领lease。
- 固定PyMySQL1.1.2实际OKPacket解码/BEGIN/COMMIT/ROLLBACK方法在合成协议下7case禁网PASS，扩展12项状态测试PASS。这是driver状态内容/传播证据，不是服务器身份/真实InnoDB锁/锁竞争/断线集成证据。
- 发布中提前commit可能已产生不可逆局部提交；测试仅证明其后拒绝写history/progress、不返回成功，不声称回滚已commit的真实MySQL内容。实际driver SELECT EOF状态新鲜度未证明；禁止任意SQL、implicit-commit DDL、同连接并发、自动重连。真实G4/G7/G8仍需独立实测，SchemaIsolation仍无默认真实实现。
- adapter候选0.1.14；默认Cloud/schema/runtime/materialization仍UNWIRED。I01–I07 OPEN，G1–G10全部PENDING/null，整体NOT_ACCEPTED。本轮官方网页未返回可用正文，不新增官方兼容性核验结论。


## 第69轮：锁定行同版本 Schema 内容复核（2026-12-15）

- R89：发布此前仅SELECT版本号，锁定行同版本源/已演进字段漂移时仍能刷新target_columns及提交history；9项专项初次有7项缺陷场景未拒绝（11个failure含子用例），2项合法场景PASS。修复后9项PASS。显式执行候选中物理核验后的漂移现于首次schema UPDATE前拒绝，不继续进度发布；已完成的Delta DDL不回滚。
- 改为锁定完整latest行并验证明确source identity/version；current.version==fixed V时比较源comment/PK/columns；current.evolved_version==fixed V时比较已发布comment/PK/columns。JSON数组先解码，NULL/空注释规范化；不把版本相等当作内容证明。latest V+1可有不同源内容，仍只发布固定V；同版本target物理顺序允许独立重新核验后刷新。
- 独立adapter候选0.1.15；本地内容检查不是来源认证/真实行锁/Delta外部writer隔离，不能使SchemaIsolation或Cloud入口可用。跨Delta/schema/progress非原子，GET→commit TOCTOU和真实锁性能仍需G4/G7/G8。默认Cloud/schema/runtime/materialization继续UNWIRED，I01–I07 OPEN、G1–G10 PENDING/null，整体NOT_ACCEPTED。本轮官方页面仍未返回可用正文，不新增官方兼容性核验结论。


## 第70轮：固定 history 发布复验与当前方案检查点（2026-12-15）

- R90：捕获历史C中的事件缺失、替换或读取异常，以前不影响后续标记和进度发布。新增18专项覆盖完整固定集合、源identity、严格ID/坐标、comment/PK/columns/DDL、捕获的event_id/event_ts及异常回滚。初次12专项中11个方法未拒绝（12个failure含子用例），修正后的扩展18专项PASS；候选在全部物理核验后丢失history，现于首次metadata UPDATE前拒绝，已完成的Delta DDL不回滚。
- 发布事务按ID排序锁定全部捕获history行，并在首次写之前复验实际捕获字段。不读取新history替代固定C；合法已应用行支持rowcount=0。event_id/event_ts仅在输入实际捕获时比较，当前HISTORY_FIELDS未捕获它们，不据此声明原始事件认证或完整原始事件绑定。
> **2026-12-15 已封存历史检查点：第77轮；836项默认回归PASS、101项CLOSED_LOCAL。R101修复Decimal数字抽取静默转正/畸形表达式回退与单参数精度丢失，完整解析显式DECIMAL/NUMERIC、裸类型严格整数元数据，发布在SQL前拒绝；保留原始schema、Delta边界及reviewed override。独立adapter0.1.23实际离线构建/安装、12类111依赖case内容/完整来源/新鲜度PASS（本轮重跑6类69case）。默认Cloud/runtime/schema入口仍UNWIRED拒写，I01–I07 OPEN、G1–G10 PENDING，总体NOT_ACCEPTED。第76轮及以前为已封存历史检查点；本地PASS不代替真实集成验收。**
- 默认Cloud/schema/runtime/materialization继续UNWIRED且fail-closed。内容校验不构成来源认证/真实MySQL行锁/物理SchemaIsolation/跨层原子性；真实锁、保留清理、死锁、权限及执行时序仍需G4/G7/G8/G10。I01–I07 OPEN，G1–G10 PENDING/null，总体NOT_ACCEPTED。本轮官网检索/open仍无可用正文，不增加官方兼容性核验结论。
- 实际默认回归、独立依赖安装/验证、静态检查及字节快照，统一参见`review_evidence_20261214/round70_evidence_notes.md`；本地证据不替代真实Cloud验收。


## 第71轮：进度审计与固定版本重试（2026-12-15）

- R92：现有国内cdc_dwd_table.updated_at带ON UPDATE，国内元数据文案要求进度写显式SET updated_at=updated_at。海外两处UPDATE原未保留，导致进度成功后旧固定配置重试可能误报变更。本轮两处均显式保留updated_at；last_evolved_at仍作为进度审计更新，真实配置修改仍拒绝。
- 新增10专项SQL形状/合成ON UPDATE回归；before为6failure/2error，after全PASS。覆盖固定/legacy成功重试、同版本只读、实际配置编辑拒绝、失败回滚及重试。合成效果不证明真实MySQL行为或锁，真实G10仍待验证。
- 默认Cloud/schema/runtime/materialization继续UNWIRED且fail-closed，I01–I07 OPEN、G1–G10 PENDING/evidence=null、总体NOT_ACCEPTED。物理隔离/受信入口/远程任务/真实提交仍须独立证据。官网open本轮未取得可用正文，不新增官方兼容性核验结论。
- 最终默认757测试、92 CLOSED_LOCAL、独立adapter0.1.17及12类107case结果以review_evidence_20261214/round71_evidence_notes.md及实际最终报告为准；本地通过不替代真实Cloud验收。


## 第72轮：原始Schema完整性与源快照审计（2026-12-15）

- R93：原valid_snapshot仅判CREATE/ALTER与非空列列表，缺名称/类型、重复大小写列、系统列、非法PK/已知属性仍可能进入latest。解析器对False/0/NULL等容器使用truthiness归一。现不筛列，不发明PK；畸形容器拒绝，缺失PK保留NULL，不完整可序列化事件只存history后报错，latest不修改。显式空PK仍允许，不等于数仓cur可加载；未知属性保持原样。18专项PASS。
- R94：latest.updated_at没有ON UPDATE，接受新结构/注释或同结构新坐标原未设置时间。两条UPDATE补UTC_TIMESTAMP(3)；新内容仍升version，同结构坐标推进不升version，普通重试/旧事件不更新时间，冲突回滚，不触碰evolved/target快照。8专项PASS。
- before/after原始日志、独立候选adapter0.1.18及实际783默认测试/94 CLOSED_LOCAL/12类107case结果统一见review_evidence_20261214/round72_evidence_notes.md。本地原始形状检查不证明完整性来源认证、实际Connector字段兼容或真实MySQL/Delta事务。
- I01–I07 OPEN、G1–G10 PENDING/evidence=null，总体NOT_ACCEPTED；默认Cloud/schema/runtime/materialization UNWIRED/fail-closed。官网open本轮未取得可用正文，不新增官方兼容性核验结论。

## 第73轮检查点

非文本DDL拒绝、UTC毫秒有界精确计算已补12项本地回归。候选adapter0.1.19仍UNWIRED/拒写；最终构建/回归/证据见`docs/review_evidence_20261214/round73_evidence_notes.md`，不证明真实Cloud/G1–G10。

## 第74轮：共享MySQL UTC会话

候选adapter0.1.20在TLS连接后统一初始化UTC并读取验证会话时区及autocommit，检查SET OK状态。本地9项专项与固定PyMySQL协议解码不证明真实MySQL/Cloud；G8/G10需在服务器非UTC默认会话下补证。完整证据见 `docs/review_evidence_20261214/round74_evidence_notes.md`，默认UNWIRED/NOT_ACCEPTED。

## 第75轮：原始schema身份与库路由

原始`tableChanges.id`不再全局剥除引号或字符串强转；两组件逐一校验保守标识及成对引号，不支持/畸形身份在history SQL前拒绝。只有missing/NULL `databaseName`回退到合法`source.db`，显式False/0/empty等值拒绝；合法其它数据库继续过滤。合法unquoted/双引号/backtick的raw id保持国内event-id算法，不新增source.db与databaseName强制相等的兼容假设。真实Connector标识格式/多库路由及MySQL需补G4/G5/G10证据；保守不支持标识需显式政策，不能静默改名。完整证据见 `docs/review_evidence_20261214/round75_evidence_notes.md`，本地PASS不等于生产验收。

## 第76轮：固定 schema 列内容统一校验

R100：固定当前/已消费schema与已收敛加载不再接受ingestion判定为audit-only的畸形列属性。抽取既有valid_columns形状校验，共享至desired_columns与converged_schema；comment只允许text/NULL，optional严格bool，length/scale/position严格int/NULL且position>=1，type字段须text/NULL且至少一个非空。不能通过已收敛version相等、type override或retired列绕过，publish在SQL/commit前拒绝。未知vendor属性、合法NULL及原始快照保持，未改变DDL安全策略/类型映射范围，不证明实际源schema完整/真实Delta隔离。

9项合成专项、完整默认回归、独立adapter0.1.22 wheel和安装字节复验、12类111case（本轮实际重跑6类69case）见 `docs/review_evidence_20261214/round76_evidence_notes.md`。真实G4/G5/G6/G9需实际Connector schema属性、混合Parquet、Managed Delta和拒写/进度日志。Cloud采购/部署、InputAuthority、runtime、物理隔离与G1–G10仍未通过；本地PASS不是验收完成。

## 第77轮：Decimal 显式声明精确解析

R101：mysql_type不再用findall提取数字，避免负精度/负标度转正、尾缀/括号/多参数畸形表达式按元数据回退，以及DECIMAL(p)忽略p。完整解析DECIMAL/NUMERIC(p,s)与(p)，单参数scale=0；只有裸DECIMAL/NUMERIC可读取严格int的length/scale，仍执行Delta p<=38、0<=s<=p边界。表达式优先，已提供表达式不被无关元数据替换。显式reviewed override与原始columns_json/DDL audit-only策略不改变，未扩大到任意MySQL类型语法，也不证明真实Connector格式/投影兼容。

11项合成专项覆盖固定builder/反序列化输入、瞬态history与publish SQL/commit前拒绝；独立adapter0.1.23、默认836tests、101 CLOSED_LOCAL及12类111case（本轮重跑6类69case）详见 `docs/review_evidence_20261214/round77_evidence_notes.md`。真实G4/G5/G6/G9须核对采购BOM中的Connector Decimal格式、precision-only/bare metadata、Parquet decimal逻辑类型和managed Delta实际读写、拒绝/质量/进度证据。默认Cloud/runtime/schema仍UNWIRED，I01–I07及G1–G10未关闭，不能宣布验收完成。

## 已封存历史审核指针：第78轮（2026-12-15）

849项默认测试/102项CLOSED_LOCAL，13项Airflow小时输入专项通过；总体NOT_ACCEPTED，I01–I07 OPEN、G1–G10 PENDING，Cloud/runtime仍UNWIRED。上方第77轮及其他数字仅为历史检查点。R102关闭falsey非法conf静默选小时，并统一隔离local原型的allowlist、显式null和微秒检查；合法manual/backfill仍保留。当前证据见工作区docs/review_evidence_20261214/round78_evidence_notes.md与四份主方案。adapter0.1.23执行内容未改，沿用第77轮独立wheel；本轮README只更新审核说明，不冒充重新发布或新的运行环境兼容性认证。

## 已封存历史审核指针：第79轮（2026-12-15）

865项默认回归/103项CLOSED_LOCAL，16项static CLI专项通过；UNWIRED，I01–I07 OPEN、G1–G10 PENDING，NOT_ACCEPTED。通用static默认读取registry当前轮，支持显式--report且要求同轮；依赖source/fixture/artifact逐项内容复验与主report摘要完全一致，重跑依赖后须重跑主report。输出不得覆盖源/主报告/registry/依赖或历史checkpoint。adapter0.1.23执行包保持第77轮，不以README变更冒充新发布；当前证据见工作区docs/review_evidence_20261214/round79_evidence_notes.md。

历史命令示例（当前registry已前移，禁止写回历史report）：
```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round79_template_review_local_result.json
# runner exit 2 = 本地通过但NOT_ACCEPTED，exit 1 = 本地失败。
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round79_final_static_result.json
# 或加 --report docs/review_evidence_20261214/round79_template_review_local_result.json
```

上述exit0只证明保存内容一致性；不是Cloud认证或G1–G10验收。

## 已封存历史审核指针：第80轮（2026-12-15）

881项默认回归/104项CLOSED_LOCAL，16项S3预算专项；独立adapter0.1.24实际构建/安装，12类111case完整来源/内容/新鲜度PASS。UNWIRED，I01–I07 OPEN、G1–G10 PENDING、NOT_ACCEPTED。候选每小时目录200files/1GiB/20pages/1000entries，done预算前置、实际列表首次越界拒绝、严格分页完整性与持久receipt同策略；不使用MaxItems部分成功，不宣称真实S3容量或采购版本兼容。当前证据见工作区docs/review_evidence_20261214/round80_evidence_notes.md；历史wheel与snapshot保持原样。

```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round80_template_review_local_result.json
# exit2 = LOCAL PASS but NOT_ACCEPTED
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round80_final_static_result.json
```

## 历史审核指针：第81轮（2026-12-15）

主回归CLI仅允许当前registry轮次的canonical主报告路径，预检在发现/执行之前；strict registry JSON、非布尔正整数轮次、拒绝symlink/目录输出、同目录独占临时文件并原子replace，避免历史证据/模板/registry/依赖覆盖及hardlink截断。失败replace保留旧报告并清理自己创建的临时文件；不宣称恶意文件系统race或Cloud认证防护。14项输出隔离专项纳入实际回归。执行包未改，沿用第80轮adapter0.1.24独立wheel/安装，README和review CLI改变不是新执行版本。全部真实G1–G10仍PENDING、默认UNWIRED，NOT_ACCEPTED。最终统计/证据以docs/review_evidence_20261214/round81_evidence_notes.md与同轮主报告为准。

```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round81_template_review_local_result.json
# exit2 = LOCAL PASS but NOT_ACCEPTED; exit1 = LOCAL FAIL
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round81_final_static_result.json
```

## 第82轮：S3对象完整读取（不是生产验收）

- 修复单次read将短读的完整JSON前缀误当整个done、或Schema JSONL仅摄入首段的缺陷；初读、最终done身份核对、recheck与Worker schema_ingestion复用完整读取器。EOF前不提供任何输入；ContentLength存在时严格非布尔整数并核对实际字节；done64KiB、Schema最大16MiB、单次64KiB、最多1024次为固定保守候选资源策略，超限拒绝不截断成功。
- 成功与失败均关闭Body；read/close异常脱敏，KeyboardInterrupt保留。缺失ContentLength仅兼容历史本地fixture，不是生产GetObject/BOM通过、冻结、checksum认证或生产者已完成证明。
- R106的17项实际短读/尾随/长度/预算/关闭/控制器与Schema摄入专项纳入默认回归；执行内容改变，adapter候选版本统一0.1.25，独立wheel/安装与全量验证以第82轮最终证据为准，不改历史包。
- 2026-12-15已通过获批只读HTTPS取得botocore StreamingBody与AWS GetObject官方HTTP200正文：read(amt)至多返回amt字节，GetObject包含ContentLength。实际正文/摘要在round82_official_http.json；不是已安装botocore版本、真实网络、S3权限或G3通过证明。
- 最新证据：review_evidence_20261214/round82_evidence_notes.md。I01–I07 OPEN，G1–G10 PENDING、evidence=null；Cloud/runtime/authority/schema/materialization默认UNWIRED/fail-closed，总体NOT_ACCEPTED。

```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round82_template_review_local_result.json
# exit2 = LOCAL PASS but NOT_ACCEPTED; exit1 = LOCAL FAIL
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round82_final_static_result.json
```

## 第83轮：真实本地S3 SDK证据补强（不是真实S3/Cloud验收）

- 隔离安装固定候选boto31.40.76/botocore1.40.76及传递依赖，真实StreamingBody、Paginator与Stubber执行12case；socket连接阻断且网络尝试0。候选pin不是最新版声明、Cloud采购BOM或Airflow Amazon provider兼容认证。
- 实际短读到EOF/ContentLength/关闭、分页ContinuationToken、空schema小时receipt、HEAD404仅pre-freeze pending、HEAD403与HEAD后GET404拒绝、尾随done、第二次done变更、同长度ETag替换、分页403/重复token与预算前置均验证。旧R106单次read算法在实际安装SDK下12case中6FAIL；当前代码12PASS。没有新增产品缺陷编号，不能把故障数当作6个新问题。
- SDK关键实现文件与安装版本receipt复制到正式证据并做fixture哈希检查；不把合成Stubber响应称为AWS认证、真实GetObject、冻结或生产者完整性。真实G1–G10仍PENDING/evidence=null，I01–I07 OPEN，总体NOT_ACCEPTED。
- 执行模块未改，沿用第82轮adapter0.1.25wheel/独立安装，不为新增验证器虚增执行版本；最新主报告、13类123依赖case及封存复验以review_evidence_20261214/round83_evidence_notes.md为准。

```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round83_template_review_local_result.json
# exit2 = LOCAL PASS but NOT_ACCEPTED; exit1 = LOCAL FAIL
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round83_final_static_result.json
```

## 第84轮：真实Airflow3发行包离线接口审核（2026-12-15）

本轮隔离安装apache-airflow/core3.1.3、task-sdk1.1.3，以真实DAG/BaseSensorOperator/PokeReturnValue/CronDataIntervalTimetable/SerializedDAG执行四个批准非DST时区的DAG构建、序列化往返、小时区间→请求，manual双hour、非法conf在services前拒绝、missing done reschedule/过期timeout、backend失败、remote成功不发布与默认UNWIRED拒绝等16case。只有controller/TaskInstance最小上下文合成；包API未mock，socket connect全部阻断；仍无真实Airflow scheduler/DAGprocessor/executionAPI/Cloud、S3/Databricks/MySQL证据。

3.1.3/1.1.3是本次固定审核候选而非最新版/采购版本；依赖由当前resolver解析，全部版本见candidate_install_receipt.json，并非官方constraints或供应商BOM。Windows实际发出POSIX支持警告，不能据此声明Windows或Cloud部署支持。在线web工具本轮未返回可用文档内容；用实际下载发行包源码作接口证据，不声明完成新官方文档在线兼容性核验。

首轮15PASS/1FAIL源于验证器误把AirflowException当RuntimeError，模板实际正确拒绝非法conf；完整初始报告/fixtures/验证器源码保留round84_airflow_initial/。修正验证器精确异常类型并从sensor.poke验证进入services之前拒绝，不改产品代码、不虚增R107。执行模块未改，复用第82轮adapter0.1.25的wheel/独立安装。完整14类139cases内容/来源/fixture/artifact新鲜度进入主runner；I01–I07仍OPEN、G1–G10 PENDING/evidence=null，UNWIRED/NOT_ACCEPTED。详见round84_evidence_notes.md与同轮主报告。

## 第85轮：直接readiness请求绑定（2026-12-15）

R107：此前prepare/poll已校验固定request，但公开readiness未在首次S3 lookup前校验。直接请求不同deployment_digest、DAG、timezone或duck类型仍进入receipt；不能把后置内容失败等同前置拒绝。复用_request在readiness首行拒绝，legacy及多源Workflow继承生效，不改变小时路径、同目录done、Parquet、schema ingestion或Manager边界。

10项专项覆盖两类controller各4个非法请求与1个合法只读路径；旧源码8FAIL/2PASS、修订后10PASS，均为合成backend/SQLite，不是真实S3权限或Cloud认证。初始测试另有tuple/list预期错误造成9FAIL，原日志保留，修正测试后才用8FAIL作为产品复现。

执行模块变更，adapter0.1.26将独立重建/安装，不改历史0.1.25wheel或安装。五类完整test-tree来源清单纳入新test，workflow第22case实际执行10专项并核对PASS/count/noSkip；7类94case需本轮实际重跑，另6类42case仅完整保留证据新鲜度复验，总14类139case。正式主报告/静态/封存/独立复核为最终证据，不能以预检或摘要代替。

I01–I07 OPEN、G1–G10 PENDING/evidence=null，Cloud/runtime/schema/写入发布仍UNWIRED，NOT_ACCEPTED。未把修订变成审批、输入冻结、权限或生产验收通过。

## 第86轮（2026-12-15）

R108配置读取显式事务结束后再owner检查/Delta I/O；7专项PASS。adapter0.1.27独立wheel/安装，不改历史发行。主报告/依赖/封存以本轮实际文件为准；Cloud/runtime/schema仍UNWIRED，I01–I07 OPEN、G1–G10 PENDING，NOT_ACCEPTED。

## 第87轮修订（2026-12-15）

R109：schema_ingestion单次消费输入，逐条复制后记录unsafe状态；不再二次遍历耗尽生成器或提交后重判可变内容。审计历史仍短事务提交后报错，原始iterator/commit错误保留。11专项实际PASS；adapter0.1.28实际独立离线构建、安装PASS；全量回归与证据结果以第87轮主报告和notes为准。UNWIRED / NOT_ACCEPTED，不是Cloud认证或物理fence。

## 第88轮 schema GET 快照绑定（2026-12-15）

R110：Worker原型schema GET增加IfMatch，并在parse/ingest前校验已观察快照的key/size/ETag及完整EOF。ETag不是checksum/认证/version retention/producer freeze/physical fencing；逐文件与逐来源短事务仍可保留前序审计，不宣称全批原子。adapter候选包0.1.29，Cloud默认UNWIRED。15专项和实际boto3/botocore Stubber 5项增量仅为本地证据，不是S3/Cloud/MySQL集成，I01–I07/G1–G10未关闭。

## 第89轮原始Schema事件小时归属（2026-12-15）

R111：parse_records在数据库/tableChanges过滤前按显式schema_hour与timezone校验每条原始source记录顶层ts_ms；使用整数毫秒半开区间，避免极值时区转换溢出。Worker原型必须传递小时对；无context的兼容解析不授予就绪/覆盖权限。空变更、其他数据库同小时继续合法且不伪造Schema；错误小时在ingest前失败。schema_hour仍只是归属，不是source覆盖/producer freeze；不更改国内元仓。candidate adapter0.1.30，Cloud默认UNWIRED；17专项及S3 SDK新增5项仅本地证据。I01–I07 OPEN、G1–G10 PENDING/evidence=null。

## 第91轮：固定部署注册表与 workflow 接线候选

`approved_runtime_candidate.ApprovedRuntimeRegistry` 提供固定 active DAG/generation/runtime digest、撤销与半开有效期检查，完整 RuntimeSpec/WorkflowRelease/config/CA 预检后调用 assemble_workflow；资源获取后再次检查有效期，失败关闭资源且不自动释放台账租约。27项本地正负场景，不构成真实 Cloud 认证或物理 fencing。所有批准、bundle、clock、authority 和 dependencies 只能由独立受保护部署代码供应，不能来自 DAG conf/XCom/Variable/Connection 内容；本类不实现批准签发或当前注册表分发。旧注册表重放仍需平台防护，远程长期写入须另接逐写授权。默认 services、schema entry、adapter 写入及 publish 仍 UNWIRED，adapter0.1.31；I01–I07 OPEN、G1–G10 PENDING/evidence=null。


## 第92轮：固定小时 Schema 捕获候选（2026-12-15）

- 新增 `PinnedSchemaCaptureCandidate`，固定部署/DAG/timezone/config、目录、metastore 与完整 source→two-target scope；运行参数不能覆盖目录、target 或 isolation。构造输入必须来自独立保护部署，不接受 conf/XCom/Variables 自声明批准。
- 首先验证 readiness 内容与批次字节预算，在必需的 `SchemaCaptureIsolation.hold` 中重新检查真实目录与固定 receipt 完全一致；业务 `.parquet`、Schema `.json`，同目录单 `done.json`，无额外 Landing 控制文件或 Manager 就绪表。
- Schema 对象按固定列表与 IfMatch 完整读至 EOF；所有对象解析及原始顶层 `ts_ms` 的 schema_hour 归属验证完成、两类目录再复检后，才执行现有 ingestion；拒绝未配置 table，批次本地预算 16 MiB / 10,000 events。该预算只是候选保护，不是生产容量验收。
- 复用国内 latest/history 两表及现有 ingestion/capture，逐表捕获固定 A/V/C；空 Schema 小时也必须有每张表已有 baseline，不能初始化或空成功。A/V/C bytes 完整绑定 request/config/readiness/metastore/two-target；最后再次复检目录。
- ingestion 与逐表 capture 分别提交，**不是批次或全链路事务**。后续表缺失、目录变化或 isolation 退出失败可留下之前已提交的元数据/audit，必须失败且不得宣称自动回滚。中断/错误不能被无效 context suppression 转成 None/成功，cleanup 不覆盖主错误。
- 28项新增场景覆盖有效/空目录、混合小时、后续坏对象不提前入仓、对象替换、目录变化、未配置来源、超限、baseline缺失、部分提交、context suppression/cleanup/中断、固定参数与默认UNWIRED。使用合成 S3/isolation/ingestion 和本地 DB 形态，不是真实身份、权限、排他或源覆盖证据。
- 本组件**没有 `capture_and_publish`**，不接线 Cloud 默认 services/schema entry，不执行 Delta/publish/租约释放；`SchemaCaptureIsolation` 没有默认实现。独立批准及当前snapshot分发、producer freeze/源覆盖的真实隔离、immutable input publication/remote access、远程逐写guard仍需实现并认证验收。I01–I07 和 G1–G10 均不因此关闭。
- 本轮属于 I01 实现增量，不为新功能虚构“修复前”缺陷或新增 CLOSED_LOCAL 编号。adapter 0.1.32 新目录独立构建/安装，原历史安装和快照不改。实际重跑与保留新鲜度复验分开记录；结果见 `round92_evidence_notes.md` 和实际 JSON。


## 第93轮：固定版本 S3 输入发布候选（2026-12-15）

- 新增 `S3InputPublisherCandidate` 与 `PublishedInputCandidate`，固定部署、DAG/timezone、配置、release/workspace/job/metastore、完整 source→two-target、S3 region/bucket/prefix、ExpectedBucketOwner 和 KMS key ARN。运行参数不允许覆盖这些值，部署来源仍必须独立保护。
- 发布对象是已有 `FrozenPlan` 的单个规范运行输入 bundle，**不是新增 Landing manifest、done 或控制目录协议**。Landing 保持业务 Parquet、Schema JSON Lines，各自数据目录单 done.json；本候选与任意 Landing 根目录重叠即拒绝。未启用该候选时不增加生产存储约束。
- 内容寻址 key + `IfNoneMatch='*'` 条件 PUT；要求非 null VersionId 与固定 KMS 响应，随后按 VersionId/IfMatch/owner GET，全 EOF、长度与实际 bytes/SHA 校验。仅准确 412 PreconditionFailed 比较已有完整对象；409/403/超时/未知结果均失败，不无条件重试、删除不确定对象或释放租约。
- 读取时对独立固定上下文与 persisted FrozenPlan 再验证，不重新捕获当前 schema。缺字段、版本/ETag/长度/KMS或bytes不同、短读/截断、超限、close失败、中断均不得成功；异常脱敏，已有主错误不能被 cleanup 覆盖。
- **条件写、VersionId、KMS参数和hash只证明候选局部一致性**，不证明真实认证、权限、retention/Object Lock、独立批准、producer freeze、源覆盖、physical fencing或全链路原子性。默认 Cloud services/schema/adapter 写入与 publish 仍UNWIRED；没有 capture_and_publish，也不接入 remote authority。I01–I07、G1–G10均不因此关闭。
- 新增32项合成场景和5项真实boto3/botocore Stubber请求形状/StreamingBody场景；不把新功能或测试夹具ARN修正虚构为既有产品缺陷关闭。独立adapter0.1.33在新目录构建、安装；实际重跑6类96项，与8类61项保留新鲜度复验分开记录，结果见round93_evidence_notes.md。

## 第96轮：快照坐标与字段存在性（2026-12-15）

- R114：同坐标冲突规则原不一致。普通dbt及独立adapter质量测试将不同PK的合法snapshot read误判冲突，而Worker漏检跨PK的流式事件坐标冲突，且漏检非正epoch。修订为所有事件按PK+coordinate校验重复内容；非r流式事件另按全局coordinate校验。源表固定路由和真实row次序要求不变；PK变更事件需真实row分辨，禁止伪造序号绕过。仓库重建仍须对完整ODS历史写前检查，不靠当前小时测试替代。
- R115：payload指纹原只to_json原始payload，未固定ignoreNullFields且遗漏物理schema/presence。改为payload+固定物理schema+行镜像presence，显式ignoreNullFields=false；不纳入Landing小时/revision/URI。保守的物理形状差异会产生不同指纹，不假定兼容投影可合并。指纹格式变更是迁移闸门：若已有ODS旧指纹数据，必须冻结源、保留完整baseline并按新版本全量重新投影/回填，再原子切换；不得将新旧指纹混入历史或只重载新小时后宣称完整。真实timestamp/map/decimal/编码与序列化确定性仍属G5/G6/I05待验。
- 专项12个测试方法：修订前7条失败断言（含epoch两个subtest，6个失败方法、6个成功方法），修订后12个方法PASS。SQLite执行实际生成的只读校验SQL，表达式检查不是Databricks执行。初次修订CTE名与输入表冲突的4ERROR报告原样保留，改为派生表后实际重跑通过。
- adapter0.1.36新staging/wheel/install，不改封存旧包。默认回归1,091项/115项CLOSED_LOCAL与依赖结论以round96实际封版为准；9类117case计划实际重跑，另5类47case仅保留fixture/source/content新鲜度复验。
- 本轮官方web工具未返回正文；经批准读取并保存Databricks to_json、Apache Spark JSON选项、Debezium MySQL快照官方正文3份，源URL/HTTP200/raw/text/hash在round96_official_documents/index.json。官方明确snapshot read共享binlog position；JSON NULL选项可配置。不是版本BOM/真实Cloud兼容/SQL执行证明。
- I01–I07仍OPEN，G1–G10仍PENDING/evidence=null；Cloud默认runtime/schema/adapter写入/publish仍UNWIRED，总体NOT_ACCEPTED。

## 第97轮：源epoch基线及删除生命周期（2026-12-15）

- R116：旧Worker仅拦截全历史首条UPDATE，漏检DELETE后直接UPDATE和新epoch首条UPDATE。本轮完整历史event/coordinate校验后，按PK+坐标去重，再按PK+epoch检验首条与前条op；拒绝缺失CREATE/READ的恢复，保留合法墓碑、重建和重放。12专项原5FAIL、修订12PASS，实际Worker写前guard语句在SQLite执行，不是Databricks执行。
- source_epoch是显式baseline切换，不自动承认跨epoch日志连续；业务当前态SQL与load_plan的文案检查项不是独立授权或真实baseline证据。新增函数与Worker补丁不意味着Cloud adapter已接通；真实部署必须写前执行全历史同等屏障，G10行级对账/空小时修正/跨epoch及回滚必验。
- adapter0.1.37独立构建/安装，9类117case受影响校验实际重跑，其余5类47case仅保留内容/来源/新鲜度；默认回归和封存结果见round97_evidence_notes.md与对应报告。官方lag HTTP200/raw/text/hash仅文档证据。
- I01–I07 OPEN、G1–G10 PENDING/evidence=null，Cloud runtime/schema/adapter写入/publish仍UNWIRED，总体NOT_ACCEPTED。

## 第98轮：schema主键覆盖校验（本地修订，不是Cloud验收）

R117已复现：直接desired_columns/evolve/publish允许空主键，pending历史声明主键缺列仍可提交覆盖。现要求非空唯一合法PK且每个A/C快照包含全部PK；保留合法复合主键、历史列乱序、目标保留列和显式history ID发布。固定Cloud输入此前已有相关拒绝校验，不能算作Cloud接线完成。10项专项修订前6FAIL/4PASS、修订后10PASS；当前证据见docs/review_evidence_20261214/round98_evidence_notes.md，真实G1–G10及I01–I07不变。

## 第99轮：数值声明映射审核

R118不再按括号前基类型自动映射参数化FLOAT/DOUBLE及ZEROFILL；要求显式reviewed override，支持普通整数显示宽度，保留Decimal/unsigned和原始schema策略。专项、原始字节重放、独立安装算法及实际离线回归见本轮证据报告；真实connector/Parquet/Delta仍待G4/G5/G6实证，不视为Cloud已实现。

## 第100轮：独立source_epoch的数仓carry隔离（R119）

- 原generation/carry窗口仅按PK/CREATE-READ世代分组，新source_epoch首条合法DELETE缺列时会取到旧epoch值。仅修订lifecycle guard不能消除此串值；不能为修补投影而禁止合法墓碑。
- 共享dwd_current_select的generation及carry窗口加入source_epoch，Worker与固定dbt load-plan同用。仍保留同epoch缺列补值、显式NULL、DELETE→CREATE/READ和回放去重；旧epoch残余键的整体处置不在本次修补范围。
- 13项专项修订前5FAIL（4项执行生成SQL的行级串值与1项load-plan结构），修订后13PASS。SQLite仅严格lowering last_value(struct,true).value/array_contains，不是Databricks语义或性能证明；实际dbt编译、独立安装wheel及封版报告另有证据。
- adapter0.1.40新制品，不覆写99及以前。G6/G9/G10/I01/I06必须在真实SQL Warehouse验证跨epoch缺列/显式NULL墓碑、same-epoch carry和baseline切换；不将本地PASS或官方文档当作Cloud通过。
- 证据：docs/review_evidence_20261214/round100_evidence_notes.md；真实验收执行计划round100_live_gate_acceptance_plan.md。I01–I07 OPEN，G1–G10 PENDING/evidence=null，总体NOT_ACCEPTED。

## 第101轮：Schema JSON Lines物理分帧（R120）

schema_ingestion原先使用str.splitlines，将JSON字符串中合法的U+0085/U+2028/U+2029拆成记录，注释和DDL被拒绝；同时将VT/FF/ASCII记录分隔/裸CR等非法JSONL分隔拆成两个有效事件，并把非法Unicode空白行静默跳过。现仅按LF物理分帧，JSON ASCII whitespace接受CRLF，保留既有ASCII空白行兼容；Unicode字符串及转义内容保持原值，非法分隔必须strict_json拒绝。

17个完整方法修订前含15个失败subtest/完整方法记录及10个error记录（不是25个独立方法）；修订后17PASS。原始bytes/独立安装包另行复验。新adapter0.1.41，不改100及以前封存。Python/Databricks官方文档只证明公开解析选项/字符串语义，不证明Cloud BOM或真实Sink事件字节。G3/G4需真实UTF8 JSONL、LF/CRLF、非ASCII注释/DDL以及非法分隔拒绝、无发布证据；I01–I07/G1–G10仍未关闭。

## 第102轮：事务BEGIN失败隔离（R121）

BEGIN命令可能已到服务端但响应丢失；原helper在清理边界外执行BEGIN，导致异常或任务中断后连接仍可复用。现对BEGIN单独捕获BaseException，尽力关闭专用连接并原样抛出主异常；不执行事务体、不重试、不发ROLLBACK/COMMIT。关闭失败不得覆盖主异常，正常commit/body失败rollback语义不变。

13方法修订前11FAIL/0ERROR/2PASS，修订后13PASS，保留最初夹具错误（10FAIL/1ERROR/2PASS）不计产品缺陷。SQLite实际启动事务后丢响应、MySQLRunStore及远端coordinator无提交反例为本地证明；不能替代真实MySQL断线/锁释放、Cloud中断恢复、Delta物理写入与发布闸门。G4/G7/G8须补充真实BEGIN响应丢失、关闭失败、无远端提交及恢复的身份/请求/台账/服务端事务证据。默认生产入口继续UNWIRED。

## 第103轮：运行时文档目录引用隔离（R122，阶段本地验收）

RuntimeSpec.document原来直接导出DirectorySpec.__dict__，即使dataclass标记frozen，编辑导出文档仍改变原bucket/root/kind和runtime摘要；显式legacy/workflow assembly也会消费改变后的目录。现仅在序列化边界复制目录字典，保持原有canonical字节、摘要、格式、资源关闭和固定批准校验。此修补不防恶意代码直接修改对象内部，不替代独立授权、InputAuthority、目录冻结或远端物理写入guard。

10方法修订前7FAIL/0ERROR/3PASS、修订后10PASS，原始bytes与独立安装0.1.43复验；默认回归及受影响实际依赖报告见round103_evidence_notes.md。本轮完成仅代表本地阶段验收；I01–I07及G1–G10仍未关闭，整体NOT_ACCEPTED。方案维持Airflow3 managed Cloud、小时加载、单done同目录、Landing Parquet与两层Delta Managed，不引入STG/Avro/分钟事件或cdc-manager就绪表。


## 2026-12-15 目录导航与产物边界补充

本节补充目录说明，不覆盖前述历史审核。

| 文件组 | 当前用途 |
| --- | --- |
| [release.py](release.py)、[cloud.py](cloud.py) | 固定多源发布内容与实际原 GetRun 的完整任务身份/历史核验 |
| [read_context.py](read_context.py)、[stage_input.py](stage_input.py) | 固定阶段输入与实际 task/source 绑定，不接受 caller 自述 task key 替代 |
| [schema_context.py](schema_context.py)、[schema_execution.py](schema_execution.py)、[schema_entry.py](schema_entry.py) | 固定 Schema 演进内容；生产 schema_entry 默认 UNWIRED，不调用旧 Worker |
| [artifact_download.py](artifact_download.py)、[artifact_retention.py](artifact_retention.py) | 有界 HTTPS 产物下载、区域留存/条件 PUT/KMS/精确版本回读/receipt 最后写 |
| [artifact_collection.py](artifact_collection.py) | 封存后新增汇总候选，只有 14 项保存专项日志；未完成独立全量/新包验收 |

workflow 的首选路径仍为 schema task → 每表 ODS blocking build → 全 ODS 成功屏障 → 每表数仓 blocking build；1 个 schema + 2N 个 dbt tasks 是当前 cur 内容图，不包含本次 hi/di/hf/df 多模式任务。任务 SUCCESS 不等于质量/产物认证/物理提交/发布通过；多个目标不具备跨表原子提交。

这些模块不负责 submit/repair/cancel/unlock/publish。失败产物用于诊断，不能冒充成功发布证据。COMPLIANCE 对象锁不可逆，需独立区域、隐私、成本、IAM、保留期限批准，本 README 和本地测试不提供此批准。后续新模块未进入旧封存 wheel，不能按旧包验收结论启用。

参见 [Airflow 编排](../../airflow/README.md)、[SQL/模式说明](../sql/README.md)、[测试范围](../tests/README.md)、[阶段移交](../../../docs/海外CDC-阶段结束与移交-20261215.md)。生产入口与 publish 继续 UNWIRED，真实 G1–G10 PENDING、整体 NOT_ACCEPTED。
