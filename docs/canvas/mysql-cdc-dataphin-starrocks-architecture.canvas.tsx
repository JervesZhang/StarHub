import {
  Callout,
  Code,
  CollapsibleSection,
  Grid,
  H1,
  H2,
  H3,
  Pill,
  Row,
  Stack,
  Stat,
  Swatch,
  Table,
  Text,
  computeDAGLayout,
  useCanvasState,
  useHostTheme,
} from "cursor/canvas";

type View = "pipeline" | "control" | "dataphin" | "layers";

const VIEWS: { id: View; label: string }[] = [
  { id: "pipeline", label: "全链路" },
  { id: "control", label: "控制面" },
  { id: "dataphin", label: "Dataphin 编排" },
  { id: "layers", label: "仓内分层" },
];

type NodeId =
  | "mysql"
  | "debezium"
  | "kafka"
  | "sr"
  | "parquet_sink"
  | "schema_sink"
  | "oss_parquet"
  | "oss_json"
  | "console"
  | "manager"
  | "meta_db"
  | "ingestion"
  | "evolve"
  | "landing"
  | "stg_load"
  | "ods_load"
  | "partition"
  | "dwd_load"
  | "dwd_ready"
  | "stg"
  | "ods"
  | "dwd";

const NODE_DETAIL: Record<
  NodeId,
  { title: string; role: string; format: string; notes: string }
> = {
  mysql: {
    title: "MySQL（源实例）",
    role: "OLTP · binlog ROW",
    format: "binlog 行事件；topic.prefix = cdc.{instance}",
    notes: "每实例独立 prefix，禁止多实例共用。CDC 账号需 REPLICATION SLAVE/CLIENT。三类 Source 的 database.server.id 由 cdc_server_id_allocation 自 184000 起统一全局分配。",
  },
  debezium: {
    title: "Debezium MySQL Source",
    role: "Kafka Connect · cdc2kafka-{instance}-{schema}",
    format: "Envelope 序列化 → Confluent Avro",
    notes: "binary.handling.mode=base64。include.schema.changes=true 把 DDL 打到独立 Schema Topic。全量走 init 轮次（删除同名 init connector 与位点后重建，冷启动 initial_only 快照），控制面不发 Signal。",
  },
  kafka: {
    title: "Kafka Topic",
    role: "中间缓冲",
    format: "cdc.{instance}.{schema}.{table} · Confluent Avro Envelope",
    notes: "业务 Topic 由 cdc-manager 预建，先于 Source 创建。Envelope 含 after/before/op/source。",
  },
  sr: {
    title: "Schema Registry",
    role: "契约中枢",
    format: "Subject {topic}-value · BACKWARD",
    notes: "DDL 注册新版本 Avro Schema。不兼容变更在 Registry 硬拦截。OSS Parquet 按同一契约投影。",
  },
  parquet_sink: {
    title: "OSS Parquet Sink",
    role: "Kafka Connect · kafka2oss-{instance}-{schema}",
    format: "ParquetFormat · TimeBasedPartitioner hr=yyyyMMddHH",
    notes: "按 Registry Schema 投影。timestamp.field=source.ts_ms。timezone 与 PARTITION_TIMEZONE 一致（国内 Asia/Shanghai）。",
  },
  schema_sink: {
    title: "Schema JSON Sink",
    role: "全局唯一 kafka2oss-schema_changes",
    format: "JsonFormat · flush.size=1 · timestamp.field=ts_ms",
    notes: "与业务 Parquet 解耦。topics.dir 为 schema_changes。schema_sink 不健康不阻断业务落地。",
  },
  oss_parquet: {
    title: "OSS Landing · 业务",
    role: "cdc-landing-cn / …/cdc/{instance}/{schema}/…/hr=",
    format: "*.parquet",
    notes: "OSS hr=*.parquet 即 Landing/STG。StarRocks 3.3.x 经 FILES(format=parquet) 直入 ODS，仓内不再落 stg_*。",
  },
  oss_json: {
    title: "OSS Landing · DDL",
    role: "schema_changes/{topic}/hr=",
    format: "*.json（Debezium Schema Change，顶层字段）",
    notes: "ingestion 扫描本小时 + 下一小时 hr=，按 event_id 幂等写入 mysql_schema_history / latest。",
  },
  console: {
    title: "CDC 控制台",
    role: "cdc-manager-front",
    format: "登记实例 / 接入库表 / DWD 形态 / 闸门与 lag",
    notes: "不提交 Dataphin 任务，不调用 finalize。写操作走 Bearer；Dataphin 只读闸门不强制登录。",
  },
  manager: {
    title: "cdc-manager",
    role: "控制面 API :8080",
    format: "Connector CRUD · Signal⓪①②③ · Schema 查询",
    notes: "后台：status 30s；offset + 就绪 300s。落地闸门为小时结束 + QUIET_WINDOW_SEC（默认 300s），不再 List OSS。Dataphin 禁止再调 Connect REST。",
  },
  meta_db: {
    title: "lute_cdc_metadata",
    role: "控制面 SoR（MySQL）",
    format: "cdc_instance / schema / table / dwd_table / connector / readiness / load_record",
    notes: "密钥 Fernet 加密。StarRocks 只存仓内数据；就绪副本可选同步。表清单与 DWD 形态由 Dataphin 直连 MySQL 读取。",
  },
  ingestion: {
    title: "cdc_schema_ingestion",
    role: "Instance 级 · 每实例仅 1 个",
    format: "OSS JSON → mysql_schema_history / mysql_schema_latest",
    notes: "本 Instance 全库 DDL，不按 SRC_SCHEMA 过滤。失败阻塞该实例全部 evolve。",
  },
  evolve: {
    title: "cdc_schema_evolve",
    role: "Schema 级 · 与任务组 1:1",
    format: "超集 CREATE/ALTER ODS·已启用 DWD",
    notes: "读 cdc_table（enabled=1）。只建/演进 ODS 与已启用 DWD。加列 + 类型加宽，不删列不收窄。写 cdc_column_registry。",
  },
  landing: {
    title: "cdc_landing_readiness",
    role: "落地探活",
    format: "GET /status/readiness",
    notes: "默认软闸，不要求 all_landing_ready。ods_load 按表轮询 landing_ready 再 FILES。",
  },
  stg_load: {
    title: "cdc_stg_load（已下线）",
    role: "存量 stub · 不再入约定链",
    format: "空跑成功；应下线任务并改依赖",
    notes: "OSS 即 Landing，仓内不再落 stg_*。割接后连续数小时 ODS 成功再 DROP 存量 stg_*。",
  },
  ods_load: {
    title: "cdc_ods_load",
    role: "小时批 · OSS 直入 ODS",
    format: "FILES(parquet) 打平 coalesce(after, before) + __cdc_* → ods_*_hi",
    notes: "按表轮询 landing_ready。一行一 CDC 事件，无 PK 合并。运行时读 cdc_column_registry。须按 __oss_part_ts 过滤。",
  },
  partition: {
    title: "cdc_partition_readiness",
    role: "Signal③",
    format: "POST /status/readiness/…/finalize",
    notes: "ODS 加载完成后标记分区可被 DWD/ADS 消费。",
  },
  dwd_load: {
    title: "cdc_dwd_load",
    role: "形态灌数 · 与 ODS 共同依赖 evolve",
    format: "ods_* → ods_cdc_*_{cur|chain|hi|di|hf|df}",
    notes: "形态与 PK 读 cdc_dwd_table。与 ODS 可并行启动，按表等待 ODS load_record；保留前置 DWD 与日终完整性检查，不等整库 ODS 或 finalize 任务成功。默认每 30 秒轮询，累计等待预算 1800 秒（不包含实际加载耗时）。di/df 仅 bizhour=23。",
  },
  dwd_ready: {
    title: "cdc_dwd_readiness",
    role: "表级消费闸门",
    format: "自定义 ADS 挂在本任务后，不要挂整库 dwd_load",
    notes: "无调度上游的独立 DAG 根；读取对应表/模式的 DWD 加载记录作为 ADS 闸门，不接在 schema 级 dwd_load 后。",
  },
  stg: {
    title: "Landing / STG",
    role: "OSS …/cdc/{instance}/{schema}/…/hr=*.parquet",
    format: "对象存储 Envelope · 权威源",
    notes: "仓内不再落 stg_*_hi。混 schema 时 ODS 任务逐文件 DESC FILES。存量仓内 STG 仅割接核对后 DROP。",
  },
  ods: {
    title: "ODS",
    role: "ingestion_cdc.ods_{schema}__{table}_{instance}_hi",
    format: "Duplicate Key · 打平业务列 · 事件流",
    notes: "同一业务键可多行。partition_live_number 默认 720（约 30 天，DWD 可重建窗口）。",
  },
  dwd: {
    title: "DWD",
    role: "${business_project_db}.ods_cdc_{schema}__{table}_{instance}_{mode}",
    format: "_cur / _chain / _hi·_di / _hf·_df",
    notes: "四种形态正交，按需择一或并存，不要默认全建。列权威为 ODS；跨库读 ingestion_cdc。",
  },
};

export default function Architecture() {
  const theme = useHostTheme();
  const [view, setView] = useCanvasState<View>("arch-view", "pipeline");
  const [selected, setSelected] = useCanvasState<NodeId | null>(
    "arch-node",
    "manager",
  );

  return (
    <Stack gap={20} style={{ padding: 20 }}>
      <Stack gap={6}>
        <H1>MySQL CDC → Dataphin + StarRocks</H1>
        <Text tone="secondary">
          国内阿里云默认路径：保留 Kafka Avro + Schema Registry
          契约，OSS 仅落 Parquet，Dataphin 以 StarRocks 为计算源按小时
          FILES 入仓。控制面是 cdc-manager，计算面是 Dataphin
          离线模板，OSS Landing 即 STG，仓内是 ODS 事件流 → DWD 四种消费形态。
        </Text>
      </Stack>

      <Row gap={16} align="end">
        <Stat value="小时批" label="默认延迟（Parquet + FILES）" />
        <Stat value="3.3.x" label="StarRocks · 无 FILES(avro)" />
        <Stat value="6+" label="Dataphin 计算模板" />
        <Stat value="4" label="DWD 消费形态" />
      </Row>

      <Row gap={8} wrap>
        {VIEWS.map((v) => (
          <span key={v.id}>
            <Pill active={view === v.id} onClick={() => setView(v.id)}>
              {v.label}
            </Pill>
          </span>
        ))}
      </Row>

      {view === "pipeline" ? (
        <PipelineView selected={selected} onSelect={setSelected} />
      ) : null}
      {view === "control" ? (
        <ControlView selected={selected} onSelect={setSelected} />
      ) : null}
      {view === "dataphin" ? (
        <DataphinView selected={selected} onSelect={setSelected} />
      ) : null}
      {view === "layers" ? <LayersView /> : null}
    </Stack>
  );
}

function PipelineView({
  selected,
  onSelect,
}: {
  selected: NodeId | null;
  onSelect: (id: NodeId) => void;
}) {
  const theme = useHostTheme();
  const detail = selected ? NODE_DETAIL[selected] : null;

  return (
    <Stack gap={16}>
      <Callout tone="info" title="环境约束">
        无 EMR / Hadoop。Dataphin 项目绑定 StarRocks 计算源库
        ingestion_cdc。Kafka 保留 Confluent Avro；OSS 不落
        JsonFormat。时区 PARTITION_TIMEZONE 须与 Sink、OSS hr=、Dataphin
        bizdate/bizhour 一致。
      </Callout>

      <ArchitectureSvg selected={selected} onSelect={onSelect} />

      <Row gap={16} wrap>
        <LegendDot color={theme.accent.primary} label="数据面（实线）" />
        <LegendDot color={theme.text.secondary} label="Schema 旁路（虚线）" />
        <LegendDot color={theme.text.tertiary} label="控制面（点线）" />
      </Row>

      {detail ? (
        <Stack gap={6}>
          <H2>{detail.title}</H2>
          <Text size="small" tone="secondary">
            {detail.role}
          </Text>
          <Text>
            形态：<Code>{detail.format}</Code>
          </Text>
          <Text tone="secondary">{detail.notes}</Text>
        </Stack>
      ) : null}

      <H2>各段数据契约</H2>
      <Table
        headers={["区段", "物理形态", "逻辑格式"]}
        rows={[
          ["MySQL → Debezium", "binlog 行事件", "ROW image；推荐 binary.handling.mode=base64"],
          [
            "Debezium → Kafka",
            "Topic 消息体",
            "Confluent Avro Envelope（after / before / op / source）",
          ],
          [
            "Schema Registry",
            "Subject 元数据",
            "{topic}-value；BACKWARD；DDL 产生新版本",
          ],
          [
            "Kafka → OSS",
            "对象文件",
            "业务 *.parquet（Registry 投影）；DDL *.json",
          ],
          [
            "OSS Landing / STG",
            "…/cdc/{instance}/{schema}/…/hr=*.parquet",
            "对象存储 Envelope；权威源，仓内不再落 stg_*",
          ],
          [
            "OSS → ODS",
            "ingestion_cdc.ods_*_hi",
            "FILES 打平 coalesce(after, before) + __cdc_*；一行一事件",
          ],
          [
            "ODS → DWD",
            "${business_project_db}.ods_cdc_*",
            "_cur 镜像 / _chain 拉链 / _hi·_di 分区增量 / _hf·_df 分区全量",
          ],
        ]}
        striped
      />
    </Stack>
  );
}

function ArchitectureSvg({
  selected,
  onSelect,
}: {
  selected: NodeId | null;
  onSelect: (id: NodeId) => void;
}) {
  const t = useHostTheme();
  const W = 1080;
  const H = 520;

  return (
    <svg
      viewBox={`0 0 ${W} ${H}`}
      width="100%"
      role="img"
      aria-label="MySQL CDC 到 StarRocks 全链路架构"
      style={{
        display: "block",
        background: t.bg.editor,
        overflow: "visible",
      }}
    >
      <defs>
        <marker
          id="arr-data"
          markerWidth="8"
          markerHeight="8"
          refX="7"
          refY="3"
          orient="auto"
        >
          <path d="M0,0 L7,3 L0,6 Z" fill={t.accent.primary} />
        </marker>
        <marker
          id="arr-schema"
          markerWidth="8"
          markerHeight="8"
          refX="7"
          refY="3"
          orient="auto"
        >
          <path d="M0,0 L7,3 L0,6 Z" fill={t.text.secondary} />
        </marker>
        <marker
          id="arr-ctrl"
          markerWidth="8"
          markerHeight="8"
          refX="7"
          refY="3"
          orient="auto"
        >
          <path d="M0,0 L7,3 L0,6 Z" fill={t.text.tertiary} />
        </marker>
      </defs>

      <rect
        x={0}
        y={0}
        width={W}
        height={118}
        fill={t.fill.quaternary}
      />
      <rect
        x={0}
        y={126}
        width={W}
        height={248}
        fill={t.fill.tertiary}
      />
      <rect
        x={0}
        y={382}
        width={W}
        height={138}
        fill={t.fill.quaternary}
      />

      <text x={12} y={22} fill={t.text.tertiary} fontSize={11}>
        控制面
      </text>
      <text x={12} y={146} fill={t.text.tertiary} fontSize={11}>
        数据面 · 采集 → 落盘 → 入仓
      </text>
      <text x={12} y={402} fill={t.text.tertiary} fontSize={11}>
        Schema 旁路 · DDL 入仓与超集演进
      </text>

      <Box
        id="console"
        x={28}
        y={36}
        w={200}
        h={64}
        title="CDC 控制台"
        sub="登记 · 接入 · DWD · 闸门"
        selected={selected}
        onSelect={onSelect}
      />
      <Box
        id="manager"
        x={268}
        y={36}
        w={280}
        h={64}
        title="cdc-manager"
        sub="Connect CRUD · 就绪 Signal · Topic 预建"
        selected={selected}
        onSelect={onSelect}
        accent
      />
      <Box
        id="meta_db"
        x={588}
        y={36}
        w={240}
        h={64}
        title="lute_cdc_metadata"
        sub="实例 / 表 / Connector / load_record"
        selected={selected}
        onSelect={onSelect}
      />
      <text x={860} y={62} fill={t.text.tertiary} fontSize={11}>
        SoR 与仓主机分离
      </text>
      <text x={860} y={78} fill={t.text.quaternary} fontSize={10}>
        密钥 enc:v1 Fernet
      </text>

      <Edge x1={228} y1={68} x2={268} y2={68} kind="ctrl" />
      <Edge x1={548} y1={68} x2={588} y2={68} kind="ctrl" />

      <Box
        id="mysql"
        x={28}
        y={200}
        w={150}
        h={72}
        title="MySQL"
        sub="binlog ROW"
        selected={selected}
        onSelect={onSelect}
        accent
      />
      <Box
        id="debezium"
        x={218}
        y={168}
        w={168}
        h={56}
        title="Debezium Source"
        sub="cdc2kafka-{i}-{s}"
        selected={selected}
        onSelect={onSelect}
        accent
      />
      <Box
        id="kafka"
        x={426}
        y={168}
        w={168}
        h={56}
        title="Kafka Topic"
        sub="Confluent Avro Envelope"
        selected={selected}
        onSelect={onSelect}
        accent
      />
      <Box
        id="sr"
        x={426}
        y={236}
        w={168}
        h={48}
        title="Schema Registry"
        sub="BACKWARD · {topic}-value"
        selected={selected}
        onSelect={onSelect}
      />
      <Box
        id="parquet_sink"
        x={634}
        y={168}
        w={168}
        h={56}
        title="Parquet Sink"
        sub="kafka2oss-{i}-{s}"
        selected={selected}
        onSelect={onSelect}
        accent
      />
      <Box
        id="oss_parquet"
        x={842}
        y={168}
        w={210}
        h={56}
        title="OSS *.parquet"
        sub="…/cdc/…/hr=yyyyMMddHH"
        selected={selected}
        onSelect={onSelect}
        accent
      />

      <Box
        id="ods"
        x={426}
        y={308}
        w={168}
        h={50}
        title="ODS 事件流"
        sub="ods_*_hi · FILES 直入"
        selected={selected}
        onSelect={onSelect}
        accent
      />
      <Box
        id="dwd"
        x={634}
        y={308}
        w={168}
        h={50}
        title="DWD 消费态"
        sub="_cur _chain _hi/_di _hf/_df"
        selected={selected}
        onSelect={onSelect}
        accent
      />
      <text x={842} y={328} fill={t.text.secondary} fontSize={11}>
        StarRocks 本地 OLAP
      </text>
      <text x={842} y={346} fill={t.text.tertiary} fontSize={10}>
        计算源绑定 ingestion_cdc
      </text>

      <Edge x1={178} y1={236} x2={218} y2={196} kind="data" />
      <Edge x1={386} y1={196} x2={426} y2={196} kind="data" />
      <Edge x1={594} y1={196} x2={634} y2={196} kind="data" />
      <Edge x1={802} y1={196} x2={842} y2={196} kind="data" />
      <Edge x1={510} y1={224} x2={510} y2={236} kind="schema" />
      <PolyEdge
        points={[
          [947, 224],
          [947, 288],
          [510, 288],
          [510, 308],
        ]}
        kind="data"
        label="FILES → ODS（OSS 即 Landing）"
        labelAt={1}
      />
      <Edge x1={594} y1={333} x2={634} y2={333} kind="data" />

      <Box
        id="schema_sink"
        x={218}
        y={422}
        w={168}
        h={56}
        title="Schema JSON Sink"
        sub="kafka2oss-schema_changes"
        selected={selected}
        onSelect={onSelect}
      />
      <Box
        id="oss_json"
        x={426}
        y={422}
        w={168}
        h={56}
        title="OSS *.json"
        sub="schema_changes/…/hr="
        selected={selected}
        onSelect={onSelect}
      />
      <Box
        id="ingestion"
        x={634}
        y={422}
        w={168}
        h={56}
        title="schema_ingestion"
        sub="Instance 级 · history/latest"
        selected={selected}
        onSelect={onSelect}
      />
      <Box
        id="evolve"
        x={842}
        y={422}
        w={210}
        h={56}
        title="schema_evolve"
        sub="超集 DDL · registry · DWD 结构"
        selected={selected}
        onSelect={onSelect}
      />

      <Edge x1={302} y1={224} x2={302} y2={422} kind="schema" />
      <Edge x1={386} y1={450} x2={426} y2={450} kind="schema" />
      <Edge x1={594} y1={450} x2={634} y2={450} kind="schema" />
      <Edge x1={802} y1={450} x2={842} y2={450} kind="schema" />
      <PolyEdge
        points={[
          [947, 422],
          [947, 370],
          [386, 370],
        ]}
        kind="schema"
        label="超集 DDL"
        labelAt={1}
      />

      <Edge x1={408} y1={68} x2={302} y2={168} kind="ctrl" />
    </svg>
  );
}

function Box({
  id,
  x,
  y,
  w,
  h,
  title,
  sub,
  selected,
  onSelect,
  accent,
}: {
  id: NodeId;
  x: number;
  y: number;
  w: number;
  h: number;
  title: string;
  sub: string;
  selected: NodeId | null;
  onSelect: (id: NodeId) => void;
  accent?: boolean;
}) {
  const t = useHostTheme();
  const isOn = selected === id;
  const stroke = isOn
    ? t.accent.primary
    : accent
      ? t.stroke.primary
      : t.stroke.secondary;
  const fill = isOn ? t.fill.primary : t.bg.elevated;

  return (
    <g
      onClick={() => onSelect(id)}
      style={{ cursor: "pointer" }}
      role="button"
      aria-label={title}
    >
      <rect
        x={x}
        y={y}
        width={w}
        height={h}
        rx={6}
        fill={fill}
        stroke={stroke}
        strokeWidth={isOn ? 2 : 1}
      />
      {accent && !isOn ? (
        <rect x={x} y={y} width={3} height={h} rx={1} fill={t.accent.primary} />
      ) : null}
      <text
        x={x + 12}
        y={y + h / 2 - 6}
        fill={t.text.primary}
        fontSize={12}
        fontWeight={590}
      >
        {title}
      </text>
      <text x={x + 12} y={y + h / 2 + 12} fill={t.text.tertiary} fontSize={10}>
        {sub}
      </text>
    </g>
  );
}

function strokeOf(
  kind: "data" | "schema" | "ctrl",
  t: ReturnType<typeof useHostTheme>,
) {
  if (kind === "data") {
    return {
      color: t.accent.primary,
      dash: undefined as string | undefined,
      marker: "url(#arr-data)",
    };
  }
  if (kind === "schema") {
    return {
      color: t.text.secondary,
      dash: "6 4",
      marker: "url(#arr-schema)",
    };
  }
  return {
    color: t.text.tertiary,
    dash: "2 4",
    marker: "url(#arr-ctrl)",
  };
}

function Edge({
  x1,
  y1,
  x2,
  y2,
  kind,
  label,
}: {
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  kind: "data" | "schema" | "ctrl";
  label?: string;
}) {
  const t = useHostTheme();
  const s = strokeOf(kind, t);
  const mx = (x1 + x2) / 2;
  const my = (y1 + y2) / 2;

  return (
    <g>
      <line
        x1={x1}
        y1={y1}
        x2={x2}
        y2={y2}
        stroke={s.color}
        strokeWidth={1.5}
        strokeDasharray={s.dash}
        markerEnd={s.marker}
      />
      {label ? (
        <text x={mx + 8} y={my - 6} fill={t.text.tertiary} fontSize={10}>
          {label}
        </text>
      ) : null}
    </g>
  );
}

function PolyEdge({
  points,
  kind,
  label,
  labelAt,
}: {
  points: number[][];
  kind: "data" | "schema" | "ctrl";
  label?: string;
  labelAt?: number;
}) {
  const t = useHostTheme();
  const s = strokeOf(kind, t);
  const d = points
    .map((p, i) => `${i === 0 ? "M" : "L"}${p[0]},${p[1]}`)
    .join(" ");
  const i = labelAt ?? 0;
  const a = points[i];
  const b = points[i + 1] ?? a;

  return (
    <g>
      <path
        d={d}
        fill="none"
        stroke={s.color}
        strokeWidth={1.5}
        strokeDasharray={s.dash}
        markerEnd={s.marker}
      />
      {label && a && b ? (
        <text
          x={(a[0] + b[0]) / 2 + 8}
          y={(a[1] + b[1]) / 2 - 6}
          fill={t.text.tertiary}
          fontSize={10}
        >
          {label}
        </text>
      ) : null}
    </g>
  );
}

function LegendDot({ color, label }: { color: string; label: string }) {
  return (
    <Row gap={8} align="center">
      <div
        style={{
          width: 18,
          height: 2,
          background: color,
        }}
      />
      <Text size="small" tone="secondary">
        {label}
      </Text>
    </Row>
  );
}

function ControlView({
  selected,
  onSelect,
}: {
  selected: NodeId | null;
  onSelect: (id: NodeId) => void;
}) {
  const t = useHostTheme();
  const detail = selected ? NODE_DETAIL[selected] : null;

  return (
    <Stack gap={16}>
      <Text tone="secondary">
        控制面与计算面分离：控制台只改目录与 Connector，Dataphin
        按小时入仓并回写加载记录。cdc-manager 不再被 Dataphin 用来调
        Connect REST。
      </Text>

      <Grid columns={3} gap={12}>
        <Stack
          gap={8}
          style={{
            padding: 12,
            background: t.fill.tertiary,
            cursor: "pointer",
          }}
        >
          <div onClick={() => onSelect("console")}>
            <H3>控制台</H3>
            <Text size="small" tone="secondary">
              接入任务 / 实例 / DWD 表 / Connector / 落地就绪 / 消费延迟 /
              加载记录 / 源表与仓内 Schema / 审计
            </Text>
          </div>
        </Stack>
        <Stack
          gap={8}
          style={{
            padding: 12,
            background: selected === "manager" ? t.fill.primary : t.fill.tertiary,
            cursor: "pointer",
          }}
        >
          <div onClick={() => onSelect("manager")}>
            <H3>cdc-manager</H3>
            <Text size="small" tone="secondary">
              FastAPI :8080。写接口 Bearer。就绪 evaluate / finalize
              供 Dataphin 直调，靠 VPC 隔离。
            </Text>
          </div>
        </Stack>
        <Stack
          gap={8}
          style={{
            padding: 12,
            background: t.fill.tertiary,
            cursor: "pointer",
          }}
        >
          <div onClick={() => onSelect("meta_db")}>
            <H3>lute_cdc_metadata</H3>
            <Text size="small" tone="secondary">
              事务 SoR。Connector 期望配置、启停意图、就绪当前行、offset
              近端、load_record 均在此。
            </Text>
          </div>
        </Stack>
      </Grid>

      {detail &&
      (selected === "console" ||
        selected === "manager" ||
        selected === "meta_db") ? (
        <Text tone="secondary">{detail.notes}</Text>
      ) : null}

      <H2>cdc-manager 对外边界</H2>
      <Table
        headers={["方向", "对端", "做什么", "不做什么"]}
        rows={[
          [
            "出",
            "Kafka Connect REST",
            "按模板创建 Source / Sink；pause / resume / restart；读 status。加表只 PUT table.include.list（不 POST restart），等 RUNNING 后发 snapshot",
            "Dataphin 任务禁止再调 Connect",
          ],
          [
            "出",
            "Kafka Admin",
            "接入前预建 cdc.{instance}.{schema}.{table}；失败 502 阻断",
            "不用 Debezium topic.creation 建业务 Topic",
          ],
          [
            "出",
            "debezium-signals",
            "不发：全量走 init 轮次（删旧建新冷启动快照）；信号仅作手工备选",
            "不接受 incremental",
          ],
          [
            "入",
            "Dataphin HTTP",
            "GET readiness；POST evaluate / finalize",
            "不提交 Dataphin 任务",
          ],
          [
            "入",
            "Dataphin JDBC → MySQL",
            "读 cdc_table / cdc_dwd_table；写 cdc_load_record",
            "不经 HTTP 传表清单",
          ],
          [
            "出（只读）",
            "StarRocks ingestion_cdc",
            "仓内 latest / history / registry 查询",
            "密钥不同步到 StarRocks",
          ],
        ]}
        striped
      />

      <H2>后台循环与闸门</H2>
      <Grid columns={2} gap={16}>
        <Stack gap={8}>
          <H3>周期</H3>
          <Table
            headers={["循环", "间隔", "产出"]}
            rows={[
              ["Connector status", "30s", "Signal⓪ cdc_connector_status"],
              [
                "offset + ready",
                "300s",
                "lag、init 轮次收尾、landing_ready",
              ],
            ]}
            framed={false}
          />
        </Stack>
        <Stack gap={8}>
          <H3>落地判定</H3>
          <Text size="small" tone="secondary">
            Signal② = 小时结束 + QUIET_WINDOW_SEC（默认
            300s），不再 List OSS。init 仅挡本轮表清单内未落地表的新锁存；不整库强制
            all_landing_ready=false。
          </Text>
        </Stack>
      </Grid>

      <H2>控制面表</H2>
      <Table
        headers={["表", "职责"]}
        rows={[
          ["cdc_instance / cdc_schema / cdc_table", "目录；table.include.list 的权威"],
          ["cdc_dwd_table", "形态 cur|chain|hi|di|hf|df、PK、业务库"],
          ["cdc_connector / cdc_connector_template", "期望配置；系统行 source / sink / schema_sink"],
          ["cdc_connector_status", "Connect 健康快照"],
          ["cdc_consumer_offset", "Sink group lag"],
          ["cdc_partition_readiness", "小时闸门当前行"],
          ["（已删除）cdc_schema_snapshot_hold", "旧库级挡闸槽；挡闸改由 init 轮次驱动"],
          ["cdc_load_record", "ODS / DWD 加载幂等与强制重跑（layer=stg 仅存量）"],
          ["cdc_audit_log", "写操作审计，operator 来自登录用户"],
        ]}
        striped
      />
    </Stack>
  );
}

function DataphinView({
  selected,
  onSelect,
}: {
  selected: NodeId | null;
  onSelect: (id: NodeId) => void;
}) {
  const t = useHostTheme();
  const layout = computeDAGLayout({
    nodes: [
      { id: "ingestion" },
      { id: "evolve" },
      { id: "landing" },
      { id: "ods_load" },
      { id: "partition" },
      { id: "dwd_load" },
      { id: "dwd_ready" },
    ],
    edges: [
      { from: "ingestion", to: "evolve" },
      { from: "evolve", to: "landing" },
      { from: "landing", to: "ods_load" },
      { from: "ods_load", to: "partition" },
      { from: "evolve", to: "ods_load" },
      { from: "evolve", to: "dwd_load" },
    ],
    direction: "vertical",
    nodeWidth: 220,
    nodeHeight: 52,
    rankGap: 36,
    nodeGap: 48,
    padding: 8,
  });

  const labels: Record<string, { title: string; sub: string }> = {
    ingestion: { title: "cdc_schema_ingestion_{instance}", sub: "Instance · OSS JSON → history/latest" },
    evolve: { title: "cdc_schema_evolve_{instance}_{schema}", sub: "Schema · ODS/DWD 超集 DDL" },
    landing: { title: "cdc_landing_readiness", sub: "可选辅助 · 默认软闸探活" },
    ods_load: { title: "cdc_ods_load", sub: "轮询 landing_ready → FILES 打平" },
    partition: { title: "cdc_partition_readiness", sub: "可选 finalize · 不阻塞 DWD" },
    dwd_load: { title: "cdc_dwd_load", sub: "依赖 evolve · 按表等 ODS 记录" },
    dwd_ready: { title: "cdc_dwd_readiness", sub: "独立 DAG 根 · 表级 ADS 依赖" },
  };

  const detail = selected && selected in labels ? NODE_DETAIL[selected] : null;

  return (
    <Stack gap={16}>
      <Text tone="secondary">
        任务组{" "}
        <Code>cdc-ingestion_{"{src_instance}_{src_schema}"}</Code>
        。当前自动 DAG 为 ingestion → evolve → (ODS ∥ DWD)，表清单不配 SRC_TABLES，
        读控制面 cdc_table（enabled=1）。图中 Landing / Partition 是可选辅助任务，
        不由当前 OpenAPI 队列创建；表级 DWD readiness 是独立消费 DAG 根。
      </Text>

      <svg
        viewBox={`0 0 ${layout.width} ${layout.height}`}
        width="100%"
        style={{ maxWidth: 800, display: "block" }}
      >
        <defs>
          <marker
            id="arr-d"
            markerWidth="8"
            markerHeight="8"
            refX="7"
            refY="3"
            orient="auto"
          >
            <path d="M0,0 L7,3 L0,6 Z" fill={t.accent.primary} />
          </marker>
          <marker
            id="arr-s"
            markerWidth="8"
            markerHeight="8"
            refX="7"
            refY="3"
            orient="auto"
          >
            <path d="M0,0 L7,3 L0,6 Z" fill={t.text.tertiary} />
          </marker>
        </defs>
        {layout.edges.map((e) => {
          const dashed = e.from === "landing" || e.to === "landing" || e.to === "partition";
          return (
            <line
              key={`${e.from}-${e.to}-${e.isBackEdge}`}
              x1={e.sourceX}
              y1={e.sourceY}
              x2={e.targetX}
              y2={e.targetY}
              stroke={dashed ? t.text.tertiary : t.accent.primary}
              strokeWidth={1.5}
              strokeDasharray={dashed ? "6 4" : undefined}
              markerEnd={dashed ? "url(#arr-s)" : "url(#arr-d)"}
            />
          );
        })}
        {layout.nodes.map((n) => {
          const lab = labels[n.id];
          const isOn = selected === n.id;
          return (
            <g
              key={n.id}
              onClick={() => onSelect(n.id as NodeId)}
              style={{ cursor: "pointer" }}
            >
              <rect
                x={n.x}
                y={n.y}
                width={220}
                height={52}
                rx={6}
                fill={isOn ? t.fill.primary : t.bg.elevated}
                stroke={isOn ? t.accent.primary : t.stroke.secondary}
                strokeWidth={isOn ? 2 : 1}
              />
              <text
                x={n.x + 12}
                y={n.y + 22}
                fill={t.text.primary}
                fontSize={11}
                fontWeight={590}
              >
                {lab.title}
              </text>
              <text
                x={n.x + 12}
                y={n.y + 40}
                fill={t.text.tertiary}
                fontSize={10}
              >
                {lab.sub}
              </text>
            </g>
          );
        })}
      </svg>

      <Text size="small" tone="tertiary">
        实线：当前自动创建的调度依赖。虚线：可选辅助任务编排。DWD 按表读取 ODS
        load_record（数据就绪条件，不是整库调度依赖），不依赖 partition finalize；
        表级 DWD readiness 独立读取 DWD 记录。同表同小时强制重载须失效旧记录，
        串行 ODS → DWD，且不与正常调度并发。
      </Text>

      {detail ? (
        <Stack gap={4}>
          <H3>{detail.title}</H3>
          <Text tone="secondary">{detail.notes}</Text>
        </Stack>
      ) : null}

      <H2>离线计算模板（与现网任务）</H2>
      <Table
        headers={["模板", "粒度", "现网任务名", "职责"]}
        rows={[
          [
            "cdc_schema_ingestion_template",
            "Instance",
            "cdc_schema_ingestion_{i}",
            "Schema JSON 入仓",
          ],
          [
            "cdc_schema_evolve_template",
            "Schema",
            "cdc_schema_evolve_{i}_{s}",
            "ODS 建表演进 + 已启用 DWD 超集 DDL",
          ],
          [
            "cdc_ods_load_template",
            "Schema",
            "cdc_ods_load_{i}_{s}",
            "FILES(parquet) 打平 → ODS 事件流",
          ],
          [
            "cdc_dwd_load_template",
            "Schema",
            "cdc_dwd_load_{i}_{s}",
            "按 cdc_dwd_table 灌数",
          ],
          [
            "cdc_dwd_readiness_template",
            "表级",
            "挂 ADS 之前",
            "DWD 分区/镜像就绪",
          ],
        ]}
        striped
      />

      <H2>Dataphin 中的其它资产</H2>
      <Grid columns={2} gap={16}>
        <Stack gap={6}>
          <H3>计算任务目录</H3>
          <Text size="small">
            ingestion/cdc-{`{instance}`} 下放 Schema 子目录（如 bigdata、lute_inventory），每库三件套：schema_evolve / ods_load / dwd_load；Instance 级 schema_ingestion 在库目录之上。存量 cdc_stg_load 应下线。
          </Text>
          <Text size="small" tone="secondary">
            readiness/ 下按表挂 ods_cdc_{`{schema}__{table}`}_i012_df / _hi 等消费任务，对应 DWD 分区形态。
          </Text>
        </Stack>
        <Stack gap={6}>
          <H3>公共定义 · 维度逻辑表</H3>
          <Text size="small">
            Mysql-CDC-DWD 流级维度表、流级维度表（天）、小时维度。给 Dataphin
            建模侧复用 CDC DWD 的时间与主键语义，不是入仓计算模板本身。
          </Text>
        </Stack>
      </Grid>

      <Callout tone="neutral" title="调度建议">
        ingestion 早于 evolve；ods_load 建议小时结束后 +10
        分钟（对齐 quiet window）。ingestion 失败阻塞本实例全部 evolve；evolve 失败阻塞本库
        ods_load。补数须同实例同小时按依赖顺序。
      </Callout>
    </Stack>
  );
}

function LayersView() {
  return (
    <Stack gap={16}>
      <Text tone="secondary">
        ODS 不做主键合并。当前态、拉链、分区增量、分区全量全部在 DWD
        按消费场景计算。OSS hr=*.parquet 即 Landing/STG，不是仓内查询层。
      </Text>

      <Grid columns="1.2fr 1fr 1fr" gap={12}>
        <LayerCol
          swatch="blue"
          name="Landing / STG"
          table="oss …/cdc/{instance}/{schema}/…/hr=*.parquet"
          model="对象存储 Envelope"
          keep="由 OSS 生命周期决定"
          meaning="权威源；FILES 直入 ODS，仓内不再落 stg_*"
        />
        <LayerCol
          swatch="purple"
          name="ODS"
          table="ods_{schema}__{table}_{instance}_hi"
          model="Duplicate Key"
          keep="约 30 天"
          meaning="打平后的 CDC 事件流；同 PK 多行是正常的"
        />
        <LayerCol
          swatch="orange"
          name="DWD"
          table="ods_cdc_{schema}__{table}_{instance}_{mode}"
          model="按形态 PK / Duplicate"
          keep="由业务库与 partition_live_number 决定"
          meaning="给分析与 ADS 用的消费态，四种形态正交"
        />
      </Grid>

      <H2>DWD 四种形态</H2>
      <Table
        headers={["形态", "后缀", "分区", "模型", "存什么", "典型查询"]}
        rows={[
          [
            "当前态镜像 SCD1",
            "_cur",
            "无",
            "Primary Key",
            "每 PK 一行最新态，DELETE 软删",
            "WHERE __is_deleted = 0",
          ],
          [
            "历史拉链 SCD2",
            "_chain",
            "无",
            "Duplicate Key",
            "同 PK 多版本 + 有效区间",
            "is_current = 1 或时点区间",
          ],
          [
            "分区增量",
            "_hi / _di",
            "小时 / 天",
            "PK (pt, pk)",
            "仅本周期变更的 PK（稀疏）",
            "WHERE ds = … 拿当日变更",
          ],
          [
            "分区全量快照",
            "_hf / _df",
            "小时 / 天",
            "PK (pt, pk)",
            "截至该周期的全部 PK（密集）",
            "WHERE ds = … 拿完整表",
          ],
        ]}
        striped
      />

      <H2>Schema 演进职责</H2>
      <Table
        headers={["位置", "手段", "作用"]}
        rows={[
          [
            "Schema Registry",
            "compatibility = BACKWARD",
            "注册时硬拦截不兼容 DDL",
          ],
          [
            "OSS Parquet Sink",
            "schema.compatibility = BACKWARD",
            "文件轮转；列来自 Registry 投影",
          ],
          [
            "OSS Landing",
            "Registry 投影 + Sink BACKWARD",
            "文件即 Envelope；混 schema 时 ODS 逐文件 DESC",
          ],
          [
            "ODS",
            "ADD/MODIFY 加宽 + cdc_column_registry",
            "事件流保留历史列；投影 SQL 运行时拼",
          ],
          [
            "DWD",
            "控制面登记形态；evolve 超集 DDL；dwd_load 灌数",
            "不删列、不改 PK；自定义 ADS 挂表级 readiness",
          ],
        ]}
        striped
      />

      <CollapsibleSection title="命名与路径约定" defaultOpen>
        <Stack gap={8}>
          <Text size="small">
            Topic：<Code>cdc.{`{instance}.{schema}.{table}`}</Code>
          </Text>
          <Text size="small">
            Connector：<Code>cdc2kafka-{`{instance}-{schema}`}</Code>、
            <Code>kafka2oss-{`{instance}-{schema}`}</Code>、全局
            <Code>kafka2oss-schema_changes</Code>
          </Text>
          <Text size="small">
            OSS：<Code>{`{workspace}/data_integration/cdc/{instance}/{schema}`}</Code>
            ，小时分区 <Code>hr=yyyyMMddHH</Code>
          </Text>
          <Text size="small">
            仓内 ODS 在 <Code>ingestion_cdc</Code>；DWD 在{" "}
            <Code>${"{business_project_db}"}</Code>，可跨项目读 ODS
          </Text>
        </Stack>
      </CollapsibleSection>
    </Stack>
  );
}

function LayerCol({
  swatch,
  name,
  table,
  model,
  keep,
  meaning,
}: {
  swatch: "blue" | "purple" | "orange";
  name: string;
  table: string;
  model: string;
  keep: string;
  meaning: string;
}) {
  const t = useHostTheme();
  return (
    <Stack gap={8} style={{ padding: 12, background: t.fill.tertiary }}>
      <Row gap={8} align="center">
        <Swatch color={swatch} />
        <H3>{name}</H3>
      </Row>
      <Text size="small">
        <Code>{table}</Code>
      </Text>
      <Text size="small" tone="secondary">
        {model} · 保留 {keep}
      </Text>
      <Text size="small">{meaning}</Text>
    </Stack>
  );
}
