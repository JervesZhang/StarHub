<script setup lang="ts">
import { ref } from 'vue'
import { ExportOutlined } from '@ant-design/icons-vue'
import type { TablePaginationConfig } from 'ant-design-vue'
import type { DataphinConsole, DataphinTask } from '@/api/types'
import { formatUtc } from '@/utils/time'
import ResizableDrawer from '@/components/ResizableDrawer.vue'
import DataphinTaskActions from '@/components/DataphinTaskActions.vue'
import {
  dataphinObject,
  dataphinOpsStatus,
  dataphinStatusTag,
  paramDesc,
  paramKey,
  paramValue,
} from '@/utils/dataphin'
import { tablePagination } from '@/utils/pagination'

const props = withDefaults(
  defineProps<{
    rows: DataphinTask[]
    console?: DataphinConsole | null
    loading?: boolean
    enabled?: boolean
    pagination?: false | TablePaginationConfig
    disabledMessage?: string
  }>(),
  {
    loading: false,
    enabled: true,
    pagination: () => tablePagination(),
    disabledMessage:
      '未配置 DATAPHIN_*。配置后可自动创建新库 / 新 ODS 任务；「同步历史」反查已有节点，「入队缺失并创建」补齐缺口；失败可重试，未发布的可发布，已发布的可重新发布或下线。',
  },
)

const emit = defineEmits<{
  changed: [task?: DataphinTask]
}>()

const detail = ref<DataphinTask | null>(null)

function openDetail(row: DataphinTask) {
  detail.value = row
}

const columns = [
  { title: '任务', key: 'name', width: 280 },
  { title: '对象', key: 'obj', width: 180 },
  { title: '目录', dataIndex: 'directory', width: 200 },
  { title: '计算模板', dataIndex: 'template_name', width: 200 },
  { title: '调度模板', dataIndex: 'schedule_template', width: 180 },
  { title: '上游', key: 'up', width: 180 },
  { title: '队列', key: 'queue', width: 110 },
  { title: '运维', key: 'ops', width: 160 },
  { title: '更新', key: 'ts', width: 180 },
]
</script>

<template>
  <a-alert
    v-if="!enabled"
    type="warning"
    show-icon
    :message="disabledMessage"
    style="margin-bottom: 12px"
  />
  <a-table
    :columns="columns"
    :data-source="rows"
    :loading="loading"
    :row-key="(r: DataphinTask) => r.id"
    size="small"
    :scroll="{ x: 1400 }"
    :pagination="pagination === false ? false : pagination"
  >
    <template #bodyCell="{ column, record }">
      <template v-if="column.key === 'name'">
        <div class="t1">
          <a
            v-if="record.ops_url"
            v-resource="'button.dataphin.open_ops'"
            class="mono"
            :href="record.ops_url"
            target="_blank"
            rel="noopener noreferrer"
            >{{ record.task_name }}</a
          >
          <span v-else class="mono">{{ record.task_name }}</span>
          <a
            v-if="record.ops_url"
            v-resource="'button.dataphin.open_ops'"
            :href="record.ops_url"
            target="_blank"
            rel="noopener noreferrer"
            title="运维"
            style="margin-left: 6px"
          >
            <ExportOutlined />
          </a>
        </div>
        <div class="t2">{{ record.task_kind }}</div>
      </template>
      <template v-else-if="column.key === 'obj'">
        <span class="t2">{{ dataphinObject(record as DataphinTask) }}</span>
      </template>
      <template v-else-if="column.dataIndex === 'directory'">
        <span class="mono t2">{{ record.directory }}</span>
      </template>
      <template v-else-if="column.key === 'up'">
        <span class="t2">{{ (record.upstreams || []).join(', ') || '—' }}</span>
      </template>
      <template v-else-if="column.key === 'ts'">
        {{ formatUtc(record.updated_at) }}
        <div class="t2">{{ record.operator_display_name || record.operator || '—' }}</div>
      </template>
      <template v-else-if="column.key === 'queue'">
        <a-tag :color="dataphinStatusTag(record.status)[1]" :title="record.error_message || undefined">
          {{ dataphinStatusTag(record.status)[0] }}
        </a-tag>
      </template>
      <template v-else-if="column.key === 'ops'">
        <span class="ready-cell">
          <span :class="dataphinOpsStatus(record.ops_status)[1]">{{
            dataphinOpsStatus(record.ops_status)[0]
          }}</span>
          <DataphinTaskActions
            :task="record as DataphinTask"
            :console="props.console"
            show-detail
            @detail="openDetail(record as DataphinTask)"
            @changed="emit('changed', $event)"
          />
        </span>
      </template>
    </template>
    <template #emptyText>
      <span class="st-muted">{{ props.enabled ? '无 Dataphin 任务' : 'Dataphin 未配置' }}</span>
    </template>
  </a-table>

  <ResizableDrawer
    :open="!!detail"
    :title="detail?.task_name"
    :width="640"
    destroy-on-close
    @update:open="(v: boolean) => { if (!v) detail = null }"
  >
    <template v-if="detail">
      <p>
        类型 <span class="mono">{{ detail.task_kind }}</span> · 队列
        <span class="mono">{{ dataphinStatusTag(detail.status)[0] }}</span> · 运维
        <span :class="dataphinOpsStatus(detail.ops_status)[1]">{{
          dataphinOpsStatus(detail.ops_status)[0]
        }}</span>
      </p>
      <p class="t2">对象 {{ dataphinObject(detail) }}</p>
      <p class="t2">目录 {{ detail.directory }}</p>
      <p class="t2">
        计算模板 {{ detail.template_name }} · 调度模板 {{ detail.schedule_template }}（只读名；cron
        后台固化）
      </p>
      <p class="t2">上游 {{ (detail.upstreams || []).join(', ') || '—' }} · PeriodDiff=0</p>
      <p class="t2">
        file_id={{ detail.file_id ?? '—' }} · node_id={{ detail.node_id || '—' }} · submit_id={{
          detail.submit_id ?? '—'
        }}
      </p>
      <p v-if="detail.ops_url">
        <a v-resource="'button.dataphin.open_ops'" :href="detail.ops_url" target="_blank" rel="noopener noreferrer">运维</a>
        <a
          v-if="detail.instance_url"
          v-resource="'button.dataphin.open_instance'"
          :href="detail.instance_url"
          target="_blank"
          rel="noopener noreferrer"
          style="margin-left: 12px"
          >查看周期实例</a
        >
      </p>
      <p class="hint">params 只读。后台按计算模板 Create-Submit-Publish；失败可「重试」。</p>
      <a-table
        :data-source="detail.params || []"
        size="small"
        :pagination="tablePagination()"
        :row-key="(p: DataphinTask['params'][number]) => paramKey(p) || paramValue(p)"
        :columns="[
          { title: 'Key', key: 'k', width: 140 },
          { title: 'Value', key: 'v' },
          { title: 'Description', key: 'd' },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'k'"><span class="mono">{{ paramKey(record) }}</span></template>
          <template v-else-if="column.key === 'v'"><span class="mono">{{ paramValue(record) }}</span></template>
          <template v-else>{{ paramDesc(record) || '—' }}</template>
        </template>
      </a-table>
      <p v-if="detail.error_message" class="st-warn" style="margin-top: 12px">{{ detail.error_message }}</p>
      <p class="hint" style="margin-top: 12px">
        同步 {{ formatUtc(detail.created_at) }} · 更新 {{ formatUtc(detail.updated_at) }} · 结束
        {{ formatUtc(detail.finished_at) }}
      </p>
    </template>
  </ResizableDrawer>
</template>

<style scoped>
.ready-cell {
  display: inline-grid;
  grid-template-columns: 3.5em auto;
  column-gap: 8px;
  align-items: center;
  white-space: nowrap;
}
</style>
