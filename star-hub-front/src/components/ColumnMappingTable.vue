<script setup lang="ts">
import type { JobExtractColumn } from '@/api/types'

const props = defineProps<{
  rows: JobExtractColumn[]
  formMode?: boolean
  readonly?: boolean
}>()

const emit = defineEmits<{
  'update:rows': [JobExtractColumn[]]
}>()

function patch(index: number, patchRow: Partial<JobExtractColumn>) {
  const next = props.rows.map((row, i) => (i === index ? { ...row, ...patchRow } : row))
  emit('update:rows', next)
}
</script>

<template>
  <a-table
    :data-source="rows"
    :row-key="(r: JobExtractColumn) => r.src_name || r.out_name"
    size="small"
    :pagination="false"
    :columns="[
      ...(formMode ? [{ title: '', key: 'chk', width: 40 }] : []),
      { title: '源字段', dataIndex: 'src_name', width: 160 },
      { title: '源类型', dataIndex: 'src_type', width: 140 },
      { title: '输出字段名', key: 'out_name', width: 180 },
      { title: '输出类型', key: 'out_type', width: 140 },
    ]"
  >
    <template #bodyCell="{ column, record, index }">
      <template v-if="column.key === 'chk'">
        <a-checkbox
          :checked="record.selected !== false"
          :disabled="readonly"
          @change="(e: { target: { checked: boolean } }) => patch(index, { selected: e.target.checked })"
        />
      </template>
      <template v-else-if="column.key === 'out_name'">
        <a-input
          v-if="!readonly"
          :value="record.out_name"
          @update:value="(v: string) => patch(index, { out_name: v })"
        />
        <span v-else class="mono">{{ record.out_name }}</span>
      </template>
      <template v-else-if="column.key === 'out_type'">
        <a-input
          v-if="!readonly"
          :value="record.out_type"
          @update:value="(v: string) => patch(index, { out_type: v })"
        />
        <span v-else class="mono">{{ record.out_type }}</span>
      </template>
    </template>
  </a-table>
</template>
