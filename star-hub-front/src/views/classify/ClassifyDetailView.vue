<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import { getClassifyTask, saveClassifyTask, submitClassifyTask } from '@/api/index'
import type { ClassifyColumn, ClassifyTask } from '@/api/types'
import ClassifyLevelSelect from '@/components/ClassifyLevelSelect.vue'
import JobTypeTag from '@/components/JobTypeTag.vue'
import { useAuthStore } from '@/stores/auth'
import { CLASSIFY_LEVEL_HINT } from '@/utils/jobs'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'

const props = defineProps<{ taskId: string }>()
const router = useRouter()
const auth = useAuthStore()
const loading = ref(false)
const saving = ref(false)
const task = ref<ClassifyTask | null>(null)
const tableLevel = ref<string | undefined>()
const columns = ref<ClassifyColumn[]>([])

const canEdit = computed(() => auth.canUse('action.classify.submit') || auth.isAdmin)

async function load() {
  loading.value = true
  try {
    const next = await getClassifyTask(props.taskId)
    task.value = next
    tableLevel.value = next.table_level || undefined
    columns.value = (next.columns ?? []).map((c) => ({ ...c }))
  } catch (e) {
    handleApiError(e, '加载标注详情失败')
  } finally {
    loading.value = false
  }
}

onMounted(load)
watch(() => props.taskId, load)

function body() {
  return {
    table_level: tableLevel.value,
    columns: columns.value.map((c) => ({ name: c.name, type: c.type, level: c.level })),
  }
}

async function saveDraft() {
  saving.value = true
  try {
    task.value = await saveClassifyTask(props.taskId, body())
    message.success('已保存草稿')
  } catch (e) {
    handleApiError(e, '保存草稿失败')
  } finally {
    saving.value = false
  }
}

async function submit() {
  if (!tableLevel.value) {
    message.warning('请选择表分级')
    return
  }
  if (columns.value.some((c) => !c.level)) {
    message.warning('请完成全部字段分级')
    return
  }
  saving.value = true
  try {
    await submitClassifyTask(props.taskId, body())
    message.success('已提交标注')
    await load()
  } catch (e) {
    handleApiError(e, '提交标注失败')
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 治理 / 分级分类标注 / 详情</div>
    <div class="page-h">
      <a-button @click="router.push('/classify')">返回</a-button>
      <h1>{{ task?.job_name || task?.job_id || taskId }}</h1>
      <JobTypeTag :type="task?.ingest_type" />
      <div style="flex: 1" />
      <a-button disabled>自动标注</a-button>
      <a-button :disabled="!canEdit" :loading="saving" @click="saveDraft">保存草稿</a-button>
      <a-button type="primary" :disabled="!canEdit" :loading="saving" @click="submit">提交标注</a-button>
    </div>
    <div v-if="loading" style="padding: 40px; text-align: center"><a-spin /></div>
    <template v-else-if="task">
      <p class="hint">对象 {{ task.table_name }} · 本页不改接入配置</p>
      <p class="hint">L1 公开 · L2 内部 · L3 敏感 · L4 重要 · L5 核心</p>
      <div class="f" style="margin-bottom: 12px">
        <span>表分级</span>
        <ClassifyLevelSelect v-model="tableLevel" :disabled="!canEdit" />
      </div>
      <a-table
        :data-source="columns"
        row-key="name"
        size="small"
        :pagination="tablePagination()"
        :columns="[
          { title: '字段名', dataIndex: 'name' },
          { title: '类型', dataIndex: 'type' },
          { title: '分级', key: 'lv', width: 180 },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'lv'">
            <ClassifyLevelSelect v-model="record.level" :disabled="!canEdit" />
          </template>
        </template>
      </a-table>
      <p class="t2">{{ CLASSIFY_LEVEL_HINT[tableLevel || ''] || '' }}</p>
    </template>
  </div>
</template>
