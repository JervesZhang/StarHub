<script setup lang="ts">
import { computed, h, onMounted, onUnmounted, ref } from 'vue'
import { Modal, message } from 'ant-design-vue'
import { approveRequest, getApproval, getApprovals, rejectRequest } from '@/api/index'
import type { ApprovalRequest, ApprovalStatus } from '@/api/types'
import { useAuthStore } from '@/stores/auth'
import { handleApiError } from '@/utils/error'
import { toApiError } from '@/api/http'
import { formatUtc } from '@/utils/time'

const auth = useAuthStore()
const loading = ref(false)
const actingId = ref<number | null>(null)
const rows = ref<ApprovalRequest[]>([])
const total = ref(0)
const status = ref<ApprovalStatus | undefined>(auth.isAdmin ? 'pending' : undefined)
const detailOpen = ref(false)
const current = ref<ApprovalRequest | null>(null)
let executingPoll: number | undefined

const statusOptions = [
  { label: '全部状态', value: '' },
  { label: '待审批', value: 'pending' },
  { label: '执行中', value: 'executing' },
  { label: '已通过', value: 'approved' },
  { label: '已拒绝', value: 'rejected' },
  { label: '执行失败', value: 'failed' },
]

const columns = computed(() => [
  { title: '申请时间', dataIndex: 'requested_at', width: 170 },
  { title: '操作', dataIndex: 'operation', width: 170 },
  { title: '目标', dataIndex: 'target', ellipsis: true },
  { title: '申请人', dataIndex: 'requester', width: 150 },
  { title: '状态', dataIndex: 'status', width: 100 },
  { title: '审批人', dataIndex: 'reviewer', width: 130 },
  { title: '操作', dataIndex: 'actions', width: auth.isAdmin ? 210 : 80, fixed: 'right' as const },
])

const statusMeta: Record<ApprovalStatus, { text: string; color: string }> = {
  pending: { text: '待审批', color: 'orange' },
  executing: { text: '执行中', color: 'processing' },
  approved: { text: '已通过', color: 'success' },
  rejected: { text: '已拒绝', color: 'default' },
  failed: { text: '执行失败', color: 'error' },
}

async function load() {
  loading.value = true
  try {
    const res = await getApprovals({ status: status.value, limit: 100 })
    rows.value = res.items
    total.value = res.total
  } catch (e) {
    handleApiError(e, '加载审批单失败')
  } finally {
    loading.value = false
  }
}

function asApproval(row: unknown): ApprovalRequest {
  return row as ApprovalRequest
}

function statusInfo(row: unknown) {
  return statusMeta[asApproval(row).status]
}

function showDetail(row: unknown) {
  current.value = asApproval(row)
  detailOpen.value = true
}

async function reconcileApproval(row: ApprovalRequest, error: unknown): Promise<boolean> {
  const apiError = toApiError(error)
  try {
    const latest = await getApproval(row.id)
    if (latest.status === 'approved') {
      message.success('审批通过，操作已执行')
      await load()
      return true
    }
    if (latest.status === 'executing') {
      // The first request may still be running even if the browser timed out or
      // a duplicate click received 409. Show the authoritative server state and
      // let the polling loop follow it to a terminal state.
      status.value = undefined
      message.info(apiError.code === 'approval_already_executing'
        ? '审批请求已受理，正在执行，页面将自动刷新状态'
        : '审批操作正在执行，页面将自动刷新状态')
      await load()
      return true
    }
    if (latest.status === 'failed') {
      status.value = undefined
      handleApiError(error, '审批执行失败')
      await load()
      return true
    }
  } catch {
    // Preserve the original approve error; the follow-up read is best effort.
  }
  handleApiError(error, '审批执行失败')
  await load()
  return false
}

function review(raw: unknown, action: 'approve' | 'reject') {
  if (actingId.value !== null) return
  const row = asApproval(raw)
  let comment = ''
  let submitted = false
  Modal.confirm({
    title: action === 'approve' ? `通过「${row.operation}」？` : `拒绝「${row.operation}」？`,
    okText: action === 'approve' ? '通过并执行' : '确认拒绝',
    okType: action === 'approve' ? 'primary' : 'danger',
    cancelText: '取消',
    content: () => h('textarea', {
      class: 'ant-input',
      rows: 3,
      placeholder: '审批意见（可选）',
      onInput: (event: Event) => { comment = (event.target as HTMLTextAreaElement).value },
    }),
    async onOk() {
      if (submitted || actingId.value !== null) return
      submitted = true
      actingId.value = row.id
      try {
        if (action === 'approve') await approveRequest(row.id, comment)
        else await rejectRequest(row.id, comment)
        message.success(action === 'approve' ? '审批通过，操作已执行' : '已拒绝申请')
        await load()
      } catch (e) {
        if (action === 'approve' && await reconcileApproval(row, e)) return
        if (action === 'reject') {
          handleApiError(e, '拒绝失败')
          await load()
        }
        return Promise.reject(e)
      } finally {
        actingId.value = null
        submitted = false
      }
    },
  })
}

onMounted(() => {
  void load()
  executingPoll = window.setInterval(() => {
    if (!loading.value && actingId.value === null && rows.value.some((row) => row.status === 'executing')) {
      void load()
    }
  }, 3000)
})

onUnmounted(() => {
  if (executingPoll !== undefined) window.clearInterval(executingPoll)
})
</script>

<template>
  <div class="page">
    <div class="page-head">
      <div>
        <h2>操作审批</h2>
      </div>
      <a-space>
        <a-select
          v-model:value="status"
          :options="statusOptions"
          style="width: 130px"
          :allow-clear="true"
          @change="load"
        />
        <a-button v-resource="'button.approval.query'" :loading="loading" @click="load">刷新</a-button>
      </a-space>
    </div>

    <a-table
      row-key="id"
      :columns="columns"
      :data-source="rows"
      :loading="loading"
      :pagination="{ total, pageSize: 100, hideOnSinglePage: true }"
      :scroll="{ x: 1000 }"
      size="middle"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'requested_at'">{{ formatUtc(record.requested_at) }}</template>
        <template v-else-if="column.dataIndex === 'target'">
          <span class="mono">{{ record.target }}</span>
        </template>
        <template v-else-if="column.dataIndex === 'requester'">
          {{ record.requester_display || record.requester }}
          <div class="t2">{{ record.requester }}</div>
        </template>
        <template v-else-if="column.dataIndex === 'reviewer'">
          {{ record.reviewer_display_name || record.reviewer || '—' }}
          <div v-if="record.reviewer && record.reviewer_display_name && record.reviewer_display_name !== record.reviewer" class="t2">{{ record.reviewer }}</div>
        </template>
        <template v-else-if="column.dataIndex === 'status'">
          <a-tag :color="statusInfo(record).color">{{ statusInfo(record).text }}</a-tag>
        </template>
        <template v-else-if="column.dataIndex === 'actions'">
          <a-space>
            <a-button v-resource="'button.approval.detail'" type="link" size="small" @click="showDetail(record)">详情</a-button>
            <template v-if="auth.isAdmin && (record.status === 'pending' || record.status === 'failed')">
              <a-button v-resource="'button.approval.approve'" type="link" size="small" :loading="actingId === record.id" @click="review(record, 'approve')">
                {{ record.status === 'failed' ? '重试' : '通过' }}
              </a-button>
              <a-button v-if="record.status === 'pending'" v-resource="'button.approval.reject'" danger type="link" size="small" @click="review(record, 'reject')">拒绝</a-button>
            </template>
          </a-space>
        </template>
      </template>
    </a-table>

    <a-drawer v-model:open="detailOpen" title="审批详情" width="620">
      <template v-if="current">
        <a-descriptions bordered :column="1" size="small">
          <a-descriptions-item label="审批单">#{{ current.id }}</a-descriptions-item>
          <a-descriptions-item label="操作">{{ current.operation }}</a-descriptions-item>
          <a-descriptions-item label="请求">{{ current.request_method }} {{ current.request_path }}</a-descriptions-item>
          <a-descriptions-item label="申请人">{{ current.requester_display || current.requester }}（{{ current.requester }}）</a-descriptions-item>
          <a-descriptions-item label="审批人">{{ current.reviewer_display_name || current.reviewer || '—' }}<span v-if="current.reviewer && current.reviewer_display_name && current.reviewer_display_name !== current.reviewer">（{{ current.reviewer }}）</span></a-descriptions-item>
          <a-descriptions-item label="审批意见">{{ current.review_comment || '—' }}</a-descriptions-item>
          <a-descriptions-item label="申请参数">
            <pre class="payload">{{ JSON.stringify(current.request_body, null, 2) || '—' }}</pre>
          </a-descriptions-item>
          <a-descriptions-item v-if="current.error_message" label="执行错误">
            <span class="error-text">{{ current.error_message }}</span>
          </a-descriptions-item>
        </a-descriptions>
      </template>
    </a-drawer>
  </div>
</template>

<style scoped>
.page-head { display: flex; justify-content: space-between; gap: 16px; align-items: flex-start; margin-bottom: 16px; }
h2 { margin: 0 0 4px; }
.payload { max-height: 360px; overflow: auto; margin: 0; white-space: pre-wrap; word-break: break-all; font-size: 12px; }
.error-text { color: #cf1322; white-space: pre-wrap; }
</style>
