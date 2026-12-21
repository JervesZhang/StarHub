<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { Modal, message } from 'ant-design-vue'
import { DownOutlined } from '@ant-design/icons-vue'
import type { DataphinConsole, DataphinTask } from '@/api/types'
import {
  createDataphinReadiness,
  getDataphinCreateUrl,
  offlineDataphinTask,
  publishDataphinTask,
  retryDataphinTask,
  syncDataphinTaskOps,
} from '@/api/index'
import {
  alreadyCreated,
  canOfflineReadiness,
  canPublishReadiness,
  canRetryTask,
  createSpecOf,
  expectedReadinessSpec,
  formatCreateSnippet,
  isPublishedInProd,
  paramKey,
  paramValue,
  type DataphinCreateSpec,
} from '@/utils/dataphin'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import { copyText } from '@/utils/clipboard'
import { useAuthStore } from '@/stores/auth'

const auth = useAuthStore()

const props = withDefaults(
  defineProps<{
    task?: DataphinTask | null
    console?: DataphinConsole | null
    instance?: string
    schema?: string
    table?: string
    mode?: string
    showDetail?: boolean
    resourcePrefix?: string
  }>(),
  { resourcePrefix: 'button.dataphin' },
)

const emit = defineEmits<{
  changed: [task?: DataphinTask]
  detail: []
}>()

const createOpen = ref(false)
const syncing = ref(false)
const publishBusy = ref(false)
const resolving = ref(false)
const resolvedCreateUrl = ref('')
const resolveFailed = ref(false)
let resolvePromise: Promise<void> | null = null

const createSpec = computed<DataphinCreateSpec | null>(() => {
  if (props.task) return createSpecOf(props.task, props.console)
  if (props.instance && props.schema && props.table && props.mode) {
    return expectedReadinessSpec(
      props.instance,
      props.schema,
      props.table,
      props.mode,
      props.console,
    )
  }
  return null
})

const opsUrl = computed(() => props.task?.ops_url || '')
const instanceUrl = computed(() => props.task?.instance_url || '')
const createUrl = computed(() => {
  if (resolvedCreateUrl.value) return resolvedCreateUrl.value
  if (resolveFailed.value) return ''
  return createSpec.value?.create_url || ''
})
const canOps = computed(() => !!opsUrl.value)
const canInstance = computed(() => !!instanceUrl.value)
const canCreate = computed(() => !!createSpec.value && !alreadyCreated(props.task))
const canSync = computed(() => !!props.task?.id)
const canPublish = computed(() => !publishBusy.value && canPublishReadiness(props.task))
const isRepublish = computed(() => isPublishedInProd(props.task))
const publishLabel = computed(() => isRepublish.value ? '重新发布' : '发布')
const canOffline = computed(() => !publishBusy.value && canOfflineReadiness(props.task))
const canRetry = computed(() => !publishBusy.value && canRetryTask(props.task))
/** 就绪任务：由控制面配置直接入队创建（后端按模板 Create-Submit-Publish）。 */
const canEnqueue = computed(() => {
  if (publishBusy.value) return false
  if (!props.instance || !props.schema || !props.table || !props.mode) return false
  if (!props.task) return true
  return props.task.status !== 'pending' && props.task.status !== 'running'
})

function resourceKey(suffix: string): string {
  return `${props.resourcePrefix}.${suffix}`
}

const hasVisibleMenuAction = computed(() => {
  const suffixes = ['open_ops', 'sync_ops', 'offline', 'publish', 'open_console', 'open_instance']
  if (props.showDetail) suffixes.push('detail')
  if (canRetry.value) suffixes.push('retry')
  if (props.instance && props.schema && props.table && props.mode) suffixes.push('readiness_create')
  return suffixes.some((suffix) => auth.canUse(resourceKey(suffix)))
})

function popupContainer() {
  return document.body
}

function openBlank(url: string) {
  if (!url) return
  window.open(url, '_blank', 'noopener,noreferrer')
}

async function onSync() {
  if (!props.task?.id) return
  syncing.value = true
  try {
    await syncDataphinTaskOps(props.task.id)
    message.success('已同步运维状态')
    emit('changed')
  } catch (e) {
    handleApiError(e, '同步状态失败')
  } finally {
    syncing.value = false
  }
}

function onPublish() {
  const row = props.task
  if (!row || !canPublish.value) return
  publishBusy.value = true
  const republish = isRepublish.value
  const pausedWarning = row.ops_status === 'paused'
    ? ' 当前节点已暂停，重新发布可能恢复调度，请确认后操作。'
    : ''
  Modal.confirm({
    title: `${republish ? '重新发布' : '发布'} Dataphin 任务`,
    content: republish
      ? `将 ${row.task_name} 重新入队，复用已有 FileId，按后端当前配置重新提交并发布（包含调度和执行失败重试参数），不先下线或删除节点。配置变更需先重启后端服务以加载。${pausedWarning}`
      : `将发布 ${row.task_name} 的待发布记录到生产。自动创建路径已直接发布；此处用于手工补发，不应用后端新配置。`,
    okText: republish ? '重新发布' : '发布',
    onCancel() {
      publishBusy.value = false
    },
    async onOk() {
      try {
        const updated = await publishDataphinTask(row.id)
        message.success(updated.status === 'pending' ? '已入队重新发布' : '已发布')
        emit('changed', updated)
        publishBusy.value = false
      } catch (e) {
        handleApiError(e, republish ? '重新发布失败' : '发布失败')
        throw e
      }
    },
  })
}

function onRetry() {
  const row = props.task
  if (!row || !canRetry.value) return
  Modal.confirm({
    title: '重试 Dataphin 任务',
    content: `将 ${row.task_name} 复位为排队中，后台按计算模板重新创建-提交-发布（失败原因：${row.error_message || '—'}）。`,
    okText: '重试',
    async onOk() {
      try {
        const updated = await retryDataphinTask(row.id)
        message.success('已入队重试')
        emit('changed', updated)
      } catch (e) {
        handleApiError(e, '重试失败')
        throw e
      }
    },
  })
}

function onEnqueue() {
  if (!canEnqueue.value) return
  const { instance, schema, table, mode } = props
  Modal.confirm({
    title: '入队创建就绪检测',
    content: `将按计算模板创建并发布 ${instance}.${schema}.${table}.${mode} 的就绪检测任务；已有节点时复用 FileId 重新提交，不删除代码节点。`,
    okText: '入队创建',
    async onOk() {
      try {
        const created = await createDataphinReadiness({
          instance: instance as string,
          schema_name: schema as string,
          table: table as string,
          mode: mode as string,
        })
        message.success('已入队，后台创建中')
        emit('changed', created)
      } catch (e) {
        handleApiError(e, '入队创建失败')
        throw e
      }
    },
  })
}

function onOffline() {
  if (!canOffline.value) return
  const row = props.task
  if (!row) return
  Modal.confirm({
    title: '下线 Dataphin 任务',
    content: `将下线 ${row.task_name} 的生产调度，代码节点保留（不是删除）。`,
    okText: '下线',
    okType: 'danger',
    async onOk() {
      try {
        const updated = await offlineDataphinTask(row.id)
        message.success('已下线')
        emit('changed', updated)
      } catch (e) {
        handleApiError(e, '下线失败')
        throw e
      }
    },
  })
}

function onCreate() {
  createOpen.value = true
}

async function resolveConsoleUrl() {
  const spec = createSpec.value
  if (!spec?.directory) return
  resolving.value = true
  resolveFailed.value = false
  try {
    const r = await getDataphinCreateUrl(spec.directory)
    if (r.create_url) resolvedCreateUrl.value = r.create_url
    else resolveFailed.value = true
  } catch (e) {
    resolveFailed.value = true
    handleApiError(e, '创建或定位 Dataphin 目录失败')
  } finally {
    resolving.value = false
  }
}

watch(createOpen, (open) => {
  if (!open) {
    resolvedCreateUrl.value = ''
    resolveFailed.value = false
    resolvePromise = null
    return
  }
  resolvePromise = resolveConsoleUrl()
})

async function openConsole() {
  if (resolvePromise) await resolvePromise
  else if (!resolvedCreateUrl.value && createSpec.value?.directory) {
    await resolveConsoleUrl()
  }
  openBlank(createUrl.value)
}

async function copyParams() {
  const spec = createSpec.value
  if (!spec) return
  try {
    await copyText(formatCreateSnippet(spec))
    message.success('已复制任务参数')
  } catch {
    message.error('复制失败')
  }
}
</script>

<template>
  <a-dropdown v-if="hasVisibleMenuAction" :trigger="['click']" :get-popup-container="popupContainer">
    <a class="ops-trigger" @click.prevent>
      操作
      <DownOutlined />
    </a>
    <template #overlay>
      <a-menu>
        <a-menu-item v-if="showDetail" v-resource="resourceKey('detail')" key="detail" @click="emit('detail')">详情</a-menu-item>
        <a-menu-item v-resource="resourceKey('open_ops')" key="ops" :disabled="!canOps" @click="openBlank(opsUrl)">运维</a-menu-item>
        <a-menu-item v-resource="resourceKey('sync_ops')" key="sync" :disabled="!canSync || syncing" @click="onSync">同步状态</a-menu-item>
        <a-menu-item v-resource="resourceKey('offline')" key="offline" :disabled="!canOffline" @click="onOffline">
          <span :class="canOffline ? 'ready-off' : undefined">下线</span>
        </a-menu-item>
        <a-menu-item v-resource="resourceKey('publish')" key="publish" :disabled="!canPublish" @click="onPublish">{{ publishLabel }}</a-menu-item>
        <a-menu-item v-if="canRetry" v-resource="resourceKey('retry')" key="retry" @click="onRetry">重试</a-menu-item>
        <a-menu-item v-if="instance && schema && table && mode" v-resource="resourceKey('readiness_create')" key="enqueue" :disabled="!canEnqueue" @click="onEnqueue">
          入队创建
        </a-menu-item>
        <a-menu-item v-resource="resourceKey('open_console')" key="create" :disabled="!canCreate" @click="onCreate">在控制台创建</a-menu-item>
        <a-menu-item v-resource="resourceKey('open_instance')" key="instance" :disabled="!canInstance" @click="openBlank(instanceUrl)">查看周期实例</a-menu-item>
      </a-menu>
    </template>
  </a-dropdown>

  <a-modal
    v-model:open="createOpen"
    title="在 Dataphin 控制台创建任务"
    :footer="null"
    destroy-on-close
  >
    <template v-if="createSpec">
      <p class="hint" style="margin-top: 0">
        配置了计算模板 Id 时，新库 / 新 ODS（数仓）表会由后台自动创建-提交-发布；此处用于手工对照。
        也可点「打开控制台」进入下列目录（目录不存在时会自动创建），新建 Python 任务、开启「使用模板」，按参数填写后提交。
      </p>
      <p class="t2">任务名 <span class="mono">{{ createSpec.task_name }}</span></p>
      <p class="t2">目录 <span class="mono">{{ createSpec.directory }}</span></p>
      <p class="t2">计算模板 <span class="mono">{{ createSpec.template_name }}</span></p>
      <p class="t2">调度模板 <span class="mono">{{ createSpec.schedule_template }}</span></p>
      <p class="t2">上游 {{ (createSpec.upstreams || []).join(', ') || '无' }}</p>
      <a-table
        :data-source="createSpec.params"
        size="small"
        :pagination="tablePagination()"
        :row-key="(p: DataphinCreateSpec['params'][number]) => paramKey(p)"
        :columns="[
          { title: '参数', key: 'k', width: 140 },
          { title: '值', key: 'v' },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'k'"><span class="mono">{{ paramKey(record) }}</span></template>
          <template v-else><span class="mono">{{ paramValue(record) }}</span></template>
        </template>
      </a-table>
      <a-space style="margin-top: 12px">
        <a-button v-resource="resourceKey('copy_params')" @click="copyParams">复制参数</a-button>
        <a-button v-resource="resourceKey('open_console')" type="primary" :disabled="!createUrl" :loading="resolving" @click="openConsole">
          打开控制台
        </a-button>
      </a-space>
    </template>
  </a-modal>
</template>

<style scoped>
.ops-trigger {
  white-space: nowrap;
}
.ready-off {
  color: #b91c1c;
}
</style>
