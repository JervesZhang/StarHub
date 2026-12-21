<script setup lang="ts">
import { computed } from 'vue'
import { useRouter } from 'vue-router'
import { message, Modal } from 'ant-design-vue'
import { connectorAction, deleteConnector } from '@/api/index'
import type { Connector } from '@/api/types'
import {
  CONNECTOR_ACTION_LABEL,
  connectorActions,
  connectorRunState,
  type ConnectorAction,
} from '@/utils/status'
import { confirmText, handleApiError } from '@/utils/error'

const props = withDefaults(
  defineProps<{
    connector: Connector
    mode?: 'buttons' | 'menu'
    showDetail?: boolean
  }>(),
  { mode: 'menu', showDetail: false },
)

const emit = defineEmits<{
  changed: [connector: Connector]
  deleted: [name: string]
}>()

const router = useRouter()

const actions = computed(() =>
  connectorActions(
    connectorRunState(props.connector),
    props.connector.role,
    props.connector.status?.allowed_actions,
  ),
)

const ACTION_HINT: Record<Exclude<ConnectorAction, 'delete'>, string> = {
  pause: '将暂停 Connector，采集/落盘停止。',
  resume: '将恢复为运行中。',
  stop: '将停止 Connector，任务关闭；之后可再恢复。',
  restart: '将重启 Connector（含 tasks）。',
}

function isPrimary(action: ConnectorAction) {
  if (action === 'resume') return true
  return action === 'restart' && !actions.value.includes('resume')
}

function popupContainer() {
  return document.body
}

function goDetail() {
  router.push(`/connectors/${encodeURIComponent(props.connector.name)}`)
}

function actionContent(action: Exclude<ConnectorAction, 'delete'>) {
  const hint = ACTION_HINT[action]
  if (props.connector.role !== 'schema_sink') return hint
  return `${hint} 这是全局 Schema Sink（kafka2oss-schema_changes），会影响全部实例的 schema history 落盘。`
}

function doAction(action: Exclude<ConnectorAction, 'delete'>) {
  const label = CONNECTOR_ACTION_LABEL[action]
  Modal.confirm({
    title: `${label} ${props.connector.name}`,
    content: actionContent(action),
    okText: '确认',
    async onOk() {
      try {
        const updated = await connectorAction(props.connector.name, action)
        message.success(`已${label}`)
        emit('changed', updated)
      } catch (e) {
        handleApiError(e, `${label}失败`)
        throw e
      }
    },
  })
}

async function confirmDelete() {
  const ok = await confirmText(
    '删除 Connector',
    '优先停用库。所属库仍启用则 409。若仍删除请输入全名。',
    '删除',
    props.connector.name,
  )
  if (!ok) return
  try {
    await deleteConnector(props.connector.name)
    message.success('已删除')
    emit('deleted', props.connector.name)
  } catch (e) {
    handleApiError(e, '无法删除 Connector')
  }
}

function onPick(action: ConnectorAction) {
  if (action === 'delete') {
    void confirmDelete()
    return
  }
  doAction(action)
}
</script>

<template>
  <a-space v-if="mode === 'buttons'" wrap>
    <a-button
      v-for="action in actions.filter((a) => a !== 'delete')"
      :key="action"
      v-resource="`button.connector.${action}`"
      :type="isPrimary(action) ? 'primary' : 'default'"
      @click="onPick(action)"
    >
      {{ CONNECTOR_ACTION_LABEL[action] }}
    </a-button>
    <a-button v-if="actions.includes('delete')" v-resource="'button.connector.delete'" danger @click="onPick('delete')">删除</a-button>
  </a-space>
  <a-space v-else>
    <a v-if="showDetail" v-resource="'button.connector.detail'" @click="goDetail">详情</a>
    <a-dropdown v-if="actions.length" :get-popup-container="popupContainer">
      <a>更多</a>
      <template #overlay>
        <a-menu>
          <a-menu-item
            v-for="action in actions"
            :key="action"
            v-resource="`button.connector.${action}`"
            :danger="action === 'delete'"
            @click="onPick(action)"
          >
            {{ CONNECTOR_ACTION_LABEL[action] }}
          </a-menu-item>
        </a-menu>
      </template>
    </a-dropdown>
  </a-space>
</template>
