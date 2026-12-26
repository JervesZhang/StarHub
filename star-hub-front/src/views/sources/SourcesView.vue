<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import {
  createInstance,
  createJdbcSource,
  createS3Source,
  deleteInstance,
  deleteJdbcSource,
  deleteS3Source,
  getInstances,
  getInventory,
  getJdbcSources,
  getS3Sources,
  probeJdbcSource,
  probeS3Source,
  updateInstance,
  updateJdbcSource,
  updateS3Source,
} from '@/api/index'
import type { Instance, InventoryInstance, JdbcSource, S3Source } from '@/api/types'
import { formatUtc } from '@/utils/time'
import { confirmText, handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import { omitSecrets } from '@/utils/jobs'
import { useResourceTabs } from '@/composables/useResourceTabs'
import { useAppStore } from '@/stores/app'

const router = useRouter()
const route = useRoute()
const app = useAppStore()

type SourceTab = 'mysql' | 'jdbc' | 's3'

const tab = ref<SourceTab>('mysql')
const { canSeeTab } = useResourceTabs(tab, [
  { key: 'mysql', resource: 'tab.sources.mysql' },
  { key: 'jdbc', resource: 'tab.sources.jdbc' },
  { key: 's3', resource: 'tab.sources.s3' },
])

const loading = ref(false)
const instances = ref<Instance[]>([])
const inventory = ref<InventoryInstance[]>([])
const jdbcSources = ref<JdbcSource[]>([])
const s3Sources = ref<S3Source[]>([])
const s3Exists = computed(() => s3Sources.value.length > 0)

async function load() {
  loading.value = true
  try {
    const [inst, inv, js, s3] = await Promise.allSettled([
      getInstances(),
      getInventory(),
      getJdbcSources(),
      getS3Sources(),
    ])
    if (inst.status === 'fulfilled') instances.value = inst.value
    else handleApiError(inst.reason, '加载 MySQL 实例失败')
    if (inv.status === 'fulfilled') inventory.value = inv.value
    if (js.status === 'fulfilled') jdbcSources.value = js.value
    else handleApiError(js.reason, '加载公共数仓失败')
    if (s3.status === 'fulfilled') s3Sources.value = s3.value
    else handleApiError(s3.reason, '加载 S3 源失败')
  } finally {
    loading.value = false
  }
}

onMounted(async () => {
  const q = String(route.query.tab || '')
  if (q === 'jdbc' || q === 's3' || q === 'mysql') tab.value = q
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  await load()
})

watch(tab, (v) => {
  router.replace({ query: { ...route.query, tab: v } })
})

function mysqlCounts(name: string) {
  const row = inventory.value.find((i) => i.instance === name)
  const schemas = (row?.schemas ?? []).filter((s) => s.enabled)
  const tables = schemas.reduce((n, s) => n + s.tables.filter((t) => t.enabled).length, 0)
  return { schemas: schemas.length, tables }
}

const mysqlOpen = ref(false)
const mysqlEdit = ref('')
const mysqlSaving = ref(false)
const mysqlForm = reactive({ name: '', db_host: '', db_port: 3306, db_user: 'cdc', db_password: '' })

function openMysqlCreate() {
  mysqlEdit.value = ''
  Object.assign(mysqlForm, { name: '', db_host: '', db_port: 3306, db_user: 'cdc', db_password: '' })
  mysqlOpen.value = true
}
function openMysqlEdit(row: Instance) {
  mysqlEdit.value = row.name
  Object.assign(mysqlForm, {
    name: row.name,
    db_host: row.db_host,
    db_port: row.db_port,
    db_user: row.db_user,
    db_password: '',
  })
  mysqlOpen.value = true
}
async function saveMysql() {
  if (!/^[A-Za-z0-9_]+$/.test(mysqlForm.name)) {
    message.error('name 仅字母数字下划线')
    return
  }
  if (!mysqlEdit.value && !mysqlForm.db_password) {
    message.error('创建必须填密码')
    return
  }
  mysqlSaving.value = true
  try {
    if (mysqlEdit.value) {
      await updateInstance(mysqlEdit.value, {
        db_host: mysqlForm.db_host,
        db_port: Number(mysqlForm.db_port),
        db_user: mysqlForm.db_user,
        db_password: mysqlForm.db_password || undefined,
      })
      message.success('已更新实例')
    } else {
      await createInstance({ ...mysqlForm, db_port: Number(mysqlForm.db_port) })
      message.success('已创建实例 ' + mysqlForm.name)
    }
    mysqlOpen.value = false
    await load()
  } catch (e) {
    handleApiError(e, '保存实例失败')
  } finally {
    mysqlSaving.value = false
  }
}
async function removeMysql(name: string) {
  const ok = await confirmText(`删除实例 ${name}`, '仍有已启用接入库时会失败。', '删除', name)
  if (!ok) return
  try {
    await deleteInstance(name)
    message.success('已删除实例 ' + name)
    await load()
  } catch (e) {
    handleApiError(e, '无法删除实例')
  }
}

const jdbcSrcOpen = ref(false)
const jdbcSrcEdit = ref('')
const jdbcSrcSaving = ref(false)
const jdbcSrcForm = reactive({ region: '', host: '', port: 9030, database: '', user: '', password: '' })
function openJdbcSrc(row?: JdbcSource) {
  jdbcSrcEdit.value = row?.region || ''
  Object.assign(jdbcSrcForm, {
    region: row?.region || '',
    host: row?.host || '',
    port: row?.port || 9030,
    database: row?.database || '',
    user: row?.user || '',
    password: '',
  })
  jdbcSrcOpen.value = true
}
async function saveJdbcSrc() {
  if (!jdbcSrcForm.region || !jdbcSrcForm.host || !jdbcSrcForm.database || !jdbcSrcForm.user) {
    message.error('region / host / database / user 必填')
    return
  }
  if (!jdbcSrcEdit.value && !jdbcSrcForm.password) {
    message.error('创建必须填密码')
    return
  }
  jdbcSrcSaving.value = true
  try {
    if (jdbcSrcEdit.value) {
      const body = omitSecrets(
        {
          host: jdbcSrcForm.host,
          port: Number(jdbcSrcForm.port),
          database: jdbcSrcForm.database,
          user: jdbcSrcForm.user,
          password: jdbcSrcForm.password,
        },
        ['password'],
      )
      await updateJdbcSource(jdbcSrcEdit.value, body)
    } else {
      await createJdbcSource({
        region: jdbcSrcForm.region,
        host: jdbcSrcForm.host,
        port: Number(jdbcSrcForm.port),
        database: jdbcSrcForm.database,
        user: jdbcSrcForm.user,
        password: jdbcSrcForm.password,
      })
    }
    message.success('已保存公共数仓')
    jdbcSrcOpen.value = false
    await load()
  } catch (e) {
    handleApiError(e, '保存公共数仓失败')
  } finally {
    jdbcSrcSaving.value = false
  }
}
async function removeJdbcSrc(region: string) {
  const ok = await confirmText(`删除公共数仓 ${region}`, '仍被启用任务引用时会失败。', '删除', region)
  if (!ok) return
  try {
    await deleteJdbcSource(region)
    message.success('已删除')
    await load()
  } catch (e) {
    handleApiError(e, '无法删除公共数仓')
  }
}
async function probeJdbc(region: string) {
  try {
    await probeJdbcSource(region)
    message.success('连接成功')
  } catch (e) {
    handleApiError(e, '连通性探测失败')
  }
}

const s3Open = ref(false)
const s3Edit = ref('')
const s3Saving = ref(false)
const s3Form = reactive({
  name: '',
  region: '',
  bucket: '',
  auth_mode: 'iam_role',
  role_arn: '',
  access_key_id: '',
  secret_access_key: '',
  expected_bucket_owner: '',
  kms_key_arn: '',
})
function openS3(row?: S3Source) {
  s3Edit.value = row?.name || ''
  Object.assign(s3Form, {
    name: row?.name || '',
    region: row?.region || '',
    bucket: row?.bucket || '',
    auth_mode: row?.auth_mode || 'iam_role',
    role_arn: row?.role_arn || '',
    access_key_id: row?.access_key_id || '',
    secret_access_key: '',
    expected_bucket_owner: row?.expected_bucket_owner || '',
    kms_key_arn: row?.kms_key_arn || '',
  })
  s3Open.value = true
}
async function saveS3() {
  if (!s3Form.name || !s3Form.region || !s3Form.bucket) {
    message.error('name / region / bucket 必填')
    return
  }
  s3Saving.value = true
  try {
    const body = omitSecrets({ ...s3Form }, ['secret_access_key'])
    if (s3Edit.value) await updateS3Source(s3Edit.value, body)
    else await createS3Source({ ...s3Form })
    message.success('已保存 S3 源')
    s3Open.value = false
    await load()
  } catch (e) {
    handleApiError(e, '保存 S3 源失败')
  } finally {
    s3Saving.value = false
  }
}
async function removeS3(name: string) {
  const ok = await confirmText(`删除 S3 源 ${name}`, '仍被接入任务引用时会失败。', '删除', name)
  if (!ok) return
  try {
    await deleteS3Source(name)
    message.success('已删除')
    await load()
  } catch (e) {
    handleApiError(e, '无法删除 S3 源')
  }
}
async function probeS3(name: string) {
  try {
    await probeS3Source(name)
    message.success('连接成功')
  } catch (e) {
    handleApiError(e, '连通性探测失败')
  }
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 接入 / 数据源</div>
    <div class="page-h">
      <h1>数据源</h1>
      <div style="flex: 1" />
      <a-button v-if="tab === 'mysql'" type="primary" @click="openMysqlCreate">新建实例</a-button>
      <a-button v-else-if="tab === 'jdbc'" type="primary" @click="openJdbcSrc()">新建公共数仓</a-button>
      <a-button v-else-if="!s3Exists" type="primary" @click="openS3()">新建 S3 源</a-button>
    </div>

    <a-tabs v-model:active-key="tab" size="small">
      <a-tab-pane v-if="canSeeTab('mysql')" key="mysql" tab="MySQL 实例" />
      <a-tab-pane v-if="canSeeTab('jdbc')" key="jdbc" tab="公共数仓" />
      <a-tab-pane v-if="canSeeTab('s3')" key="s3" tab="S3 源" />
    </a-tabs>

    <a-table
      v-if="tab === 'mysql'"
      :loading="loading"
      :data-source="instances"
      row-key="name"
      size="small"
      :pagination="tablePagination()"
      :columns="[
        { title: '实例', dataIndex: 'name', width: 140 },
        { title: '连接', key: 'conn', width: 240 },
        { title: '库', key: 'schemas', width: 60 },
        { title: '表', key: 'tables', width: 60 },
        { title: '更新', dataIndex: 'updated_at', width: 180 },
        { title: '操作', key: 'ops', width: 160 },
      ]"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'name'"><span class="t1">{{ record.name }}</span></template>
        <template v-else-if="column.key === 'conn'">{{ record.db_user }}@{{ record.db_host }}:{{ record.db_port }}</template>
        <template v-else-if="column.key === 'schemas'">{{ mysqlCounts(record.name).schemas }}</template>
        <template v-else-if="column.key === 'tables'">{{ mysqlCounts(record.name).tables }}</template>
        <template v-else-if="column.dataIndex === 'updated_at'">{{ formatUtc(record.updated_at) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a-space>
            <a @click="router.push({ path: '/jobs', query: { source_ref: record.name, ingest_type: 'cdc' } })">详情</a>
            <a @click="openMysqlEdit(record as Instance)">编辑</a>
            <a style="color: #b91c1c" @click="removeMysql(record.name)">删除</a>
          </a-space>
        </template>
      </template>
    </a-table>

    <a-table
      v-else-if="tab === 'jdbc'"
      :loading="loading"
      :data-source="jdbcSources"
      row-key="region"
      size="small"
      :pagination="tablePagination()"
      :columns="[
        { title: '数据中心', dataIndex: 'region' },
        { title: '连接', key: 'conn' },
        { title: '任务', dataIndex: 'job_count', width: 70 },
        { title: '更新', dataIndex: 'updated_at', width: 180 },
        { title: '操作', key: 'ops', width: 180 },
      ]"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'conn'">{{ record.user }}@{{ record.host }}:{{ record.port }}/{{ record.database }}</template>
        <template v-else-if="column.dataIndex === 'updated_at'">{{ formatUtc(record.updated_at) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a-space>
            <a @click="openJdbcSrc(record as JdbcSource)">编辑</a>
            <a @click="probeJdbc(record.region)">连通性探测</a>
            <a style="color: #b91c1c" @click="removeJdbcSrc(record.region)">删除</a>
          </a-space>
        </template>
      </template>
    </a-table>

    <a-table
      v-else
      :loading="loading"
      :data-source="s3Sources"
      row-key="name"
      size="small"
      :pagination="tablePagination()"
      :columns="[
        { title: '源', dataIndex: 'name' },
        { title: '位置', key: 'loc' },
        { title: '认证', dataIndex: 'auth_mode', width: 110 },
        { title: '任务', dataIndex: 'job_count', width: 70 },
        { title: '更新', dataIndex: 'updated_at', width: 180 },
        { title: '操作', key: 'ops', width: 220 },
      ]"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'loc'">{{ record.region }} / {{ record.bucket }}</template>
        <template v-else-if="column.dataIndex === 'updated_at'">{{ formatUtc(record.updated_at) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a-space>
            <a @click="openS3(record as S3Source)">编辑</a>
            <a @click="probeS3(record.name)">连通性探测</a>
            <a v-if="!record.job_count" style="color: #b91c1c" @click="removeS3(record.name)">删除</a>
          </a-space>
        </template>
      </template>
      <template #emptyText><span class="st-muted">尚未配置本区 S3 源</span></template>
    </a-table>

    <a-drawer v-model:open="mysqlOpen" :title="mysqlEdit ? '编辑实例' : '新建实例'" width="480">
      <div class="f" style="margin-bottom: 12px"><span>name</span><a-input v-model:value="mysqlForm.name" :disabled="!!mysqlEdit" /></div>
      <div class="f" style="margin-bottom: 12px"><span>db_host</span><a-input v-model:value="mysqlForm.db_host" /></div>
      <div class="f" style="margin-bottom: 12px"><span>db_port</span><a-input-number v-model:value="mysqlForm.db_port" style="width: 100%" /></div>
      <div class="f" style="margin-bottom: 12px"><span>db_user</span><a-input v-model:value="mysqlForm.db_user" /></div>
      <div class="f" style="margin-bottom: 12px"><span>db_password</span><a-input-password v-model:value="mysqlForm.db_password" :placeholder="mysqlEdit ? '不修改请留空' : '必填'" /></div>
      <a-button type="primary" :loading="mysqlSaving" @click="saveMysql">保存</a-button>
    </a-drawer>

    <a-drawer v-model:open="jdbcSrcOpen" :title="jdbcSrcEdit ? '编辑公共数仓' : '新建公共数仓'" width="480">
      <div class="f" style="margin-bottom: 12px"><span>region</span><a-input v-model:value="jdbcSrcForm.region" :disabled="!!jdbcSrcEdit" /></div>
      <div class="f" style="margin-bottom: 12px"><span>host</span><a-input v-model:value="jdbcSrcForm.host" /></div>
      <div class="f" style="margin-bottom: 12px"><span>port</span><a-input-number v-model:value="jdbcSrcForm.port" style="width: 100%" /></div>
      <div class="f" style="margin-bottom: 12px"><span>database</span><a-input v-model:value="jdbcSrcForm.database" /></div>
      <div class="f" style="margin-bottom: 12px"><span>user</span><a-input v-model:value="jdbcSrcForm.user" /></div>
      <div class="f" style="margin-bottom: 12px"><span>password</span><a-input-password v-model:value="jdbcSrcForm.password" :placeholder="jdbcSrcEdit ? '不修改请留空' : '必填'" /></div>
      <a-button type="primary" :loading="jdbcSrcSaving" @click="saveJdbcSrc">保存</a-button>
    </a-drawer>

    <a-drawer v-model:open="s3Open" :title="s3Edit ? '编辑 S3 源' : '新建 S3 源'" width="520">
      <div class="f" style="margin-bottom: 12px"><span>name</span><a-input v-model:value="s3Form.name" :disabled="!!s3Edit" /></div>
      <div class="f" style="margin-bottom: 12px"><span>region</span><a-input v-model:value="s3Form.region" placeholder="ap-southeast-1" /></div>
      <div class="f" style="margin-bottom: 12px"><span>bucket</span><a-input v-model:value="s3Form.bucket" /></div>
      <div class="f" style="margin-bottom: 12px">
        <span>auth_mode</span>
        <a-select v-model:value="s3Form.auth_mode" :options="[{ value: 'iam_role', label: 'iam_role' }, { value: 'access_key', label: 'access_key' }]" />
      </div>
      <div v-if="s3Form.auth_mode === 'iam_role'" class="f" style="margin-bottom: 12px"><span>role_arn</span><a-input v-model:value="s3Form.role_arn" /></div>
      <template v-else>
        <div class="f" style="margin-bottom: 12px"><span>access_key_id</span><a-input v-model:value="s3Form.access_key_id" /></div>
        <div class="f" style="margin-bottom: 12px"><span>secret_access_key</span><a-input-password v-model:value="s3Form.secret_access_key" :placeholder="s3Edit ? '不修改请留空' : '必填'" /></div>
      </template>
      <div class="f" style="margin-bottom: 12px"><span>expected_bucket_owner</span><a-input v-model:value="s3Form.expected_bucket_owner" /></div>
      <div class="f" style="margin-bottom: 12px"><span>kms_key_arn</span><a-input v-model:value="s3Form.kms_key_arn" /></div>
      <div style="margin-top: 16px"><a-button type="primary" :loading="s3Saving" @click="saveS3">保存</a-button></div>
    </a-drawer>
  </div>
</template>
