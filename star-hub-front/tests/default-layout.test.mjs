import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { parse } from 'vue/compiler-sfc'

const layout = readFileSync(new URL('../src/layouts/DefaultLayout.vue', import.meta.url), 'utf8')
const { descriptor, errors } = parse(layout)

test('default layout no longer renders or requests global search', () => {
  assert.deepEqual(errors, [])
  assert.doesNotMatch(descriptor.template.content, /AutoComplete|cdc-search|搜索实例、库、表、Connector、告警/)
  assert.doesNotMatch(descriptor.scriptSetup.content, /globalSearch|searchVal|searchOptions|searchGen|onSelectSearch|onSearch/)
  assert.doesNotMatch(descriptor.styles.map(style => style.content).join('\n'), /\.cdc-search/)
})

test('header retains logo, right-aligned utilities, help, notifications and user menu', () => {
  assert.match(descriptor.template.content, /class="cdc-logo"/)
  assert.match(descriptor.template.content, /class="cdc-utils"/)
  assert.match(descriptor.template.content, /class="cdc-tz"/)
  assert.match(descriptor.template.content, /数据集成/)
  assert.match(descriptor.template.content, /router\.push\('\/health'\)/)
  assert.match(descriptor.template.content, /v-model:open="notificationOpen"/)
  assert.match(descriptor.template.content, /userProfileRows/)
  assert.match(descriptor.template.content, /regionOptions/)
  assert.match(descriptor.template.content, /@click="onLogout"/)
  assert.match(descriptor.styles[0].content, /\.cdc-utils\s*\{\s*margin-left:\s*auto;/)
})

test('HTML prototype removes search and retains notification handling', () => {
  const prototype = readFileSync(new URL('../docs/前端PRD.html', import.meta.url), 'utf8')
  assert.doesNotMatch(prototype, /qGlobal|searchPop|search-pop|function onSearch/)
  assert.match(prototype, /id="notifyPop"/)
  assert.match(prototype, /function toggleNotify\(\)/)
  assert.match(prototype, /function hidePops\(\)/)
})
