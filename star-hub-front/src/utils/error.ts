import { h } from 'vue'
import { Modal, message } from 'ant-design-vue'
import { ApiError, apiErrorMessage } from '@/api/http'
import { REF_KIND_LABEL } from '@/utils/status'

export function showFailRefs(title: string, err: ApiError) {
  const refs = err.refs || []
  Modal.error({
    title,
    content: h('div', [
      h('p', err.message),
      refs.length
        ? h(
            'ul',
            { style: 'margin:8px 0 0;padding-left:18px;max-height:180px;overflow:auto' },
            refs.map((r) => {
              const label = REF_KIND_LABEL[r.kind || ''] || r.kind || ''
              return h('li', { style: 'margin:4px 0' }, [
                h('span', { class: 'mono' }, r.name || ''),
                label ? h('span', { class: 't2', style: 'margin-left:6px' }, label) : null,
              ])
            }),
          )
        : null,
    ]),
    okText: '知道了',
  })
}

export function handleApiError(err: unknown, fallbackTitle = '操作失败') {
  const apiErr = err instanceof ApiError ? err : null
  if (apiErr?.code === 'approval_required') {
    message.success(apiErr.message)
    return
  }
  if (apiErr?.code === 'downstream_refs') {
    showFailRefs(fallbackTitle, apiErr)
    return
  }
  message.error(apiErrorMessage(err))
}

export async function withCatalogLoad(load: () => Promise<unknown>) {
  try {
    await load()
  } catch (e) {
    handleApiError(e, '加载目录失败')
  }
}

export function parseJsonObject(text: string): Record<string, unknown> | null {
  try {
    const v = JSON.parse(text) as unknown
    if (!v || typeof v !== 'object' || Array.isArray(v)) return null
    return v as Record<string, unknown>
  } catch {
    return null
  }
}

export function confirmText(title: string, content: string, okText: string, match: string) {
  return new Promise<boolean>((resolve) => {
    let value = ''
    Modal.confirm({
      title,
      okText,
      okType: 'danger',
      cancelText: '取消',
      content: h('div', [
        h('p', content),
        h('div', { style: 'margin-top:8px' }, [
          h('div', { style: 'font-size:12px;color:#666;margin-bottom:4px' }, `输入 ${match} 确认`),
          h('input', {
            class: 'ant-input',
            style: 'width:100%;height:32px;border:1px solid #ddd;border-radius:4px;padding:0 8px',
            onInput: (e: Event) => {
              value = (e.target as HTMLInputElement).value
            },
          }),
        ]),
      ]),
      async onOk() {
        if (value !== match) {
          message.error('请输入确认文本')
          return Promise.reject()
        }
        resolve(true)
      },
      onCancel() {
        resolve(false)
      },
    })
  })
}
