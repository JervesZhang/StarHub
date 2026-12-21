export interface SelectOption {
  value: string
  label: string
}

export function filterSelectOption(input: string, option?: { value?: unknown; label?: unknown }) {
  const q = input.trim().toLowerCase()
  if (!q) return true
  const value = String(option?.value ?? '').toLowerCase()
  const label = typeof option?.label === 'string' ? option.label.toLowerCase() : ''
  return value.includes(q) || label.includes(q)
}

export function toSelectOptions(values: string[]): SelectOption[] {
  return values.map((value) => ({ value, label: value }))
}
