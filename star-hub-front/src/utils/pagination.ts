export const TABLE_PAGE_SIZE = 20
export const TABLE_PAGE_SIZE_OPTIONS = ['10', '20', '50', '100']

export function showTableTotal(total: number): string {
  return `共 ${total} 条`
}

export function tablePagination<T extends Record<string, unknown>>(extra?: T) {
  return {
    defaultPageSize: TABLE_PAGE_SIZE,
    showTotal: showTableTotal,
    showSizeChanger: true,
    pageSizeOptions: TABLE_PAGE_SIZE_OPTIONS,
    ...extra,
  }
}
