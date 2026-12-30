import assert from 'node:assert/strict'
import { test } from 'node:test'
import { ODS_BINLOG_TECH_COLUMNS, warehouseTechColumns } from '../src/utils/columns.ts'

test('Binlog、当前表、拉链表和分区表分别展示建表时的扩展列', () => {
  const current = warehouseTechColumns('cur')
  assert.deepEqual(current, [...ODS_BINLOG_TECH_COLUMNS.slice(0, -1), '__is_deleted'])
  assert.equal(ODS_BINLOG_TECH_COLUMNS.at(-1), '__present_columns')
  assert.deepEqual(warehouseTechColumns('chain'), [...current, '__row_hash', '__valid_from', '__valid_to'])
  for (const mode of ['hi', 'hf', 'di', 'df']) {
    assert.deepEqual(warehouseTechColumns(mode), [...current, '__partition_key'])
  }
})
