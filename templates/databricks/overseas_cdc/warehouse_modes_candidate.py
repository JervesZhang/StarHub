"""Content-only hi/di/hf/df replay plans. No execution, approval or runtime wiring.

Unlike the domestic previous-snapshot algorithm, all four plans read complete
ODS history from an independently certified baseline to the requested boundary.
This is a conservative reference implementation, NOT a production write guard.
"""
from dataclasses import dataclass
from datetime import datetime

from .contracts import ContractError, dtype, hour, ident, literal, table
from .loading_sql import dwd_current_select, event_validation_queries, warehouse_lifecycle_query
from .schema_evolve import DWD_SYSTEM_COLUMNS, SYSTEM_COLUMNS

MODES = frozenset({'hi', 'di', 'hf', 'df'})
SCOPE = 'CONTENT_ONLY_NOT_WIRED_NOT_AUTHORIZED'


@dataclass(frozen=True)
class WarehouseModePlan:
    mode: str
    hour: str
    baseline_hour: str
    window_start: str
    partition_column: str
    partition_value: str
    target_table: str
    physical_columns: tuple
    select_sql: str
    overwrite_sql: str
    preflight_sql: tuple
    scope: str = SCOPE


def _hour(value):
    if not isinstance(value, str):
        raise ContractError('explicit yyyyMMddHH text required')
    try:
        return hour(value)
    except (ValueError, TypeError):
        raise ContractError('invalid warehouse hour') from None


def _table(value):
    if not isinstance(value, str):
        raise ContractError('explicit catalog.schema.table text required')
    return table(value)


def _columns(columns, primary_keys):
    if not isinstance(columns, list) or not columns:
        raise ContractError('nonempty verified physical business columns required')
    reserved = {n.lower() for n, _ in SYSTEM_COLUMNS + DWD_SYSTEM_COLUMNS} | {'dh', 'ds'}
    reserved |= {'__latest', '__duplicate', '__generation'}
    names = []
    for column in columns:
        if not isinstance(column, dict) or not isinstance(column.get('column_name'), str):
            raise ContractError('explicit verified column_name required')
        name = column['column_name']
        ident(name)
        if name.lower() in reserved or name.lower() in {n.lower() for n in names}:
            raise ContractError('reserved or case-insensitive duplicate business column')
        if not isinstance(column.get('target_type'), str):
            raise ContractError('explicit verified target_type required')
        dtype(column['target_type'])
        names.append(name)
    if (not isinstance(primary_keys, list) or not primary_keys or
            any(not isinstance(k, str) for k in primary_keys) or
            len({k.lower() for k in primary_keys}) != len(primary_keys) or
            not set(primary_keys) <= set(names)):
        raise ContractError('verified nonempty distinct source primary keys required')
    for key in primary_keys:
        ident(key)
    return names


def build_warehouse_mode_plan(*, mode, ods_table, target_table, columns,
                              primary_keys, hour_key, baseline_hour,
                              complete_history, timezone='UTC'):
    """Return deterministic SQL content, never certify history or grant a write.

    complete_history is an explicit content precondition ONLY. A trusted runtime
    must independently prove baseline, every relevant hour/revision, schema,
    event/lifecycle preflights, original run/lease and physical targets at write.
    Initial di/df previous-day op=r seeding is deliberately not implemented.
    """
    if not isinstance(mode, str) or mode not in MODES:
        raise ContractError('explicit hi/di/hf/df candidate mode required')
    if timezone != 'UTC':
        raise ContractError('candidate supports only a certified UTC Landing contract')
    if complete_history is not True:
        raise ContractError('complete ODS baseline/history content precondition required')
    end, baseline = _hour(hour_key), _hour(baseline_hour)
    if baseline > end:
        raise ContractError('requested hour precedes source baseline responsibility')
    ods_fqn, target_fqn = _table(ods_table), _table(target_table)
    if ods_fqn.lower() == target_fqn.lower():
        raise ContractError('warehouse target must differ from binlog source')
    names = _columns(columns, primary_keys)
    daily = mode in {'di', 'df'}
    if daily and datetime.strptime(end, '%Y%m%d%H').hour != 23:
        raise ContractError('daily mode requires a complete day-end hour, not a partial day')
    start = max(end[:8] + '00', baseline) if daily else end
    partition = 'ds' if daily else 'dh'
    value = end[:8] if daily else end
    # Filter the history BEFORE ranking/carry. Future events must not leak into
    # historical snapshots. Replaying a corrected hour removes its stale state.
    history = (f'SELECT * FROM {ods_fqn} WHERE __landing_hour>={literal(baseline)} '
               f'AND __landing_hour<={literal(end)}')
    current = dwd_current_select(ods_table, columns, primary_keys)
    current = current.replace('FROM ' + ods_fqn + '),',
                              'FROM (' + history + ') AS fixed_history),', 1)
    if 'AS fixed_history),' not in current:
        raise ContractError('current replay generator changed; candidate must be re-reviewed')
    output_names = names + [n for n, _ in DWD_SYSTEM_COLUMNS]
    # Incremental partitions include keys changed during the responsibility
    # window; full partitions include every key known at the boundary.
    # Membership uses ALL window events, not the winning row's Landing hour.
    # A late older-coordinate update can touch a key without becoming its winner.
    changed = (f'SELECT * FROM {ods_fqn} WHERE __landing_hour>={literal(start)} '
               f'AND __landing_hour<={literal(end)}')
    equality = ' AND '.join(f'changed.{ident(k)}=replay_state.{ident(k)}' for k in primary_keys)
    predicate = (' WHERE EXISTS (SELECT 1 FROM (' + changed + ') AS changed WHERE ' +
                 equality + ')') if mode in {'hi', 'di'} else ''
    select = (f'SELECT {literal(value)} AS {ident(partition)},' +
              ','.join(ident(n) for n in output_names) +
              '\nFROM (\n' + current + '\n) AS replay_state' + predicate)
    overwrite = (f'INSERT INTO {target_fqn} REPLACE WHERE {ident(partition)}={literal(value)}\n' + select)
    invalid, conflicts = event_validation_queries(history, primary_keys)
    invalid += (' OR __present_columns IS NULL OR __landing_revision IS NULL '
                'OR __landing_revision<1')
    lifecycle = warehouse_lifecycle_query(history, primary_keys)
    malformed = ' OR '.join(ident(k) + ' IS NULL' for k in primary_keys)
    malformed += (" OR __cdc_op IS NULL OR __cdc_op NOT IN ('c','u','d','r')"
                  " OR __is_deleted IS NULL OR __is_deleted<>(__cdc_op='d')")
    output_guard = ('SELECT 1 FROM (\n' + select + '\n) AS candidate_state WHERE ' + malformed)
    unique = ('SELECT 1 FROM (\n' + select + '\n) AS candidate_state GROUP BY ' +
              ','.join(ident(k) for k in [partition] + primary_keys) + ' HAVING count(*)>1')
    return WarehouseModePlan(mode, end, baseline, start, partition, value, target_table,
                             tuple([partition] + output_names), select, overwrite,
                             (invalid, conflicts, lifecycle, output_guard + ' UNION ALL ' + unique))
