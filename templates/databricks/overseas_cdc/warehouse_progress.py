"""Existing cdc_dwd_table cur-mode progress candidate; no readiness dependency.

Shared draft migration must be deployed explicitly. No extra source metadata table,
no configuration-version pair, no new modes/target rebuild/automatic progress reset.
The caller keeps same-source evolve/load ownership across physical work and publish.
"""
from dataclasses import dataclass
from copy import deepcopy
from .contracts import ContractError, decoded, transaction, table
from .schema_ingestion import KEY_WHERE
from .schema_evolve import converged_schema

# Progress-only writes must preserve config updated_at (domestic DDL: ON UPDATE).
# Keep last_evolved_at as progress audit; actual config edits still invalidate capture.
CONFIG_WHERE='src_instance=%s AND src_schema=%s AND src_table=%s AND table_mode=%s'
CONFIG_FIELDS=('id','src_instance','src_schema','src_table','table_mode','business_db','pk_columns',
               'track_columns','first_hour_key','enabled','deleted_at','updated_at')
SOURCE_FIELDS=('instance_name','database_name','table_name','version','evolved_version',
               'table_comment','primary_keys','columns_json','evolved_table_comment',
               'evolved_primary_keys','evolved_columns_json','target_columns_json','source_file','source_pos')


def normalize(row,fields,json_fields):
    if not isinstance(row,dict) or any(k not in row for k in fields):raise ContractError('metadata/config fields missing')
    result={k:row[k] for k in fields}
    for key in json_fields:result[key]=decoded(result[key])
    return deepcopy(result)


@dataclass(frozen=True)
class WarehouseSnapshot:
    key: tuple
    config: dict
    source: dict
    version: int
    progress: int


def capture_warehouse(connection,config,entry,source,for_load=False):
    if entry.get('warehouse_mode')!='cur':raise ContractError('only explicit cur mode implemented')
    table(entry['dwd_table'])
    if entry.get('warehouse_business_db')!=entry['dwd_table'].split('.')[1]:
        raise ContractError('approved business_db to UC schema mapping required')
    key=(config['instance'],config['database'],entry['source_table'],'cur')
    fields=normalize(converged_schema(source,key[:3]),SOURCE_FIELDS,())
    version=fields['evolved_version']
    with connection.cursor() as cur:
        cur.execute('SELECT * FROM cdc_dwd_table WHERE '+CONFIG_WHERE,key)
        row=cur.fetchone()
    fixed=normalize(row,CONFIG_FIELDS,('pk_columns','track_columns'))
    if tuple(fixed[k] for k in ('src_instance','src_schema','src_table','table_mode'))!=key:
        raise ContractError('warehouse configuration identity mismatch')
    progress=row.get('evolved_schema_version')
    if type(progress) is not int or progress<0 or progress>version:
        raise ContractError('invalid warehouse consumed-source progress; no automatic reset')
    if type(fixed['enabled']) is not int or fixed['enabled']!=1 or fixed['deleted_at'] is not None:raise ContractError('warehouse mode disabled/deleted')
    if fixed['business_db']!=entry['warehouse_business_db'] or fixed['pk_columns']!=fields['evolved_primary_keys']:
        raise ContractError('warehouse target database/source PK configuration mismatch')
    if fixed['track_columns'] not in (None,[]):raise ContractError('cur tracked-column subset not implemented')
    if for_load and progress!=version:raise ContractError('warehouse mode must evolve its own fixed binlog version before load')
    return WarehouseSnapshot(key,fixed,fields,version,progress)


def validate_warehouse(connection,snapshot,publish=False):
    # Physical target reconciliation and source ownership are the caller's responsibility.
    with transaction(connection),connection.cursor() as cur:
        cur.execute('SELECT * FROM cdc_schema_latest WHERE '+KEY_WHERE+' FOR UPDATE',snapshot.key[:3])
        source=normalize(converged_schema(cur.fetchone(),snapshot.key[:3]),SOURCE_FIELDS,())
        if source!=snapshot.source:raise ContractError('binlog snapshot changed during warehouse work; retry fixed version')
        cur.execute('SELECT id FROM cdc_schema_history WHERE '+KEY_WHERE+
                    ' AND (schema_evolved=0 OR comment_synced=0) LIMIT 1',snapshot.key[:3])
        if cur.fetchone():raise ContractError('late schema history blocks warehouse progress/load success')
        cur.execute('SELECT * FROM cdc_dwd_table WHERE '+CONFIG_WHERE+' FOR UPDATE',snapshot.key)
        row=cur.fetchone();fixed=normalize(row,CONFIG_FIELDS,('pk_columns','track_columns'))
        if type(fixed['enabled']) is not int or fixed['enabled']!=1 or fixed['deleted_at'] is not None:
            raise ContractError('warehouse mode disabled/deleted')
        if fixed!=snapshot.config:raise ContractError('warehouse configuration changed during work')
        progress=row.get('evolved_schema_version')
        if type(progress) is not int or progress<snapshot.progress or progress>snapshot.version:
            raise ContractError('warehouse progress conflict')
        if publish:
            if progress<snapshot.version:
                cur.execute('UPDATE cdc_dwd_table SET evolved_schema_version=%s,last_evolved_at=UTC_TIMESTAMP(3),updated_at=updated_at '
                            'WHERE id=%s AND evolved_schema_version=%s AND enabled=1 AND deleted_at IS NULL',
                            (snapshot.version,fixed['id'],progress))
                if cur.rowcount!=1:raise ContractError('warehouse guarded progress publish failed')
        elif progress!=snapshot.version:
            raise ContractError('warehouse mode not converged at load completion')
    return snapshot.version


@dataclass(frozen=True)
class FixedWarehouseEvolution:
    """Detached pending-A/V/C + existing cur config; content, not a write grant."""
    key: tuple
    config: dict
    snapshot: object
    target_table: str
    overrides: dict
    progress: int

    @property
    def version(self):
        return self.snapshot.version


def _fixed_evolution_content(config, entry, snapshot):
    """Independent fixed source content before DB I/O; never capture latest."""
    from .contracts import ident
    from .schema_evolve import Snapshot
    from .schema_input import normalized_snapshot
    if not isinstance(config, dict) or not isinstance(entry, dict) or not isinstance(snapshot, Snapshot):
        raise ContractError('explicit config/entry and typed fixed Snapshot required')
    if not isinstance(snapshot.history, tuple):
        raise ContractError('fixed history tuple required')
    config, entry, snapshot = deepcopy((config, entry, snapshot))
    if entry.get('warehouse_mode') != 'cur':
        raise ContractError('only explicit cur mode implemented')
    fqn = entry.get('dwd_table'); table(fqn)
    business_db = entry.get('warehouse_business_db'); ident(business_db)
    if business_db != fqn.split('.')[1]:
        raise ContractError('approved business_db to UC schema mapping required')
    key = (config.get('instance'), config.get('database'), entry.get('source_table'), 'cur')
    for name in key[:3]:
        ident(name)
    overrides = entry.get('type_overrides', {})
    if not isinstance(overrides, dict):
        raise ContractError('explicit reviewed overrides mapping required')
    for name, typ in overrides.items():
        ident(name)
        if not isinstance(typ, str):
            raise ContractError('explicit reviewed override type text required')
    value = normalized_snapshot(dict(source=snapshot.source, history=list(snapshot.history)), key[:3], overrides)
    return key, Snapshot(value['source'], tuple(value['history'])), fqn, overrides


def _fixed_config_content(row, key, business_db, primary_keys, version):
    fixed = normalize(row, CONFIG_FIELDS, ('pk_columns', 'track_columns'))
    if tuple(fixed[k] for k in ('src_instance', 'src_schema', 'src_table', 'table_mode')) != key:
        raise ContractError('warehouse configuration identity mismatch')
    if type(fixed['id']) is not int or not 1 <= fixed['id'] <= 2**63 - 1:
        raise ContractError('exact positive warehouse configuration id required')
    if type(fixed['enabled']) is not int or fixed['enabled'] != 1 or fixed['deleted_at'] is not None:
        raise ContractError('warehouse mode disabled/deleted')
    if fixed['business_db'] != business_db or fixed['pk_columns'] != primary_keys:
        raise ContractError('warehouse target database/source PK configuration mismatch')
    if fixed['track_columns'] not in (None, []):
        raise ContractError('cur tracked-column subset not implemented')
    progress = row.get('evolved_schema_version')
    if type(progress) is not int or not 0 <= progress <= version:
        raise ContractError('invalid warehouse consumed-source progress; no automatic reset')
    return fixed, progress


def capture_warehouse_fixed(connection, config, entry, snapshot):
    """Read existing cdc_dwd_table BEFORE pending fixed schema Delta work.

    Unlike the load/legacy path, fixed A need not already be converged. Does not
    read latest/history or grant DDL, freeze coverage, reset progress or commit.
    Caller must provide independently authenticated FrozenPlan/config/mapping.
    """
    key, snapshot, fqn, overrides = _fixed_evolution_content(config, entry, snapshot)
    with connection.cursor() as cur:
        cur.execute('SELECT * FROM cdc_dwd_table WHERE ' + CONFIG_WHERE, key)
        row = cur.fetchone()
    fixed, progress = _fixed_config_content(row, key, fqn.split('.')[1], snapshot.source['primary_keys'], snapshot.version)
    return FixedWarehouseEvolution(key, fixed, snapshot, fqn, overrides, progress)


def publish_warehouse_fixed(connection, captured, binlog_verified, warehouse_verified, *, transaction_guard=None):
    """Publish ONLY fixed V cur progress AFTER both physical targets + schema V.

    Verification arrays are detached content, NOT physical/auth/coverage proof.
    Trusted caller must finish ALL target re-verification, retain ownership and
    establish physical fencing independently. No default Cloud entry is enabled.
    Latest A may be V+1; only evolved fields for fixed V are compared. Pending
    history at/before fixed A blocks; future C remains pending, never consumed.
    This transaction updates only existing cdc_dwd_table, no schema/readiness/
    lease writes. Delta/schema/progress commits are NOT one atomic transaction.
    """
    if transaction_guard is not None and not callable(transaction_guard):
        raise ContractError('explicit callable progress transaction guard required')
    def guard(cur):
        if transaction_guard is not None:transaction_guard(cur)
    from .contracts import compare_position
    from .schema_evolve import publication_content, schema_row, source_identity
    if not isinstance(captured, FixedWarehouseEvolution):
        raise ContractError('typed fixed warehouse evolution required')
    captured = deepcopy(captured)
    if not isinstance(captured.key, tuple) or len(captured.key) != 4 or captured.key[-1] != 'cur':
        raise ContractError('fixed cur source identity required')
    config = dict(instance=captured.key[0], database=captured.key[1])
    entry = dict(source_table=captured.key[2], warehouse_mode='cur', dwd_table=captured.target_table,
                 warehouse_business_db=captured.config.get('business_db') if isinstance(captured.config, dict) else None,
                 type_overrides=captured.overrides)
    key, snapshot, fqn, overrides = _fixed_evolution_content(config, entry, captured.snapshot)
    row = dict(captured.config, evolved_schema_version=captured.progress)
    fixed, initial = _fixed_config_content(row, key, fqn.split('.')[1], snapshot.source['primary_keys'], snapshot.version)
    snapshot, binlog = publication_content(snapshot, binlog_verified, overrides)
    _, warehouse = publication_content(snapshot, warehouse_verified, overrides)
    # Each target's physical order can differ. Both arrays must match the same
    # full desired source/history/retained business superset, not each other order.
    with transaction(connection), connection.cursor() as cur:
        guard(cur)
        cur.execute('SELECT * FROM cdc_schema_latest WHERE ' + KEY_WHERE + ' FOR UPDATE', key[:3])
        current = schema_row(cur.fetchone())
        if source_identity(current) != key[:3] or current['version'] < snapshot.version or current['evolved_version'] != snapshot.version:
            raise ContractError('fixed binlog version not published or already superseded')
        if (current.get('evolved_table_comment') is not None and not isinstance(current.get('evolved_table_comment'), str)):
            raise ContractError('explicit evolved table comment required')
        if ('evolved_table_comment' not in current or (current['evolved_table_comment'] or '') != (snapshot.source['table_comment'] or '') or
                current['evolved_primary_keys'] != snapshot.source['primary_keys'] or
                current['evolved_columns_json'] != snapshot.source['columns_json'] or current['target_columns_json'] != binlog):
            raise ContractError('published binlog fixed schema/physical order content mismatch')
        cur.execute('SELECT id,instance_name,database_name,table_name,source_file,source_pos FROM cdc_schema_history WHERE ' + KEY_WHERE +
                    ' AND (schema_evolved=0 OR comment_synced=0) FOR UPDATE', key[:3])
        pending = cur.fetchall()
        if not isinstance(pending, list):
            raise ContractError('explicit pending history rows required')
        seen = set()
        for event in pending:
            if not isinstance(event, dict) or source_identity(event) != key[:3] or type(event.get('id')) is not int or event['id'] < 1 or event['id'] in seen:
                raise ContractError('complete unique pending history content required')
            seen.add(event['id'])
            if compare_position((event.get('source_file'), event.get('source_pos')),
                                (snapshot.source['source_file'], snapshot.source['source_pos'])) <= 0:
                raise ContractError('unpublished late history at/before fixed A blocks warehouse progress')
        cur.execute('SELECT * FROM cdc_dwd_table WHERE ' + CONFIG_WHERE + ' FOR UPDATE', key)
        row = cur.fetchone()
        current_config, current_progress = _fixed_config_content(row, key, fqn.split('.')[1], snapshot.source['primary_keys'], snapshot.version)
        if current_config != fixed or current_progress < initial:
            raise ContractError('warehouse fixed configuration/progress changed during evolution')
        if current_progress < snapshot.version:
            guard(cur)
            cur.execute('UPDATE cdc_dwd_table SET evolved_schema_version=%s,last_evolved_at=UTC_TIMESTAMP(3),updated_at=updated_at '
                        'WHERE id=%s AND evolved_schema_version=%s AND enabled=1 AND deleted_at IS NULL',
                        (snapshot.version, fixed['id'], current_progress))
            if cur.rowcount != 1:
                raise ContractError('warehouse guarded fixed progress publish failed')
        guard(cur)
    return snapshot.version
