"""Fixed A/V/C INPUT CONTENT candidate; not an authenticated InputAuthority.

No readiness table, approval boolean, Cloud wiring or physical Delta write.
Validation does not prove schema-hour coverage, publisher freeze, baseline,
permissions or remote publication. An independently deployed authority must
establish those and publish immutable inputs before a real run can be enabled.
"""
from copy import deepcopy
from hashlib import sha256
from .contracts import ContractError, ident, table, compare_position, strict_json, dtype, position
from .remote_jobs import canonical
from .schema_evolve import Snapshot, source_identity, desired_columns
from .schema_ingestion import valid_snapshot

FORMAT = 'cdc.fixed_schema_candidate.v1'
SOURCE_FIELDS = ('instance_name','database_name','table_name','version','evolved_version',
    'table_comment','primary_keys','columns_json','target_columns_json','evolved_table_comment',
    'evolved_primary_keys','evolved_columns_json','source_file','source_pos')
HISTORY_FIELDS = ('id','instance_name','database_name','table_name','table_comment','primary_keys',
    'columns_json','source_file','source_pos','ddl_type','ddl_sql')


def document(raw):
    if not isinstance(raw,bytes) or not raw or len(raw)>8*1024*1024:
        raise ContractError('bounded canonical fixed schema input bytes required')
    value=strict_json(raw)
    if not isinstance(value,dict) or canonical(value).encode('utf-8')!=raw:
        raise ContractError('canonical fixed schema input object required')
    return value


def configured_tables(config_bytes, target_tables):
    """Minimal source/target mapping validation; not complete business config approval."""
    config=document(config_bytes)
    for field in ('instance','database'):
        ident(config.get(field))
    rows=config.get('tables')
    if not isinstance(rows,list) or not rows:
        raise ContractError('nonempty explicit source/target table mappings required')
    entries={};targets=[]
    for row in rows:
        if not isinstance(row,dict):raise ContractError('source/target mapping object required')
        name=row.get('source_table');ident(name)
        if name.lower() in {n.lower() for n in entries}:
            raise ContractError('unique source table mapping required')
        for field in ('ods_table','dwd_table'):
            value=row.get(field)
            if not isinstance(value,str):raise ContractError('explicit UC target required')
            table(value);targets.append(value)
        if not isinstance(row.get('type_overrides',{}),dict):
            raise ContractError('reviewed type overrides must be an object')
        entries[name]=row
    if len({n.lower() for n in targets})!=len(targets):
        raise ContractError('distinct ODS/binlog and warehouse physical targets required')
    if not isinstance(target_tables,tuple) or sorted(targets)!=sorted(target_tables):
        raise ContractError('configured physical targets differ from fixed runtime')
    return config,entries


def normalized_snapshot(value, key, overrides):
    if not isinstance(value,dict) or set(value)!={'source','history'}:
        raise ContractError('fixed source and pending history input required')
    source=value['source'];history=value['history']
    if not isinstance(source,dict) or set(source)!=set(SOURCE_FIELDS):
        raise ContractError('exact projected source snapshot fields required')
    if not isinstance(history,list):raise ContractError('pending history array required')
    for event in history:
        if not isinstance(event,dict) or set(event)!=set(HISTORY_FIELDS):
            raise ContractError('exact projected pending history fields required')
    snapshot=Snapshot(source,tuple(history))
    if snapshot.key!=key:raise ContractError('fixed schema source differs from configured source')
    source=snapshot.source
    for field in ('table_comment','evolved_table_comment'):
        if source[field] is not None and not isinstance(source[field],str):
            raise ContractError('explicit schema comments must be text or NULL')
    compare_position((source['source_file'],source['source_pos']),
                     (source['source_file'],source['source_pos']))
    if source['version']==source['evolved_version'] and (
            source['primary_keys']!=source['evolved_primary_keys'] or
            source['columns_json']!=source['evolved_columns_json'] or
            (source['table_comment'] or '')!=(source['evolved_table_comment'] or '')):
        raise ContractError('equal version requires the complete fixed evolved snapshot')
    keys=source['primary_keys']
    if not keys:raise ContractError('nonempty source primary keys required')
    for name in keys:ident(name)
    if len({name.lower() for name in keys})!=len(keys):raise ContractError('unique source PK required')
    old=source['target_columns_json'] or [];names=set()
    for column in old:
        if not isinstance(column,dict):raise ContractError('verified target column object required')
        name=column.get('column_name');ident(name)
        if name.startswith('__') or name.lower() in names:
            raise ContractError('reserved/duplicate verified target column')
        names.add(name.lower())
        if not isinstance(column.get('target_type'),str):raise ContractError('verified target type text required')
        dtype(column['target_type'])
    if source['evolved_version']:
        if not source['evolved_columns_json'] or not source['target_columns_json'] or not source['evolved_primary_keys']:
            raise ContractError('consumed version requires complete prior verified snapshot')
        prior={};casing=set()
        for column in source['evolved_columns_json']:
            if not isinstance(column,dict):raise ContractError('prior source column object required')
            name=column.get('name');ident(name)
            if name.startswith('__') or name.lower() in casing:
                raise ContractError('prior source reserved/duplicate columns')
            if not any(isinstance(column.get(k),str) and column[k].strip() for k in ('typeName','typeExpression')):
                raise ContractError('prior source column type required')
            prior[name]=column;casing.add(name.lower())
        if not set(prior)<={column['column_name'] for column in old}:
            raise ContractError('prior verified target must retain every prior source column')
        prior_keys=source['evolved_primary_keys']
        for pk in prior_keys:ident(pk)
        if len({k.lower() for k in prior_keys})!=len(prior_keys) or not set(prior_keys)<=set(prior):
            raise ContractError('valid prior source primary keys required')
    elif any(source[field] not in (None,[]) for field in ('evolved_primary_keys','evolved_columns_json','target_columns_json')) or source['evolved_table_comment'] not in (None,''):
        raise ContractError('zero consumed version cannot declare prior verified columns/comment')
    ids=set()
    for event in snapshot.history:
        if source_identity(event)!=key:raise ContractError('fixed pending history source mismatch')
        event_id=event.get('id')
        if type(event_id) is not int or event_id<1 or event_id in ids:
            raise ContractError('unique positive pending history id required')
        ids.add(event_id)
        if not isinstance(event.get('ddl_sql'),str) or not valid_snapshot(event):
            raise ContractError('unsafe pending history requires controlled policy')
        if compare_position((event['source_file'],event['source_pos']),
                            (source['source_file'],source['source_pos']))>0:
            raise ContractError('pending history newer than fixed latest cannot be omitted')
        if event['table_comment'] is not None and not isinstance(event['table_comment'],str):
            raise ContractError('pending history comment must be text or NULL')
    coordinates=[(*position(event['source_file'],event['source_pos']),event['id']) for event in snapshot.history]
    if coordinates!=sorted(coordinates):raise ContractError('canonical pending history coordinate/id order required')
    desired_columns(snapshot,overrides)  # additive A/V/C union; not physical verification
    result=dict(source=source,history=list(snapshot.history))
    if result!=value:raise ContractError('fixed snapshot arrays must already be normalized JSON content')
    return result


def validate_schema_input(raw, *, request, config_bytes, readiness_bytes, metastore_id, target_tables):
    """Every first prepare and persisted resume must revalidate exact input bindings."""
    config,entries=configured_tables(config_bytes,target_tables)
    value=document(raw)
    fields={'format','request','config_sha256','readiness_sha256','metastore_id','target_tables','tables'}
    if set(value)!=fields or value['format']!=FORMAT:
        raise ContractError('exact fixed schema input format required; no self-approval flags')
    if (canonical(value['request'])!=canonical(request.__dict__) or
            value['config_sha256']!=sha256(config_bytes).hexdigest() or
            value['readiness_sha256']!=sha256(readiness_bytes).hexdigest() or
            value['metastore_id']!=metastore_id or value['target_tables']!=list(target_tables)):
        raise ContractError('schema input differs from fixed request/config/readiness/physical targets')
    rows=value['tables']
    if not isinstance(rows,list) or len(rows)!=len(entries):raise ContractError('every configured source requires one fixed schema')
    seen=set()
    for row in rows:
        if not isinstance(row,dict) or set(row)!={'source_table','ods_table','dwd_table','snapshot'}:
            raise ContractError('exact fixed table input fields required')
        name=row['source_table']
        if not isinstance(name,str) or name not in entries or name in seen:
            raise ContractError('unique configured source schema required')
        seen.add(name);entry=entries[name]
        if any(row[field]!=entry[field] for field in ('ods_table','dwd_table')):
            raise ContractError('fixed schema table physical mapping mismatch')
        normalized_snapshot(row['snapshot'],(config['instance'],config['database'],name),entry.get('type_overrides',{}))
    if [row['source_table'] for row in rows]!=list(entries):
        raise ContractError('fixed table input order must match configuration')
    return deepcopy(value)


def schema_input_bytes(*, request, config_bytes, readiness_bytes, metastore_id, target_tables, snapshots):
    """Project detached captured metadata to canonical content; NOT capture/publish.

    This builder performs no I/O and cannot establish coverage or authorization.
    No ignored extra columns/history fields are part of the frozen input format.
    """
    config,entries=configured_tables(config_bytes,target_tables)
    if not isinstance(snapshots,dict) or set(snapshots)!=set(entries):
        raise ContractError('one captured Snapshot for every configured source required')
    rows=[]
    for name,entry in entries.items():
        snapshot=snapshots[name]
        if not isinstance(snapshot,Snapshot):raise ContractError('typed captured Snapshot required')
        try:
            fixed=dict(source={k:snapshot.source[k] for k in SOURCE_FIELDS},
                       history=[{k:event[k] for k in HISTORY_FIELDS} for event in snapshot.history])
        except KeyError:raise ContractError('captured input projection fields missing') from None
        # DB history SELECT has no ORDER BY; content must not depend on cursor order.
        for event in fixed['history']:
            if type(event['id']) is not int or event['id']<1:
                raise ContractError('exact positive history id required before canonical sort')
            position(event['source_file'],event['source_pos'])
        fixed['history'].sort(key=lambda event:(*position(event['source_file'],event['source_pos']),event['id']))
        rows.append(dict(source_table=name,ods_table=entry['ods_table'],dwd_table=entry['dwd_table'],snapshot=fixed))
    value=dict(format=FORMAT,request=request.__dict__,config_sha256=sha256(config_bytes).hexdigest(),
        readiness_sha256=sha256(readiness_bytes).hexdigest(),metastore_id=metastore_id,
        target_tables=list(target_tables),tables=rows)
    raw=canonical(value).encode('utf-8')
    validate_schema_input(raw,request=request,config_bytes=config_bytes,readiness_bytes=readiness_bytes,
        metastore_id=metastore_id,target_tables=target_tables)
    return raw
