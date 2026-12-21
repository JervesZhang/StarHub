"""Generate explicit typed Parquet projections and deterministic managed-Delta SQL."""

from __future__ import annotations

import json

import re

from .contracts import ContractError, dtype, hour, ident, literal, table

from .schema_evolve import SYSTEM_COLUMNS, DWD_SYSTEM_COLUMNS



# Default physical types we can CAST without interpreting Debezium logical encodings.

SAFE_PHYSICAL = {'BOOLEAN', 'TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'FLOAT', 'DOUBLE', 'STRING', 'BINARY'}



def fields(data_type):

    if not isinstance(data_type, dict) or data_type.get('type') != 'struct':

        raise ContractError('expected a physical Parquet struct schema')

    result = {}

    for field in data_type['fields']:

        name = field['name']

        ident(name)

        if name.lower() in {k.lower() for k in result}:

            raise ContractError('case-insensitive duplicate physical field')

        result[name] = field['type']

    return result



def physical_type(value):

    if not isinstance(value, str):

        raise ContractError('complex/logical physical type requires explicit projection')

    aliases = {'long': 'BIGINT', 'integer': 'INT', 'short': 'SMALLINT', 'byte': 'TINYINT'}

    return dtype(aliases.get(value, value.upper()))



def validate_expression(value):

    """Explicit reviewed configuration is trusted SQL, not a source-event SQL string."""

    if not isinstance(value, str) or not value.strip() or any(x in value for x in (';', '--', '/*', '*/')):

        raise ContractError('projection must be one reviewed SQL expression')

    return value



def parquet_select(uri, schema, columns, hour_key, revision, config):

    hour(hour_key)

    if type(revision) is not int or revision < 1 or type(config.get('source_epoch')) is not int or config['source_epoch'] < 1:

        raise ContractError('explicit positive source_epoch and revision required')

    if not uri.startswith('s3://') or not uri.endswith('.parquet') or any(c in uri for c in '*?[]{}'):

        raise ContractError('only literal Parquet object URI accepted; no glob/control-file read')

    top = fields(schema)

    for n in ('op', 'source'):

        if n not in top:

            raise ContractError(f'missing envelope field: {n}')

    source = fields(top['source'])

    for n in ('file', 'pos', 'ts_ms', 'name', 'db', 'table'):

        if n not in source:

            raise ContractError(f'missing source.{n}')

    if physical_type(top['op']) != 'STRING':

        raise ContractError('CDC op physical type must be STRING')

    for field in ('file', 'name', 'db', 'table'):

        if physical_type(source[field]) != 'STRING':

            raise ContractError(f'source.{field} physical type must be STRING')

    for field in ('pos', 'ts_ms', *(['row'] if 'row' in source else [])):

        if physical_type(source[field]) not in ('TINYINT', 'SMALLINT', 'INT', 'BIGINT'):

            raise ContractError(f'source.{field} physical type must be integral; no lossy coordinate cast')

    identities = [('name', 'expected_source_name'), ('db', 'expected_database'), ('table', 'expected_table')]

    for _, setting in identities:

        if not isinstance(config.get(setting), str) or not config[setting]:

            raise ContractError('expected business source identity must be supplied by fixed routing config')

    identity_condition = ' AND '.join(f'p.source.{field}={literal(config[setting])}' for field, setting in identities)

    identity_op = f"CASE WHEN {identity_condition} THEN CAST(p.op AS STRING) ELSE CAST(raise_error('source identity mismatch') AS STRING) END"

    side_fields = {side: fields(top[side]) if side in top and isinstance(top[side], dict) else {} for side in ('before', 'after')}

    if not any(side_fields.values()):

        raise ContractError('no physical before/after schema')

    known = {c['column_name'] for c in columns}

    if any(set(found) - known for found in side_fields.values()):

        raise ContractError('physical Parquet contains unverified business columns; schema ingestion/evolve must catch up')

    if config.get('homogeneous_event_schema_confirmed') is not True:

        raise ContractError('per-file physical schema must prove event field presence; BACKWARD projection may fabricate NULLs')

    projections = config.get('column_expressions', {})

    result = []

    for col in columns:

        name, target_type = col['column_name'], dtype(col['target_type'])

        sides = {}

        for side in ('before', 'after'):

            ref = f'p.{ident(side)}.{ident(name)}'

            if name not in side_fields[side]:

                sides[side] = f'CAST(NULL AS {target_type})'

                continue

            physical = physical_type(side_fields[side][name])

            if name in projections:

                expression = validate_expression(projections[name]).replace('{value}', ref)

            else:

                if physical not in SAFE_PHYSICAL or target_type not in SAFE_PHYSICAL:

                    raise ContractError(f'{name}: logical/decimal type requires explicit reviewed projection')

                if physical != target_type and not (physical in ('TINYINT', 'SMALLINT', 'INT') and target_type == 'BIGINT'):

                    raise ContractError(f'{name}: unsafe physical cast {physical} -> {target_type}')

                expression = ref

            sides[side] = f'CAST(({expression}) AS {target_type})'

        # Selecting the row image preserves UPDATE-to-NULL; never coalesce(after.col,before.col).

        result.append(f"CASE WHEN p.op='d' THEN {sides['before']} ELSE {sides['after']} END AS {ident(name)}")

    def present(side):

        names = sorted(side_fields[side])

        return 'array(' + ','.join(literal(n) for n in names) + ')' if names else 'CAST(array() AS ARRAY<STRING>)'

    row = config.get('source_row_expression', 'p.source.row' if 'row' in source else 'CAST(0 AS BIGINT)')

    row = validate_expression(row)

    prefix = config.get('source_binlog_prefix')

    if not prefix or not re.fullmatch(r'[A-Za-z0-9_.-]+', prefix):

        raise ContractError('explicit safe binlog lineage prefix required')

    pattern = '^' + re.escape(prefix) + '[0-9]+$'

    file_number = (f'CASE WHEN p.source.file RLIKE {literal(pattern)} '

                   "THEN CAST(regexp_extract(p.source.file,'([0-9]+)$',1) AS BIGINT) "

                   "ELSE CAST(raise_error('source binlog lineage mismatch') AS BIGINT) END")

    payload_fields = ','.join(literal(n) + ',p.' + ident(n) for n in sorted(top))
    presence = f"CASE WHEN p.op='d' THEN {present('before')} ELSE {present('after')} END"
    # Missing fields and explicit NULL have different carry-forward semantics.
    # Include detached physical shape/presence and pin nested NULL serialization;
    # never include Landing hour/revision/URI in an event-content fingerprint.
    shape = literal(json.dumps(schema, sort_keys=True, separators=(',', ':'), ensure_ascii=False))
    fingerprint = (f"sha2(to_json(named_struct('payload',named_struct({payload_fields}),"
                   f"'physical_schema',{shape},'present_columns',{presence}),"
                   "map('ignoreNullFields','false')),256)")

    metadata = [literal(hour_key), str(revision), str(config['source_epoch']),

                file_number, 'CAST(p.source.pos AS BIGINT)',

                f'CAST(({row}) AS BIGINT)', identity_op, 'CAST(p.source.ts_ms AS BIGINT)',

                fingerprint, literal(uri),

                presence]

    result += [f'{expression} AS {ident(name)}' for expression, (name, _) in zip(metadata, SYSTEM_COLUMNS)]

    # No inferred merged schema. DESCRIBE exact file first; then schema is passed explicitly.

    physical_schema = ','.join(ident(f['name']) + ' ' + spark_ddl(f['type']) for f in schema['fields'])

    return 'SELECT\n  ' + ',\n  '.join(result) + f'\nFROM read_files({literal(uri)}, format=>\'parquet\', schema=>{literal(physical_schema)}, mode=>\'FAILFAST\') AS p'



def spark_ddl(data_type):

    if isinstance(data_type, str):

        return physical_type(data_type)

    if data_type.get('type') == 'struct':

        return 'STRUCT<' + ','.join(ident(f['name']) + ':' + spark_ddl(f['type']) for f in data_type['fields']) + '>'

    if data_type.get('type') == 'array':

        return 'ARRAY<' + spark_ddl(data_type['elementType']) + '>'

    if data_type.get('type') == 'map':

        return 'MAP<' + spark_ddl(data_type['keyType']) + ',' + spark_ddl(data_type['valueType']) + '>'

    raise ContractError('unsupported physical schema')



def empty_select(columns, system=SYSTEM_COLUMNS):

    pairs = [(c['column_name'], dtype(c['target_type'])) for c in columns] + system

    return 'SELECT ' + ','.join(f'CAST(NULL AS {typ}) AS {ident(name)}' for name, typ in pairs) + ' WHERE false'



def ods_hour_sql(fqn, selects, columns, hour_key):

    # No column list: supported with REPLACE WHERE on 12.2+, list requires newer DBR.

    # Query MUST be reordered to actual target physical order by the worker.

    query = '\nUNION ALL\n'.join(selects) if selects else empty_select(columns)

    return f'INSERT INTO {table(fqn)} REPLACE WHERE {ident("__landing_hour")}={literal(hour(hour_key))}\n{query}'



def dwd_current_select(ods_fqn, columns, primary_keys):

    names = [c['column_name'] for c in columns]

    if not primary_keys or len(set(primary_keys)) != len(primary_keys) or not set(primary_keys) <= set(names):

        raise ContractError('cur needs a verified nonempty primary key')

    pk = ','.join(ident(n) for n in primary_keys)

    order_names = ['__source_epoch', '__source_file_number', '__source_pos', '__source_row']

    order = ','.join(ident(n) for n in order_names)

    # Each source epoch is an independent baseline, including first DELETE.
    # Reset generation/carry at epoch and CREATE/READ; never inherit values
    # from an older epoch. Same-epoch tombstones may retain missing fields.

    win = f'PARTITION BY {pk},__source_epoch ORDER BY {order} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW'

    normalized = f'SELECT *,sum(CASE WHEN __cdc_op IN (\'c\',\'r\') THEN 1 ELSE 0 END) OVER ({win}) AS __generation FROM deduplicated'

    carry_win = f'PARTITION BY {pk},__source_epoch,__generation ORDER BY {order} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW'

    business = []

    for name in names:

        business.append(f'(last_value(CASE WHEN array_contains(__present_columns,{literal(name)}) '

                        f'THEN named_struct(\'value\',{ident(name)}) END,true) OVER ({carry_win})).value AS {ident(name)}')

    technical = [ident(n) for n, _ in DWD_SYSTEM_COLUMNS if n != '__is_deleted']

    select = ',\n'.join(business + technical + ["(__cdc_op='d') AS __is_deleted", f'row_number() OVER (PARTITION BY {pk} ORDER BY '

                                           + ','.join(ident(n) + ' DESC' for n in order_names) + ') AS __latest'])

    # Same coordinate/payload repeated in another Landing hour can be deterministically deduplicated.

    final = ','.join(ident(n) for n in names + [n for n, _ in DWD_SYSTEM_COLUMNS])

    return (f'WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY {pk},{order} ORDER BY __landing_hour DESC,'

            '__landing_revision DESC,__input_file DESC) AS __duplicate FROM ' + table(ods_fqn) + '),\n'

            'deduplicated AS (SELECT * FROM ranked WHERE __duplicate=1),\n'

            f'normalized AS ({normalized}),\ncarried AS (SELECT {select} FROM normalized)\n'

            f'SELECT {final} FROM carried WHERE __latest=1')



def dwd_current_sql(dwd_fqn, query, complete_history):

    if complete_history is not True:

        raise ContractError('full cur rebuild requires certified complete ODS history from baseline; no retention gaps')

    return f'INSERT INTO {table(dwd_fqn)} REPLACE WHERE true\n{query}'



def event_validation_queries(query, keys):
    """Read-only preflight: snapshots share coordinates, streams need row order.

    Snapshot replay conflicts are per PK+coordinate. Non-snapshot coordinates
    must identify one event globally, including PK-changing updates. Callers must
    validate the COMPLETE history before a warehouse rebuild, not only one hour.
    """
    if not isinstance(keys, list) or not keys or any(not isinstance(k, str) for k in keys):
        raise ContractError('nonempty primary keys required for event preflight')
    if len({k.lower() for k in keys}) != len(keys):
        raise ContractError('duplicate primary keys in event preflight')
    pk = ','.join(ident(k) for k in keys)
    invalid = ' OR '.join(ident(k) + ' IS NULL' for k in keys)
    invalid += " OR __cdc_op IS NULL OR __cdc_op NOT IN ('c','u','d','r')"
    for name in ('__source_file_number', '__source_pos', '__source_row', '__source_epoch', '__cdc_ts_ms', '__payload_hash'):
        invalid += f' OR {ident(name)} IS NULL'
    invalid += ' OR __source_epoch<1'
    for name in ('__source_file_number', '__source_pos', '__source_row', '__cdc_ts_ms'):
        invalid += f' OR {ident(name)}<0'
    coords = '__source_epoch,__source_file_number,__source_pos,__source_row'
    conflicts = ('SELECT 1 FROM (' + query + ') AS scoped_events GROUP BY ' + pk + ',' + coords
                 + " HAVING count(DISTINCT __payload_hash)>1 UNION ALL SELECT 1 FROM (" + query + ") AS scoped_stream WHERE __cdc_op<>'r' GROUP BY "
                 + coords + ' HAVING count(DISTINCT __payload_hash)>1')
    return ('SELECT 1 FROM (' + query + ') AS events WHERE ' + invalid, conflicts)


def warehouse_lifecycle_query(query, keys):
    """Read-only COMPLETE-history baseline/lifecycle guard, not authority.

    A source epoch is an explicit baseline lineage. Its first event per key may
    be CREATE/READ or a DELETE tombstone, never UPDATE. After a DELETE, an UPDATE
    needs a new CREATE/READ; otherwise carry-forward would silently resurrect
    values from a deleted row. Run event_validation_queries first: conflicting
    coordinates cannot be repaired by picking the latest Landing replay.
    """
    if not isinstance(keys, list) or not keys or any(not isinstance(k, str) for k in keys):
        raise ContractError('nonempty primary keys required for lifecycle preflight')
    if len({k.lower() for k in keys}) != len(keys):
        raise ContractError('duplicate primary keys in lifecycle preflight')
    pk = ','.join(ident(k) for k in keys)
    order = '__source_epoch,__source_file_number,__source_pos,__source_row'
    ranked = (f'SELECT *,row_number() OVER (PARTITION BY {pk},{order} '
              'ORDER BY __landing_hour DESC,__landing_revision DESC,__input_file DESC) '
              'AS __duplicate FROM (' + query + ') AS history_events')
    window = f'PARTITION BY {pk},__source_epoch ORDER BY {order}'
    lifecycle = (f'SELECT __cdc_op,row_number() OVER ({window}) AS __epoch_first,'
                 f'lag(__cdc_op) OVER ({window}) AS __previous_op '
                 'FROM (' + ranked + ') AS ranked_history WHERE __duplicate=1')
    return ('SELECT 1 FROM (' + lifecycle + ') AS lifecycle_history '
            "WHERE __cdc_op='u' AND (__epoch_first=1 OR __previous_op='d')")
