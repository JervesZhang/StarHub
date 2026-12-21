"""Latest-snapshot Delta additive evolution; publish only a fixed, verified version.



Run via ``python -m overseas_cdc.worker --stage schema_evolve --config ... --hour ...``.

No MySQL source DDL is replayed. Automatic type widening is deliberately disabled.

"""

from __future__ import annotations

from dataclasses import dataclass

import re

from .contracts import ContractError, compare_position, decoded, dtype, ident, json_text, literal, table, transaction

from .contracts import position, strict_json

from .schema_ingestion import KEY_WHERE, same_snapshot, valid_snapshot, valid_columns



SYSTEM_COLUMNS = [

    ('__landing_hour', 'STRING'), ('__landing_revision', 'BIGINT'), ('__source_epoch', 'BIGINT'),

    ('__source_file_number', 'BIGINT'), ('__source_pos', 'BIGINT'), ('__source_row', 'BIGINT'),

    ('__cdc_op', 'STRING'), ('__cdc_ts_ms', 'BIGINT'), ('__payload_hash', 'STRING'),

    ('__input_file', 'STRING'), ('__present_columns', 'ARRAY<STRING>'),

]

DWD_SYSTEM_COLUMNS = [(n, t) for n, t in SYSTEM_COLUMNS if n not in ('__present_columns',)] + [('__is_deleted', 'BOOLEAN')]



def source_identity(row):
    if not isinstance(row,dict):raise ContractError('schema row object required')
    try:key=tuple(row[k] for k in ('instance_name','database_name','table_name'))
    except KeyError:raise ContractError('schema identity fields missing') from None
    for value in key:ident(value)
    return key


def schema_row(row,history=False):
    """Detached content validation only; not schema coverage/authentication proof."""
    from copy import deepcopy
    result=deepcopy(row)
    source_identity(result)
    required=('primary_keys','columns_json') if history else ('primary_keys','columns_json','target_columns_json','evolved_primary_keys','evolved_columns_json')
    for field in required:
        if field not in result:raise ContractError('fixed schema fields missing')
        try:
            value=result[field]
            result[field]=strict_json(value) if isinstance(value,(str,bytes)) else decoded(value)
        except (ValueError,TypeError,UnicodeError):
            raise ContractError('invalid encoded schema array field') from None
        optional=field in ('target_columns_json','evolved_primary_keys','evolved_columns_json')
        if not isinstance(result[field],list) and not (optional and result[field] is None):
            raise ContractError('schema array fields must be arrays or explicit optional NULL')
    if not result['columns_json']:raise ContractError('nonempty source columns required')
    if not history:
        version=result.get('version');evolved=result.get('evolved_version')
        if type(version) is not int or version<1 or type(evolved) is not int or not 0<=evolved<=version:
            raise ContractError('exact positive schema version and bounded evolved_version required')
    return result


def converged_schema(row, key):
    """Validate detached published metadata content, not physical/coverage proof.

    Retained target columns may be a superset of the live source. A version
    equality alone must not authorize loading or publishing warehouse progress.
    Reviewed target-type overrides are preserved, not silently recomputed here.
    """
    if not isinstance(key, tuple) or len(key) != 3:
        raise ContractError('exact source identity tuple required')
    for value in key:
        ident(value)
    fixed = schema_row(row)
    if source_identity(fixed) != key:
        raise ContractError('published schema source identity mismatch')
    if fixed['evolved_version'] != fixed['version']:
        raise ContractError('schema not initialized/converged')
    for field in ('table_comment', 'evolved_table_comment'):
        if field not in fixed or not (fixed[field] is None or isinstance(fixed[field], str)):
            raise ContractError('explicit source/evolved table comments required')
    if ((fixed['table_comment'] or '') != (fixed['evolved_table_comment'] or '') or
            fixed['primary_keys'] != fixed['evolved_primary_keys'] or
            fixed['columns_json'] != fixed['evolved_columns_json']):
        raise ContractError('equal version does not verify the current full schema snapshot')
    if not valid_columns(fixed['columns_json']):
        raise ContractError('invalid published source column shape')
    names = set(); casing = set()
    for column in fixed['columns_json']:
        if not isinstance(column, dict):
            raise ContractError('source column object required')
        name = column.get('name'); ident(name)
        if name.startswith('__') or name.lower() in casing:
            raise ContractError('reserved/duplicate/case-alias source columns')
        if not any(isinstance(column.get(k), str) and column[k].strip()
                   for k in ('typeName', 'typeExpression')):
            raise ContractError('source column type required')
        names.add(name); casing.add(name.lower())
    keys = fixed['primary_keys']
    if not keys:
        raise ContractError('nonempty source primary keys required')
    for name in keys:
        ident(name)
    if len({name.lower() for name in keys}) != len(keys) or not set(keys) <= names:
        raise ContractError('unique primary keys must belong to the current source')
    columns = fixed['target_columns_json']
    if not columns:
        raise ContractError('nonempty verified target columns required')
    targets = set(); casing = set()
    for column in columns:
        if not isinstance(column, dict):
            raise ContractError('verified target column object required')
        name = column.get('column_name'); ident(name)
        if name.startswith('__') or name.lower() in casing:
            raise ContractError('reserved/duplicate/case-alias verified target columns')
        target_type = column.get('target_type')
        if not isinstance(target_type, str):
            raise ContractError('verified target type text required')
        dtype(target_type)
        targets.add(name); casing.add(name.lower())
    if not names <= targets:
        raise ContractError('verified target superset must cover every live source column')
    if any(name.lower() in casing and name not in targets for name in names):
        raise ContractError('case-only source/target rename requires controlled migration')
    return fixed


@dataclass(frozen=True)
class Snapshot:
    source: dict
    history: tuple

    def __post_init__(self):
        source=schema_row(self.source)
        if not isinstance(self.history,tuple):raise ContractError('fixed history tuple required')
        history=tuple(schema_row(e,history=True) for e in self.history)
        if any(source_identity(e)!=source_identity(source) for e in history):
            raise ContractError('fixed pending history belongs to different source')
        object.__setattr__(self,'source',source)
        object.__setattr__(self,'history',history)

    @property
    def version(self):return self.source['version']

    @property
    def key(self):return source_identity(self.source)


def capture(connection,key):
    if not isinstance(key,tuple) or len(key)!=3:raise ContractError('exact source key tuple required')
    for value in key:ident(value)
    with transaction(connection),connection.cursor() as cur:
        cur.execute('SELECT * FROM cdc_schema_latest WHERE '+KEY_WHERE+' FOR UPDATE',key)
        row=cur.fetchone()
        if row is None:raise ContractError('no baseline schema metadata; empty schema hour cannot initialize a table')
        row=schema_row(row)
        if source_identity(row)!=key:raise ContractError('captured latest source identity mismatch')
        compare_position((row['source_file'],row['source_pos']),(row['source_file'],row['source_pos']))
        cur.execute('SELECT * FROM cdc_schema_history WHERE '+KEY_WHERE+
                    ' AND (schema_evolved=0 OR comment_synced=0)',key)
        eligible=[];ids=set()
        for original in cur.fetchall():
            event=schema_row(original,history=True)
            if source_identity(event)!=key:raise ContractError('pending history source identity mismatch')
            event_id=event.get('id')
            if type(event_id) is not int or event_id<1 or event_id in ids:
                raise ContractError('unique positive exact pending history id required')
            ids.add(event_id)
            if not valid_snapshot(event):raise ContractError('pending unsafe schema event requires explicit policy resolution')
            if compare_position((event['source_file'],event['source_pos']),(row['source_file'],row['source_pos']))>0:
                raise ContractError('pending history ahead of fixed latest; no incomplete capture or write')
            eligible.append(event)
        return Snapshot(row,tuple(eligible))


def mysql_type(column, overrides):

    name = column['name']

    if name in overrides:

        return dtype(overrides[name])

    source = (column.get('typeExpression') or column.get('typeName') or '').upper().strip()

    base = source.split('(')[0].strip()

    if 'UNSIGNED' in source or 'ZEROFILL' in source:

        raise ContractError('unsigned/zerofill mapping requires explicit reviewed type override')

    if base in ('TINYINT', 'SMALLINT', 'INT', 'INTEGER', 'BIGINT'):

        # Integer parentheses are display width, not storage precision. Parse
        # the complete supported declaration; never discard suffix attributes.
        if not re.fullmatch(r'(?:TINYINT|SMALLINT|INT|INTEGER|BIGINT)(?:\s*\(\s*[0-9]+\s*\))?', source):
            raise ContractError('unsupported integer declaration requires reviewed type override')
        return dtype(base)

    if base in ('FLOAT', 'DOUBLE', 'BOOLEAN'):

        # MySQL FLOAT(p) can be DOUBLE storage (p=24..53). Precision/scale
        # variants need explicit policy plus real Parquet/Delta verification;
        # mapping their base alone silently changes the source type meaning.
        if source != base:
            raise ContractError('parameterized numeric declaration requires reviewed type override')
        return dtype(base)

    if source == 'DATE':

        return 'DATE'

    if base in ('VARCHAR', 'CHAR', 'TEXT', 'TINYTEXT', 'MEDIUMTEXT', 'LONGTEXT', 'JSON', 'ENUM', 'SET'):

        return 'STRING'

    if base in ('BINARY', 'VARBINARY', 'BLOB', 'TINYBLOB', 'MEDIUMBLOB', 'LONGBLOB'):

        return 'BINARY'

    if base in ('DECIMAL', 'NUMERIC'):

        # Parse the entire declaration. Extracting digits silently turns a
        # negative precision/scale positive and permits suffixes or malformed
        # declarations to be replaced by unrelated length/scale metadata.
        match = re.fullmatch(r'(?:DECIMAL|NUMERIC)\s*\(\s*([0-9]+)\s*(?:,\s*([0-9]+)\s*)?\)', source)
        if match:
            precision = int(match.group(1))
            scale = int(match.group(2)) if match.group(2) is not None else 0
        elif source in ('DECIMAL', 'NUMERIC'):
            precision, scale = column.get('length'), column.get('scale')
            if type(precision) is not int or type(scale) is not int:
                raise ContractError('bare decimal requires exact precision/scale metadata')
        else:
            raise ContractError('malformed decimal expression; no metadata fallback')
        return dtype(f'DECIMAL({precision},{scale})')

    raise ContractError(f'{name}: unsupported / temporal logical type requires type override AND projection: {source}')



def desired_columns(snapshot, overrides):
    """Verified superset of A and captured pending histories C, never only final A.

    A column added then removed before the hourly run is still required to read
    that hour's Parquet. Do not publish C as covered until this union is verified.
    Semantic type/PK changes across C remain controlled migration blockers.
    """
    source = snapshot.source
    if not valid_columns(source.get('columns_json')):
        raise ContractError('invalid current source column shape')
    prior = source.get('evolved_columns_json')
    if prior and not valid_columns(prior):
        raise ContractError('invalid prior source column shape')
    if any(not valid_columns(event.get('columns_json')) for event in snapshot.history):
        raise ContractError('invalid pending history column shape')
    old_columns = source.get('target_columns_json') or []
    old = {c['column_name']: c for c in old_columns}
    if len(old) != len(old_columns) or len({n.lower() for n in old}) != len(old):
        raise ContractError('duplicate verified target columns')
    previous_source=source.get('evolved_columns_json') or []
    if any(not isinstance(c,dict) for c in previous_source):raise ContractError('invalid evolved source column')
    for c in previous_source:ident(c.get('name'))
    old_source = {c['name']: c for c in previous_source}
    if len(old_source)!=len(previous_source) or len({n.lower() for n in old_source})!=len(old_source):
        raise ContractError('duplicate/case-alias evolved source columns hide type history')
    if source['evolved_version'] and source['primary_keys'] != source['evolved_primary_keys']:
        raise ContractError('primary-key semantic change requires controlled migration')
    keys = source['primary_keys']
    if not isinstance(keys, list) or not keys:
        raise ContractError('nonempty source primary keys required')
    for name in keys:
        ident(name)
    if len({name.lower() for name in keys}) != len(keys):
        raise ContractError('unique source primary keys required')
    signatures = {}
    for name, previous in old_source.items():
        signatures[name] = tuple(previous.get(k) for k in ('typeName', 'typeExpression', 'length', 'scale'))
    desired = {}
    casing = {n.lower(): n for n in old}
    # Stable ordering for captured C, then A wins comments for columns still live.
    histories = sorted(snapshot.history, key=lambda e: (*position(e['source_file'], e['source_pos'])[1:], e.get('id', 0)))
    for event in [*histories, source]:
        if event.get('primary_keys') != keys:
            raise ContractError('pending-history primary-key change requires controlled migration')
        seen = set()
        event_columns = event.get('columns_json')
        if not isinstance(event_columns, list) or not event_columns:
            raise ContractError('empty/invalid source columns')
        # Each full A/C snapshot must cover its declared PK, not just final A
        # or the retained Delta superset. Invalid history stays audit-only and
        # cannot be marked covered by direct evolution/publication callers.
        if not set(keys) <= {column['name'] for column in event_columns}:
            raise ContractError('primary key missing from current/pending source columns')
        for column in event_columns:
            if not isinstance(column, dict):
                raise ContractError('invalid source column object')
            name = column.get('name')
            ident(name)
            if name.startswith('__') or name.lower() in seen:
                raise ContractError('reserved / duplicate business column')
            seen.add(name.lower())
            if name.lower() in casing and casing[name.lower()] != name:
                raise ContractError('case-only column rename requires controlled migration')
            casing[name.lower()] = name
            signature = tuple(column.get(k) for k in ('typeName', 'typeExpression', 'length', 'scale'))
            if name in signatures and signatures[name] != signature:
                raise ContractError('source type change requires reviewed migration; no automatic widening or reinterpretation')
            signatures[name] = signature
            target_type = mysql_type(column, overrides)
            if name in old and dtype(old[name]['target_type']) != target_type:
                raise ContractError('existing target type change requires explicit migration')
            desired[name] = dict(column_name=name, target_type=target_type,
                                 source_type=column.get('typeName') or column.get('typeExpression'),
                                 column_comment=column.get('comment') or '')
    if not set(keys) <= {c['name'] for c in source['columns_json']}:
        raise ContractError('primary key missing from current source columns')
    merged = [desired.get(c['column_name'], c) for c in old_columns]
    merged.extend(c for name, c in desired.items() if name not in old)
    return merged


def reconcile_contract(fqn, columns, system_columns, table_comment):
    """Detached complete DDL input preflight; no authorization or physical I/O."""
    from copy import deepcopy
    if not isinstance(fqn,str):raise ContractError('explicit UC target required')
    target=table(fqn)
    if table_comment is not None and not isinstance(table_comment,str):
        raise ContractError('table comment must be text or NULL')
    if not isinstance(columns,list) or not columns:raise ContractError('nonempty desired columns required')
    fixed=deepcopy(columns);seen=set()
    for column in fixed:
        if not isinstance(column,dict) or not {'column_name','target_type','column_comment'}<=set(column):
            raise ContractError('complete desired column content required')
        name=column['column_name'];ident(name)
        if name.startswith('__') or name.lower() in seen:raise ContractError('reserved/duplicate/case-alias desired column')
        seen.add(name.lower())
        if not isinstance(column['target_type'],str):raise ContractError('explicit desired type required')
        column['target_type']=dtype(column['target_type'])
        comment=column['column_comment']
        if comment is not None and not isinstance(comment,str):raise ContractError('column comment must be text or NULL')
        column['column_comment']=comment or ''
    if not isinstance(system_columns,(list,tuple)) or not system_columns:
        raise ContractError('explicit fixed system columns required')
    system=[]
    for item in system_columns:
        if not isinstance(item,(list,tuple)) or len(item)!=2:raise ContractError('system column pair required')
        name,typ=item;ident(name)
        if not name.startswith('__') or name.lower() in seen:raise ContractError('invalid/colliding system column')
        seen.add(name.lower())
        if not isinstance(typ,str):raise ContractError('explicit system type required')
        typ=re.sub(r'\s+','',typ.upper())
        if typ!='ARRAY<STRING>':typ=dtype(typ)
        system.append((name,typ))
    if set(system) not in (set(SYSTEM_COLUMNS),set(DWD_SYSTEM_COLUMNS)):
        raise ContractError('only the two fixed ODS system contracts are supported')
    return target,fixed,system,table_comment or ''


def physical_columns_content(observed):
    """Unique exact physical column identities before dict construction/DDL."""
    if not isinstance(observed,(tuple,list)) or len(observed)!=2:
        raise ContractError('complete physical description required')
    info,rows=observed
    if not isinstance(info,dict) or 'comment' not in info or (info['comment'] is not None and not isinstance(info['comment'],str)):
        raise ContractError('physical table comment must be explicit text or NULL')
    if not isinstance(rows,list) or not rows:raise ContractError('nonempty physical columns required')
    seen=set()
    for col in rows:
        if not isinstance(col,dict) or not {'column_name','full_data_type','comment'}<=set(col):
            raise ContractError('complete physical column content required')
        name=col['column_name'];ident(name)
        if name.lower() in seen:raise ContractError('duplicate/case-alias physical column')
        seen.add(name.lower())
        if not isinstance(col['full_data_type'],str) or not col['full_data_type'].strip():
            raise ContractError('explicit physical type required')
        if col['comment'] is not None and not isinstance(col['comment'],str):
            raise ContractError('physical column comment must be text or NULL')
    return info,rows


class DeltaTarget:

    def __init__(self, cursor):

        self.cursor = cursor



    def query(self, sql):

        self.cursor.execute(sql)

        columns = [c[0].lower() for c in self.cursor.description]

        return [dict(zip(columns, row)) for row in self.cursor.fetchall()]



    def execute(self, sql):

        self.cursor.execute(sql)



    def describe(self, fqn):

        catalog, schema, name = fqn.split('.')

        info = self.query(f'SELECT table_type,data_source_format,comment FROM {ident(catalog)}.information_schema.tables '

                          f'WHERE table_schema={literal(schema)} AND table_name={literal(name)}')

        if not info:

            return None

        if len(info) != 1 or info[0]['table_type'].upper() != 'MANAGED' or info[0]['data_source_format'].upper() != 'DELTA':

            raise ContractError('target must be an existing Unity Catalog Delta MANAGED table')

        cols = self.query(f'SELECT column_name,full_data_type,comment FROM {ident(catalog)}.information_schema.columns '

                          f'WHERE table_schema={literal(schema)} AND table_name={literal(name)} ORDER BY ordinal_position')

        return info[0], cols



    def preflight(self, fqn, columns, system_columns=SYSTEM_COLUMNS, table_comment=''):
        """Read-only compatibility check; missing table/columns are allowed.

        Observations are detached content, NOT an atomic fence or permission.
        The batch caller must hold trusted ownership across DDL/publication.
        """
        from copy import deepcopy
        _, columns, systems, _ = reconcile_contract(fqn, columns, system_columns, table_comment)
        expected = {c['column_name']: c['target_type'] for c in columns} | dict(systems)
        existing = deepcopy(self.describe(fqn))
        if existing is None:
            return None
        info, physical = physical_columns_content(existing)
        by_name = {c['column_name']: c for c in physical}
        if set(by_name) - set(expected):
            raise ContractError('unregistered target columns; explicit adoption/reverification required')
        for name, col in by_name.items():
            actual = re.sub(r'\s+', '', col['full_data_type'].upper())
            if actual != expected[name]:
                raise ContractError(f'{name}: physical type mismatch {actual} != {expected[name]}; no automatic widening')
        return info, physical

    def verify(self, fqn, columns, system_columns=SYSTEM_COLUMNS, table_comment=''):
        """Fresh full set/type/comment observation; no DDL or metadata writes."""
        _, columns, systems, table_comment = reconcile_contract(fqn, columns, system_columns, table_comment)
        expected = {c['column_name']: c['target_type'] for c in columns} | dict(systems)
        checked = self.preflight(fqn, columns, systems, table_comment)
        if checked is None:
            raise ContractError('final target is not visible')
        info, physical = checked
        if (info['comment'] or '') != table_comment:
            raise ContractError('table comment verification failed')
        if {c['column_name'] for c in physical} != set(expected):
            raise ContractError('target missing/unregistered expected columns')
        expected_cols = {c['column_name']: c for c in columns}
        verified = []
        for col in physical:
            name = col['column_name']
            if name in expected_cols:
                exp = expected_cols[name]
                if (col['comment'] or '') != exp['column_comment']:
                    raise ContractError('column comment verification failed')
                verified.append(dict(exp, target_type=expected[name], column_comment=col['comment'] or ''))
        return verified

    def reconcile(self, fqn, columns, system_columns=SYSTEM_COLUMNS, table_comment='', *, before_ddl=None):
        target, columns, systems, table_comment = reconcile_contract(fqn, columns, system_columns, table_comment)
        if before_ddl is not None and not callable(before_ddl):
            raise ContractError('DDL check must be callable; content/boolean is not authorization')
        expected = {c['column_name']: c['target_type'] for c in columns} | dict(systems)
        def write(sql):
            # Integration seam only: return value is never a grant. The trusted
            # runtime must implement authenticated checks/physical fencing.
            if before_ddl is not None:
                before_ddl(fqn, sql)
            self.execute(sql)
        existing = self.preflight(fqn, columns, systems, table_comment)
        if existing is None:
            definitions = [f"{ident(c['column_name'])} {c['target_type']} COMMENT {literal(c['column_comment'])}" for c in columns]
            definitions += [f'{ident(n)} {t}' for n, t in systems]
            write(f'CREATE TABLE {target} (' + ','.join(definitions) + f') USING DELTA COMMENT {literal(table_comment)}')
            existing = self.preflight(fqn, columns, systems, table_comment)
        if existing is None:
            raise ContractError('new managed Delta table is not visible')
        info, physical = existing
        by_name = {c['column_name']: c for c in physical}
        for name, target_type in expected.items():
            if name not in by_name:
                comment = next((c['column_comment'] for c in columns if c['column_name'] == name), '')
                write(f'ALTER TABLE {target} ADD COLUMNS ({ident(name)} {target_type} COMMENT {literal(comment)})')
        if (info['comment'] or '') != table_comment:
            write(f'COMMENT ON TABLE {target} IS {literal(table_comment)}')
        for col in columns:
            previous = by_name.get(col['column_name'])
            if previous is not None and (previous['comment'] or '') != col['column_comment']:
                write(f"ALTER TABLE {target} ALTER COLUMN {ident(col['column_name'])} COMMENT {literal(col['column_comment'])}")
        return self.verify(fqn, columns, systems, table_comment)

    def reconcile_batch(self, requests, *, before_ddl):
        """Opt-in low-level candidate: all preflight -> per-DDL check -> all verify.

        NOT a Cloud entry, authentication, physical fencing, fixed-snapshot
        selection or publication. No source/latest/history/progress/lease writes.
        Caller supplies the complete FrozenPlan target set and independently
        trusted runtime. A callback that returns cannot self-authorize writes.
        DDL is non-atomic; any error propagates without releasing ownership or
        returning a partial verified set. Retry must re-describe all targets.
        """
        if not isinstance(requests, list) or not requests or not callable(before_ddl):
            raise ContractError('nonempty batch and explicit DDL check callable required')
        fixed = []; seen = set()
        # Validate/detach EVERY request before the first remote read or write.
        for request in requests:
            if not isinstance(request, dict) or set(request) != {'fqn', 'columns', 'system_columns', 'table_comment'}:
                raise ContractError('complete exact target batch request required')
            fqn = request['fqn']
            _, columns, systems, comment = reconcile_contract(fqn, request['columns'], request['system_columns'], request['table_comment'])
            if fqn.lower() in seen:
                raise ContractError('duplicate/case-alias batch target')
            seen.add(fqn.lower()); fixed.append((fqn, columns, systems, comment))
        for args in fixed:
            self.preflight(*args)
        # Reconcile repeats fresh preflight before each target's DDL; the first
        # pass prevents known later-target conflicts from causing earlier DDL.
        for args in fixed:
            self.reconcile(*args, before_ddl=before_ddl)
        # A later target's write can drift an earlier one. Re-observe every
        # target AFTER all DDL, not just each target's intermediate verification.
        return [self.verify(*args) for args in fixed]



def publication_content(snapshot, verified, overrides=None):
    """Detach and compare fixed publication content before any transaction.

    This is NOT evidence of physical Delta verification, two-layer convergence,
    authenticated input or write authority. Trusted callers must establish those
    independently. Preserve the verified physical order, never recompute latest V.
    """
    from copy import deepcopy
    if not isinstance(snapshot,Snapshot):raise ContractError('typed fixed publication Snapshot required')
    fixed=Snapshot(snapshot.source,snapshot.history)
    source=fixed.source
    comment=source.get('table_comment')
    if comment is not None and not isinstance(comment,str):raise ContractError('fixed table comment must be text or NULL')
    if 'table_comment' not in source:raise ContractError('explicit fixed table comment required')
    compare_position((source['source_file'],source['source_pos']),(source['source_file'],source['source_pos']))
    ids=set()
    for event in fixed.history:
        event_id=event.get('id')
        if type(event_id) is not int or event_id<1 or event_id in ids:
            raise ContractError('unique positive exact captured publication history ids required')
        ids.add(event_id)
        if compare_position((event['source_file'],event['source_pos']),(source['source_file'],source['source_pos']))>0:
            raise ContractError('captured history ahead of fixed publication snapshot')
    overrides={} if overrides is None else deepcopy(overrides)
    if not isinstance(overrides,dict):raise ContractError('explicit reviewed type override mapping required')
    for name,typ in overrides.items():
        ident(name)
        if not isinstance(typ,str):raise ContractError('reviewed override type must be text')
        dtype(typ)
    desired=desired_columns(fixed,overrides)
    expected={c['column_name']:c for c in desired}
    if not isinstance(verified,list) or not verified:raise ContractError('nonempty verified target column array required')
    columns=deepcopy(verified);seen=set()
    for col in columns:
        if not isinstance(col,dict) or not {'column_name','target_type','column_comment'}<=set(col):
            raise ContractError('complete verified target column content required')
        name=col['column_name'];ident(name)
        if name.startswith('__') or name.lower() in seen:raise ContractError('reserved/duplicate/case-alias verified column')
        seen.add(name.lower())
        if not isinstance(col['target_type'],str):raise ContractError('explicit verified type text required')
        typ=dtype(col['target_type'])
        comment=col['column_comment']
        if comment is not None and not isinstance(comment,str):raise ContractError('verified column comment must be text or NULL')
        if name not in expected or typ!=dtype(expected[name]['target_type']) or (comment or '')!=(expected[name].get('column_comment') or ''):
            raise ContractError('verified target type/comment differs from fixed source/history/retained superset')
        col['target_type']=typ;col['column_comment']=comment or ''
    if {c['column_name'] for c in columns}!=set(expected):
        raise ContractError('published target columns must cover fixed source/history/retained superset exactly')
    return fixed,columns


def publish(connection, snapshot, verified, *, overrides=None, transaction_guard=None):
    # Optional deployed caller guard uses THIS cursor; it must not begin/commit.
    # Default legacy API is unchanged, and a callback is not authorization.
    if transaction_guard is not None and not callable(transaction_guard):
        raise ContractError('explicit callable publication transaction guard required')
    def guard(cur):
        if transaction_guard is not None:transaction_guard(cur)

    snapshot,verified=publication_content(snapshot,verified,overrides)
    source=snapshot.source

    with transaction(connection), connection.cursor() as cur:
        guard(cur)

        cur.execute('SELECT * FROM cdc_schema_latest WHERE ' + KEY_WHERE + ' FOR UPDATE', snapshot.key)

        current = schema_row(cur.fetchone())
        if (source_identity(current) != snapshot.key or current['version'] < snapshot.version or
                current['evolved_version'] > snapshot.version):
            raise ContractError('metadata publication conflict or invalid locked source identity/versions')

        # A version equality is not a full snapshot comparison. A legitimate
        # future latest V+1 may differ; never recapture it or publish its fields.
        def matches_fixed(comment_field, keys_field, columns_field):
            comment = current.get(comment_field)
            return (comment_field in current and (comment is None or isinstance(comment, str)) and
                    (comment or '') == (source['table_comment'] or '') and
                    current[keys_field] == source['primary_keys'] and
                    current[columns_field] == source['columns_json'])
        if current['version'] == snapshot.version and not matches_fixed('table_comment', 'primary_keys', 'columns_json'):
            raise ContractError('locked same-version source content differs from fixed snapshot')
        if current['evolved_version'] == snapshot.version and not matches_fixed('evolved_table_comment', 'evolved_primary_keys', 'evolved_columns_json'):
            raise ContractError('locked already-published fixed schema content differs from snapshot')

        # Lock and compare the ENTIRE captured C before any metadata update.
        # Retention may have removed a captured id; UPDATE rowcount=0 cannot
        # distinguish missing/changed rows from an already-applied no-op.
        # This is content validation, not authentication or a Delta fence.
        immutable = ('table_comment', 'primary_keys', 'columns_json', 'source_file', 'source_pos',
                     'ddl_type', 'ddl_sql', 'event_id', 'event_ts')
        for event in sorted(snapshot.history, key=lambda item: item['id']):
            guard(cur)
            cur.execute('SELECT * FROM cdc_schema_history WHERE id=%s AND ' + KEY_WHERE + ' FOR UPDATE',
                        (event['id'], *snapshot.key))
            stored = schema_row(cur.fetchone(), history=True)
            compare_position((stored['source_file'], stored['source_pos']), (event['source_file'], event['source_pos']))
            if (type(stored.get('id')) is not int or stored['id'] != event['id'] or
                    source_identity(stored) != snapshot.key or
                    any(field not in stored or stored[field] != event[field] for field in immutable if field in event)):
                raise ContractError('captured history missing or immutable content changed before publication')
            guard(cur)

        # Never copy the CURRENT latest fields or SET evolved_version=version here.

        if current['evolved_version'] < snapshot.version:

            guard(cur)
            cur.execute('UPDATE cdc_schema_latest SET evolved_version=%s,evolved_table_comment=%s,'

                        'evolved_primary_keys=%s,evolved_columns_json=%s,target_columns_json=%s WHERE ' + KEY_WHERE +

                        ' AND evolved_version<%s AND version>=%s',

                        (snapshot.version, source['table_comment'] or '', json_text(source['primary_keys']),

                         json_text(source['columns_json']), json_text(verified), *snapshot.key, snapshot.version, snapshot.version))

            if cur.rowcount != 1:

                raise ContractError('guarded publication did not update one source row')

        else:

            # Same already-published V, pending late history: refresh only verified target order/columns.

            guard(cur)
            cur.execute('UPDATE cdc_schema_latest SET target_columns_json=%s WHERE ' + KEY_WHERE +

                        ' AND evolved_version=%s AND version>=%s',

                        (json_text(verified), *snapshot.key, snapshot.version, snapshot.version))

        guard(cur)
        for event in snapshot.history:  # captured explicit id set only, never broad table update

            note = json_text({'result': 'applied_latest' if same_snapshot(event, source) and

                              (event['source_file'], event['source_pos']) == (source['source_file'], source['source_pos'])

                              else 'covered_by_latest', 'applied_version': snapshot.version})

            guard(cur)
            cur.execute('UPDATE cdc_schema_history SET '

                        'schema_evolved_at=IF(schema_evolved=0,UTC_TIMESTAMP(3),schema_evolved_at),'

                        'schema_evolve_note=IF(schema_evolved=0,%s,schema_evolve_note),'

                        'comment_synced_at=IF(comment_synced=0,UTC_TIMESTAMP(3),comment_synced_at),'

                        'comment_sync_note=IF(comment_synced=0,%s,comment_sync_note),schema_evolved=1,comment_synced=1 '

                        'WHERE id=%s AND ' + KEY_WHERE, (note, note, event['id'], *snapshot.key))
            guard(cur)
        guard(cur)



def evolve(connection, target, key, fqn, overrides):

    snapshot = capture(connection, key)

    columns = desired_columns(snapshot, overrides)

    # Caller holds same-source target mutex across all remote DDL and publication.

    try:

        verified = target.reconcile(fqn, columns, table_comment=snapshot.source['table_comment'])

        publish(connection, snapshot, verified, overrides=overrides)

    except Exception as error:

        # Delta DDL and MySQL publication are NOT one transaction; leave version pending.

        # A retry re-describes the target and applies only missing/idempotent operations.

        try:

            note = json_text({'result': 'failed_latest', 'attempted_version': snapshot.version,

                              'error_type': type(error).__name__})

            with transaction(connection), connection.cursor() as cur:

                for event in snapshot.history:

                    cur.execute('UPDATE cdc_schema_history SET schema_evolve_note=IF(schema_evolved=0,%s,schema_evolve_note),'

                                'comment_sync_note=IF(comment_synced=0,%s,comment_sync_note) WHERE id=%s AND ' + KEY_WHERE,

                                (note, note, event['id'], *snapshot.key))

        except Exception:

            pass  # Do not mask the original remote/publication failure. Airflow still fails.

        raise

    return snapshot.version, verified

