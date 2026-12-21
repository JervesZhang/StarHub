"""Schema JSON -> the existing two MySQL tables. No readiness tables or DDL creation."""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import hashlib

import json

import re

from .contracts import ContractError, compare_position, decoded, json_text, source_lock, transaction, strict_json, ident, hour



KEY_WHERE = 'instance_name=%s AND database_name=%s AND table_name=%s'

SNAPSHOT_FIELDS = ('table_comment', 'primary_keys', 'columns_json')

EPOCH_UTC = datetime(1970, 1, 1)
MAX_EVENT_TS_MS = 253402300799999  # 9999-12-31T23:59:59.999Z, DATETIME(3) upper bound



def schema_table_identity(value):
    """Two conservative identifier components; quotes must pair per component.

    Never remove arbitrary quotes or stringify nontext JSON. Preserve the raw
    identifier elsewhere for the existing domestic event-id algorithm.
    """
    if not isinstance(value,str):raise ContractError('schema table identity must be text')
    raw=value.split('.')
    if len(raw)!=2:raise ContractError('unsupported schema event table identity')
    parts=[]
    for part in raw:
        if part.startswith(('"','`')):
            if len(part)<3 or part[-1]!=part[0]:
                raise ContractError('schema identifier quotes must pair per component')
            part=part[1:-1]
        ident(part) # rejects embedded/mismatched quotes, empty and unsupported names
        parts.append(part)
    return parts


def schema_hour_bounds(expected_hour, expected_timezone):
    """Exact responsible schema hour, not coverage, watermark or business time.

    Integer millisecond bounds avoid platform strftime and timezone overflow on
    extreme event timestamps. Unbound parser use never grants directory readiness.
    """
    if expected_hour is None and expected_timezone is None:
        return None
    if (not isinstance(expected_hour, str) or
            not isinstance(expected_timezone, str) or
            expected_timezone not in ('UTC','Asia/Shanghai','Asia/Singapore','Asia/Tokyo')):
        raise ContractError('paired responsible schema hour / approved non-DST timezone required')
    try:
        hour(expected_hour)
        start = datetime.strptime(expected_hour, '%Y%m%d%H').replace(
            tzinfo=ZoneInfo(expected_timezone)).astimezone(timezone.utc).replace(tzinfo=None)
        delta = start - EPOCH_UTC
        start_ms = (delta.days * 86400 + delta.seconds) * 1000
    except (ValueError, OverflowError):
        raise ContractError('supported exact responsible schema hour required') from None
    return start_ms, start_ms + 3600000


def parse_records(raw, object_key, instance, database, *, expected_hour=None, expected_timezone=None):

    """Confluent JSON Lines; optional hour applies to every raw source record.

    Validate top-level ts_ms BEFORE database/tableChanges filtering. Empty change
    arrays and foreign databases still belong to the same schema directory hour.
    This equality is not proof of source coverage, freeze or event completeness.
    """

    ident(instance);ident(database)
    bounds = schema_hour_bounds(expected_hour, expected_timezone)
    events = []

    try:
        text=raw.decode('utf-8')
    except (AttributeError,UnicodeError):
        raise ContractError('schema event UTF-8 bytes required') from None
    # JSON Lines uses LF (CRLF is accepted by JSON whitespace), not Python's
    # broader Unicode splitlines boundaries. U+0085/U+2028/U+2029 are legal
    # literal JSON string content and must never split a source record.
    for line_no, line in enumerate(text.split('\n'), 1):

        # Retain the existing ASCII blank-line allowance only. Unicode/control
        # whitespace is not JSON whitespace and must reach the strict parser.
        if not line.strip(' \t\r'):

            continue

        payload = strict_json(line)

        if not isinstance(payload, dict):

            raise ContractError(f'{object_key}:{line_no}: event must be an object')

        payload = payload.get('payload', payload)

        if not isinstance(payload, dict):

            raise ContractError(f'{object_key}:{line_no}: payload must be an object')

        source = payload.get('source') or {}

        if not isinstance(source, dict) or not isinstance(payload.get('tableChanges', []), list):

            raise ContractError('schema source/tableChanges must be object/list')

        if source.get('name') != 'cdc.' + instance:

            raise ContractError('schema topic/source identity mismatch')

        ts = payload.get('ts_ms')

        if type(ts) is not int or not 0 <= ts <= MAX_EVENT_TS_MS:

            raise ContractError('schema event ts_ms must be exact supported nonnegative milliseconds')

        if bounds is not None and not bounds[0] <= ts < bounds[1]:
            raise ContractError('schema event ts_ms outside responsible schema directory hour')

        # Snapshot events may omit DDL or carry explicit NULL. Other raw scalar
        # types must not disappear through truthiness normalization.
        ddl = payload.get('ddl')
        if ddl is None:
            ddl = ''
        elif not isinstance(ddl, str):
            raise ContractError('schema event ddl must be text or NULL')

        for change in payload.get('tableChanges', []):

            if not isinstance(change, dict) or not isinstance(change.get('table', {}), dict):

                raise ContractError('schema change/table must be objects')

            obj = change.get('table', {})

            # Missing arrays remain an incomplete audit snapshot; explicit malformed
            # values must not be silently normalized by truthiness (False/0/NULL).
            if not isinstance(obj.get('columns', []), list) or not isinstance(obj.get('primaryKeyColumnNames', []), list):

                raise ContractError('schema columns/primary keys must be arrays')

            # Debezium identifier "database"."table"; conservative identifier subset.

            parts = schema_table_identity(change.get('id'))

            event_database = payload.get('databaseName')
            if event_database is None:
                event_database = source.get('db')
            ident(event_database) # explicit False/0/empty must not fall back to source.db
            if parts[0] != event_database:

                raise ContractError('unsupported schema event table identity')

            if parts[0] != database:

                continue  # instance schema topic may contain several databases

            base = '|'.join(str(x or '') for x in [source.get('name'), source.get('file'), source.get('pos'),

                                                   change.get('id'), ts, change.get('type')])

            if not source.get('file'):

                base += '|' + object_key  # retain domestic event-id algorithm

            events.append(dict(event_id=hashlib.sha1(base.encode()).hexdigest()[:32],

                               instance_name=instance, database_name=database, table_name=parts[1],

                               event_ts=EPOCH_UTC + timedelta(milliseconds=ts),

                               ddl_type=str(change.get('type', '')).upper(), ddl_sql=ddl,

                               table_comment=obj.get('comment'), primary_keys=obj.get('primaryKeyColumnNames'),

                               columns_json=obj.get('columns', []), source_file=source.get('file'),

                               source_pos=source.get('pos')))

    return events



def valid_columns(columns):
    """Shared raw column shape only; not DDL policy, type mapping or approval.

    Keep unknown vendor attributes verbatim. Fixed current/prior snapshots and
    converged loading must not accept shapes ingestion keeps audit-only.
    """
    if not isinstance(columns, list) or not columns:return False
    names = set();casing = set()
    for column in columns:
        if not isinstance(column, dict):return False
        name = column.get('name')
        try:ident(name)
        except ContractError:return False
        if name.startswith('__') or name.lower() in casing:return False
        names.add(name);casing.add(name.lower())
        types = [column.get(k) for k in ('typeName', 'typeExpression')]
        if any(value is not None and not isinstance(value, str) for value in types):return False
        if not any(isinstance(value, str) and value.strip() for value in types):return False
        if column.get('comment') is not None and not isinstance(column['comment'], str):return False
        if 'optional' in column and type(column['optional']) is not bool:return False
        for field in ('length', 'scale', 'position'):
            if column.get(field) is not None and type(column[field]) is not int:return False
        if column.get('position') is not None and column['position'] < 1:return False
    return True


def valid_snapshot(event):
    """Raw full snapshot shape, never filter or invent metadata before latest.

    Invalid serializable snapshots remain immutable history only. This is not
    proof of source completeness, authorization or target type compatibility.
    Unknown vendor attributes remain untouched for downstream policy review.
    """
    if not isinstance(event, dict):return False
    ddl = event.get('ddl_sql')
    if not isinstance(ddl, str) or event.get('ddl_type') not in ('CREATE', 'ALTER'):
        return False
    if re.search(r'\b(?:DROP\s+TABLE|RENAME\s+(?:TABLE|COLUMN|TO|AS)|CHANGE\s+(?:COLUMN\s+)?)\b', ddl, re.I):
        return False
    if event.get('table_comment') is not None and not isinstance(event['table_comment'], str):
        return False
    columns = event.get('columns_json');keys = event.get('primary_keys')
    if not valid_columns(columns) or not isinstance(keys, list):return False
    names = {column['name'] for column in columns}
    pk_casing = set()
    for name in keys:
        try:ident(name)
        except ContractError:return False
        if name not in names or name.lower() in pk_casing:return False
        pk_casing.add(name.lower())
    return True



def same_snapshot(a, b):

    return (a.get('table_comment') == b.get('table_comment') and

            all(decoded(a.get(k)) == decoded(b.get(k)) for k in ('primary_keys', 'columns_json')))



def ingest_events(connection, events):

    """Short per-source transaction; arriving metadata does NOT acquire the target mutex.

    Consume streams exactly once. Retain unsafe-event evidence while processing
    detached rows; never re-traverse a spent iterator or reclassify caller-owned
    content after a commit. History still commits before the final unsafe error.
    This is not a batch transaction or authenticated input/coverage proof.
    """

    unsafe_seen = False
    for event in events:

        event = deepcopy(event)
        safe = valid_snapshot(event)
        key = tuple(event[k] for k in ('instance_name', 'database_name', 'table_name'))

        with source_lock(connection, key, 'ingestion'), transaction(connection), connection.cursor() as cur:

            columns = list(event)

            values = [json_text(event[k]) if k in ('primary_keys', 'columns_json') else event[k] for k in columns]

            # No INSERT IGNORE: only duplicate business event_id is idempotent.

            cur.execute('INSERT INTO cdc_schema_history (' + ','.join(columns) + ') VALUES ('

                        + ','.join(['%s'] * len(columns)) + ') ON DUPLICATE KEY UPDATE event_id=event_id', values)

            # A duplicate business id is idempotent only if its immutable contents agree.

            # Read after every upsert; MySQL rowcount/client flags are not a collision proof.

            cur.execute('SELECT * FROM cdc_schema_history WHERE event_id=%s', (event['event_id'],))

            stored = cur.fetchone()

            if not stored:

                raise ContractError('schema event history insert is not visible')

            for field, value in event.items():

                existing = decoded(stored[field]) if field in ('primary_keys', 'columns_json') else stored[field]

                if existing != value:

                    raise ContractError('duplicate schema event_id has conflicting immutable contents')

            if not safe:

                unsafe_seen = True
                # Commit the immutable history audit, but never clear latest or auto-retire the target.

                continue

            compare_position((event['source_file'], event['source_pos']), (event['source_file'], event['source_pos']))

            cur.execute('SELECT * FROM cdc_schema_latest WHERE ' + KEY_WHERE + ' FOR UPDATE', key)

            latest = cur.fetchone()

            if latest:

                comparison = compare_position((event['source_file'], event['source_pos']), (latest['source_file'], latest['source_pos']))

                if comparison < 0:

                    continue  # history retained; do not roll latest back

                if comparison == 0:

                    if not same_snapshot(event, latest):

                        raise ContractError('conflicting schema snapshots at same source coordinate')

                    continue

                if same_snapshot(event, latest):

                    # Coordinate advances without a structure revision. Pending history is still audited.

                    cur.execute('UPDATE cdc_schema_latest SET event_ts=%s,source_file=%s,source_pos=%s,updated_at=UTC_TIMESTAMP(3) WHERE ' + KEY_WHERE,

                                (event['event_ts'], event['source_file'], event['source_pos'], *key))

                else:

                    cur.execute('UPDATE cdc_schema_latest SET version=version+1,event_ts=%s,table_comment=%s,'

                                'primary_keys=%s,columns_json=%s,source_file=%s,source_pos=%s,updated_at=UTC_TIMESTAMP(3) WHERE ' + KEY_WHERE,

                                (event['event_ts'], event['table_comment'], json_text(event['primary_keys']),

                                 json_text(event['columns_json']), event['source_file'], event['source_pos'], *key))

            else:

                cur.execute('INSERT INTO cdc_schema_latest (instance_name,database_name,table_name,event_ts,'

                            'table_comment,primary_keys,columns_json,source_file,source_pos) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)',

                            (*key, event['event_ts'], event['table_comment'], json_text(event['primary_keys']),

                             json_text(event['columns_json']), event['source_file'], event['source_pos']))



    if unsafe_seen:

        raise ContractError('unsafe/empty schema event retained in history; explicit policy resolution required')

