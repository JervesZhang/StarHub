"""Airflow-invoked worker; cloud libraries imported only on execution.



No readiness state in cdc-manager is consulted. Each invocation pins config/hour and

rechecks both independent S3 directory snapshots. The external publisher freeze is

mandatory; a MySQL advisory mutex does not protect S3 against the producer.

"""

from __future__ import annotations

import argparse

import importlib.metadata

import json

import os

from pathlib import Path

import tempfile

from datetime import datetime, timedelta

from zoneinfo import ZoneInfo

from .contracts import ContractError, decoded, hour, ident, json_text, literal, source_lock, table, strict_json

from .readiness import inspect_directory, recheck_directory, read_snapshot_object
from .mysql_tls import connect_mysql, close_quietly
from .warehouse_progress import capture_warehouse, validate_warehouse

from .schema_ingestion import ingest_events, parse_records, KEY_WHERE

from .schema_evolve import converged_schema, DeltaTarget, DWD_SYSTEM_COLUMNS, SYSTEM_COLUMNS, evolve

from .loading_sql import dwd_current_select, dwd_current_sql, parquet_select





def load_config(path):

    config = strict_json(Path(path).read_text(encoding='utf-8-sig'))

    return validate_config(config)





def validate_config(config):

    required = ('instance', 'database', 'bucket', 'business_prefix', 'schema_prefix', 'timezone',

                'tables', 'runtime_versions', 'producer_freeze_confirmed')

    if any(name not in config for name in required) or config['producer_freeze_confirmed'] is not True:

        raise ContractError('incomplete configuration / external producer-consumer freeze not confirmed')

    if config.get('databricks_sql_p0_confirmed') is not True:

        raise ContractError('actual Databricks read_files/REPLACE WHERE/dbt SQL integration must be approved in P0')

    if config.get('schema_hour_alignment_confirmed') is not True:

        raise ContractError('schema/data hour association must be proven before deployment')

    if not config['tables'] or len({t['source_table'].lower() for t in config['tables']}) != len(config['tables']):

        raise ContractError('enabled tables must be nonempty and unique')

    targets = [t[field] for t in config['tables'] for field in ('ods_table', 'dwd_table')]

    if len({t.lower() for t in targets}) != len(targets):

        raise ContractError('every source/layer requires an exclusive target table')

    for entry in config['tables']:

        ident(entry['source_table']); table(entry['ods_table']); table(entry['dwd_table'])

        ident(config['instance']); ident(config['database'])

        if entry.get('source_epoch', 0) < 1 or not entry.get('source_binlog_prefix'):

            raise ContractError('source_epoch and binlog prefix require explicit baseline configuration')

    required_versions = {'apache-airflow', 'apache-airflow-providers-amazon', 'apache-airflow-providers-standard', 'dbt-core', 'dbt-databricks',

                         'databricks-sql-connector', 'PyMySQL', 'boto3', 'pyarrow'}

    if not required_versions <= set(config['runtime_versions']):

        raise ContractError('every runtime package must have an approved P0 version')

    for package, version in config['runtime_versions'].items():

        if not version or importlib.metadata.version(package) != version:

            raise ContractError(f'installed package differs from approved P0 version: {package}')

    return config





def mysql_connection():
    """Local prototype only. CA hash must come from its trusted launch setup,
    not self-declared config. This does not approve Cloud secrets or deployment.
    """
    from hashlib import sha256
    connection = None
    try:
        ca = Path(os.environ['CDC_SCHEMA_MYSQL_SSL_CA']).read_bytes()
        ca_digest = os.environ['CDC_SCHEMA_MYSQL_SSL_CA_SHA256']
        if not ca or len(ca) > 1024 * 1024 or sha256(ca).hexdigest() != ca_digest:
            raise ContractError('approved CA bytes mismatch')
        connection = connect_mysql(host=os.environ['CDC_SCHEMA_MYSQL_HOST'],
            port=int(os.getenv('CDC_SCHEMA_MYSQL_PORT', '3306')),
            user=os.environ['CDC_SCHEMA_MYSQL_USER'], password=os.environ['CDC_SCHEMA_MYSQL_PASSWORD'],
            database=os.environ['CDC_SCHEMA_MYSQL_DATABASE'], ca_bytes=ca, ca_digest=ca_digest)
        with connection.cursor() as cur:
            cur.execute("SET SESSION time_zone='+00:00'")
        return connection
    except BaseException as error:
        close_quietly(connection)
        if not isinstance(error, Exception):
            raise
        raise ContractError('Local prototype MySQL setup failed; strict TLS required; backend errors redacted') from None


def s3_client():

    import boto3

    # Airflow injects temporary credentials from its AWS connection; never store secrets in config.

    return boto3.client('s3', region_name=os.environ.get('AWS_DEFAULT_REGION'))





def sql_connection():

    from databricks import sql

    return sql.connect(server_hostname=os.environ['DATABRICKS_SERVER_HOSTNAME'],

                       http_path=os.environ['DATABRICKS_HTTP_PATH'], access_token=os.environ['DATABRICKS_TOKEN'])





def directories(s3, config, hour_key):

    schema_hour = hour(config.get('schema_hour', hour_key))

    schema = inspect_directory(s3, config['bucket'], config['schema_prefix'].rstrip('/') + f'/hr={schema_hour}/',

                               schema_hour, config['timezone'], '.json')

    data = {}

    for entry in config['tables']:

        topic = f"cdc.{config['instance']}.{config['database']}.{entry['source_table']}"

        prefix = config['business_prefix'].rstrip('/') + f'/{topic}/hr={hour_key}/'

        data[entry['source_table']] = inspect_directory(s3, config['bucket'], prefix, hour_key, config['timezone'], '.parquet')

    return schema, data





def verified_metadata(mysql, config, entry):

    key = (config['instance'], config['database'], entry['source_table'])

    with mysql.cursor() as cur:

        cur.execute('SELECT * FROM cdc_schema_latest WHERE ' + KEY_WHERE, key)

        row = cur.fetchone()

        cur.execute('SELECT id FROM cdc_schema_history WHERE ' + KEY_WHERE +

                    ' AND (schema_evolved=0 OR comment_synced=0) LIMIT 1', key)

        if cur.fetchone():

            raise ContractError('pending schema history requires evolve/reverification even when versions are equal')

    row = converged_schema(row, key)

    return row, row['target_columns_json'], row['evolved_primary_keys']





def arrow_type(value):

    import pyarrow as pa

    if pa.types.is_struct(value):

        return {'type': 'struct', 'fields': [{'name': f.name, 'type': arrow_type(f.type)} for f in value]}

    if pa.types.is_list(value) or pa.types.is_large_list(value):

        return {'type': 'array', 'elementType': arrow_type(value.value_type)}

    if pa.types.is_map(value):

        return {'type': 'map', 'keyType': arrow_type(value.key_type), 'valueType': arrow_type(value.item_type)}

    for predicate, name in [(pa.types.is_boolean, 'boolean'), (pa.types.is_int8, 'byte'),

                            (pa.types.is_int16, 'short'), (pa.types.is_int32, 'integer'), (pa.types.is_int64, 'long'),

                            (pa.types.is_float32, 'float'), (pa.types.is_float64, 'double'),

                            (pa.types.is_string, 'string'), (pa.types.is_large_string, 'string'),

                            (pa.types.is_binary, 'binary'), (pa.types.is_large_binary, 'binary'),

                            (pa.types.is_fixed_size_binary, 'binary'), (pa.types.is_date, 'date'),

                            (pa.types.is_timestamp, 'timestamp')]:

        if predicate(value):

            return name

    if pa.types.is_decimal(value):

        return f'decimal({value.precision},{value.scale})'

    raise ContractError(f'unsupported Parquet physical type: {value}')





def input_selects(s3, snapshot, columns, entry):

    import pyarrow.parquet as pq

    selects = []

    total = sum(o[1] for o in snapshot.objects)

    if len(snapshot.objects) > entry.get('max_files', 200) or total > entry.get('max_input_bytes', 1073741824):

        raise ContractError('P0 per-hour file/byte inspection budget exceeded')

    for key, size, _ in snapshot.objects:

        # Baseline safe implementation: stream exact object to temporary disk, inspect footer, delete afterwards.

        with tempfile.TemporaryFile() as tmp:

            s3.download_fileobj(snapshot.bucket, key, tmp)

            if tmp.tell() != size:

                raise ContractError('download size mismatch')

            tmp.seek(0)

            arrow = pq.read_schema(tmp)

        physical = {'type': 'struct', 'fields': [{'name': f.name, 'type': arrow_type(f.type)} for f in arrow]}

        selects.append(parquet_select('s3://' + snapshot.bucket + '/' + key, physical, columns,

                                      snapshot.marker['hour'], snapshot.marker['revision'], entry))

    return selects





def reorder_sql(target, fqn, query):

    checked = target.describe(fqn)

    if not checked:

        raise ContractError('managed target missing')

    names = [c['column_name'] for c in checked[1]]

    return 'SELECT ' + ','.join(ident(n) for n in names) + ' FROM (' + query + ') AS projected'





def assert_no_rows(target, query, message):

    if target.query(query + ' LIMIT 1'):

        raise ContractError(message)





def validate_events(target, query, keys):

    from .loading_sql import event_validation_queries
    invalid, conflicts = event_validation_queries(query, keys)
    assert_no_rows(target, invalid, 'invalid op/position/key/time in CDC rows')
    assert_no_rows(target, conflicts, 'ambiguous ordering at same source coordinate; row index/baseline needed')


def validate_warehouse_events(target, query, keys):
    """Reject ambiguous/incomplete lifecycles before any warehouse dbt write."""
    from .loading_sql import warehouse_lifecycle_query
    validate_events(target, query, keys)
    assert_no_rows(target, warehouse_lifecycle_query(query, keys),
                   'incomplete baseline/lifecycle: UPDATE starts an epoch or follows DELETE')


def run_dbt(config, stage, query, target_table, hour_key, primary_keys):
    """Local Worker candidate only; successful SQL is not business publication.

    Private durable local artifacts are diagnostic/content evidence, not authenticated
    regional Cloud receipts. Every attempt gets a fresh directory; no stale artifacts.
    """
    import subprocess
    from uuid import uuid4
    from .dbt_quality import verify_local_build_content
    if stage not in ('ods_load','dwd_load'):
        raise ContractError('dbt load stage required')
    table(target_table);hour(hour_key)
    if (not isinstance(primary_keys,list) or not primary_keys or
        any(not isinstance(k,str) for k in primary_keys)):
        raise ContractError('nonempty primary key list required')
    for key in primary_keys: ident(key)
    if len({k.lower() for k in primary_keys})!=len(primary_keys):
        raise ContractError('duplicate primary keys')
    root=config.get('dbt_artifact_dir')
    if not isinstance(root,str) or not root or not Path(root).is_absolute():
        raise ContractError('approved private absolute dbt_artifact_dir required')
    root=Path(root).resolve()
    root.mkdir(parents=True,exist_ok=True)
    artifact=root/(hour_key+'-'+stage+'-'+uuid4().hex)
    artifact.mkdir()  # no reuse, no temporary auto-deletion, no recursive cleanup
    model='ods_binlog' if stage=='ods_load' else 'ods_warehouse'
    variables={'cdc_load_model':model,'cdc_select_sql':query,'cdc_target_table':target_table,
               'cdc_hour':hour_key,'cdc_full_history_confirmed':stage=='dwd_load',
               'cdc_primary_keys':primary_keys,'cdc_expected_runtime':config['databricks_runtime']}
    project=str(Path(config['dbt_project_dir']).resolve())
    argv=['dbt','build','--project-dir',project,'--profiles-dir',config['dbt_profiles_dir'],
          '--target-path',str(artifact/'target'),'--log-path',str(artifact/'logs'),
          '--select',model,'--vars',json_text(variables)]
    # Diagnostics are private files, not Airflow log/XCom; never stringify argv/SQL/secret exceptions.
    try:
        with (artifact/'process.log').open('wb') as output:
            result=subprocess.run(argv,check=False,stdout=output,stderr=subprocess.STDOUT)
    except (OSError,subprocess.SubprocessError):
        raise ContractError('dbt process uncertain; retain private artifacts and reconcile before retry') from None
    if result.returncode!=0:
        raise ContractError('dbt build failed; private artifacts retained; no downstream release')
    try:
        manifest=(artifact/'target/manifest.json').read_bytes()
        results=(artifact/'target/run_results.json').read_bytes()
    except OSError:
        raise ContractError('dbt build artifacts missing/unreadable; do not release load') from None
    proof=verify_local_build_content(target_table,model,manifest,results)
    (artifact/'content_receipt.json').write_text(json_text(proof),encoding='utf-8')
    return dict(proof,artifact_directory=str(artifact))



def run(stage, config, hour_key, expected=None):
    hour(hour_key)
    s3 = s3_client()
    try:
        return _run_with_s3(s3, stage, config, hour_key, expected)
    finally:
        close_quietly(s3)


def _run_with_s3(s3, stage, config, hour_key, expected=None):

    schema, data = directories(s3, config, hour_key)

    audit = {'stage': stage, 'hour': hour_key, 'schema_directory': schema.summary(),

             'data_directories': [s.summary() for s in data.values()], 'tables': []}

    if expected is not None:

        for field in ('hour', 'schema_directory', 'data_directories'):

            if audit[field] != expected[field]:

                raise ContractError('directory revision changed since Airflow readiness task')

    if stage == 'validate':

        recheck_directory(s3, schema, '.json')

        for snap in data.values():

            recheck_directory(s3, snap, '.parquet')

        return audit  # Airflow directory readiness requires no MySQL connection at all.

    mysql = mysql_connection()

    try:

        if stage == 'schema_ingestion':

            for key in schema.keys:

                raw = read_snapshot_object(s3, schema, key, config.get('max_schema_object_bytes', 16777216))

                events = parse_records(raw, key, config['instance'], config['database'],
                                       expected_hour=config.get('schema_hour', hour_key),
                                       expected_timezone=config['timezone'])

                ingest_events(mysql, events)

        else:

            connection = sql_connection()

            try:

                with connection.cursor() as cursor:

                    target = DeltaTarget(cursor)

                    target.execute("SET TIME ZONE 'UTC'")

                    target.execute('SET spark.sql.ansi.enabled=true')

                    for entry in config['tables']:

                        key = (config['instance'], config['database'], entry['source_table'])

                        with source_lock(mysql, key):

                            if stage == 'schema_evolve':

                                version, columns = evolve(mysql, target, key, entry['ods_table'], entry.get('type_overrides', {}))

                                audit['tables'].append({'table': entry['source_table'], 'applied_version': version, 'columns': columns})

                                continue

                            row, columns, keys = verified_metadata(mysql, config, entry)

                            target.reconcile(entry['ods_table'], columns, table_comment=row['evolved_table_comment'])

                            warehouse_snapshot = None

                            if stage in ('dwd_evolve', 'dwd_load'):

                                warehouse_snapshot = capture_warehouse(mysql, config, entry, row, for_load=stage == 'dwd_load')

                            if stage == 'dwd_evolve':

                                verified = target.reconcile(entry['dwd_table'], columns, DWD_SYSTEM_COLUMNS, row['evolved_table_comment'])

                                warehouse_version = validate_warehouse(mysql, warehouse_snapshot, publish=True)

                                audit['tables'].append({'table': entry['source_table'], 'dwd_columns': verified,
                                                        'warehouse_evolved_schema_version': warehouse_version})

                                continue

                            if stage == 'ods_load':

                                routed_entry = dict(entry, expected_source_name='cdc.' + config['instance'],

                                                    expected_database=config['database'], expected_table=entry['source_table'])

                                selects = input_selects(s3, data[entry['source_table']], columns, routed_entry)

                                from .loading_sql import empty_select

                                query = '\nUNION ALL\n'.join(selects) if selects else empty_select(columns)

                                validate_events(target, query, keys)

                                start = datetime.strptime(hour_key, '%Y%m%d%H').replace(tzinfo=ZoneInfo(config['timezone']))

                                lower, upper = int(start.timestamp() * 1000), int((start + timedelta(hours=1)).timestamp() * 1000)

                                assert_no_rows(target, 'SELECT 1 FROM (' + query + ') AS input_rows WHERE __cdc_ts_ms<'

                                               + str(lower) + ' OR __cdc_ts_ms>=' + str(upper), 'business event timestamp outside responsible hour')

                                expected_count = target.query('SELECT count(*) AS n FROM (' + query + ') AS input_rows')[0]['n']

                                query = reorder_sql(target, entry['ods_table'], query)

                                dbt_proof = run_dbt(config, stage, query, entry['ods_table'], hour_key, keys)

                                actual_count = target.query(f'SELECT count(*) AS n FROM {table(entry["ods_table"])} '

                                                            f'WHERE __landing_hour={literal(hour_key)}')[0]['n']

                                if actual_count != expected_count:

                                    raise ContractError('ODS count verification failed; do not release DWD')

                            elif stage == 'dwd_load':

                                target.reconcile(entry['dwd_table'], columns, DWD_SYSTEM_COLUMNS, row['evolved_table_comment'])

                                query = dwd_current_select(entry['ods_table'], columns, keys)

                                dwd_current_sql(entry['dwd_table'], query, entry.get('full_history_confirmed', False))

                                # Validate complete history, not just this hour; retired ODS partitions prohibit rebuild.

                                validate_warehouse_events(target, 'SELECT * FROM ' + table(entry['ods_table']), keys)

                                query = reorder_sql(target, entry['dwd_table'], query)

                                expected_count = target.query('SELECT count(*) AS n FROM (' + query + ') AS current_rows')[0]['n']

                                dbt_proof = run_dbt(config, stage, query, entry['dwd_table'], hour_key, keys)

                                actual_count = target.query('SELECT count(*) AS n FROM ' + table(entry['dwd_table']))[0]['n']

                                if actual_count != expected_count:

                                    raise ContractError('DWD count verification failed')

                                assert_no_rows(target, 'SELECT 1 FROM ' + table(entry['dwd_table']) + ' GROUP BY '

                                               + ','.join(ident(n) for n in keys) + ' HAVING count(*)>1', 'DWD key uniqueness failed')

                            else:

                                raise ContractError('unknown worker stage')

                            output_table = entry['ods_table'] if stage == 'ods_load' else entry['dwd_table']

                            commit = target.query('DESCRIBE HISTORY ' + table(output_table) + ' LIMIT 1')[0]

                            audit['tables'].append({'table': entry['source_table'], 'evolved_version': row['evolved_version'],

                                                    'delta_version': commit['version'], 'operation': commit['operation'],
                                                    'dbt_content_sha256': dbt_proof['content_proof_sha256'],
                                                    'dbt_evidence_scope': dbt_proof['scope']})

                            # New V+1 during load is not success for V+1 and must trigger retry before downstream.

                            current, _, _ = verified_metadata(mysql, config, entry)

                            if current['evolved_version'] != row['evolved_version']:

                                raise ContractError('schema changed during load')

                            if warehouse_snapshot is not None:

                                validate_warehouse(mysql, warehouse_snapshot)

            finally:

                connection.close()

        recheck_directory(s3, schema, '.json')

        for snap in data.values():

            recheck_directory(s3, snap, '.parquet')

        return audit

    finally:

        mysql.close()





def main():

    parser = argparse.ArgumentParser()

    parser.add_argument('--config', required=True)

    parser.add_argument('--hour', required=True)

    parser.add_argument('--schema-hour', help='explicit correlated schema directory hour for backfill')

    parser.add_argument('--stage', required=True, choices=['validate', 'schema_ingestion', 'schema_evolve', 'ods_load', 'dwd_evolve', 'dwd_load'])

    args = parser.parse_args()

    config = load_config(args.config)

    if args.schema_hour:

        config['schema_hour'] = hour(args.schema_hour)

    audit = run(args.stage, config, args.hour)

    print(json_text(audit))



if __name__ == '__main__':

    main()

