"""Real PyMySQL method + synthetic capability/TLS shapes, no sockets/MySQL."""
import argparse
from datetime import datetime,timezone
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import socket
import ssl
import struct
import sys
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[2]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();out=args.output_dir.resolve();deps=args.dependency_dir.resolve()
    if not out.is_relative_to(ROOT):parser.error('workspace evidence output required')
    sys.path[:0]=[str(deps),str(ROOT/'templates/databricks')]
    from pymysql.connections import Connection
    from pymysql.constants import CLIENT
    from overseas_cdc.contracts import ContractError
    from overseas_cdc.mysql_tls import tls_connection_class,tls_context,connect_mysql,configure_utc_session
    if importlib.metadata.version('PyMySQL')!='1.1.2':raise RuntimeError('candidate pin mismatch')
    attempts=[];cases=[]
    def deny(*a,**kwargs):attempts.append('DENIED');raise RuntimeError('network forbidden')
    installed=deps/'pymysql/connections.py';official=ROOT/'docs/review_evidence_20261214/pymysql_112_connections.py'
    same=installed.read_bytes()==official.read_bytes()
    cases.append(dict(id='official_fixed_tag_matches_installed_client_source',status='PASS' if same else 'FAIL'))
    ca=(deps/'certifi/cacert.pem').read_bytes()
    ctx=tls_context(ca,sha256(ca).hexdigest())
    strict=ctx.check_hostname and ctx.verify_mode==ssl.CERT_REQUIRED and ctx.minimum_version>=ssl.TLSVersion.TLSv1_2
    cases.append(dict(id='real_SSLContext_strict_ca_hostname_tls12',status='PASS' if strict else 'FAIL'))
    with patch.object(socket.socket,'connect',deny),patch.object(socket.socket,'connect_ex',deny),patch('socket.create_connection',deny):
        cls=tls_connection_class(Connection,CLIENT.SSL)
        connection=cls(host='offline.invalid',user='synthetic',password='synthetic',ssl=ctx,defer_connect=True)
        connection.server_version='8.0.36';connection.server_capabilities=CLIENT.PROTOCOL_41|CLIENT.SECURE_CONNECTION
        connection.salt=b'x'*20;connection._auth_plugin_name='mysql_native_password'
        packets=[]
        def write(data):packets.append(len(data));raise RuntimeError('must not write auth')
        connection.write_packet=write
        try:connection._request_authentication();blocked=False
        except ContractError:blocked=True
        cases.append(dict(id='real_client_nonSSL_server_rejected_before_auth_packet',status='PASS' if blocked and not packets else 'FAIL'))
        # Strict TLS capability passes to the actual parent authentication method,
        # but synthetic wrap_socket denies it before any auth. Only SSL request
        # packet may be emitted. No certificate handshake/real server claimed.
        connection.server_capabilities|=CLIENT.SSL;packets=[]
        connection.write_packet=lambda data:packets.append(len(data))
        with patch.object(ssl.SSLContext,'wrap_socket',side_effect=RuntimeError('synthetic stop')):
            try:connection._request_authentication()
            except RuntimeError:pass
        cases.append(dict(id='real_client_SSL_request_precedes_authentication',status='PASS' if packets==[32] else 'FAIL',packet_sizes=packets))
        with patch.object(cls,'connect',side_effect=RuntimeError('SYNTHETIC_SECRET')),patch('overseas_cdc.mysql_tls.tls_connection_class',return_value=cls),patch.object(cls,'close') as close:
            try:connect_mysql(host='offline.invalid',port=3306,database='cdc_execution',user='synthetic',password='SYNTHETIC_SECRET',ca_bytes=ca,ca_digest=sha256(ca).hexdigest());safe=False
            except ContractError as error:safe='SYNTHETIC_SECRET' not in str(error) and error.__suppress_context__ and close.call_count==1
        cases.append(dict(id='real_client_connect_error_redacted_and_closed',status='PASS' if safe else 'FAIL'))
    # Actual pinned query/DictCursor/result decoding on synthetic protocol packets.
    # No socket, server, authentication, or Cloud acceptance is claimed.
    from pymysql.cursors import DictCursor
    from pymysql.protocol import MysqlPacket
    from pymysql.constants import FIELD_TYPE
    def lc(value):
        raw=value.encode('ascii');return bytes([len(raw)])+raw
    def field(name,kind):
        return b''.join(lc(v) for v in ['def','','','',name,name])+struct.pack('<BHIBHBxx',12,33,64,kind,0,0)
    def bootstrap_packets(zone,mode,status=0):
        ok=b'\x00\x00\x00'+struct.pack('<HH',status,0)
        eof=b'\xfe'+struct.pack('<HH',0,status)
        return [ok,b'\x02',field('time_zone',FIELD_TYPE.VAR_STRING),field('autocommit',FIELD_TYPE.LONG),
                eof,lc(zone)+lc(str(mode)),eof]
    with patch.object(socket.socket,'connect',deny),patch.object(socket.socket,'connect_ex',deny),patch('socket.create_connection',deny):
        for name,zone,mode,status,want in [
            ('actual_pinned_QUERY_SET_OK_and_DictCursor_UTC_readback','+00:00',0,0,True),
            ('actual_pinned_QUERY_nonUTC_readback_rejected','+08:00',0,0,False),
            ('actual_pinned_QUERY_autocommit_readback_rejected','+00:00',1,0,False),
            ('actual_pinned_QUERY_active_SET_OK_rejected_before_SELECT','+00:00',0,1,False)]:
            connection=Connection(host='offline.invalid',autocommit=False,cursorclass=DictCursor,defer_connect=True)
            queue=bootstrap_packets(zone,mode,status);commands=[]
            connection._execute_command=lambda command,sql:commands.append((command,sql))
            connection._read_packet=lambda packet_type=MysqlPacket:packet_type(queue.pop(0),'utf8')
            try:configure_utc_session(connection);accepted=True
            except ContractError:accepted=False
            expected=["SET SESSION time_zone='+00:00'"]
            if not status:expected.append('SELECT @@session.time_zone AS time_zone, @@session.autocommit AS autocommit')
            actual=[sql.decode('utf8') if isinstance(sql,bytes) else sql for _,sql in commands]
            record=accepted==want and actual==expected and all(command==3 for command,_ in commands)
            if not status:record=record and not queue
            cases.append(dict(id=name,status='PASS' if record else 'FAIL',commands=actual,
                decoded_server_status=connection.server_status,accepted=accepted))
    paths=[Path(__file__).resolve(),ROOT/'templates/databricks/overseas_cdc/mysql_tls.py',official]
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),versions={'PyMySQL':importlib.metadata.version('PyMySQL')},
        scope='REAL_PYMYSQL_WITH_SYNTHETIC_SERVER_CAPABILITIES_ONLY_NO_TLS_HANDSHAKE_OR_MYSQL',
        status='PASS' if all(c['status']=='PASS' for c in cases) and not attempts else 'FAIL',network_attempts=len(attempts),cases=cases,
        source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in paths},
        official_source_sha256=sha256(official.read_bytes()).hexdigest(),installed_client_source_sha256=sha256(installed.read_bytes()).hexdigest(),
        not_proven=['real TLS/certificate identity/rotation','MySQL8 migration/isolation/deadlock/recovery','Cloud Secret Backend/BOM','Cloud G1-G10'])
    out.mkdir(parents=True,exist_ok=True);(out/'mysql_tls_offline_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k!='source_sha256'},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__=='__main__':sys.exit(main())
