"""Actual pinned PyMySQL OK decoder + synthetic packets, no server/lock proof."""
import argparse
from datetime import datetime,timezone
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import socket
import struct
import sys
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[2]
SCOPE='REAL_PYMYSQL_OK_DECODER_SYNTHETIC_TRANSACTION_STATE_NO_SERVER_OR_LOCK_PROOF'
def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();deps=args.dependency_dir.resolve();out=args.output_dir.resolve()
    if not out.is_relative_to(ROOT):parser.error('evidence must stay in workspace')
    sys.path[:0]=[str(deps),str(ROOT/'templates/databricks')]
    from pymysql.connections import Connection
    from pymysql.protocol import MysqlPacket
    from overseas_cdc.mysql_run_store import MySQLRunStore
    from overseas_cdc.contracts import ContractError, transaction
    assert importlib.metadata.version('PyMySQL')=='1.1.2'
    attempts=[];cases=[]
    def deny(*a,**kw):attempts.append('DENIED');raise RuntimeError('offline network forbidden')
    def record(name,ok):cases.append(dict(id=name,status='PASS' if ok else 'FAIL'))
    connection=Connection(host='offline.invalid',autocommit=False,defer_connect=True)
    store=MySQLRunStore(connection);packets=[];commands=[]
    def response(status):packets.append(MysqlPacket(b'\x00\x00\x00'+struct.pack('<HH',status,0),'utf8'))
    connection._execute_command=lambda command,sql:commands.append(sql)
    connection._read_packet=lambda:packets.pop(0)
    with patch.object(socket.socket,'connect',deny),patch.object(socket.socket,'connect_ex',deny),patch('socket.create_connection',deny):
        response(0);connection._read_ok_packet();store.assert_transaction_session(active=False)
        record('actual_OK_idle_non_autocommit',connection.get_autocommit() is False and connection.server_status==0)
        response(1);connection.begin();store.assert_transaction_session(active=True)
        record('actual_BEGIN_OK_enters_transaction',commands[-1]=='BEGIN' and connection.server_status==1)
        response(9);connection._read_ok_packet();store.assert_transaction_session(active=True)
        record('actual_OK_unrelated_flag_preserves_active',connection.server_status==9)
        response(0);connection.commit()
        try:store.assert_transaction_session(active=True);blocked=False
        except ContractError:blocked=True
        record('actual_COMMIT_OK_rejects_active_guard',blocked and commands[-1]=='COMMIT')
        response(1);connection.begin();response(0);connection.rollback()
        try:store.assert_transaction_session(active=True);blocked=False
        except ContractError:blocked=True
        record('actual_ROLLBACK_OK_rejects_active_guard',blocked and commands[-1]=='ROLLBACK')
        response(3);connection._read_ok_packet()
        try:store.assert_transaction_session(active=True);blocked=False
        except ContractError:blocked=True
        record('actual_OK_autocommit_active_rejected',blocked and connection.get_autocommit() is True)
        primary=RuntimeError('synthetic response lost')
        connection._read_packet=lambda:(_ for _ in ()).throw(primary)
        commands.clear();body_entered=False;propagated=False
        try:
            with transaction(connection):
                body_entered=True
        except RuntimeError as error:
            propagated=error is primary
        record('actual_BEGIN_response_loss_helper_closes_primary',
               propagated and not body_entered and connection._closed and commands==['BEGIN'])
    paths=[Path(__file__).resolve(),ROOT/'templates/databricks/overseas_cdc/mysql_run_store.py',ROOT/'templates/databricks/overseas_cdc/contracts.py',ROOT/'templates/databricks/tests/test_schema_transaction_state.py']
    value=dict(executed_at=datetime.now(timezone.utc).isoformat(),scope=SCOPE,status='PASS' if len(cases)==7 and all(c['status']=='PASS' for c in cases) and not attempts else 'FAIL',
        versions={'PyMySQL':importlib.metadata.version('PyMySQL')},network_attempts=len(attempts),cases=cases,
        source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in paths},
        installed_client_sha256={name:sha256((deps/name).read_bytes()).hexdigest() for name in ['pymysql/connections.py','pymysql/protocol.py','pymysql/constants/SERVER_STATUS.py']},
        not_proven=['Authentic server/TLS/active locks or nontransactional tables','Driver SELECT EOF status freshness and arbitrary implicit-commit SQL','Reconnect/connection death/real metadata partial commit and all-writer isolation','Cloud/G1-G10 acceptance'])
    out.mkdir(parents=True,exist_ok=True);(out/'mysql_transaction_offline_result.json').write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps(value,ensure_ascii=False));return 0 if value['status']=='PASS' else 1
if __name__=='__main__':sys.exit(main())
