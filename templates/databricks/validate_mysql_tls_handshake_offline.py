"""Real OpenSSL MemoryBIO handshakes with ephemeral PKI; NO sockets/MySQL/Cloud.

A mock wrap_socket bridge calls the real strict context.wrap_bio and completes a
real in-memory TLS handshake before the real PyMySQL auth method can continue.
This is not an SSLSocket, real server identity, authentication or integration gate.
"""
import argparse
from datetime import datetime,timedelta,timezone
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import socket
import ssl
import sys
import tempfile
import warnings
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[2]


def handshake(client_context,server_context,hostname):
    ci,co,si,so=(ssl.MemoryBIO() for _ in range(4))
    client=client_context.wrap_bio(ci,co,server_side=False,server_hostname=hostname)
    server=server_context.wrap_bio(si,so,server_side=True)
    cd=sd=False
    for _ in range(64):
        if not cd:
            try:client.do_handshake();cd=True
            except ssl.SSLWantReadError:pass
        raw=co.read()
        if raw:si.write(raw)
        if not sd:
            try:server.do_handshake();sd=True
            except ssl.SSLWantReadError:pass
        raw=so.read()
        if raw:ci.write(raw)
        if cd and sd:
            client.write(b'local-tls-probe');si.write(co.read())
            if server.read(64)!=b'local-tls-probe':raise RuntimeError('TLS application data mismatch')
            if not client.cipher() or not client.getpeercert():raise RuntimeError('TLS identity/cipher absent')
            return client.version()
    raise RuntimeError('bounded MemoryBIO handshake did not finish')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();out=args.output_dir.resolve();deps=args.dependency_dir.resolve()
    if not out.is_relative_to(ROOT):parser.error('workspace evidence output required')
    sys.path[:0]=[str(deps),str(ROOT/'templates/databricks')]
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes,serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID
    from pymysql.connections import Connection
    from pymysql.constants import CLIENT
    from overseas_cdc.mysql_tls import tls_context,tls_connection_class
    if importlib.metadata.version('PyMySQL')!='1.1.2':raise RuntimeError('reviewed client pin mismatch')
    out.mkdir(parents=True,exist_ok=True);cases=[];attempts=[]
    def deny(*args,**kwargs):attempts.append('DENIED');raise RuntimeError('socket/network forbidden')
    def case(identity,call):
        try:detail=call();cases.append(dict(id=identity,status='PASS',**(detail or {})))
        except Exception as error:cases.append(dict(id=identity,status='FAIL',error_type=type(error).__name__))
    now=datetime.now(timezone.utc)
    def ca(name):
        key=rsa.generate_private_key(public_exponent=65537,key_size=2048)
        subject=x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,name)])
        cert=(x509.CertificateBuilder().subject_name(subject).issuer_name(subject).public_key(key.public_key())
              .serial_number(x509.random_serial_number()).not_valid_before(now-timedelta(days=2)).not_valid_after(now+timedelta(days=10))
              .add_extension(x509.BasicConstraints(ca=True,path_length=0),critical=True)
              .add_extension(x509.KeyUsage(digital_signature=True,content_commitment=False,key_encipherment=False,
                  data_encipherment=False,key_agreement=False,key_cert_sign=True,crl_sign=True,encipher_only=None,decipher_only=None),critical=True)
              .sign(key,hashes.SHA256()))
        return key,cert
    authority_key,authority_cert=ca('ephemeral-local-root');_,other_ca=ca('other-local-root')
    pem=authority_cert.public_bytes(serialization.Encoding.PEM)
    other_pem=other_ca.public_bytes(serialization.Encoding.PEM)
    client=tls_context(pem,sha256(pem).hexdigest())
    # Keys never enter the saved evidence. Explicit verified workspace temp path.
    with tempfile.TemporaryDirectory(prefix='ephemeral_pki_',dir=out) as temporary:
        temp=Path(temporary).resolve()
        if not temp.is_relative_to(out):raise RuntimeError('unsafe ephemeral PKI directory')
        def server(name,start,end,version=ssl.TLSVersion.TLSv1_2):
            key=rsa.generate_private_key(public_exponent=65537,key_size=2048)
            cert=(x509.CertificateBuilder().subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,'mysql.offline.invalid')]))
                  .issuer_name(authority_cert.subject).public_key(key.public_key()).serial_number(x509.random_serial_number())
                  .not_valid_before(start).not_valid_after(end).add_extension(x509.BasicConstraints(ca=False,path_length=None),critical=True)
                  .add_extension(x509.SubjectAlternativeName([x509.DNSName('mysql.offline.invalid')]),critical=False)
                  .add_extension(x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]),critical=False)
                  .sign(authority_key,hashes.SHA256()))
            cert_path=temp/(name+'.pem');key_path=temp/(name+'.key')
            cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
            key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()))
            ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            with warnings.catch_warnings():
                warnings.simplefilter('ignore',DeprecationWarning)
                ctx.minimum_version=ctx.maximum_version=version
            ctx.load_cert_chain(cert_path,key_path)
            return ctx
        valid=server('valid',now-timedelta(days=1),now+timedelta(days=1))
        expired=server('expired',now-timedelta(days=3),now-timedelta(days=1))
        future=server('future',now+timedelta(days=1),now+timedelta(days=2))
        modern=server('tls13',now-timedelta(days=1),now+timedelta(days=1),ssl.TLSVersion.TLSv1_3)
        legacy=server('tls11',now-timedelta(days=1),now+timedelta(days=1),ssl.TLSVersion.TLSv1_1)
        def accept(context,expected):
            version=handshake(client,context,'mysql.offline.invalid')
            if version!=expected:raise AssertionError('unexpected TLS version')
            return dict(negotiated_version=version,application_data_verified=True)
        def reject(context,host='mysql.offline.invalid',client_context=client,expected_code=None):
            try:handshake(client_context,context,host)
            except ssl.SSLCertVerificationError as error:
                if expected_code is not None and error.verify_code!=expected_code:raise AssertionError('unexpected certificate failure')
                return dict(rejected=True,verify_code=error.verify_code)
            except ssl.SSLError:
                if expected_code is not None:raise AssertionError('did not reach certificate validation')
                return dict(rejected=True,scope='protocol_negotiation_failed_not_specific_peer_error')
            raise AssertionError('invalid peer/protocol accepted')
        with patch('socket.socket',side_effect=deny),patch('socket.create_connection',side_effect=deny),patch('socket.getaddrinfo',side_effect=deny):
            case('trusted_hostname_TLS12_application_data',lambda:accept(valid,'TLSv1.2'))
            case('trusted_hostname_TLS13_application_data',lambda:accept(modern,'TLSv1.3'))
            case('wrong_hostname_rejected',lambda:reject(valid,host='wrong.offline.invalid',expected_code=62))
            case('untrusted_CA_rejected',lambda:reject(valid,client_context=tls_context(other_pem,sha256(other_pem).hexdigest()),expected_code=20))
            case('expired_certificate_rejected',lambda:reject(expired,expected_code=10))
            case('not_yet_valid_certificate_rejected',lambda:reject(future,expected_code=9))
            case('TLS11_only_peer_not_negotiated',lambda:reject(legacy))
            def parent_auth(host,should_succeed):
                cls=tls_connection_class(Connection,CLIENT.SSL)
                conn=cls(host=host,user='synthetic',password='synthetic',ssl=client,defer_connect=True)
                conn.server_version='8.0.36';conn.server_capabilities=CLIENT.SSL|CLIENT.PROTOCOL_41|CLIENT.SECURE_CONNECTION
                conn.salt=b'x'*20;conn._auth_plugin_name='mysql_native_password'
                sizes=[];established=[];events=[]
                class StopAfterAuth(Exception):pass
                class SyntheticStream:
                    def makefile(self,*args):return None
                def write(data):
                    sizes.append(len(data));events.append('ssl_request' if len(sizes)==1 else 'auth')
                    if len(sizes)>1:
                        if not established:raise AssertionError('auth before verified TLS')
                        raise StopAfterAuth()
                def wrap(context,sock,*,server_hostname):
                    events.append('handshake_start')
                    established.append(handshake(context,valid,server_hostname));events.append('handshake_verified')
                    return SyntheticStream()
                conn.write_packet=write
                with patch.object(ssl.SSLContext,'wrap_socket',wrap):
                    try:conn._request_authentication()
                    except StopAfterAuth:
                        if not should_succeed:raise AssertionError('invalid TLS reached auth')
                    except ssl.SSLCertVerificationError:
                        if should_succeed:raise
                expected=['ssl_request','handshake_start','handshake_verified','auth'] if should_succeed else ['ssl_request','handshake_start']
                if events!=expected or sizes[:1]!=[32] or bool(established)!=should_succeed:raise AssertionError('auth/TLS sequence mismatch')
                return dict(events=events,packet_sizes=sizes,scope='real_parent_and_MemoryBIO_mock_socket_NO_MYSQL_AUTH')
            case('real_PyMySQL_auth_only_after_verified_MemoryBIO_TLS',lambda:parent_auth('mysql.offline.invalid',True))
            case('real_PyMySQL_wrong_hostname_stops_before_auth',lambda:parent_auth('wrong.offline.invalid',False))
    paths=[Path(__file__).resolve(),ROOT/'templates/databricks/overseas_cdc/mysql_tls.py',ROOT/'docs/review_evidence_20261214/python_ssl_reference.html',ROOT/'docs/review_evidence_20261214/pymysql_112_connections.py']
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),scope='REAL_OPENSSL_MEMORYBIO_EPHEMERAL_PKI_NO_NETWORK_NO_MYSQL_NO_CLOUD',
        status='PASS' if len(cases)==9 and all(c['status']=='PASS' for c in cases) and not attempts else 'FAIL',cases=cases,
        production_acceptance='NOT_ACCEPTED',network_attempts=len(attempts),private_keys_retained=False,
        environment=dict(python=sys.version.split()[0],openssl=ssl.OPENSSL_VERSION,cryptography=importlib.metadata.version('cryptography'),pymysql=importlib.metadata.version('PyMySQL')),
        source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in paths},
        limitations=['NO actual SSLSocket or real MySQL protocol/auth','NO deployed hostname/CA rotation/Secret Backend','NO real integration gates passed'])
    (out/'mysql_tls_handshake_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k!='source_sha256'},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__=='__main__':sys.exit(main())
