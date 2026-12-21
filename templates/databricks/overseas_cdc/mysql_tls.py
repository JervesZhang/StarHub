"""PyMySQL1.1.2 TLS-only connection candidate; real MySQL/Cloud not certified.

Uses the reviewed protected authentication hook to reject a server lacking SSL
BEFORE any authentication response. Exact PyMySQL pin is mandatory in deployment;
a TLS context alone does not certify no fallback. No automatic reconnect/retry.
"""
from hashlib import sha256
import ssl
from .contracts import ContractError


def close_quietly(resource):
    if resource is not None:
        try:resource.close()
        except BaseException:pass # cleanup must not disclose secrets or mask original failure


def tls_context(ca_bytes,expected_digest):
    if not isinstance(ca_bytes,bytes) or not ca_bytes or len(ca_bytes)>1024*1024 or sha256(ca_bytes).hexdigest()!=expected_digest:
        raise ContractError('approved CA bytes mismatch')
    try:
        ctx=ssl.create_default_context(cadata=ca_bytes.decode('ascii'))
        ctx.minimum_version=ssl.TLSVersion.TLSv1_2
        ctx.check_hostname=True;ctx.verify_mode=ssl.CERT_REQUIRED
        return ctx
    except Exception:
        raise ContractError('approved MySQL CA cannot construct strict TLS context') from None


def tls_connection_class(base,ssl_capability):
    # Caller supplies reviewed PyMySQL Connection and CLIENT.SSL; exposed for
    # synthetic and real-client offline tests, NOT arbitrary plugin deployment.
    class RequiredTLSConnection(base):
        def _request_authentication(self):
            ctx=getattr(self,'ctx',None)
            if (not self.ssl or not self.server_capabilities & ssl_capability or
                not isinstance(ctx,ssl.SSLContext) or not ctx.check_hostname or ctx.verify_mode!=ssl.CERT_REQUIRED or
                ctx.minimum_version<ssl.TLSVersion.TLSv1_2):
                raise ContractError('MySQL TLS capability/verification required before authentication')
            return super()._request_authentication()
    return RequiredTLSConnection


def configure_utc_session(connection):
    """Bootstrap a dedicated session before returning it to Cloud or Worker.

    Inspect the SET OK status before SELECT: pinned PyMySQL SELECT EOF does not
    refresh Connection.server_status. This is session hygiene, not lock proof,
    server authentication, or real MySQL/Cloud acceptance.
    """
    with connection.cursor() as cur:
        cur.execute("SET SESSION time_zone='+00:00'")
        status=getattr(connection,'server_status',None)
        if (connection.get_autocommit() is not False or type(status) is not int or
            not 0<=status<=65535 or status & 3): # IN_TRANS=1, AUTOCOMMIT=2
            raise ContractError('MySQL UTC bootstrap requires an idle non-autocommit SET OK response')
        cur.execute('SELECT @@session.time_zone AS time_zone, @@session.autocommit AS autocommit')
        row=cur.fetchone()
        if (not isinstance(row,dict) or row.get('time_zone')!='+00:00' or
            type(row.get('autocommit')) is not int or row['autocommit']!=0):
            raise ContractError('MySQL UTC/non-autocommit session readback mismatch')


def connect_mysql(*,host,port,database,user,password,ca_bytes,ca_digest):
    connection=None
    try:
        import importlib.metadata
        if importlib.metadata.version('PyMySQL')!='1.1.2':
            raise ContractError('reviewed PyMySQL1.1.2 candidate required; repin needs review')
        from pymysql.connections import Connection
        from pymysql.constants import CLIENT
        from pymysql.cursors import DictCursor
        cls=tls_connection_class(Connection,CLIENT.SSL)
        connection=cls(host=host,port=port,database=database,user=user,password=password,
            ssl=tls_context(ca_bytes,ca_digest),charset='utf8mb4',cursorclass=DictCursor,autocommit=False,
            local_infile=False,connect_timeout=15,read_timeout=60,write_timeout=60,defer_connect=True)
        connection.connect() # authentication hook prevents non-TLS capability downgrade
        sock=connection._sock # reviewed protected interface, not vendor-independent API
        if not isinstance(sock,ssl.SSLSocket) or not sock.cipher() or sock.version() not in ('TLSv1.2','TLSv1.3'):
            raise ContractError('MySQL connection did not establish approved TLS')
        configure_utc_session(connection)
        return connection
    except BaseException as error:
        close_quietly(connection)
        if not isinstance(error,Exception):raise # task interruption preserved after cleanup
        raise ContractError('MySQL strict TLS connection failed; no insecure/reconnect fallback') from None
