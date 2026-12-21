"""DB-API MySQL 8 execution ledger candidate, not Cloud integration certified.

Deploy the separate SQL migration explicitly. A dedicated DictCursor connection,
autocommit=False, TLS and a shared regional database are required. Never use the
Airflow metadata DB or cdc-manager readiness tables. No automatic lease expiry.
All entry points must cooperate; these locks cannot fence an unauthorized writer.
"""
from __future__ import annotations
from hashlib import sha256
import json

from .contracts import ContractError, transaction
from .remote_jobs import JobBinding, RunRecord, canonical


def digest(value):
    if not isinstance(value,str) or len(value)!=64 or any(c not in '0123456789abcdef' for c in value):
        raise ContractError('SHA256 required')
    return value


class MySQLRunStore:
    def __init__(self, connection):
        self.connection=connection

    @staticmethod
    def _decode(row):
        if not isinstance(row,dict):raise ContractError('ledger row missing; DictCursor required')
        try:
            data=json.loads(row['binding_json'])
            data['target_tables']=tuple(data['target_tables'])
            binding=JobBinding(**data)
        except (TypeError,ValueError,KeyError):
            raise ContractError('invalid immutable ledger binding') from None
        if binding.workspace_id!=row['workspace_id']:
            raise ContractError('ledger workspace identity mismatch')
        if binding.digest!=row['binding_digest'] or canonical(binding.__dict__)!=row['binding_json']:
            raise ContractError('immutable ledger binding digest/canonical mismatch')
        record=RunRecord(binding,row['run_id'],row['status'])
        if record.status not in ('INTENT','SUBMITTED','REMOTE_SUCCEEDED','FAILED','VERIFIED'):
            raise ContractError('invalid persisted ledger status')
        if record.run_id is not None and (type(record.run_id) is not int or record.run_id<1):
            raise ContractError('invalid persisted run id')
        if (record.status=='INTENT')!=(record.run_id is None):
            raise ContractError('ledger run id/state mismatch')
        proof=row.get('evidence_digest')
        if record.status=='VERIFIED':digest(proof)
        elif proof is not None:raise ContractError('unverified ledger has completion proof')
        return record

    @staticmethod
    def _read(cur,key):
        cur.execute('SELECT * FROM cdc_cloud_run WHERE binding_digest=%s FOR UPDATE',(key,))
        return MySQLRunStore._decode(cur.fetchone())

    @staticmethod
    def _keys(binding):
        return sorted((sha256(identity.encode()).hexdigest(),identity) for identity in binding.lease_keys)

    @staticmethod
    def _owned(cur,record,create=False):
        """Lock sorted physical identities; collision/error rolls back every claim."""
        for key,identity in MySQLRunStore._keys(record.binding):
            if create:
                cur.execute('INSERT INTO cdc_cloud_target_lease (lease_key,target_identity,owner_binding) '
                            'VALUES (%s,%s,NULL) ON DUPLICATE KEY UPDATE lease_key=lease_key',(key,identity))
            cur.execute('SELECT * FROM cdc_cloud_target_lease WHERE lease_key=%s FOR UPDATE',(key,))
            row=cur.fetchone()
            if not isinstance(row,dict) or row['target_identity']!=identity:
                raise ContractError('physical lease missing or hash collision')
            owner=row['owner_binding']
            if owner!=record.binding.digest:
                if create and owner is None:
                    cur.execute('UPDATE cdc_cloud_target_lease SET owner_binding=%s WHERE lease_key=%s '
                                'AND owner_binding IS NULL',(record.binding.digest,key))
                    if cur.rowcount!=1:raise ContractError('atomic lease claim failed')
                else:raise ContractError('target ownership conflict/loss; no submit or release')

    def bind_and_lease(self,binding):
        with transaction(self.connection),self.connection.cursor() as cur:
            # Existing INTENT already owned every lease in its original transaction.
            # It may represent an accepted HTTP request: never re-acquire lost leases.
            cur.execute('SELECT * FROM cdc_cloud_run WHERE binding_digest=%s FOR UPDATE',(binding.digest,))
            row=cur.fetchone()
            created=row is None
            if created:
                cur.execute('INSERT INTO cdc_cloud_run (binding_digest,binding_json,workspace_id,status) '
                            "VALUES (%s,%s,%s,'INTENT')",
                            (binding.digest,canonical(binding.__dict__),binding.workspace_id))
                record=self._read(cur,binding.digest)
            else:
                record=self._decode(row)
            if record.binding!=binding:raise ContractError('immutable binding collision')
            if record.status=='VERIFIED':return record  # never re-acquire a completed lease
            self._owned(cur,record,create=created)
            return record

    def assert_transaction_session(self, *, active):
        """Pinned PyMySQL session-state observation, not a lock/auth proof.

        Dedicated non-autocommit connection only. PyMySQL BEGIN/COMMIT/ROLLBACK
        and UPDATE OK responses carry server_status; reject absent/invalid state.
        Caller must prohibit arbitrary SQL, implicit-commit DDL, reconnect and
        concurrent use on this session. This does not authenticate the server,
        guarantee lock retention or prove real MySQL integration/isolation.
        """
        get_mode=getattr(self.connection,'get_autocommit',None)
        if not callable(get_mode) or get_mode() is not False:
            raise ContractError('dedicated non-autocommit publication session required')
        status=getattr(self.connection,'server_status',None)
        if type(status) is not int or not 0 <= status <= 65535 or status & 2:
            raise ContractError('exact non-autocommit driver server status required')
        if type(active) is not bool or bool(status & 1) is not active:
            raise ContractError('publication session transaction state mismatch')

    def assert_prewrite_owner_cursor(self,cur,binding,run_id):
        """Caller-owned transaction: lock ledger then sorted leases, no commit/begin.

        Cursor must belong to this store's dedicated non-autocommit connection.
        Caller retains its transaction through publication. This is cooperative
        database ownership only, never remote authorization or physical fencing.
        No lease acquisition/reclaim, nested transaction or lifecycle mutation.
        """
        if not isinstance(binding,JobBinding) or type(run_id) is not int or not 1 <= run_id <= 2**63-1:
            raise ContractError('exact binding and bounded persisted Job run id required')
        if getattr(cur,'connection',None) is not self.connection:
            raise ContractError('owner cursor must share the publication/store session')
        self.assert_transaction_session(active=True)
        record=self._read(cur,binding.digest)
        if record.binding!=binding or record.run_id!=run_id or record.status!='SUBMITTED':
            raise ContractError('prewrite requires exact SUBMITTED binding/run; no adoption or write')
        self._owned(cur,record)
        return record

    def assert_prewrite_owner(self,binding,run_id):
        """Read-only cooperative guard. Never acquire/reclaim a lease from a writer.

        Not an external-writer fence or permission/authentication proof. Locks are
        released before Delta SQL; Run As ACL and all-writer cooperation are required.
        Never call this transaction-owning method inside a publication transaction.
        """
        with transaction(self.connection),self.connection.cursor() as cur:
            return self.assert_prewrite_owner_cursor(cur,binding,run_id)

    def assert_startup_owner(self,binding,run_id):
        """Read-only startup handshake; INTENT may wait, never adopt/record a run.

        This is weaker than the mandatory final prewrite guard: it grants NO
        write authorization. Remote API identity must be checked by the caller.
        Missing/lost ownership, other run and any terminal state fail immediately.
        """
        if not isinstance(binding,JobBinding) or type(run_id) is not int or run_id<1:
            raise ContractError('exact startup binding and positive Job run id required')
        with transaction(self.connection),self.connection.cursor() as cur:
            record=self._read(cur,binding.digest)
            if record.binding!=binding or record.status not in ('INTENT','SUBMITTED'):
                raise ContractError('startup binding/terminal conflict; no wait or write')
            if record.status=='SUBMITTED' and record.run_id!=run_id:
                raise ContractError('startup remote run conflicts with registered run; no adoption')
            self._owned(cur,record)
            return record

    def record_run(self,binding_digest,run_id):
        digest(binding_digest)
        if type(run_id) is not int or run_id<1:raise ContractError('positive remote run id required')
        with transaction(self.connection),self.connection.cursor() as cur:
            record=self._read(cur,binding_digest)
            if record.run_id is not None:
                if record.run_id!=run_id:raise ContractError('remote id CAS conflict; ownership retained')
                if record.status!='VERIFIED':self._owned(cur,record)
                return record  # terminal/verified never regress to SUBMITTED
            self._owned(cur,record)
            cur.execute("UPDATE cdc_cloud_run SET run_id=%s,status='SUBMITTED' "
                        "WHERE binding_digest=%s AND run_id IS NULL AND status='INTENT'",(run_id,binding_digest))
            if cur.rowcount!=1:raise ContractError('run id CAS failed')
            return self._read(cur,binding_digest)

    def record_terminal(self,binding_digest,status):
        digest(binding_digest)
        if status not in ('REMOTE_SUCCEEDED','FAILED'):raise ContractError('unsupported terminal transition')
        with transaction(self.connection),self.connection.cursor() as cur:
            record=self._read(cur,binding_digest)
            if record.status=='VERIFIED':
                if status!='REMOTE_SUCCEEDED':raise ContractError('verified terminal conflict')
                return record
            self._owned(cur,record)
            if record.status==status:return record
            if record.status!='SUBMITTED':raise ContractError('terminal state regression/conflict')
            cur.execute('UPDATE cdc_cloud_run SET status=%s WHERE binding_digest=%s AND status=%s',
                        (status,binding_digest,'SUBMITTED'))
            if cur.rowcount!=1:raise ContractError('terminal CAS failed')
            return self._read(cur,binding_digest)

    def complete_and_release(self,binding_digest,evidence_digest):
        digest(binding_digest);digest(evidence_digest)
        with transaction(self.connection),self.connection.cursor() as cur:
            record=self._read(cur,binding_digest)
            if record.status=='VERIFIED':
                cur.execute('SELECT evidence_digest FROM cdc_cloud_run WHERE binding_digest=%s',(binding_digest,))
                if cur.fetchone()['evidence_digest']!=evidence_digest:
                    raise ContractError('completion evidence immutable conflict')
                return record
            if record.status!='REMOTE_SUCCEEDED':raise ContractError('verified proof requires remote success')
            self._owned(cur,record)
            # A rollback after any release restores all leases AND the prior run state.
            for key,_ in self._keys(record.binding):
                cur.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL '
                            'WHERE lease_key=%s AND owner_binding=%s',(key,binding_digest))
                if cur.rowcount!=1:raise ContractError('lease release CAS failed')
            cur.execute("UPDATE cdc_cloud_run SET status='VERIFIED',evidence_digest=%s "
                        "WHERE binding_digest=%s AND status='REMOTE_SUCCEEDED'",(evidence_digest,binding_digest))
            if cur.rowcount!=1:raise ContractError('completion CAS failed')
            return self._read(cur,binding_digest)
