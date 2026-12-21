"""Cloud runtime ASSEMBLY candidate, not approved registry or full integration.

Externally approved bootstrap must supply expected_digest from a separate trust
root, not DAG conf/XCom/self-declared manifest. from_bytes verifies content, NOT
authorization. Schema InputAuthority/remote entry/publication remain missing.
No module-level Airflow/SDK/network import. No credentials in release/config/XCom.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import re
from urllib.parse import urlsplit

from .contracts import ContractError,strict_json
from .remote_jobs import JobBinding,canonical
from .remote_release import RemoteRelease
from .cloud_schedule import DirectorySpec,HourlyRequest,MySQLScheduleStore,RemoteHourlyController,object_bytes,DirectoryPending
from .mysql_run_store import MySQLRunStore
from .mysql_tls import close_quietly,connect_mysql
from .databricks_rest import DatabricksRestClient


def digest(value):
    if not isinstance(value,str) or not re.fullmatch('[0-9a-f]{64}',value):
        raise ContractError('fixed artifact SHA256 required')


def hostname(value):
    if not isinstance(value,str) or len(value)>253 or not re.fullmatch('[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?',value) or any(not label or len(label)>63 or label.startswith('-') or label.endswith('-') for label in value.split('.')):
        raise ContractError('canonical approved DNS hostname required')


@dataclass(frozen=True)
class RuntimeSpec:
    dag_id: str
    timezone: str
    region: str
    release_digest: str
    config_digest: str
    metastore_id: str
    target_tables: tuple[str,...]
    directories: tuple[DirectorySpec,...]
    databricks_host: str
    databricks_conn_id: str
    mysql_host: str
    mysql_port: int
    ledger_database: str
    mysql_conn_id: str
    mysql_ca_digest: str
    aws_conn_id: str

    def __post_init__(self):
        for d in (self.release_digest,self.config_digest,self.mysql_ca_digest):digest(d)
        HourlyRequest(self.dag_id,'validation','2000010100','2000010100',self.timezone,'0'*64)
        if not isinstance(self.region,str) or not re.fullmatch('[a-z]{2}(?:-[a-z]+)+-[0-9]',self.region):
            raise ContractError('fixed AWS region required')
        for v in (self.databricks_conn_id,self.mysql_conn_id,self.aws_conn_id):
            if not isinstance(v,str) or not re.fullmatch('[A-Za-z0-9_.-]{1,128}',v):raise ContractError('fixed Connection id required')
        if len({self.databricks_conn_id,self.mysql_conn_id,self.aws_conn_id})!=3:
            raise ContractError('separate Connection identities required')
        hostname(self.mysql_host)
        if type(self.mysql_port) is not int or not 1<=self.mysql_port<=65535 or not isinstance(self.ledger_database,str) or not re.fullmatch('[A-Za-z][A-Za-z0-9_]{0,63}',self.ledger_database):
            raise ContractError('fixed dedicated ledger endpoint/database required')
        if self.ledger_database.lower() in ('airflow','cdc_manager','mysql','sys','information_schema','performance_schema'):
            raise ContractError('execution ledger cannot use known platform/source metadata database')
        parsed=urlsplit(self.databricks_host)
        hostname(parsed.hostname)
        if self.databricks_host!='https://'+parsed.hostname:
            raise ContractError('canonical Databricks HTTPS host, no path/credentials/port')
        JobBinding(region=self.region,dag_id=self.dag_id,hour='2000010100',release_digest=self.release_digest,job_id=1,
            target_tables=self.target_tables,config_digest=self.config_digest,readiness_digest='0'*64,schema_snapshot_digest='0'*64,
            workspace_id=1,metastore_id=self.metastore_id)
        if not isinstance(self.directories,tuple) or not self.directories or any(not isinstance(d,DirectorySpec) for d in self.directories) or {d.kind for d in self.directories}!={'business','schema'} or len({(d.bucket,d.root) for d in self.directories})!=len(self.directories):
            raise ContractError('explicit distinct business/schema data directories required')

    def document(self):
        # Export detached content; frozen dataclasses still expose mutable __dict__.
        # Never let a document edit change an already validated directory scope.
        return dict(self.__dict__,directories=[dict(d.__dict__) for d in self.directories])

    @property
    def digest(self):return sha256(canonical(self.document()).encode('utf-8')).hexdigest()

    @classmethod
    def from_bytes(cls,raw,expected_digest):
        digest(expected_digest)
        if not isinstance(raw,bytes) or len(raw)>1024*1024 or sha256(raw).hexdigest()!=expected_digest:
            raise ContractError('externally approved runtime bytes mismatch')
        try:
            value=strict_json(raw)
            if not isinstance(value,dict) or set(value)!=set(cls.__dataclass_fields__):raise ValueError()
            value['target_tables']=tuple(value['target_tables'])
            value['directories']=tuple(DirectorySpec(**d) for d in value['directories'])
            result=cls(**value)
            if canonical(result.document()).encode('utf-8')!=raw:raise ValueError()
            return result
        except (ValueError,TypeError,KeyError,AttributeError):
            raise ContractError('invalid canonical approved runtime document') from None


class AirflowDependencies:
    def connection(self,conn_id):
        from airflow.sdk import Connection
        return Connection.get(conn_id) # only at task runtime, never scheduler parse
    def mysql(self,**kwargs):return connect_mysql(**kwargs)
    def databricks(self,**kwargs):return DatabricksRestClient.oauth_m2m(**kwargs)
    def s3(self,conn_id,region):
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        return S3Hook(aws_conn_id=conn_id,region_name=region).get_conn()


def credentials(connection,*,kind,host,database=None,port=None):
    # Restrict extra fields that could override pinned endpoint/auth/TLS. This
    # minimal Connection contract must be validated against the chosen provider.
    try:
        expected_type='mysql' if kind=='mysql' else 'databricks'
        if (connection.conn_type!=expected_type or connection.host!=host or connection.extra_dejson!={} or
            (kind=='mysql' and (connection.schema!=database or type(connection.port) is not int or connection.port!=port)) or
            (kind=='databricks' and (connection.schema not in (None,'') or connection.port is not None))):
            raise ValueError()
        user,password=connection.login,connection.password
        if any(not isinstance(v,str) or not v or any(ord(c)<32 or ord(c)==127 for c in v) for v in (user,password)):
            raise ValueError()
        return user,password
    except Exception:
        raise ContractError('Secret Backend Connection mismatches approved minimal endpoint/auth contract') from None


@contextmanager
def _assemble(*,spec,release_bytes,config_bytes,ca_bytes,authority,dependencies=None,workflow=False):
    """Explicit candidate for an independently approved registry to call.

    A supplied spec/content hash is NOT approval. Deployment ACL, actual region,
    endpoint identity, migration isolation and Cloud BOM remain real gates.
    Authority object is fixed deployed code, never caller import path/flag.
    """
    mysql=s3=None
    try:
        if not isinstance(spec,RuntimeSpec):raise ContractError('externally approved RuntimeSpec required')
        if workflow:
            from job_workflow_candidate.release import WorkflowRelease
            from job_workflow_candidate.cloud import WorkflowHourlyController,validate_workflow_mapping
            release=WorkflowRelease.from_bytes(release_bytes,spec.release_digest)
            validate_workflow_mapping(release,config_bytes,spec.target_tables)
            if release.databricks_host!=spec.databricks_host:raise ContractError('workflow host differs from runtime')
            controller_type=WorkflowHourlyController
        else:
            release=RemoteRelease.from_bytes(release_bytes,spec.release_digest)
            controller_type=RemoteHourlyController
        if release.region!=spec.region:raise ContractError('release region differs from fixed runtime')
        if sha256(object_bytes(config_bytes)).hexdigest()!=spec.config_digest:
            raise ContractError('approved config bytes mismatch')
        if not isinstance(ca_bytes,bytes) or sha256(ca_bytes).hexdigest()!=spec.mysql_ca_digest:
            raise ContractError('approved CA bytes mismatch')
        if not callable(getattr(authority,'capture_and_publish',None)):
            raise ContractError('schema ingestion/coverage/immutable-input authority not implemented')
        deps=dependencies or AirflowDependencies()
        # Resolve BOTH identities before making any network connection.
        mysql_user,mysql_password=credentials(deps.connection(spec.mysql_conn_id),kind='mysql',host=spec.mysql_host,database=spec.ledger_database,port=spec.mysql_port)
        client_id,client_secret=credentials(deps.connection(spec.databricks_conn_id),kind='databricks',host=spec.databricks_host)
        mysql=deps.mysql(host=spec.mysql_host,port=spec.mysql_port,database=spec.ledger_database,user=mysql_user,password=mysql_password,
            ca_bytes=ca_bytes,ca_digest=spec.mysql_ca_digest)
        client=deps.databricks(host=spec.databricks_host,workspace_id=release.workspace_id,job_id=release.job_id,
            settings_digest=sha256(canonical(release.settings()).encode()).hexdigest() if workflow else release.settings_digest,client_id=client_id,client_secret=client_secret)
        s3=deps.s3(spec.aws_conn_id,spec.region)
        if getattr(getattr(s3,'meta',None),'region_name',None)!=spec.region:
            raise ContractError('S3 client region differs from fixed runtime')
        yield controller_type(deployment_digest=spec.digest,release=release,config_bytes=config_bytes,
            metastore_id=spec.metastore_id,target_tables=spec.target_tables,directories=spec.directories,
            slots=MySQLScheduleStore(mysql),runs=MySQLRunStore(mysql),client=client,s3=s3,authority=authority,
            expected_dag_id=spec.dag_id,expected_timezone=spec.timezone)
    except DirectoryPending:
        raise # sensor may reschedule only exact missing done before slot freeze
    except Exception:
        raise ContractError('Cloud runtime assembly/task failed; credentials and backend errors redacted; leases retained') from None
    finally:
        close_quietly(s3);close_quietly(mysql)


@contextmanager
def assemble(*,spec,release_bytes,config_bytes,ca_bytes,authority,dependencies=None):
    """Legacy explicit entry; cannot silently consume WorkflowRelease bytes."""
    with _assemble(spec=spec,release_bytes=release_bytes,config_bytes=config_bytes,ca_bytes=ca_bytes,
        authority=authority,dependencies=dependencies) as controller:
        yield controller


@contextmanager
def assemble_workflow(*,spec,release_bytes,config_bytes,ca_bytes,authority,dependencies=None):
    """Explicit preferred workflow candidate; default runtime is still UNWIRED."""
    with _assemble(spec=spec,release_bytes=release_bytes,config_bytes=config_bytes,ca_bytes=ca_bytes,
        authority=authority,dependencies=dependencies,workflow=True) as controller:
        yield controller
