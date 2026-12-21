"""Persistent hourly scheduling candidate; NOT a deployable Cloud integration.

A separate execution slot freezes a DAG Run before any remote HTTP submission.
InputAuthority is an unimplemented integration boundary: it must authenticate the
approved release/config, ingest source schema, prove coverage/baseline/freeze and
publish immutable digest-addressed inputs accessible to the remote writer. Merely
returning canonical JSON does not prove those guarantees. No local dbt execution,
Manager readiness lookup, automatic cancellation, repair or completion release.
"""
from __future__ import annotations
from dataclasses import dataclass
from hashlib import sha256
from typing import Protocol

from .contracts import ContractError, hour, strict_json, transaction
from .readiness import inspect_directory
from .remote_jobs import JobBinding, RemoteCoordinator, canonical
from .remote_release import RemoteRelease
from .schema_input import configured_tables, validate_schema_input
from .readiness_input import validate_readiness_input


def object_bytes(raw):
    if not isinstance(raw,bytes) or len(raw)>1024*1024 or not isinstance(strict_json(raw),dict):
        raise ContractError('fixed canonical input object bytes required')
    if canonical(strict_json(raw)).encode('utf-8')!=raw:
        raise ContractError('canonical input bytes required')
    return raw


@dataclass(frozen=True)
class HourlyRequest:
    dag_id: str
    dag_run_id: str
    hour: str
    schema_hour: str
    timezone: str
    deployment_digest: str

    def __post_init__(self):
        for value in (self.dag_id,self.dag_run_id):
            if not isinstance(value,str) or not value or len(value)>512 or value!=value.strip() or any(ord(c)<32 for c in value):
                raise ContractError('exact bounded DAG/Run identity required')
        if any(not isinstance(v,str) for v in (self.hour,self.schema_hour)):
            raise ContractError('exact hour/schema hour strings required')
        hour(self.hour);hour(self.schema_hour)
        if self.timezone not in ('UTC','Asia/Shanghai','Asia/Singapore','Asia/Tokyo'):
            raise ContractError('approved non-DST directory timezone required')
        if not isinstance(self.deployment_digest,str) or len(self.deployment_digest)!=64 or any(c not in '0123456789abcdef' for c in self.deployment_digest):
            raise ContractError('fixed deployment SHA256 required')

    @property
    def slot_key(self):
        # Does NOT include changed hour/config/release/readiness or retry number.
        # These changes must conflict with the original slot, not create a new one.
        return sha256(canonical([self.dag_id,self.dag_run_id]).encode('utf-8')).hexdigest()


@dataclass(frozen=True)
class FrozenPlan:
    request: HourlyRequest
    binding: JobBinding
    config_bytes: bytes
    readiness_bytes: bytes
    schema_bytes: bytes

    def __post_init__(self):
        if not isinstance(self.request,HourlyRequest) or not isinstance(self.binding,JobBinding):
            raise ContractError('fixed request/binding required')
        if self.binding.dag_id!=self.request.dag_id or self.binding.hour!=self.request.hour:
            raise ContractError('slot binding hour/DAG mismatch')
        for raw,digest in [(self.config_bytes,self.binding.config_digest),(self.readiness_bytes,self.binding.readiness_digest),(self.schema_bytes,self.binding.schema_snapshot_digest)]:
            if sha256(object_bytes(raw)).hexdigest()!=digest:
                raise ContractError('slot content digest mismatch')

    def to_json(self):
        return canonical(dict(request=self.request.__dict__,binding=self.binding.__dict__,
            config=self.config_bytes.decode('utf-8'),readiness=self.readiness_bytes.decode('utf-8'),schema=self.schema_bytes.decode('utf-8')))

    @classmethod
    def from_json(cls,text):
        try:
            value=strict_json(text.encode('utf-8'))
            if set(value)!= {'request','binding','config','readiness','schema'}:raise ValueError()
            binding=value['binding'];binding['target_tables']=tuple(binding['target_tables'])
            plan=cls(HourlyRequest(**value['request']),JobBinding(**binding),*(value[k].encode('utf-8') for k in ('config','readiness','schema')))
            if plan.to_json()!=text:raise ValueError()
            return plan
        except (KeyError,ValueError,TypeError,AttributeError):
            raise ContractError('invalid persisted canonical schedule slot') from None


class MySQLScheduleStore:
    """Dedicated MySQL8 DictCursor candidate; no TTL or automatic overwrite."""
    def __init__(self,connection):self.connection=connection

    @staticmethod
    def decode(row,request):
        if not isinstance(row,dict) or row.get('slot_key')!=request.slot_key or row.get('request_json')!=canonical(request.__dict__):
            raise ContractError('DAG Run already pinned to different request/deployment')
        plan=FrozenPlan.from_json(row['plan_json'])
        if plan.request!=request or plan.binding.digest!=row.get('binding_digest'):
            raise ContractError('schedule slot binding mismatch')
        return plan

    def load(self,request):
        with transaction(self.connection),self.connection.cursor() as cur:
            cur.execute('SELECT * FROM cdc_cloud_schedule_slot WHERE slot_key=%s FOR UPDATE',(request.slot_key,))
            row=cur.fetchone()
            return None if row is None else self.decode(row,request)

    def freeze(self,plan):
        request=plan.request
        with transaction(self.connection),self.connection.cursor() as cur:
            cur.execute('INSERT INTO cdc_cloud_schedule_slot (slot_key,request_json,binding_digest,plan_json) VALUES (%s,%s,%s,%s) '
                'ON DUPLICATE KEY UPDATE slot_key=slot_key',(request.slot_key,canonical(request.__dict__),plan.binding.digest,plan.to_json()))
            cur.execute('SELECT * FROM cdc_cloud_schedule_slot WHERE slot_key=%s FOR UPDATE',(request.slot_key,))
            winner=self.decode(cur.fetchone(),request)
            # A concurrent preparation may have different snapshots. Never adopt it.
            if winner.to_json()!=plan.to_json():raise ContractError('concurrent slot input drift; no submit')
            return winner


class DirectoryPending(ContractError):
    """Exact missing done BEFORE freeze; never empty success or permission fallback."""


@dataclass(frozen=True)
class DirectorySpec:
    bucket: str
    root: str
    kind: str
    def __post_init__(self):
        if self.kind not in ('business','schema') or not isinstance(self.bucket,str) or not self.bucket or self.bucket!=self.bucket.strip() or any(ord(c)<33 or ord(c)==127 for c in self.bucket):
            raise ContractError('explicit business/schema directory required')
        if not isinstance(self.root,str) or not self.root or self.root.startswith('/') or self.root.endswith('/') or any(p in ('','.', '..') for p in self.root.split('/')) or any(c in self.root for c in ('\\','*','?','[',']','{','}')) or any(ord(c)<32 or ord(c)==127 for c in self.root) or '/hr=' in self.root:
            raise ContractError('fixed S3 data root required')

    def receipt(self,s3,request):
        h=request.hour if self.kind=='business' else request.schema_hour
        prefix=self.root+'/hr='+h+'/'
        try:
            s3.head_object(Bucket=self.bucket,Key=prefix+'done.json')
        except Exception as error:
            response=getattr(error,'response',None)
            if isinstance(response,dict) and response.get('ResponseMetadata',{}).get('HTTPStatusCode')==404 and response.get('Error',{}).get('Code') in ('404','NoSuchKey','NotFound'):
                raise DirectoryPending('done.json not yet present; bounded Airflow wait') from None
            raise # 403/unknown/race after head never becomes ready/empty
        snapshot=inspect_directory(s3,self.bucket,prefix,h,request.timezone,
            '.parquet' if self.kind=='business' else '.json')
        return dict(kind=self.kind,**snapshot.summary(),objects=snapshot.objects)


class InputAuthority(Protocol):
    def capture_and_publish(self,*,request,config_bytes,readiness_bytes) -> bytes:
        """Missing integration: approved inputs, schema ingestion/coverage/baseline,
        immutable artifact publication and remote access. Not a readiness table.
        Retries/concurrent calls must be idempotent; no Delta business writes here.
        """
        ...




class RemoteHourlyController:
    def __init__(self,*,deployment_digest,release,config_bytes,metastore_id,target_tables,
                 directories,slots,runs,client,s3,authority,expected_dag_id=None,expected_timezone=None):
        self._validate_release(release)
        self.deployment_digest,self.release=deployment_digest,release
        self.expected_dag_id,self.expected_timezone=expected_dag_id,expected_timezone
        self.config_bytes=object_bytes(config_bytes)
        self.metastore_id,self.target_tables=metastore_id,target_tables
        self.directories=tuple(directories)
        if not self.directories or any(not isinstance(d,DirectorySpec) for d in self.directories) or {d.kind for d in self.directories}!={'business','schema'} or len({(d.bucket,d.root) for d in self.directories})!=len(self.directories):
            raise ContractError('distinct colocated business/schema directory specs required')
        self.slots,self.runs,self.client,self.s3,self.authority=slots,runs,client,s3,authority

    def _validate_release(self,release):
        if not isinstance(release,RemoteRelease):raise ContractError('approved release candidate required')

    def _request(self,request):
        if not isinstance(request,HourlyRequest) or request.deployment_digest!=self.deployment_digest:
            raise ContractError('request not bound to fixed deployment')
        if ((self.expected_dag_id is not None and request.dag_id!=self.expected_dag_id) or
            (self.expected_timezone is not None and request.timezone!=self.expected_timezone)):
            raise ContractError('request DAG/timezone differs from approved runtime')

    def _binding(self,request,readiness_digest,schema_digest):
        return JobBinding(region=self.release.region,dag_id=request.dag_id,hour=request.hour,
            release_digest=self.release.digest,job_id=self.release.job_id,workspace_id=self.release.workspace_id,
            metastore_id=self.metastore_id,target_tables=self.target_tables,config_digest=sha256(self.config_bytes).hexdigest(),
            readiness_digest=readiness_digest,schema_snapshot_digest=schema_digest)

    def _plan(self,plan,request):
        # Stores are integration boundaries; do not trust a duck-typed result or
        # only revalidate on the later poll. No input capture may adopt another Run.
        if not isinstance(plan,FrozenPlan) or plan.request!=request:
            raise ContractError('exact persisted preparation request/plan required')
        expected=self._binding(request,sha256(plan.readiness_bytes).hexdigest(),sha256(plan.schema_bytes).hexdigest())
        if plan.config_bytes!=self.config_bytes or plan.binding!=expected:
            raise ContractError('runtime deployment differs from frozen slot; no capture or submit')
        validate_readiness_input(plan.readiness_bytes,request=request,directories=self.directories)
        validate_schema_input(plan.schema_bytes,request=request,config_bytes=self.config_bytes,
            readiness_bytes=plan.readiness_bytes,metastore_id=self.metastore_id,target_tables=self.target_tables)
        return plan

    def readiness(self,request):
        # Public read-only entry must reject foreign deployment/DAG/timezone or
        # duck-typed requests BEFORE the first S3 lookup, not only in prepare.
        self._request(request)
        raw=canonical({'directories':[d.receipt(self.s3,request) for d in self.directories]}).encode('utf-8')
        validate_readiness_input(raw,request=request,directories=self.directories)
        return raw

    def prepare(self,request):
        self._request(request)
        # Validate static physical/release binding BEFORE schema ingestion or input
        # publication. Placeholder digests only validate, never persist or submit.
        self._binding(request,'0'*64,'0'*64)
        configured_tables(self.config_bytes,self.target_tables)
        existing=self.slots.load(request)
        if existing is not None:return self._plan(existing,request) # NOT XCom/new snapshot
        readiness=self.readiness(request)
        validate_readiness_input(readiness,request=request,directories=self.directories)
        schema=object_bytes(self.authority.capture_and_publish(request=request,config_bytes=self.config_bytes,readiness_bytes=readiness))
        validate_schema_input(schema,request=request,config_bytes=self.config_bytes,readiness_bytes=readiness,
            metastore_id=self.metastore_id,target_tables=self.target_tables)
        if self.readiness(request)!=readiness:
            raise ContractError('inputs changed during schema capture/publication; no slot or submit')
        binding=self._binding(request,sha256(readiness).hexdigest(),sha256(schema).hexdigest())
        candidate=FrozenPlan(request,binding,self.config_bytes,readiness,schema)
        winner=self._plan(self.slots.freeze(candidate),request)
        if winner!=candidate:
            raise ContractError('store replaced frozen input content; no submit')
        return winner

    def poll(self,request):
        self._request(request)
        plan=self.slots.load(request)
        if plan is None:raise ContractError('persisted preparation slot required; no implicit prepare/submit')
        self._plan(plan,request)
        try:current=self.readiness(request)
        except DirectoryPending:
            raise ContractError('previously frozen done missing; no new binding or rescheduled readiness') from None
        if current!=plan.readiness_bytes:
            raise ContractError('frozen input drift; preserve same slot/run/leases; no new binding')
        record=RemoteCoordinator(self.runs,self._client_for_plan(plan)).step(plan.binding)
        if record.status=='VERIFIED':
            raise ContractError('untrusted legacy completion; Cloud publication verifier missing')
        return record

    def _client_for_plan(self,plan):
        """Explicit release-specific bridge, only after persisted readiness recheck."""
        return self.client

    def publish(self,request):
        self._request(request)
        # Deliberately no caller callback/digest can unlock here.
        raise ContractError('authenticated task artifacts/physical commits/quality/business publication verifier not implemented; leases retained')
