"""Fixed S3 readiness RECEIPT CONTENT candidate, not proof of freeze or trust.

Runs without S3 I/O. Digests/ETags are compared for consistency only: they do not
prove immutable versions, producer completion, baseline/schema coverage or an
independently authenticated publisher. No new Landing control file is created.
"""
from copy import deepcopy
from hashlib import sha256
import json
import re
from .contracts import ContractError, strict_json
from .readiness import validate_marker, validate_data_key, validate_directory_budget
from .remote_jobs import canonical

FIELDS={'kind','bucket','prefix','marker','etag','version_id','objects_sha256','marker_sha256','objects'}


def validate_readiness_input(raw, *, request, directories):
    """Match every ordered receipt to independently configured directory specs.

    The caller must supply the fixed deployment's specs, never receipt-derived
    specs. This validates serialized content, NOT the actual S3 object identities.
    """
    if not isinstance(raw,bytes) or not raw or len(raw)>1024*1024:
        raise ContractError('bounded canonical readiness input bytes required')
    value=strict_json(raw)
    if not isinstance(value,dict) or set(value)!={'directories'} or canonical(value).encode('utf-8')!=raw:
        raise ContractError('exact canonical readiness receipt document required')
    specs=tuple(directories)
    if not specs or {spec.kind for spec in specs}!={'business','schema'} or len({(spec.bucket,spec.root) for spec in specs})!=len(specs):
        raise ContractError('distinct fixed business/schema directory specs required')
    rows=value['directories']
    if not isinstance(rows,list) or len(rows)!=len(specs):
        raise ContractError('one receipt per fixed business/schema directory required')
    for row,spec in zip(rows,specs):
        if not isinstance(row,dict) or set(row)!=FIELDS:
            raise ContractError('exact fixed directory receipt fields required')
        h=request.hour if spec.kind=='business' else request.schema_hour
        prefix=spec.root+'/hr='+h+'/'
        if (row['kind'],row['bucket'],row['prefix'])!=(spec.kind,spec.bucket,prefix):
            raise ContractError('receipt differs from fixed directory/hour mapping')
        validate_marker(row['marker'],h,request.timezone)
        validate_directory_budget(row['marker']) # persisted/rehashed receipts cannot bypass resource policy
        if not isinstance(row['etag'],str) or not row['etag'] or row['etag']!=row['etag'].strip():
            raise ContractError('exact done ETag required')
        if row['version_id'] is not None and (not isinstance(row['version_id'],str) or not row['version_id'] or row['version_id']!=row['version_id'].strip()):
            raise ContractError('done version id must be nonempty text or NULL')
        for field in ('objects_sha256','marker_sha256'):
            if not isinstance(row[field],str) or not re.fullmatch('[0-9a-f]{64}',row[field]):
                raise ContractError('exact receipt SHA256 required')
        objects=row['objects']
        if not isinstance(objects,list):raise ContractError('fixed object listing array required')
        keys=[];total=0
        extension='.parquet' if spec.kind=='business' else '.json'
        for obj in objects:
            if not isinstance(obj,list) or len(obj)!=3:raise ContractError('exact key/size/ETag object tuple required')
            key,size,etag=obj
            validate_data_key(key,prefix,extension)
            if type(size) is not int or size<=0 or not isinstance(etag,str) or not etag or etag!=etag.strip():
                raise ContractError('positive exact object size and ETag required')
            keys.append(key);total+=size
        if len(set(keys))!=len(keys) or keys!=sorted(keys):
            raise ContractError('unique canonical object order required')
        if len(objects)!=row['marker']['file_count'] or total!=row['marker']['total_bytes']:
            raise ContractError('receipt listing differs from done count/bytes')
        # DirectorySnapshot.summary uses the default json.dumps ensure_ascii=True.
        digest=sha256(json.dumps(objects,separators=(',', ':')).encode('utf-8')).hexdigest()
        if row['objects_sha256']!=digest:raise ContractError('receipt object listing digest mismatch')
    return deepcopy(value)
