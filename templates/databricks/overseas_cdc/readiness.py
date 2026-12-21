"""Airflow-owned readiness protocol, reused by the batch worker for rechecks."""

from __future__ import annotations

from dataclasses import dataclass

from datetime import datetime, timedelta, timezone

from zoneinfo import ZoneInfo

import json
import sys

from hashlib import sha256

from .contracts import ContractError, hour, strict_json



@dataclass(frozen=True)

class DirectorySnapshot:

    bucket: str

    prefix: str

    marker: dict

    marker_identity: tuple

    objects: tuple



    @property

    def keys(self):

        return [o[0] for o in self.objects]



    def summary(self):

        return {'bucket': self.bucket, 'prefix': self.prefix, 'marker': self.marker,

                'etag': self.marker_identity[0], 'version_id': self.marker_identity[1],

                'objects_sha256': sha256(json.dumps(self.objects, separators=(',', ':')).encode()).hexdigest(),

                'marker_sha256': sha256(self.marker_identity[2]).hexdigest()}



# Fixed candidate local read protection, not certified S3/Cloud capacity.
MAX_OBJECT_BODY_BYTES = 16 * 1024 * 1024
MAX_OBJECT_BODY_READS = 1024
OBJECT_BODY_CHUNK_BYTES = 65536


def read_object_body(result, max_bytes):
    """Consume the complete response, including EOF, before exposing any bytes.

    A single read(amt) is not proof of EOF. Missing ContentLength is accepted
    only for existing local fixtures; a production BOM/real GetObject still
    requires integration evidence. Length equality is consistency, not freeze,
    checksum authentication or proof that the producer is complete.
    """
    if not isinstance(result, dict):
        raise ContractError('S3 object response must be an object')
    stream = result.get('Body')
    try:
        if not callable(getattr(stream, 'read', None)) or not callable(getattr(stream, 'close', None)):
            raise ContractError('S3 object response requires readable closable Body')
        if type(max_bytes) is not int or not 0 < max_bytes <= MAX_OBJECT_BODY_BYTES:
            raise ContractError('fixed positive bounded S3 body budget required')
        expected = result.get('ContentLength')
        if 'ContentLength' in result and (type(expected) is not int or not 0 <= expected <= max_bytes):
            raise ContractError('S3 ContentLength exceeds or differs from fixed body budget')
        data = bytearray()
        for _ in range(MAX_OBJECT_BODY_READS):
            requested = min(OBJECT_BODY_CHUNK_BYTES, max_bytes + 1 - len(data))
            chunk = stream.read(requested)
            if not isinstance(chunk, bytes) or len(chunk) > requested:
                raise ContractError('S3 Body requires bounded byte reads')
            if not chunk:
                if expected is not None and len(data) != expected:
                    raise ContractError('S3 body length differs from ContentLength at EOF')
                return bytes(data)
            data.extend(chunk)
            if len(data) > max_bytes or (expected is not None and len(data) > expected):
                raise ContractError('S3 body exceeds fixed budget / declared ContentLength')
        raise ContractError('S3 body read budget exhausted before EOF')
    except Exception:
        # Backend exceptions may contain sensitive object/credential details.
        # Interrupts are not converted; finally still closes the stream.
        raise ContractError('S3 body incomplete / invalid / over budget; no partial input') from None
    finally:
        active_error = sys.exc_info()[0] is not None
        close = getattr(stream, 'close', None)
        if callable(close):
            try:
                close()
            except BaseException as error:
                # Cleanup must not replace ANY already active failure/interruption.
                # A standalone interruption is still propagated, never success.
                if not active_error:
                    if isinstance(error, Exception):
                        raise ContractError('S3 body close failed; no input success') from None
                    raise


def read_snapshot_object(s3, snapshot, key, max_bytes):
    """Read one schema object against the observed key/size/ETag before parsing.

    Conditional GET and response equality are local consistency guards only.
    ETag is not a content checksum, authentication, retained object version,
    producer freeze or physical fencing. No unconditional retry is allowed.
    """
    if type(max_bytes) is not int or not 0 < max_bytes <= MAX_OBJECT_BODY_BYTES:
        raise ContractError('fixed positive bounded S3 body budget required')
    if type(snapshot) is not DirectorySnapshot or not isinstance(snapshot.objects, tuple):
        raise ContractError('fixed directory snapshot required before schema GET')
    if (not isinstance(snapshot.bucket, str) or not snapshot.bucket or
            not isinstance(snapshot.prefix, str) or not snapshot.prefix.endswith('/') or
            not isinstance(key, str)):
        raise ContractError('fixed schema bucket/prefix/key required')
    seen = set()
    selected = None
    for item in snapshot.objects:
        if (type(item) is not tuple or len(item) != 3 or
                not isinstance(item[0], str) or type(item[1]) is not int or item[1] <= 0 or
                not isinstance(item[2], str) or not item[2] or
                any(ord(c) < 32 or ord(c) == 127 for c in item[2])):
            raise ContractError('fixed schema object key/size/ETag required')
        validate_data_key(item[0], snapshot.prefix, '.json')
        if item[0] in seen:
            raise ContractError('duplicate schema objects in fixed snapshot')
        seen.add(item[0])
        if item[0] == key:
            selected = item
    if selected is None or selected[1] > max_bytes:
        raise ContractError('schema key absent from snapshot / exceeds fixed body budget')
    try:
        result = s3.get_object(Bucket=snapshot.bucket, Key=key, IfMatch=selected[2])
    except Exception:
        raise ContractError('fixed schema GET failed; no unconditional retry or partial input') from None
    try:
        if (not isinstance(result, dict) or result.get('ETag') != selected[2] or
                type(result.get('ContentLength')) is not int or
                result['ContentLength'] != selected[1]):
            raise ContractError('schema GET identity differs from fixed snapshot')
    except BaseException:
        stream = result.get('Body') if isinstance(result, dict) else None
        close = getattr(stream, 'close', None)
        if callable(close):
            try:
                close()
            except BaseException:
                pass  # Preserve the identity error, including cleanup interruption.
        raise
    return read_object_body(result, max_bytes)


def _body(result):
    return read_object_body(result, 65536)


def validate_marker(marker, expected_hour, expected_timezone):

    hour(expected_hour)

    if not isinstance(marker, dict) or marker.get('hour') != expected_hour or marker.get('timezone') != expected_timezone:

        raise ContractError('done hour/timezone mismatch')

    for name, minimum in [('revision', 1), ('file_count', 0), ('total_bytes', 0)]:

        if type(marker.get(name)) is not int or marker[name] < minimum:

            raise ContractError(f'invalid done.{name}')

    try:

        completed = datetime.fromisoformat(marker.get('completed_at', '').replace('Z', '+00:00'))

    except (ValueError, AttributeError, TypeError) as error:

        raise ContractError('invalid done.completed_at') from error

    if completed.tzinfo is None:

        raise ContractError('completed_at requires timezone')

    end = datetime.strptime(expected_hour, '%Y%m%d%H').replace(tzinfo=ZoneInfo(expected_timezone)) + timedelta(hours=1)

    if completed < end or completed > datetime.now(timezone.utc) + timedelta(minutes=5):

        raise ContractError('done published before hour end / in future')



def validate_data_key(key, prefix, extension):
    """Only literal same-hour objects supported by downstream read_files.

    Reject glob/escape/control keys BEFORE schema capture or freeze, rather than
    leaving a valid-looking slot that the approved projection cannot ever read.
    This is the deliberately narrow current contract, not a general S3 key rule.
    """
    if not isinstance(key,str) or not key.startswith(prefix):
        raise ContractError('listed object outside responsible prefix')
    relative=key[len(prefix):]
    if (not relative or '/' in relative or not relative.endswith(extension) or relative=='done.json' or
            any(c in relative for c in '*?[]{}\\') or any(ord(c)<32 or ord(c)==127 for c in relative)):
        raise ContractError('only literal data object keys allowed; no control/Avro/subdirectory/glob/escapes')


# Conservative candidate resource ceilings, NOT S3 or Cloud product limits.
# Every caller (including persisted receipt validation) enforces the same fixed
# policy. Never truncate list_objects_v2 with MaxItems and call that ready.
MAX_DIRECTORY_FILES = 200
MAX_DIRECTORY_BYTES = 1073741824
MAX_DIRECTORY_PAGES = 20
MAX_PAGE_ENTRIES = 1000


def validate_directory_budget(marker):
    count, size = marker['file_count'], marker['total_bytes']
    if count > MAX_DIRECTORY_FILES or size > MAX_DIRECTORY_BYTES:
        raise ContractError('fixed per-hour directory file/byte budget exceeded')
    if (count == 0 and size != 0) or (count > 0 and size < count):
        raise ContractError('done count/bytes cannot describe positive-size data objects')


def inspect_directory(s3, bucket, prefix, expected_hour, expected_timezone, extension):

    if extension not in ('.json', '.parquet') or not prefix.endswith(f'/hr={hour(expected_hour)}/'):

        raise ContractError('invalid responsible-hour prefix/extension')

    result = s3.get_object(Bucket=bucket, Key=prefix + 'done.json')  # 403/404 are not empty success

    raw = _body(result)

    marker = strict_json(raw)

    validate_marker(marker, expected_hour, expected_timezone)
    validate_directory_budget(marker) # reject before acquiring a paginator

    if not isinstance(result.get('ETag'), str) or not result['ETag']:

        raise ContractError('done object ETag required for identity recheck')

    identity = (result.get('ETag'), result.get('VersionId'), raw)

    objects = []
    seen_keys = set()
    total = 0
    page_count = 0
    tokens = set()
    terminal = False
    continuation = False
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix):
        page_count += 1
        if terminal or page_count > MAX_DIRECTORY_PAGES:
            raise ContractError('directory pagination after terminal page / budget exceeded')
        if not isinstance(page, dict):
            raise ContractError('directory listing page must be an object')
        contents = page.get('Contents', [])
        if not isinstance(contents, list) or len(contents) > MAX_PAGE_ENTRIES:
            raise ContractError('directory page requires bounded Contents array')
        # Missing IsTruncated is retained only for legacy one-page local fixtures.
        # Real boto3 pagination emits a boolean. Never treat malformed pagination
        # or an incomplete synthetic iterator as a complete directory observation.
        truncated = page.get('IsTruncated', False)
        if type(truncated) is not bool:
            raise ContractError('directory IsTruncated requires exact boolean')
        token = page.get('NextContinuationToken')
        if truncated:
            if not isinstance(token, str) or not token or token != token.strip() or any(ord(c)<32 or ord(c)==127 for c in token) or token in tokens:
                raise ContractError('directory continuation token missing / invalid / repeated')
            tokens.add(token)
        elif token not in (None, ''):
            raise ContractError('terminal directory page cannot have continuation token')
        for obj in contents:
            if not isinstance(obj, dict) or not isinstance(obj.get('Key'), str) or type(obj.get('Size')) is not int or obj['Size'] < 0:
                raise ContractError('directory object requires exact key and nonnegative size')
            key = obj['Key']
            if key == prefix + 'done.json' or (key == prefix and obj['Size'] == 0):
                continue
            validate_data_key(key, prefix, extension)
            if obj['Size'] <= 0 or not isinstance(obj.get('ETag'), str) or not obj['ETag']:
                raise ContractError('data object requires positive size and ETag; empty hour must have zero files')
            if key in seen_keys:
                raise ContractError('duplicate objects in directory listing')
            seen_keys.add(key)
            total += obj['Size']
            if len(seen_keys) > marker['file_count'] or total > marker['total_bytes']:
                raise ContractError('listed objects exceed fixed done count/bytes')
            objects.append((key, obj['Size'], obj['ETag']))
        continuation = truncated
        terminal = not truncated
        if truncated and page_count == MAX_DIRECTORY_PAGES:
            raise ContractError('directory pagination budget exceeded; no partial receipt')
    if not page_count or continuation:
        raise ContractError('directory listing ended without complete terminal page')

    objects = tuple(sorted(objects))

    if len(objects) != marker['file_count'] or sum(o[1] for o in objects) != marker['total_bytes']:

        raise ContractError('done file count/bytes mismatch')

    # Detect a marker changed during listing; external producer/consumer freeze remains REQUIRED.

    latest = s3.get_object(Bucket=bucket, Key=prefix + 'done.json')

    if (latest.get('ETag'), latest.get('VersionId'), _body(latest)) != identity:

        raise ContractError('done changed while inspecting directory')

    return DirectorySnapshot(bucket, prefix, marker, identity, objects)



def recheck_directory(s3, snapshot, extension):

    current = inspect_directory(s3, snapshot.bucket, snapshot.prefix, snapshot.marker['hour'], snapshot.marker['timezone'], extension)

    if current != snapshot:

        raise ContractError('input revision / objects changed; do not release downstream')

