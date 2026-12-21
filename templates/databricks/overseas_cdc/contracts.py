"""Strict shared validation. No cloud dependencies at import time."""

from __future__ import annotations

import json
import math

import re

from contextlib import contextmanager

from datetime import datetime

from hashlib import sha256



class ContractError(ValueError):

    pass



IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

TYPE = re.compile(r"^(BOOLEAN|TINYINT|SMALLINT|INT|BIGINT|FLOAT|DOUBLE|STRING|BINARY|DATE|TIMESTAMP|TIMESTAMP_NTZ|DECIMAL\([0-9]+,[0-9]+\))$")



def ident(value):

    if not isinstance(value, str) or not IDENT.fullmatch(value):

        raise ContractError(f"unsupported identifier: {value!r}")

    return '`' + value + '`'



def table(value):

    parts = value.split('.')

    if len(parts) != 3:

        raise ContractError('Unity Catalog table must be catalog.schema.table')

    return '.'.join(ident(p) for p in parts)



def literal(value):

    # ANSI Spark supports backslash escapes: avoid accidental escaped quote injection.

    return "'" + str(value).replace('\\', '\\\\').replace("'", "''") + "'"



def dtype(value):

    value = re.sub(r'\s+', '', str(value).upper()).replace('INTEGER', 'INT')

    if not TYPE.fullmatch(value):

        raise ContractError(f'unsupported Delta type: {value}')

    if value.startswith('DECIMAL'):

        p, s = map(int, re.findall(r'\d+', value))

        if not 1 <= p <= 38 or not 0 <= s <= p:

            raise ContractError('invalid decimal precision/scale')

    return value



def strict_json(value):
    """Control/event/config bytes must have one unambiguous finite JSON meaning."""
    if not isinstance(value,(str,bytes)):raise ContractError('JSON text/bytes required')
    def pairs(items):
        result={}
        for key,item in items:
            if key in result:raise ContractError('duplicate JSON member')
            result[key]=item
        return result
    def number(text):
        result=float(text)
        if not math.isfinite(result):raise ContractError('nonfinite JSON number')
        return result
    def constant(text):raise ContractError('nonstandard JSON constant')
    try:
        return json.loads(value,object_pairs_hook=pairs,parse_float=number,parse_constant=constant)
    except (ValueError,UnicodeError,RecursionError):
        raise ContractError('invalid or ambiguous JSON; no readiness/schema/config success') from None


def decoded(value):

    return json.loads(value) if isinstance(value, (str, bytes)) else value



def json_text(value):

    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))



def hour(value):

    if not re.fullmatch(r'\d{10}', value or ''):

        raise ContractError('hour must be yyyyMMddHH')

    datetime.strptime(value, '%Y%m%d%H')

    return value



def position(file, pos):

    match = re.fullmatch(r'(.+?)(\d+)', file or '')

    if not match or type(pos) is not int or pos < 0:

        raise ContractError('reliable numeric binlog file/position required; establish baseline first')

    return match.group(1), int(match.group(2)), pos



def compare_position(left, right):

    a, b = position(*left), position(*right)

    if a[0] != b[0]:

        raise ContractError('binlog lineage changed; controlled source epoch switch required')

    return (a[1:] > b[1:]) - (a[1:] < b[1:])



@contextmanager

def transaction(connection):

    try:
        connection.begin()
    except BaseException:
        # BEGIN may have reached the server before its response was lost.
        # Quarantine the dedicated session; preserve the original failure and
        # never run the body, retry BEGIN, or issue rollback/commit here.
        try:
            connection.close()
        except BaseException:
            pass
        raise

    try:

        yield

        connection.commit()

    except BaseException:

        try:
            connection.rollback()
        except BaseException:
            # Do not reuse an indeterminate session or replace the primary error
            # (especially task interruption) with rollback/cleanup diagnostics.
            # A failed commit remains uncertain; never retry or release leases.
            try:
                connection.close()
            except BaseException:
                pass

        raise



@contextmanager

def source_lock(connection, key, role='target'):

    """Same-source evolve/load mutex. Ingestion uses a separate short-lived lock."""

    name = 'cdc:' + sha256((role + ':' + '|'.join(key)).encode()).hexdigest()[:56]

    try:
        with connection.cursor() as cur:
            cur.execute('SELECT GET_LOCK(%s, %s) AS acquired', (name, 30))
            row = cur.fetchone()
            if not isinstance(row, dict) or type(row.get('acquired')) is not int or row['acquired'] != 1:
                raise ContractError('source lock unavailable')
    except BaseException as error:
        # Network errors may leave lock acquisition uncertain. Never yield/retry.
        try:
            connection.close()
        except BaseException:
            pass
        if not isinstance(error, Exception):
            raise
        raise ContractError('source lock acquisition failed; session closed if possible; no retry') from None

    body_failed = False
    try:
        yield
    except BaseException:
        body_failed = True
        raise
    finally:
        try:
            with connection.cursor() as cur:
                cur.execute('SELECT RELEASE_LOCK(%s) AS released', (name,))
                row = cur.fetchone()
                if not isinstance(row, dict) or type(row.get('released')) is not int or row['released'] != 1:
                    raise ContractError('source lock release/ownership not confirmed')
        except BaseException as error:
            # Advisory locks belong to the session: close an uncertain session.
            # This is NOT a Cloud lease release or proof of server-side cleanup.
            try:
                connection.close()
            except BaseException:
                pass
            if not body_failed:
                if not isinstance(error, Exception):
                    raise
                raise ContractError('source lock release failed; session closed if possible; no retry') from None

