"""Explicit two-layer schema execution candidate, never a default Cloud entry.

Content/SDK/store checks are cooperative, NOT authenticated approval or physical
fencing. A separately deployed isolation implementation must exclude every other
physical writer across the entire scope until final verification/publication.
This module supplies no such implementation. Delta/schema/progress are NOT one
transaction. Failures propagate, retaining persistent ownership; no cancel,
submit/adopt, release, readiness mutation or current-latest recapture occurs.
"""
from abc import ABC, abstractmethod
from copy import deepcopy
from overseas_cdc.contracts import ContractError, transaction
from overseas_cdc.mysql_run_store import MySQLRunStore
from overseas_cdc.remote_jobs import RunRecord
from overseas_cdc.schema_evolve import Snapshot, DeltaTarget, reconcile_contract, publication_content, publish
from overseas_cdc.schema_input import configured_tables
from overseas_cdc.warehouse_progress import (
    _fixed_evolution_content, capture_warehouse_fixed, publish_warehouse_fixed)
from .schema_context import schema_stage_content, read_schema_context


class SchemaIsolation(ABC):
    """Deployment seam, not approval by instance/type/boolean/hash.

    hold must return a context manager which maintains exclusive physical scope
    through all DDL, final observations and metadata commits. It must fail on
    uncertain/lost isolation and never suppress exceptions. Real exclusion of
    external writers, permissions/RunAs and recovery require G4/G7/G8 evidence.
    There is deliberately no default, no-op, lease-only or boolean implementation.
    """
    @abstractmethod
    def hold(self, *, binding, parent_run_id, task_run_id):
        raise NotImplementedError


def execute_schema_candidate(*, client, release, frozen, directories, parent_run_id,
                             task_run_id, store, metadata, target, isolation):
    """All fixed source/two-target plans -> all DDL/verify -> fixed V/C/progress.

    Explicit trusted deployment only. Synthetic implementations test ordering,
    not permission/fencing/integration. Result is LOCAL_EXECUTION_CONTENT, not
    Cloud/physical commit/whole-job success, load authorization or lease release.
    """
    if not isinstance(store, MySQLRunStore) or not isinstance(target, DeltaTarget) or not isinstance(isolation, SchemaIsolation):
        raise ContractError('explicit persistent store, Delta target and deployed physical isolation required')
    if metadata is not store.connection:
        raise ContractError('schema publication requires the same dedicated ledger/metadata session')
    if any(type(v) is not int or not 1 <= v <= 2**63-1 for v in (parent_run_id, task_run_id)) or parent_run_id == task_run_id:
        raise ContractError('distinct bounded actual schema run ids required')
    store.assert_transaction_session(active=False)
    release, frozen, directories = deepcopy((release, frozen, directories))
    plan = schema_stage_content(frozen=frozen, directories=directories, release=release)
    config, entries = configured_tables(frozen.config_bytes, frozen.binding.target_tables)
    work = []; requests = []
    # Validate every fixed source and explicit cur configuration BEFORE any I/O.
    for stage in plan['stages']:
        snapshot = Snapshot(stage['snapshot']['source'], tuple(stage['snapshot']['history']))
        entry = entries[snapshot.key[2]]
        _fixed_evolution_content(config, entry, snapshot)
        work.append((deepcopy(entry), snapshot))
        for item in stage['targets']:
            request = dict(fqn=item['target_table'], columns=stage['columns'],
                           system_columns=item['system_columns'], table_comment=snapshot.source['table_comment'] or '')
            reconcile_contract(request['fqn'], request['columns'], request['system_columns'], request['table_comment'])
            requests.append(deepcopy(request))
    expected = {request['fqn'] for request in requests}
    if len(requests) != len(expected) or tuple(sorted(expected)) != frozen.binding.target_tables:
        raise ContractError('entire fixed two-target scope required')

    def check():
        read_schema_context(client=client, release=release, frozen=frozen, directories=directories,
                            parent_run_id=parent_run_id, task_run_id=task_run_id)
        record = store.assert_prewrite_owner(frozen.binding, parent_run_id)
        if not isinstance(record, RunRecord) or record.binding != frozen.binding or type(record.run_id) is not int or record.run_id != parent_run_id or record.status != 'SUBMITTED':
            raise ContractError('exact original SUBMITTED persistent owner required; no adoption')

    def publication_guard(cur):
        # No nested transaction: ledger/lease row locks live through this commit.
        # Remote observations are still TOCTOU, not an authenticated write fence.
        store.assert_prewrite_owner_cursor(cur, frozen.binding, parent_run_id)
        read_schema_context(client=client, release=release, frozen=frozen, directories=directories,
                            parent_run_id=parent_run_id, task_run_id=task_run_id)

    def before_ddl(fqn, sql):
        if fqn not in expected or not isinstance(sql, str) or not sql:
            raise ContractError('exact scoped DDL required')
        check()

    check()
    scope = isolation.hold(binding=deepcopy(frozen.binding), parent_run_id=parent_run_id, task_run_id=task_run_id)
    if not callable(getattr(scope, '__enter__', None)) or not callable(getattr(scope, '__exit__', None)):
        raise ContractError('physical isolation must hold an explicit context scope')
    result = None
    with scope:
        check()
        # Non-autocommit InnoDB configuration SELECTs start a transaction.
        # End the COMPLETE read batch explicitly before a fresh owner check or
        # any Delta I/O; never let a later BEGIN implicitly commit these reads.
        # These reads do not lock/freeze config: publication compares it again.
        store.assert_transaction_session(active=False)
        with transaction(metadata):
            captured = [capture_warehouse_fixed(metadata, config, entry, snapshot) for entry, snapshot in work]
            store.assert_transaction_session(active=True)
        store.assert_transaction_session(active=False)
        check()
        target.reconcile_batch(deepcopy(requests), before_ddl=before_ddl)
        # Re-observe every target after all DDL and fresh live identity/owner.
        check()
        verified = [target.verify(r['fqn'], deepcopy(r['columns']), deepcopy(r['system_columns']), r['table_comment'])
                    for r in requests]
        # Independently validate/detach the COMPLETE returned business content
        # before ANY metadata commit, even when a deployed target returns an
        # invalid later result. These arrays remain content, not physical proof.
        verified = deepcopy(verified)
        for i, (entry, snapshot) in enumerate(work):
            for index in (2*i, 2*i+1):
                _, verified[index] = publication_content(snapshot, verified[index], entry.get('type_overrides', {}))
        # No metadata version/progress publication before COMPLETE final set.
        for i, ((entry, snapshot), warehouse) in enumerate(zip(work, captured)):
            check()
            publish(metadata, snapshot, verified[2*i], overrides=entry.get('type_overrides', {}), transaction_guard=publication_guard)
            check()
            publish_warehouse_fixed(metadata, warehouse, verified[2*i], verified[2*i+1], transaction_guard=publication_guard)
        check()
        result = dict(scope='SCHEMA_EXECUTION_CONTENT_ONLY_NOT_CLOUD_ACCEPTANCE',
                      binding_sha256=frozen.binding.digest, parent_run_id=parent_run_id, task_run_id=task_run_id,
                      fixed_versions=[dict(source=list(snapshot.key), version=snapshot.version) for _, snapshot in work],
                      target_tables=[r['fqn'] for r in requests])
    # A broken context that suppresses an exception must not produce success.
    if result is None:
        raise ContractError('incomplete isolated execution; no successful result')
    return deepcopy(result)
