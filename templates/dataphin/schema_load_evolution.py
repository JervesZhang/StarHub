"""Load-side orchestration; physical helpers are bundled from schema_evolve.

Scheduled schema_evolve is removed from the DAG; each load independently
reconciles and publishes its own successful snapshot before any data/ledger
shortcut. ODS only evolves binlog tables; DWD only evolves warehouse business
and dev tables. The bundler selects each layer's entry and dependency closure,
so neither published loader contains the other layer's evolution entry.
"""

def evolve_binlog(cfg, table):
    """ODS load only: reconcile binlog tables, verify and publish atomically.

    Returns True when this run encountered schema evolution that may leave the
    hour's parquet mixed-schema (pending history and/or physical CREATE/ALTER),
    so ODS load can prefer DESC FILES schema-grouped projection up front.
    """
    work = None
    sr = None
    try:
        work = schema_metadata_runtime.capture(cfg, table)
        previous = work["config"]
        if previous["evolved_version"] == work["upstream"]["version"]:
            if schema_metadata_runtime.ready(previous, work["upstream"]):
                if work["history_ids"]:
                    schema_metadata_runtime.publish(cfg, work, previous["target_columns_json"])
                    return True
                return False
            # Version numbers match but five-field success is incomplete or drifts from
            # latest (cutover / partial publish). Re-reconcile physically and republish.
            LOG.warning(
                "aligned version lacks complete success; re-evolving table=%s evolved_version=%s",
                table, previous["evolved_version"],
            )
        elif previous["evolved_version"] > work["upstream"]["version"]:
            raise ValueError("source version cannot go backwards")
        if previous["evolved_version"] > 0 and previous["evolved_primary_keys"] != work["upstream"]["primary_keys"]:
            raise ValueError("source primary-key changes are not supported")
        sr = StarRocksClient(cfg)
        raw = work["upstream"]["columns_json"]
        cols = sanitize_columns(raw)
        comment = work["upstream"]["table_comment"]
        physical = ods_table_name(cfg, table)
        retry_jobs = []
        for previous_note in work.get("history_notes", []):
            retry_job = _retry_schema_change_job_from_note(previous_note)
            if retry_job is not None and retry_job not in retry_jobs:
                retry_jobs.append(retry_job)
        # Validate prior submissions even when the target has disappeared.
        # Missing/ambiguous jobs must never be bypassed by CREATE.
        for retry_job in retry_jobs:
            _wait_schema_change_before_reconcile(sr, cfg, cfg.sr_db, physical, retry_job=retry_job)
        exists = physical in sr.tables_exist(cfg.sr_db, [physical])
        if previous["evolved_version"] > 0 and not exists:
            raise ValueError("retained target missing; automatic rebuild is prohibited")
        structural = False
        if not exists:
            create_ods_table(sr, cfg, table, cols, comment)
            structural = True
        else:
            note = apply_alter_ods(sr, cfg, table, cols, comment)
            # type_warnings are non-blocking (keep physical); only hard errors stop publish.
            if note.get("type_warnings"):
                LOG.warning("binlog type warnings table=%s: %s", table, note["type_warnings"])
            if note.get("errors"):
                raise ValueError("unsafe binlog change: " + str(note))
            structural = bool(
                note.get("new_columns")
                or note.get("widened_columns")
                or note.get("ods_altered")
            )
        wait = lambda: _wait_schema_change_before_reconcile(sr, cfg, cfg.sr_db, physical)
        wait()
        comment_result = schema_metadata_runtime.sync_comments(sr, cfg, cfg.sr_db, physical, raw, comment, wait)
        recovered = (schema_metadata_runtime.recover_retained_types(cfg, work)
                     if not previous["target_columns_json"] else {})
        targets = schema_metadata_runtime.physical_targets(sr, cfg.sr_db, physical, raw,
            previous["target_columns_json"], map_mysql_to_sr, _metadata_compatible, comment,
            retained_source_types=recovered)
        schema_metadata_runtime.publish(cfg, work, targets, comment_result=comment_result)
        return structural or bool(work["history_ids"])
    except Exception as exc:
        try:
            schema_metadata_runtime.record_failure(cfg, work, exc)
        except Exception:
            LOG.exception("failed to audit load-side evolution table=%s", table)
        raise
    finally:
        if sr is not None:
            sr.close()


def evolve_warehouse(cfg, dwd):
    """DWD load only: reconcile warehouse business/dev tables, never binlog."""
    work = None
    sr = None
    try:
        work = schema_metadata_runtime.capture(cfg, dwd.src_table, dwd.table_mode)
        previous = work["config"]
        if previous["business_db"] != dwd.business_db or previous["pk_columns"] != list(dwd.pk_columns):
            raise ValueError("mode identity changed after enumeration")
        if previous["evolved_version"] == work["upstream"]["version"]:
            schema_metadata_runtime.load_success(cfg, dwd.src_table, dwd.table_mode)
            return
        dwd = replace(dwd, partition_live_number=resolve_dwd_partition_live_number(
            dwd.table_mode, previous.get("partition_live_number")))
        sr = StarRocksClient(cfg)
        upstream = work["upstream_targets"]
        types = [(c["column_name"], c["target_type"]) for c in upstream]
        comments = {c["column_name"].lower(): c["column_comment"] for c in upstream}
        comment = work["upstream"]["table_comment"]
        physical = dwd_table_name(cfg, dwd.src_table, dwd.table_mode)
        verified = []
        comment_results = []
        # Feed retained binlog semantics, never infer them from SR DATETIME.
        semantic_columns = [dict(name=c["column_name"], typeName=c["source_type"],
            comment=c["column_comment"], position=n + 1) for n, c in enumerate(upstream)]
        target_dbs = dwd_target_dbs(dwd.business_db)
        for db in target_dbs:
            existing = {db + "." + physical} if physical in sr.tables_exist(db, [physical]) else set()
            if previous["evolved_version"] > 0 and not existing:
                raise ValueError("retained mode target missing; rebuild is prohibited")
            _sync_one_dwd_target(sr, cfg, replace(dwd, business_db=db), types, comments, comment, existing)
            wait = lambda: _wait_schema_change_before_reconcile(sr, cfg, db, physical)
            wait()
            comment_results.append(schema_metadata_runtime.sync_comments(sr, cfg, db, physical, semantic_columns, comment, wait))
            expected = {c["column_name"].lower(): c["target_type"] for c in upstream}
            verified.append(schema_metadata_runtime.physical_targets(sr, db, physical, semantic_columns,
                previous["target_columns_json"], lambda c: expected[c["name"].lower()],
                _metadata_compatible, comment, exclude_columns=DWD_TECH_COLUMNS))
        # business_db already ending with _dev yields a single catalog; otherwise require prod+dev.
        if len(verified) == 2:
            if not schema_metadata_runtime.same_structure(verified[0], verified[1]):
                raise ValueError("production/dev physical business schemas differ")
        elif len(verified) != 1:
            raise ValueError("expected 1 or 2 dwd target catalogs, got %d: %s" % (len(verified), target_dbs))
        schema_metadata_runtime.publish(cfg, work, verified[0], comment_result=dict(
            verified=all(result["verified"] for result in comment_results),
            errors=[error for result in comment_results for error in result["errors"]]))
    except Exception as exc:
        try:
            schema_metadata_runtime.record_failure(cfg, work, exc)
        except Exception:
            LOG.exception("failed to audit load-side evolution table=%s", dwd.src_table)
        raise
    finally:
        if sr is not None:
            sr.close()


def binlog_ready(cfg, table):
    """Only probe upstream; DWD must never take ownership of binlog DDL."""
    def operation(cur):
        row, latest = schema_metadata_runtime.read_source(cur, cfg, table)
        return schema_metadata_runtime.ready(row, latest)
    return schema_metadata_runtime.transaction(cfg, operation)
