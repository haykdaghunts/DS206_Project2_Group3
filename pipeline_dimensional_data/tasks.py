"""Pipeline tasks: SQL runner, audit logging and the task_* wrappers used by flow.py.

Rules from the team plan (Section 2.4):
  * every task_* function returns {'success': True, rows_read, rows_inserted, rows_updated, rows_deleted}
    or {'success': False, 'error': '<message>'}
  * task errors return success False; failed rollbacks propagate to stop further commits
  * log_task / start_pipeline_run / end_pipeline_run commit by themselves, so an audit row
    survives a rolled-back task
  * a SUCCESS row is written in the same transaction as the task's changes (commit=False), so a
    task can never succeed without its audit row: if the audit insert fails, the task is rolled
    back and reported as failed
  * teammates' modules are called through the module (staging_loader.x, validators.x) so tests can patch them
"""
from datetime import datetime, timezone

import pyodbc

import utils
from pipeline_dimensional_data import config, staging_loader, validators


# --------------------------------------------------------------------------- helpers
def _log(logger, level: str, message: str) -> None:
    """Log through the (optional) logger without ever failing."""
    if logger is None:
        return
    try:
        getattr(logger, level)(message)
    except Exception:  # logging must never break a task
        pass


def utc_now() -> datetime:
    """SQL DATETIME2 has no offset. Use UTC for both Python and SQL audit timestamps."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


# --------------------------------------------------------------------------- audit tables
RUN_LOCK = "ORDER_DDS_dimensional_pipeline"


def start_pipeline_run(conn, execution_id, start_date, end_date) -> None:
    """
    INSERT a RUNNING row into audit.pipeline_runs and commit.

    First takes an exclusive application lock owned by the connection, so two runs can never
    load the same staging tables at the same time. The flow explicitly releases it before
    returning the physical session to the ODBC pool. Once the lock is held, no other run is active,
    so any run still marked RUNNING was stopped before it finished, and it is marked FAILED.

    Raises:
        RuntimeError: Another pipeline run holds the lock.
    """
    cur = conn.cursor()
    cur.execute(
        "SET NOCOUNT ON; DECLARE @r INT; "
        "EXEC @r = sp_getapplock @Resource = ?, @LockMode = 'Exclusive', @LockOwner = 'Session', "
        "@LockTimeout = 0; SELECT @r;",
        RUN_LOCK,
    )
    lock = cur.fetchone()
    if lock is None or lock[0] < 0:
        conn.rollback()
        raise RuntimeError("Another pipeline run is in progress; try again when it has finished")
    # Check/upgrade old volumes under the same exclusive session lock.
    cur.execute(utils.load_query("ensure_schema", config.PROJECT_ROOT / "infrastructure_initiation"))
    cur.execute(
        "UPDATE audit.pipeline_runs SET status = 'FAILED', ended_at = ?, "
        "error_message = 'Run stopped before it finished (process ended)' "
        "WHERE status = 'RUNNING'",
        utc_now(),
    )
    cur.execute(
        "INSERT INTO audit.pipeline_runs "
        "(execution_id, start_date_param, end_date_param, started_at, status) "
        "VALUES (?, ?, ?, ?, 'RUNNING')",
        execution_id, start_date, end_date, utc_now(),
    )
    conn.commit()


def release_pipeline_lock(conn) -> None:
    """Release only this session's lock, including after a failed registration."""
    conn.cursor().execute(
        "SET NOCOUNT ON; DECLARE @rc INT; "
        "IF APPLOCK_MODE('public', ?, 'Session') <> 'NoLock' BEGIN "
        "EXEC @rc = sp_releaseapplock @Resource = ?, @LockOwner = 'Session'; "
        "IF @rc < 0 THROW 51000, 'Could not release pipeline lock', 1; END;",
        RUN_LOCK, RUN_LOCK,
    )


def end_pipeline_run(conn, execution_id, status, error_message=None) -> None:
    """Close the audit.pipeline_runs row (SUCCESS / FAILED) and commit."""
    cur = conn.cursor()
    cur.execute(
        "UPDATE audit.pipeline_runs SET ended_at = ?, status = ?, error_message = ? "
        "WHERE execution_id = ?",
        utc_now(), status, error_message, execution_id,
    )
    conn.commit()


def log_task(conn, execution_id, task_name, source_table, target_table, started_at, ended_at, status,
             rows_read=0, rows_inserted=0, rows_updated=0, rows_deleted=0, rows_quarantined=0,
             error_message=None, commit=True) -> bool:
    """
    INSERT one audit.task_logs row (and commit it unless commit=False).

    Return False on audit failure. Roll back standalone writes. Propagate rollback failures
    to the flow so it cannot commit pending work through a later audit write.
    """
    try:
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO audit.task_logs "
            "(execution_id, task_name, source_table, target_table, started_at, ended_at, "
            " rows_read, rows_inserted, rows_updated, rows_deleted, rows_quarantined, status, error_message) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            execution_id, task_name, source_table, target_table, started_at, ended_at,
            rows_read, rows_inserted, rows_updated, rows_deleted, rows_quarantined, status, error_message,
        )
        if commit:
            conn.commit()
        return True
    except pyodbc.Error:
        # The owning task rolls back a failed batched write.
        if commit:
            conn.rollback()
        return False


# --------------------------------------------------------------------------- SQL runner
def run_sql_task(conn, execution_id, task_name, query_name, source_table, target_table,
                 fmt_params: dict, sql_params: tuple = (), logger=None) -> dict:
    """Render and run one query file in a single transaction; log the outcome in audit.task_logs."""
    started = utc_now()
    try:
        template = utils.load_query(query_name, str(config.QUERIES_DIR))
        if "{fact_source}" in template:
            # Both fact tasks must evaluate exactly the same attempted order lines.
            template = template.replace("{fact_source}", utils.load_query("fact_source", config.QUERIES_DIR))
        sql = utils.render_query(template, **fmt_params)
        conn.autocommit = False
        cur = conn.cursor()
        cur.execute(sql, *sql_params)
        row = cur.fetchone()  # the single 4-column result set
        counts = dict(rows_read=row[0] or 0, rows_inserted=row[1] or 0,
                      rows_updated=row[2] or 0, rows_deleted=row[3] or 0)
        # the SUCCESS audit row is part of the task's transaction: both are committed or neither
        if not log_task(conn, execution_id, task_name, source_table, target_table,
                        started, utc_now(), 'SUCCESS', commit=False, **counts):
            raise RuntimeError("could not write audit.task_logs; the task's changes were rolled back")
        conn.commit()
        _log(logger, 'info', f"{task_name} OK {counts}")
        return {'success': True, **counts}
    except Exception as e:
        conn.rollback()  # atomicity: nothing half-applied
        log_task(conn, execution_id, task_name, source_table, target_table,
                 started, utc_now(), 'FAILED', error_message=str(e))
        _log(logger, 'error', f"{task_name} FAILED: {e}")
        return {'success': False, 'error': str(e)}


def _base_params() -> dict:
    return dict(
        database_name=config.DATABASE_NAME,
        schema_name=config.SCHEMA_NAME,
        sor_table=config.SOR_TABLE,
    )


# --------------------------------------------------------------------------- staging
def _map_source_rows(conn, execution_id, table) -> None:
    """Preserve row number -> business key before TRUNCATE can reuse the identity."""
    # Only fixed identifiers from the staging model are interpolated.
    fields = validators.PRIMARY_KEYS[table]
    key = ", '|', ".join(f"CONCAT('{field}=', [{field}])" for field in fields)
    if len(fields) > 1:
        key = f"CONCAT({key})"
    conn.cursor().execute(
        "INSERT INTO audit.source_rows (execution_id, SOR_SK, staging_raw_id_sk, record_key) "
        "SELECT ?, (SELECT SOR_SK FROM dbo.Dim_SOR WHERE staging_raw_table_name = ?), "
        f"staging_raw_id_sk, {key} FROM dbo.[{table}]",
        execution_id, table,
    )


def task_load_staging(conn, execution_id, logger) -> dict:
    started = utc_now()
    try:
        conn.autocommit = False
        counts = staging_loader.load_excel_to_staging(
            conn, str(config.RAW_DATA_FILE), config.STAGING_TABLES, commit=False)
        for table in counts:
            _map_source_rows(conn, execution_id, table)
        sheet_by_table = {table: sheet for sheet, table in config.STAGING_TABLES.items()}
        ended = utc_now()
        for table, n in counts.items():
            if not log_task(conn, execution_id, 'load_staging', sheet_by_table.get(table, table), table,
                            started, ended, 'SUCCESS', rows_read=n, rows_inserted=n, commit=False):
                raise RuntimeError("could not write audit.task_logs for load_staging")
        conn.commit()
        total = sum(counts.values())
        _log(logger, 'info', f"load_staging OK tables={len(counts)} rows={total}")
        return {'success': True, 'rows_read': total, 'rows_inserted': total,
                'rows_updated': 0, 'rows_deleted': 0}
    except Exception as e:
        conn.rollback()
        log_task(conn, execution_id, 'load_staging', getattr(config.RAW_DATA_FILE, 'name', None), None,
                 started, utc_now(), 'FAILED', error_message=str(e))
        _log(logger, 'error', f"load_staging FAILED: {e}")
        return {'success': False, 'error': str(e)}


def task_validate_staging(conn, execution_id, logger) -> dict:
    started = utc_now()
    try:
        conn.autocommit = False
        result = validators.validate_staging(
            conn, execution_id, logger, config.VALIDATION_HALT_THRESHOLD, commit=False)
        tables = result.get('tables', {})
        ok = bool(result.get('success'))
        error_message = result.get('error_message')
        ended = utc_now()
        threshold = config.VALIDATION_HALT_THRESHOLD

        for table, info in tables.items():
            rows_read = info.get('rows_read', 0)
            critical = info.get('critical', 0)
            # a table "halted" the run if it was empty or over the critical threshold
            halted = (not ok) and (rows_read == 0 or critical / rows_read > threshold)
            if not log_task(conn, execution_id, 'validate_staging', table, table, started, ended,
                            'FAILED' if halted else 'SUCCESS',
                            rows_read=rows_read,
                            rows_quarantined=info.get('rows_quarantined', 0),
                            error_message=error_message if halted else None, commit=False):
                raise RuntimeError("could not write audit.task_logs for validate_staging")

        # A deliberate validation halt keeps the diagnostics and leaves staging intact.
        conn.commit()
        if not ok:
            _log(logger, 'error', f"validate_staging FAILED: {error_message}")
            return {'success': False, 'error': error_message or 'validation halted'}

        _log(logger, 'info', "validate_staging OK")
        return {'success': True,
                'rows_read': sum(t.get('rows_read', 0) for t in tables.values()),
                'rows_inserted': 0, 'rows_updated': 0, 'rows_deleted': 0,
                'rows_quarantined': sum(t.get('rows_quarantined', 0) for t in tables.values())}
    except Exception as e:
        conn.rollback()
        log_task(conn, execution_id, 'validate_staging', None, None, started, utc_now(),
                 'FAILED', error_message=str(e))
        _log(logger, 'error', f"validate_staging FAILED: {e}")
        return {'success': False, 'error': str(e)}


# --------------------------------------------------------------------------- dimensions
def task_update_dim(conn, execution_id, dim: dict, logger) -> dict:
    """dim = one entry of config.DIMENSIONS."""
    fmt_params = dict(_base_params(), table_name=dim['table'], staging_table=dim['staging_table'])
    if 'history_table' in dim:
        fmt_params['history_table'] = dim['history_table']
    return run_sql_task(conn, execution_id, dim['task_name'], dim['query'],
                        dim['staging_table'], dim['table'],
                        fmt_params, (execution_id,), logger)


# --------------------------------------------------------------------------- fact
def task_update_fact(conn, execution_id, start_date, end_date, logger) -> dict:
    fmt_params = dict(_base_params(), table_name=config.FACT_TABLE, fact_table=config.FACT_TABLE)
    return run_sql_task(conn, execution_id, 'update_fact', 'update_fact',
                        'staging_raw_OrderDetails', config.FACT_TABLE,
                        fmt_params, (start_date, end_date, execution_id), logger)


def task_update_fact_error(conn, execution_id, start_date, end_date, logger) -> dict:
    fmt_params = dict(_base_params(), table_name=config.FACT_ERROR_TABLE, fact_table=config.FACT_TABLE)
    return run_sql_task(conn, execution_id, 'update_fact_error', 'update_fact_error',
                        'staging_raw_OrderDetails', config.FACT_ERROR_TABLE,
                        fmt_params, (start_date, end_date, execution_id), logger)
