"""Unit tests for pipeline_dimensional_data/tasks.py. No database: everything is mocked."""
from unittest.mock import MagicMock, patch

import pyodbc
import pytest

from pipeline_dimensional_data import config, tasks

EID = "11111111-1111-1111-1111-111111111111"
START, END = "1996-07-01", "1998-12-31"

# positional layout of the log_task(...) calls made by tasks.py
STATUS_ARG = 7


@pytest.fixture
def conn():
    c = MagicMock()
    c.cursor.return_value.fetchone.return_value = (10, 3, 2, 1)
    return c


def _dim(table):
    return next(d for d in config.DIMENSIONS if d["table"] == table)


# --------------------------------------------------------------------------- run_sql_task
def test_run_sql_task_success(conn):
    with patch.object(tasks.utils, "load_query", return_value="SELECT 1 FROM {table_name}"), \
         patch.object(tasks, "log_task") as log:
        result = tasks.run_sql_task(conn, EID, "t", "q", "src", "tgt", {"table_name": "X"}, (EID,))

    conn.cursor.return_value.execute.assert_called_once_with("SELECT 1 FROM X", EID)
    conn.commit.assert_called_once()
    conn.rollback.assert_not_called()
    assert result == {"success": True, "rows_read": 10, "rows_inserted": 3,
                      "rows_updated": 2, "rows_deleted": 1}
    log.assert_called_once()
    assert log.call_args.args[STATUS_ARG] == "SUCCESS"
    assert log.call_args.kwargs["rows_inserted"] == 3


def test_run_sql_task_null_counts_become_zero(conn):
    conn.cursor.return_value.fetchone.return_value = (5, None, None, None)
    with patch.object(tasks.utils, "load_query", return_value="SELECT 1"), patch.object(tasks, "log_task"):
        result = tasks.run_sql_task(conn, EID, "t", "q", "src", "tgt", {})
    assert result["success"] is True
    assert (result["rows_inserted"], result["rows_updated"], result["rows_deleted"]) == (0, 0, 0)


def test_run_sql_task_pyodbc_error_rolls_back_and_does_not_raise(conn):
    conn.cursor.return_value.execute.side_effect = pyodbc.Error("boom")
    with patch.object(tasks.utils, "load_query", return_value="SELECT 1"), \
         patch.object(tasks, "log_task") as log:
        result = tasks.run_sql_task(conn, EID, "t", "q", "src", "tgt", {})

    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()
    assert result["success"] is False
    assert "boom" in result["error"]
    assert log.call_args.args[STATUS_ARG] == "FAILED"
    assert "boom" in log.call_args.kwargs["error_message"]


def test_run_sql_task_missing_sql_file(conn):
    with patch.object(tasks.utils, "load_query", side_effect=FileNotFoundError("nope.sql")), \
         patch.object(tasks, "log_task") as log:
        result = tasks.run_sql_task(conn, EID, "t", "q", "src", "tgt", {})

    assert result["success"] is False
    conn.cursor.return_value.execute.assert_not_called()
    assert log.call_args.args[STATUS_ARG] == "FAILED"


def test_run_sql_task_none_format_param_fails_cleanly(conn):
    with patch.object(tasks.utils, "load_query", return_value="SELECT 1 FROM {table_name}"), \
         patch.object(tasks, "log_task"):
        result = tasks.run_sql_task(conn, EID, "t", "q", "src", "tgt", {"table_name": None})

    assert result["success"] is False
    conn.cursor.return_value.execute.assert_not_called()


def test_run_sql_task_fails_and_rolls_back_when_audit_insert_fails(conn):
    # the real SQL works, the SUCCESS audit INSERT fails (and so does the FAILED one):
    # the task must not report success without its audit row, and nothing is committed
    conn.cursor.return_value.execute.side_effect = [None, pyodbc.Error("audit down"), pyodbc.Error("audit down")]
    with patch.object(tasks.utils, "load_query", return_value="SELECT 1"):
        result = tasks.run_sql_task(conn, EID, "t", "q", "src", "tgt", {})
    assert result["success"] is False
    assert "audit.task_logs" in result["error"]
    conn.commit.assert_not_called()
    conn.rollback.assert_called()


def test_run_sql_task_writes_success_row_inside_the_task_transaction(conn):
    with patch.object(tasks.utils, "load_query", return_value="SELECT 1"), \
         patch.object(tasks, "log_task", return_value=True) as log:
        tasks.run_sql_task(conn, EID, "t", "q", "src", "tgt", {})
    assert log.call_args.kwargs["commit"] is False   # committed together with the task
    conn.commit.assert_called_once()


# --------------------------------------------------------------------------- audit helpers
def test_log_task_failure_does_not_raise(conn):
    conn.cursor.return_value.execute.side_effect = pyodbc.Error("audit down")
    assert tasks.log_task(conn, EID, "t", "s", "d", None, None, "SUCCESS") is False  # must not raise
    conn.rollback.assert_called_once()


def test_log_task_without_commit_leaves_the_transaction_open(conn):
    assert tasks.log_task(conn, EID, "t", "s", "d", None, None, "SUCCESS", commit=False) is True
    conn.cursor.return_value.execute.assert_called_once()
    conn.commit.assert_not_called()


def test_log_task_inserts_and_commits(conn):
    tasks.log_task(conn, EID, "t", "s", "d", None, None, "SUCCESS", rows_read=4)
    conn.cursor.return_value.execute.assert_called_once()
    assert "audit.task_logs" in conn.cursor.return_value.execute.call_args.args[0]
    conn.commit.assert_called_once()


def test_start_and_end_pipeline_run_commit(conn):
    tasks.start_pipeline_run(conn, EID, START, END)
    tasks.end_pipeline_run(conn, EID, "SUCCESS")
    assert conn.commit.call_count == 2
    sqls = [c.args[0] for c in conn.cursor.return_value.execute.call_args_list]
    assert "sp_getapplock" in sqls[0]                                   # one run at a time
    assert "audit.source_rows" in sqls[1]  # schema checks run only after acquiring the lock
    assert "status = 'FAILED'" in sqls[2] and "WHERE status = 'RUNNING'" in sqls[2]  # stale runs
    assert "audit.pipeline_runs" in sqls[3] and "INSERT" in sqls[3]
    assert "UPDATE" in sqls[4]


def test_start_pipeline_run_refuses_when_another_run_holds_the_lock(conn):
    conn.cursor.return_value.fetchone.return_value = (-1,)   # sp_getapplock: lock not granted
    with pytest.raises(RuntimeError, match="Another pipeline run is in progress"):
        tasks.start_pipeline_run(conn, EID, START, END)
    sqls = [c.args[0] for c in conn.cursor.return_value.execute.call_args_list]
    assert len(sqls) == 1                                    # no stale clean-up, no INSERT
    conn.commit.assert_not_called()


# --------------------------------------------------------------------------- dimension / fact wrappers
def test_task_update_fact_passes_dates_then_execution_id(conn):
    with patch.object(tasks, "run_sql_task", return_value={"success": True}) as run:
        tasks.task_update_fact(conn, EID, START, END, None)
    args = run.call_args.args
    assert args[3] == "update_fact"
    assert args[6]["table_name"] == config.FACT_TABLE
    assert args[7] == (START, END, EID)


def test_task_update_fact_error_passes_fact_table_and_dates(conn):
    with patch.object(tasks, "run_sql_task", return_value={"success": True}) as run:
        tasks.task_update_fact_error(conn, EID, START, END, None)
    args = run.call_args.args
    assert args[3] == "update_fact_error"
    assert args[6]["table_name"] == config.FACT_ERROR_TABLE
    assert args[6]["fact_table"] == config.FACT_TABLE
    assert args[7] == (START, END, EID)


def test_task_update_dim_suppliers_includes_history_table(conn):
    dim = _dim("DimSuppliers")
    with patch.object(tasks, "run_sql_task", return_value={"success": True}) as run:
        tasks.task_update_dim(conn, EID, dim, None)
    fmt = run.call_args.args[6]
    assert fmt["history_table"] == dim["history_table"]
    assert fmt["table_name"] == "DimSuppliers"
    assert fmt["staging_table"] == dim["staging_table"]
    assert run.call_args.args[7] == (EID,)


def test_task_update_dim_region_has_no_history_table(conn):
    with patch.object(tasks, "run_sql_task", return_value={"success": True}) as run:
        tasks.task_update_dim(conn, EID, _dim("DimRegion"), None)
    assert "history_table" not in run.call_args.args[6]


# --------------------------------------------------------------------------- staging tasks
def test_task_load_staging_logs_one_row_per_table(conn):
    counts = {"staging_raw_Orders": 830, "staging_raw_Categories": 8}
    with patch.object(tasks.staging_loader, "load_excel_to_staging", return_value=counts), \
         patch.object(tasks, "log_task") as log:
        result = tasks.task_load_staging(conn, EID, None)

    assert result["success"] is True
    assert result["rows_inserted"] == 838
    assert log.call_count == 2
    assert all(c.kwargs["commit"] is False for c in log.call_args_list)
    conn.commit.assert_called_once()
    assert all(c.args[STATUS_ARG] == "SUCCESS" for c in log.call_args_list)


def test_task_load_staging_fails_when_audit_rows_cannot_be_written(conn):
    with patch.object(tasks.staging_loader, "load_excel_to_staging", return_value={"staging_raw_Orders": 830}), \
         patch.object(tasks, "log_task", return_value=False):
        result = tasks.task_load_staging(conn, EID, None)
    assert result["success"] is False
    assert "audit.task_logs" in result["error"]


def test_task_validate_staging_fails_when_audit_rows_cannot_be_written(conn):
    ok = {"success": True, "error_message": None,
          "tables": {"staging_raw_Orders": {"rows_read": 100, "rows_valid": 100,
                                            "rows_quarantined": 0, "critical": 0, "warnings": 0}}}
    with patch.object(tasks.validators, "validate_staging", return_value=ok), \
         patch.object(tasks, "log_task", return_value=False):
        result = tasks.task_validate_staging(conn, EID, None)
    assert result["success"] is False
    assert "audit.task_logs" in result["error"]


def test_task_load_staging_loader_exception_returns_failure(conn):
    with patch.object(tasks.staging_loader, "load_excel_to_staging", side_effect=RuntimeError("bad excel")), \
         patch.object(tasks, "log_task") as log:
        result = tasks.task_load_staging(conn, EID, None)

    assert result["success"] is False
    assert "bad excel" in result["error"]
    assert log.call_args.args[STATUS_ARG] == "FAILED"


def test_task_validate_staging_halt_returns_failure(conn):
    halted = {"success": False, "error_message": "staging_raw_Orders: 10/100 critical rows",
              "tables": {"staging_raw_Orders": {"rows_read": 100, "rows_valid": 90,
                                                "rows_quarantined": 0, "critical": 10, "warnings": 0},
                         "staging_raw_Region": {"rows_read": 4, "rows_valid": 4,
                                                "rows_quarantined": 0, "critical": 0, "warnings": 0}}}
    with patch.object(tasks.validators, "validate_staging", return_value=halted), \
         patch.object(tasks, "log_task") as log:
        result = tasks.task_validate_staging(conn, EID, None)

    assert result["success"] is False
    assert "critical" in result["error"]
    statuses = {c.args[3]: c.args[STATUS_ARG] for c in log.call_args_list}  # keyed by target table
    assert statuses["staging_raw_Orders"] == "FAILED"
    assert statuses["staging_raw_Region"] == "SUCCESS"


def test_task_validate_staging_passes_rows_quarantined_to_log_task(conn):
    ok = {"success": True, "error_message": None,
          "tables": {"staging_raw_Orders": {"rows_read": 100, "rows_valid": 99,
                                            "rows_quarantined": 1, "critical": 1, "warnings": 0}}}
    with patch.object(tasks.validators, "validate_staging", return_value=ok) as validate, \
         patch.object(tasks, "log_task") as log:
        result = tasks.task_validate_staging(conn, EID, None)

    assert result["success"] is True
    assert result["rows_quarantined"] == 1
    assert log.call_args.kwargs["rows_quarantined"] == 1
    assert log.call_args.kwargs["rows_read"] == 100
    # the halt threshold comes from config
    assert validate.call_args.args[3] == config.VALIDATION_HALT_THRESHOLD
    assert validate.call_args.kwargs["commit"] is False
    assert log.call_args.kwargs["commit"] is False
    conn.commit.assert_called_once()


def test_task_validate_staging_unexpected_exception_returns_failure(conn):
    with patch.object(tasks.validators, "validate_staging", side_effect=RuntimeError("kaput")), \
         patch.object(tasks, "log_task"):
        result = tasks.task_validate_staging(conn, EID, None)
    assert result["success"] is False
    assert "kaput" in result["error"]
