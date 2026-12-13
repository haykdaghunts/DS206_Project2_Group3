from unittest.mock import Mock, call
from uuid import UUID

import pyodbc
import pytest

import main
import pipeline_dimensional_data
from pipeline_dimensional_data import config, flow


DIMENSION_TASKS = [entry["task_name"] for entry in config.DIMENSIONS]
FACT_TASKS = ["update_fact", "update_fact_error"]
TASK_NAMES = ["load_staging", "validate_staging", *DIMENSION_TASKS, *FACT_TASKS]


@pytest.fixture
def mock_tasks(monkeypatch):
    task_functions = (
        "task_load_staging",
        "task_validate_staging",
        "task_update_dim",
        "task_update_fact",
        "task_update_fact_error",
    )
    tasks = Mock(spec=["start_pipeline_run", "end_pipeline_run", "release_pipeline_lock",
                       "utc_now", "log_task", *task_functions])
    for name in task_functions:
        getattr(tasks, name).return_value = {"success": True, "rows_read": 1}
    monkeypatch.setattr(pipeline_dimensional_data, "tasks", tasks, raising=False)
    return tasks


@pytest.fixture
def connect(monkeypatch, mock_conn):
    get_connection = Mock(return_value=mock_conn)
    monkeypatch.setattr(flow.utils, "get_connection", get_connection)
    return get_connection


@pytest.fixture
def run_log(monkeypatch):
    get_logger = Mock(return_value=Mock(spec=["error", "exception", "warning"]))
    monkeypatch.setattr(flow, "get_logger", get_logger)
    return get_logger


def assert_skipped(result, mock_tasks, mock_conn, expected, failed_task):
    skipped_results = [
        name for name, task_result in result["tasks"].items()
        if task_result.get("status") == "SKIPPED"
    ]
    assert skipped_results == expected
    assert [entry.args[2] for entry in mock_tasks.log_task.call_args_list] == expected
    for entry in mock_tasks.log_task.call_args_list:
        assert entry.args[:2] == (mock_conn, result["execution_id"])
        assert entry.kwargs["status"] == "SKIPPED"
        assert failed_task in entry.kwargs["error_message"]


def test_exec_runs_tasks_in_order_with_one_execution_id(
    mock_tasks, connect, run_log, mock_conn, sample_dates, tmp_cfg_file, monkeypatch
):
    monkeypatch.setattr(config, "SQL_SERVER_CONFIG", tmp_cfg_file)
    pipeline = flow.DimensionalDataFlow(config_section="TEST_DDS")
    execution_id = pipeline.execution_id
    run_log.assert_called_once_with(execution_id)
    assert UUID(execution_id).version == 4

    start_date, end_date = sample_dates
    result = pipeline.exec(start_date, end_date)

    assert result["success"] is True
    assert result["execution_id"] == execution_id
    assert list(result["tasks"]) == TASK_NAMES
    assert all(task == {"success": True, "rows_read": 1} for task in result["tasks"].values())
    connect.assert_called_once_with(tmp_cfg_file, "TEST_DDS")
    assert mock_tasks.mock_calls == [
        call.start_pipeline_run(mock_conn, execution_id, start_date, end_date),
        call.task_load_staging(mock_conn, execution_id, pipeline.logger),
        call.task_validate_staging(mock_conn, execution_id, pipeline.logger),
        *[
            call.task_update_dim(mock_conn, execution_id, entry, pipeline.logger)
            for entry in config.DIMENSIONS
        ],
        call.task_update_fact(mock_conn, execution_id, start_date, end_date, pipeline.logger),
        call.task_update_fact_error(mock_conn, execution_id, start_date, end_date, pipeline.logger),
        call.end_pipeline_run(mock_conn, execution_id, "SUCCESS", None),
        call.release_pipeline_lock(mock_conn),
    ]
    mock_conn.close.assert_called_once_with()


def test_exec_skips_every_downstream_task_when_validation_fails(
    mock_tasks, connect, run_log, mock_conn, sample_dates
):
    failure = {"success": False, "error_message": "Too many invalid orders"}
    mock_tasks.task_validate_staging.return_value = failure
    pipeline = flow.DimensionalDataFlow()

    result = pipeline.exec(*sample_dates)

    assert result["success"] is False
    assert result["tasks"]["validate_staging"] == failure
    mock_tasks.task_update_dim.assert_not_called()
    mock_tasks.task_update_fact.assert_not_called()
    mock_tasks.task_update_fact_error.assert_not_called()
    assert_skipped(result, mock_tasks, mock_conn, TASK_NAMES[2:], "validate_staging")
    mock_tasks.end_pipeline_run.assert_called_once_with(
        mock_conn, pipeline.execution_id, "FAILED", "Too many invalid orders"
    )
    connect.assert_called_once_with(config.SQL_SERVER_CONFIG, config.DB_SECTION)
    mock_conn.close.assert_called_once_with()


def test_exec_stops_after_the_third_dimension_fails(
    mock_tasks, connect, run_log, mock_conn, sample_dates
):
    mock_tasks.task_update_dim.side_effect = [
        {"success": True},
        {"success": True},
        {"success": False, "error": "Category update failed"},
    ]
    pipeline = flow.DimensionalDataFlow()

    result = pipeline.exec(*sample_dates)

    assert result["success"] is False
    assert mock_tasks.task_update_dim.call_args_list == [
        call(mock_conn, pipeline.execution_id, entry, pipeline.logger)
        for entry in config.DIMENSIONS[:3]
    ]
    mock_tasks.task_update_fact.assert_not_called()
    mock_tasks.task_update_fact_error.assert_not_called()
    assert_skipped(
        result, mock_tasks, mock_conn, [*DIMENSION_TASKS[3:], *FACT_TASKS], "update_dim_categories"
    )
    mock_tasks.end_pipeline_run.assert_called_once_with(
        mock_conn, pipeline.execution_id, "FAILED", "Category update failed"
    )


@pytest.mark.parametrize("task_error", [RuntimeError("Unexpected task error"), KeyboardInterrupt()])
def test_exec_rolls_back_an_unexpected_task_failure_before_auditing_skips(
    task_error, mock_tasks, connect, run_log, mock_conn, sample_dates
):
    mock_tasks.task_load_staging.side_effect = task_error

    def audit_after_rollback(*args, **kwargs):
        mock_conn.rollback.assert_called_once_with()

    mock_tasks.log_task.side_effect = audit_after_rollback
    pipeline = flow.DimensionalDataFlow()

    result = pipeline.exec(*sample_dates)

    message = str(task_error) or type(task_error).__name__
    assert result["success"] is False
    assert result["tasks"]["load_staging"] == {"success": False, "error": message}
    mock_tasks.task_validate_staging.assert_not_called()
    assert_skipped(result, mock_tasks, mock_conn, TASK_NAMES[1:], "load_staging")
    mock_tasks.end_pipeline_run.assert_called_once_with(
        mock_conn, pipeline.execution_id, "FAILED", message
    )
    mock_conn.rollback.assert_called_once_with()
    mock_conn.close.assert_called_once_with()


def test_exec_avoids_committing_on_a_connection_that_cannot_roll_back(
    mock_tasks, connect, run_log, mock_conn, sample_dates
):
    mock_tasks.task_load_staging.side_effect = RuntimeError("Unexpected task error")
    mock_conn.rollback.side_effect = pyodbc.Error("Connection unavailable")
    pipeline = flow.DimensionalDataFlow()

    result = pipeline.exec(*sample_dates)

    assert result["success"] is False
    assert all(result["tasks"][name]["status"] == "SKIPPED" for name in TASK_NAMES[1:])
    mock_tasks.log_task.assert_not_called()
    mock_tasks.end_pipeline_run.assert_not_called()
    mock_conn.close.assert_called_once_with()


def test_exec_returns_failure_when_connection_cannot_open(
    mock_tasks, connect, run_log, sample_dates
):
    connect.side_effect = pyodbc.Error("Connection unavailable")
    pipeline = flow.DimensionalDataFlow()

    result = pipeline.exec(*sample_dates)

    assert result == {"success": False, "execution_id": pipeline.execution_id, "tasks": {}}
    mock_tasks.start_pipeline_run.assert_not_called()
    mock_tasks.end_pipeline_run.assert_not_called()


def test_exec_closes_connection_when_run_registration_fails(
    mock_tasks, connect, run_log, mock_conn, sample_dates
):
    mock_tasks.start_pipeline_run.side_effect = pyodbc.Error("Audit insert failed")

    result = flow.DimensionalDataFlow().exec(*sample_dates)

    assert result["success"] is False
    assert result["tasks"] == {}
    mock_tasks.task_load_staging.assert_not_called()
    mock_tasks.end_pipeline_run.assert_not_called()
    mock_tasks.release_pipeline_lock.assert_called_once_with(mock_conn)
    mock_conn.close.assert_called_once_with()


def test_exec_keeps_the_original_failure_if_a_skipped_audit_write_fails(
    mock_tasks, connect, run_log, mock_conn, sample_dates
):
    mock_tasks.task_update_fact.return_value = {"success": False, "error": "Fact update failed"}
    mock_tasks.log_task.side_effect = pyodbc.Error("Audit insert failed")
    pipeline = flow.DimensionalDataFlow()

    result = pipeline.exec(*sample_dates)

    assert result["success"] is False
    assert_skipped(result, mock_tasks, mock_conn, ["update_fact_error"], "update_fact")
    mock_conn.rollback.assert_called_once_with()
    mock_tasks.end_pipeline_run.assert_called_once_with(
        mock_conn, pipeline.execution_id, "FAILED", "Fact update failed"
    )
    mock_conn.close.assert_called_once_with()


def test_exec_closes_connection_when_audit_finalization_fails(
    mock_tasks, connect, run_log, mock_conn, sample_dates
):
    mock_tasks.end_pipeline_run.side_effect = pyodbc.Error("Audit update failed")

    result = flow.DimensionalDataFlow().exec(*sample_dates)

    assert result["success"] is False
    assert len(result["tasks"]) == len(TASK_NAMES)
    mock_tasks.release_pipeline_lock.assert_called_once_with(mock_conn)
    mock_conn.close.assert_called_once_with()


@pytest.fixture
def cli_flow(monkeypatch):
    pipeline_class = Mock()
    monkeypatch.setattr(main, "DimensionalDataFlow", pipeline_class)
    return pipeline_class


@pytest.mark.parametrize(
    "start_date,end_date,expected_error",
    [
        ("1996/07/01", "1998-12-31", "valid date in YYYY-MM-DD format"),
        ("1996-7-1", "1998-12-31", "valid date in YYYY-MM-DD format"),
        ("1996-07-01", "1998-02-29", "valid date in YYYY-MM-DD format"),
        ("1998-12-31", "1996-07-01", "--start_date must be on or before --end_date"),
    ],
)
def test_cli_rejects_invalid_date_windows(start_date, end_date, expected_error, cli_flow, capsys):
    with pytest.raises(SystemExit) as raised:
        main.main([f"--start_date={start_date}", f"--end_date={end_date}"])

    assert raised.value.code == 1
    assert expected_error in capsys.readouterr().err
    cli_flow.assert_not_called()


@pytest.mark.parametrize(
    "provided,missing", [("start_date", "end_date"), ("end_date", "start_date")]
)
def test_cli_requires_both_date_options(provided, missing, cli_flow, capsys):
    with pytest.raises(SystemExit) as raised:
        main.main([f"--{provided}=1996-07-01"])

    assert raised.value.code == 1
    assert f"the following arguments are required: --{missing}" in capsys.readouterr().err
    cli_flow.assert_not_called()


def test_cli_reports_success_for_a_single_day_window(cli_flow, capsys):
    cli_flow.return_value.exec.return_value = {
        "success": True,
        "execution_id": "fixture-success-id",
        "tasks": {"load_staging": {"success": True}},
    }

    with pytest.raises(SystemExit) as raised:
        main.main(["--start_date=1996-07-04", "--end_date=1996-07-04"])

    assert raised.value.code == 0
    cli_flow.return_value.exec.assert_called_once_with("1996-07-04", "1996-07-04")
    assert capsys.readouterr().out.splitlines() == [
        "Pipeline SUCCESS | execution_id=fixture-success-id",
        "  load_staging | SUCCESS",
    ]


def test_cli_reports_failure_and_skipped_tasks(cli_flow, capsys, sample_dates):
    cli_flow.return_value.exec.return_value = {
        "success": False,
        "execution_id": "fixture-failure-id",
        "tasks": {
            "validate_staging": {"success": False, "error": "Invalid data"},
            "update_fact": {"success": False, "status": "SKIPPED"},
        },
    }
    start_date, end_date = sample_dates

    with pytest.raises(SystemExit) as raised:
        main.main(["--start_date", start_date, "--end_date", end_date])

    assert raised.value.code == 1
    cli_flow.return_value.exec.assert_called_once_with(start_date, end_date)
    assert capsys.readouterr().out.splitlines() == [
        "Pipeline FAILED | execution_id=fixture-failure-id",
        "  validate_staging | FAILED",
        "  update_fact | SKIPPED",
    ]
