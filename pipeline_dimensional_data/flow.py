"""Run the dimensional ETL tasks and record the lifecycle of each run."""

from functools import partial
from types import ModuleType

import pyodbc

import utils
from logger import get_logger
from pipeline_dimensional_data import config


class DimensionalDataFlow:
    """Execute one pipeline run with a shared connection and execution ID."""

    def __init__(self, config_section: str = config.DB_SECTION):
        self.config_section = config_section
        self.execution_id = utils.generate_uuid()
        self.logger = get_logger(self.execution_id)

    def exec(self, start_date: str, end_date: str) -> dict:
        """Run the ETL for the date window and return its task results."""
        conn = None
        audit_writable = False
        error_message = "Pipeline execution did not complete"
        task_results: dict[str, dict] = {}
        try:
            from pipeline_dimensional_data import tasks

            conn = utils.get_connection(config.SQL_SERVER_CONFIG, self.config_section)
            tasks.start_pipeline_run(conn, self.execution_id, start_date, end_date)
            audit_writable = True
            error_message, audit_writable = self._run_tasks(
                tasks, conn, start_date, end_date, task_results
            )
        except (Exception, KeyboardInterrupt) as error:
            error_message = str(error) or type(error).__name__
            self.logger.exception("Pipeline execution failed")
            if conn is not None:
                # Registration may have failed after acquiring a session lock.
                audit_writable = self._rollback_for_audit(conn) and audit_writable
        finally:
            try:
                if audit_writable:
                    status = "SUCCESS" if error_message is None else "FAILED"
                    tasks.end_pipeline_run(conn, self.execution_id, status, error_message)
            except (Exception, KeyboardInterrupt) as error:
                self.logger.exception("Could not finalize the pipeline audit record")
                self._rollback_for_audit(conn)
                error_message = error_message or str(error) or type(error).__name__
            finally:
                if conn is not None:
                    try:
                        tasks.release_pipeline_lock(conn)
                    except (Exception, KeyboardInterrupt) as error:
                        self.logger.exception("Could not release the pipeline lock")
                        error_message = error_message or str(error) or type(error).__name__
                    finally:
                        try:
                            conn.close()
                        except Exception:
                            self.logger.exception("Could not close the pipeline connection")

        return {
            "success": error_message is None,
            "execution_id": self.execution_id,
            "tasks": task_results,
        }

    def _run_tasks(
        self,
        tasks: ModuleType,
        conn: pyodbc.Connection,
        start_date: str,
        end_date: str,
        task_results: dict[str, dict],
    ) -> tuple[str | None, bool]:
        execution_id = self.execution_id
        logger = self.logger
        error_message = None
        audit_writable = True
        pending_tasks = iter(())
        task_name = None
        fact_arguments = (conn, execution_id, start_date, end_date, logger)

        try:
            pending_tasks = iter([
                ("load_staging", partial(tasks.task_load_staging, conn, execution_id, logger)),
                (
                    "validate_staging",
                    partial(tasks.task_validate_staging, conn, execution_id, logger),
                ),
                *[
                    (dim["task_name"], partial(tasks.task_update_dim, conn, execution_id, dim, logger))
                    for dim in config.DIMENSIONS
                ],
                ("update_fact", partial(tasks.task_update_fact, *fact_arguments)),
                ("update_fact_error", partial(tasks.task_update_fact_error, *fact_arguments)),
            ])

            for task_name, run_task in pending_tasks:
                result = run_task()
                task_results[task_name] = result
                if not result["success"]:
                    error_message = result.get("error") or result.get("error_message")
                    error_message = error_message or f"{task_name} failed"
                    logger.error("%s failed: %s", task_name, error_message)
                    break
        except (Exception, KeyboardInterrupt) as error:
            error_message = str(error) or type(error).__name__
            if task_name is not None:
                task_results[task_name] = {"success": False, "error": error_message}
            logger.exception("Unexpected failure while running %s", task_name or "the task setup")
            audit_writable = self._rollback_for_audit(conn)

        for skipped_name, _ in pending_tasks:
            reason = f"Skipped after {task_name} failed: {error_message}"
            task_results[skipped_name] = {"success": False, "status": "SKIPPED", "error": reason}
            logger.warning("%s: %s", skipped_name, reason)
            if audit_writable:
                now = tasks.utc_now()
                try:
                    written = tasks.log_task(
                        conn, execution_id, skipped_name, None, None, now, now,
                        status="SKIPPED", error_message=reason,
                    )
                    if written is False:
                        logger.error("Could not audit skipped task %s", skipped_name)
                except Exception:
                    logger.exception("Could not audit skipped task %s", skipped_name)
                    audit_writable = self._rollback_for_audit(conn)

        return error_message, audit_writable

    def _rollback_for_audit(self, conn: pyodbc.Connection) -> bool:
        """Clear pending changes before calling an audit function that commits."""
        try:
            conn.rollback()
        except (Exception, KeyboardInterrupt):
            self.logger.exception("Could not roll back the connection for audit writes")
            return False
        return True
