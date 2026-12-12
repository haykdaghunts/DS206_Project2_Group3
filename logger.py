"""Structured console and file logging for dimensional pipeline runs."""

import logging
import os
from threading import Lock

from pipeline_dimensional_data.config import PROJECT_ROOT


_LOG_FILE = PROJECT_ROOT / "logs" / "logs_dimensional_data_pipeline.txt"
_HANDLER_LOCK = Lock()


def get_logger(execution_id: str, name: str = "dimensional_pipeline") -> logging.LoggerAdapter:
    """Return a logger that attaches the execution ID to every message."""
    pipeline_logger = logging.getLogger(name)

    with _HANDLER_LOCK:
        if not pipeline_logger.handlers:
            os.makedirs(_LOG_FILE.parent, exist_ok=True)
            formatter = logging.Formatter(
                "%(asctime)s | %(levelname)-8s | %(execution_id)s | %(module)s | %(message)s"
            )
            file_handler = logging.FileHandler(_LOG_FILE, mode="a", encoding="utf-8")
            console_handler = logging.StreamHandler()
            file_handler.setFormatter(formatter)
            console_handler.setFormatter(formatter)

            pipeline_logger.setLevel(logging.INFO)
            pipeline_logger.propagate = False
            pipeline_logger.addHandler(file_handler)
            pipeline_logger.addHandler(console_handler)

    return logging.LoggerAdapter(pipeline_logger, {"execution_id": execution_id})
