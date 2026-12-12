from unittest.mock import MagicMock

import pyodbc
import pytest


@pytest.fixture
def mock_conn():
    return MagicMock(spec=pyodbc.Connection)


@pytest.fixture
def tmp_cfg_file(tmp_path):
    config_path = tmp_path / "sql_server_config.cfg"
    config_path.write_text(
        "[TEST_DDS]\n"
        "Driver={ODBC Driver 18 for SQL Server}\n"
        "Server=localhost,1433\n"
        "Database=ORDER_DDS\n",
        encoding="utf-8",
    )
    return config_path


@pytest.fixture
def sample_dates():
    return "1996-07-01", "1998-12-31"
