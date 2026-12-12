import os
from unittest.mock import mock_open, patch
from uuid import UUID

import pyodbc
import pytest

import utils


SQL_CONFIG_FILE = "sql_server_config.cfg"
SQL_CONFIG = """\
[ORDER_DDS]
Driver={ODBC Driver 18 for SQL Server}
Server=localhost,1433
Database=ORDER_DDS
UID=sa
PWD=
Encrypt=yes
TrustServerCertificate=yes
"""


@pytest.fixture(autouse=True)
def clear_database_environment(monkeypatch):
    for variable in ("DB_SERVER", "DB_USER", "MSSQL_SA_PASSWORD"):
        monkeypatch.delenv(variable, raising=False)


@pytest.fixture
def sql_login_config():
    return {
        "Driver": "{ODBC Driver 18 for SQL Server}",
        "Server": "localhost,1433",
        "Database": "ORDER_DDS",
        "UID": "sa",
        "PWD": "fixture-password",
        "Encrypt": "yes",
        "TrustServerCertificate": "yes",
    }


def test_load_query_reads_the_exact_filename(tmp_path):
    sql = "SELECT ProductID FROM dbo.staging_raw_Products;"
    with patch("builtins.open", mock_open(read_data=sql)) as open_file:
        assert utils.load_query("update_dim_products", tmp_path) == sql

    open_file.assert_called_once_with(
        os.path.join(tmp_path, "update_dim_products.sql"), encoding="utf-8-sig"
    )


def test_load_query_raises_for_a_missing_file(tmp_path):
    with patch("builtins.open", side_effect=FileNotFoundError):
        with pytest.raises(FileNotFoundError):
            utils.load_query("update_dim_products", tmp_path)


def test_get_sql_config_reads_group_settings(sql_login_config):
    with patch("builtins.open", mock_open(read_data=SQL_CONFIG)):
        assert utils.get_sql_config(SQL_CONFIG_FILE, "ORDER_DDS") == {
            **sql_login_config,
            "PWD": "",
        }


def test_get_sql_config_overrides_server_user_and_password(monkeypatch):
    monkeypatch.setenv("DB_SERVER", "fixture-host,1434")
    monkeypatch.setenv("DB_USER", "fixture-user")
    monkeypatch.setenv("MSSQL_SA_PASSWORD", "fixture%password")
    config_text = SQL_CONFIG.replace("PWD=\n", "PWD=file-password\n")

    with patch("builtins.open", mock_open(read_data=config_text)):
        config = utils.get_sql_config(SQL_CONFIG_FILE, "ORDER_DDS")

    assert config["Server"] == "fixture-host,1434"
    assert config["UID"] == "fixture-user"
    assert config["PWD"] == "fixture%password"


def test_get_sql_config_preserves_a_literal_percent_in_a_file_password():
    config_text = SQL_CONFIG.replace("PWD=\n", "PWD=fixture%password\n")
    with patch("builtins.open", mock_open(read_data=config_text)):
        assert utils.get_sql_config(SQL_CONFIG_FILE, "ORDER_DDS")["PWD"] == "fixture%password"


@pytest.mark.parametrize("contents", ["", "[DifferentDatabase]\nDatabase=Example\n"])
def test_get_sql_config_requires_the_named_section(contents):
    with patch("builtins.open", mock_open(read_data=contents)):
        with pytest.raises(ValueError, match="section 'ORDER_DDS' not found"):
            utils.get_sql_config(SQL_CONFIG_FILE, "ORDER_DDS")


@pytest.mark.parametrize("key", ["Driver", "Server", "Database"])
def test_get_sql_config_rejects_an_empty_required_setting(key):
    lines = [f"{key}=" if line.startswith(f"{key}=") else line for line in SQL_CONFIG.splitlines()]
    with patch("builtins.open", mock_open(read_data="\n".join(lines))):
        with pytest.raises(ValueError, match=f"non-empty {key}"):
            utils.get_sql_config(SQL_CONFIG_FILE, "ORDER_DDS")


def test_get_sql_config_raises_value_error_for_a_missing_file():
    with patch("builtins.open", side_effect=FileNotFoundError):
        with pytest.raises(ValueError, match="config file not found"):
            utils.get_sql_config(SQL_CONFIG_FILE, "ORDER_DDS")


def test_create_connection_string_with_sql_login(sql_login_config):
    result = utils.create_connection_string(sql_login_config)

    assert result == (
        "Driver={ODBC Driver 18 for SQL Server};Server=localhost,1433;Database=ORDER_DDS;"
        "UID=sa;PWD=fixture-password;Encrypt=yes;TrustServerCertificate=yes;"
    )


def test_create_connection_string_with_trusted_authentication(sql_login_config):
    sql_login_config["Trusted_Connection"] = "Yes"

    result = utils.create_connection_string(sql_login_config)

    assert result == (
        "Driver={ODBC Driver 18 for SQL Server};Server=localhost,1433;Database=ORDER_DDS;"
        "Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes;"
    )


def test_create_connection_string_quotes_password_with_odbc_delimiters(sql_login_config):
    sql_login_config["PWD"] = "example;closing}brace"

    assert "PWD={example;closing}}brace};" in utils.create_connection_string(sql_login_config)


@pytest.mark.parametrize(
    "options, expected_autocommit", [({}, False), ({"autocommit": True}, True)]
)
def test_get_connection_passes_the_connection_string_and_autocommit(options, expected_autocommit):
    with (
        patch("builtins.open", mock_open(read_data=SQL_CONFIG)),
        patch("pyodbc.connect") as connect,
    ):
        connection = utils.get_connection(SQL_CONFIG_FILE, "ORDER_DDS", **options)

    assert connection is connect.return_value
    connect.assert_called_once_with(
        "Driver={ODBC Driver 18 for SQL Server};Server=localhost,1433;Database=ORDER_DDS;"
        "UID=sa;PWD=;Encrypt=yes;TrustServerCertificate=yes;",
        autocommit=expected_autocommit,
    )


def test_get_connection_propagates_pyodbc_errors():
    error = pyodbc.Error("fixture connection failure")
    with (
        patch("builtins.open", mock_open(read_data=SQL_CONFIG)),
        patch("pyodbc.connect", side_effect=error),
    ):
        with pytest.raises(pyodbc.Error) as raised:
            utils.get_connection(SQL_CONFIG_FILE, "ORDER_DDS")

    assert raised.value is error


def test_generate_uuid_returns_distinct_uuid4_strings():
    first = utils.generate_uuid()
    second = utils.generate_uuid()

    assert UUID(first).version == UUID(second).version == 4
    assert first != second


def test_render_query_preserves_pyodbc_value_markers():
    sql = "SELECT * FROM {database_name}.{schema_name}.{table_name} WHERE OrderDate >= ?;"

    assert utils.render_query(
        sql, database_name="ORDER_DDS", schema_name="dbo", table_name="FactOrders"
    ) == "SELECT * FROM ORDER_DDS.dbo.FactOrders WHERE OrderDate >= ?;"


@pytest.mark.parametrize("table_name", [None, ""])
def test_render_query_rejects_empty_placeholder_values(table_name):
    with pytest.raises(ValueError, match="'table_name' requires a value"):
        utils.render_query("SELECT * FROM dbo.{table_name};", table_name=table_name)


def test_render_query_rejects_a_missing_placeholder():
    with pytest.raises(ValueError, match="Missing SQL placeholder: table_name"):
        utils.render_query("SELECT * FROM dbo.{table_name};")
