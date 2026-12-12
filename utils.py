from __future__ import annotations

import configparser
import os
import uuid

import pyodbc


def load_query(query_name: str, input_dir: str | os.PathLike[str]) -> str:
    """Read the exact SQL file named by the query, without its extension."""
    path = os.path.join(input_dir, f"{query_name}.sql")
    with open(path, encoding="utf-8-sig") as query_file:
        return query_file.read()


def get_sql_config(filename: str | os.PathLike[str], section: str) -> dict[str, str]:
    """Read a SQL Server config section and apply database environment overrides."""
    parser = configparser.ConfigParser(interpolation=None)
    try:
        with open(filename, encoding="utf-8-sig") as config_file:
            parser.read_file(config_file)
    except FileNotFoundError as error:
        raise ValueError(f"SQL config file not found: {filename}") from error
    except configparser.Error:
        raise ValueError(f"Invalid SQL config file: {filename}") from None

    if not parser.has_section(section):
        raise ValueError(f"SQL config section {section!r} not found in {filename}")

    settings = parser[section]
    required_keys = ("Driver", "Server", "Database")
    optional_keys = ("UID", "PWD", "Trusted_Connection", "Encrypt", "TrustServerCertificate")
    config = {key: settings.get(key, "") for key in required_keys}
    config.update({key: settings[key] for key in optional_keys if key in settings})

    for key, variable in (
        ("Server", "DB_SERVER"),
        ("UID", "DB_USER"),
        ("PWD", "MSSQL_SA_PASSWORD"),
    ):
        if variable in os.environ:
            config[key] = os.environ[variable]

    for key in required_keys:
        if not config[key].strip():
            raise ValueError(f"SQL config section {section!r} requires a non-empty {key}")
    return config


def _odbc_value(value: str) -> str:
    """Quote values that would otherwise be misread by the ODBC parser."""
    if ";" in value or value.startswith("{") or "}" in value or value != value.strip():
        escaped = value.replace("}", "}}")
        return f"{{{escaped}}}"
    return value


def create_connection_string(cfg: dict[str, str]) -> str:
    """Build a SQL Server ODBC string using SQL login or trusted authentication."""
    driver = cfg["Driver"]
    if not (driver.startswith("{") and driver.endswith("}")):
        driver = _odbc_value(driver)

    options = {"Server": cfg["Server"], "Database": cfg["Database"]}
    if cfg.get("Trusted_Connection", "").strip().casefold() == "yes":
        options["Trusted_Connection"] = "yes"
    else:
        options["UID"] = cfg.get("UID", "")
        options["PWD"] = cfg.get("PWD", "")

    for key in ("Encrypt", "TrustServerCertificate"):
        if key in cfg:
            options[key] = cfg[key]

    return f"Driver={driver};" + "".join(
        f"{key}={_odbc_value(value)};" for key, value in options.items()
    )


def get_connection(
    filename: str | os.PathLike[str], section: str, autocommit: bool = False
) -> pyodbc.Connection:
    """Open an ODBC connection using the requested transaction mode."""
    config = get_sql_config(filename, section)
    return pyodbc.connect(create_connection_string(config), autocommit=autocommit)


def generate_uuid() -> str:
    """Return a new UUID4 as a string."""
    return str(uuid.uuid4())


def render_query(sql: str, **params: object) -> str:
    """Fill SQL identifier placeholders while leaving bound value markers intact."""
    for name, value in params.items():
        if value is None or value == "":
            raise ValueError(f"SQL placeholder {name!r} requires a value")

    try:
        return sql.format(**params)
    except KeyError as error:
        raise ValueError(f"Missing SQL placeholder: {error.args[0]}") from error
    except IndexError as error:
        raise ValueError("SQL placeholders must use named parameters") from error
