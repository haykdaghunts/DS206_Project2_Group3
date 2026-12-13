"""
Excel -> staging raw tables loader.

Reads every sheet of raw_data_source.xlsx and loads it into its
ORDER_DDS.dbo.staging_raw_* table. The load is a full refresh done in ONE
transaction: each staging table is truncated (which also resets the
staging_raw_id_sk IDENTITY, so the ids are reproducible between runs) and
then filled again. If anything fails, the whole load is rolled back, so the
staging layer is never left half loaded.

Follows the ingestion pattern from the course samples (pandas read_excel +
parametrized pyodbc INSERT with ``?`` placeholders), using fast_executemany
instead of one execute per row.
"""
from __future__ import annotations

import datetime as dt
import numbers
from decimal import Decimal, DecimalException
from typing import Any, Callable, Dict, List, Sequence, Tuple

import numpy as np
import pandas as pd
import pyodbc

# ---------------------------------------------------------------------------
# Column layout of every staging table (must match staging_raw_table_creation.sql).
# Each entry is (column name, kind). The kind decides how the Excel value is
# converted before it is sent to SQL Server:
#   int -> INT, str -> NVARCHAR, decimal -> DECIMAL, datetime -> DATETIME, bool -> BIT
# staging_raw_id_sk and loaded_at are NOT listed: SQL Server fills them.
# ---------------------------------------------------------------------------
STAGING_COLUMNS: Dict[str, List[Tuple[str, str]]] = {
    "staging_raw_Categories": [
        ("CategoryID", "int"), ("CategoryName", "str"), ("Description", "str"),
    ],
    "staging_raw_Customers": [
        ("CustomerID", "str"), ("CompanyName", "str"), ("ContactName", "str"),
        ("ContactTitle", "str"), ("Address", "str"), ("City", "str"), ("Region", "str"),
        ("PostalCode", "str"), ("Country", "str"), ("Phone", "str"), ("Fax", "str"),
    ],
    "staging_raw_Employees": [
        ("EmployeeID", "int"), ("LastName", "str"), ("FirstName", "str"), ("Title", "str"),
        ("TitleOfCourtesy", "str"), ("BirthDate", "datetime"), ("HireDate", "datetime"),
        ("Address", "str"), ("City", "str"), ("Region", "str"), ("PostalCode", "str"),
        ("Country", "str"), ("HomePhone", "str"), ("Extension", "str"), ("Notes", "str"),
        ("ReportsTo", "int"), ("PhotoPath", "str"),
    ],
    "staging_raw_OrderDetails": [
        ("OrderID", "int"), ("ProductID", "int"), ("UnitPrice", "decimal"),
        ("Quantity", "int"), ("Discount", "decimal"),
    ],
    "staging_raw_Orders": [
        ("OrderID", "int"), ("CustomerID", "str"), ("EmployeeID", "int"),
        ("OrderDate", "datetime"), ("RequiredDate", "datetime"), ("ShippedDate", "datetime"),
        ("ShipVia", "int"), ("Freight", "decimal"), ("ShipName", "str"), ("ShipAddress", "str"),
        ("ShipCity", "str"), ("ShipRegion", "str"), ("ShipPostalCode", "str"),
        ("ShipCountry", "str"), ("TerritoryID", "str"),
    ],
    "staging_raw_Products": [
        ("ProductID", "int"), ("ProductName", "str"), ("SupplierID", "int"),
        ("CategoryID", "int"), ("QuantityPerUnit", "str"), ("UnitPrice", "decimal"),
        ("UnitsInStock", "int"), ("UnitsOnOrder", "int"), ("ReorderLevel", "int"),
        ("Discontinued", "bool"),
    ],
    "staging_raw_Region": [
        ("RegionID", "int"), ("RegionDescription", "str"), ("RegionCategory", "str"),
        ("RegionImportance", "str"),
    ],
    "staging_raw_Shippers": [
        ("ShipperID", "int"), ("CompanyName", "str"), ("Phone", "str"),
    ],
    "staging_raw_Suppliers": [
        ("SupplierID", "int"), ("CompanyName", "str"), ("ContactName", "str"),
        ("ContactTitle", "str"), ("Address", "str"), ("City", "str"), ("Region", "str"),
        ("PostalCode", "str"), ("Country", "str"), ("Phone", "str"), ("Fax", "str"),
        ("HomePage", "str"),
    ],
    "staging_raw_Territories": [
        ("TerritoryID", "str"), ("TerritoryDescription", "str"), ("TerritoryCode", "str"),
        ("RegionID", "int"),
    ],
}

# Columns that must be read from Excel as text, so pandas does not turn
# '01581' into the number 1581 or '05021' into 5021. Built from the layout above.
_TEXT_COLUMNS: Dict[str, type] = {
    col: str for cols in STAGING_COLUMNS.values() for col, kind in cols if kind == "str"
}

# Excel stores a carriage return inside a cell as this escape sequence
# (seen in Employees.Address); it is removed during the load.
_EXCEL_CR = "_x000D_"


# ---------------------------------------------------------------------------
# Value converters: each one turns a raw pandas value into the Python type that
# pyodbc sends for the target SQL column. A missing value (NaN/NaT/None)
# always becomes None, which is stored as SQL NULL.
# ---------------------------------------------------------------------------
def _is_missing(value: Any) -> bool:
    """Return True for None, NaN, NaT and pandas NA."""
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):  # list-like values are never "missing"
        return False


def _to_int(value: Any) -> int | None:
    """Convert a whole number (int, 2.0, '7') to int; reject anything else."""
    if _is_missing(value):
        return None
    if isinstance(value, str):
        text = value.strip()
        if text.lstrip("-").isdigit():
            return int(text)
        raise ValueError(f"not a whole number: {value!r}")
    try:  # int, bool, numpy ints, and floats such as 2.0 (pandas uses float when a column has NaN)
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"not a whole number: {value!r}") from None
    if not number.is_integer():
        raise ValueError(f"not a whole number: {value!r}")
    return int(number)


def _to_str(value: Any) -> str | None:
    """Convert to text; a number that is really a code (5467.0) becomes '5467'."""
    if _is_missing(value):
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).replace(_EXCEL_CR, "")


def _to_decimal(value: Any, column: str = "") -> Decimal | None:
    """Convert to Decimal via str(), so 0.15 stays exactly 0.15 in DECIMAL columns."""
    if _is_missing(value):
        return None
    # Excel stores some values as floats (0.05000000074505806); every DECIMAL column has 4 places
    try:
        raw = Decimal(str(value))
        if not raw.is_finite():
            raise ValueError(f"not a finite decimal: {value!r}")
        rounded = raw.quantize(Decimal("0.0001"))
    except DecimalException as exc:
        raise ValueError(f"invalid decimal: {value!r}") from exc

    # Leave representable violations to Pydantic. Never let SQL precision turn
    # an out-of-range source value into a valid boundary value.
    if (raw < 0 and rounded == 0) or (column == "Discount" and raw > 1 and rounded == 1):
        raise ValueError(f"out of range before rounding: {value!r}")
    if column == "UnitPrice" and raw > 0 and rounded == 0:
        raise ValueError(f"price is too small for four decimal places: {value!r}")
    limit = 10 if column == "Discount" else 10**15
    if abs(rounded) >= limit:
        raise ValueError(f"value exceeds staging precision: {value!r}")
    return rounded


# Day 0 of Excel's date serial numbers (Excel counts 1900 as a leap year, hence the 30th).
_EXCEL_EPOCH = pd.Timestamp("1899-12-30")


def _to_datetime(value: Any) -> dt.datetime | None:
    """
    Convert a pandas Timestamp / date / ISO string to a plain datetime.

    A cell that holds a date but is not formatted as one reaches pandas as its
    Excel serial number (45000 = 2023-03-15). pd.Timestamp(45000) would read it as
    45000 nanoseconds after 1970-01-01, so numbers are converted as Excel serials.
    """
    if _is_missing(value):
        return None
    if isinstance(value, str) and value.strip().replace(".", "", 1).isdigit():
        value = float(value)
    if isinstance(value, numbers.Real) and not isinstance(value, (bool, np.bool_)):  # numpy numbers too
        return (_EXCEL_EPOCH + pd.to_timedelta(float(value), unit="D")).to_pydatetime()
    return pd.Timestamp(value).to_pydatetime()


def _to_bool(value: Any) -> bool | None:
    """Convert True/False, 1/0 or 'true'/'false'/'yes'/'no' to bool."""
    if _is_missing(value):
        return None
    if isinstance(value, str):
        text = value.strip().lower()
        if text in ("true", "1", "yes", "y"):
            return True
        if text in ("false", "0", "no", "n"):
            return False
        raise ValueError(f"not a boolean: {value!r}")
    if value in (0, 1):  # covers bool, int, numpy.bool_
        return bool(value)
    raise ValueError(f"not a boolean: {value!r}")


_CONVERTERS: Dict[str, Callable[[Any], Any]] = {
    "int": _to_int,
    "str": _to_str,
    "datetime": _to_datetime,
    "bool": _to_bool,
}


def _territory_code(value: Any) -> str | None:
    code = (_to_str(value) or "").strip()
    return code.zfill(5) if code else None


def normalize_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """
    Applies the key clean-ups that the joins later depend on.

    - TerritoryID: stripped and left-padded to 5 digits ('1581' -> '01581'),
      because Excel/pandas drop the leading zero and the Orders -> Territories
      join would then find nothing.
    - CustomerID: stripped of surrounding spaces.

    Args:
        df (pd.DataFrame): One sheet of the Excel file.

    Returns:
        pd.DataFrame: A copy of the sheet with the keys normalized.
    """
    df = df.copy()
    if "TerritoryID" in df.columns:
        df["TerritoryID"] = df["TerritoryID"].map(_territory_code)
    if "CustomerID" in df.columns:
        df["CustomerID"] = df["CustomerID"].map(
            lambda v: v if _is_missing(v) else _to_str(v).strip()
        )
    return df


def dataframe_to_rows(df: pd.DataFrame, columns: Sequence[Tuple[str, str]],
                      sheet_name: str = "") -> List[tuple]:
    """
    Converts a sheet into a list of row tuples ready for a parametrized INSERT.

    Args:
        df (pd.DataFrame): The (already normalized) sheet.
        columns (Sequence[Tuple[str, str]]): (column, kind) pairs in INSERT order.
        sheet_name (str): Used only in error messages.

    Returns:
        List[tuple]: One tuple per Excel row, values in the same order as ``columns``.

    Raises:
        KeyError: If a column of the staging table is missing from the sheet.
        ValueError: If a value cannot be converted to its column type
            (the message names the sheet, the Excel row and the column).
    """
    missing = [col for col, _ in columns if col not in df.columns]
    if missing:
        raise KeyError(f"Sheet '{sheet_name}' is missing column(s): {', '.join(missing)}")

    rows: List[tuple] = []
    for position, record in enumerate(df[[col for col, _ in columns]].itertuples(index=False)):
        converted = []
        for (col, kind), value in zip(columns, record):
            try:
                converted.append(_to_decimal(value, col) if kind == "decimal" else _CONVERTERS[kind](value))
            except (TypeError, ValueError) as exc:
                # position + 2: Excel row number (1-based, plus the header row)
                raise ValueError(
                    f"Sheet '{sheet_name}', Excel row {position + 2}, column '{col}': {exc}"
                ) from exc
        rows.append(tuple(converted))
    return rows


def column_limits(cursor, table_name: str, schema: str = "dbo") -> Dict[str, int]:
    """
    Reads the maximum length of every text column of a staging table from the database,
    so the limits always match staging_raw_table_creation.sql (NVARCHAR(MAX) is left out).
    """
    cursor.execute(
        "SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CHARACTER_MAXIMUM_LENGTH > 0",
        schema, table_name)
    return {row[0]: int(row[1]) for row in (cursor.fetchall() or [])}


def check_lengths(rows: Sequence[tuple], columns: Sequence[Tuple[str, str]],
                  limits: Dict[str, int], sheet_name: str = "") -> None:
    """
    Raises a ValueError naming the sheet, Excel row and column of the first text value
    that is longer than its staging column. Without this check SQL Server only reports
    'String data, right truncation', without saying where.
    """
    checked = [(i, col, limits[col]) for i, (col, kind) in enumerate(columns)
               if kind == "str" and col in limits]
    for position, row in enumerate(rows):
        for i, col, limit in checked:
            value = row[i]
            if value is not None and len(value) > limit:
                raise ValueError(
                    f"Sheet '{sheet_name}', Excel row {position + 2}, column '{col}': "
                    f"value has {len(value)} characters, the staging column allows {limit}")


def build_insert_query(table_name: str, columns: Sequence[Tuple[str, str]],
                       schema: str = "dbo") -> str:
    """
    Builds the parametrized INSERT statement for one staging table.

    Args:
        table_name (str): Staging table name, e.g. 'staging_raw_Orders'.
        columns (Sequence[Tuple[str, str]]): (column, kind) pairs.
        schema (str): Schema of the staging table.

    Returns:
        str: e.g. 'INSERT INTO dbo.staging_raw_Region ([RegionID], ...) VALUES (?, ...)'
    """
    col_list = ", ".join(f"[{col}]" for col, _ in columns)
    placeholders = ", ".join("?" for _ in columns)
    return f"INSERT INTO {schema}.{table_name} ({col_list}) VALUES ({placeholders})"


def load_excel_to_staging(conn: pyodbc.Connection, excel_path: str,
                          staging_tables: Dict[str, str], *, commit: bool = True) -> Dict[str, int]:
    """
    Loads every sheet of the source Excel file into its staging raw table.

    All tables are truncated and re-filled inside ONE transaction: the commit
    happens only after the last table is loaded. On any error the transaction
    is rolled back and the error is re-raised (the calling task logs it).

    Args:
        conn (pyodbc.Connection): Open connection to ORDER_DDS.
        excel_path (str): Path of raw_data_source.xlsx.
        commit: False when the calling task commits staging and audit rows together.
        staging_tables (Dict[str, str]): Sheet name -> staging table name,
            e.g. {'Orders': 'staging_raw_Orders', ...} (config.STAGING_TABLES).

    Returns:
        Dict[str, int]: Rows inserted per staging table, e.g. {'staging_raw_Orders': 830, ...}.

    Raises:
        KeyError: A sheet, a staging table layout or a column is missing.
        ValueError: A value cannot be converted to its column type.
        pyodbc.Error: The database rejected a statement.
    """
    sheets = pd.read_excel(excel_path, sheet_name=None, header=0, dtype=_TEXT_COLUMNS)

    counts: Dict[str, int] = {}
    cursor = conn.cursor()
    try:
        for sheet_name, table_name in staging_tables.items():
            if sheet_name not in sheets:
                raise KeyError(f"Sheet '{sheet_name}' not found in {excel_path}")
            if table_name not in STAGING_COLUMNS:
                raise KeyError(f"No column layout defined for staging table '{table_name}'")

            columns = STAGING_COLUMNS[table_name]
            df = normalize_dataframe(sheets[sheet_name])
            rows = dataframe_to_rows(df, columns, sheet_name)
            check_lengths(rows, columns, column_limits(cursor, table_name), sheet_name)

            # TRUNCATE also resets the IDENTITY, so staging_raw_id_sk starts at 1 again
            cursor.execute(f"TRUNCATE TABLE dbo.{table_name}")
            if rows:
                cursor.fast_executemany = True
                cursor.executemany(build_insert_query(table_name, columns), rows)
            counts[table_name] = len(rows)

        if commit:
            conn.commit()
    except Exception:
        if commit:
            conn.rollback()
        raise
    finally:
        cursor.close()

    return counts
