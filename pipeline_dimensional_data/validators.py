"""
Post-staging data quality validation (Pydantic v2).

Runs right after the Excel load and before any dimension/fact script.
Every staging row is checked against a strict Pydantic model of its table.

Severity:
    CRITICAL - the row breaks a hard rule (null/ill-typed key, negative price,
               discount outside [0, 1], impossible date, duplicate key ...).
               Raised by the Pydantic model (ValidationError) or by the
               duplicate check. CRITICAL rows are quarantined (copied to
               audit.validation_errors and deleted from staging), or the whole
               batch is halted if there are too many of them.
    WARNING  - the row is suspicious but usable (e.g. ShippedDate before
               OrderDate, or a Products.SupplierID that is not in Suppliers).
               Only logged to audit.validation_errors; the row stays in staging.

Halt vs. quarantine (per table, decided in validate_staging):
    - table empty, or CRITICAL rows / rows read > halt_threshold  -> HALT
      (issues are written to the audit table, nothing is deleted, the run fails)
    - otherwise                                                   -> QUARANTINE
"""
from __future__ import annotations

import datetime as dt
import json
import logging
from decimal import Decimal
from typing import Annotated, Any, Dict, List, Optional, Sequence, Type

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    ValidationError,
)

CRITICAL = "CRITICAL"
WARNING = "WARNING"

MIN_DATE = dt.datetime(1900, 1, 1)


# ---------------------------------------------------------------------------
# Reusable field types
# ---------------------------------------------------------------------------
def _not_blank(value: str) -> str:
    """Reject '' and whitespace-only strings."""
    if not value.strip():
        raise ValueError("must not be empty or blank")
    return value


def _check_date_range(value: Optional[dt.datetime]) -> Optional[dt.datetime]:
    """Reject dates before 1900-01-01 or after today (None is left to the field's nullability)."""
    if value is None:
        return value
    if value < MIN_DATE or value.date() > dt.date.today():
        raise ValueError(f"must be between {MIN_DATE.date()} and today ({dt.date.today()})")
    return value


def _check_required_date_range(value: Optional[dt.datetime]) -> Optional[dt.datetime]:
    """RequiredDate may lie in the future (open orders), but not more than a year ahead."""
    if value is None:
        return value
    latest = dt.date.today() + dt.timedelta(days=365)
    if value < MIN_DATE or value.date() > latest:
        raise ValueError(f"must be between {MIN_DATE.date()} and {latest}")
    return value


PositiveKey = Annotated[StrictInt, Field(gt=0)]                 # ids: int, > 0, not null, no bool/str
NonNegativeInt = Annotated[StrictInt, Field(ge=0)]
NonEmptyStr = Annotated[StrictStr, Field(min_length=1), AfterValidator(_not_blank)]
FiveDigitCode = Annotated[StrictStr, Field(pattern=r"^\d{5}$")]  # TerritoryID, e.g. '01581'
NonNegativeMoney = Annotated[Decimal, Field(ge=0)]
PositiveMoney = Annotated[Decimal, Field(gt=0)]
ValidDate = Annotated[dt.datetime, AfterValidator(_check_date_range)]
RequiredByDate = Annotated[dt.datetime, AfterValidator(_check_required_date_range)]


class StagingRecord(BaseModel):
    """
    Base model for one staging row.

    staging_raw_id_sk identifies the row in error messages and in the
    quarantine table. extra='ignore' drops loaded_at and any column a model
    does not check.
    """
    model_config = ConfigDict(extra="ignore")

    staging_raw_id_sk: StrictInt


# ---------------------------------------------------------------------------
# One model per staging table
# ---------------------------------------------------------------------------
class CategoryRecord(StagingRecord):
    CategoryID: PositiveKey
    CategoryName: NonEmptyStr
    Description: Optional[str] = None


class CustomerRecord(StagingRecord):
    CustomerID: Annotated[StrictStr, Field(min_length=1, max_length=10), AfterValidator(_not_blank)]
    CompanyName: NonEmptyStr
    ContactName: Optional[str] = None
    ContactTitle: Optional[str] = None
    Address: Optional[str] = None
    City: Optional[str] = None
    Region: Optional[str] = None
    PostalCode: Optional[str] = None
    Country: Optional[str] = None
    Phone: Optional[str] = None
    Fax: Optional[str] = None


class EmployeeRecord(StagingRecord):
    EmployeeID: PositiveKey
    LastName: NonEmptyStr
    FirstName: NonEmptyStr
    Title: Optional[str] = None
    TitleOfCourtesy: Optional[str] = None
    BirthDate: ValidDate
    HireDate: ValidDate
    Address: Optional[str] = None
    City: Optional[str] = None
    Region: Optional[str] = None
    PostalCode: Optional[str] = None
    Country: Optional[str] = None
    HomePhone: Optional[str] = None
    Extension: Optional[str] = None
    Notes: Optional[str] = None
    ReportsTo: Optional[PositiveKey] = None   # the top manager reports to nobody
    PhotoPath: Optional[str] = None


class OrderDetailRecord(StagingRecord):
    OrderID: PositiveKey
    ProductID: PositiveKey
    UnitPrice: PositiveMoney
    Quantity: Annotated[StrictInt, Field(gt=0)]
    Discount: Annotated[Decimal, Field(ge=0, le=1)]


class OrderRecord(StagingRecord):
    OrderID: PositiveKey
    CustomerID: NonEmptyStr
    EmployeeID: PositiveKey
    OrderDate: ValidDate
    RequiredDate: Optional[RequiredByDate] = None   # may be in the future, at most one year
    ShippedDate: Optional[ValidDate] = None          # NULL = not shipped yet; never in the future
    ShipVia: PositiveKey
    Freight: NonNegativeMoney
    ShipName: Optional[str] = None
    ShipAddress: Optional[str] = None
    ShipCity: Optional[str] = None
    ShipRegion: Optional[str] = None
    ShipPostalCode: Optional[str] = None
    ShipCountry: Optional[str] = None
    TerritoryID: FiveDigitCode


class ProductRecord(StagingRecord):
    ProductID: PositiveKey
    ProductName: NonEmptyStr
    SupplierID: PositiveKey
    CategoryID: PositiveKey
    QuantityPerUnit: Optional[str] = None
    UnitPrice: PositiveMoney
    UnitsInStock: NonNegativeInt
    UnitsOnOrder: NonNegativeInt
    ReorderLevel: NonNegativeInt
    Discontinued: StrictBool


class RegionRecord(StagingRecord):
    RegionID: PositiveKey
    RegionDescription: NonEmptyStr
    RegionCategory: Optional[str] = None
    RegionImportance: Optional[str] = None


class ShipperRecord(StagingRecord):
    ShipperID: PositiveKey
    CompanyName: NonEmptyStr
    Phone: Optional[str] = None


class SupplierRecord(StagingRecord):
    SupplierID: PositiveKey
    CompanyName: NonEmptyStr
    ContactName: Optional[str] = None
    ContactTitle: Optional[str] = None
    Address: Optional[str] = None
    City: Optional[str] = None
    Region: Optional[str] = None
    PostalCode: Optional[str] = None
    Country: Optional[str] = None
    Phone: Optional[str] = None
    Fax: Optional[str] = None
    HomePage: Optional[str] = None


class TerritoryRecord(StagingRecord):
    TerritoryID: FiveDigitCode
    TerritoryDescription: NonEmptyStr
    TerritoryCode: Optional[str] = None
    RegionID: PositiveKey


MODELS: Dict[str, Type[StagingRecord]] = {
    "staging_raw_Categories": CategoryRecord,
    "staging_raw_Customers": CustomerRecord,
    "staging_raw_Employees": EmployeeRecord,
    "staging_raw_OrderDetails": OrderDetailRecord,
    "staging_raw_Orders": OrderRecord,
    "staging_raw_Products": ProductRecord,
    "staging_raw_Region": RegionRecord,
    "staging_raw_Shippers": ShipperRecord,
    "staging_raw_Suppliers": SupplierRecord,
    "staging_raw_Territories": TerritoryRecord,
}

# Natural primary key of every table (Table 1 of the project description).
PRIMARY_KEYS: Dict[str, Sequence[str]] = {
    "staging_raw_Categories": ("CategoryID",),
    "staging_raw_Customers": ("CustomerID",),
    "staging_raw_Employees": ("EmployeeID",),
    "staging_raw_OrderDetails": ("OrderID", "ProductID"),
    "staging_raw_Orders": ("OrderID",),
    "staging_raw_Products": ("ProductID",),
    "staging_raw_Region": ("RegionID",),
    "staging_raw_Shippers": ("ShipperID",),
    "staging_raw_Suppliers": ("SupplierID",),
    "staging_raw_Territories": ("TerritoryID",),
}


# ---------------------------------------------------------------------------
# Row-level checks
# ---------------------------------------------------------------------------
def record_key(table: str, row: Dict[str, Any]) -> str:
    """
    Builds a readable key for a row, e.g. 'OrderID=10248|ProductID=11'.

    Args:
        table (str): Staging table name.
        row (Dict[str, Any]): The row as a dict.

    Returns:
        str: The natural key columns and values joined by '|'.
    """
    return "|".join(f"{col}={row.get(col)}" for col in PRIMARY_KEYS.get(table, ()))


def _is_date(value: Any) -> bool:
    return isinstance(value, (dt.datetime, dt.date))


def _as_datetime(value: Any) -> dt.datetime:
    return value if isinstance(value, dt.datetime) else dt.datetime.combine(value, dt.time())


def warning_checks(table: str, row: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    Runs the soft (WARNING) rules for a row. These never reject the row.

    Args:
        table (str): Staging table name.
        row (Dict[str, Any]): The row as a dict.

    Returns:
        List[Dict[str, str]]: [{'field', 'message', 'severity': 'WARNING'}, ...], or [].
    """
    issues: List[Dict[str, str]] = []

    def later_or_equal(later: str, earlier: str, message: str) -> None:
        a, b = row.get(later), row.get(earlier)
        if _is_date(a) and _is_date(b) and _as_datetime(a) < _as_datetime(b):
            issues.append({"field": later, "message": message, "severity": WARNING})

    if table == "staging_raw_Employees":
        bd, hd = row.get("BirthDate"), row.get("HireDate")
        if _is_date(bd) and _is_date(hd) and _as_datetime(bd) >= _as_datetime(hd):
            issues.append({"field": "BirthDate", "message": "BirthDate should be before HireDate",
                           "severity": WARNING})
    elif table == "staging_raw_Orders":
        later_or_equal("RequiredDate", "OrderDate", "RequiredDate is before OrderDate")
        later_or_equal("ShippedDate", "OrderDate", "ShippedDate is before OrderDate")

    return issues


def _clean_message(message: str) -> str:
    # Pydantic prefixes custom ValueErrors with 'Value error, '
    return message.removeprefix("Value error, ")


def validate_record(table: str, row: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    Validates one staging row against its table's model and soft rules.

    Args:
        table (str): Staging table name, e.g. 'staging_raw_Orders'.
        row (Dict[str, Any]): The row as a dict (column -> value).

    Returns:
        List[Dict[str, str]]: [] if the row is fully valid; otherwise one dict per
        problem: {'field': <column or None>, 'message': <reason>, 'severity':
        'CRITICAL' | 'WARNING'}.

    Raises:
        KeyError: If the table has no model.
    """
    model = MODELS[table]
    issues: List[Dict[str, str]] = []
    try:
        model.model_validate(row)
    except ValidationError as exc:
        for err in exc.errors():
            field = ".".join(str(part) for part in err["loc"]) or None
            issues.append({"field": field, "message": _clean_message(err["msg"]),
                           "severity": CRITICAL})
    issues.extend(warning_checks(table, row))
    return issues


def _key_part(value: Any) -> Any:
    """
    Normalizes one key value the way SQL Server compares it: text keys are
    case-insensitive and ignore trailing spaces ('ALFKI' = 'alfki ').
    """
    return value.rstrip().casefold() if isinstance(value, str) else value


def find_duplicates(table: str, rows: List[Dict[str, Any]]) -> Dict[int, str]:
    """
    Finds rows that repeat the primary key of an earlier row.

    The row with the lowest staging_raw_id_sk is kept; every later row with
    the same key is flagged. Text keys are compared like SQL Server does
    (case-insensitive, trailing spaces ignored), otherwise 'ALFKI' and 'alfki'
    would both pass and break the unique index of the dimension. Rows with a
    null key part are skipped (they are already CRITICAL because of the null key).

    Args:
        table (str): Staging table name.
        rows (List[Dict[str, Any]]): All rows of the table.

    Returns:
        Dict[int, str]: staging_raw_id_sk of each duplicate -> error message.
    """
    key_cols = PRIMARY_KEYS[table]
    first_seen: Dict[tuple, int] = {}
    duplicates: Dict[int, str] = {}
    for row in sorted(rows, key=lambda r: r.get("staging_raw_id_sk") or 0):
        key = tuple(_key_part(row.get(col)) for col in key_cols)
        if any(part is None for part in key):
            continue
        sid = row.get("staging_raw_id_sk")
        if key in first_seen:
            duplicates[sid] = (f"Duplicate primary key {record_key(table, row)} "
                               f"(first seen at staging_raw_id_sk={first_seen[key]})")
        else:
            first_seen[key] = sid
    return duplicates


# Foreign keys of Table 2 that no fact row goes through, so nothing downstream
# would notice a broken reference: (table, column) -> (referenced table, column).
# The Orders / Order Details references are not listed: an unresolved key there
# sends the order line to fact_error.
REFERENCES: Dict[tuple, tuple] = {
    ("staging_raw_Employees", "ReportsTo"): ("staging_raw_Employees", "EmployeeID"),
    ("staging_raw_Products", "CategoryID"): ("staging_raw_Categories", "CategoryID"),
    ("staging_raw_Products", "SupplierID"): ("staging_raw_Suppliers", "SupplierID"),
    ("staging_raw_Territories", "RegionID"): ("staging_raw_Region", "RegionID"),
}


def reference_checks(table: str, row: Dict[str, Any],
                     known_keys: Dict[str, set]) -> List[Dict[str, str]]:
    """
    Runs the WARNING-level foreign key checks of Table 2 for one row.

    Args:
        table (str): Staging table name.
        row (Dict[str, Any]): The row as a dict.
        known_keys (Dict[str, set]): Referenced table -> set of its key values
            (normalized with _key_part). A table missing from the dict is not checked.

    Returns:
        List[Dict[str, str]]: [{'field', 'message', 'severity': 'WARNING'}, ...], or [].
    """
    issues: List[Dict[str, str]] = []
    for (fk_table, fk_col), (pk_table, pk_col) in REFERENCES.items():
        if fk_table != table or pk_table not in known_keys:
            continue
        value = row.get(fk_col)
        if value is not None and _key_part(value) not in known_keys[pk_table]:
            issues.append({"field": fk_col, "severity": WARNING,
                           "message": f"{fk_col}={value} not found in {pk_table}.{pk_col}"})
    return issues


def collect_known_keys(rows_by_table: Dict[str, List[Dict[str, Any]]]) -> Dict[str, set]:
    """Builds the referenced-key sets used by reference_checks from all staging rows."""
    known: Dict[str, set] = {}
    for pk_table, pk_col in set(REFERENCES.values()):
        if pk_table in rows_by_table:
            known[pk_table] = {_key_part(r.get(pk_col)) for r in rows_by_table[pk_table]
                               if r.get(pk_col) is not None}
    return known


def validate_rows(table: str, rows: List[Dict[str, Any]],
                  known_keys: Optional[Dict[str, set]] = None) -> List[Dict[str, Any]]:
    """
    Validates every row of one table, including the duplicate-key check.

    Args:
        table (str): Staging table name.
        rows (List[Dict[str, Any]]): All rows of the table.
        known_keys (Dict[str, set] | None): Key sets of the referenced tables
            (see collect_known_keys); None skips the foreign key checks.

    Returns:
        List[Dict[str, Any]]: One issue per problem:
        {'table', 'staging_raw_id_sk', 'record_key', 'field', 'message', 'severity', 'payload'}.
    """
    problems_by_row = []
    for row in rows:
        problems = validate_record(table, row)
        if known_keys:
            problems.extend(reference_checks(table, row, known_keys))
        problems_by_row.append(problems)

    # Duplicates are looked for among the rows that are otherwise valid: an invalid row
    # is quarantined anyway, so it must not make a later valid row with the same key a
    # "duplicate" and get both of them removed.
    duplicates = find_duplicates(table, [
        row for row, problems in zip(rows, problems_by_row)
        if not any(p["severity"] == CRITICAL for p in problems)
    ])
    issues: List[Dict[str, Any]] = []
    for row, problems in zip(rows, problems_by_row):
        sid = row.get("staging_raw_id_sk")
        if sid in duplicates:
            problems.append({"field": ", ".join(PRIMARY_KEYS[table]),
                             "message": duplicates[sid], "severity": CRITICAL})
        issues.extend(_row_issues(table, row, problems))
    return issues


def _row_issues(table, row, problems):
    """Attach the staging identity and source payload once for each problem row."""
    if not problems:
        return []
    identity = {"table": table, "staging_raw_id_sk": row.get("staging_raw_id_sk"),
                "record_key": record_key(table, row), "payload": json.dumps(row, default=str)}
    return [{**identity, **problem} for problem in problems]


# ---------------------------------------------------------------------------
# Database step
# ---------------------------------------------------------------------------
_INSERT_ISSUE = (
    "INSERT INTO audit.validation_errors "
    "(execution_id, staging_table, staging_raw_id_sk, record_key, field_name, "
    "error_message, severity, row_payload) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
)
_DELETE_CHUNK = 1000  # SQL Server allows at most 2100 parameters per statement


def _write_issues(cursor, execution_id: str, issues: List[Dict[str, Any]]) -> None:
    """Inserts the issues into audit.validation_errors (no commit)."""
    if not issues:
        return
    params = [
        (execution_id, i["table"], i["staging_raw_id_sk"], (i["record_key"] or "")[:100] or None,
         (i["field"] or "")[:100] or None, i["message"][:1000], i["severity"], i["payload"])
        for i in issues
    ]
    cursor.executemany(_INSERT_ISSUE, params)


def _delete_rows(cursor, table: str, ids: List[int]) -> None:
    """Deletes the given staging_raw_id_sk values from one staging table (no commit)."""
    for start in range(0, len(ids), _DELETE_CHUNK):
        chunk = ids[start:start + _DELETE_CHUNK]
        placeholders = ", ".join("?" for _ in chunk)
        cursor.execute(f"DELETE FROM dbo.{table} WHERE staging_raw_id_sk IN ({placeholders})",
                       *chunk)


def validate_staging(conn, execution_id: str, logger=None,
                     halt_threshold: float = 0.05, *, commit: bool = True) -> Dict[str, Any]:
    """
    Validates all staging tables and quarantines or halts according to severity.

    Steps:
        1. For each table in MODELS: read all rows and validate them.
        2. Log every issue (row id, key, field, reason, severity).
        3. If any table is empty, or its CRITICAL rows / rows read is above
           ``halt_threshold``: HALT. The issues are written to
           audit.validation_errors and committed, nothing is deleted, and
           success is False.
        4. Otherwise QUARANTINE, in one transaction: write the issues and
           delete the CRITICAL rows from staging (WARNING rows stay), then commit.

    Args:
        conn: Open pyodbc connection to ORDER_DDS.
        commit: False when the task controls the transaction, including audit writes.
        execution_id (str): The pipeline run's UUID.
        logger: Logger (or LoggerAdapter) for the run; module logger if None.
        halt_threshold (float): Max share of CRITICAL rows a table may have
            before the batch is halted (0.05 = 5%).

    Returns:
        Dict[str, Any]: {'success': bool, 'error_message': str | None,
        'tables': {table: {'rows_read', 'rows_valid', 'rows_quarantined',
        'critical', 'warnings', 'status'}}}. status is PASSED, QUARANTINED or HALTED.

    Raises:
        pyodbc.Error: A database error; the transaction is rolled back first.
    """
    log = logger or logging.getLogger(__name__)
    cursor = conn.cursor()
    try:
        all_issues: List[Dict[str, Any]] = []
        critical_ids: Dict[str, List[int]] = {}
        tables: Dict[str, Dict[str, Any]] = {}
        halt_reasons: List[str] = []

        rows_by_table: Dict[str, List[Dict[str, Any]]] = {}
        for table in MODELS:
            cursor.execute(f"SELECT * FROM dbo.{table}")
            columns = [col[0] for col in cursor.description]
            rows_by_table[table] = [dict(zip(columns, values)) for values in cursor.fetchall()]
        # Check references against the rows that will survive quarantine,
        # including self-references such as Employees.ReportsTo.
        issues_by_table = {}
        survivors = {}
        for table, rows in rows_by_table.items():
            issues = validate_rows(table, rows)
            issues_by_table[table] = issues
            bad = {i["staging_raw_id_sk"] for i in issues if i["severity"] == CRITICAL}
            critical_ids[table] = sorted(bad)
            survivors[table] = [row for row in rows if row["staging_raw_id_sk"] not in bad]
        known_keys = collect_known_keys(survivors)

        for table, rows in rows_by_table.items():
            issues = issues_by_table[table]
            for row in survivors[table]:
                issues.extend(_row_issues(table, row, reference_checks(table, row, known_keys)))
            for i in issues:
                log.warning(f"{table} id={i['staging_raw_id_sk']} key={i['record_key']} "
                            f"field={i['field']}: {i['message']} [{i['severity']}]")
            all_issues.extend(issues)

            bad = critical_ids[table]
            rows_read = len(rows)
            summary = {
                "rows_read": rows_read,
                "rows_valid": rows_read - len(bad),
                "rows_quarantined": 0,
                "critical": len(bad),
                "warnings": sum(1 for i in issues if i["severity"] == WARNING),
                "status": "PASSED",
            }
            if rows_read == 0:
                summary["status"] = "HALTED"
                halt_reasons.append(f"{table} is empty")
            elif len(bad) / rows_read > halt_threshold:
                summary["status"] = "HALTED"
                halt_reasons.append(
                    f"{table}: {len(bad)} of {rows_read} rows ({len(bad) / rows_read:.1%}) "
                    f"failed CRITICAL checks (halt threshold {halt_threshold:.0%})")
            tables[table] = summary

        _write_issues(cursor, execution_id, all_issues)
        if halt_reasons:
            if commit:
                conn.commit()
            error_message = "Validation halted: " + "; ".join(halt_reasons)
            log.error(error_message)
            return {"success": False, "error_message": error_message, "tables": tables}

        for table, ids in critical_ids.items():
            if ids:
                _delete_rows(cursor, table, ids)
                tables[table]["rows_quarantined"] = len(ids)
                tables[table]["status"] = "QUARANTINED"
        if commit:
            conn.commit()

        for table, s in tables.items():
            log.info(f"validate {table}: read={s['rows_read']} valid={s['rows_valid']} "
                     f"quarantined={s['rows_quarantined']} warnings={s['warnings']}")
        return {"success": True, "error_message": None, "tables": tables}
    except Exception:
        if commit:
            conn.rollback()
        raise
    finally:
        cursor.close()
