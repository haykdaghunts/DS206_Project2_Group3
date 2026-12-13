"""
Tests for pipeline_dimensional_data.validators and staging_loader.

No database is needed: the connection and cursor are mocked with
unittest.mock, and pd.read_excel is patched for the loader tests.
Valid fixtures are real rows from raw_data_source.xlsx (e.g. Order 11067).
"""
import copy
import datetime as dt
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pandas as pd
import pyodbc
import pytest

from pipeline_dimensional_data import staging_loader, validators

# ---------------------------------------------------------------------------
# One valid row per staging table, built from the real Excel data.
# Values have the Python types pyodbc returns (int, str, Decimal, datetime, bool).
# ---------------------------------------------------------------------------
VALID_ROWS = {
    "staging_raw_Categories": {
        "staging_raw_id_sk": 1, "CategoryID": 1, "CategoryName": "Beverages",
        "Description": "Soft drinks, coffees, teas, beers, and ales",
    },
    "staging_raw_Customers": {
        "staging_raw_id_sk": 1, "CustomerID": "ALFKI", "CompanyName": "Alfreds Futterkiste",
        "ContactName": "Maria Anders", "ContactTitle": "Sales Representative",
        "Address": "Obere Str. 57", "City": "Berlin", "Region": None, "PostalCode": "12209",
        "Country": "Germany", "Phone": "030-0074321", "Fax": "030-0076545",
    },
    "staging_raw_Employees": {
        "staging_raw_id_sk": 1, "EmployeeID": 1, "LastName": "Davolio", "FirstName": "Nancy",
        "Title": "Sales Representative", "TitleOfCourtesy": "Ms.",
        "BirthDate": dt.datetime(1948, 12, 8), "HireDate": dt.datetime(1992, 5, 1),
        "Address": "507 - 20th Ave. E.\nApt. 2A", "City": "Seattle", "Region": "WA",
        "PostalCode": "98122", "Country": "USA", "HomePhone": "(206) 555-9857",
        "Extension": "5467", "Notes": "Education includes a BA in psychology.",
        "ReportsTo": 2, "PhotoPath": "http://accweb/emmployees/davolio.bmp",
    },
    "staging_raw_OrderDetails": {
        "staging_raw_id_sk": 1, "OrderID": 10508, "ProductID": 39,
        "UnitPrice": Decimal("18.0000"), "Quantity": 10, "Discount": Decimal("0.0000"),
    },
    "staging_raw_Orders": {
        "staging_raw_id_sk": 1, "OrderID": 11067, "CustomerID": "DRACD", "EmployeeID": 1,
        "OrderDate": dt.datetime(1998, 5, 4), "RequiredDate": dt.datetime(1998, 5, 18),
        "ShippedDate": dt.datetime(1998, 5, 6), "ShipVia": 2, "Freight": Decimal("7.9800"),
        "ShipName": "Drachenblut Delikatessen", "ShipAddress": "Walserweg 21",
        "ShipCity": "Aachen", "ShipRegion": None, "ShipPostalCode": "52066",
        "ShipCountry": "Germany", "TerritoryID": "19713",
    },
    "staging_raw_Products": {
        "staging_raw_id_sk": 1, "ProductID": 1, "ProductName": "Chai", "SupplierID": 1,
        "CategoryID": 1, "QuantityPerUnit": "10 boxes x 20 bags", "UnitPrice": Decimal("18.0000"),
        "UnitsInStock": 39, "UnitsOnOrder": 0, "ReorderLevel": 10, "Discontinued": False,
    },
    "staging_raw_Region": {
        "staging_raw_id_sk": 1, "RegionID": 1, "RegionDescription": "Eastern",
        "RegionCategory": "Gold", "RegionImportance": "High",
    },
    "staging_raw_Shippers": {
        "staging_raw_id_sk": 1, "ShipperID": 1, "CompanyName": "Speedy Express",
        "Phone": "(503) 555-9831",
    },
    "staging_raw_Suppliers": {
        "staging_raw_id_sk": 1, "SupplierID": 1, "CompanyName": "Exotic Liquids",
        "ContactName": "Charlotte Cooper", "ContactTitle": "Purchasing Manager",
        "Address": "49 Gilbert St.", "City": "London", "Region": None, "PostalCode": "EC1 4SD",
        "Country": "UK", "Phone": "(171) 555-2222", "Fax": None, "HomePage": None,
    },
    "staging_raw_Territories": {
        "staging_raw_id_sk": 1, "TerritoryID": "01581", "TerritoryDescription": "Westboro",
        "TerritoryCode": "WE", "RegionID": 1,
    },
}

# The integer primary key column of each single-key table (used to make rows unique).
INT_KEY = {
    "staging_raw_Categories": "CategoryID", "staging_raw_Employees": "EmployeeID",
    "staging_raw_Orders": "OrderID", "staging_raw_Products": "ProductID",
    "staging_raw_Region": "RegionID", "staging_raw_Shippers": "ShipperID",
    "staging_raw_Suppliers": "SupplierID",
}


def make_row(table, **changes):
    """Return a copy of the valid row of ``table`` with some fields changed."""
    row = copy.deepcopy(VALID_ROWS[table])
    row.update(changes)
    return row


def make_rows(table, n):
    """Return ``n`` valid rows with distinct ids and distinct primary keys."""
    rows = []
    for i in range(1, n + 1):
        row = make_row(table, staging_raw_id_sk=i)
        if table == "staging_raw_OrderDetails":
            row["ProductID"] = i
        elif table == "staging_raw_Customers":
            row["CustomerID"] = f"C{i:04d}"
        elif table == "staging_raw_Territories":
            row["TerritoryID"] = f"{i:05d}"
        else:
            row[INT_KEY[table]] = i
        rows.append(row)
    return rows


def critical(issues):
    return [i for i in issues if i["severity"] == validators.CRITICAL]


def warnings_(issues):
    return [i for i in issues if i["severity"] == validators.WARNING]


# ---------------------------------------------------------------------------
# 1. Valid records pass (one test per model)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("table", sorted(VALID_ROWS))
def test_valid_record_passes(table):
    assert validators.validate_record(table, make_row(table)) == []


def test_models_cover_all_staging_tables():
    assert set(validators.MODELS) == set(VALID_ROWS) == set(staging_loader.STAGING_COLUMNS)


def test_extra_columns_are_ignored():
    row = make_row("staging_raw_Region", loaded_at=dt.datetime.now(), SomethingElse="x")
    assert validators.validate_record("staging_raw_Region", row) == []


def test_reports_to_may_be_null():
    row = make_row("staging_raw_Employees", ReportsTo=None)
    assert validators.validate_record("staging_raw_Employees", row) == []


# ---------------------------------------------------------------------------
# 2. Rejections (CRITICAL)
# ---------------------------------------------------------------------------
FUTURE = dt.datetime.combine(dt.date.today() + dt.timedelta(days=30), dt.time())

REJECTIONS = [
    # (case id, table, changes, field expected in the error)
    ("null_pk_category", "staging_raw_Categories", {"CategoryID": None}, "CategoryID"),
    ("null_pk_customer", "staging_raw_Customers", {"CustomerID": None}, "CustomerID"),
    ("null_pk_order_detail", "staging_raw_OrderDetails", {"OrderID": None}, "OrderID"),
    ("null_pk_territory", "staging_raw_Territories", {"TerritoryID": None}, "TerritoryID"),
    ("pk_wrong_type_str", "staging_raw_Orders", {"OrderID": "abc"}, "OrderID"),
    ("pk_numeric_string", "staging_raw_Products", {"ProductID": "1"}, "ProductID"),
    ("pk_zero", "staging_raw_Shippers", {"ShipperID": 0}, "ShipperID"),
    ("pk_negative", "staging_raw_Region", {"RegionID": -3}, "RegionID"),
    ("customer_id_too_long", "staging_raw_Customers", {"CustomerID": "ABCDEFGHIJK"}, "CustomerID"),
    ("unit_price_zero", "staging_raw_OrderDetails", {"UnitPrice": Decimal("0")}, "UnitPrice"),
    ("product_price_zero", "staging_raw_Products", {"UnitPrice": Decimal("0")}, "UnitPrice"),
    ("unit_price_negative", "staging_raw_OrderDetails", {"UnitPrice": Decimal("-1")}, "UnitPrice"),
    ("product_price_negative", "staging_raw_Products", {"UnitPrice": Decimal("-1")}, "UnitPrice"),
    ("quantity_zero", "staging_raw_OrderDetails", {"Quantity": 0}, "Quantity"),
    ("discount_above_one", "staging_raw_OrderDetails", {"Discount": Decimal("1.5")}, "Discount"),
    ("discount_negative", "staging_raw_OrderDetails", {"Discount": Decimal("-0.1")}, "Discount"),
    ("freight_negative", "staging_raw_Orders", {"Freight": Decimal("-5")}, "Freight"),
    ("order_date_1850", "staging_raw_Orders", {"OrderDate": dt.datetime(1850, 1, 1)}, "OrderDate"),
    ("order_date_future", "staging_raw_Orders", {"OrderDate": FUTURE}, "OrderDate"),
    ("order_date_null", "staging_raw_Orders", {"OrderDate": None}, "OrderDate"),
    ("birth_date_future", "staging_raw_Employees", {"BirthDate": FUTURE}, "BirthDate"),
    ("hire_date_1850", "staging_raw_Employees", {"HireDate": dt.datetime(1850, 1, 1)}, "HireDate"),
    ("territory_4_digits_orders", "staging_raw_Orders", {"TerritoryID": "1581"}, "TerritoryID"),
    ("territory_4_digits", "staging_raw_Territories", {"TerritoryID": "1581"}, "TerritoryID"),
    ("territory_letters", "staging_raw_Territories", {"TerritoryID": "AB123"}, "TerritoryID"),
    ("empty_company_customer", "staging_raw_Customers", {"CompanyName": ""}, "CompanyName"),
    ("blank_company_supplier", "staging_raw_Suppliers", {"CompanyName": "   "}, "CompanyName"),
    ("empty_company_shipper", "staging_raw_Shippers", {"CompanyName": ""}, "CompanyName"),
    ("empty_last_name", "staging_raw_Employees", {"LastName": ""}, "LastName"),
    ("empty_category_name", "staging_raw_Categories", {"CategoryName": None}, "CategoryName"),
    ("empty_region_description", "staging_raw_Region", {"RegionDescription": ""}, "RegionDescription"),
    ("empty_product_name", "staging_raw_Products", {"ProductName": ""}, "ProductName"),
    ("units_in_stock_negative", "staging_raw_Products", {"UnitsInStock": -1}, "UnitsInStock"),
    ("discontinued_not_bool", "staging_raw_Products", {"Discontinued": "maybe"}, "Discontinued"),
    ("reports_to_zero", "staging_raw_Employees", {"ReportsTo": 0}, "ReportsTo"),
]


@pytest.mark.parametrize("table, changes, field",
                         [r[1:] for r in REJECTIONS], ids=[r[0] for r in REJECTIONS])
def test_invalid_record_is_critical(table, changes, field):
    issues = validators.validate_record(table, make_row(table, **changes))
    crit = critical(issues)
    assert crit, f"expected a CRITICAL issue for {changes}"
    assert any(i["field"] == field for i in crit)
    assert all(i["message"] for i in crit)


def test_missing_required_column_is_critical():
    row = make_row("staging_raw_OrderDetails")
    del row["Quantity"]
    issues = validators.validate_record("staging_raw_OrderDetails", row)
    assert [i["field"] for i in critical(issues)] == ["Quantity"]


def test_unknown_table_raises_key_error():
    with pytest.raises(KeyError):
        validators.validate_record("staging_raw_Nope", {})


# ---------------------------------------------------------------------------
# 3. Warnings do not reject the row
# ---------------------------------------------------------------------------
def test_shipped_before_order_is_warning_not_critical():
    row = make_row("staging_raw_Orders", ShippedDate=dt.datetime(1998, 5, 1))
    issues = validators.validate_record("staging_raw_Orders", row)
    assert critical(issues) == []
    assert [i["field"] for i in warnings_(issues)] == ["ShippedDate"]


def test_required_before_order_is_warning():
    row = make_row("staging_raw_Orders", RequiredDate=dt.datetime(1998, 5, 1))
    issues = validators.validate_record("staging_raw_Orders", row)
    assert critical(issues) == []
    assert [i["field"] for i in warnings_(issues)] == ["RequiredDate"]


def test_null_shipped_date_has_no_warning():
    row = make_row("staging_raw_Orders", ShippedDate=None)
    assert validators.validate_record("staging_raw_Orders", row) == []


def test_birth_after_hire_is_warning():
    row = make_row("staging_raw_Employees", BirthDate=dt.datetime(1995, 1, 1))
    issues = validators.validate_record("staging_raw_Employees", row)
    assert critical(issues) == []
    assert len(warnings_(issues)) == 1


# ---------------------------------------------------------------------------
# 4. Duplicate detection
# ---------------------------------------------------------------------------
def test_duplicate_order_detail_pair_only_second_flagged():
    first = make_row("staging_raw_OrderDetails", staging_raw_id_sk=1)
    second = make_row("staging_raw_OrderDetails", staging_raw_id_sk=2)       # same (OrderID, ProductID)
    other = make_row("staging_raw_OrderDetails", staging_raw_id_sk=3, ProductID=40)
    dups = validators.find_duplicates("staging_raw_OrderDetails", [second, first, other])
    assert list(dups) == [2]
    assert "OrderID=10508|ProductID=39" in dups[2]

    issues = validators.validate_rows("staging_raw_OrderDetails", [first, second, other])
    assert {i["staging_raw_id_sk"] for i in critical(issues)} == {2}


def test_same_order_different_product_is_not_duplicate():
    rows = make_rows("staging_raw_OrderDetails", 5)  # same OrderID, ProductID 1..5
    assert validators.find_duplicates("staging_raw_OrderDetails", rows) == {}



def test_duplicate_customer_id_differing_only_by_case_is_flagged():
    # SQL Server compares 'ALFKI' and 'alfki ' as equal, so the second row would
    # break the unique index of DimCustomers if it got through.
    first = make_row("staging_raw_Customers", staging_raw_id_sk=1, CustomerID="ALFKI")
    second = make_row("staging_raw_Customers", staging_raw_id_sk=2, CustomerID="alfki ")
    dups = validators.find_duplicates("staging_raw_Customers", [first, second])
    assert list(dups) == [2]
    issues = validators.validate_rows("staging_raw_Customers", [first, second])
    assert {i["staging_raw_id_sk"] for i in critical(issues)} == {2}


# ---------------------------------------------------------------------------
# 4b. Foreign key checks of Table 2 (WARNING)
# ---------------------------------------------------------------------------
def test_unknown_supplier_and_category_are_warnings():
    product = make_row("staging_raw_Products", SupplierID=77, CategoryID=88)
    known = {"staging_raw_Suppliers": {1, 2}, "staging_raw_Categories": {1}}
    issues = validators.validate_rows("staging_raw_Products", [product], known)
    assert critical(issues) == []
    assert {i["field"] for i in warnings_(issues)} == {"SupplierID", "CategoryID"}
    assert any("SupplierID=77 not found in staging_raw_Suppliers" in i["message"] for i in issues)


def test_known_references_and_null_reports_to_have_no_warning():
    known = {"staging_raw_Employees": {1, 2}, "staging_raw_Region": {1}}
    boss = make_row("staging_raw_Employees", EmployeeID=2, ReportsTo=None)
    employee = make_row("staging_raw_Employees", EmployeeID=1, ReportsTo=2)
    territory = make_row("staging_raw_Territories")
    assert validators.validate_rows("staging_raw_Employees", [boss, employee], known) == []
    assert validators.validate_rows("staging_raw_Territories", [territory], known) == []


def test_unknown_reports_to_and_region_are_warnings():
    known = {"staging_raw_Employees": {1}, "staging_raw_Region": {1}}
    employee = make_row("staging_raw_Employees", EmployeeID=1, ReportsTo=42)
    territory = make_row("staging_raw_Territories", RegionID=9)
    assert [i["field"] for i in validators.validate_rows("staging_raw_Employees", [employee], known)] == ["ReportsTo"]
    assert [i["field"] for i in validators.validate_rows("staging_raw_Territories", [territory], known)] == ["RegionID"]


def test_collect_known_keys_normalizes_text_keys():
    known = validators.collect_known_keys({
        "staging_raw_Suppliers": [{"SupplierID": 1}, {"SupplierID": None}],
        "staging_raw_Region": [{"RegionID": 3}],
    })
    assert known["staging_raw_Suppliers"] == {1}
    assert known["staging_raw_Region"] == {3}
    assert "staging_raw_Categories" not in known


def test_invalid_first_row_does_not_turn_later_valid_row_into_duplicate():
    # the invalid row is quarantined on its own; the valid row with the same key must survive
    bad = make_row("staging_raw_OrderDetails", staging_raw_id_sk=1, Discount=Decimal("1.5"))
    good = make_row("staging_raw_OrderDetails", staging_raw_id_sk=2)
    issues = validators.validate_rows("staging_raw_OrderDetails", [bad, good])
    assert {i["staging_raw_id_sk"] for i in critical(issues)} == {1}


def test_two_valid_rows_with_same_key_still_flag_the_second():
    bad = make_row("staging_raw_OrderDetails", staging_raw_id_sk=1, Discount=Decimal("1.5"))
    good1 = make_row("staging_raw_OrderDetails", staging_raw_id_sk=2)
    good2 = make_row("staging_raw_OrderDetails", staging_raw_id_sk=3)
    issues = validators.validate_rows("staging_raw_OrderDetails", [bad, good1, good2])
    assert {i["staging_raw_id_sk"] for i in critical(issues)} == {1, 3}


@pytest.mark.parametrize("changes, field", [
    ({"ShippedDate": dt.datetime(1800, 1, 1)}, "ShippedDate"),
    ({"ShippedDate": dt.datetime.now() + dt.timedelta(days=30)}, "ShippedDate"),
    ({"RequiredDate": dt.datetime(2199, 1, 1)}, "RequiredDate"),
    ({"RequiredDate": dt.datetime(1850, 1, 1)}, "RequiredDate"),
])
def test_optional_order_dates_out_of_range_are_critical(changes, field):
    issues = validators.validate_record("staging_raw_Orders", make_row("staging_raw_Orders", **changes))
    assert field in {i["field"] for i in critical(issues)}


def test_open_order_may_have_future_required_date_and_no_shipped_date():
    row = make_row("staging_raw_Orders", ShippedDate=None,
                   RequiredDate=dt.datetime.now() + dt.timedelta(days=30))
    assert critical(validators.validate_record("staging_raw_Orders", row)) == []


def test_record_key_format():
    row = make_row("staging_raw_OrderDetails", OrderID=10248, ProductID=11)
    assert validators.record_key("staging_raw_OrderDetails", row) == "OrderID=10248|ProductID=11"


def test_validate_rows_issue_has_payload_and_key():
    row = make_row("staging_raw_OrderDetails", staging_raw_id_sk=17, Discount=Decimal("1.5"))
    [issue] = validators.validate_rows("staging_raw_OrderDetails", [row])
    assert issue["table"] == "staging_raw_OrderDetails"
    assert issue["staging_raw_id_sk"] == 17
    assert issue["record_key"] == "OrderID=10508|ProductID=39"
    assert issue["field"] == "Discount"
    assert '"Discount": "1.5"' in issue["payload"]


# ---------------------------------------------------------------------------
# 5. validate_staging with a mocked connection
# ---------------------------------------------------------------------------
class FakeCursor:
    """
    Minimal stand-in for a pyodbc cursor: SELECT * FROM dbo.<table> returns the
    rows prepared for that table, and every statement is recorded.
    """

    def __init__(self, data):
        self.data = data
        self.executed = []        # (sql, params) of every execute
        self.executemany_calls = []
        self.description = None
        self._result = []

    def execute(self, sql, *params):
        self.executed.append((sql, params))
        if sql.startswith("SELECT * FROM dbo."):
            table = sql.rsplit(".", 1)[1]
            rows = self.data.get(table, [])
            columns = list(VALID_ROWS[table])
            self.description = [(c,) for c in columns]
            self._result = [tuple(r.get(c) for c in columns) for r in rows]
        return self

    def executemany(self, sql, params):
        self.executemany_calls.append((sql, list(params)))

    def fetchall(self):
        return self._result

    def close(self):
        pass

    def deletes(self):
        return [(sql, params) for sql, params in self.executed if sql.startswith("DELETE")]


def make_conn(overrides=None):
    """A mocked connection whose tables hold 3 valid rows each, unless overridden."""
    data = {table: make_rows(table, 3) for table in VALID_ROWS}
    data.update(overrides or {})
    cursor = FakeCursor(data)
    conn = MagicMock()
    conn.cursor.return_value = cursor
    return conn, cursor


def rows_with_bad(table, total, bad):
    """``total`` rows of which the first ``bad`` have Discount=1.5 (CRITICAL)."""
    rows = make_rows(table, total)
    for row in rows[:bad]:
        row["Discount"] = Decimal("1.5")
    return rows


def test_validate_staging_all_valid():
    conn, cursor = make_conn()
    result = validators.validate_staging(conn, "exec-1", MagicMock())
    assert result["success"] is True
    assert result["error_message"] is None
    assert set(result["tables"]) == set(validators.MODELS)
    assert result["tables"]["staging_raw_Orders"]["rows_read"] == 3
    assert cursor.deletes() == []
    assert cursor.executemany_calls == []
    conn.commit.assert_called_once()


def test_validate_staging_quarantines_one_bad_row_of_100():
    conn, cursor = make_conn({"staging_raw_OrderDetails": rows_with_bad("staging_raw_OrderDetails", 100, 1)})
    logger = MagicMock()
    result = validators.validate_staging(conn, "exec-1", logger)

    od = result["tables"]["staging_raw_OrderDetails"]
    assert result["success"] is True
    assert od["rows_read"] == 100
    assert od["rows_quarantined"] == 1
    assert od["rows_valid"] == 99
    assert od["status"] == "QUARANTINED"

    [(sql, params)] = cursor.deletes()
    assert "dbo.staging_raw_OrderDetails" in sql
    assert params == (1,)

    [(insert_sql, audit_rows)] = cursor.executemany_calls
    assert "audit.validation_errors" in insert_sql
    assert audit_rows[0][0] == "exec-1"           # execution_id
    assert audit_rows[0][4] == "Discount"         # field_name
    assert audit_rows[0][6] == "CRITICAL"         # severity
    conn.commit.assert_called_once()
    conn.rollback.assert_not_called()
    logger.warning.assert_called()                # the issue was logged


def test_validate_staging_halts_on_10_bad_rows_of_100():
    conn, cursor = make_conn({"staging_raw_OrderDetails": rows_with_bad("staging_raw_OrderDetails", 100, 10)})
    result = validators.validate_staging(conn, "exec-1", MagicMock())

    assert result["success"] is False
    assert "staging_raw_OrderDetails" in result["error_message"]
    assert result["tables"]["staging_raw_OrderDetails"]["status"] == "HALTED"
    assert result["tables"]["staging_raw_OrderDetails"]["rows_quarantined"] == 0
    assert cursor.deletes() == []                         # nothing is deleted on halt
    assert len(cursor.executemany_calls[0][1]) == 10      # but the issues are audited
    conn.commit.assert_called_once()


def test_validate_staging_halts_on_empty_table():
    conn, cursor = make_conn({"staging_raw_Shippers": []})
    result = validators.validate_staging(conn, "exec-1", MagicMock())
    assert result["success"] is False
    assert "staging_raw_Shippers is empty" in result["error_message"]
    assert cursor.deletes() == []


def test_validate_staging_warnings_stay_in_staging():
    orders = make_rows("staging_raw_Orders", 3)
    orders[0]["ShippedDate"] = dt.datetime(1990, 1, 1)
    conn, cursor = make_conn({"staging_raw_Orders": orders})
    result = validators.validate_staging(conn, "exec-1", MagicMock())
    assert result["success"] is True
    assert result["tables"]["staging_raw_Orders"]["warnings"] == 1
    assert result["tables"]["staging_raw_Orders"]["rows_quarantined"] == 0
    assert cursor.deletes() == []
    assert cursor.executemany_calls[0][1][0][6] == "WARNING"



def test_validate_staging_orphan_product_is_warning_and_stays():
    products = make_rows("staging_raw_Products", 3)
    products[0]["SupplierID"] = 99                      # suppliers in staging are 1..3
    conn, cursor = make_conn({"staging_raw_Products": products})
    result = validators.validate_staging(conn, "exec-1", MagicMock())
    assert result["success"] is True
    assert result["tables"]["staging_raw_Products"]["warnings"] == 1
    assert result["tables"]["staging_raw_Products"]["rows_quarantined"] == 0
    assert cursor.deletes() == []
    [audit_row] = cursor.executemany_calls[0][1]
    assert audit_row[4] == "SupplierID" and audit_row[6] == "WARNING"


def test_quarantined_supplier_cannot_satisfy_product_references():
    suppliers = make_rows("staging_raw_Suppliers", 20)
    suppliers[0]["CompanyName"] = " "
    products = make_rows("staging_raw_Products", 3)
    for product in products:
        product["SupplierID"] = 1
    conn, cursor = make_conn({"staging_raw_Suppliers": suppliers, "staging_raw_Products": products})
    result = validators.validate_staging(conn, "exec-1", MagicMock())
    assert result["success"]
    assert result["tables"]["staging_raw_Suppliers"]["rows_quarantined"] == 1
    warnings = [r for r in cursor.executemany_calls[0][1] if r[4] == "SupplierID" and r[6] == "WARNING"]
    assert len(warnings) == 3


def test_validate_staging_halt_threshold_is_configurable():
    bad = rows_with_bad("staging_raw_OrderDetails", 100, 10)
    conn, cursor = make_conn({"staging_raw_OrderDetails": bad})
    result = validators.validate_staging(conn, "exec-1", MagicMock(), halt_threshold=0.2)
    assert result["success"] is True
    assert result["tables"]["staging_raw_OrderDetails"]["rows_quarantined"] == 10


def test_validate_staging_rolls_back_on_db_error():
    conn, cursor = make_conn({"staging_raw_OrderDetails": rows_with_bad("staging_raw_OrderDetails", 100, 1)})
    cursor.executemany = MagicMock(side_effect=pyodbc.Error("insert failed"))
    with pytest.raises(pyodbc.Error):
        validators.validate_staging(conn, "exec-1", MagicMock())
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()


# ---------------------------------------------------------------------------
# 6. load_excel_to_staging with pd.read_excel patched
# ---------------------------------------------------------------------------
def excel_sheets():
    """Small sheets shaped like raw_data_source.xlsx, as pandas would return them."""
    return {
        "Territories": pd.DataFrame({
            "TerritoryID": [1581, "01730 "], "TerritoryDescription": ["Westboro", "Bedford"],
            "TerritoryCode": ["WE", "BE"], "RegionID": [1, 1],
        }),
        "Employees": pd.DataFrame({
            "EmployeeID": [1, 2], "LastName": ["Davolio", "Fuller"], "FirstName": ["Nancy", "Andrew"],
            "Title": ["Rep", "VP"], "TitleOfCourtesy": ["Ms.", "Dr."],
            "BirthDate": pd.to_datetime(["1948-12-08", "1952-02-19"]),
            "HireDate": pd.to_datetime(["1992-05-01", "1992-08-14"]),
            "Address": ["507 - 20th Ave. E._x000D_\nApt. 2A", "908 W. Capital Way"],
            "City": ["Seattle", "Tacoma"], "Region": ["WA", float("nan")],
            "PostalCode": ["98122", "98401"], "Country": ["USA", "USA"],
            "HomePhone": ["1", "2"], "Extension": [5467, 3457], "Notes": ["a", "b"],
            "ReportsTo": [2.0, float("nan")], "PhotoPath": ["p1", "p2"],
        }),
        "Products": pd.DataFrame({
            "ProductID": [1], "ProductName": ["Chai"], "SupplierID": [1], "CategoryID": [1],
            "QuantityPerUnit": ["10 boxes"], "UnitPrice": [18.0], "UnitsInStock": [39],
            "UnitsOnOrder": [0], "ReorderLevel": [10], "Discontinued": [False],
        }),
    }


TABLES = {"Territories": "staging_raw_Territories", "Employees": "staging_raw_Employees",
          "Products": "staging_raw_Products"}


def run_loader(sheets=None, tables=TABLES):
    conn = MagicMock()
    cursor = conn.cursor.return_value
    with patch.object(staging_loader.pd, "read_excel", return_value=sheets or excel_sheets()) as rx:
        counts = staging_loader.load_excel_to_staging(conn, "raw_data_source.xlsx", tables)
    return conn, cursor, counts, rx


def inserted_rows(cursor, table):
    for c in cursor.executemany.call_args_list:
        if f"dbo.{table} " in c.args[0]:
            return c.args[1]
    raise AssertionError(f"no INSERT for {table}")


def test_loader_returns_counts_and_commits_once():
    conn, cursor, counts, rx = run_loader()
    assert counts == {"staging_raw_Territories": 2, "staging_raw_Employees": 2,
                      "staging_raw_Products": 1}
    conn.commit.assert_called_once()
    conn.rollback.assert_not_called()
    # TerritoryID / CustomerID must be read as text so leading zeros survive
    assert rx.call_args.kwargs["dtype"]["TerritoryID"] is str
    assert rx.call_args.kwargs["dtype"]["CustomerID"] is str


def test_loader_pads_territory_id():
    _, cursor, _, _ = run_loader()
    rows = inserted_rows(cursor, "staging_raw_Territories")
    assert [r[0] for r in rows] == ["01581", "01730"]


def test_loader_converts_nan_and_types():
    _, cursor, _, _ = run_loader()
    cols = [c for c, _ in staging_loader.STAGING_COLUMNS["staging_raw_Employees"]]
    first, second = (dict(zip(cols, r)) for r in inserted_rows(cursor, "staging_raw_Employees"))
    assert second["Region"] is None                       # NaN -> None
    assert second["ReportsTo"] is None                    # NaN -> None
    assert first["ReportsTo"] == 2 and type(first["ReportsTo"]) is int   # 2.0 -> 2
    assert first["Extension"] == "5467"                   # int -> str
    assert first["Address"] == "507 - 20th Ave. E.\nApt. 2A"  # _x000D_ removed
    assert first["BirthDate"] == dt.datetime(1948, 12, 8)

    cols = [c for c, _ in staging_loader.STAGING_COLUMNS["staging_raw_Products"]]
    product = dict(zip(cols, inserted_rows(cursor, "staging_raw_Products")[0]))
    assert product["Discontinued"] is False
    assert product["UnitPrice"] == Decimal("18.0")



@pytest.mark.parametrize("serial", [45000, 45000.0, "45000"])
def test_loader_reads_unformatted_excel_date_serial(serial):
    # an Excel date cell without date formatting arrives as its serial number;
    # it must not become 1970-01-01 (45000 nanoseconds after the Unix epoch)
    assert staging_loader._to_datetime(serial) == dt.datetime(2023, 3, 15)


def test_loader_reads_numpy_date_serial_and_keeps_real_dates():
    import numpy as np
    assert staging_loader._to_datetime(np.int64(35250)) == dt.datetime(1996, 7, 4)
    assert staging_loader._to_datetime(pd.Timestamp("1996-07-04")) == dt.datetime(1996, 7, 4)
    assert staging_loader._to_datetime("1996-07-04") == dt.datetime(1996, 7, 4)


def test_loader_reports_overlong_text_with_its_location():
    rows = [("ALFKI",), ("TOOLONGCUSTID",)]
    with pytest.raises(ValueError, match=r"Sheet 'Customers', Excel row 3, column 'CustomerID': value has 13 characters, the staging column allows 10"):
        staging_loader.check_lengths(rows, [("CustomerID", "str")], {"CustomerID": 10}, "Customers")


def test_loader_length_check_ignores_unlimited_and_non_text_columns():
    rows = [("x" * 5000, 123456789)]
    staging_loader.check_lengths(rows, [("Notes", "str"), ("OrderID", "int")], {}, "Employees")


def test_loader_rolls_back_when_a_value_is_too_long():
    conn = MagicMock()
    conn.cursor.return_value.fetchall.return_value = [("TerritoryDescription", 3)]
    with patch.object(staging_loader.pd, "read_excel", return_value=excel_sheets()):
        with pytest.raises(ValueError, match="staging column allows 3"):
            staging_loader.load_excel_to_staging(conn, "raw_data_source.xlsx", TABLES)
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()


def test_loader_truncates_before_insert():
    _, cursor, _, _ = run_loader()
    sql = [c.args[0] for c in cursor.mock_calls if c[0] in ("execute", "executemany")]
    for table in TABLES.values():
        truncate = sql.index(f"TRUNCATE TABLE dbo.{table}")
        insert = next(i for i, s in enumerate(sql) if s.startswith(f"INSERT INTO dbo.{table} "))
        assert truncate < insert


def test_loader_insert_lists_columns_and_never_the_identity():
    _, cursor, _, _ = run_loader()
    insert_sql = next(c.args[0] for c in cursor.executemany.call_args_list
                      if "staging_raw_Territories" in c.args[0])
    assert insert_sql == ("INSERT INTO dbo.staging_raw_Territories ([TerritoryID], "
                          "[TerritoryDescription], [TerritoryCode], [RegionID]) VALUES (?, ?, ?, ?)")
    assert "staging_raw_id_sk" not in insert_sql and "loaded_at" not in insert_sql


def test_loader_rolls_back_on_pyodbc_error():
    conn = MagicMock()
    conn.cursor.return_value.executemany.side_effect = pyodbc.Error("insert failed")
    with patch.object(staging_loader.pd, "read_excel", return_value=excel_sheets()):
        with pytest.raises(pyodbc.Error):
            staging_loader.load_excel_to_staging(conn, "raw_data_source.xlsx", TABLES)
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()


def test_loader_rolls_back_on_missing_sheet():
    conn = MagicMock()
    with patch.object(staging_loader.pd, "read_excel", return_value=excel_sheets()):
        with pytest.raises(KeyError, match="Orders"):
            staging_loader.load_excel_to_staging(conn, "x.xlsx", {"Orders": "staging_raw_Orders"})
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()


def test_loader_rejects_bad_value_with_location():
    sheets = excel_sheets()
    sheets["Products"]["UnitsInStock"] = sheets["Products"]["UnitsInStock"].astype(object)
    sheets["Products"].loc[0, "UnitsInStock"] = "lots"
    conn = MagicMock()
    with patch.object(staging_loader.pd, "read_excel", return_value=sheets):
        with pytest.raises(ValueError, match="Products.*row 2.*UnitsInStock"):
            staging_loader.load_excel_to_staging(conn, "x.xlsx", TABLES)
    conn.rollback.assert_called_once()


@pytest.mark.parametrize("column,value", [
    ("UnitPrice", "typo"), ("UnitPrice", "Infinity"), ("UnitPrice", "0.00001"),
    ("Discount", "1.00001"), ("Discount", "-0.00001"), ("Freight", "-0.00001"),
])
def test_decimal_conversion_does_not_hide_bad_cells(column, value):
    sheet = "Orders" if column == "Freight" else "OrderDetails"
    df = pd.DataFrame({column: [1, value]})
    with pytest.raises(ValueError, match=f"{sheet}.*row 3.*{column}") as exc:
        staging_loader.dataframe_to_rows(df, [(column, "decimal")], sheet)
    assert value in str(exc.value)


def test_loader_preserves_valid_discount_boundaries_and_excel_roundoff():
    df = pd.DataFrame({"Discount": [0, 0.05000000074505806, 1]})
    rows = staging_loader.dataframe_to_rows(df, [("Discount", "decimal")])
    assert rows == [(Decimal("0"),), (Decimal("0.05"),), (Decimal("1"),)]


def test_territory_padding_preserves_missing_values():
    df = pd.DataFrame({"TerritoryID": ["   ", " 1581 ", None]})
    assert staging_loader.normalize_dataframe(df)["TerritoryID"].tolist() == [None, "01581", None]


def test_loader_on_real_excel_file():
    """Converts the real raw_data_source.xlsx (no DB): counts match the profiling."""
    conn = MagicMock()
    sheet_to_table = {t.removeprefix("staging_raw_"): t for t in staging_loader.STAGING_COLUMNS}
    counts = staging_loader.load_excel_to_staging(conn, "raw_data_source.xlsx", sheet_to_table)
    assert counts == {
        "staging_raw_Categories": 8, "staging_raw_Customers": 91, "staging_raw_Employees": 9,
        "staging_raw_OrderDetails": 2155, "staging_raw_Orders": 830, "staging_raw_Products": 77,
        "staging_raw_Region": 4, "staging_raw_Shippers": 3, "staging_raw_Suppliers": 29,
        "staging_raw_Territories": 53,
    }
    # Discount is DECIMAL(5,4): SQL Server rejects values with more decimal places
    lines = inserted_rows(conn.cursor.return_value, "staging_raw_OrderDetails")
    assert all(row[4].as_tuple().exponent >= -4 for row in lines)
