"""
End-to-end integration tests against the Dockerized SQL Server (ORDER_DDS).

Run with the container up:
    cd docker && docker compose up -d && cd ..
    export MSSQL_SA_PASSWORD='Group3_Strong!Pass'
    ALLOW_DB_WIPE=1 pytest -m integration -v

WARNING: these tests wipe ORDER_DDS (staging, dimensions, facts and audit tables)
before every test. They only run when ALLOW_DB_WIPE=1 is set, so a plain `pytest`
never empties a database that a dashboard or a teammate is using. Afterwards,
run `python main.py ...` again to reload the data.

The tests are also skipped when the pipeline modules are missing or the
database is unreachable, so `pytest` stays green on machines without Docker.
"""
import logging
import os
from decimal import Decimal

import pytest

pytestmark = pytest.mark.integration

WINDOW_ALL = ("1996-01-01", "1999-12-31")
LOGGER = logging.getLogger("integration_tests")

# Tables wiped before each test, in FK-safe order.
TABLES_TO_CLEAN = [
    "audit.source_rows",
    "dbo.DimEmployees_Archive",
    "dbo.DimTerritories_Archive",
    "audit.validation_errors",
    "audit.task_logs",
    "audit.pipeline_runs",
    "dbo.fact_error",
    "dbo.FactOrders",
    "dbo.DimSuppliers_History",
    "dbo.DimSuppliers",
    "dbo.DimCategories",
    "dbo.DimCustomers",
    "dbo.DimEmployees",
    "dbo.DimProducts",
    "dbo.DimRegion",
    "dbo.DimShippers",
    "dbo.DimTerritories",
]
STAGING_TABLES = [
    "staging_raw_Categories", "staging_raw_Customers", "staging_raw_Employees",
    "staging_raw_OrderDetails", "staging_raw_Orders", "staging_raw_Products",
    "staging_raw_Region", "staging_raw_Shippers", "staging_raw_Suppliers",
    "staging_raw_Territories",
]


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def modules():
    """Import the pipeline modules; skip the whole file if they are not merged yet."""
    try:
        import pyodbc
        import utils
        from pipeline_dimensional_data import config, flow, tasks
    except ImportError as exc:  # pragma: no cover - depends on merge state
        pytest.skip(f"pipeline modules not available yet: {exc}")
    return {"pyodbc": pyodbc, "utils": utils, "config": config, "flow": flow, "tasks": tasks}


@pytest.fixture(scope="module")
def db(modules):
    """Autocommit connection used by the tests to seed and inspect data."""
    if os.environ.get("ALLOW_DB_WIPE") != "1":
        pytest.skip("integration tests wipe ORDER_DDS; set ALLOW_DB_WIPE=1 to run them")
    utils, config, pyodbc = modules["utils"], modules["config"], modules["pyodbc"]
    try:
        conn = utils.get_connection(str(config.SQL_SERVER_CONFIG), config.DB_SECTION, autocommit=True)
    except (pyodbc.Error, ValueError) as exc:
        pytest.skip(f"ORDER_DDS not reachable: {exc}")
    # Upgrade an existing disposable volume before the first cleanup.
    conn.cursor().execute(utils.load_query("ensure_schema", config.PROJECT_ROOT / "infrastructure_initiation"))
    yield conn
    conn.close()


@pytest.fixture
def task_conn(modules):
    """Separate connection handed to the pipeline tasks (they manage transactions)."""
    utils, config = modules["utils"], modules["config"]
    conn = utils.get_connection(str(config.SQL_SERVER_CONFIG), config.DB_SECTION)
    yield conn
    conn.close()


@pytest.fixture(autouse=True)
def clean_dds(db):
    cur = db.cursor()
    for table in TABLES_TO_CLEAN:
        cur.execute(f"DELETE FROM ORDER_DDS.{table};")
    for table in STAGING_TABLES:
        cur.execute(f"TRUNCATE TABLE ORDER_DDS.dbo.{table};")
    yield


@pytest.fixture
def execution_id(modules, task_conn):
    """Register a pipeline run so task_logs rows satisfy their FK."""
    eid = modules["utils"].generate_uuid()
    modules["tasks"].start_pipeline_run(task_conn, eid, *WINDOW_ALL)
    try:
        yield eid
    finally:
        modules["tasks"].release_pipeline_lock(task_conn)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def scalar(db, sql, *params):
    row = db.cursor().execute(sql, *params).fetchone()
    return None if row is None else row[0]


def rows(db, sql, *params):
    return db.cursor().execute(sql, *params).fetchall()


def seed_base(db):
    """Small, fully consistent staging dataset (2 rows per entity, 2 orders x 2 lines)."""
    cur = db.cursor()
    cur.execute("""
        INSERT INTO ORDER_DDS.dbo.staging_raw_Region (RegionID, RegionDescription, RegionCategory, RegionImportance)
        VALUES (1, 'Eastern', 'Gold', 'High'), (2, 'Western', 'Silver', 'Medium');

        INSERT INTO ORDER_DDS.dbo.staging_raw_Territories (TerritoryID, TerritoryDescription, TerritoryCode, RegionID)
        VALUES ('01581', 'Westboro', 'WE', 1), ('98004', 'Bellevue', 'BE', 2);

        INSERT INTO ORDER_DDS.dbo.staging_raw_Categories (CategoryID, CategoryName, Description)
        VALUES (1, 'Beverages', 'Soft drinks, coffees, teas'), (2, 'Condiments', 'Sweet and savory sauces');

        INSERT INTO ORDER_DDS.dbo.staging_raw_Suppliers (SupplierID, CompanyName, ContactName, ContactTitle, Address, City, Region, PostalCode, Country, Phone, Fax, HomePage)
        VALUES (1, 'Exotic Liquids', 'Charlotte Cooper', 'Purchasing Manager', '49 Gilbert St.', 'London', NULL, 'EC1 4SD', 'UK', '(171) 555-2222', NULL, NULL),
               (2, 'New Orleans Cajun Delights', 'Shelley Burke', 'Order Administrator', 'P.O. Box 78934', 'New Orleans', 'LA', '70117', 'USA', '(100) 555-4822', NULL, NULL);

        INSERT INTO ORDER_DDS.dbo.staging_raw_Products (ProductID, ProductName, SupplierID, CategoryID, QuantityPerUnit, UnitPrice, UnitsInStock, UnitsOnOrder, ReorderLevel, Discontinued)
        VALUES (1, 'Chai', 1, 1, '10 boxes x 20 bags', 18.00, 39, 0, 10, 0),
               (2, 'Aniseed Syrup', 2, 2, '12 - 550 ml bottles', 10.00, 13, 70, 25, 0);

        INSERT INTO ORDER_DDS.dbo.staging_raw_Customers (CustomerID, CompanyName, ContactName, ContactTitle, Address, City, Region, PostalCode, Country, Phone, Fax)
        VALUES ('ALFKI', 'Alfreds Futterkiste', 'Maria Anders', 'Sales Representative', 'Obere Str. 57', 'Berlin', NULL, '12209', 'Germany', '030-0074321', '030-0076545'),
               ('ANATR', 'Ana Trujillo Emparedados y helados', 'Ana Trujillo', 'Owner', 'Avda. de la Constitucion 2222', 'Mexico D.F.', NULL, '05021', 'Mexico', '(5) 555-4729', NULL);

        INSERT INTO ORDER_DDS.dbo.staging_raw_Employees (EmployeeID, LastName, FirstName, Title, TitleOfCourtesy, BirthDate, HireDate, Address, City, Region, PostalCode, Country, HomePhone, Extension, Notes, ReportsTo, PhotoPath)
        VALUES (1, 'Davolio', 'Nancy', 'Sales Representative', 'Ms.', '1948-12-08', '1992-05-01', '507 - 20th Ave. E.', 'Seattle', 'WA', '98122', 'USA', '(206) 555-9857', '5467', NULL, 2, NULL),
               (2, 'Fuller', 'Andrew', 'Vice President, Sales', 'Dr.', '1952-02-19', '1992-08-14', '908 W. Capital Way', 'Tacoma', 'WA', '98401', 'USA', '(206) 555-9482', '3457', NULL, NULL, NULL);

        INSERT INTO ORDER_DDS.dbo.staging_raw_Shippers (ShipperID, CompanyName, Phone)
        VALUES (1, 'Speedy Express', '(503) 555-9831'), (2, 'United Package', '(503) 555-3199');

        INSERT INTO ORDER_DDS.dbo.staging_raw_Orders (OrderID, CustomerID, EmployeeID, OrderDate, RequiredDate, ShippedDate, ShipVia, Freight, ShipName, ShipAddress, ShipCity, ShipRegion, ShipPostalCode, ShipCountry, TerritoryID)
        VALUES (10248, 'ALFKI', 1, '1997-01-10', '1997-02-07', '1997-01-15', 1, 32.38, 'Alfreds Futterkiste', 'Obere Str. 57', 'Berlin', NULL, '12209', 'Germany', '01581'),
               (10249, 'ANATR', 2, '1997-03-05', '1997-04-02', '1997-03-10', 2, 11.61, 'Ana Trujillo', 'Avda. 2222', 'Mexico D.F.', NULL, '05021', 'Mexico', '98004');

        INSERT INTO ORDER_DDS.dbo.staging_raw_OrderDetails (OrderID, ProductID, UnitPrice, Quantity, Discount)
        VALUES (10248, 1, 18.00, 12, 0), (10248, 2, 10.00, 10, 0.1),
               (10249, 1, 18.00, 5, 0), (10249, 2, 10.00, 8, 0.05);
    """)


def dim_by_name(config, task_name):
    return next(d for d in config.DIMENSIONS if d["task_name"] == task_name)


def run_dim(modules, conn, eid, task_name):
    config, tasks = modules["config"], modules["tasks"]
    result = tasks.task_update_dim(conn, eid, dim_by_name(config, task_name), LOGGER)
    assert result["success"], result
    return result


def run_all_dims(modules, conn, eid):
    for dim in modules["config"].DIMENSIONS:
        result = modules["tasks"].task_update_dim(conn, eid, dim, LOGGER)
        assert result["success"], (dim["task_name"], result)


def run_facts(modules, conn, eid, start=WINDOW_ALL[0], end=WINDOW_ALL[1]):
    tasks = modules["tasks"]
    fact = tasks.task_update_fact(conn, eid, start, end, LOGGER)
    assert fact["success"], fact
    err = tasks.task_update_fact_error(conn, eid, start, end, LOGGER)
    assert err["success"], err
    return fact, err


# --------------------------------------------------------------------------- #
# Dimension (SCD) behaviour
# --------------------------------------------------------------------------- #
def test_initial_load_populates_all_dimensions(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    for table in ["DimRegion", "DimTerritories", "DimCategories", "DimSuppliers",
                  "DimProducts", "DimCustomers", "DimEmployees", "DimShippers"]:
        assert scalar(db, f"SELECT COUNT(*) FROM ORDER_DDS.dbo.{table}") == 2, table
    # every dimension row carries lineage back to its staging table
    sor = scalar(db, "SELECT SOR_SK FROM ORDER_DDS.dbo.Dim_SOR WHERE staging_raw_table_name = 'staging_raw_Customers'")
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimCustomers WHERE SOR_SK = ? AND staging_raw_id_nk IS NOT NULL", sor) == 2


def test_scd1_update_overwrites_in_place(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_categories")
    sk_before = scalar(db, "SELECT CategoryID_SK FROM ORDER_DDS.dbo.DimCategories WHERE CategoryID_NK = 1")

    db.cursor().execute("UPDATE ORDER_DDS.dbo.staging_raw_Categories SET CategoryName = 'Drinks' WHERE CategoryID = 1")
    result = run_dim(modules, task_conn, execution_id, "update_dim_categories")

    assert result["rows_updated"] == 1
    assert [tuple(r) for r in rows(db, "SELECT CategoryID_SK, CategoryName FROM ORDER_DDS.dbo.DimCategories WHERE CategoryID_NK = 1")] == [(sk_before, "Drinks")]


def test_scd1_with_delete_removes_row(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_employees")

    db.cursor().execute("DELETE FROM ORDER_DDS.dbo.staging_raw_Employees WHERE EmployeeID = 2")
    result = run_dim(modules, task_conn, execution_id, "update_dim_employees")

    assert result["rows_deleted"] == 1
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimEmployees WHERE EmployeeID_NK = 2") == 0
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimEmployees") == 1


def test_scd1_without_delete_keeps_row(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_shippers")
    db.cursor().execute("DELETE FROM ORDER_DDS.dbo.staging_raw_Shippers WHERE ShipperID = 2")
    run_dim(modules, task_conn, execution_id, "update_dim_shippers")
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimShippers") == 2


def test_scd2_creates_new_version(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_customers")

    db.cursor().execute("UPDATE ORDER_DDS.dbo.staging_raw_Customers SET City = 'Hamburg' WHERE CustomerID = 'ALFKI'")
    run_dim(modules, task_conn, execution_id, "update_dim_customers")

    versions = rows(db, """
        SELECT CustomerID_SK, CustomerID_Durable_SK, City, IsCurrent, ValidTo
        FROM ORDER_DDS.dbo.DimCustomers WHERE CustomerID_NK = 'ALFKI' ORDER BY ValidFrom, CustomerID_SK""")
    assert len(versions) == 2
    old, new = versions
    assert (old.City, old.IsCurrent) == ("Berlin", False) and old.ValidTo is not None
    assert (new.City, new.IsCurrent) == ("Hamburg", True) and new.ValidTo is None
    assert old.CustomerID_Durable_SK == new.CustomerID_Durable_SK
    assert old.CustomerID_SK != new.CustomerID_SK
    # the untouched customer still has exactly one (current) version
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimCustomers WHERE CustomerID_NK = 'ANATR'") == 1


def test_scd2_products_new_version_on_price_change(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_products")
    db.cursor().execute("UPDATE ORDER_DDS.dbo.staging_raw_Products SET UnitPrice = 20.00 WHERE ProductID = 1")
    run_dim(modules, task_conn, execution_id, "update_dim_products")
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimProducts WHERE ProductID_NK = 1") == 2
    assert scalar(db, "SELECT UnitPrice FROM ORDER_DDS.dbo.DimProducts WHERE ProductID_NK = 1 AND IsCurrent = 1") == 20


def test_scd3_moves_current_to_prior(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_territories")

    db.cursor().execute("UPDATE ORDER_DDS.dbo.staging_raw_Territories SET TerritoryDescription = 'Westborough' WHERE TerritoryID = '01581'")
    run_dim(modules, task_conn, execution_id, "update_dim_territories")

    result = rows(db, """
        SELECT TerritoryDescription_Current, TerritoryDescription_Prior, TerritoryDescription_ChangedAt
        FROM ORDER_DDS.dbo.DimTerritories WHERE TerritoryID_NK = '01581'""")
    assert len(result) == 1
    current, prior, changed_at = result[0]
    assert (current, prior) == ("Westborough", "Westboro")
    assert changed_at is not None


def test_scd3_with_delete_removes_row(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_territories")
    db.cursor().execute("DELETE FROM ORDER_DDS.dbo.staging_raw_Territories WHERE TerritoryID = '98004'")
    result = run_dim(modules, task_conn, execution_id, "update_dim_territories")
    assert result["rows_deleted"] == 1
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimTerritories WHERE TerritoryID_NK = '98004'") == 0


def test_scd4_moves_old_version_to_history(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_suppliers")
    durable_sk = scalar(db, "SELECT SupplierID_SK FROM ORDER_DDS.dbo.DimSuppliers WHERE SupplierID_NK = 1")

    db.cursor().execute("UPDATE ORDER_DDS.dbo.staging_raw_Suppliers SET Phone = '(171) 555-9999' WHERE SupplierID = 1")
    run_dim(modules, task_conn, execution_id, "update_dim_suppliers")

    assert [tuple(r) for r in rows(db, "SELECT SupplierID_SK, Phone FROM ORDER_DDS.dbo.DimSuppliers WHERE SupplierID_NK = 1")] == [(durable_sk, "(171) 555-9999")]
    history = rows(db, "SELECT SupplierID_SK, Phone, ValidTo, ChangeType FROM ORDER_DDS.dbo.DimSuppliers_History WHERE SupplierID_NK = 1")
    assert len(history) == 1
    assert history[0].SupplierID_SK == durable_sk
    assert history[0].Phone == "(171) 555-2222"
    assert history[0].ValidTo is not None
    assert history[0].ChangeType == "UPDATE"


def test_scd4_delete_moves_row_to_history(modules, db, task_conn, execution_id):
    seed_base(db)
    run_dim(modules, task_conn, execution_id, "update_dim_suppliers")
    db.cursor().execute("DELETE FROM ORDER_DDS.dbo.staging_raw_Suppliers WHERE SupplierID = 2")
    run_dim(modules, task_conn, execution_id, "update_dim_suppliers")
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimSuppliers WHERE SupplierID_NK = 2") == 0
    assert scalar(db, "SELECT ChangeType FROM ORDER_DDS.dbo.DimSuppliers_History WHERE SupplierID_NK = 2") == "DELETE"


def test_dimension_rerun_without_changes_is_noop(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    for dim in modules["config"].DIMENSIONS:
        result = modules["tasks"].task_update_dim(task_conn, execution_id, dim, LOGGER)
        assert result["success"], result
        changes = result["rows_inserted"] + result["rows_updated"] + result["rows_deleted"]
        assert changes == 0, (dim["task_name"], result)


# --------------------------------------------------------------------------- #
# Fact and fact_error
# --------------------------------------------------------------------------- #
def test_fact_load_and_sales_amount(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    fact, _ = run_facts(modules, task_conn, execution_id)

    assert fact["rows_inserted"] == 4
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.FactOrders") == 4
    # 10.00 * 10 * (1 - 0.1) = 90.00
    assert scalar(db, "SELECT SalesAmount FROM ORDER_DDS.dbo.FactOrders WHERE OrderID_NK = 10248 AND ProductID_NK = 2") == 90
    # fact rows point to the current SCD2 versions and keep lineage
    assert scalar(db, """
        SELECT COUNT(*) FROM ORDER_DDS.dbo.FactOrders f
        JOIN ORDER_DDS.dbo.DimCustomers c ON c.CustomerID_SK = f.CustomerID_SK AND c.IsCurrent = 1""") == 4
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.FactOrders WHERE execution_id = ? AND staging_raw_id_sk IS NOT NULL", execution_id) == 4


def test_fact_respects_date_window(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id, "1997-01-01", "1997-01-31")

    assert [tuple(r) for r in rows(db, "SELECT DISTINCT OrderID_NK FROM ORDER_DDS.dbo.FactOrders")] == [(10248,)]
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.FactOrders") == 2


def test_invalid_natural_key_routed_to_fact_error(modules, db, task_conn, execution_id):
    seed_base(db)
    db.cursor().execute("""
        INSERT INTO ORDER_DDS.dbo.staging_raw_Orders (OrderID, CustomerID, EmployeeID, OrderDate, RequiredDate, ShippedDate, ShipVia, Freight, ShipCity, ShipCountry, TerritoryID)
        VALUES (10250, 'ZZZZZ', 1, '1997-06-01', '1997-06-29', '1997-06-05', 1, 5.00, 'Nowhere', 'Nowhere', '01581');
        INSERT INTO ORDER_DDS.dbo.staging_raw_OrderDetails (OrderID, ProductID, UnitPrice, Quantity, Discount)
        VALUES (10250, 1, 18.00, 3, 0);""")
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)

    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.FactOrders WHERE OrderID_NK = 10250") == 0
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.FactOrders") == 4
    errors = rows(db, "SELECT CustomerID_NK, error_reason, SOR_SK, staging_raw_id FROM ORDER_DDS.dbo.fact_error")
    assert len(errors) == 1
    assert errors[0].CustomerID_NK == "ZZZZZ"
    assert "CustomerID" in errors[0].error_reason
    assert errors[0].SOR_SK is not None and errors[0].staging_raw_id is not None


def test_fact_error_cleared_once_key_becomes_valid(modules, db, task_conn, execution_id):
    seed_base(db)
    db.cursor().execute("UPDATE ORDER_DDS.dbo.staging_raw_Orders SET ShipVia = 99 WHERE OrderID = 10249")
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.fact_error") == 2   # both lines of order 10249

    db.cursor().execute("UPDATE ORDER_DDS.dbo.staging_raw_Orders SET ShipVia = 2 WHERE OrderID = 10249")
    run_facts(modules, task_conn, execution_id)
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.fact_error") == 0
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.FactOrders") == 4



def test_fact_error_follows_order_line_when_staging_ids_shift(modules, db, task_conn, execution_id):
    # staging_raw_id_sk is re-assigned on every load: a new row higher up in the sheet
    # shifts the ids, so fact_error must be keyed on the order line, not on the staging id.
    seed_base(db)
    db.cursor().execute("""
        INSERT INTO ORDER_DDS.dbo.staging_raw_OrderDetails (OrderID, ProductID, UnitPrice, Quantity, Discount)
        VALUES (10248, 99, 5.00, 1, 0)""")
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    assert [tuple(r) for r in rows(db, "SELECT OrderID_NK, ProductID_NK, staging_raw_id FROM ORDER_DDS.dbo.fact_error")] == [(10248, 99, 5)]

    cur = db.cursor()
    cur.execute("TRUNCATE TABLE ORDER_DDS.dbo.staging_raw_OrderDetails")
    cur.execute("""
        INSERT INTO ORDER_DDS.dbo.staging_raw_OrderDetails (OrderID, ProductID, UnitPrice, Quantity, Discount)
        VALUES (10248, 1, 18.00, 12, 0), (10248, 2, 10.00, 10, 0.1), (10249, 1, 18.00, 5, 0),
               (10249, 2, 10.00, 8, 0.05), (10249, 98, 5.00, 1, 0), (10248, 99, 5.00, 1, 0)""")
    run_facts(modules, task_conn, execution_id)

    errors = [tuple(r) for r in rows(db, """
        SELECT OrderID_NK, ProductID_NK, staging_raw_id, error_reason
        FROM ORDER_DDS.dbo.fact_error ORDER BY staging_raw_id""")]
    assert errors == [(10249, 98, 5, "Invalid ProductID 98; "), (10248, 99, 6, "Invalid ProductID 99; ")]
    # a rerun on the same staging data changes nothing
    _, err = run_facts(modules, task_conn, execution_id)
    assert err["rows_inserted"] == err["rows_updated"] == err["rows_deleted"] == 0


def test_fact_keeps_scd2_version_it_was_loaded_with(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    old_customer = scalar(db, "SELECT DISTINCT CustomerID_SK FROM ORDER_DDS.dbo.FactOrders WHERE OrderID_NK = 10248")
    old_product = scalar(db, "SELECT ProductID_SK FROM ORDER_DDS.dbo.FactOrders WHERE OrderID_NK = 10248 AND ProductID_NK = 1")

    cur = db.cursor()
    cur.execute("UPDATE ORDER_DDS.dbo.staging_raw_Customers SET City = 'Hamburg' WHERE CustomerID = 'ALFKI'")
    cur.execute("UPDATE ORDER_DDS.dbo.staging_raw_Products SET UnitPrice = 20.00 WHERE ProductID = 1")
    run_all_dims(modules, task_conn, execution_id)
    fact, _ = run_facts(modules, task_conn, execution_id)

    assert fact["rows_updated"] == 0
    assert scalar(db, "SELECT DISTINCT CustomerID_SK FROM ORDER_DDS.dbo.FactOrders WHERE OrderID_NK = 10248") == old_customer
    assert scalar(db, "SELECT ProductID_SK FROM ORDER_DDS.dbo.FactOrders WHERE OrderID_NK = 10248 AND ProductID_NK = 1") == old_product
    # the dimension itself does have a new current version
    assert scalar(db, "SELECT CustomerID_SK FROM ORDER_DDS.dbo.DimCustomers WHERE CustomerID_NK = 'ALFKI' AND IsCurrent = 1") != old_customer


def test_fact_customer_key_follows_a_corrected_order(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)

    db.cursor().execute("UPDATE ORDER_DDS.dbo.staging_raw_Orders SET CustomerID = 'ANATR' WHERE OrderID = 10248")
    fact, _ = run_facts(modules, task_conn, execution_id)

    assert fact["rows_updated"] == 2
    anatr = scalar(db, "SELECT CustomerID_SK FROM ORDER_DDS.dbo.DimCustomers WHERE CustomerID_NK = 'ANATR' AND IsCurrent = 1")
    assert [tuple(r) for r in rows(db, "SELECT DISTINCT CustomerID_SK FROM ORDER_DDS.dbo.FactOrders WHERE OrderID_NK = 10248")] == [(anatr,)]


def test_fact_error_removed_when_line_leaves_the_source(modules, db, task_conn, execution_id):
    seed_base(db)
    db.cursor().execute("""
        INSERT INTO ORDER_DDS.dbo.staging_raw_OrderDetails (OrderID, ProductID, UnitPrice, Quantity, Discount)
        VALUES (10248, 99, 5.00, 1, 0)""")
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.fact_error") == 1

    db.cursor().execute("DELETE FROM ORDER_DDS.dbo.staging_raw_OrderDetails WHERE ProductID = 99")
    _, err = run_facts(modules, task_conn, execution_id, "1997-02-01", "1997-12-31")   # window excludes it
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.fact_error") == 1             # out of window: kept
    _, err = run_facts(modules, task_conn, execution_id)
    assert err["rows_deleted"] == 1
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.fact_error") == 0


def test_lines_of_a_missing_order_name_the_reason(modules, db, task_conn, execution_id):
    seed_base(db)
    db.cursor().execute("DELETE FROM ORDER_DDS.dbo.staging_raw_Orders WHERE OrderID = 10249")
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    reasons = {r.error_reason for r in rows(db, "SELECT error_reason FROM ORDER_DDS.dbo.fact_error")}
    assert reasons == {"OrderID 10249 not in staging_raw_Orders (missing or quarantined); "}


def test_only_one_pipeline_run_at_a_time(modules, db):
    utils, config, tasks = modules["utils"], modules["config"], modules["tasks"]
    first = utils.get_connection(str(config.SQL_SERVER_CONFIG), config.DB_SECTION)
    second = utils.get_connection(str(config.SQL_SERVER_CONFIG), config.DB_SECTION)
    try:
        tasks.start_pipeline_run(first, utils.generate_uuid(), *WINDOW_ALL)
        with pytest.raises(RuntimeError, match="in progress"):
            tasks.start_pipeline_run(second, utils.generate_uuid(), *WINDOW_ALL)
        # Leave the audit row RUNNING to simulate abandonment. The first session
        # stays open to prove the next run does not depend on pool eviction.
        tasks.release_pipeline_lock(first)
        tasks.start_pipeline_run(second, utils.generate_uuid(), *WINDOW_ALL)
        statuses = sorted(r.status for r in rows(db, "SELECT status FROM ORDER_DDS.audit.pipeline_runs"))
        assert statuses == ["FAILED", "RUNNING"]   # the abandoned run was closed as FAILED
    finally:
        tasks.release_pipeline_lock(first)
        tasks.release_pipeline_lock(second)
        first.close()
        second.close()


def test_flow_releases_lock_when_registration_fails(modules, db, monkeypatch):
    # Reserve a different physical session before the flow closes its own.
    tasks, utils, config = modules["tasks"], modules["utils"], modules["config"]
    first = utils.get_connection(config.SQL_SERVER_CONFIG, config.DB_SECTION)
    second = utils.get_connection(config.SQL_SERVER_CONFIG, config.DB_SECTION)
    try:
        pipeline = modules["flow"].DimensionalDataFlow()
        tasks.start_pipeline_run(first, pipeline.execution_id, *WINDOW_ALL)
        tasks.release_pipeline_lock(first)
        # Reuse the UUID to provoke a real registration PK violation after sp_getapplock.
        monkeypatch.setattr(utils, "get_connection", lambda *args: first)
        result = pipeline.exec(*WINDOW_ALL)
        assert not result["success"] and not result["tasks"]
        tasks.start_pipeline_run(second, utils.generate_uuid(), *WINDOW_ALL)
    finally:
        tasks.release_pipeline_lock(second)
        second.close()


def test_fact_rerun_is_idempotent(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    fact, err = run_facts(modules, task_conn, execution_id)
    assert fact["rows_inserted"] == fact["rows_updated"] == fact["rows_deleted"] == 0
    assert err["rows_inserted"] == err["rows_updated"] == 0
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.FactOrders") == 4


# --------------------------------------------------------------------------- #
# Validation (Pydantic) against the database
# --------------------------------------------------------------------------- #
def test_validation_quarantines_bad_row(modules, db, task_conn, execution_id):
    tasks = modules["tasks"]
    assert tasks.task_load_staging(task_conn, execution_id, LOGGER)["success"]
    db.cursor().execute("""
        INSERT INTO ORDER_DDS.dbo.staging_raw_OrderDetails (OrderID, ProductID, UnitPrice, Quantity, Discount)
        VALUES (10248, 77, 10.00, 1, 1.5)""")
    bad_id = scalar(db, "SELECT MAX(staging_raw_id_sk) FROM ORDER_DDS.dbo.staging_raw_OrderDetails")

    result = tasks.task_validate_staging(task_conn, execution_id, LOGGER)

    assert result["success"], result
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.staging_raw_OrderDetails WHERE staging_raw_id_sk = ?", bad_id) == 0
    errors = rows(db, """
        SELECT field_name, severity FROM ORDER_DDS.audit.validation_errors
        WHERE execution_id = ? AND staging_table = 'staging_raw_OrderDetails' AND staging_raw_id_sk = ?""",
                  execution_id, bad_id)
    assert ("Discount", "CRITICAL") in [(e.field_name, e.severity) for e in errors]
    assert scalar(db, """
        SELECT SUM(rows_quarantined) FROM ORDER_DDS.audit.task_logs
        WHERE execution_id = ? AND task_name = 'validate_staging'""", execution_id) >= 1



def test_validation_quarantines_customer_id_differing_only_by_case(modules, db, task_conn, execution_id):
    from pipeline_dimensional_data import validators
    seed_base(db)
    db.cursor().execute("""
        INSERT INTO ORDER_DDS.dbo.staging_raw_Customers (CustomerID, CompanyName) VALUES ('alfki', 'Lower-case copy')""")
    # 1 bad row out of 3 is above the 5 % halt threshold, so validate with a higher one
    result = validators.validate_staging(task_conn, execution_id, LOGGER, halt_threshold=0.5)

    assert result["success"], result
    assert result["tables"]["staging_raw_Customers"]["rows_quarantined"] == 1
    run_dim(modules, task_conn, execution_id, "update_dim_customers")
    assert [tuple(r) for r in rows(db, "SELECT CustomerID_NK FROM ORDER_DDS.dbo.DimCustomers ORDER BY CustomerID_NK")] == [("ALFKI",), ("ANATR",)]

def test_validation_halts_when_too_many_bad_rows(modules, db, task_conn, execution_id):
    seed_base(db)
    # 1 bad line out of 5 = 20% critical > 5% threshold -> halt, nothing deleted
    db.cursor().execute("""
        INSERT INTO ORDER_DDS.dbo.staging_raw_OrderDetails (OrderID, ProductID, UnitPrice, Quantity, Discount)
        VALUES (10249, 3, -5.00, 0, 0)""")
    result = modules["tasks"].task_validate_staging(task_conn, execution_id, LOGGER)
    assert result["success"] is False
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.staging_raw_OrderDetails") == 5


# --------------------------------------------------------------------------- #
# Full flow: audit tables and idempotency on the real source file
# --------------------------------------------------------------------------- #
EXPECTED_TASKS = {
    "load_staging", "validate_staging",
    "update_dim_region", "update_dim_territories", "update_dim_categories", "update_dim_suppliers",
    "update_dim_products", "update_dim_customers", "update_dim_employees", "update_dim_shippers",
    "update_fact", "update_fact_error",
}


def test_full_flow_writes_audit_entries(modules, db):
    flow = modules["flow"].DimensionalDataFlow()
    result = flow.exec(*WINDOW_ALL)

    assert result["success"], result
    run = rows(db, "SELECT status, start_date_param, end_date_param, ended_at FROM ORDER_DDS.audit.pipeline_runs WHERE execution_id = ?",
               flow.execution_id)
    assert len(run) == 1
    assert run[0].status == "SUCCESS" and run[0].ended_at is not None
    assert str(run[0].start_date_param) == WINDOW_ALL[0]

    logged = rows(db, "SELECT DISTINCT task_name FROM ORDER_DDS.audit.task_logs WHERE execution_id = ?", flow.execution_id)
    assert EXPECTED_TASKS <= {r.task_name for r in logged}
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.audit.task_logs WHERE execution_id = ? AND status <> 'SUCCESS'",
                  flow.execution_id) == 0

    # Reconcile the workbook totals and the order-level dashboard measures.
    assert scalar(db, "SELECT COUNT(*) FROM audit.task_logs WHERE execution_id=?", flow.execution_id) == 30
    assert scalar(db, "SELECT COUNT(*) FROM audit.validation_errors") == 0
    totals = rows(db, """
        SELECT COUNT(*), COUNT(DISTINCT OrderID_NK), SUM(Quantity), SUM(SalesAmount),
               COUNT(DISTINCT CASE WHEN ShippedDate <= RequiredDate THEN OrderID_NK END),
               COUNT(DISTINCT CASE WHEN ShippedDate > RequiredDate THEN OrderID_NK END),
               COUNT(DISTINCT CASE WHEN ShippedDate IS NULL THEN OrderID_NK END)
        FROM dbo.FactOrders""")
    assert tuple(totals[0]) == (2155, 830, 51317, Decimal("1265793.0395"), 772, 37, 21)
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.fact_error") == 0
    assert scalar(db, "SELECT COUNT(*) FROM ORDER_DDS.dbo.DimTerritories WHERE TerritoryID_NK = '01581'") == 1


def test_full_flow_rerun_is_idempotent(modules, db):
    flow_module = modules["flow"]
    first = flow_module.DimensionalDataFlow()
    assert first.exec(*WINDOW_ALL)["success"]
    counts_before = {t: scalar(db, f"SELECT COUNT(*) FROM ORDER_DDS.dbo.{t}")
                     for t in ["FactOrders", "fact_error", "DimCustomers", "DimProducts", "DimSuppliers_History"]}

    second = flow_module.DimensionalDataFlow()
    assert second.exec(*WINDOW_ALL)["success"]
    counts_after = {t: scalar(db, f"SELECT COUNT(*) FROM ORDER_DDS.dbo.{t}") for t in counts_before}

    assert counts_after == counts_before
    assert first.execution_id != second.execution_id
    changes = scalar(db, """
        SELECT SUM(rows_inserted + rows_updated + rows_deleted) FROM ORDER_DDS.audit.task_logs
        WHERE execution_id = ? AND task_name LIKE 'update_%'""", second.execution_id)
    assert changes == 0

# --------------------------------------------------------------------------- #
# Corrections, quarantine, history and transaction boundaries
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("stage", ["load_staging", "validate_staging"])
def test_staging_and_all_audit_rows_are_atomic(modules, db, task_conn, execution_id, stage, monkeypatch):
    seed_base(db)
    cur = db.cursor()
    cur.execute("UPDATE dbo.staging_raw_OrderDetails SET Quantity = -1 WHERE staging_raw_id_sk = 1")
    monkeypatch.setattr(modules["config"], "VALIDATION_HALT_THRESHOLD", 0.3)
    # Fail a real SQL insert after several successful per-table audit inserts.
    cur.execute(f"""ALTER TABLE audit.task_logs ADD CONSTRAINT reject_one_audit_row
                    CHECK (task_name <> '{stage}' OR target_table <> 'staging_raw_Products'
                           OR status <> 'SUCCESS')""")
    try:
        result = getattr(modules["tasks"], "task_" + stage)(task_conn, execution_id, LOGGER)
        assert not result["success"] and "audit.task_logs" in result["error"]
        assert scalar(db, "SELECT COUNT(*) FROM dbo.staging_raw_OrderDetails") == 4
        assert scalar(db, "SELECT Quantity FROM dbo.staging_raw_OrderDetails WHERE staging_raw_id_sk = 1") == -1
        assert scalar(db, "SELECT COUNT(*) FROM audit.validation_errors") == 0
        assert scalar(db, "SELECT COUNT(*) FROM audit.source_rows") == 0
        assert [r.status for r in rows(db, "SELECT status FROM audit.task_logs")] == ["FAILED"]
    finally:
        cur.execute("ALTER TABLE audit.task_logs DROP CONSTRAINT reject_one_audit_row")


def test_threshold_halt_commits_diagnostics_without_removing_rows(modules, db, task_conn, execution_id):
    seed_base(db)
    db.cursor().execute("UPDATE dbo.staging_raw_OrderDetails SET Quantity=0 WHERE staging_raw_id_sk=1")
    result = modules["tasks"].task_validate_staging(task_conn, execution_id, LOGGER)
    assert not result["success"] and "halted" in result["error"]
    assert scalar(db, "SELECT COUNT(*) FROM dbo.staging_raw_OrderDetails") == 4
    assert scalar(db, "SELECT COUNT(*) FROM audit.validation_errors WHERE severity='CRITICAL'") == 1
    assert scalar(db, "SELECT COUNT(*) FROM audit.task_logs") == 10
    assert scalar(db, "SELECT COUNT(*) FROM audit.task_logs WHERE status='FAILED'") == 1


def test_corrected_product_replaces_only_the_superseded_line(modules, db, task_conn, execution_id):
    seed_base(db)
    cur = db.cursor()
    cur.execute("""INSERT INTO dbo.staging_raw_Products (ProductID,ProductName,SupplierID,CategoryID,
                   QuantityPerUnit,UnitPrice,UnitsInStock,UnitsOnOrder,ReorderLevel,Discontinued)
                   VALUES (3,'Replacement',1,1,'Box',18,1,0,0,0)""")
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    total = scalar(db, "SELECT SUM(SalesAmount) FROM dbo.FactOrders")
    # A dimension change must not split the replacement across two customer versions.
    old_customer = scalar(db, "SELECT TOP 1 CustomerID_SK FROM dbo.FactOrders WHERE OrderID_NK=10248")
    cur.execute("UPDATE dbo.staging_raw_Customers SET City='Hamburg' WHERE CustomerID='ALFKI'")
    run_dim(modules, task_conn, execution_id, "update_dim_customers")
    cur.execute("UPDATE dbo.staging_raw_OrderDetails SET ProductID=3 WHERE ProductID=1")
    fact, _ = run_facts(modules, task_conn, execution_id, "1997-01-10", "1997-01-10")
    assert (fact["rows_inserted"], fact["rows_deleted"]) == (1, 1)
    assert scalar(db, "SELECT COUNT(*) FROM dbo.FactOrders WHERE OrderID_NK=10248 AND CustomerID_SK=?",
                  old_customer) == 2
    assert scalar(db, "SELECT SUM(SalesAmount) FROM dbo.FactOrders") == total
    assert [tuple(r) for r in rows(db, """SELECT OrderID_NK, ProductID_NK FROM dbo.FactOrders
                       ORDER BY OrderID_NK, ProductID_NK""")] == [(10248, 2), (10248, 3), (10249, 1), (10249, 2)]
    fact, _ = run_facts(modules, task_conn, execution_id, "1997-01-10", "1997-01-10")
    assert fact["rows_inserted"] == fact["rows_updated"] == fact["rows_deleted"] == 0
    cur.execute("DELETE FROM dbo.staging_raw_OrderDetails WHERE OrderID=10248")
    cur.execute("DELETE FROM dbo.staging_raw_Orders WHERE OrderID=10249")
    run_facts(modules, task_conn, execution_id)
    assert scalar(db, "SELECT COUNT(*) FROM dbo.FactOrders") == 4


def test_rejected_correction_keeps_good_facts_until_fixed(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    cur = db.cursor()
    cur.execute("UPDATE dbo.staging_raw_Orders SET CustomerID='ZZZZZ', Freight=99 WHERE OrderID=10248")
    for _ in range(2):
        run_facts(modules, task_conn, execution_id)
        assert scalar(db, "SELECT COUNT(*) FROM dbo.FactOrders WHERE OrderID_NK=10248 AND Freight=32.38") == 2
        assert scalar(db, """SELECT COUNT(*) FROM dbo.fact_error WHERE OrderID_NK=10248 AND Freight=99
                             AND CustomerID_NK='ZZZZZ' AND error_reason LIKE '%CustomerID%'""") == 2
    cur.execute("UPDATE dbo.staging_raw_Orders SET CustomerID='ALFKI' WHERE OrderID=10248")
    run_facts(modules, task_conn, execution_id, "1997-03-01", "1997-03-31")
    assert scalar(db, "SELECT COUNT(*) FROM dbo.fact_error") == 2
    run_facts(modules, task_conn, execution_id)
    assert scalar(db, "SELECT COUNT(*) FROM dbo.fact_error") == 0
    assert scalar(db, "SELECT COUNT(*) FROM dbo.FactOrders WHERE Freight=99") == 2


def test_quarantined_detail_defers_changes_to_the_whole_order(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    cur = db.cursor()
    cur.execute("UPDATE dbo.staging_raw_Orders SET CustomerID='ANATR', ShippedDate=NULL WHERE OrderID=10248")
    cur.execute("UPDATE dbo.staging_raw_OrderDetails SET Quantity=-1 WHERE staging_raw_id_sk=1")
    checked = modules["tasks"].validators.validate_staging(task_conn, execution_id, halt_threshold=0.3)
    assert checked["success"]
    run_facts(modules, task_conn, execution_id)
    assert scalar(db, """SELECT COUNT(*) FROM dbo.FactOrders F JOIN dbo.DimCustomers C
                         ON C.CustomerID_SK=F.CustomerID_SK WHERE F.OrderID_NK=10248
                         AND F.ShippedDate IS NOT NULL AND C.CustomerID_NK='ALFKI'""") == 2
    assert scalar(db, "SELECT COUNT(*) FROM dbo.fact_error WHERE error_reason LIKE '%deferred%'") == 1
    cur.execute("""INSERT INTO dbo.staging_raw_OrderDetails (OrderID,ProductID,UnitPrice,Quantity,Discount)
                   VALUES (10248,1,18,12,0)""")
    run_facts(modules, task_conn, execution_id)
    assert scalar(db, "SELECT COUNT(*) FROM dbo.FactOrders WHERE OrderID_NK=10248 AND ShippedDate IS NULL") == 2
    assert scalar(db, "SELECT COUNT(*) FROM dbo.fact_error") == 0


def test_quarantined_header_respects_its_original_date(modules, db, task_conn, execution_id):
    seed_base(db)
    db.cursor().execute("UPDATE dbo.staging_raw_Orders SET CustomerID=NULL WHERE OrderID=10248")
    checked = modules["tasks"].validators.validate_staging(task_conn, execution_id, halt_threshold=0.5)
    assert checked["success"]
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id, "2025-01-01", "2025-01-31")
    assert scalar(db, "SELECT COUNT(*) FROM dbo.fact_error") == 0
    run_facts(modules, task_conn, execution_id, "1997-01-10", "1997-01-10")
    assert scalar(db, """SELECT COUNT(*) FROM dbo.fact_error WHERE OrderDate='1997-01-10'
                          AND error_reason LIKE '%Quarantined%CustomerID%'""") == 2


def test_deleted_members_resolve_historical_sales_only(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id)
    cur = db.cursor()
    cur.execute("DELETE FROM dbo.staging_raw_Employees WHERE EmployeeID=1")
    cur.execute("DELETE FROM dbo.staging_raw_Territories WHERE TerritoryID='01581'")
    run_all_dims(modules, task_conn, execution_id)
    run_facts(modules, task_conn, execution_id, "1997-03-05", "1997-03-05")
    assert scalar(db, "SELECT COUNT(*) FROM dbo.DimEmployees WHERE EmployeeID_NK=1") == 0
    assert scalar(db, "SELECT COUNT(*) FROM dbo.DimTerritories WHERE TerritoryID_NK='01581'") == 0
    assert scalar(db, """SELECT COUNT(*) FROM dbo.FactOrders F
                         JOIN dbo.DimEmployees_All E ON F.EmployeeID_SK=E.EmployeeID_SK
                         JOIN dbo.DimTerritories_All T ON F.TerritoryID_SK=T.TerritoryID_SK
                         WHERE E.is_deleted=1 AND T.is_deleted=1 AND E.LastName='Davolio'
                           AND T.TerritoryID_NK='01581'""") == 2
    assert scalar(db, "SELECT COUNT(*) FROM dbo.fact_error") == 0
    run_facts(modules, task_conn, execution_id)
    assert scalar(db, "SELECT COUNT(*) FROM dbo.fact_error WHERE error_reason LIKE '%EmployeeID%TerritoryID%'") == 2


def test_unknown_quarantined_key_protects_existing_territory(modules, db, task_conn, execution_id):
    seed_base(db)
    run_all_dims(modules, task_conn, execution_id)
    db.cursor().execute("UPDATE dbo.staging_raw_Territories SET TerritoryID=NULL WHERE TerritoryID='01581'")
    result = modules["tasks"].validators.validate_staging(task_conn, execution_id, halt_threshold=0.5)
    assert result["success"]
    assert run_dim(modules, task_conn, execution_id, "update_dim_territories")["rows_deleted"] == 0
    assert scalar(db, "SELECT COUNT(*) FROM dbo.DimTerritories WHERE TerritoryID_NK='01581'") == 1

def test_reordered_workbook_preserves_lineage_without_false_versions(modules, db, monkeypatch):
    config = modules["config"]
    loader = modules["tasks"].staging_loader
    pipeline = modules["flow"].DimensionalDataFlow
    first = pipeline()
    assert first.exec(*WINDOW_ALL)["success"]
    original = scalar(db, "SELECT staging_raw_id_sk FROM dbo.FactOrders WHERE OrderID_NK=10248 AND ProductID_NK=11")
    sheets = loader.pd.read_excel(config.RAW_DATA_FILE, sheet_name=None, dtype=loader._TEXT_COLUMNS)
    details = sheets["OrderDetails"]
    details.loc[(details.OrderID == 10248) & (details.ProductID == 11), "Quantity"] = 13
    reversed_sheets = {k: df.iloc[::-1].reset_index(drop=True) for k, df in sheets.items()}
    monkeypatch.setattr(loader.pd, "read_excel", lambda *args, **kwargs: reversed_sheets)
    second = pipeline()
    assert second.exec(*WINDOW_ALL)["success"]
    assert scalar(db, "SELECT COUNT(*) FROM audit.source_rows WHERE execution_id=?", second.execution_id) == 3259
    assert scalar(db, """SELECT COUNT(*) FROM audit.source_rows R JOIN dbo.Dim_SOR S ON S.SOR_SK=R.SOR_SK
                         WHERE S.staging_raw_table_name='staging_raw_OrderDetails' AND R.execution_id=?
                         AND R.staging_raw_id_sk=? AND R.record_key='OrderID=10248|ProductID=11'""",
                  first.execution_id, original) == 1
    assert scalar(db, """SELECT COUNT(*) FROM dbo.FactOrders F JOIN dbo.staging_raw_OrderDetails D
                         ON F.staging_raw_id_sk=D.staging_raw_id_sk AND F.OrderID_NK=D.OrderID
                         AND F.ProductID_NK=D.ProductID AND F.Quantity=D.Quantity""") == 2155
    assert scalar(db, """SELECT Quantity FROM dbo.FactOrders WHERE OrderID_NK=10248 AND ProductID_NK=11
                         AND execution_id=?""", second.execution_id) == 13
    for dim in config.DIMENSIONS:
        table, stage = dim["table"], dim["staging_table"]
        key, = modules["tasks"].validators.PRIMARY_KEYS[stage]
        assert scalar(db, f"""SELECT COUNT(*) FROM dbo.{table} D JOIN dbo.{stage} S
                             ON D.{key}_NK=S.{key} AND D.staging_raw_id_nk=S.staging_raw_id_sk
                             JOIN audit.source_rows R ON R.execution_id=D.source_execution_id
                             AND R.SOR_SK=D.SOR_SK AND R.staging_raw_id_sk=D.staging_raw_id_nk
                             AND R.record_key=CONCAT('{key}=', S.{key})""") == len(sheets[stage.removeprefix("staging_raw_")])
    assert scalar(db, "SELECT COUNT(*) FROM dbo.DimCustomers WHERE IsCurrent=0") == 0
    assert scalar(db, "SELECT COUNT(*) FROM dbo.DimProducts WHERE IsCurrent=0") == 0
    assert scalar(db, "SELECT COUNT(*) FROM dbo.DimSuppliers_History") == 0
    assert scalar(db, "SELECT COUNT(*) FROM dbo.DimTerritories WHERE TerritoryDescription_Prior IS NOT NULL") == 0
