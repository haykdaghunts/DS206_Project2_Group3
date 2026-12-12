"""Paths, table names, and task order for the Group 3 dimensional pipeline."""

from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUERIES_DIR = PROJECT_ROOT / "pipeline_dimensional_data" / "queries"
SQL_SERVER_CONFIG = PROJECT_ROOT / "sql_server_config.cfg"
RAW_DATA_FILE = PROJECT_ROOT / "raw_data_source.xlsx"

DB_SECTION = "ORDER_DDS"
DATABASE_NAME = "ORDER_DDS"
SCHEMA_NAME = "dbo"
SOR_TABLE = "Dim_SOR"
FACT_TABLE = "FactOrders"
FACT_ERROR_TABLE = "fact_error"
VALIDATION_HALT_THRESHOLD = 0.05  # Halt when more than 5% of a table's rows are critical.

STAGING_TABLES = {
    "Categories": "staging_raw_Categories",
    "Customers": "staging_raw_Customers",
    "Employees": "staging_raw_Employees",
    "OrderDetails": "staging_raw_OrderDetails",
    "Orders": "staging_raw_Orders",
    "Products": "staging_raw_Products",
    "Region": "staging_raw_Region",
    "Shippers": "staging_raw_Shippers",
    "Suppliers": "staging_raw_Suppliers",
    "Territories": "staging_raw_Territories",
}

DIMENSIONS = [
    {
        "task_name": "update_dim_region",
        "query": "update_dim_region",
        "table": "DimRegion",
        "staging_table": STAGING_TABLES["Region"],
    },
    {
        "task_name": "update_dim_territories",
        "query": "update_dim_territories",
        "table": "DimTerritories",
        "staging_table": STAGING_TABLES["Territories"],
    },
    {
        "task_name": "update_dim_categories",
        "query": "update_dim_categories",
        "table": "DimCategories",
        "staging_table": STAGING_TABLES["Categories"],
    },
    {
        "task_name": "update_dim_suppliers",
        "query": "update_dim_suppliers",
        "table": "DimSuppliers",
        "staging_table": STAGING_TABLES["Suppliers"],
        "history_table": "DimSuppliers_History",
    },
    {
        "task_name": "update_dim_products",
        "query": "update_dim_products",
        "table": "DimProducts",
        "staging_table": STAGING_TABLES["Products"],
    },
    {
        "task_name": "update_dim_customers",
        "query": "update_dim_customers",
        "table": "DimCustomers",
        "staging_table": STAGING_TABLES["Customers"],
    },
    {
        "task_name": "update_dim_employees",
        "query": "update_dim_employees",
        "table": "DimEmployees",
        "staging_table": STAGING_TABLES["Employees"],
    },
    {
        "task_name": "update_dim_shippers",
        "query": "update_dim_shippers",
        "table": "DimShippers",
        "staging_table": STAGING_TABLES["Shippers"],
    },
]
