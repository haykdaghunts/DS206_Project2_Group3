# DS206_Project2_Group3

DS 206 Group Project #2: an ETL pipeline that builds and populates the **ORDER_DDS** dimensional data store (star schema) from `raw_data_source.xlsx`.

The pipeline runs on **SQL Server in Docker**. It validates the staging data with **Pydantic**, records every run and task in an **audit schema**, writes structured logs, and has a **pytest** suite of unit and integration tests.

```bash
python main.py --start_date=1996-07-01 --end_date=1998-12-31
```

---

## Table of contents
1. [Architecture](#1-architecture)
2. [Dimensional model (Group 3)](#2-dimensional-model-group-3)
3. [Setup](#3-setup)
4. [Configuration](#4-configuration)
5. [Running the pipeline (CLI)](#5-running-the-pipeline-cli)
6. [Data quality rules (Pydantic)](#6-data-quality-rules-pydantic)
7. [Audit schema and example queries](#7-audit-schema-and-example-queries)
8. [Logging](#8-logging)
9. [Testing](#9-testing)
10. [Design decisions](#10-design-decisions)
11. [Repository layout](#11-repository-layout)
12. [Power BI dashboard (extra credit)](#12-power-bi-dashboard-extra-credit)
13. [Team](#13-team)

---

## 1. Architecture

```
raw_data_source.xlsx (10 sheets)
        │  load_staging      : TRUNCATE + INSERT, one transaction
        ▼
ORDER_DDS.dbo.staging_raw_*  (10 tables, staging_raw_id_sk IDENTITY)
        │  validate_staging  : Pydantic models; bad rows → audit.validation_errors and removed from staging
        ▼
update_dim_*.sql             : 8 parametrized MERGE scripts (SCD1 / SCD1+delete / SCD2 / SCD3+delete / SCD4)
        ▼
update_fact.sql              : MERGE into FactOrders for [start_date, end_date]
update_fact_error.sql        : order lines whose natural keys do not resolve → fact_error
        ▼
ORDER_DDS.dbo.FactOrders  /  ORDER_DDS.dbo.fact_error

audit.pipeline_runs  ← one row per run (execution_id)
audit.task_logs      ← one row per task (rows read / inserted / updated / deleted / quarantined)
logs/logs_dimensional_data_pipeline.txt ← every log line tagged with execution_id
```

The pipeline is orchestrated by `DimensionalDataFlow.exec(start_date, end_date)` (`pipeline_dimensional_data/flow.py`). It runs the tasks in this order:

| # | Task | Reads | Writes |
|---|---|---|---|
| 1 | `load_staging` | raw_data_source.xlsx | staging_raw_* |
| 2 | `validate_staging` | staging_raw_* | audit.validation_errors (quarantine) |
| 3 | `update_dim_region` | staging_raw_Region | DimRegion |
| 4 | `update_dim_territories` | staging_raw_Territories | DimTerritories |
| 5 | `update_dim_categories` | staging_raw_Categories | DimCategories |
| 6 | `update_dim_suppliers` | staging_raw_Suppliers | DimSuppliers, DimSuppliers_History |
| 7 | `update_dim_products` | staging_raw_Products | DimProducts |
| 8 | `update_dim_customers` | staging_raw_Customers | DimCustomers |
| 9 | `update_dim_employees` | staging_raw_Employees | DimEmployees |
| 10 | `update_dim_shippers` | staging_raw_Shippers | DimShippers |
| 11 | `update_fact` | staging_raw_Orders + OrderDetails + dimensions | FactOrders |
| 12 | `update_fact_error` | staging_raw_Orders + OrderDetails + dimensions | fact_error |

Every task returns `{'success': True/False, ...}`. If a task fails, its transaction is rolled back, every task after it is logged as `SKIPPED`, and the run is marked `FAILED`.

---

## 2. Dimensional model (Group 3)

| Table | Type | How changes are handled |
|---|---|---|
| `DimCategories` | SCD1 with delete | Attributes are overwritten in place; rows removed from the source are deleted |
| `DimCustomers` | SCD2 | A change closes the current row (`ValidTo`, `IsCurrent = 0`) and inserts a new version with the same `CustomerID_Durable_SK` |
| `DimEmployees` | SCD1 with delete | Overwrite in place; deleted from the source → deleted |
| `DimProducts` | SCD2 | Same as DimCustomers (`ProductID_Durable_SK`) |
| `DimRegion` | SCD1 | Overwrite in place |
| `DimShippers` | SCD1 | Overwrite in place |
| `DimSuppliers` | SCD4 | `DimSuppliers` holds only the current version; the previous version (or a deleted row) is moved to `DimSuppliers_History` with `ValidFrom`/`ValidTo`/`ChangeType` |
| `DimTerritories` | SCD3 with delete | `TerritoryDescription` is tracked as `_Current` and `_Prior` (+ `_ChangedAt`); deleted from the source → deleted |
| `FactOrders` | Snapshot | One row per order and product. Reconciles corrected lines within the requested order dates. Keeps the last good snapshot when a correction cannot be applied safely. |
| `fact_error` | — | Order lines in the window whose order, customer, product, employee, shipper or territory key does not resolve, with an `error_reason`. One row per order line (`OrderID_NK`, `ProductID_NK`) |
| `Dim_SOR` | — | System of record: one row per staging raw table (`SOR_SK`, `staging_raw_table_name`) |

Common columns:
- Each dimension has a sequence-generated surrogate key, its natural key, `SOR_SK`, `staging_raw_id_nk` and `source_execution_id`. The last three identify the row in `audit.source_rows`.
- `FactOrders` uses `SOR_SK`, `staging_raw_id_sk` and `execution_id` to identify the source of its last change. `fact_error` uses `staging_raw_id` for the row number.

The DDL lives in `infrastructure_initiation/`:
- `dimensional_db_creation.sql`: the ORDER_DDS database
- `staging_raw_table_creation.sql`: the 10 staging tables
- `dimensional_db_table_creation.sql`: sequences, Dim_SOR, dimensions, fact, fact_error and the audit schema (every dimension, `FactOrders` and `fact_error` take their surrogate key from a `SEQUENCE`)
- Run `ensure_schema.sql` last while connected to `ORDER_DDS`. It checks the base objects and adds the row map, dimension lineage columns, archive tables and views.

---

## 3. Setup

### 3.1 Prerequisites
- **Python 3.11+**
- **Docker Desktop.** On Apple Silicon, enable *Settings → General → Use Rosetta for x86/amd64 emulation*; the SQL Server image is amd64 only.
- **Microsoft ODBC Driver 18 for SQL Server**
  - macOS:
    ```bash
    brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release
    brew update
    HOMEBREW_ACCEPT_EULA=Y brew install msodbcsql18 mssql-tools18
    ```
  - Windows: install the MSI from <https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server>
  - Linux: follow the same page for your distribution.

### 3.2 Start SQL Server (Docker)
```bash
cd docker
cp .env.example .env            # set MSSQL_SA_PASSWORD (and MSSQL_PORT if 1433 is taken)
docker compose up -d
docker compose logs db-init     # should end with: ORDER_DDS initialized successfully.
cd ..
```
- `sqlserver` runs SQL Server 2022 with a healthcheck. Data persists in the `mssql_data` volume.
- For a new database, `db-init` runs the three base scripts and then `ensure_schema.sql`. For an existing database it only runs the checks and additive updates. The CLI runs the same checks under its session lock before touching staging.
- The update adds source tracking and historical employee and territory lookups. On the first full run, existing rows can show metadata updates even when sales are unchanged. Older, already expired versions have no recorded run ID. Missing base tables or sequences cause initialization to stop for review. Back up the database before any manual rebuild.
- Only for a disposable database, `docker compose down -v && docker compose up -d` deletes its data volume and rebuilds from scratch.
- Stop without losing data: `docker compose down`

### 3.3 Python environment
```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
export MSSQL_SA_PASSWORD='Group3_Strong!Pass'   # same value as docker/.env
```

---

## 4. Configuration

`sql_server_config.cfg`:
```ini
[ORDER_DDS]
Driver={ODBC Driver 18 for SQL Server}
Server=localhost,1433
Database=ORDER_DDS
UID=sa
PWD=
Encrypt=yes
TrustServerCertificate=yes
```

The password is never committed. Values can be overridden with environment variables:

| Variable | Overrides | Example |
|---|---|---|
| `MSSQL_SA_PASSWORD` | `PWD` | `Group3_Strong!Pass` |
| `DB_SERVER` | `Server` | `localhost,1434` |
| `DB_USER` | `UID` | `sa` |

An environment variable, when set, takes precedence over the value in the file. A missing file, a missing `[ORDER_DDS]` section, or an empty `Driver`/`Server`/`Database` stops the run with a clear `ValueError`.

For a local Power BI refresh, match the Docker host port, Python server and report source. The Docker default is `1433`. The group report was set up with `localhost,1434`. For that setup, set `MSSQL_PORT=1434` in `docker/.env` and run `$env:DB_SERVER = "localhost,1434"` in PowerShell. If using a different port, select **File → Options and settings → Data source settings → Change Source** in Power BI Desktop and use the matching server with database `ORDER_DDS`. After the full pipeline succeeds, use **Home → Refresh**.

Pipeline settings live in `pipeline_dimensional_data/config.py`: paths, database/schema names, the sheet → staging table map, the dimension order and the validation halt threshold.

---

## 5. Running the pipeline (CLI)

```bash
python main.py --start_date=YYYY-MM-DD --end_date=YYYY-MM-DD
```

| Argument | Required | Meaning |
|---|---|---|
| `--start_date` | yes | First order date (inclusive) loaded into FactOrders / fact_error |
| `--end_date` | yes | Last order date (inclusive); must be ≥ `start_date` |

Examples:
```bash
# full history (source orders run from 1996-07-04 to 1998-05-06)
python main.py --start_date=1996-07-01 --end_date=1998-12-31

# a single year
python main.py --start_date=1997-01-01 --end_date=1997-12-31
```
- Exit code `0` means the run succeeded; `1` means the run failed or the arguments were invalid.
- Staging and dimensions are always fully refreshed. The date window only limits the fact and fact_error loads.
- Re-running with the same arguments is safe (idempotent): it changes nothing.

Console summary of a full run (detailed lines go to the log, see section 8):
```
Pipeline SUCCESS | execution_id=731cf27d-8ec0-41da-8c49-7146237ec273
  load_staging | SUCCESS
  validate_staging | SUCCESS
  update_dim_region | SUCCESS
  update_dim_territories | SUCCESS
  update_dim_categories | SUCCESS
  update_dim_suppliers | SUCCESS
  update_dim_products | SUCCESS
  update_dim_customers | SUCCESS
  update_dim_employees | SUCCESS
  update_dim_shippers | SUCCESS
  update_fact | SUCCESS
  update_fact_error | SUCCESS
```
If a task fails, the remaining tasks are listed as `SKIPPED` and the exit code is `1`. Invalid arguments are rejected before anything runs:
```
$ python main.py --start_date=1998-01-01 --end_date=1997-01-01
main.py: error: --start_date must be on or before --end_date
```

---

## 6. Data quality rules (Pydantic)

`pipeline_dimensional_data/validators.py` validates every staging row right after `load_staging` and before any dimension or fact transformation.

**Severity:**
- **CRITICAL**: the row is written to `audit.validation_errors` (with its JSON payload) and deleted from staging, i.e. quarantined.
- **WARNING**: the issue is logged in `audit.validation_errors` and the row stays.
- **Halt**: if a staging table is empty, or more than **5 %** of its rows are CRITICAL, the validation task fails. Nothing is deleted, and all downstream tasks are skipped.
- **Load halt**: some values cannot be stored in the typed staging tables at all, such as text in a number column or text longer than its column. These stop `load_staging` before Pydantic runs, and staging is rolled back. The error names the sheet, Excel row and column, e.g. `Sheet 'Customers', Excel row 3, column 'CustomerID': value has 13 characters, the staging column allows 10`.

| Entity | Rules |
|---|---|
| All | Primary key not null and correctly typed; no duplicate primary keys. The first *valid* occurrence is kept: an invalid row is quarantined for its own error and does not make a later valid row a duplicate. Text keys are compared like SQL Server does, case-insensitive and ignoring trailing spaces, so `ALFKI` and `alfki` are duplicates |
| References | *(W)* `Products.SupplierID`, `Products.CategoryID`, `Territories.RegionID` and `Employees.ReportsTo` must exist among the valid, deduplicated rows of their staging table. These relationships from Table 2 are not checked by `fact_error`, because no fact row goes through them. Unresolved order keys are routed to `fact_error` instead |
| OrderDetails | `UnitPrice > 0`, `Quantity > 0`, `0 ≤ Discount ≤ 1` |
| Orders | `OrderDate` and `ShippedDate` between 1900-01-01 and today (`ShippedDate` may be NULL = not shipped); `RequiredDate` between 1900-01-01 and one year from today, so open orders are allowed; `Freight ≥ 0`; `TerritoryID` is 5 digits; *(W)* `RequiredDate ≥ OrderDate`; *(W)* `ShippedDate ≥ OrderDate` |
| Products | `UnitPrice > 0`; stock/order/reorder levels ≥ 0 |
| Employees | Birth/hire dates in range; *(W)* `BirthDate < HireDate` |
| Decimal precision | Check for invalid values that rounding to four decimals would hide. These and unparseable values halt the load with a sheet, Excel row and column. Ordinary Excel floating-point noise is rounded. |
| Dates (loader) | A date cell without date formatting arrives as an Excel serial number (e.g. `45000`). The loader converts it to the real date (2023-03-15) instead of reading it as 1970-01-01, and the 1900–today range check then applies |
| Territories | `TerritoryID` is 5 digits; `RegionID > 0` |
| Names | Category, company, product, region and territory names are non-empty |


---

## 7. Audit schema and example queries

| Table | Purpose | Key columns |
|---|---|---|
| `audit.pipeline_runs` | One row per run | `execution_id` (PK, UUID), `start_date_param`, `end_date_param`, `started_at`, `ended_at`, `status` (RUNNING / SUCCESS / FAILED), `error_message` |
| `audit.task_logs` | One row per task (per staging table for load/validate) | `task_log_id` (PK), `execution_id` (FK), `task_name`, `source_table`, `target_table`, `started_at`, `ended_at`, `rows_read`, `rows_inserted`, `rows_updated`, `rows_deleted`, `rows_quarantined`, `status` (RUNNING / SUCCESS / FAILED / SKIPPED), `error_message` |
| `audit.source_rows` | One natural key per input row, including quarantined rows | `execution_id`, `SOR_SK`, `staging_raw_id_sk`, `record_key` |
| `audit.validation_errors` | Field-level validation failures and the quarantine copy of each row | `execution_id`, `staging_table`, `staging_raw_id_sk`, `record_key`, `field_name`, `error_message`, `severity`, `row_payload` (JSON) |

```sql
-- Latest runs with task records, even if older timestamps were local time.
SELECT TOP 10 P.* FROM ORDER_DDS.audit.pipeline_runs P
JOIN (SELECT execution_id, MAX(task_log_id) AS last_task_id
      FROM ORDER_DDS.audit.task_logs GROUP BY execution_id) T ON T.execution_id = P.execution_id
ORDER BY T.last_task_id DESC;

-- what each task did in the latest run
SELECT t.task_name, t.status, t.rows_read, t.rows_inserted, t.rows_updated, t.rows_deleted, t.rows_quarantined,
       DATEDIFF(MILLISECOND, t.started_at, t.ended_at) AS duration_ms
FROM ORDER_DDS.audit.task_logs t
WHERE t.execution_id = (SELECT TOP 1 execution_id FROM ORDER_DDS.audit.task_logs ORDER BY task_log_id DESC)
ORDER BY t.task_log_id;

-- failed runs and why
SELECT execution_id, started_at, error_message FROM ORDER_DDS.audit.pipeline_runs WHERE status = 'FAILED';

-- quarantined / warned rows of a run
SELECT staging_table, staging_raw_id_sk, field_name, severity, error_message
FROM ORDER_DDS.audit.validation_errors WHERE execution_id = '<execution_id>';

-- unresolved or deferred lines, including rejected corrections to existing facts
SELECT OrderID_NK, ProductID_NK, error_reason FROM ORDER_DDS.dbo.fact_error;

-- Historical joins include archived members. This check should return no rows.
SELECT F.OrderID_NK, F.ProductID_NK
FROM ORDER_DDS.dbo.FactOrders F
LEFT JOIN ORDER_DDS.dbo.DimEmployees_All E ON E.EmployeeID_SK = F.EmployeeID_SK
LEFT JOIN ORDER_DDS.dbo.DimTerritories_All T ON T.TerritoryID_SK = F.TerritoryID_SK
WHERE E.EmployeeID_SK IS NULL OR T.TerritoryID_SK IS NULL;

-- Follow a fact back to its row even after the next workbook is reordered.
SELECT F.OrderID_NK, F.ProductID_NK, R.execution_id, R.staging_raw_id_sk, R.record_key
FROM ORDER_DDS.dbo.FactOrders F
JOIN ORDER_DDS.audit.source_rows R ON R.execution_id = F.execution_id
 AND R.SOR_SK = F.SOR_SK AND R.staging_raw_id_sk = F.staging_raw_id_sk
WHERE F.OrderID_NK = 10248;
```

Each task commits its changes and all of its success records together. This includes the ten per-table records for each staging step. A deliberate validation halt commits diagnostics without deleting staging rows. A database failure rolls back the task before a separate failure audit is attempted. Earlier completed tasks stay committed.

New database audit timestamps use UTC. Existing timestamps are left as recorded. Use the execution ID printed by the CLI, or the task log sequence, to identify a run across the upgrade. The text log uses the machine's local clock.

**One run at a time.** A run takes an exclusive SQL Server application lock (`sp_getapplock`, owned by its connection) before it registers itself. A second run started at the same time fails with "Another pipeline run is in progress" and does not touch staging. The flow calls `sp_releaseapplock` before returning the session to the ODBC pool, including on failure. SQL Server also releases the lock when the physical session ends. The next run then marks any run left `RUNNING` as `FAILED` ("Run stopped before it finished").

---

## 8. Logging

`logger.py` writes to the console and to `logs/logs_dimensional_data_pipeline.txt`. Every line carries the run's `execution_id`.

Format: `timestamp | level | execution_id | module | message`. Lines from the committed log, which holds an initial load on a fresh database followed by a rerun with the same arguments:

```
2026-12-15 13:33:25,272 | INFO     | 731cf27d-8ec0-41da-8c49-7146237ec273 | tasks | load_staging OK tables=10 rows=3259
2026-12-15 13:33:25,303 | INFO     | 731cf27d-8ec0-41da-8c49-7146237ec273 | validators | validate staging_raw_Customers: read=91 valid=91 quarantined=0 warnings=0
2026-12-15 13:33:25,323 | INFO     | 731cf27d-8ec0-41da-8c49-7146237ec273 | tasks | validate_staging OK
2026-12-15 13:33:25,704 | INFO     | 731cf27d-8ec0-41da-8c49-7146237ec273 | tasks | update_dim_customers OK {'rows_read': 91, 'rows_inserted': 91, 'rows_updated': 0, 'rows_deleted': 0}
2026-12-15 13:33:25,983 | INFO     | 731cf27d-8ec0-41da-8c49-7146237ec273 | tasks | update_fact OK {'rows_read': 2155, 'rows_inserted': 2155, 'rows_updated': 0, 'rows_deleted': 0}
2026-12-15 13:33:26,085 | INFO     | 731cf27d-8ec0-41da-8c49-7146237ec273 | tasks | update_fact_error OK {'rows_read': 2155, 'rows_inserted': 0, 'rows_updated': 0, 'rows_deleted': 0}
...
2026-12-15 13:33:27,173 | INFO     | e6d3d285-61d6-4cc8-9cd9-118a3d09078f | tasks | update_fact OK {'rows_read': 2155, 'rows_inserted': 0, 'rows_updated': 0, 'rows_deleted': 0}
2026-12-15 13:33:27,246 | INFO     | e6d3d285-61d6-4cc8-9cd9-118a3d09078f | tasks | update_fact_error OK {'rows_read': 2155, 'rows_inserted': 0, 'rows_updated': 0, 'rows_deleted': 0}
```

`update_fact_error` reports every candidate order line it checked as `rows_read` (2,155); `rows_inserted = 0` means none of them was an error.

The second run (different `execution_id`) reloads staging but changes nothing in the dimensions or the fact table, which shows that reruns are idempotent.

---

## 9. Testing

```bash
pytest -m "not integration" -v                  # unit tests: no database needed (pyodbc and file system are mocked)
ALLOW_DB_WIPE=1 pytest -m integration -v        # end-to-end tests: needs `docker compose up -d` and MSSQL_SA_PASSWORD
ALLOW_DB_WIPE=1 pytest -v                       # everything
```

| File | Covers |
|---|---|
| `tests/test_utils.py` | Reading SQL files, config parsing (including empty/missing configs), connection strings, UUIDs, query rendering; `FileNotFoundError` / `pyodbc.Error` paths |
| `tests/test_tasks.py` | Commit on success, rollback on `pyodbc.Error`, audit logging, parameter passing, null parameters |
| `tests/test_validators.py` | Pydantic models accept valid rows and reject bad types, missing keys and out-of-range values; quarantine vs. halt |
| `tests/test_flow.py` | Orchestration gating: downstream tasks are skipped when an upstream task returns `{'success': False}` |
| `tests/test_integration.py` | Against the Docker database: SCD1 overwrite/delete, SCD2 versions, SCD3 current→prior and delete, SCD4 history, fact load and date window, fact_error routing and clean-up, validation quarantine/halt, audit entries, idempotent re-runs, rejected audit writes, order corrections, archived keys, pooled sessions and reordered source rows |

> **Warning:** the integration tests wipe ORDER_DDS (staging, dimensions, facts, audit) before each test. They only run when `ALLOW_DB_WIPE=1` is set, so a plain `pytest` never empties a database that a dashboard is reading. Run `python main.py ...` again afterwards to reload the data. They are also skipped when the database is not reachable.

---

## 10. Design decisions

- **Staging lineage survives reloads.** Reloading staging resets its identity values. The pipeline records each batch's natural keys in `audit.source_rows`. Reordering a workbook updates current row references without creating new SCD2 or SCD4 business versions. Always include the run and source table when tracing a staging row.
- **Snowflaked references use natural keys.** `DimProducts.CategoryID_NK`/`SupplierID_NK`, `DimTerritories.RegionID_NK` and `DimEmployees.ReportsTo_NK` are stored as natural keys, because the referenced dimensions are hard-deleted (SCD1/SCD3 with delete) or versioned (SCD4).
- **No FK constraints from FactOrders to the dimensions.** "With delete" dimensions are hard-deleted, which FK constraints would block. Referential integrity is enforced by the pipeline instead: rows whose keys don't resolve go to `fact_error`.
- **SCD2 lookup uses the current row.** FactOrders points to the dimension row that was current when the fact was loaded (`IsCurrent = 1`). A later SCD2 change does not re-point existing fact rows, so history is preserved. Additional and replacement lines inherit the original customer version for that order. A correction to a different customer uses that customer's current key.
- **Deleted members stay joinable.** Deleting an employee or territory moves its attributes into `DimEmployees_Archive` or `DimTerritories_Archive` in the same transaction. Join historical sales to `DimEmployees_All` and `DimTerritories_All` by surrogate key. The views flag archived rows with `is_deleted`. Current order lookups use the active tables only. The archive cannot recover attributes deleted before this upgrade.
- **fact_error is keyed on the order line.** `fact_error` uses the order and product IDs. An existing good fact can coexist with an error for a rejected correction. The error clears when the attempted line resolves or is removed in scope. Quarantined headers use the original date and reason from this run's validation record. Orphans with no recoverable date are considered on every run.
- **Freight** is an order-level amount and repeats on every order line. Aggregate it per order, not per line.
- **`TerritoryID` is a 5-character string.** It is zero-padded on load (`1581` → `01581`) so it joins to Orders.
- **One transaction per task.** Python commits one task at a time. The loader and validator accept `commit=False` so the calling task can include its audit writes in the transaction.
- **`QUOTED_IDENTIFIER ON`** is required by the filtered SCD2 indexes and the computed `SalesAmount` column. The DDL sets it, and `init_db.sh` runs `sqlcmd -I`.
- **Change detection in the SCD scripts.** Each script compares the staging row with the dimension row using `EXISTS (SELECT src... EXCEPT SELECT dst...)`. This treats NULLs as equal and needs no column-by-column `OR` chain. Text columns are compared with `COLLATE Latin1_General_100_BIN2`, so a case-only correction counts as a change. A rerun with unchanged data therefore updates nothing.
- **Durable keys.** SCD2 dimensions get a new `{X}ID_SK` for each version, while `{X}ID_Durable_SK` stays the same across versions of one entity. SCD4 keeps one current row in `DimSuppliers`; the old values go to `DimSuppliers_History` under the same `SupplierID_SK`.
- **Quarantined rows are not deletions.** A quarantined dimension row protects the corresponding key from deletion. If its key is unusable, deletions for that dimension wait for a reliable snapshot.
- **Fact MERGE and date window.** The current source order date determines the inclusive window. A complete order with at least one valid line replaces superseded product keys and reports the deletion count. A missing header or an order with no remaining details never triggers a blanket delete. A source with omitted valid lines and no validation errors is treated as a correction, so use the full workbook.
- **Shared fact source.** Both fact tasks use `fact_source.sql` to check the same attempted lines. If a rejected detail would leave an old line behind, the pipeline defers changes to its siblings and explains why in `fact_error`. This preserves a consistent customer and shipping state. Valid lines on new orders can load independently.
- **One run at a time.** See section 7: an application lock prevents two runs from loading staging at once, and runs left `RUNNING` by a killed process are closed as `FAILED`.

---

## 11. Repository layout

```
README.md  main.py  utils.py  logger.py  sql_server_config.cfg  requirements.txt  pytest.ini  raw_data_source.xlsx
docker/                     docker-compose.yml  init_db.sh  .env.example
infrastructure_initiation/  dimensional_db_creation.sql  staging_raw_table_creation.sql  dimensional_db_table_creation.sql  ensure_schema.sql
pipeline_dimensional_data/  config.py  flow.py  tasks.py  validators.py  staging_loader.py
pipeline_dimensional_data/queries/
                            update_dim_{categories,customers,employees,products,region,shippers,suppliers,territories}.sql
                            fact_source.sql  update_fact.sql  update_fact_error.sql
logs/                       logs_dimensional_data_pipeline.txt
dashboard/                  group3_dashboard.pbix
tests/                      conftest.py  test_utils.py  test_validators.py  test_tasks.py  test_flow.py  test_integration.py
```

---

## 12. Power BI dashboard (extra credit)

`dashboard/group3_dashboard.pbix` connects to `ORDER_DDS`. Section 4 explains how to point it at your server. Run the pipeline first, then use **Home → Refresh**.

| Page | Content |
|---|---|
| Sales Overview | Monthly net sales with YTD, previous year and YoY % (line), net sales by product category (bar), top 10 customers by net sales (table), net sales card; slicers: date, category; Reset button |
| Shipping Performance | Late orders by order month (line), orders and late-shipment rate by shipping company (column), shipping performance by country (matrix), late-shipment rate card; slicers: date, shipper; Reset button |
| Customer Details | Drill-through target for one customer: monthly sales with MTD/QTD and previous month/quarter (line), products ordered (table), orders and net sales cards; slicers: date, category; Reset and Back buttons |

- **Measures (DAX):** `Net Sales`, `Orders`, `Units Sold`, and others.
- **Date intelligence:** `Sales MTD/QTD/YTD`, `Sales Previous Month/Quarter/Year`, `Sales YoY %`, `Orders MTD/YTD`, built on a `DimDate` date table in the Power BI model.
- **CALCULATE + FILTER:** `Discounted Sales`, `Shipped Orders`, `Unshipped Orders`, `On-Time Orders`, `Late Orders`, plus `Late Shipment Rate`.
- **Interactivity:** custom tooltips on four visuals, and a drill-through from customers to the Customer Details page.

---

## 13. Team

| Member | Contribution |
|---|---|
| [haykdaghunts](https://github.com/haykdaghunts) | Docker setup, DDL (staging, dimensional, audit), integration tests, edge-case fixes, pipeline log, README |
| [RobertSarinyan](https://github.com/RobertSarinyan) | utils, logger, config, DimensionalDataFlow orchestration, CLI, unit tests, ETL reliability fixes (row lineage, archives, order corrections), Power BI dashboard |
| [narvardanyan](https://github.com/narvardanyan) | Excel → staging loader, Pydantic validators, validator tests |
| [StepanTitanyan](https://github.com/StepanTitanyan) | Dimension SCD scripts (SCD1 / SCD1+delete / SCD2 / SCD3+delete / SCD4) |
| [HakobyanShushanna](https://github.com/HakobyanShushanna) | Fact and fact_error scripts, pipeline tasks and audit logging, task tests |
