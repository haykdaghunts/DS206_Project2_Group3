/*
    dimensional_db_table_creation.sql
    Static DDL for the ORDER_DDS dimensional model (Group 3) and the audit schema.

    Group 3 variation:
        DimCategories   SCD1 with delete
        DimCustomers    SCD2
        DimEmployees    SCD1 with delete
        DimProducts     SCD2
        DimRegion       SCD1
        DimShippers     SCD1
        DimSuppliers    SCD4 (DimSuppliers = current, DimSuppliers_History = history)
        DimTerritories  SCD3 with delete (TerritoryDescription: current + prior)
        FactOrders      SNAPSHOT (grain: one order line)

    Conventions:
        {X}ID_SK            surrogate key, filled from a SEQUENCE default
        {X}ID_NK            natural (business) key from the source
        SOR_SK              FK to Dim_SOR (which staging raw table the row came from)
        staging_raw_id_nk   staging_raw_id_sk of the source row in that staging table

    The fact table has no FK constraints to the dimensions on purpose: SCD1/SCD3
    "with delete" dimensions are hard-deleted, which FK constraints would block.
*/
USE ORDER_DDS;
GO
SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;   -- required for filtered/computed-column indexes
GO

/* =========================================================================
   0. Schemas
   ========================================================================= */
IF SCHEMA_ID('audit') IS NULL
    EXEC('CREATE SCHEMA audit');
GO

/* =========================================================================
   1. Drop existing objects (dependency order) so the script is re-runnable
   ========================================================================= */
DROP VIEW IF EXISTS dbo.DimEmployees_All;
DROP VIEW IF EXISTS dbo.DimTerritories_All;
DROP TABLE IF EXISTS dbo.DimEmployees_Archive;
DROP TABLE IF EXISTS dbo.DimTerritories_Archive;
DROP TABLE IF EXISTS audit.source_rows;
DROP TABLE IF EXISTS audit.validation_errors;
DROP TABLE IF EXISTS audit.task_logs;
DROP TABLE IF EXISTS audit.pipeline_runs;

DROP TABLE IF EXISTS dbo.fact_error;
DROP TABLE IF EXISTS dbo.FactOrders;

DROP TABLE IF EXISTS dbo.DimSuppliers_History;
DROP TABLE IF EXISTS dbo.DimSuppliers;
DROP TABLE IF EXISTS dbo.DimCategories;
DROP TABLE IF EXISTS dbo.DimCustomers;
DROP TABLE IF EXISTS dbo.DimEmployees;
DROP TABLE IF EXISTS dbo.DimProducts;
DROP TABLE IF EXISTS dbo.DimRegion;
DROP TABLE IF EXISTS dbo.DimShippers;
DROP TABLE IF EXISTS dbo.DimTerritories;
DROP TABLE IF EXISTS dbo.Dim_SOR;

DROP SEQUENCE IF EXISTS dbo.seq_DimCategories_SK;
DROP SEQUENCE IF EXISTS dbo.seq_DimCustomers_SK;
DROP SEQUENCE IF EXISTS dbo.seq_DimCustomers_Durable;
DROP SEQUENCE IF EXISTS dbo.seq_DimEmployees_SK;
DROP SEQUENCE IF EXISTS dbo.seq_DimProducts_SK;
DROP SEQUENCE IF EXISTS dbo.seq_DimProducts_Durable;
DROP SEQUENCE IF EXISTS dbo.seq_DimRegion_SK;
DROP SEQUENCE IF EXISTS dbo.seq_DimShippers_SK;
DROP SEQUENCE IF EXISTS dbo.seq_DimSuppliers_SK;
DROP SEQUENCE IF EXISTS dbo.seq_DimTerritories_SK;
DROP SEQUENCE IF EXISTS dbo.seq_FactOrders_SK;
DROP SEQUENCE IF EXISTS dbo.seq_fact_error_SK;
GO

/* =========================================================================
   2. Sequences (surrogate keys + SCD2 durable keys)
   ========================================================================= */
CREATE SEQUENCE dbo.seq_DimCategories_SK     AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimCustomers_SK      AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimCustomers_Durable AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimEmployees_SK      AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimProducts_SK       AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimProducts_Durable  AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimRegion_SK         AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimShippers_SK       AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimSuppliers_SK      AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_DimTerritories_SK    AS INT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_FactOrders_SK        AS BIGINT START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE dbo.seq_fact_error_SK        AS BIGINT START WITH 1 INCREMENT BY 1;
GO

/* =========================================================================
   3. Dim_SOR (System Of Record: one row per staging raw table)
   ========================================================================= */
CREATE TABLE dbo.Dim_SOR (
    SOR_SK                  INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    staging_raw_table_name  NVARCHAR(100) NOT NULL UNIQUE,
    source_file             NVARCHAR(200) NOT NULL DEFAULT 'raw_data_source.xlsx'
);

INSERT INTO dbo.Dim_SOR (staging_raw_table_name) VALUES
    ('staging_raw_Categories'),
    ('staging_raw_Customers'),
    ('staging_raw_Employees'),
    ('staging_raw_OrderDetails'),
    ('staging_raw_Orders'),
    ('staging_raw_Products'),
    ('staging_raw_Region'),
    ('staging_raw_Shippers'),
    ('staging_raw_Suppliers'),
    ('staging_raw_Territories');
GO

/* =========================================================================
   4. Dimensions
   ========================================================================= */

-- DimCategories: SCD1 with delete
CREATE TABLE dbo.DimCategories (
    CategoryID_SK       INT NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR dbo.seq_DimCategories_SK),
    CategoryID_NK       INT NOT NULL UNIQUE,
    CategoryName        NVARCHAR(50) NULL,
    Description         NVARCHAR(MAX) NULL,
    SOR_SK              INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk   INT NOT NULL
);

-- DimCustomers: SCD2 (full history as versioned rows)
CREATE TABLE dbo.DimCustomers (
    CustomerID_SK           INT NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR dbo.seq_DimCustomers_SK),
    CustomerID_Durable_SK   INT NOT NULL,
    CustomerID_NK           NVARCHAR(10) NOT NULL,
    CompanyName             NVARCHAR(100) NULL,
    ContactName             NVARCHAR(100) NULL,
    ContactTitle            NVARCHAR(100) NULL,
    Address                 NVARCHAR(200) NULL,
    City                    NVARCHAR(50) NULL,
    Region                  NVARCHAR(50) NULL,
    PostalCode              NVARCHAR(20) NULL,
    Country                 NVARCHAR(50) NULL,
    Phone                   NVARCHAR(30) NULL,
    Fax                     NVARCHAR(30) NULL,
    ValidFrom               DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    ValidTo                 DATETIME2 NULL,
    IsCurrent               BIT NOT NULL DEFAULT 1,
    SOR_SK                  INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk       INT NOT NULL
);
CREATE UNIQUE INDEX UX_DimCustomers_Current ON dbo.DimCustomers (CustomerID_NK) WHERE IsCurrent = 1;
CREATE INDEX IX_DimCustomers_Durable ON dbo.DimCustomers (CustomerID_Durable_SK);

-- DimEmployees: SCD1 with delete
CREATE TABLE dbo.DimEmployees (
    EmployeeID_SK       INT NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR dbo.seq_DimEmployees_SK),
    EmployeeID_NK       INT NOT NULL UNIQUE,
    LastName            NVARCHAR(50) NULL,
    FirstName           NVARCHAR(50) NULL,
    Title               NVARCHAR(100) NULL,
    TitleOfCourtesy     NVARCHAR(30) NULL,
    BirthDate           DATETIME NULL,
    HireDate            DATETIME NULL,
    Address             NVARCHAR(200) NULL,
    City                NVARCHAR(50) NULL,
    Region              NVARCHAR(50) NULL,
    PostalCode          NVARCHAR(20) NULL,
    Country             NVARCHAR(50) NULL,
    HomePhone           NVARCHAR(30) NULL,
    Extension           NVARCHAR(10) NULL,
    Notes               NVARCHAR(MAX) NULL,
    ReportsTo_NK        INT NULL,
    PhotoPath           NVARCHAR(255) NULL,
    SOR_SK              INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk   INT NOT NULL
);

-- DimProducts: SCD2 (full history as versioned rows)
CREATE TABLE dbo.DimProducts (
    ProductID_SK            INT NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR dbo.seq_DimProducts_SK),
    ProductID_Durable_SK    INT NOT NULL,
    ProductID_NK            INT NOT NULL,
    ProductName             NVARCHAR(100) NULL,
    SupplierID_NK           INT NULL,
    CategoryID_NK           INT NULL,
    QuantityPerUnit         NVARCHAR(50) NULL,
    UnitPrice               DECIMAL(19,4) NULL,
    UnitsInStock            INT NULL,
    UnitsOnOrder            INT NULL,
    ReorderLevel            INT NULL,
    Discontinued            BIT NULL,
    ValidFrom               DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    ValidTo                 DATETIME2 NULL,
    IsCurrent               BIT NOT NULL DEFAULT 1,
    SOR_SK                  INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk       INT NOT NULL
);
CREATE UNIQUE INDEX UX_DimProducts_Current ON dbo.DimProducts (ProductID_NK) WHERE IsCurrent = 1;
CREATE INDEX IX_DimProducts_Durable ON dbo.DimProducts (ProductID_Durable_SK);

-- DimRegion: SCD1
CREATE TABLE dbo.DimRegion (
    RegionID_SK         INT NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR dbo.seq_DimRegion_SK),
    RegionID_NK         INT NOT NULL UNIQUE,
    RegionDescription   NVARCHAR(50) NULL,
    RegionCategory      NVARCHAR(50) NULL,
    RegionImportance    NVARCHAR(50) NULL,
    SOR_SK              INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk   INT NOT NULL
);

-- DimShippers: SCD1
CREATE TABLE dbo.DimShippers (
    ShipperID_SK        INT NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR dbo.seq_DimShippers_SK),
    ShipperID_NK        INT NOT NULL UNIQUE,
    CompanyName         NVARCHAR(100) NULL,
    Phone               NVARCHAR(30) NULL,
    SOR_SK              INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk   INT NOT NULL
);

-- DimSuppliers: SCD4, current table (SupplierID_SK is the durable key)
CREATE TABLE dbo.DimSuppliers (
    SupplierID_SK       INT NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR dbo.seq_DimSuppliers_SK),
    SupplierID_NK       INT NOT NULL UNIQUE,
    CompanyName         NVARCHAR(100) NULL,
    ContactName         NVARCHAR(100) NULL,
    ContactTitle        NVARCHAR(100) NULL,
    Address             NVARCHAR(200) NULL,
    City                NVARCHAR(50) NULL,
    Region              NVARCHAR(50) NULL,
    PostalCode          NVARCHAR(20) NULL,
    Country             NVARCHAR(50) NULL,
    Phone               NVARCHAR(30) NULL,
    Fax                 NVARCHAR(30) NULL,
    HomePage            NVARCHAR(MAX) NULL,
    ValidFrom           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    SOR_SK              INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk   INT NOT NULL
);

-- DimSuppliers_History: SCD4, history table (previous versions + deleted rows)
CREATE TABLE dbo.DimSuppliers_History (
    SupplierHistory_SK  INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    SupplierID_SK       INT NOT NULL,           -- durable key of dbo.DimSuppliers
    SupplierID_NK       INT NOT NULL,
    CompanyName         NVARCHAR(100) NULL,
    ContactName         NVARCHAR(100) NULL,
    ContactTitle        NVARCHAR(100) NULL,
    Address             NVARCHAR(200) NULL,
    City                NVARCHAR(50) NULL,
    Region              NVARCHAR(50) NULL,
    PostalCode          NVARCHAR(20) NULL,
    Country             NVARCHAR(50) NULL,
    Phone               NVARCHAR(30) NULL,
    Fax                 NVARCHAR(30) NULL,
    HomePage            NVARCHAR(MAX) NULL,
    ValidFrom           DATETIME2 NOT NULL,
    ValidTo             DATETIME2 NOT NULL,
    ChangeType          NVARCHAR(10) NOT NULL CHECK (ChangeType IN ('UPDATE', 'DELETE')),
    SOR_SK              INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk   INT NOT NULL
);
CREATE INDEX IX_DimSuppliers_History_SK ON dbo.DimSuppliers_History (SupplierID_SK);

-- DimTerritories: SCD3 with delete (TerritoryDescription tracked as current + prior)
CREATE TABLE dbo.DimTerritories (
    TerritoryID_SK                  INT NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR dbo.seq_DimTerritories_SK),
    TerritoryID_NK                  NVARCHAR(20) NOT NULL UNIQUE,
    TerritoryDescription_Current    NVARCHAR(100) NULL,
    TerritoryDescription_Prior      NVARCHAR(100) NULL,
    TerritoryDescription_ChangedAt  DATETIME2 NULL,
    TerritoryCode                   NVARCHAR(10) NULL,
    RegionID_NK                     INT NULL,
    SOR_SK                          INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_nk               INT NOT NULL
);
GO

/* =========================================================================
   5. Fact table (snapshot, grain = one order line) and fact_error
   ========================================================================= */
CREATE TABLE dbo.FactOrders (
    FactOrders_SK       BIGINT NOT NULL DEFAULT NEXT VALUE FOR dbo.seq_FactOrders_SK PRIMARY KEY,
    OrderID_NK          INT NOT NULL,
    ProductID_NK        INT NOT NULL,
    CustomerID_SK       INT NOT NULL,
    EmployeeID_SK       INT NOT NULL,
    ProductID_SK        INT NOT NULL,
    ShipperID_SK        INT NOT NULL,
    TerritoryID_SK      INT NOT NULL,
    OrderDate           DATE NOT NULL,
    RequiredDate        DATE NULL,
    ShippedDate         DATE NULL,
    UnitPrice           DECIMAL(19,4) NOT NULL,
    Quantity            INT NOT NULL,
    Discount            DECIMAL(5,4) NOT NULL,
    Freight             DECIMAL(19,4) NULL,     -- order-level value, repeated on each line
    SalesAmount         AS (CAST(UnitPrice * Quantity * (1 - Discount) AS DECIMAL(19,4))) PERSISTED,
    ShipCity            NVARCHAR(50) NULL,
    ShipCountry         NVARCHAR(50) NULL,
    SOR_SK              INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_sk   INT NOT NULL,           -- staging_raw_id_sk of the OrderDetails row
    execution_id        UNIQUEIDENTIFIER NOT NULL,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_FactOrders_OrderLine UNIQUE (OrderID_NK, ProductID_NK)
);
CREATE INDEX IX_FactOrders_OrderDate ON dbo.FactOrders (OrderDate);

CREATE TABLE dbo.fact_error (
    FactError_SK        BIGINT NOT NULL DEFAULT NEXT VALUE FOR dbo.seq_fact_error_SK PRIMARY KEY,
    OrderID_NK          INT NULL,
    ProductID_NK        INT NULL,
    CustomerID_NK       NVARCHAR(10) NULL,
    EmployeeID_NK       INT NULL,
    ShipVia_NK          INT NULL,
    TerritoryID_NK      NVARCHAR(20) NULL,
    OrderDate           DATE NULL,
    RequiredDate        DATE NULL,
    ShippedDate         DATE NULL,
    UnitPrice           DECIMAL(19,4) NULL,
    Quantity            INT NULL,
    Discount            DECIMAL(5,4) NULL,
    Freight             DECIMAL(19,4) NULL,
    error_reason        NVARCHAR(400) NOT NULL,
    SOR_SK              INT NOT NULL REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id      INT NOT NULL,           -- staging_raw_id_sk of the OrderDetails row (latest load)
    execution_id        UNIQUEIDENTIFIER NOT NULL,
    logged_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    -- one error row per order line; staging ids change between loads, so they are not the key
    CONSTRAINT UQ_fact_error_OrderLine UNIQUE (OrderID_NK, ProductID_NK)
);
GO

/* =========================================================================
   6. Audit schema
   ========================================================================= */
CREATE TABLE audit.pipeline_runs (
    execution_id        UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
    start_date_param    DATE NOT NULL,
    end_date_param      DATE NOT NULL,
    started_at          DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    ended_at            DATETIME2 NULL,
    status              NVARCHAR(10) NOT NULL
                        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    error_message       NVARCHAR(MAX) NULL
);

CREATE TABLE audit.task_logs (
    task_log_id         INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    execution_id        UNIQUEIDENTIFIER NOT NULL
                        REFERENCES audit.pipeline_runs (execution_id),
    task_name           NVARCHAR(100) NOT NULL,
    source_table        NVARCHAR(200) NULL,
    target_table        NVARCHAR(200) NULL,
    started_at          DATETIME2 NOT NULL,
    ended_at            DATETIME2 NULL,
    rows_read           INT NOT NULL DEFAULT 0,
    rows_inserted       INT NOT NULL DEFAULT 0,
    rows_updated        INT NOT NULL DEFAULT 0,
    rows_deleted        INT NOT NULL DEFAULT 0,
    rows_quarantined    INT NOT NULL DEFAULT 0,
    status              NVARCHAR(10) NOT NULL
                        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),
    error_message       NVARCHAR(MAX) NULL
);
CREATE INDEX IX_task_logs_execution ON audit.task_logs (execution_id);

CREATE TABLE audit.validation_errors (
    validation_error_id INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    execution_id        UNIQUEIDENTIFIER NOT NULL,
    staging_table       NVARCHAR(100) NOT NULL,
    staging_raw_id_sk   INT NULL,
    record_key          NVARCHAR(100) NULL,
    field_name          NVARCHAR(100) NULL,
    error_message       NVARCHAR(1000) NOT NULL,
    severity            NVARCHAR(10) NOT NULL CHECK (severity IN ('CRITICAL', 'WARNING')),
    row_payload         NVARCHAR(MAX) NULL,
    logged_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE INDEX IX_validation_errors_execution ON audit.validation_errors (execution_id);
GO
