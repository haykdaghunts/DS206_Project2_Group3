-- Shared by db-init and the pipeline, connected to ORDER_DDS. Never drop or
-- recreate a user's existing tables. A partial/older base install needs review.
SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() <> 'ORDER_DDS'
    THROW 51001, 'Expected the ORDER_DDS database.', 1;

IF EXISTS (
    SELECT 1 FROM (VALUES
        ('dbo.staging_raw_Region'), ('dbo.staging_raw_Territories'),
        ('dbo.staging_raw_Categories'), ('dbo.staging_raw_Suppliers'),
        ('dbo.staging_raw_Products'), ('dbo.staging_raw_Customers'),
        ('dbo.staging_raw_Employees'), ('dbo.staging_raw_Shippers'),
        ('dbo.staging_raw_Orders'), ('dbo.staging_raw_OrderDetails'),
        ('dbo.Dim_SOR'), ('dbo.DimRegion'), ('dbo.DimTerritories'),
        ('dbo.DimCategories'), ('dbo.DimSuppliers'), ('dbo.DimSuppliers_History'),
        ('dbo.DimProducts'), ('dbo.DimCustomers'), ('dbo.DimEmployees'),
        ('dbo.DimShippers'), ('dbo.FactOrders'), ('dbo.fact_error'),
        ('audit.pipeline_runs'), ('audit.task_logs'), ('audit.validation_errors')
    ) AS required(name)
    WHERE OBJECT_ID(name, 'U') IS NULL
) OR EXISTS (
    SELECT 1 FROM (VALUES
        ('dbo.seq_DimRegion_SK'), ('dbo.seq_DimTerritories_SK'), ('dbo.seq_DimCategories_SK'),
        ('dbo.seq_DimSuppliers_SK'), ('dbo.seq_DimEmployees_SK'), ('dbo.seq_DimShippers_SK'),
        ('dbo.seq_DimCustomers_SK'), ('dbo.seq_DimCustomers_Durable'),
        ('dbo.seq_DimProducts_SK'), ('dbo.seq_DimProducts_Durable'),
        ('dbo.seq_FactOrders_SK'), ('dbo.seq_fact_error_SK')
    ) AS required(name)
    WHERE OBJECT_ID(name, 'SO') IS NULL
) OR COL_LENGTH('dbo.FactOrders', 'FactOrders_SK') IS NULL
  OR COL_LENGTH('dbo.fact_error', 'FactError_SK') IS NULL
  OR COL_LENGTH('audit.validation_errors', 'row_payload') IS NULL
    THROW 51002, 'Incomplete or incompatible ORDER_DDS. Check the base DDL before upgrading. No rebuild attempted.', 1;

-- Additive changes for existing volumes. The caller owns any outer transaction.
BEGIN TRANSACTION;
IF OBJECT_ID('audit.source_rows', 'U') IS NULL
    CREATE TABLE audit.source_rows (
        execution_id UNIQUEIDENTIFIER NOT NULL REFERENCES audit.pipeline_runs(execution_id),
        SOR_SK INT NOT NULL REFERENCES dbo.Dim_SOR(SOR_SK),
        staging_raw_id_sk INT NOT NULL,
        record_key NVARCHAR(100) NOT NULL,
        PRIMARY KEY (execution_id, SOR_SK, staging_raw_id_sk)
    );

-- Legacy versions predate the row map. Leave their run unknown until refreshed.
IF COL_LENGTH('dbo.DimRegion', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimRegion ADD source_execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH('dbo.DimTerritories', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimTerritories ADD source_execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH('dbo.DimCategories', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimCategories ADD source_execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH('dbo.DimSuppliers', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimSuppliers ADD source_execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH('dbo.DimSuppliers_History', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimSuppliers_History ADD source_execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH('dbo.DimProducts', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimProducts ADD source_execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH('dbo.DimCustomers', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimCustomers ADD source_execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH('dbo.DimEmployees', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimEmployees ADD source_execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH('dbo.DimShippers', 'source_execution_id') IS NULL
    ALTER TABLE dbo.DimShippers ADD source_execution_id UNIQUEIDENTIFIER NULL;

-- Keep the last attributes under the original surrogate key after a hard
-- delete. Compile after the ALTERs. New fact lookups still use active rows only.
IF OBJECT_ID('dbo.DimEmployees_Archive', 'U') IS NULL
    EXEC('SELECT TOP (0) * INTO dbo.DimEmployees_Archive FROM dbo.DimEmployees;
          ALTER TABLE dbo.DimEmployees_Archive ADD PRIMARY KEY (EmployeeID_SK);');
IF OBJECT_ID('dbo.DimEmployees_All', 'V') IS NULL
    EXEC('CREATE VIEW dbo.DimEmployees_All AS
          SELECT *, CAST(0 AS bit) AS is_deleted FROM dbo.DimEmployees
          UNION ALL
          SELECT *, CAST(1 AS bit) AS is_deleted FROM dbo.DimEmployees_Archive;');

IF OBJECT_ID('dbo.DimTerritories_Archive', 'U') IS NULL
    EXEC('SELECT TOP (0) * INTO dbo.DimTerritories_Archive FROM dbo.DimTerritories;
          ALTER TABLE dbo.DimTerritories_Archive ADD PRIMARY KEY (TerritoryID_SK);');
IF OBJECT_ID('dbo.DimTerritories_All', 'V') IS NULL
    EXEC('CREATE VIEW dbo.DimTerritories_All AS
          SELECT *, CAST(0 AS bit) AS is_deleted FROM dbo.DimTerritories
          UNION ALL
          SELECT *, CAST(1 AS bit) AS is_deleted FROM dbo.DimTerritories_Archive;');

COMMIT TRANSACTION;
