SET NOCOUNT ON;
DECLARE @execution_id UNIQUEIDENTIFIER = ?;
SET XACT_ABORT ON;

-- DimProducts: SCD2. A change closes the current row and adds a new version with the same durable key.
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = '{staging_table}');
DECLARE @rows_read INT = (SELECT COUNT(*) FROM {database_name}.{schema_name}.{staging_table});
DECLARE @rows_inserted INT = 0, @rows_updated INT = 0;
DECLARE @now DATETIME2 = SYSUTCDATETIME();
DECLARE @expired TABLE (ProductID_NK INT NOT NULL, ProductID_Durable_SK INT NOT NULL);

-- 1) close the current version of every product whose attributes changed
UPDATE DST
   SET DST.ValidTo = @now,
       DST.IsCurrent = 0
OUTPUT inserted.ProductID_NK, inserted.ProductID_Durable_SK INTO @expired
FROM {database_name}.{schema_name}.{table_name} AS DST
JOIN {database_name}.{schema_name}.{staging_table} AS SRC
    ON SRC.ProductID = DST.ProductID_NK
WHERE DST.IsCurrent = 1
  AND EXISTS (
        SELECT SRC.ProductName COLLATE Latin1_General_100_BIN2,
               SRC.SupplierID,
               SRC.CategoryID,
               SRC.QuantityPerUnit COLLATE Latin1_General_100_BIN2,
               SRC.UnitPrice,
               SRC.UnitsInStock,
               SRC.UnitsOnOrder,
               SRC.ReorderLevel,
               SRC.Discontinued
        EXCEPT
        SELECT DST.ProductName, DST.SupplierID_NK, DST.CategoryID_NK, DST.QuantityPerUnit, DST.UnitPrice,
               DST.UnitsInStock, DST.UnitsOnOrder, DST.ReorderLevel, DST.Discontinued
    );
SET @rows_updated = @@ROWCOUNT;

-- 2) new version for the products closed above
INSERT INTO {database_name}.{schema_name}.{table_name}
       (ProductID_Durable_SK, ProductID_NK, ProductName, SupplierID_NK, CategoryID_NK, QuantityPerUnit,
        UnitPrice, UnitsInStock, UnitsOnOrder, ReorderLevel, Discontinued,
        ValidFrom, ValidTo, IsCurrent, SOR_SK, staging_raw_id_nk, source_execution_id)
SELECT E.ProductID_Durable_SK, SRC.ProductID, SRC.ProductName, SRC.SupplierID, SRC.CategoryID,
       SRC.QuantityPerUnit, SRC.UnitPrice, SRC.UnitsInStock, SRC.UnitsOnOrder, SRC.ReorderLevel,
       SRC.Discontinued, @now, NULL, 1, @sor_sk, SRC.staging_raw_id_sk, @execution_id
FROM @expired AS E
JOIN {database_name}.{schema_name}.{staging_table} AS SRC
    ON SRC.ProductID = E.ProductID_NK;
SET @rows_inserted = @@ROWCOUNT;

-- 3) products never seen before get a new durable key
INSERT INTO {database_name}.{schema_name}.{table_name}
       (ProductID_Durable_SK, ProductID_NK, ProductName, SupplierID_NK, CategoryID_NK, QuantityPerUnit,
        UnitPrice, UnitsInStock, UnitsOnOrder, ReorderLevel, Discontinued,
        ValidFrom, ValidTo, IsCurrent, SOR_SK, staging_raw_id_nk, source_execution_id)
SELECT NEXT VALUE FOR {database_name}.{schema_name}.seq_DimProducts_Durable,
       SRC.ProductID, SRC.ProductName, SRC.SupplierID, SRC.CategoryID,
       SRC.QuantityPerUnit, SRC.UnitPrice, SRC.UnitsInStock, SRC.UnitsOnOrder, SRC.ReorderLevel,
       SRC.Discontinued, @now, NULL, 1, @sor_sk, SRC.staging_raw_id_sk, @execution_id
FROM {database_name}.{schema_name}.{staging_table} AS SRC
WHERE NOT EXISTS (SELECT 1 FROM {database_name}.{schema_name}.{table_name} AS DST
                  WHERE DST.ProductID_NK = SRC.ProductID);
SET @rows_inserted = @rows_inserted + @@ROWCOUNT;

-- A workbook reorder changes lineage without creating a business version.
UPDATE DST
   SET DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
       DST.source_execution_id = @execution_id
FROM {database_name}.{schema_name}.{table_name} DST
JOIN {database_name}.{schema_name}.{staging_table} SRC ON SRC.ProductID = DST.ProductID_NK
WHERE DST.IsCurrent = 1
  AND (DST.staging_raw_id_nk <> SRC.staging_raw_id_sk OR DST.source_execution_id IS NULL);
SET @rows_updated = @rows_updated + @@ROWCOUNT;

SELECT @rows_read AS rows_read,
       @rows_inserted AS rows_inserted,
       @rows_updated AS rows_updated,
       0 AS rows_deleted;
