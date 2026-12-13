SET NOCOUNT ON;
DECLARE @execution_id UNIQUEIDENTIFIER = ?;
SET XACT_ABORT ON;

-- DimCustomers: SCD2. A change closes the current row and adds a new version with the same durable key.
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = '{staging_table}');
DECLARE @rows_read INT = (SELECT COUNT(*) FROM {database_name}.{schema_name}.{staging_table});
DECLARE @rows_inserted INT = 0, @rows_updated INT = 0;
DECLARE @now DATETIME2 = SYSUTCDATETIME();
DECLARE @expired TABLE (CustomerID_NK NVARCHAR(10) NOT NULL, CustomerID_Durable_SK INT NOT NULL);

-- 1) close the current version of every customer whose attributes changed
UPDATE DST
   SET DST.ValidTo = @now,
       DST.IsCurrent = 0
OUTPUT inserted.CustomerID_NK, inserted.CustomerID_Durable_SK INTO @expired
FROM {database_name}.{schema_name}.{table_name} AS DST
JOIN {database_name}.{schema_name}.{staging_table} AS SRC
    ON SRC.CustomerID = DST.CustomerID_NK
WHERE DST.IsCurrent = 1
  AND EXISTS (
        SELECT SRC.CompanyName COLLATE Latin1_General_100_BIN2,
               SRC.ContactName COLLATE Latin1_General_100_BIN2,
               SRC.ContactTitle COLLATE Latin1_General_100_BIN2,
               SRC.Address COLLATE Latin1_General_100_BIN2,
               SRC.City COLLATE Latin1_General_100_BIN2,
               SRC.Region COLLATE Latin1_General_100_BIN2,
               SRC.PostalCode COLLATE Latin1_General_100_BIN2,
               SRC.Country COLLATE Latin1_General_100_BIN2,
               SRC.Phone COLLATE Latin1_General_100_BIN2,
               SRC.Fax COLLATE Latin1_General_100_BIN2
        EXCEPT
        SELECT DST.CompanyName, DST.ContactName, DST.ContactTitle, DST.Address, DST.City,
               DST.Region, DST.PostalCode, DST.Country, DST.Phone, DST.Fax
    );
SET @rows_updated = @@ROWCOUNT;

-- 2) new version for the customers closed above
INSERT INTO {database_name}.{schema_name}.{table_name}
       (CustomerID_Durable_SK, CustomerID_NK, CompanyName, ContactName, ContactTitle, Address, City,
        Region, PostalCode, Country, Phone, Fax, ValidFrom, ValidTo, IsCurrent, SOR_SK, staging_raw_id_nk, source_execution_id)
SELECT E.CustomerID_Durable_SK, SRC.CustomerID, SRC.CompanyName, SRC.ContactName, SRC.ContactTitle,
       SRC.Address, SRC.City, SRC.Region, SRC.PostalCode, SRC.Country, SRC.Phone, SRC.Fax,
       @now, NULL, 1, @sor_sk, SRC.staging_raw_id_sk, @execution_id
FROM @expired AS E
JOIN {database_name}.{schema_name}.{staging_table} AS SRC
    ON SRC.CustomerID = E.CustomerID_NK;
SET @rows_inserted = @@ROWCOUNT;

-- 3) customers never seen before get a new durable key
INSERT INTO {database_name}.{schema_name}.{table_name}
       (CustomerID_Durable_SK, CustomerID_NK, CompanyName, ContactName, ContactTitle, Address, City,
        Region, PostalCode, Country, Phone, Fax, ValidFrom, ValidTo, IsCurrent, SOR_SK, staging_raw_id_nk, source_execution_id)
SELECT NEXT VALUE FOR {database_name}.{schema_name}.seq_DimCustomers_Durable,
       SRC.CustomerID, SRC.CompanyName, SRC.ContactName, SRC.ContactTitle,
       SRC.Address, SRC.City, SRC.Region, SRC.PostalCode, SRC.Country, SRC.Phone, SRC.Fax,
       @now, NULL, 1, @sor_sk, SRC.staging_raw_id_sk, @execution_id
FROM {database_name}.{schema_name}.{staging_table} AS SRC
WHERE NOT EXISTS (SELECT 1 FROM {database_name}.{schema_name}.{table_name} AS DST
                  WHERE DST.CustomerID_NK = SRC.CustomerID);
SET @rows_inserted = @rows_inserted + @@ROWCOUNT;

-- A workbook reorder changes lineage without creating a business version.
UPDATE DST
   SET DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
       DST.source_execution_id = @execution_id
FROM {database_name}.{schema_name}.{table_name} DST
JOIN {database_name}.{schema_name}.{staging_table} SRC ON SRC.CustomerID = DST.CustomerID_NK
WHERE DST.IsCurrent = 1
  AND (DST.staging_raw_id_nk <> SRC.staging_raw_id_sk OR DST.source_execution_id IS NULL);
SET @rows_updated = @rows_updated + @@ROWCOUNT;

SELECT @rows_read AS rows_read,
       @rows_inserted AS rows_inserted,
       @rows_updated AS rows_updated,
       0 AS rows_deleted;
