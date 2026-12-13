SET NOCOUNT ON;
DECLARE @execution_id UNIQUEIDENTIFIER = ?;
SET XACT_ABORT ON;

-- DimSuppliers: SCD4. The dimension holds only the current version, the old version of every
-- updated or deleted supplier goes to the history table with the same durable key.
-- A row quarantined by validation in this run is not a real removal, so it is kept.
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = '{staging_table}');
DECLARE @rows_read INT = (SELECT COUNT(*) FROM {database_name}.{schema_name}.{staging_table});
DECLARE @now DATETIME2 = SYSUTCDATETIME();
DECLARE @changes TABLE (
    action              NVARCHAR(10),
    SupplierID_SK       INT,
    SupplierID_NK       INT,
    CompanyName         NVARCHAR(100),
    ContactName         NVARCHAR(100),
    ContactTitle        NVARCHAR(100),
    Address             NVARCHAR(200),
    City                NVARCHAR(50),
    Region              NVARCHAR(50),
    PostalCode          NVARCHAR(20),
    Country             NVARCHAR(50),
    Phone               NVARCHAR(30),
    Fax                 NVARCHAR(30),
    HomePage            NVARCHAR(MAX),
    ValidFrom           DATETIME2,
    SOR_SK              INT,
    staging_raw_id_nk   INT,
    source_execution_id UNIQUEIDENTIFIER
);

MERGE {database_name}.{schema_name}.{table_name} AS DST
USING {database_name}.{schema_name}.{staging_table} AS SRC
    ON DST.SupplierID_NK = SRC.SupplierID
WHEN MATCHED AND EXISTS (
        SELECT SRC.CompanyName COLLATE Latin1_General_100_BIN2,
               SRC.ContactName COLLATE Latin1_General_100_BIN2,
               SRC.ContactTitle COLLATE Latin1_General_100_BIN2,
               SRC.Address COLLATE Latin1_General_100_BIN2,
               SRC.City COLLATE Latin1_General_100_BIN2,
               SRC.Region COLLATE Latin1_General_100_BIN2,
               SRC.PostalCode COLLATE Latin1_General_100_BIN2,
               SRC.Country COLLATE Latin1_General_100_BIN2,
               SRC.Phone COLLATE Latin1_General_100_BIN2,
               SRC.Fax COLLATE Latin1_General_100_BIN2,
               SRC.HomePage COLLATE Latin1_General_100_BIN2
        EXCEPT
        SELECT DST.CompanyName, DST.ContactName, DST.ContactTitle, DST.Address, DST.City, DST.Region,
               DST.PostalCode, DST.Country, DST.Phone, DST.Fax, DST.HomePage
    ) THEN
    UPDATE SET DST.CompanyName = SRC.CompanyName,
               DST.ContactName = SRC.ContactName,
               DST.ContactTitle = SRC.ContactTitle,
               DST.Address = SRC.Address,
               DST.City = SRC.City,
               DST.Region = SRC.Region,
               DST.PostalCode = SRC.PostalCode,
               DST.Country = SRC.Country,
               DST.Phone = SRC.Phone,
               DST.Fax = SRC.Fax,
               DST.HomePage = SRC.HomePage,
               DST.ValidFrom = @now,
               DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
               DST.source_execution_id = @execution_id
WHEN NOT MATCHED BY TARGET THEN
    INSERT (SupplierID_NK, CompanyName, ContactName, ContactTitle, Address, City, Region, PostalCode,
            Country, Phone, Fax, HomePage, ValidFrom, SOR_SK, staging_raw_id_nk, source_execution_id)
    VALUES (SRC.SupplierID, SRC.CompanyName, SRC.ContactName, SRC.ContactTitle, SRC.Address, SRC.City,
            SRC.Region, SRC.PostalCode, SRC.Country, SRC.Phone, SRC.Fax, SRC.HomePage, @now,
            @sor_sk, SRC.staging_raw_id_sk, @execution_id)
WHEN NOT MATCHED BY SOURCE AND NOT EXISTS (
        SELECT 1 FROM {database_name}.audit.validation_errors AS V
        WHERE V.execution_id = @execution_id AND V.staging_table = '{staging_table}' AND V.severity = 'CRITICAL'
          AND (JSON_VALUE(V.row_payload, '$.SupplierID') IS NULL
               OR (V.field_name = 'SupplierID' AND V.error_message NOT LIKE 'Duplicate primary key %')
               OR JSON_VALUE(V.row_payload, '$.SupplierID') = CAST(DST.SupplierID_NK AS NVARCHAR(20))
          )
    ) THEN
    DELETE
-- "deleted" holds the values as they were before the update or delete
OUTPUT $action, deleted.SupplierID_SK, deleted.SupplierID_NK, deleted.CompanyName, deleted.ContactName,
       deleted.ContactTitle, deleted.Address, deleted.City, deleted.Region, deleted.PostalCode,
       deleted.Country, deleted.Phone, deleted.Fax, deleted.HomePage, deleted.ValidFrom,
       deleted.SOR_SK, deleted.staging_raw_id_nk, deleted.source_execution_id
  INTO @changes (action, SupplierID_SK, SupplierID_NK, CompanyName, ContactName, ContactTitle, Address,
                 City, Region, PostalCode, Country, Phone, Fax, HomePage, ValidFrom, SOR_SK,
                 staging_raw_id_nk, source_execution_id);

INSERT INTO {database_name}.{schema_name}.{history_table}
       (SupplierID_SK, SupplierID_NK, CompanyName, ContactName, ContactTitle, Address, City, Region,
        PostalCode, Country, Phone, Fax, HomePage, ValidFrom, ValidTo, ChangeType, SOR_SK,
        staging_raw_id_nk, source_execution_id)
SELECT SupplierID_SK, SupplierID_NK, CompanyName, ContactName, ContactTitle, Address, City, Region,
       PostalCode, Country, Phone, Fax, HomePage, ValidFrom, @now, action, SOR_SK, staging_raw_id_nk, source_execution_id
FROM @changes
WHERE action IN ('UPDATE', 'DELETE');

-- A workbook reorder changes lineage without creating a business version.
UPDATE DST
   SET DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
       DST.source_execution_id = @execution_id
FROM {database_name}.{schema_name}.{table_name} DST
JOIN {database_name}.{schema_name}.{staging_table} SRC ON SRC.SupplierID = DST.SupplierID_NK
WHERE (DST.staging_raw_id_nk <> SRC.staging_raw_id_sk OR DST.source_execution_id IS NULL);
DECLARE @metadata_updates INT = @@ROWCOUNT;

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       @metadata_updates + ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       ISNULL(SUM(CASE WHEN action = 'DELETE' THEN 1 ELSE 0 END), 0) AS rows_deleted
FROM @changes;
