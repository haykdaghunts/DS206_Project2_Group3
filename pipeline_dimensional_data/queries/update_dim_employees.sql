SET NOCOUNT ON;
DECLARE @execution_id UNIQUEIDENTIFIER = ?;
SET XACT_ABORT ON;

-- DimEmployees: SCD1 with delete. ReportsTo is kept as a natural key (ReportsTo_NK).
-- A row quarantined by validation in this run is not a real removal, so it is kept.
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = '{staging_table}');
DECLARE @rows_read INT = (SELECT COUNT(*) FROM {database_name}.{schema_name}.{staging_table});
DECLARE @changes TABLE (action NVARCHAR(10));

MERGE {database_name}.{schema_name}.{table_name} AS DST
USING {database_name}.{schema_name}.{staging_table} AS SRC
    ON DST.EmployeeID_NK = SRC.EmployeeID
WHEN MATCHED AND (DST.staging_raw_id_nk <> SRC.staging_raw_id_sk
                  OR DST.source_execution_id IS NULL OR EXISTS (
        SELECT SRC.LastName COLLATE Latin1_General_100_BIN2,
               SRC.FirstName COLLATE Latin1_General_100_BIN2,
               SRC.Title COLLATE Latin1_General_100_BIN2,
               SRC.TitleOfCourtesy COLLATE Latin1_General_100_BIN2,
               SRC.BirthDate,
               SRC.HireDate,
               SRC.Address COLLATE Latin1_General_100_BIN2,
               SRC.City COLLATE Latin1_General_100_BIN2,
               SRC.Region COLLATE Latin1_General_100_BIN2,
               SRC.PostalCode COLLATE Latin1_General_100_BIN2,
               SRC.Country COLLATE Latin1_General_100_BIN2,
               SRC.HomePhone COLLATE Latin1_General_100_BIN2,
               SRC.Extension COLLATE Latin1_General_100_BIN2,
               SRC.Notes COLLATE Latin1_General_100_BIN2,
               SRC.ReportsTo,
               SRC.PhotoPath COLLATE Latin1_General_100_BIN2
        EXCEPT
        SELECT DST.LastName, DST.FirstName, DST.Title, DST.TitleOfCourtesy, DST.BirthDate, DST.HireDate,
               DST.Address, DST.City, DST.Region, DST.PostalCode, DST.Country, DST.HomePhone, DST.Extension,
               DST.Notes, DST.ReportsTo_NK, DST.PhotoPath
    )) THEN
    UPDATE SET DST.LastName = SRC.LastName,
               DST.FirstName = SRC.FirstName,
               DST.Title = SRC.Title,
               DST.TitleOfCourtesy = SRC.TitleOfCourtesy,
               DST.BirthDate = SRC.BirthDate,
               DST.HireDate = SRC.HireDate,
               DST.Address = SRC.Address,
               DST.City = SRC.City,
               DST.Region = SRC.Region,
               DST.PostalCode = SRC.PostalCode,
               DST.Country = SRC.Country,
               DST.HomePhone = SRC.HomePhone,
               DST.Extension = SRC.Extension,
               DST.Notes = SRC.Notes,
               DST.ReportsTo_NK = SRC.ReportsTo,
               DST.PhotoPath = SRC.PhotoPath,
               DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
               DST.source_execution_id = @execution_id
WHEN NOT MATCHED BY TARGET THEN
    INSERT (EmployeeID_NK, LastName, FirstName, Title, TitleOfCourtesy, BirthDate, HireDate, Address, City,
            Region, PostalCode, Country, HomePhone, Extension, Notes, ReportsTo_NK, PhotoPath,
            SOR_SK, staging_raw_id_nk, source_execution_id)
    VALUES (SRC.EmployeeID, SRC.LastName, SRC.FirstName, SRC.Title, SRC.TitleOfCourtesy, SRC.BirthDate,
            SRC.HireDate, SRC.Address, SRC.City, SRC.Region, SRC.PostalCode, SRC.Country, SRC.HomePhone,
            SRC.Extension, SRC.Notes, SRC.ReportsTo, SRC.PhotoPath, @sor_sk, SRC.staging_raw_id_sk, @execution_id)
OUTPUT $action INTO @changes (action);

-- Remove absent members from the active dimension, retaining their
-- original SK and attributes for historical fact joins in the same transaction.
DELETE DST
OUTPUT deleted.* INTO {database_name}.{schema_name}.{table_name}_Archive
FROM {database_name}.{schema_name}.{table_name} DST
WHERE NOT EXISTS (SELECT 1 FROM {database_name}.{schema_name}.{staging_table} SRC
                  WHERE SRC.EmployeeID = DST.EmployeeID_NK)
  AND NOT EXISTS (
        SELECT 1 FROM {database_name}.audit.validation_errors AS V
        WHERE V.execution_id = @execution_id AND V.staging_table = '{staging_table}' AND V.severity = 'CRITICAL'
          AND (JSON_VALUE(V.row_payload, '$.EmployeeID') IS NULL
               OR (V.field_name = 'EmployeeID' AND V.error_message NOT LIKE 'Duplicate primary key %')
               OR JSON_VALUE(V.row_payload, '$.EmployeeID') = CAST(DST.EmployeeID_NK AS NVARCHAR(20))
          )
    );
DECLARE @rows_deleted INT = @@ROWCOUNT;

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       @rows_deleted AS rows_deleted
FROM @changes;
